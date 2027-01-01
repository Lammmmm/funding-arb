import asyncio
import json
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from loguru import logger
from test_risk_v2 import frame

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import ArbDirection, Environment, InstrumentType, MarginMode, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.server.app import create_app
from funding_arb.server.risk_monitor import AccountRiskMonitor, plan_batch


def test_api_policy_persists_rejects_unsafe_thresholds_and_fails_closed(tmp_path):
    app = create_app(
        venues=[VenueId.OKX, VenueId.BINANCE],
        server_envs={VenueId.OKX: Environment.LIVE, VenueId.BINANCE: Environment.LIVE},
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=False),
        db_path=tmp_path / "okx.sqlite",
        binance_db_path=tmp_path / "bn.sqlite",
        dashboard_token="test",
    )
    c = TestClient(app)
    url = "/api/risk/v2/policy?venue=okx"
    assert c.get(url).status_code == 401
    c.headers["X-Dashboard-Token"] = "test"
    data = c.get(url).json()
    assert data["policy"] == data["presets"]["balanced"]
    conservative = data["presets"]["conservative"]
    assert c.put(url, json=conservative).status_code == 200
    assert c.get(url).json()["policy"] == conservative
    assert c.put(url, json={**conservative, "reduce": "1.09"}).status_code == 422
    assert c.get("/api/risk/v2/policy?venue=binance").status_code == 409
    r = c.post(
        "/api/risk/v2/simulate?venue=okx", json={"symbol": "BTC", "direction": "negative"}
    ).json()
    assert not r["valid"] and r["max_open_usdt"] == "0" and r["reasons"]
    assert c.get("/api/risk/v2/advisor?venue=okx").status_code == 200
    adv = c.get("/api/risk/v2/advisor?venue=okx").json()
    assert adv["valid"] is False and adv["reason"]
    assert c.get("/api/risk/v2/advisor?venue=binance").status_code == 409


def test_dashboard_applies_runtime_interlock_to_v2_capacity(monkeypatch, tmp_path):
    app = create_app(venues=[VenueId.OKX], server_envs={VenueId.OKX: Environment.LIVE}, db_path=tmp_path / "state",
                     credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
                     dashboard_token="test")
    rt = app.state.runtimes[VenueId.OKX]
    gateway = SimpleNamespace(list_usdt_margin_markets=AsyncMock(return_value={"BTC-USDT"}))
    monkeypatch.setattr(rt.portfolio, "_get_gateway", AsyncMock(return_value=gateway))
    f = frame()
    monkeypatch.setattr("funding_arb.risk.admission.read_frame", AsyncMock(return_value=(f, D(1))))
    ledger = RiskLedger()
    ledger.save(ledger.snapshot()["policy"].model_copy(update={"concentration_pct": D(100)}))
    check = AsyncMock(return_value=SimpleNamespace(allowed=False, max_allowed_notional_usdt=D(0), reason="未对冲敞口"))
    monkeypatch.setattr(rt.risk_gate, "evaluate_open_risk", check)
    response = TestClient(app).post("/api/risk/v2/simulate?venue=okx", headers={"X-Dashboard-Token":"test"},
                                   json={"symbol":"BTC","direction":"negative"}).json()
    assert response["valid"] and D(response["v2_capacity_usdt"]) > 0
    assert D(response["max_open_usdt"]) == 0 and response["bottleneck"] == "global_gate"
    assert check.await_args.kwargs["prefer_official_simulation"] is False


def test_live_maker_requires_fresh_approved_reservation(monkeypatch):
    from funding_arb.config.schema import AppConfig
    from funding_arb.execution.engine import ArbitrageExecutionEngine

    async def run():
        cfg = AppConfig.model_validate(
            {
                "system": {"env": "live"},
                "task": {
                    "task_id": "live-gate",
                    "symbol_base": "BTC",
                    "spot_symbol": "BTC-USDT",
                    "perp_symbol": "BTC-USDT-SWAP",
                    "direction": "negative",
                    "action": "open",
                    "target_notional_usdt": "10",
                },
            }
        )
        gw = OkxExchangeGateway(
            cfg.exchange, ExchangeCredentials("", "", "", simulated=False), AsyncEventBus()
        )
        engine = ArbitrageExecutionEngine(cfg, gw, gw.event_bus)
        engine._risk_ledger = RiskLedger()
        engine._risk_ledger.save(
            engine._risk_ledger.snapshot()["policy"].model_copy(
                update={"concentration_pct": D(100)}
            )
        )
        gw.ws = SimpleNamespace(trading_streams_ready=True)
        gw.list_usdt_margin_markets = AsyncMock(return_value={"BTC-USDT"})
        f = frame()
        f = replace(f, coins=(replace(f.coins[0], funding_apr=D("-200")), f.coins[1]))
        monkeypatch.setattr(
            "funding_arb.risk.admission.read_frame", AsyncMock(return_value=(f, D(1)))
        )
        engine._compute_next_slice_qty_base = lambda _: D(".1")
        assert not await engine._v2_maker_allowed(D(100), now_ms())
        await engine._admission_job
        assert await engine._v2_maker_allowed(D(100), now_ms())
        assert engine._risk_ledger.snapshot()["owner"] == "live-gate"
        engine._active_maker_order = object()
        gw.ws.trading_streams_ready = False
        assert not await engine._v2_maker_allowed(D(100), now_ms())
        gw.ws.trading_streams_ready = True
        engine._risk_ledger.observe(D("2.9"), now_ms(), now_ms())
        assert not await engine._v2_maker_allowed(D(100), now_ms())
        engine._risk_ledger.unlock_executor()

    asyncio.run(run())


def test_live_setup_read_only():
    async def run():
        gw = OkxExchangeGateway(
            ExchangeConfig(), ExchangeCredentials("", "", "", simulated=False), AsyncEventBus()
        )
        gw.http.get = AsyncMock(return_value=[dict(acctLv="3", posMode="net_mode", autoLoan=True)])
        gw.http.post = AsyncMock(side_effect=AssertionError("Unexpected OKX mutation"))
        await gw.configure_account_for_arb("BTC-USDT-SWAP", 10, MarginMode.CROSS)
        await gw.ensure_auto_loan_enabled()
        gw.http.post.assert_not_awaited()

    asyncio.run(run())


def test_same_task_cannot_be_executed_by_two_process_connections(tmp_path):
    a, b = RiskLedger(tmp_path / "account"), RiskLedger(tmp_path / "account")
    a.lock_executor("same")
    with pytest.raises(AdmissionDenied):
        b.lock_executor("same")
    a.unlock_executor()
    b.lock_executor("same")
    b.unlock_executor()


@pytest.mark.parametrize("live", [False, True])
def test_reduction_dry_run_and_real_dispatch_only_with_opt_in(monkeypatch, live):
    async def run():
        if live:
            monkeypatch.setenv("FUNDING_ARB_OKX_AUTO_REDUCE_LIVE", "true")
        f = replace(frame(), mm=D("2.9"), balance_ts=now_ms())
        gateway = SimpleNamespace(
            http=SimpleNamespace(
                get=AsyncMock(return_value=[{"acctLv": "3", "posMode": "net_mode"}])
            ),
            get_account_health=AsyncMock(
                return_value=SimpleNamespace(
                    adjusted_equity_usd=f.equity,
                    initial_margin_usd=f.imr,
                    margin_ratio=f.mm,
                    ts_ms=f.balance_ts,
                )
            ),
        )
        service = SimpleNamespace(
            _gateway_lock=asyncio.Lock(),
            _get_gateway=AsyncMock(return_value=gateway),
            notifier=SimpleNamespace(send_alert=AsyncMock()),
            get_portfolio_snapshot=AsyncMock(
                return_value=SimpleNamespace(
                    pairs=[SimpleNamespace(base_ccy="BTC", direction="negative")]
                )
            ),
        )
        supervisor = SimpleNamespace(
            start_task=AsyncMock(),
            list_tasks=AsyncMock(return_value=[]),
            get_task_snapshot=AsyncMock(
                return_value=SimpleNamespace(is_active=True, is_terminal=False)
            ),
        )
        monitor = AccountRiskMonitor(SimpleNamespace(portfolio=service, supervisor=supervisor))
        monkeypatch.setattr(
            "funding_arb.server.risk_monitor.read_frame", AsyncMock(return_value=(f, D(1)))
        )
        await monitor.cycle()
        await monitor.cycle()
        assert monitor.ledger.snapshot()["reducing"]
        if live:
            req = supervisor.start_task.await_args.args[0]
            assert req.action.value == "close" and req.target_base_qty == D(".5")
            assert monitor.ledger.batch()["task"] == req.task_id
            assert supervisor.start_task.await_count == 1
        else:
            supervisor.start_task.assert_not_awaited()
            assert monitor.ledger.batch() is None

    asyncio.run(run())


@pytest.mark.parametrize("repaid", [False, True])
def test_failed_repayment_blocks_next_batch_after_restart(monkeypatch, repaid):
    async def run():
        f = replace(frame(), mm=D("2.8"), balance_ts=now_ms())
        supervisor = SimpleNamespace(
            get_task_snapshot=AsyncMock(
                return_value=SimpleNamespace(
                    is_terminal=True,
                    state="completed",
                    gross_maker_filled_base=".5",
                    in_flight_hedge_base="0",
                )
            )
        )
        monitor = AccountRiskMonitor(
            SimpleNamespace(
                portfolio=SimpleNamespace(notifier=SimpleNamespace(send_alert=AsyncMock())),
                supervisor=supervisor,
            )
        )
        ledger = monitor.ledger
        ledger.observe(f.mm, f.balance_ts, now_ms())
        plan = plan_batch(f, "BTC", ArbDirection.NEGATIVE, ledger.snapshot()["policy"])
        plan["ts"] = f.ts_ms - 5
        assert ledger.begin_batch(
            "close-batch", json.dumps(plan, default=str), ledger.snapshot()["revision"]
        )
        c = replace(f.coins[0], spot=D("-4.5"), perp=D("4.5"), debt=D("4.5") if repaid else D(5))
        fresh = replace(f, mm=D("3.4"), coins=(c, f.coins[1]))
        monkeypatch.setattr(
            "funding_arb.server.risk_monitor.read_frame", AsyncMock(return_value=(fresh, D(1)))
        )
        restarted = AccountRiskMonitor(monitor.rt)
        await restarted.verify_batch(object(), restarted.ledger.batch())
        assert (ledger.batch() is None) == repaid

    asyncio.run(run())


def test_engine_partial_borrow_admission_and_slice_clamping(monkeypatch, tmp_path):
    from funding_arb.config.schema import AppConfig
    from funding_arb.core.types import InstrumentMeta
    from funding_arb.execution.engine import ArbitrageExecutionEngine

    async def run():
        cfg = AppConfig.model_validate(
            {
                "system": {"env": "live"},
                "task": {
                    "task_id": "partial-engine",
                    "symbol_base": "BTC",
                    "spot_symbol": "BTC-USDT",
                    "perp_symbol": "BTC-USDT-SWAP",
                    "direction": "negative",
                    "action": "open",
                    "target_notional_usdt": "1000",
                },
                "quoting": {"single_slice_usdt": "400"},
            }
        )
        gw = OkxExchangeGateway(
            cfg.exchange, ExchangeCredentials("", "", "", simulated=False), AsyncEventBus()
        )
        engine = ArbitrageExecutionEngine(cfg, gw, gw.event_bus)
        engine._risk_ledger = RiskLedger(tmp_path / "partial-eng.sqlite3")
        engine._risk_ledger.save(
            engine._risk_ledger.snapshot()["policy"].model_copy(
                update={"concentration_pct": D(100)}
            )
        )
        engine._maker_meta = InstrumentMeta(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            base_ccy="BTC",
            quote_ccy="USDT",
            inst_type=InstrumentType.MARGIN,
            tick_size=D("0.1"),
            lot_size=D("0.01"),
            min_size=D("0.01"),
            min_notional=D("5"),
            contract_val=D("1"),
            is_contract=False,
        )
        gw.ws = SimpleNamespace(trading_streams_ready=True)
        gw.list_usdt_margin_markets = AsyncMock(return_value={"BTC-USDT"})
        f = replace(
            frame(),
            borrow_cap=D("180"),
            coins=(replace(frame().coins[0], funding_apr=D("-200")), frame().coins[1]),
        )
        monkeypatch.setattr(
            "funding_arb.risk.admission.read_frame", AsyncMock(return_value=(f, D(1)))
        )
        assert not await engine._v2_maker_allowed(D(100), now_ms())
        await engine._admission_job
        assert await engine._v2_maker_allowed(D(100), now_ms())
        assert engine._admitted_batch_usdt == D("180.00")
        assert engine._risk_ledger.has_owner("partial-engine")
        # Even though single_slice_usdt=400, slice is clamped to admitted_batch_usdt=180 -> 1.80 BTC
        assert engine._compute_next_slice_qty_base(D(100)) == D("1.80")
        engine._risk_ledger.unlock_executor("partial-engine")

    asyncio.run(run())


def test_ensure_open_cross_leverage_tier_clamping_and_noop():
    async def run():
        gw = OkxExchangeGateway(
            ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=False), AsyncEventBus()
        )
        posted = []
        state = {"perp": "5", "margin": "5"}
        lines = []
        sink = logger.add(lambda m: lines.append(m.record["message"]), level="INFO")

        async def fake_post(path, body=None, auth=False):
            posted.append((path, body))
            if path == "/api/v5/account/set-leverage" and isinstance(body, dict):
                if "instId" in body:
                    state["perp"] = str(body["lever"])
                elif "ccy" in body:
                    state["margin"] = str(body["lever"])
                return [{"lever": str(body["lever"]), "mgnMode": "cross"}]
            return [{}]

        # Case 1: Tier 1 (ALGO) -> sets 10x perp and 10x margin
        async def fake_get_t1(path, params=None, auth=False):
            if path == "/api/v5/account/balance":
                return [{"details": [{"ccy": "ALGO", "liab": "100"}]}]
            if path == "/api/v5/account/positions":
                return [{"instId": "ALGO-USDT-SWAP", "mgnMode": "cross", "pos": "10"}]
            if path == "/api/v5/public/position-tiers" and params["instType"] == "SWAP":
                return [{"tier": "1", "maxSz": "10000", "maxLever": "50"}]
            if path == "/api/v5/public/position-tiers" and params["instType"] == "MARGIN":
                return [{"tier": "1", "maxSz": "50000", "maxLever": "10"}]
            if path == "/api/v5/public/instruments" and params["instType"] == "SWAP":
                return [{"instId": "ALGO-USDT-SWAP", "lever": "50", "ctVal": "1"}]
            if path == "/api/v5/public/instruments" and params["instType"] == "MARGIN":
                return [{"instId": "ALGO-USDT", "lever": "10"}]
            if path == "/api/v5/account/leverage-info" and "instId" in params:
                return [{"lever": state["perp"]}]
            if path == "/api/v5/account/leverage-info" and "ccy" in params:
                return [{"lever": state["margin"]}]
            return []

        gw.http.get = fake_get_t1
        gw.http.post = fake_post
        res1 = await gw.ensure_open_cross_leverage(
            base_ccy="ALGO", perp_symbol="ALGO-USDT-SWAP", target_perp_leverage=10, target_margin_leverage=10
        )
        assert res1 == {"perp": 10, "margin": 10}
        assert len(posted) == 2
        assert posted[0][1] == {"instId": "ALGO-USDT-SWAP", "lever": "10", "mgnMode": "cross"}
        assert posted[1][1] == {"ccy": "ALGO", "lever": "10", "mgnMode": "cross"}

        # Case 2: Tier 2 (WLFI margin 9.09x) -> maximizes integer leverage inside tier to 9x, and perp 3x -> 10x
        posted.clear()
        state["perp"] = "3"
        state["margin"] = "8"

        async def fake_get_t2(path, params=None, auth=False):
            if path == "/api/v5/account/balance":
                return [{"details": [{"ccy": "WLFI", "liab": "165000"}]}]
            if path == "/api/v5/account/positions":
                return [{"instId": "WLFI-USDT-SWAP", "mgnMode": "cross", "pos": "15149"}]
            if path == "/api/v5/public/position-tiers" and params["instType"] == "SWAP":
                return [{"tier": "1", "maxSz": "37500", "maxLever": "10"}]
            if path == "/api/v5/public/position-tiers" and params["instType"] == "MARGIN":
                return [
                    {"tier": "1", "maxSz": "150000", "maxLever": "10"},
                    {"tier": "2", "maxSz": "250000", "maxLever": "9.09"},
                ]
            if path == "/api/v5/public/instruments" and params["instType"] == "SWAP":
                return [{"instId": "WLFI-USDT-SWAP", "lever": "10", "ctVal": "1"}]
            if path == "/api/v5/public/instruments" and params["instType"] == "MARGIN":
                return [{"instId": "WLFI-USDT", "lever": "10"}]
            if path == "/api/v5/account/leverage-info" and "instId" in params:
                return [{"lever": state["perp"]}]
            if path == "/api/v5/account/leverage-info" and "ccy" in params:
                return [{"lever": state["margin"]}]
            return []

        gw.http.get = fake_get_t2
        for _ in range(2):  # The second time nothing is left to change.
            res2 = await gw.ensure_open_cross_leverage(
                base_ccy="WLFI", perp_symbol="WLFI-USDT-SWAP", target_perp_leverage=10, target_margin_leverage=10
            )
            assert res2 == {"perp": 10, "margin": 9}
        logger.remove(sink)
        assert lines == [
            "OKX leverage set: ALGO perp 5x -> 10x",
            "OKX leverage set: ALGO borrow 5x -> 10x",
            "OKX leverage set: WLFI perp 3x -> 10x",
            "OKX leverage set: WLFI borrow 8x -> 9x",
        ]
        assert len(posted) == 2
        assert posted[0][1] == {"instId": "WLFI-USDT-SWAP", "lever": "10", "mgnMode": "cross"}
        assert posted[1][1] == {"ccy": "WLFI", "lever": "9", "mgnMode": "cross"}

    asyncio.run(run())
