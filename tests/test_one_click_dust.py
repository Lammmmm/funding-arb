"""One-click close and automatic sweep with an in-memory OKX account."""

import asyncio
import time
from decimal import Decimal as D
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from test_one_click_close import _FakeCloseTestGateway
from test_portfolio_dust import DEBT, Account

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import AppConfig, SystemConfig, TaskTargetConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    TaskState,
    VenueId,
)
from funding_arb.core.types import FillEvent
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.server.app import create_app

CLOSE = "/api/portfolio/close-now?venue=okx"
PAIR = dict(spot_symbol="BERA-USDT", perp_symbol="BERA-USDT-SWAP", direction="negative")


@pytest.fixture
def console(tmp_path):
    account = Account()

    def gateway(config, creds, bus):
        gw = OkxExchangeGateway(config, creds, bus)
        gw.http.get, gw.http.post = account.get, account.post
        fake = _FakeCloseTestGateway(config, creds, bus)
        for attr in (
            "connect",
            "get_orderbook",
            "get_account_health",
            "configure_account_for_arb",
            "subscribe_market_data",
            "subscribe_private_streams",
            "get_borrow_rate",
        ):
            setattr(gw, attr, getattr(fake, attr))
        gw.get_open_orders = AsyncMock(return_value=[])
        gw.fake = fake
        normal_place = gw.place_order

        async def place(req, **kwargs):
            if req.tag == "arbdust":
                return await normal_place(req, **kwargs)
            return await fake.place_order(req)

        gw.place_order = place
        gw.get_order = lambda *args, **kw: (
            fake.get_order(*args, **kw)
            if fake.placed_orders
            else OkxExchangeGateway.get_order(gw, *args, **kw)
        )
        gw.cancel_order = fake.cancel_order
        gw.amend_order = fake.amend_order

        async def reflect(fill):
            if fill.inst_type == InstrumentType.PERP:
                account.size = None
            else:
                account.spot, account.debt = "-" + DEBT, DEBT

        bus.subscribe(FillEvent, reflect)
        return gw

    app = create_app(
        db_path=tmp_path / "test.sqlite",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=gateway,
        portfolio_gateway_factory=gateway,
        dashboard_token="",
    )
    with TestClient(app) as client:
        yield client, account


def finish(client, response):
    assert response.status_code == 200, response.text
    tid = response.json()["task_id"]
    for _ in range(100):
        close = next(t for t in client.get("/api/tasks").json() if t["task_id"] == tid)
        if close["close_verification"]["status"] != "pending":
            return close
        time.sleep(0.05)
    pytest.fail(str(close))


def test_bera_below_minimum_keeps_original_order_state_and_sweeps(console):
    client, account = console
    patrol, told = client.app.state.runtimes[VenueId.OKX].position_manager, []
    patrol.expect_leg_change = lambda ccy, sec=60: told.append((ccy, sec, len(account.writes)))
    r = client.post(CLOSE + "&auto_cleanup=true", json=dict(PAIR, target_base_qty="0.3"))
    close = finish(client, r)
    assert told == [("BERA", 60, 0), ("BERA", 30, 3)]  # Before its first and after its last order.
    audit = close["close_verification"]
    assert audit["status"] == "flat", (audit, close["last_error"], close["state_reason"])
    assert close["state"] == "HALTED" and not close["target_reached"]
    assert len(account.writes) == 3
    assert len(audit["cleanup_steps"]) == 3
    assert not account.size and not account.spot and account.debt == "0"
    assert (
        client.post(
            CLOSE + "&auto_cleanup=true", json=dict(PAIR, target_base_qty="0.3")
        ).status_code
        == 400
    )
    assert len(account.writes) == 3


@pytest.mark.parametrize(("extra", "qty"), [("", "0.3"), ("&auto_cleanup=true", "0.1")])
def test_legacy_or_partial_target_is_read_only(console, extra, qty):
    client, account = console
    result = finish(client, client.post(CLOSE + extra, json=dict(PAIR, target_base_qty=qty)))
    assert not result["close_verification"].get("auto_cleanup")
    assert not account.writes


def test_repay_error_is_visible_and_never_replayed(console):
    client, account = console
    account.simulate_error = True
    result = finish(
        client, client.post(CLOSE + "&auto_cleanup=true", json=dict(PAIR, target_base_qty="0.3"))
    )
    audit = result["close_verification"]
    assert audit["status"] == "unknown" and "自动清理中止" in audit["message"]
    assert audit["debt_base"] == DEBT
    assert len(account.writes) == 1 and account.size == "3"


def test_pending_order_blocks_all_writes(console):
    client, account = console
    account.pending = True
    audit = finish(
        client, client.post(CLOSE + "&auto_cleanup=true", json=dict(PAIR, target_base_qty="0.3"))
    )["close_verification"]
    assert audit["status"] == "unknown" and "挂单" in audit["message"]
    assert not account.writes


@pytest.mark.parametrize("stop", [True, False])
def test_normal_close_with_remaining_debt_or_manual_stop(console, stop):
    client, account = console
    account.spot = "-10.6095499628924584"
    account.debt = account.spot[1:]
    account.size = "103"
    r = client.post(CLOSE + "&auto_cleanup=true", json=dict(PAIR, target_base_qty="10.3"))
    tid = r.json()["task_id"]
    managed = client.app.state.supervisor._active_tasks[tid]
    fake = managed.engine.gateway.fake
    for _ in range(100):
        if fake.placed_orders:
            break
        time.sleep(0.02)
    assert fake.placed_orders
    if stop:
        assert client.post(f"/api/tasks/{tid}/stop").status_code == 200
        assert not account.writes
        return
    asyncio.run_coroutine_threadsafe(
        fake.emit_maker_fill(fake.placed_orders[0].client_order_id, D("10.3")),
        managed.runner.get_loop(),
    ).result(timeout=3)
    close = finish(client, r)
    assert close["state"] == "COMPLETED", close["stop_reason"]
    audit = close["close_verification"]
    assert audit["status"] == "flat", audit
    assert len(account.writes) == 2 and account.writes[0]["debtCcy"] == "BERA"


@pytest.mark.parametrize("extra", [True, False])
def test_task_close_requires_exclusive_ownership(console, extra):
    client, account = console
    sup = client.app.state.supervisor

    async def seed():
        cfg = AppConfig(
            system=SystemConfig(env=Environment.DEMO),
            task=TaskTargetConfig(
                task_id="bera-open",
                symbol_base="BERA",
                action=ArbAction.OPEN,
                target_base_qty=D("0.3"),
                **PAIR,
            ),
        )
        await sup.state_store.save_task_config(
            "bera-open",
            cfg.model_dump_json(),
            state=TaskState.COMPLETED,
            venue=VenueId.OKX,
            spot_symbol=PAIR["spot_symbol"],
            perp_symbol=PAIR["perp_symbol"],
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
        )
        for spot in [True, False]:
            await sup.state_store.save_fill(
                "bera-open",
                FillEvent(
                    fill_id=f"f{spot}",
                    client_order_id=f"c{spot}",
                    exchange_order_id=f"e{spot}",
                    venue=VenueId.OKX,
                    symbol=PAIR["spot_symbol" if spot else "perp_symbol"],
                    inst_type=InstrumentType.MARGIN if spot else InstrumentType.PERP,
                    leg_type=LegType.SPOT if spot else LegType.PERP,
                    leg_role=LegRole.MAKER if spot else LegRole.TAKER,
                    side=OrderSide.SELL if spot else OrderSide.BUY,
                    fill_price=D("0.06"),
                    fill_qty_base=D(DEBT if spot and not extra else "0.3"),
                    fee=D(0),
                    fee_ccy="USDT",
                    is_maker=spot,
                ),
            )

    client.portal.call(seed)
    response = client.post("/api/tasks/bera-open/close-now?venue=okx&auto_cleanup=true")
    result = finish(client, response)
    if extra:
        assert not account.writes
        assert not result["close_verification"].get("auto_cleanup")
    else:
        assert result["close_verification"]["status"] == "flat", result["close_verification"]
        assert len(account.writes) == 3
        opened = next(t for t in client.get("/api/tasks").json() if t["task_id"] == "bera-open")
        assert opened["remaining_close_qty_base"] == "0"


def test_positive_close_uses_reduce_only_buy_and_converts_only_spot(console):
    client, account = console
    account.debt, account.spot, account.size = "0", "9.754400337107542", "-3"
    original = account.post

    async def post(path, *, body, **kwargs):
        if path.endswith("/order"):
            assert body["side"] == "buy" and body["reduceOnly"] is True and body["sz"] == "3"
            account.writes.append(body)
            account.size = None
            return [dict(ordId="1", sCode="0")]
        return await original(path, body=body, **kwargs)

    account.post = post
    r = client.post(
        CLOSE + "&auto_cleanup=true", json=dict(PAIR, direction="positive", target_base_qty="0.3")
    )
    audit = finish(client, r)["close_verification"]
    assert audit["status"] == "flat", audit
    assert len(account.writes) == 2 and account.writes[-1]["fromCcy"] == ["BERA"]


def test_conversion_rejection_retains_spot_and_restart_does_not_replay(console):
    from funding_arb.core.exceptions import GatewayError

    client, account = console
    original = account.post

    async def post(path, *, body, **kwargs):
        if path.endswith("/easy-convert"):
            account.writes.append(body)
            raise GatewayError("conversion rejected")
        return await original(path, body=body, **kwargs)

    account.post = post
    r = client.post(CLOSE + "&auto_cleanup=true", json=dict(PAIR, target_base_qty="0.3"))
    close = finish(client, r)
    audit = close["close_verification"]
    assert len(account.writes) == 3
    assert audit["status"] == "unknown" and "conversion rejected" in audit["message"]
    assert audit["spot_base"] == account.spot and audit["debt_base"] == "0"
    assert audit["perp_base"] == "0" and len(audit["cleanup_steps"]) == 2
    sup = client.app.state.supervisor

    async def interrupted_check():
        await sup.state_store.save_close_audit(
            close["task_id"],
            scope="portfolio",
            allocations={},
            result={"auto_cleanup": True, "status": "pending"},
        )
        await sup.startup()
        return await sup.state_store.load_close_audit(close["task_id"])

    recovered = client.portal.call(interrupted_check)
    assert recovered["status"] == "interrupted" and len(account.writes) == 3
