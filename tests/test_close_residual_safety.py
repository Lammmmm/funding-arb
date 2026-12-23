"""Account-level close and orphaned-inventory regression cases (VVV incident)."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import AppConfig, ExchangeConfig, SystemConfig, TaskTargetConfig
from funding_arb.core.enums import (
    ArbAction, ArbDirection, Environment, InstrumentType, LegRole, LegType,
    OrderSide, TaskState, VenueId,
)
from funding_arb.core.types import FillEvent, FundingSnapshot, PerpPositionSnapshot, SpotBalanceSnapshot
from funding_arb.monitor.push_center import PushCenter
from funding_arb.server.app import create_app
from funding_arb.server.portfolio import OkxPortfolioService, aggregate_arb_portfolio
from funding_arb.server.supervisor import TaskSupervisor
from funding_arb.storage.state_store import SqliteStateStore
from test_one_click_close import _FakeCloseTestGateway
from test_server_supervisor_and_api import _SpyNotifier


CREDS = ExchangeCredentials("test", "test", "test", simulated=True)


def summary(spot="50.752556", perp="0", price="25.4"):
    return aggregate_arb_portfolio(
        venue=VenueId.OKX, env=Environment.DEMO, simulated=True, health=None,
        balances={"VVV": SpotBalanceSnapshot(
            venue=VenueId.OKX, ccy="VVV", equity_base=D(spot),
            cash_balance_base=D(spot), liability_base=max(D(0), -D(spot)),
            equity_usd=D(spot)*D(price),
        )},
        swap_positions=[PerpPositionSnapshot(
            venue=VenueId.OKX, symbol="VVV-USDT-SWAP", base_ccy="VVV",
            quote_ccy="USDT", position_base=D(perp), mark_price=D(price),
        )] if D(perp) else [],
        funding_map={"VVV-USDT-SWAP": FundingSnapshot(
            venue=VenueId.OKX, symbol="VVV-USDT-SWAP", funding_rate=D("0.001"),
            predicted_rate=None, next_funding_ts_ms=0,
        )}, borrow_map={}, fallback_prices={"VVV": D(price)},
    )


def test_orphan_spot_included_in_delta_without_invented_funding_income():
    s = summary()
    p = s.pairs[0]
    assert p.spot_base == "50.752556"
    assert p.perp_base == "0"
    assert p.position_status == "single_leg" and p.delta_warning
    assert "未对冲" in p.position_warning
    assert p.net_apr_pct is None
    assert p.recommended_close_qty_base == "0"
    assert D(s.total_net_delta_usdt) == D("1289.11")


@pytest.mark.parametrize("spot,perp,status", [
    ("0", "-50.6", "single_leg"), ("-50.6", "0", "single_leg"),
    ("50.6", "50.6", "same_direction"), ("50.7", "-50.6", "paired"),
])
def test_all_position_shapes_remain_visible(spot, perp, status):
    p = summary(spot, perp).pairs[0]
    assert p.position_status == status
    if status != "paired":
        assert p.delta_warning and p.recommended_close_qty_base == "0"


def test_unknown_price_is_warning_and_tiny_tail_is_ignored():
    assert summary(price="0").pairs[0].delta_warning
    assert "价格未知" in summary(price="0").pairs[0].position_warning
    assert summary(spot="50", perp="-40", price="0").pairs[0].delta_warning
    assert summary(spot="0.000001").pairs == []
    assert summary(spot="0").pairs == []


@pytest.mark.asyncio
async def test_exposure_alarm_independent_of_risk_toggle_rings_once_and_recovers():
    spy, clock = _SpyNotifier(), [0.0]
    svc = OkxPortfolioService(
        env=Environment.DEMO, simulated=True, credentials_provider=lambda: CREDS,
        notifier=PushCenter(spy, clock=lambda: clock[0]), risk_alert_enabled=False,
    )

    async def watch(seconds, value):
        svc.get_portfolio_snapshot = AsyncMock(return_value=value)
        for _ in range(seconds // 15):
            await svc.check_exposure_and_alert_once()
            clock[0] += 15

    naked = summary(spot="-100", perp="0")
    size = abs(D(naked.pairs[0].net_delta_usdt))
    assert size > 500
    await watch(30, naked)
    assert not spy.alerts  # a hedge still settling is not an incident
    await watch(3600, naked)
    assert len(spy.alerts) == 1 and "VVV" in spy.alerts[0][0]
    await watch(15, summary(spot="0"))
    assert len(spy.alerts) == 2 and spy.alerts[1][0].startswith("✅")
    await watch(3600, naked)
    assert len(spy.alerts) == 3  # a new incident rings again

    # A running task may hold its configured gap without ringing.
    await watch(15, summary(spot="0"))
    svc.exposure_allowances = lambda: {"VVV": SimpleNamespace(hard_max_unhedged_usdt=size + 1)}
    await watch(3600, naked)
    assert len(spy.alerts) == 4 and spy.alerts[3][0].startswith("✅")

    await svc.start()
    svc.set_risk_monitor(False)
    assert svc._exposure_monitor_task is not None and not svc._exposure_monitor_task.done()
    await svc.close()


class VvvGateway(_FakeCloseTestGateway):
    def __init__(self, cfg, creds, bus, positions):
        super().__init__(cfg, creds, bus)
        self.positions = positions
        for kind in (InstrumentType.SPOT, InstrumentType.PERP):
            old = self._meta_cache[("STRK-USDT-SWAP" if kind == InstrumentType.PERP else "STRK-USDT", kind)]
            symbol = "VVV-USDT-SWAP" if kind == InstrumentType.PERP else "VVV-USDT"
            self._meta_cache[(symbol, kind)] = replace(
                old, symbol=symbol, base_ccy="VVV", tick_size=D("0.001"),
                contract_val=D("0.1") if kind == InstrumentType.PERP else D(1),
                lot_size=D(1) if kind == InstrumentType.PERP else D("0.0001"),
                min_size=D(1) if kind == InstrumentType.PERP else D("0.0001"),
            )
        bus.subscribe(FillEvent, self.apply_fill)

    async def apply_fill(self, f):
        key = "perp" if f.inst_type == InstrumentType.PERP else "spot"
        self.positions[key] += f.fill_qty_base * (1 if f.side == OrderSide.BUY else -1)
        if f.fee_ccy == "VVV":
            self.positions[key] -= f.fee

    async def get_net_position_base(self, symbol, kind):
        return self.positions["perp" if kind == InstrumentType.PERP else "spot"]


async def seed_open(store, task_id, qty, *, spot_qty=None):
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO), exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(task_id=task_id, symbol_base="VVV", spot_symbol="VVV-USDT",
                             perp_symbol="VVV-USDT-SWAP", direction=ArbDirection.POSITIVE,
                             action=ArbAction.OPEN, target_base_qty=D(qty)),
    )
    await store.save_task_config(
        task_id, cfg.model_dump_json(), state=TaskState.COMPLETED, venue=VenueId.OKX,
        spot_symbol="VVV-USDT", perp_symbol="VVV-USDT-SWAP", direction=ArbDirection.POSITIVE,
        action=ArbAction.OPEN, maker_leg=LegType.SPOT,
    )
    for kind, role, side, amount in [
        (InstrumentType.SPOT, LegRole.MAKER, OrderSide.BUY, spot_qty or qty),
        (InstrumentType.PERP, LegRole.TAKER, OrderSide.SELL, qty),
    ]:
        await store.save_fill(task_id, FillEvent(
            fill_id=f"{task_id}-{kind.value}", client_order_id=f"{task_id}-{kind.value}",
            exchange_order_id=f"ex-{task_id}-{kind.value}", venue=VenueId.OKX,
            symbol="VVV-USDT-SWAP" if kind == InstrumentType.PERP else "VVV-USDT",
            inst_type=kind, leg_type=LegType.PERP if kind == InstrumentType.PERP else LegType.SPOT,
            leg_role=role, side=side, fill_price=D("25.4"), fill_qty_base=D(amount),
            fee=D(0), fee_ccy="USDT", is_maker=role == LegRole.MAKER,
        ))
    return cfg


def test_portfolio_close_covers_two_sources_and_persists_residual_check(tmp_path: Path):
    positions = {"spot": D("145.652556"), "perp": D("-145.5")}
    gateways = []
    spy = _SpyNotifier()
    def factory(cfg, creds, bus):
        gw = VvvGateway(cfg, creds, bus, positions)
        gateways.append(gw)
        return gw
    db = tmp_path / "multi.sqlite3"
    async def seed():
        store = SqliteStateStore(db)
        await store.initialize()
        await seed_open(store, "old-open", "50.6", spot_qty="50.66958")
        await seed_open(store, "new-open", "94.9", spot_qty="94.982976")
        await store.close()
    asyncio.run(seed())
    app = create_app(db_path=db, server_env=Environment.DEMO, dashboard_token="",
                     credentials_provider=lambda: CREDS, gateway_factory=factory, notifier=spy)
    with TestClient(app) as client:
        body = dict(spot_symbol="VVV-USDT", perp_symbol="VVV-USDT-SWAP", direction="positive",
                    target_base_qty="145.5", notional_usdt="3695.7")
        r = client.post("/api/portfolio/close-now", json=body)
        assert r.status_code == 200, r.text
        tid = r.json()["task_id"]
        assert r.json()["target_base_qty"] == "145.5"
        assert r.json()["close_verification"]["allocations"] == {"old-open": "50.6", "new-open": "94.9"}
        assert client.post("/api/portfolio/close-now", json=body).status_code == 409
        managed = app.state.supervisor._active_tasks[tid]
        async def fill_all():
            gw = managed.engine.gateway
            # Feed actual Maker slices; Taker fills are emitted synchronously by the fake gateway.
            for _ in range(200):
                if managed.done:
                    return
                pending = [o for o in gw._open_orders.values() if not o.status.is_terminal]
                for order in pending:
                    await gw.emit_maker_fill(order.client_order_id, order.qty_base - order.filled_qty_base)
                await asyncio.sleep(0.03)
            raise AssertionError("close did not settle")
        asyncio.run_coroutine_threadsafe(fill_all(), managed.runner.get_loop()).result(timeout=10)
        snap = client.get("/api/tasks").json()
        close = next(r for r in snap if r["task_id"] == tid)
        assert close["state"] == "COMPLETED"
        assert close["close_verification"]["status"] == "ignored_tail"
        assert D(close["close_verification"]["spot_base"]) == D("0.152556")
        assert positions["perp"] == 0
        for source_id in ("old-open", "new-open"):
            assert next(r for r in snap if r["task_id"] == source_id)["remaining_close_qty_base"] == "0"
        assert not any("平仓未清空" in title for title, _, _ in spy.alerts)
        # Retrying a stale UI close after external/perp close cannot sell the spot blindly.
        before = sum(len(g.placed_orders) for g in gateways)
        assert client.post("/api/portfolio/close-now", json=body).status_code == 400
        assert sum(len(g.placed_orders) for g in gateways) == before
    async def verify_restart():
        store = SqliteStateStore(db)
        await store.initialize()
        assert (await store.load_close_audit(tid))["status"] == "ignored_tail"
        sup = TaskSupervisor(state_store=store, state_db_path=db, server_env=Environment.DEMO, simulated=True,
                             credentials_provider=lambda: CREDS)
        await sup.startup()
        for r in await sup.list_tasks():
            if r.task_id in ("old-open", "new-open"):
                assert r.remaining_close_qty_base == "0"
        await sup.shutdown()
    asyncio.run(verify_restart())


@pytest.mark.asyncio
async def test_failed_verification_is_durable_and_pending_check_recovered(tmp_path):
    store = SqliteStateStore(tmp_path / "audit.db")
    await store.initialize()
    cfg = await seed_open(store, "original", "1")
    cfg = cfg.model_copy(update={"task": cfg.task.model_copy(update={"action": ArbAction.CLOSE})})
    await store.save_close_audit("original", scope="portfolio", allocations={})
    broken = AsyncMock()
    broken.get_net_position_base.side_effect = RuntimeError("exchange read failed")
    spy = _SpyNotifier()
    sup = TaskSupervisor(state_store=store, state_db_path=tmp_path / "audit.db",
                         server_env=Environment.DEMO, simulated=True, credentials_provider=lambda: CREDS,
                         notifier=spy, gateway_factory=lambda *args: broken)
    await sup._verify_close_result(cfg, TaskState.COMPLETED)
    audit = await store.load_close_audit("original")
    assert audit["status"] == "unknown" and "不能确认" in audit["message"]
    assert spy.alerts
    # Restart must revisit an interrupted check, even without an active engine.
    await store.save_close_audit("original", scope="portfolio", allocations={})
    await sup.startup()
    assert (await store.load_close_audit("original"))["status"] == "unknown"
    await sup.shutdown()


@pytest.mark.asyncio
async def test_partial_aggregate_close_consumes_only_confirmed_fills(tmp_path):
    store = SqliteStateStore(tmp_path / "partial.db")
    await store.initialize()
    cfg = await seed_open(store, "source-a", "50")
    await seed_open(store, "source-b", "100")
    close_cfg = cfg.model_copy(update={"task": cfg.task.model_copy(update={
        "task_id": "aggregate", "action": ArbAction.CLOSE, "target_base_qty": D("150"),
    })})
    await store.save_task_config(
        "aggregate", close_cfg.model_dump_json(), state=TaskState.HALTED,
        venue=VenueId.OKX, spot_symbol="VVV-USDT", perp_symbol="VVV-USDT-SWAP",
        direction=ArbDirection.POSITIVE, action=ArbAction.CLOSE, maker_leg=LegType.SPOT,
    )
    await store.save_close_audit("aggregate", scope="portfolio", allocations={"source-a": "50", "source-b": "100"})
    sup = TaskSupervisor(state_store=store, state_db_path=tmp_path / "partial.db",
                         server_env=Environment.DEMO, simulated=True, credentials_provider=lambda: CREDS)
    assert (await sup.get_task_snapshot("source-a")).remaining_close_qty_base == "50"
    for kind, side, qty in [(InstrumentType.SPOT, OrderSide.SELL, "90"),
                            (InstrumentType.PERP, OrderSide.BUY, "75")]:
        await store.save_fill("aggregate", FillEvent(
            fill_id=kind.value, client_order_id=kind.value, exchange_order_id=kind.value,
            venue=VenueId.OKX, symbol="VVV-USDT-SWAP" if kind == InstrumentType.PERP else "VVV-USDT",
            inst_type=kind, leg_type=LegType.PERP if kind == InstrumentType.PERP else LegType.SPOT,
            leg_role=LegRole.TAKER if kind == InstrumentType.PERP else LegRole.MAKER,
            side=side, fill_price=D("25.4"), fill_qty_base=D(qty), fee=D(0), fee_ccy="USDT",
            is_maker=kind == InstrumentType.SPOT,
        ))
    # Only 75 paired fills count; the extra 15 sold spot remains a visible imbalance.
    assert (await sup.get_task_snapshot("source-a")).remaining_close_qty_base == "25"
    assert (await sup.get_task_snapshot("source-b")).remaining_close_qty_base == "50"
    await store.close()


@pytest.mark.parametrize("spot,perp,visible", [
    ("9.999999", "0", False), ("-9.999999", "0", False),
    ("0", "9.999999", False), ("0", "-9.999999", False),
    ("10", "0", True), ("-10", "0", True),
    ("0", "10", True), ("0", "-10", True),
    ("10.000001", "0", True), ("0", "-10.000001", True),
])
def test_single_leg_ignore_threshold_is_strict_and_direction_independent(spot, perp, visible):
    s = summary(spot=spot, perp=perp, price="1")
    assert bool(s.pairs) is visible
    if visible:
        assert s.pairs[0].delta_warning
    # Ignoring the row does not change real account delta accounting.
    assert D(s.total_net_delta_usdt) == (D(spot) + D(perp)).quantize(D("0.01"))


def test_small_paired_positions_are_not_hidden():
    assert summary(spot="0.1", perp="-0.1", price="1").pairs


@pytest.mark.asyncio
@pytest.mark.parametrize("size,rings", [("9.999999", 0), ("10", 0), ("50", 0), ("50.01", 1)])
async def test_single_leg_rings_only_above_fifty_and_only_when_it_lasts(size, rings):
    """10-50 U stays visible on the dashboard, but is not worth a push."""
    spy, clock = _SpyNotifier(), [0.0]
    svc = OkxPortfolioService(env=Environment.DEMO, simulated=True,
                              credentials_provider=lambda: CREDS,
                              notifier=PushCenter(spy, clock=lambda: clock[0]))
    svc.get_portfolio_snapshot = AsyncMock(return_value=summary(spot=size, price="1"))
    for elapsed in range(0, 180, 15):
        clock[0] = float(elapsed)
        await svc.check_exposure_and_alert_once()
    assert spy.alerts == []
    clock[0] = 180.0
    await svc.check_exposure_and_alert_once()
    assert len(spy.alerts) == rings
    await svc.close()


def test_portfolio_position_amounts_are_exact_signed_usdt_values():
    p = summary(spot="-828950590.6289238", perp="828000000", price="0.0000036").pairs[0]
    assert p.spot_notional_usdt == "-2984.22"
    assert p.spot_liability_usdt == "2984.22"
    assert p.perp_notional_usdt == "2980.80"
    assert p.net_delta_usdt == "-3.42"
    # Execution still receives base quantities, not display amounts.
    assert p.recommended_close_qty_base == "828000000"
    unknown = summary(spot="50", perp="-40", price="0").pairs[0]
    assert unknown.spot_notional_usdt is None and unknown.perp_notional_usdt is None
    assert unknown.spot_liability_usdt == "0.00"
