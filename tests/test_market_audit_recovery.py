"""Delayed trade evidence must recover without duplicate orders or stopping peer loops."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D, ROUND_CEILING
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.core.enums import InstrumentType, OrderSide
from funding_arb.core.exceptions import ReconciliationPendingError
from funding_arb.core.types import FillEvent
from funding_arb.execution.market_snipe import MarketSnipeEngine, MarketSnipeRequest
from funding_arb.risk.global_risk import CapitalReservationManager, GlobalRiskConfig
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.market_snipe import MarketSnipeRisk
from funding_arb.storage.market_snipe import MarketSnipeStore
from test_market_concurrency import until
from test_market_snipe import FakeGateway, finish_task


async def setup(tmp_path, *, coins=("SOL",), price="100", target="500", rounding=False):
    gw = FakeGateway()
    gw.price = D(price)
    gw.list_usdt_margin_markets = AsyncMock(return_value={c + "-USDT" for c in coins})
    metadata = gw.get_instrument_meta

    async def meta(symbol, kind):
        result = replace(await metadata(symbol, kind), base_ccy=symbol.split("-")[0])
        return replace(result, lot_size=D(".001"), min_size=D(".001")) if kind != InstrumentType.PERP else result

    async def position(symbol, kind):
        return sum((s.filled_qty_base * (1 if s.side == OrderSide.BUY else -1)
                    for s in gw.states.values() if s.symbol == symbol), D(0))

    gw.get_instrument_meta, gw.get_net_position_base = meta, position
    if rounding:
        fill = gw._fill

        async def rounded(req, state, qty, terminal):
            if req.side == OrderSide.SELL:
                qty = qty.quantize(D(".001"), rounding=ROUND_CEILING)
            await fill(req, state, qty, terminal)

        gw._fill = rounded
    ledger = RiskLedger(tmp_path / "risk.sqlite")
    cfg = GlobalRiskConfig()
    risk = MarketSnipeRisk(
        gate=SimpleNamespace(v2_risk_ledger=ledger), reservations=CapitalReservationManager(),
        risk_config_provider=lambda: cfg,
    )
    risk.prepare = AsyncMock()

    async def authorize(t, *args):
        if cfg.pause_new_tasks:
            raise AdmissionDenied("全局已暂停开仓")
        if engine.reconcile_blocked:
            raise ReconciliationPendingError("等待其他任务成交对账")

    risk.authorize = AsyncMock(side_effect=authorize)
    risk.validate_entry = lambda *args: None
    engine = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "tasks.sqlite"), gateway_provider=AsyncMock(return_value=gw),
        risk=risk, confirmation_timeout_ms=500,
    )
    await engine.initialize()
    tasks = []
    for coin in coins:
        snap = await engine.create(MarketSnipeRequest(ccy=coin, target_notional_usdt=D(target), retry_interval_ms=100))
        tasks.append(engine.tasks[snap["task_id"]])
    return engine, gw, risk, ledger, cfg, tasks


@pytest.mark.asyncio
async def test_quote_rounding_completes_without_rounding_away_actual_amount(tmp_path):
    engine, gw, risk, ledger, _, (t,) = await setup(tmp_path, price=".067", rounding=True)
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap
        assert snap["successes"] == 1 and snap["completed_with_dust"]
        assert t.spot_notional == D("500.000029")  # Keep the real one-base-lot quote remainder.
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == [D(500)]
        assert abs(t.acc.confirmed_net_exposure_base) < t.perp_meta.lot_size
        assert not engine.reconcile_blocked and not ledger.has_owner(t.task_id)
    finally:
        await engine.shutdown()
        ledger.unlock_executor()


@pytest.mark.asyncio
async def test_real_overshoot_still_blocks_and_counts_the_filled_entry(tmp_path):
    engine, gw, risk, ledger, _, (t,) = await setup(tmp_path, price=".067")
    original = gw._fill

    async def excessive(req, state, qty, terminal):
        if req.side == OrderSide.SELL:
            qty += D("1")
        await original(req, state, qty, terminal)

    gw._fill = excessive
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] != "completed" and "超出目标" in snap["failure_reason"]
        assert snap["successes"] == 1
        assert len([r for r in gw.requests if r.side == OrderSide.SELL]) == 1
    finally:
        await engine.shutdown()
        ledger.unlock_executor()


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True])
async def test_delayed_fills_recover_readonly_and_peer_loops_continue(tmp_path, restart):
    coins = ("SOL",) if restart else ("SOL", "ETH", "BTC")
    engine, gw, risk, ledger, cfg, tasks = await setup(tmp_path, coins=coins)
    t = tasks[0]
    ready = False
    publish, get_fills = gw.event_bus.publish, gw.get_order_fills

    async def drop_slow_trades(event):
        if not (isinstance(event, FillEvent) and event.symbol.startswith("SOL-")):
            await publish(event)

    async def delayed(symbol, kind, **kwargs):
        if symbol.startswith("SOL-") and not ready:
            return []
        return await get_fills(symbol, kind, **kwargs)

    gw.event_bus.publish, gw.get_order_fills = drop_slow_trades, delayed
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "reconciling" and engine.reconcile_blocked
        assert t.successes == 1 and len(gw.requests) == 2
        # Reserve a durable financial budget: unresolved evidence must retain it.
        with ledger.transaction() as db:
            db.execute("INSERT INTO task_reservations VALUES (?,?,?,?,?)", (t.task_id, None, t.ccy, "500", 1))
        if restart:
            await engine.shutdown()
            ledger.unlock_executor()
            engine = MarketSnipeEngine(store=engine.store, gateway_provider=AsyncMock(return_value=gw), risk=risk)
            await engine.initialize()
            t = engine.tasks[t.task_id]
        else:
            await asyncio.gather(*(engine.control(other.task_id, "start") for other in tasks[1:]))
            await until(lambda: all(other.status == "waiting_reconcile" for other in tasks[1:]))
            assert all(other.control == "run" and not other.runner.done() for other in tasks[1:])
            assert len(gw.requests) == 2
        await engine.reconcile_inactive()
        assert t.status == "reconciling" and ledger.has_owner(t.task_id)
        ready = True
        count = len(gw.requests)
        await engine.reconcile_inactive()
        assert t.status == "completed", t.snapshot()
        assert len([r for r in gw.requests if r.symbol.startswith("SOL-")]) == count == 2
        assert t.successes == 1 and all(o.audited for o in t.orders.values())
        assert not engine.reconcile_blocked and not ledger.has_owner(t.task_id)
        if not restart:
            await asyncio.wait_for(asyncio.gather(*(other.runner for other in tasks[1:])), 6)
            assert all(other.status == "completed" for other in tasks)
        await engine.reconcile_inactive()
        # Native evidence and success counts do not grow on repeated recovery.
        assert t.successes == 1 and t.spot_notional == t.hedged_notional == D(500)
        assert len([r for r in gw.requests if r.symbol.startswith("SOL-")]) == 2
    finally:
        await engine.shutdown()
        ledger.unlock_executor()


@pytest.mark.asyncio
async def test_global_stop_still_takes_precedence_over_reconciliation_wait(tmp_path):
    ledger = RiskLedger(tmp_path / "risk.sqlite")
    cfg = GlobalRiskConfig()
    risk = MarketSnipeRisk(gate=SimpleNamespace(v2_risk_ledger=ledger), reservations=None,
                          risk_config_provider=lambda: cfg, blocked_provider=lambda _: True)
    t = SimpleNamespace(task_id="peer")
    with pytest.raises(ReconciliationPendingError):
        await risk.authorize(t, D(500), D(520), D(100), D(100))
    cfg.pause_new_tasks = True
    with pytest.raises(AdmissionDenied, match="全局已暂停"):
        await risk.authorize(t, D(500), D(520), D(100), D(100))


@pytest.mark.asyncio
async def test_late_real_fill_notional_is_rechecked_after_snapshot_completion(tmp_path):
    engine, gw, risk, ledger, _, (t,) = await setup(tmp_path)
    publish = gw.event_bus.publish

    async def snapshots_only(event):
        if isinstance(event, FillEvent):
            if event.side == OrderSide.SELL:
                gw.fills[event.client_order_id] = [replace(event, fill_price=D("101"))]
            return
        await publish(event)

    gw.event_bus.publish = snapshots_only
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] != "completed" and "超出目标" in snap["failure_reason"], snap
        assert t.spot_notional == D(505) and t.successes == 1
        assert len([r for r in gw.requests if r.side == OrderSide.SELL]) == 1
    finally:
        await engine.shutdown()
        ledger.unlock_executor()


@pytest.mark.asyncio
async def test_missing_durable_baseline_never_releases_a_filled_tasks_budget(tmp_path):
    engine, gw, risk, ledger, _, (t,) = await setup(tmp_path)
    try:
        await engine.control(t.task_id, "start")
        assert (await finish_task(engine, t))["status"] == "completed"
        with ledger.transaction() as db:
            db.execute("INSERT INTO task_reservations VALUES (?,?,?,?,?)", (t.task_id, None, t.ccy, "500", 1))
        t.status, t.control, t.baseline_spot = "reconciling", "pause", None
        before = len(gw.requests)
        await engine.reconcile_task(t.task_id)
        assert t.status == "reconciling" and engine.reconcile_blocked
        assert ledger.has_owner(t.task_id) and len(gw.requests) == before
    finally:
        await engine.shutdown()
        ledger.unlock_executor()
