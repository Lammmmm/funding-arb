"""Cross-coin closes, account evidence and wire-time entry interlocks."""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from test_engine_simulation import SimulatedExchangeGateway, _book, _make_config
from test_market_funding_refresh import until
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import ArbAction, ArbDirection, OrderPurpose, OrderSide, OrderStatus, TaskState
from funding_arb.core.events import AsyncEventBus
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.risk.v2 import CloseActivity
from funding_arb.server.supervisor import TaskSupervisor


@pytest.fixture
def closing(okx_btc_spot_meta, okx_btc_perp_meta):
    cfg = _make_config(direction=ArbDirection.NEGATIVE, action=ArbAction.CLOSE)
    bus = AsyncEventBus()
    gw = SimulatedExchangeGateway(
        cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus,
        spot_meta=okx_btc_spot_meta, perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000", "60001"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010", "60011"),
    )
    close = ArbitrageExecutionEngine(cfg, gw, bus)
    close._taker_meta = okx_btc_perp_meta
    close._get_ref_price = lambda: D("60000")
    close.fsm._state = TaskState.RUNNING
    order = SimpleNamespace(client_order_id="resting", status=OrderStatus.OPEN, qty_base=D("1"), price=D("60000"))
    close._active_maker_order = order
    close._owned_orders["resting"] = SimpleNamespace(
        purpose=OrderPurpose.MAKER, submission_unknown=False, order=order,
    )
    managed = SimpleNamespace(config=cfg, engine=close, done=False, task_id="btc", stop_requested=False)
    sup = SimpleNamespace(_active_tasks={"btc": managed}, _close_generation=1)
    return close, lambda: TaskSupervisor.market_close_activity(sup)


def test_only_settled_passive_closes_are_compatible(closing):
    close, activity = closing
    initial = activity()
    assert initial.symbols == {"BTC"} and not initial.blocked
    close._owned_orders["resting"].submission_unknown = True
    assert activity().blocked
    close._owned_orders["resting"].submission_unknown = False
    close._active_maker_order.status = OrderStatus.CANCELING
    assert activity().blocked
    close._active_maker_order = None
    close._owned_orders.clear()
    close.fsm._state = TaskState.PAUSED_BASIS
    assert not activity().blocked and activity() != initial
    close.accumulator._maker_signed_base = D("0.00000001")
    assert not activity().blocked
    close.accumulator._maker_signed_base = D("0.01")
    assert activity().blocked
    close.accumulator._maker_signed_base = D("0")
    close.accumulator.lock_in_flight_hedge("pending", D("0.01"))
    assert activity().blocked
    close.accumulator.release_in_flight_hedge("pending")
    close._force_market_mode = True
    assert activity().blocked
    close._force_market_mode = False
    for state in (TaskState.HEDGING, TaskState.EMERGENCY_UNWIND, TaskState.PAUSED_RISK,
                  TaskState.TAIL_SWEEPING, TaskState.COMPLETED, TaskState.HALTED):
        close.fsm._state = state
        assert activity().blocked


@pytest.mark.asyncio
@pytest.mark.parametrize("race", ["none", "sampling", "wire", "hedging"])
async def test_parallel_entry_requires_current_close_evidence(tmp_path, monkeypatch, closing, race):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    close, activity = closing
    engine.risk.close_provider = activity
    original_get = gw.http.get
    original_place = gw.place_order
    changed = False

    def fill_and_hedge():
        nonlocal changed
        changed = True
        close.accumulator._gross_maker_filled_base += D("0.01")
        close.accumulator._gross_taker_filled_base += D("0.01")

    async def get(path, params=None, **kwargs):
        rows = await original_get(path, params=params, **kwargs)
        if path.endswith("/trade/orders-pending"):
            return [{"instId": "BTC-USDT", "clOrdId": "resting"}]
        if race == "sampling" and not changed and path.endswith("/account/balance"):
            fill_and_hedge()
        return rows

    async def place(req, **kwargs):
        if req.side == OrderSide.SELL and race == "wire" and not changed:
            fill_and_hedge()
            assert not engine.risk._is_hot_frame_valid(task)[0]
        return await original_place(req, **kwargs)

    gw.http.get, gw.place_order = get, place
    if race == "hedging":
        close.fsm._state = TaskState.HEDGING
    try:
        await engine.control(task.task_id, "start")
        if race != "none":
            await until(lambda: task.status == "waiting_reconcile")
            assert task.attempts == 0 and not task.pending and not gw.requests
            assert not engine.risk._sample_lock.locked() and not engine.risk.ledger.other_reserved_usd()
            if race == "hedging":
                assert not any(p == "account/balance" for p, _ in state["calls"])
                close.fsm._state = TaskState.RUNNING
        await asyncio.wait_for(task.runner, 6)
        assert task.status == "completed", task.snapshot()
        assert task.attempts == task.successes == 1
        assert [r.side for r in gw.requests] == [OrderSide.SELL, OrderSide.BUY]
        assert gw.spot + gw.perp == 0
        if race in ("sampling", "wire"):
            assert changed and sum(p == "account/balance" for p, _ in state["calls"]) >= 4
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_same_coin_exclusion_in_both_directions(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    engine.risk.close_provider = lambda: CloseActivity(symbols=frozenset({task.ccy}))
    try:
        for action in ("start", "resume"):
            with pytest.raises(AdmissionDenied, match="正在平仓"):
                await engine.control(task.task_id, action)
        assert not gw.requests
        engine.risk.close_provider = lambda: CloseActivity(blocked=True)
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_reconcile")
        with pytest.raises(ValueError, match="在途操作"):
            engine.ensure_close_allowed(task.ccy)
        engine.ensure_close_allowed("BTC")
        await engine.stop_entries(ccy=task.ccy, settle=True)
        engine.ensure_close_allowed(task.ccy)
        assert task.status == "paused" and not gw.requests
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_inventory_probes_leave_write_headroom_for_hedges_and_closes():
    limiter = OkxRateLimiter(jitter_ratio=0, clock=lambda: 0)
    for _ in range(54):
        await limiter.acquire("trade_write", "same", market_entry=True)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(limiter.acquire("trade_write", "same", market_entry=True), 0.03)
    for _ in range(6):
        assert await limiter.acquire("trade_write", "same") == 0
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(limiter.acquire("trade_write", "same"), 0.03)
