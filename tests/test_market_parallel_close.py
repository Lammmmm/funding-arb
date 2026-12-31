"""Cross-coin closes, account evidence and wire-time entry interlocks."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from test_engine_simulation import SimulatedExchangeGateway, _book, _make_config
from test_market_funding_refresh import until
from test_market_snipe_probe_io import sample_gateway, sample_pipeline
from test_market_snipe_read_ahead import warm_tasks

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    ArbAction, ArbDirection, InstrumentType, OrderPurpose, OrderSide, OrderStatus, OrderType,
    TaskState, VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import OrderState, now_ms
from funding_arb.execution import engine as engine_module
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.risk import market_snipe as risk_module
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.risk.market_snipe import PreparationBlocked
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.risk.v2 import CloseActivity
from funding_arb.server.supervisor import TaskSupervisor


@pytest.fixture
def closing(okx_btc_spot_meta, okx_btc_perp_meta):
    """A running close of BTC with 360 U of its passive order still open."""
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
    close._active_maker_order = order = OrderState(
        "resting", "x1", VenueId.OKX, "BTC-USDT", InstrumentType.MARGIN, OrderSide.BUY,
        OrderType.POST_ONLY, D("60000"), D("0.01"), D("0.004"), status=OrderStatus.OPEN)
    close._owned_orders["resting"] = SimpleNamespace(
        purpose=OrderPurpose.MAKER, submission_unknown=False, order=order,
    )
    managed = SimpleNamespace(config=cfg, engine=close, done=False)
    return close, lambda *others: TaskSupervisor.market_close_activity(
        SimpleNamespace(_active_tasks=dict(enumerate((managed, *others)))))


@pytest.fixture
def clock(monkeypatch):
    now = SimpleNamespace(sec=1000.0)
    monkeypatch.setattr(engine_module, "time", SimpleNamespace(monotonic=lambda: now.sec))
    return now


@pytest.mark.parametrize("state", [
    s for s in TaskState if s not in (TaskState.PAUSED_RISK, TaskState.EMERGENCY_UNWIND)])
def test_ordinary_steps_of_a_close_leave_entries_alone(closing, state):
    close, activity = closing
    close.fsm._state = state
    assert activity() == CloseActivity(frozenset({"BTC"}), False, D("360"))
    close._active_maker_order.status = OrderStatus.CANCELING
    close._stopping = close._force_market_mode = True
    close.accumulator._maker_signed_base = D("0.01")  # Just filled, and the hedge is on its way.
    close.accumulator.lock_in_flight_hedge("hedge", D("0.01"))
    assert activity() == CloseActivity(frozenset({"BTC"}), False, D("360"))
    close._active_maker_order.status = OrderStatus.CANCELED
    assert activity().resting_usdt == 0
    close._active_maker_order = None
    assert activity() == CloseActivity(frozenset({"BTC"}))


@pytest.mark.parametrize("trouble", [
    "unknown order", "unknown hedge", "paused", "reconnected", "too much unhedged", "unwinding"])
def test_a_close_in_trouble_stops_entries(closing, trouble):
    close, activity = closing
    if trouble == "unknown order":
        close._owned_orders["resting"].submission_unknown = True
    elif trouble == "unknown hedge":
        close.accumulator.lock_in_flight_hedge("hedge", D("0.01"), unknown_outcome=True)
    elif trouble == "paused":
        close.fsm._state = TaskState.PAUSED_RISK
    elif trouble == "reconnected":
        close._ws_reconnected_needs_reconcile = True
    elif trouble == "too much unhedged":
        close.accumulator._maker_signed_base = D("0.05")
    else:
        close._emergency_triggered = True
    assert activity().blocked


def test_every_running_close_counts(closing):
    close, activity = closing

    def other(coin, *, blocked=False, done=False, action=ArbAction.CLOSE):
        return SimpleNamespace(
            config=SimpleNamespace(task=SimpleNamespace(action=action, symbol_base=coin)), done=done,
            engine=SimpleNamespace(blocks_concurrent_entry=lambda: blocked,
                                   resting_maker_usdt=lambda: D("40")))

    irrelevant = other("ETH", blocked=True, action=ArbAction.OPEN), other("UMA", blocked=True, done=True)
    assert activity(other("ape"), *irrelevant) == CloseActivity(
        frozenset({"BTC", "APE"}), False, D("400"))
    assert activity(other("APE", blocked=True)).blocked
    close.fsm._state = TaskState.PAUSED_RISK
    assert activity(other("APE")).blocked


def test_a_late_hedge_stops_entries_until_it_makes_progress(closing, clock):
    close, activity = closing
    acc = close.accumulator

    def blocked_after(seconds):
        clock.sec += seconds
        return activity().blocked

    # Fill after fill, each hedged within the allowed time, is no reason to wait.
    for _ in range(5):
        acc._maker_signed_base += D("0.01")
        assert not blocked_after(1) and not blocked_after(1)
        acc._taker_signed_base -= D("0.01")
        acc._gross_taker_filled_base += D("0.01")
    acc._maker_signed_base += D("0.01")
    assert not blocked_after(0) and not blocked_after(1.9)
    assert blocked_after(0.2)
    acc._taker_signed_base -= D("0.01")
    acc._gross_taker_filled_base += D("0.01")
    assert not blocked_after(0)

    # Below the hedge threshold of 500 U it may wait for more fills for 12 s.
    close._get_ref_price = lambda: D("40000")
    acc._maker_signed_base += D("0.01")
    assert not blocked_after(0) and not blocked_after(13.9)
    assert blocked_after(0.2)
    close.fsm._state = TaskState.TAIL_SWEEPING  # No more fills to wait for: due at once.
    assert not blocked_after(0) and blocked_after(2.1)
    acc._taker_signed_base -= D("0.005")  # Less than one contract is left.
    assert not blocked_after(0) and not blocked_after(60)


def account_of_a_close(gw, step):
    """The closed coin and USDT read differently every time, as while a close is filled."""
    original, reads = gw.http.get, {}

    async def get(path, params=None, **kwargs):
        rows = await original(path, params=params, **kwargs)
        path = path.removeprefix("/api/v5/")
        if path == "trade/orders-pending":
            return [{"instId": "BTC-USDT", "clOrdId": "resting"}]
        if path in ("account/balance", "account/positions"):
            n = reads[path] = reads.get(path, 0) + 1
            step(path, rows, n)
        return rows

    gw.http.get = get
    return reads


def shrink(path, rows, n):
    if path == "account/balance":
        for row in rows[0]["details"]:
            if row["ccy"] == "BTC":
                row.update(cashBal=f"-{1 / D(n):f}", liab=f"-{1 / D(n):f}")
            elif row["ccy"] == "USDT":
                row.update(cashBal=str(100000 - 100 * n))
    else:
        for row in rows:
            if row["instId"].startswith("BTC-"):
                row["pos"] = f"{1 / D(n):f}"


@pytest.mark.asyncio
@pytest.mark.parametrize("during", ["nothing", "the sample", "the order"])
async def test_an_entry_does_not_wait_for_the_fills_of_a_close(tmp_path, monkeypatch, closing, during):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    close, activity = closing
    engine.risk.close_provider = activity
    close.fsm._state = TaskState.HEDGING
    reads = account_of_a_close(gw, shrink if during == "the sample" else lambda *_: None)
    original_place, waits = gw.place_order, []

    async def place(req, **kwargs):
        if req.side == OrderSide.SELL and during == "the order":
            close.accumulator._gross_maker_filled_base += D("0.01")
            close.accumulator._maker_signed_base += D("0.01")
            close._active_maker_order.price += 1
            assert engine.risk._is_hot_frame_valid(task)[0]
        return await original_place(req, **kwargs)

    async def waited(t, exc):
        waits.append(exc)

    gw.place_order = place
    monkeypatch.setattr(engine, "_wait_reconciliation", waited)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 6)
        assert task.status == "completed" and task.attempts == task.successes == 1, task.snapshot()
        assert [r.side for r in gw.requests] == [OrderSide.SELL, OrderSide.BUY]
        assert gw.spot + gw.perp == 0 and not waits
        assert reads["account/balance"] == 2  # One sample: its start and its end.
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before", "at the order"])
async def test_trouble_of_a_close_holds_an_entry_back_and_makes_it_read_the_account_again(
    tmp_path, monkeypatch, closing, when
):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    close, activity = closing
    engine.risk.close_provider = activity
    validate, sampled = engine.risk.validate_entry, []

    def at_the_order(t, *args, **kwargs):
        if when == "at the order" and not sampled:
            sampled.append(state["balance_reads"])
            close.fsm._state = TaskState.PAUSED_RISK
        return validate(t, *args, **kwargs)

    monkeypatch.setattr(engine.risk, "validate_entry", at_the_order)
    if when == "before":
        close.fsm._state = TaskState.PAUSED_RISK
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_reconcile")
        assert task.attempts == 0 and not task.pending and not gw.requests
        assert "还没核对清楚" in task.error
        assert not engine.risk._sample_lock.locked() and not engine.risk.ledger.other_reserved_usd()
        assert state["balance_reads"] == (sampled[0] if sampled else 0)
        close.fsm._state = TaskState.RUNNING
        await asyncio.wait_for(task.runner, 6)
        assert task.status == "completed" and task.attempts == 1, task.snapshot()
        assert state["balance_reads"] == (sampled[0] if sampled else 0) + 2
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_running_task_waits_while_its_own_coin_is_closed(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    closes = CloseActivity()
    engine.risk.close_provider = lambda: closes
    try:
        await engine.control(task.task_id, "start")
        closes = CloseActivity(frozenset({task.ccy}))
        await until(lambda: task.status == "waiting_reconcile")
        assert f"{task.ccy} 正在平仓" in task.error and not gw.requests
        closes = CloseActivity()
        await asyncio.wait_for(task.runner, 6)
        assert task.status == "completed" and task.attempts == 1, task.snapshot()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_trouble_during_a_sample_spoils_it(tmp_path, monkeypatch):
    """It was over before the sample ended, but another task had seen it."""
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    closes, samples, read = CloseActivity(frozenset({"BTC"})), [], risk_module.read_frame
    engine.risk.close_provider = lambda: closes

    async def read_frame(*args, **kwargs):
        nonlocal closes
        samples.append(await read(*args, **kwargs))
        if len(samples) == 1:
            closes = replace(closes, blocked=True)
            with pytest.raises(PreparationBlocked):
                engine.risk._check_close(SimpleNamespace(ccy="ETH"))
            closes = replace(closes, blocked=False)
            await asyncio.sleep(0.005)
        return samples[-1]

    monkeypatch.setattr(risk_module, "read_frame", read_frame)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 6)
        assert task.status == "completed" and task.attempts == 1, task.snapshot()
        assert len(samples) == 2
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_every_sample_from_before_a_trouble_is_outdated(tmp_path, monkeypatch):
    """Another task may have seen it while this one was waiting for its next entry."""
    risk, ledger, (seen, waiting), started, release, calls = await warm_tasks(tmp_path, monkeypatch)
    closes = CloseActivity(frozenset({"BTC"}))
    risk.close_provider = lambda: closes
    old = risk._frames[waiting.task_id]
    monkeypatch.setattr(ledger, "has_owner", lambda task_id: True)
    book = SimpleNamespace(best_bid=SimpleNamespace(price=D(1)), best_ask=SimpleNamespace(price=D(1)),
                           ts_ms=now_ms())
    try:
        risk.validate_entry(waiting, book, book)
        closes = CloseActivity(frozenset({"BTC"}), blocked=True)
        with pytest.raises(PreparationBlocked, match="还没核对清楚"):
            await risk.prepare(seen)
        closes = CloseActivity(frozenset({"BTC"}))
        with pytest.raises(PreparationBlocked, match="重新读取账户"):
            risk.validate_entry(waiting, book, book)
        # The settlement still needs it to tell whether anything was filled since.
        assert risk._frames[waiting.task_id] is old and not calls
        await asyncio.sleep(0.002)
        release.set()
        await risk.prepare(waiting)
        assert risk._frames[waiting.task_id] is not old and calls == [waiting.ccy]
        risk.validate_entry(waiting, book, book)
    finally:
        for task in (seen, waiting):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("resting, least, most", [(50000, 500, 500), (99900, 400, 495), (100000, 0, 0)])
async def test_margin_held_by_the_open_orders_of_closes_is_not_used_twice(
    tmp_path, monkeypatch, resting, least, most
):
    """The account has 100000 free, and 100 of it carry about 490 U of a new position."""
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    engine.risk.close_provider = lambda: CloseActivity(frozenset({"BTC"}), False, D(resting))
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 6)
        sold = sum(r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL)
        assert least <= sold <= most, task.error
        assert task.status == "completed" if sold == 500 else "可用保证金" in task.error
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_leverage_of_a_coin_that_began_to_close_stays_as_it_is(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    task.request = task.request.model_copy(update={"auto_fit_leverage": True})
    closes, plans, changes = CloseActivity(frozenset({"BTC"}), False, D(300)), [], []
    engine.risk.close_provider = lambda: closes
    plan = risk_module.plan_portfolio_leverage

    def plan_leverage(**kwargs):
        nonlocal closes
        plans.append((kwargs["pending_order_symbols"], kwargs["other_inflight_cash_usd"]))
        result = plan(**kwargs)
        if len(plans) == 1:  # The plan may change ETH, which starts to close right now.
            closes = CloseActivity(frozenset({"BTC", "ETH"}))
            return replace(result, step_up_actions=(SimpleNamespace(symbol="ETH", is_target=False),))
        return replace(result, step_up_actions=(), step_down_actions=())

    async def apply(*args, **kwargs):
        changes.append(args)

    async def set_leverage(*args, **kwargs):
        raise AssertionError("nothing may be changed")

    monkeypatch.setattr(risk_module, "plan_portfolio_leverage", plan_leverage)
    monkeypatch.setattr(risk_module, "apply_portfolio_leverage_plan", apply)
    gw.set_cross_leverage = set_leverage
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 8)
        assert task.status == "completed" and not changes, task.snapshot()
        assert plans == [({"BTC"}, 300), ({"BTC", "ETH"}, 0)]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "shrinks", "is gone", "only USDT", "another coin", "the target", "USDT debt"])
async def test_a_sample_accepts_changes_of_the_closing_coin_only(case):
    gw, state = sample_gateway(("SOL", "BTC", "ETH"))
    state.update(debt="1", positions=True)

    def step(path, rows, n):
        coin = {"another coin": "ETH", "the target": "SOL"}.get(case, "BTC")
        details = {r["ccy"]: r for r in rows[0]["details"]} if path == "account/balance" else {}
        if n % 2:
            return
        if details:
            details["USDT"].update(cashBal="99000", liab="5" if case == "USDT debt" else "0")
            if case != "only USDT":
                details[coin].update(cashBal="0.5", liab="0.5")
            if case == "is gone":
                rows[0]["details"].remove(details["BTC"])
        else:
            rows[:] = [r for r in rows if case != "is gone" or not r["instId"].startswith("BTC-")]

    account_of_a_close(gw, step)
    sample = lambda closing: read_frame(  # noqa: E731
        gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True, being_closed=frozenset(closing))
    try:
        with pytest.raises(ValueError, match="采样期间现货余额、负债或持仓已变化"):
            await sample(())
        if case in ("shrinks", "is gone", "only USDT"):
            frame, _ = await sample({"BTC"})
            assert {c.symbol for c in frame.coins} == {"SOL", "BTC", "ETH"}  # As large as at first.
            assert frame.pending_order_symbols == ("BTC",) and not frame.issues
        else:
            with pytest.raises(ValueError, match="USDT 债务" if case == "USDT debt" else "已变化"):
                await sample({"BTC", "SOL"})
    finally:
        await gw.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("left", [True, False])
async def test_the_last_position_may_end_during_a_sample(left):
    """Without debt or positions the exchange reports no margin ratio."""
    gw, state = sample_gateway(("SOL", "BTC"))
    state.update(debt="1", positions=True, flat_target=True)

    def step(path, rows, n):
        if n % 2:
            return
        if path == "account/balance":
            rows[0].update(mgnRatio="")
            for row in rows[0]["details"]:
                if row["ccy"] == "BTC":
                    row.update(cashBal="0", eq="0", liab="0")
        elif not left:
            rows.clear()

    account_of_a_close(gw, step)
    sample = read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True,
                        being_closed=frozenset({"BTC"}))
    try:
        if left:
            with pytest.raises(ValueError, match="冲突"):
                await sample
        else:
            frame, _ = await sample
            assert frame.mm is None
    finally:
        await gw.close()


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
