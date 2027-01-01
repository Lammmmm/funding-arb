"""Temporary, provably unsent conditions must wait and re-admit, never pause the task."""

import asyncio

import pytest
from loguru import logger
from test_market_snipe import D, finish_task, setup
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.core.enums import InstrumentType, OrderSide
from funding_arb.core.exceptions import (
    AccountFrameInvalidated,
    GatewayError,
    NetworkTransientError,
    RateLimitError,
)
from funding_arb.execution import market_snipe
from funding_arb.risk.ledger import AdmissionDenied


# 500 U at either price is a whole number of 0.1 lots, so the hedge is exact.
START, DROPPED = D("1"), D("0.9765625")


def sells(gw):
    return [r for r in gw.requests if r.side == OrderSide.SELL]


def skip_backoff(monkeypatch, engine):
    """Record the retry delays without spending them."""
    delays, wait = [], engine._wait

    async def observe(t, ms):
        if t.status in {"waiting_account", "waiting_exchange"}:
            assert not t.pending and t.next_retry_ts_ms is not None
            delays.append((t.status, ms))
            return
        await wait(t, ms)

    monkeypatch.setattr(engine, "_wait", observe)
    return delays


@pytest.mark.asyncio
async def test_price_drop_after_approval_resizes_and_continues(tmp_path):
    """2026-12-27 MOVE: best bid fell 0.62% between admission and the send check."""
    engine, gw, t, risk = await setup(tmp_path, "500", max_slippage_bps=D(50))
    gw.price = START
    place, approved = gw.place_order, []

    async def drop_then_place(req, *, pre_submit_check=None):
        if req.side == OrderSide.SELL:
            approved.append(req.qty_base)
            if len(approved) == 1:
                gw.price = DROPPED
        return await place(req, pre_submit_check=pre_submit_check)

    gw.place_order = drop_then_place
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap
        # Only the re-approved, larger quantity reached the exchange.
        assert len(sells(gw)) == 1 and len(approved) == 2 and approved[1] > approved[0]
        assert risk.budgets == [500, 500] and t.depth_wait_count == 1
        assert snap["attempts"] == snap["successes"] == 1 and gw.spot + gw.perp == 0
        first = next(o for o in t.orders.values() if o.rejected)
        assert first.error_code == "LOCAL_DEPTH_WAIT" and not first.unknown and first.state is None
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_price_falling_through_every_admission_round_continues(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500", max_slippage_bps=D(50))
    gw.price = START
    authorize, rounds = engine.risk.authorize, 0
    # Each step exceeds the 0.5% buffer: one full pass of three rounds, plus one.
    steps = [D("0.994"), D("0.988"), D("0.982"), DROPPED]

    async def falling(task, budget, *args):
        nonlocal rounds
        rounds += 1
        if steps:
            gw.price = steps.pop(0)
        await authorize(task, budget, *args)

    engine.risk.authorize = falling
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap
        assert rounds == 5 and len(sells(gw)) == 1 and t.depth_wait_count == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_book_read_failures_back_off_and_continue(tmp_path, monkeypatch):
    engine, gw, t, _ = await setup(tmp_path, "500")
    cached, failures = gw.get_cached_orderbook, [NetworkTransientError("GET"), RateLimitError("429")]
    gw.get_cached_orderbook = lambda *a, **k: None if failures else cached(*a, **k)

    async def rest(symbol, kind, **kwargs):
        if failures and kind == InstrumentType.MARGIN:
            raise failures.pop(0)
        return cached(symbol, kind)

    gw.get_orderbook = rest
    delays = skip_backoff(monkeypatch, engine)
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap
        assert delays == [("waiting_exchange", 1000), ("waiting_exchange", 2000)]
        assert len(sells(gw)) == 1 and snap["attempts"] == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_one_sided_book_waits_for_quotes(tmp_path):
    from dataclasses import replace

    engine, gw, t, _ = await setup(tmp_path, "500")
    cached, empty = gw.get_cached_orderbook, True
    gw.get_cached_orderbook = lambda s, k, **kw: (
        replace(cached(s, k), bids=()) if empty and k == InstrumentType.MARGIN else cached(s, k)
    )
    try:
        await engine.control(t.task_id, "start")
        async with asyncio.timeout(3):
            while not t.depth_wait_count:
                await asyncio.sleep(0.005)
        assert t.control == "run" and t.status == "waiting_depth" and not gw.requests
        empty = False
        assert (await finish_task(engine, t))["status"] == "completed"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [RateLimitError("429"), NetworkTransientError("time sync", outcome_unknown=False)]
)
async def test_definitely_rejected_entry_is_sent_again_under_a_new_id(tmp_path, monkeypatch, error):
    engine, gw, t, risk = await setup(tmp_path, "1500")
    gw.fail_spot_at[2] = error
    delays = skip_backoff(monkeypatch, engine)
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap
        # The ladder keeps its place and the retry repeats the full admission.
        assert [r.market_quote_notional_usdt for r in sells(gw)] == [500, 1000, 1000]
        assert len({r.client_order_id for r in gw.requests}) == len(gw.requests)
        assert risk.budgets == [500, 1000, 1000] and gw.spot + gw.perp == 0
        assert [s for s, _ in delays] == ["waiting_exchange"]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_account_moving_during_sampling_resamples(tmp_path, monkeypatch):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    errors = []
    record = skip_backoff(monkeypatch, engine)
    observe = engine._wait

    async def settle_after_two(t, ms):
        await observe(t, ms)
        if len(record) == 2:
            state["cash_change"] = False
        errors.append(t.error)

    monkeypatch.setattr(engine, "_wait", settle_after_two)
    state["cash_change"] = True
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        assert record[:2] == [("waiting_account", 1000), ("waiting_account", 2000)]
        assert "采样期间现货余额、负债或持仓已变化" in errors[0]
        assert len(sells(gw)) == 1 and engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_repeatedly_invalidated_frame_backs_off_instead_of_pausing(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    validate, rejected = engine.risk.validate_entry, 0

    def invalidated(t, spot, perp):
        nonlocal rejected
        if rejected < 3:
            rejected += 1
            raise AccountFrameInvalidated("最新结清时间晚于账户快照，未发送订单")
        return validate(t, spot, perp)

    monkeypatch.setattr(engine.risk, "validate_entry", invalidated)
    delays = skip_backoff(monkeypatch, engine)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        assert delays == [("waiting_account", 1000)] and task.frame_retries == 0
        assert len(sells(gw)) == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["risk", "unknown", "hedge", "other_reject"])
async def test_real_problems_still_stop_new_entries(tmp_path, kind):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    if kind == "risk":
        async def denied(*args):
            raise AdmissionDenied("available：开仓额度不足")

        engine.risk.authorize = denied
    elif kind == "unknown":
        gw.fail_spot_at[1] = NetworkTransientError("lost reply", outcome_unknown=True)
    elif kind == "hedge":
        gw.fail_hedge = True
    else:
        gw.fail_spot_at[1] = GatewayError("order rejected", code="51000")
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["control"] == "pause"
        assert snap["status"] in ({"paused"} if kind in {"risk", "other_reject"} else {"reconciling", "error"})
        assert len(sells(gw)) == (0 if kind == "risk" else 1)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("ending", ["recovers", "paused", "short"])
async def test_a_long_gap_for_lack_of_depth_is_logged(tmp_path, monkeypatch, ending):
    """ZRX, 2026-12-30: no request for 158 s, and nothing in the log said why."""
    from dataclasses import replace

    if ending != "short":
        monkeypatch.setattr(market_snipe, "DEPTH_LOG_SEC", .05)
        monkeypatch.setattr(market_snipe, "DEPTH_LOG_EVERY_SEC", .1)
    engine, gw, t, _ = await setup(tmp_path, "500")
    cached, thin, lines = gw.get_cached_orderbook, True, []
    gw.get_cached_orderbook = lambda s, k, **kw: (
        replace(cached(s, k), bids=()) if thin and k == InstrumentType.MARGIN else cached(s, k)
    )
    sink = logger.add(lambda m: lines.append(m.record["message"]), level="INFO")

    def found(text):
        return [line for line in lines if text in line]

    try:
        await engine.control(t.task_id, "start")
        async with asyncio.timeout(3):
            while t.depth_wait_count < 2 or ending != "short" and not found("still waits"):
                await asyncio.sleep(0.005)
        assert not found("sent no new order")  # Only once the gap is over.
        if ending == "paused":
            await engine.control(t.task_id, "pause")
        else:
            thin = False
        snap = await finish_task(engine, t)
        assert snap["status"] == ("paused" if ending == "paused" else "completed"), snap
        ends = found("sent no new order")
        if ending == "short":
            assert not ends and not found("still waits")
        else:
            assert len(ends) == 1 and ends[0].endswith(t.depth_reason) and t.depth_reason
            assert float(ends[0].split(" for ")[1].split()[0]) >= .1
        assert t.depth_since is None
    finally:
        logger.remove(sink)
        await engine.shutdown()
