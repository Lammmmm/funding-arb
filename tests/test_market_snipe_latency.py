"""Execution latency regressions, using fake exchange evidence and real SQLite only."""

import asyncio
from decimal import Decimal as D

import pytest

from funding_arb.core.enums import InstrumentType, OrderSide
from funding_arb.core.exceptions import NetworkTransientError
from funding_arb.gateways.okx.rate_limiter import (
    OkxRateLimiter, RateLimitRule, classify_okx_endpoint_bucket,
)
from test_market_snipe import finish_task, setup


@pytest.mark.asyncio
@pytest.mark.parametrize('late_timeout', [False, True])
async def test_terminal_ws_advances_burst_and_hedges_before_slow_http_ack(tmp_path, late_timeout):
    engine, gw, task, _ = await setup(tmp_path, '3500')
    original = gw.place_order
    release_ack = asyncio.Event()
    entered = []

    async def slow_ack(req, **kwargs):
        # The exchange accepts and publishes real fills while HTTP is delayed.
        state = await original(req, **kwargs)
        entered.append(req)
        await release_ack.wait()
        if late_timeout:
            raise NetworkTransientError('late acknowledgement timeout', outcome_unknown=True)
        return state

    gw.place_order = slow_ack
    try:
        await engine.control(task.task_id, 'start')
        snap = await finish_task(engine, task)
        assert not release_ack.is_set()
        assert snap['status'] == 'completed' and not task.hedge_failed
        assert [r.market_quote_notional_usdt for r in entered if r.side == OrderSide.SELL] == [D(500), D(1000), D(2000)]
        assert gw.spot + gw.perp == 0
        assert engine._pending_posts  # Still waiting for HTTP, never resubmit an ID.
        completed_control = task.control
        release_ack.set()
        await asyncio.gather(*tuple(engine._pending_posts))
        await engine._audit.join()
        assert task.status == 'completed' and task.control == completed_control and not task.hedge_failed
        rows = await engine.store.load()
        assert all(o['audited'] for o in rows['orders'])
        assert len({r.client_order_id for r in entered}) == len(entered)
        assert all(o['timings']['wire_send_ts_ms'] <= o['timings']['terminal_seen_ts_ms'] <= o['timings']['http_return_ts_ms'] for o in rows['orders'])
    finally:
        release_ack.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_open_ack_does_not_advance_ladder_or_count_notional(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '1500')
    gw.hold_spot.clear()
    try:
        await engine.control(task.task_id, 'start')
        for _ in range(100):
            if gw.requests:
                break
            await asyncio.sleep(.005)
        await asyncio.sleep(.05)
        assert len(gw.requests) == 1
        assert task.successes == 0 and task.hedged_notional == 0
        assert task.acc.gross_maker_filled_base == 0
        gw.hold_spot.set()
        assert (await finish_task(engine, task))['status'] == 'completed'
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_hedge_only_needs_perpetual_book(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    await engine._prepare(task)
    cached = gw.get_cached_orderbook
    reads = []

    def perp_only(symbol, kind, **kwargs):
        reads.append(kind)
        assert kind == InstrumentType.PERP, 'Spot lookup must not delay an established hedge'
        return cached(symbol, kind, **kwargs)

    gw.get_cached_orderbook = perp_only
    try:
        _, book, _ = await engine._liquid_books(task, hedge_qty=D(5))
        assert book.best_ask and reads == [InstrumentType.PERP]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_scanner_cannot_consume_book_quota_and_books_still_share_ip_limit():
    limiter = OkxRateLimiter(jitter_ratio=0)
    limiter._rules['public_market'] = RateLimitRule(1, 60)
    limiter._rules['orderbook_read'] = RateLimitRule(1, 60)
    await limiter.acquire('public_market', 'ip')
    bucket = classify_okx_endpoint_bucket('GET', '/api/v5/market/books?sz=400')
    assert bucket == 'orderbook_read'
    await asyncio.wait_for(limiter.acquire(bucket, 'ip'), timeout=.1)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(limiter.acquire(bucket, 'ip'), timeout=.02)
    assert classify_okx_endpoint_bucket('GET', '/api/v5/public/funding-rate') == 'public_market'


@pytest.mark.asyncio
async def test_audit_batches_real_trade_ids_and_late_snapshot_never_regresses(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    original_fill = gw._fill
    original_many = engine.store.put_many
    writes = []

    async def many_fills(req, state, qty, terminal):
        for i in range(100):
            # Exact finite decimals avoid accumulating division-rounding noise.
            piece = D('.001') if i < 99 else qty - state.filled_qty_base
            await original_fill(req, state, piece, i == 99)

    async def counted(records):
        writes.append(len(records))
        await original_many(records)

    gw._fill, engine.store.put_many = many_fills, counted
    try:
        await engine.control(task.task_id, 'start')
        assert (await finish_task(engine, task))['status'] == 'completed'
        for order in task.orders.values():
            stale = order.payload()
            stale['audited'] = False
            engine._queue('orders', task, stale, order.request.client_order_id)
        await engine._audit.join()
        rows = await engine.store.load()
        assert len(rows['fills']) == 200  # Duplicate WS deliveries deduplicate.
        assert all(o['audited'] for o in rows['orders'])
        assert max(writes) >= 100 and len(writes) < 30
        assert all(o.audited for o in task.orders.values())
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_terminal_event_schedules_audit_even_if_hedge_coroutine_has_not_resumed(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    original_confirm = engine._confirm
    hedge_confirm_wait = asyncio.Event()

    async def interrupted_hedge_confirm(t, order):
        if order.request.side == OrderSide.BUY:
            # The runner sees zero exposure and ends before this continuation.
            await hedge_confirm_wait.wait()
        return await original_confirm(t, order)

    engine._confirm = interrupted_hedge_confirm
    try:
        await engine.control(task.task_id, 'start')
        assert (await finish_task(engine, task))['status'] == 'completed'
        rows = await engine.store.load()
        assert len(rows['orders']) == 2 and len(rows['fills']) == 2
        assert all(o['audited'] for o in rows['orders'])
        assert all(o.audited for o in task.orders.values())
    finally:
        hedge_confirm_wait.set()
        await engine.shutdown()
