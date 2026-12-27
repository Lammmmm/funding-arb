"""Offline acceptance tests. Run in the candidate repository, using its existing venv.

PYTHONPATH=src:tests python -m pytest -q -s /path/to/test_market_snipe_book_priority.py

For A/B comparison, keep the candidate's tests on PYTHONPATH and substitute the
baseline's src directory. The test does not read real trading data or use a live gateway.
"""

import asyncio
from dataclasses import replace
from decimal import Decimal as D

import pytest

from funding_arb.core.enums import InstrumentType, OrderSide
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import PriceLevel, now_ms
from funding_arb.execution.market_snipe import InsufficientDepth
from test_market_snipe import setup
from test_market_snipe_latency import real_pipeline


def make_book(template, levels, price, size, stamp):
    step = D("0.01")
    return replace(
        template, ts_ms=stamp,
        bids=tuple(PriceLevel(price - n * step, size) for n in range(levels)),
        asks=tuple(PriceLevel(price + (n + 1) * step, size) for n in range(levels)),
    )


@pytest.mark.asyncio
async def test_retry_respects_newer_adverse_ws_quote(tmp_path, monkeypatch):
    """Real risk and SQLite. A new five-level book arrives after the second admission."""
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    engine, gw, task, _ = await real_pipeline(tmp_path, monkeypatch, "500")
    gw.fail_spot_at = {1: GatewayError("platform's loan quota is insufficient", code="51008")}
    template = gw.get_cached_orderbook
    authorize = engine.risk.authorize
    cache = {}
    admissions = []
    reads = []

    def latest(symbol, kind, max_age_ms=1000):
        book = cache.get(symbol)
        if book and 0 <= now_ms() - book.ts_ms <= max_age_ms:
            return book
        return None

    async def rest(symbol, kind, depth=5):
        reads.append((symbol, depth))
        price = D(95) if symbol == task.spot_symbol and len(admissions) >= 2 else D(100)
        book = make_book(template(symbol, kind), depth, price, D(1000), now_ms() - 20)
        cache[symbol] = book
        return book

    async def admission(*args, **kwargs):
        await authorize(*args, **kwargs)
        admissions.append(now_ms())
        if len(admissions) == 2:
            sym = task.spot_symbol
            assert len(cache[sym].bids) == 20
            newer = make_book(template(sym, InstrumentType.MARGIN), 5, D(95), D(1000), now_ms())
            cache[sym] = newer
            await gw.event_bus.publish(newer)

    gw.get_cached_orderbook = latest
    gw.get_orderbook = rest
    engine.risk.authorize = admission
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 5)
        sells = [r for r in gw.requests if r.side == OrderSide.SELL]
        print("admissions", len(admissions), "REST reads", reads, "status", task.status,
              "sells", len(sells), "reason", task.error)
        assert len(admissions) >= 2
        assert len(sells) == 1, "The second sell passed the guard despite the new 95 vs 100.01 book"
        assert task.spot_notional == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_thin_deep_cache_does_not_hide_recovered_ws_depth(tmp_path):
    """Two new WS books can fill 500, even though the old deeper books cannot."""
    engine, gw, task, _ = await setup(tmp_path, "500")
    template = gw.get_cached_orderbook
    recovered = False
    reads = []

    def ws(symbol, kind, **kwargs):
        size = D(1000) if recovered else D("0.001")
        return make_book(template(symbol, kind), 5, D(100), size, now_ms())

    async def rest(symbol, kind, depth=5):
        reads.append((symbol, depth))
        size = D(1000) if recovered else D("0.001")
        return make_book(template(symbol, kind), depth, D(100), size, now_ms() - 20)

    gw.get_cached_orderbook = ws
    gw.get_orderbook = rest
    try:
        await engine._prepare(task)
        with pytest.raises(InsufficientDepth):
            await engine._liquid_books(task, budget=D(500))
        assert len(reads) == 2
        recovered = True
        await gw.event_bus.publish(ws(task.spot_symbol, InstrumentType.MARGIN))
        await gw.event_bus.publish(ws(task.perp_symbol, InstrumentType.PERP))
        # Leave every engine cache intact, as in the real WS handler.
        await engine._liquid_books(task, budget=D(500))
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ['price', 'quantity'])
async def test_inconsistent_deep_cache_waits_without_rest_storm(tmp_path, change):
    """Even unchanged best prices cannot certify outdated visible quantities."""
    import time
    engine, gw, task, _ = await setup(tmp_path, '500')
    template = gw.get_cached_orderbook
    old = {
        symbol: make_book(template(symbol, kind), 400, D(100), D(1000), now_ms() - 20)
        for symbol, kind in ((task.spot_symbol, InstrumentType.MARGIN),
                             (task.perp_symbol, InstrumentType.PERP))
    }
    latest = {
        symbol: make_book(template(symbol, kind), 5,
                          D(95) if change == 'price' and kind == InstrumentType.MARGIN else D(100),
                          D('.001'), now_ms())
        for symbol, kind in ((task.spot_symbol, InstrumentType.MARGIN),
                             (task.perp_symbol, InstrumentType.PERP))
    }
    gw.get_cached_orderbook = lambda symbol, kind, **kw: latest[symbol]

    async def forbidden_rest(*args, **kwargs):
        raise AssertionError('A conflicting WS update must not defeat the REST coalescing window')

    gw.get_orderbook = forbidden_rest
    try:
        await engine._prepare(task)
        for symbol, kind in ((task.spot_symbol, InstrumentType.MARGIN),
                             (task.perp_symbol, InstrumentType.PERP)):
            task.deep_books[(symbol, kind)] = old[symbol]
            task._deep_book_fetches[(symbol, kind, 400)] = (time.monotonic_ns(), old[symbol])
        for _ in range(10):
            with pytest.raises(InsufficientDepth):
                await engine._liquid_books(task, budget=D(500))
        # The real WS handler just receives fresh books; all deep caches remain.
        for symbol, kind in ((task.spot_symbol, InstrumentType.MARGIN),
                             (task.perp_symbol, InstrumentType.PERP)):
            latest[symbol] = make_book(template(symbol, kind), 5, D(100), D(1000), now_ms())
            await gw.event_bus.publish(latest[symbol])
        spot, perp, _ = await engine._liquid_books(task, budget=D(500))
        assert spot is latest[task.spot_symbol] and perp is latest[task.perp_symbol]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_latest_ws_at_final_send_guard_blocks_old_rest(tmp_path, monkeypatch):
    """Update WS after the last asynchronous depth check, immediately before wire."""
    engine, gw, task, _ = await real_pipeline(tmp_path, monkeypatch, '500')
    template = gw.get_cached_orderbook
    cache = {
        symbol: make_book(template(symbol, kind), 20, D(100), D(1000), now_ms() - 20)
        for symbol, kind in ((task.spot_symbol, InstrumentType.MARGIN),
                             (task.perp_symbol, InstrumentType.PERP))
    }
    gw.get_cached_orderbook = lambda symbol, kind, **kw: cache[symbol]
    original_place = gw.place_order

    async def place(req, **kwargs):
        sym = task.spot_symbol
        cache[sym] = make_book(template(sym, InstrumentType.MARGIN), 5, D(95), D(1000), now_ms())
        await gw.event_bus.publish(cache[sym])
        return await original_place(req, **kwargs)

    gw.place_order = place
    risk = engine.risk
    risk.acquire_task(task)
    task.control = 'run'
    try:
        await engine._prepare(task)
        task.deep_books.update({(task.spot_symbol, InstrumentType.MARGIN): cache[task.spot_symbol],
                                (task.perp_symbol, InstrumentType.PERP): cache[task.perp_symbol]})
        qty, price = await engine._admit_batch(task, D(500))
        with pytest.raises(GatewayError) as error:
            await engine._submit(task, spot=True, qty=qty, budget=D(500), reference_price=price)
        assert not error.value.outcome_unknown
        assert not gw.requests and task.spot_notional == 0 and not task.pending
        assert all(o.rejected and not o.unknown for o in task.orders.values())
    finally:
        await risk.finish(task)
        await engine.shutdown()


@pytest.mark.asyncio
async def test_probe_intervals_only_follow_explicit_inventory_rejection(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '3500')
    miss = GatewayError("platform's loan quota is insufficient", code='51008')
    gw.fail_spot_at = {1: miss, 3: miss}
    try:
        await engine.control(task.task_id, 'start')
        await asyncio.wait_for(task.runner, 5)
        assert task.status == 'completed', task.snapshot()
        entries = [o for o in task.orders.values() if o.request.side == OrderSide.SELL]
        assert len(entries) >= 5
        for previous, current in zip(entries, entries[1:]):
            is_probe = previous.rejected and previous.error_code == '51008'
            assert ('probe_interval_ms' in current.timings) == is_probe
            if is_probe:
                # A refused larger batch is halved at once; a 500 waits its turn.
                spacing = current.timings['probe_interval_ms']
                assert spacing < 99 if previous.budget > 500 else spacing >= 99
                assert 'burst_gap_ms' not in current.timings
            else:
                assert 'burst_gap_ms' in current.timings
        assert 'probe_interval_ms' not in entries[0].timings
        assert gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_ws_update_during_other_leg_rest_read_wins(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    template = gw.get_cached_orderbook
    cache = {}
    spot_done = asyncio.Event()

    async def rest(symbol, kind, depth=20):
        result = make_book(template(symbol, kind), depth, D(100), D(1000), now_ms() - 20)
        if kind == InstrumentType.MARGIN:
            spot_done.set()
            return result
        await spot_done.wait()
        cache[task.spot_symbol] = make_book(
            template(task.spot_symbol, InstrumentType.MARGIN), 5, D(95), D(1000), now_ms(),
        )
        await gw.event_bus.publish(cache[task.spot_symbol])
        return result

    gw.get_cached_orderbook = lambda symbol, kind, **kw: cache.get(symbol)
    gw.get_orderbook = rest
    try:
        await engine._prepare(task)
        spot, _ = await engine._books(task)
        assert spot is cache[task.spot_symbol]
        assert spot.best_bid.price == 95
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_recovery_during_deep_rest_prefers_sufficient_new_ws(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    template = gw.get_cached_orderbook
    instruments = ((task.spot_symbol, InstrumentType.MARGIN),
                   (task.perp_symbol, InstrumentType.PERP))
    cache = {symbol: make_book(template(symbol, kind), 5, D(100), D('.001'), now_ms())
             for symbol, kind in instruments}
    first_done = asyncio.Event()

    async def rest(symbol, kind, depth=20):
        deep = make_book(template(symbol, kind), depth, D(100), D(1000), now_ms() - 20)
        if kind == InstrumentType.MARGIN:
            first_done.set()
        else:
            await first_done.wait()
            for sym, inst in instruments:
                cache[sym] = make_book(template(sym, inst), 5, D(100), D(1000), now_ms())
                await gw.event_bus.publish(cache[sym])
        return deep

    gw.get_cached_orderbook = lambda symbol, kind, **kw: cache[symbol]
    gw.get_orderbook = rest
    try:
        await engine._prepare(task)
        spot, perp, _ = await engine._liquid_books(task, budget=D(500))
        assert spot is cache[task.spot_symbol] and perp is cache[task.perp_symbol]
        assert len(spot.bids) == len(perp.asks) == 5
    finally:
        await engine.shutdown()
