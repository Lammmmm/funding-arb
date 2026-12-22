"""Offline test using real OKX WS decoding, REST parsing, book cache and risk checks.

From a checkout containing the 540480d test fixtures, in the project's venv:
PYTHONPATH=src:tests python -m pytest -q -s /path/to/test_market_snipe_gateway_race.py
"""
import asyncio
import json
from decimal import Decimal as D

import pytest

from funding_arb.core.enums import InstrumentType, OrderSide
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import now_ms
from test_market_snipe_latency import real_pipeline
from test_okx_gateway_http import _make_gateway


def levels(price, depth, stamp):
    return {
        "ts": str(stamp),
        "bids": [[str(price - D(i)/100), "1000", "0", "1"] for i in range(depth)],
        "asks": [[str(price + D(i+1)/100), "1000", "0", "1"] for i in range(depth)],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("offset_ms", [-20, 0, 10], ids=["older-rest", "equal-ts", "newer-rest"])
async def test_same_symbol_rest_completion_after_ws(tmp_path, monkeypatch, offset_ms):
    """After one inventory miss, deliver a changed WS bid while retry REST is pending."""
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    engine, gw, task, _ = await real_pipeline(tmp_path, monkeypatch, "500")
    gw.fail_spot_at = {1: GatewayError("platform's loan quota is insufficient", code="51008")}

    def forbidden(*args, **kwargs):
        raise AssertionError("Unexpected external I/O")

    books = _make_gateway(forbidden)
    books.get_instrument_meta = gw.get_instrument_meta
    books.ws.register_instrument_meta(await gw.get_instrument_meta(task.spot_symbol, InstrumentType.SPOT))
    gw.event_bus = books.event_bus
    gw.get_orderbook = books.get_orderbook
    gw.get_cached_orderbook = books.get_cached_orderbook
    observed = []

    async def get(path, params, **kwargs):
        assert path == "/api/v5/market/books"
        symbol, depth = params["instId"], int(params["sz"])
        stamp = now_ms() - 30
        if gw.requests and symbol == task.spot_symbol and not observed:
            # In this HTTP request, a live WS update arrives before the response.
            await books.ws.handle_public_message(json.dumps({
                "arg": {"channel": "books5", "instId": symbol},
                "data": [levels(D(95), 5, stamp)],
            }))
            current = books.get_cached_orderbook(symbol, InstrumentType.MARGIN)
            observed.append((current.best_bid.price, current.ts_ms))
            return [levels(D(100), depth, stamp + offset_ms)]
        return [levels(D(100), depth, stamp)]

    books.http.get = get
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 6)
        sells = [r for r in gw.requests if r.side == OrderSide.SELL]
        assert len(observed) == 1 and observed[0][0] == 95
        bids = books.get_cached_orderbook(task.spot_symbol, InstrumentType.MARGIN, max_age_ms=5000)
        print("offset_ms", offset_ms, "seen_ws_bid", observed[0][0], "cached_bid", bids.best_bid.price,
              "status", task.status, "spot_sends", len(sells), "reason", task.error)
        if offset_ms <= 0:
            assert len(sells) == 1, "Unexpected second sell after adverse WS update"
            assert task.spot_notional == 0
            assert bids.best_bid.price == 95
        else:
            assert len(sells) == 2 and task.status == "completed"
    finally:
        await engine.shutdown()


def raw_book(price, depth, stamp, quantity='1000'):
    raw = levels(D(price), depth, stamp)
    for side in ('bids', 'asks'):
        for row in raw[side]:
            row[1] = quantity
    return raw


async def real_books(kind):
    """Actual HTTP mock transport, metadata/book parsing, WS decoder and cache."""
    import httpx
    from test_okx_gateway_http import _spot_instrument_raw, _swap_instrument_raw
    symbol = 'BTC-USDT-SWAP' if kind == InstrumentType.PERP else 'BTC-USDT'
    state = {'rest': None, 'reads': 0}

    def handler(request):
        if request.url.path == '/api/v5/public/instruments':
            raw = _swap_instrument_raw() if kind == InstrumentType.PERP else _spot_instrument_raw()
            return httpx.Response(200, json={'code': '0', 'data': [raw]})
        assert request.url.path == '/api/v5/market/books'
        state['reads'] += 1
        return httpx.Response(200, json={'code': '0', 'data': [state['rest']]})

    books = _make_gateway(handler)
    await books.get_instrument_meta(symbol, kind)
    return books, symbol, state


async def push_book(books, symbol, raw):
    await books.ws.handle_public_message(json.dumps({
        'arg': {'channel': 'books5', 'instId': symbol}, 'data': [raw],
    }))


def cached_aliases(books, symbol, kind):
    current = books.get_cached_orderbook(symbol, kind)
    assert current is not None
    if kind in {InstrumentType.SPOT, InstrumentType.MARGIN}:
        assert books.get_cached_orderbook(symbol, InstrumentType.SPOT) is current
        assert books.get_cached_orderbook(symbol, InstrumentType.MARGIN) is current
    return current


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [InstrumentType.SPOT, InstrumentType.MARGIN, InstrumentType.PERP])
@pytest.mark.parametrize('offset', [-20, 0, 10], ids=['older-rest', 'equal-rest', 'newer-rest'])
async def test_real_gateway_cache_and_rest_return_follow_market_time(kind, offset):
    books, symbol, state = await real_books(kind)
    stamp = now_ms() - 100
    try:
        await push_book(books, symbol, raw_book('95', 5, stamp))
        ws_book = cached_aliases(books, symbol, kind)
        state['rest'] = raw_book('100', 20, stamp + offset)
        result = await books.get_orderbook(symbol, kind, depth=20)
        current = cached_aliases(books, symbol, kind)
        if offset <= 0:
            assert result is current is ws_book
            assert current.best_bid.price == 95 and current.ts_ms == stamp
        else:
            assert result is current
            assert current.best_bid.price == 100 and current.ts_ms == stamp + offset
        assert state['reads'] == 1
    finally:
        await books.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [InstrumentType.SPOT, InstrumentType.MARGIN, InstrumentType.PERP])
async def test_delayed_ws_cannot_replace_newer_rest_and_equal_ws_wins(kind):
    books, symbol, state = await real_books(kind)
    stamp = now_ms() - 100
    try:
        state['rest'] = raw_book('100', 20, stamp)
        rest = await books.get_orderbook(symbol, kind, depth=20)
        await push_book(books, symbol, raw_book('95', 5, stamp - 20))
        assert cached_aliases(books, symbol, kind) is rest
        await push_book(books, symbol, raw_book('95', 5, stamp))
        ws = cached_aliases(books, symbol, kind)
        assert ws.best_bid.price == 95 and ws.ts_ms == stamp
        result = await books.get_orderbook(symbol, kind, depth=20)
        assert result is cached_aliases(books, symbol, kind) is ws
    finally:
        await books.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [InstrumentType.SPOT, InstrumentType.MARGIN, InstrumentType.PERP])
@pytest.mark.parametrize('side', ['bids', 'asks'])
async def test_same_price_changed_visible_quantity_rejects_old_depth(kind, side):
    books, symbol, state = await real_books(kind)
    stamp = now_ms() - 100
    try:
        ws_raw = raw_book('100', 5, stamp)
        ws_raw[side][3][1] = '2'
        await push_book(books, symbol, ws_raw)
        latest = cached_aliases(books, symbol, kind)
        state['rest'] = raw_book('100', 400, stamp - 20)
        result = await books.get_orderbook(symbol, kind, depth=400)
        assert result is cached_aliases(books, symbol, kind) is latest
        assert len(result.bids) == 5
        # Uses actual SWAP ctVal conversion as well as SPOT base quantities.
        expected = D('.02') if kind == InstrumentType.PERP else D(2)
        assert getattr(result, side)[3].qty_base == expected
    finally:
        await books.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', [InstrumentType.SPOT, InstrumentType.MARGIN, InstrumentType.PERP])
@pytest.mark.parametrize('offset', [-20, 0])
async def test_coherent_rest_supplements_depth_without_relabeling_ws(kind, offset):
    books, symbol, state = await real_books(kind)
    stamp = now_ms() - 100
    try:
        await push_book(books, symbol, raw_book('100', 5, stamp))
        latest = cached_aliases(books, symbol, kind)
        state['rest'] = raw_book('100', 400, stamp + offset)
        deep = await books.get_orderbook(symbol, kind, depth=400)
        assert len(deep.bids) == len(deep.asks) == 400
        assert deep.ts_ms == stamp + offset
        assert deep.bids[:5] == latest.bids and deep.asks[:5] == latest.asks
        assert cached_aliases(books, symbol, kind) is latest
        # A coherent equal-timestamp REST read must not turn WS provenance into
        # REST, allowing the following conflicting equal-timestamp read to win.
        state['rest'] = raw_book('95', 400, stamp)
        assert await books.get_orderbook(symbol, kind, depth=400) is latest
        assert cached_aliases(books, symbol, kind) is latest
        assert state['reads'] == 2
    finally:
        await books.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('adverse', [False, True], ids=['coherent-depth', 'final-send-conflict'])
async def test_market_snipe_uses_real_gateway_cache_at_final_send(tmp_path, monkeypatch, adverse):
    engine, gw, task, _ = await real_pipeline(tmp_path, monkeypatch, '500')
    task.request = task.request.model_copy(update={"min_acceptable_basis_bps": D("-50")})

    def forbidden(*args, **kwargs):
        raise AssertionError('Unexpected external I/O')

    books = _make_gateway(forbidden)
    books.get_instrument_meta = gw.get_instrument_meta
    for symbol, kind in ((task.spot_symbol, InstrumentType.MARGIN),
                         (task.perp_symbol, InstrumentType.PERP)):
        books.ws.register_instrument_meta(await gw.get_instrument_meta(symbol, kind))
    gw.event_bus = books.event_bus
    gw.get_cached_orderbook = books.get_cached_orderbook
    gw.get_orderbook = books.get_orderbook
    stamp = now_ms() - 100
    reads = []

    async def get(path, params, **kwargs):
        assert path == '/api/v5/market/books'
        reads.append((params['instId'], int(params['sz'])))
        return [raw_book('100', int(params['sz']), stamp - 20, '0.3')]

    books.http.get = get
    original_place = gw.place_order

    async def place(req, **kwargs):
        if req.side == OrderSide.SELL:
            await push_book(books, task.spot_symbol, raw_book('95', 5, now_ms(), '0.3'))
            # Delayed REST arrives between the last asynchronous depth check
            # and the real pre-submit callback. Its conflicting price must not
            # become authoritative again.
            await books.get_orderbook(task.spot_symbol, InstrumentType.MARGIN, depth=400)
        return await original_place(req, **kwargs)

    if adverse:
        gw.place_order = place
    try:
        for symbol in (task.spot_symbol, task.perp_symbol):
            await push_book(books, symbol, raw_book('100', 5, stamp, '0.3'))
        await engine.control(task.task_id, 'start')
        await asyncio.wait_for(task.runner, 5)
        if adverse:
            assert not gw.requests and task.spot_notional == 0
            assert task.control == 'pause' and not task.pending
            assert books.get_cached_orderbook(task.spot_symbol, InstrumentType.MARGIN).best_bid.price == 95
        else:
            assert task.status == 'completed', task.snapshot()
            assert task.spot_notional == task.hedged_notional == 500
            assert gw.spot + gw.perp == 0
            # read_frame performs the two existing cold account-preparation
            # book reads; the entry then needs one deeper read per leg.
            assert len(reads) == 4
            assert sum(depth == 20 for _, depth in reads) == 2
            assert sum(depth == 400 for _, depth in reads) == 2
            assert all(len(books.get_cached_orderbook(sym, kind).bids) == 5
                       for sym, kind in ((task.spot_symbol, InstrumentType.MARGIN),
                                         (task.perp_symbol, InstrumentType.PERP)))
    finally:
        await engine.shutdown()
        await books.close()
