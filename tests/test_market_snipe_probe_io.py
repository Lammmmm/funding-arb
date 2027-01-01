"""Offline probe I/O checks: real OKX HTTP parsing/cache and real V2 risk."""

import asyncio
import time
from collections import Counter
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from test_market_snipe import setup
from test_market_snipe_gateway_race import push_book, raw_book
from test_okx_gateway_http import _make_gateway, _spot_instrument_raw, _swap_instrument_raw
from test_okx_v2_non_margin_coin import _gateway

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.risk.okx_v2 import read_frame


def sample_gateway(symbols=("SOL", "BTC", "ETH", "APE", "BABY", "WLFI"), *, delay=0, limited=False):
    """Real gateway/mapper, complete dynamic fixtures, optional real quota waits."""
    symbols = list(symbols)
    raw_get = _gateway(symbols, []).http.get
    state = dict(
        calls=[],
        delay=delay,
        malformed=None,
        lever="10",
        stale_ms=0,
        balance_reads=0,
        cash_change=False,
        debt="0",
        book_quantity="1000000",
        on_book=None,
    )

    def instrument(kind, symbol):
        base = symbol.split("-")[0]
        row = _swap_instrument_raw() if kind == "SWAP" else _spot_instrument_raw()
        row.update(
            instId=symbol,
            baseCcy=base,
            ctValCcy=base,
            ctType="linear",
            state="live",
            lever="10",
            maxMktSz="1000000",
            maxLmtSz="1000000",
        )
        if kind == "SWAP":
            row["ctVal"] = "0.1"
        return row

    async def handler(request):
        assert request.method == "GET", "Sample fixture must not submit exchange writes"
        path = request.url.path.removeprefix("/api/v5/")
        params = dict(request.url.params)
        state["calls"].append((path, params))
        if path == "market/books":
            state.setdefault("book_starts", {})[(params["instId"], params["sz"])] = (
                time.monotonic_ns()
            )
        if state["delay"]:
            await asyncio.sleep(state["delay"])
        stamp = str(now_ms() - state["stale_ms"])
        if path in {"market/index-tickers", "public/mark-price"} and "instId" not in params:
            stamp = str(now_ms() - state.get("bulk_stale_ms", 0))
        elif (
            path in {"market/index-tickers", "public/mark-price"}
            and params.get("instId") != "USDT-USD"
            and "single_price_stale_ms" in state
        ):
            stamp = str(now_ms() - state["single_price_stale_ms"])
        if path == "market/index-tickers":
            ids = [params["instId"]] if "instId" in params else [s + "-USDT" for s in symbols]
            rows = [dict(instId=i, idxPx="1" if i == "USDT-USD" else "100", ts=stamp) for i in ids]
        elif path == "public/mark-price":
            ids = [params["instId"]] if "instId" in params else [s + "-USDT-SWAP" for s in symbols]
            rows = [dict(instId=i, markPx="100", ts=stamp) for i in ids]
        elif path == "account/leverage-info":
            key = "ccy" if "ccy" in params else "instId"
            rows = [
                {key: i, "lever": state["lever"], "mgnMode": "cross", "posSide": "net"}
                for i in params[key].split(",")
            ]
        elif path == "account/interest-limits":
            ids = [params["ccy"]] if "ccy" in params else symbols
            rows = [
                {
                    "records": [
                        dict(
                            ccy=i,
                            rate="0.000001",
                            loanQuota="100000",
                            usedLmt="0",
                            surplusLmt=state.get("surplus", "100000"),
                        )
                        for i in ids
                    ]
                }
            ]
        elif path == "public/instruments" and "instId" in params:
            rows = [instrument(params["instType"], params["instId"])]
        elif path == "public/instruments" and params["instType"] == "SWAP":
            rows = [instrument("SWAP", base + "-USDT-SWAP") for base in symbols]
        elif path == "account/positions" and state.get("positions"):
            rows = [
                dict(instId=base + "-USDT-SWAP", pos="1", posSide="net", mgnMode="cross")
                for base in symbols
                if base != "SOL"
            ]
        elif path == "public/position-tiers":
            rows = state["tiers"](params) if "tiers" in state else [
                dict(tier="1", minSz="0", maxSz="1000000", mmr="0.02", imr="0.1", maxLever="10")
            ]
        elif path == "public/discount-rate-interest-free-quota":
            rows = [
                dict(ccy=s, details=[dict(tier="1", minAmt="0", maxAmt="", discountRate="0.5")])
                for s in symbols
            ]
        elif path == "market/books":
            if state["on_book"]:
                await state["on_book"](params)
            quantity = (
                state["book_quantity"] if not params["instId"].endswith("-SWAP") else "1000000"
            )
            rows = [raw_book("100", int(params["sz"]), now_ms() - 20, quantity)]
        else:
            rows = await raw_get(
                "/api/v5/" + path, params, auth=path.startswith(("account/", "trade/"))
            )
            for row in rows:
                if "ts" in row:
                    row["ts"] = stamp
                if path == "account/balance":
                    state["balance_reads"] += 1
                    row.update(
                        uTime=stamp,
                        adjEq="100000",
                        availEq="100000",
                        mgnRatio="1000",
                        imr="0",
                        mmr="0",
                    )
                    row.update(state["account"]() if "account" in state else {})
                    row["details"][0].update(eq="100000", cashBal="100000", availBal="100000")
                    for s in symbols:
                        cash = (
                            "2" if state["cash_change"] and state["balance_reads"] % 2 == 0 else "1"
                        )
                        if state.get("flat_target") and s == "SOL":
                            cash = "0"
                        row["details"].append(
                            dict(
                                ccy=s,
                                eq=cash,
                                cashBal=cash,
                                availBal="1",
                                liab="0"
                                if state.get("flat_target") and s == "SOL"
                                else state["debt"],
                                interest="0",
                            )
                        )
                elif path == "public/funding-rate":
                    row.update(
                        instId=params["instId"],
                        fundingRate="-0.001",
                        fundingTime=str(now_ms() + 3600000),
                        nextFundingTime=str(now_ms() + 7200000),
                    )
        bad = state["malformed"]
        if bad and path == bad[0] and (len(rows) > 1 or path == "account/interest-limits"):
            if path == "account/interest-limits":
                rows[0]["records"] = (
                    rows[0]["records"][1:]
                    if bad[1] == "missing"
                    else rows[0]["records"] + [rows[0]["records"][0]]
                )
            else:
                rows = rows[1:] if bad[1] == "missing" else rows + [rows[0]]
        return httpx.Response(200, json={"code": "0", "data": rows})

    gw = _make_gateway(handler)
    # Cache identity is unique to this offline account, across pytest event loops.
    gw.http.credentials = replace(gw.http.credentials, api_key="offline-" + uuid4().hex)
    if limited:
        limiter = OkxRateLimiter(jitter_ratio=0)
        gw.rate_limiter = gw.http.rate_limiter = limiter
    return gw, state


@pytest.mark.asyncio
async def test_bulk_inputs_are_fresh_and_strictly_keyed():
    gw, state = sample_gateway()
    symbols = ["SOL", "BTC", "ETH"]
    try:
        first = await gw.get_account_sample_inputs(symbols, symbols, symbols)
        assert len(state["calls"]) == 6
        assert set(first["index"]) == {s + "-USDT" for s in symbols}
        assert set(first["swap_leverage"]) == {s + "-USDT-SWAP" for s in symbols}
        state["lever"] = "5"
        second = await gw.get_account_sample_inputs(symbols, symbols, symbols)
        assert len(state["calls"]) == 12
        assert all(r["lever"] == "5" for r in second["margin_leverage"].values())
        assert all(r["lever"] == "10" for r in first["margin_leverage"].values())
    finally:
        await gw.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path",
    [
        "market/index-tickers",
        "public/mark-price",
        "account/leverage-info",
        "account/interest-limits",
    ],
)
@pytest.mark.parametrize("bad", ["missing", "duplicate"])
async def test_bulk_missing_or_duplicate_required_rows_block(path, bad):
    gw, state = sample_gateway()
    state["malformed"] = (path, bad)
    try:
        with pytest.raises(GatewayError, match="缺失或重复"):
            await gw.get_account_sample_inputs(["SOL", "BTC"], ["SOL", "BTC"], ["SOL", "BTC"])
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_bulk_leverage_chunks_twenty_and_keeps_all_currencies():
    symbols = ["C" + str(i) for i in range(25)]
    gw, state = sample_gateway(symbols)
    try:
        rows = await gw.get_account_sample_inputs(symbols, symbols, [])
        assert len(rows["index"]) == len(rows["margin_leverage"]) == 25
        leverage = [p for path, p in state["calls"] if path == "account/leverage-info"]
        assert len(leverage) == 4
        assert all(len(p.get("instId", p.get("ccy")).split(",")) <= 20 for p in leverage)
        assert not rows["interest"]
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_full_multi_coin_frame_matches_individual_queries_and_rechecks_cash():
    gw, state = sample_gateway()
    state["debt"] = "1"
    state["positions"] = True
    try:
        frame, usd = await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True)
        counts = Counter(path for path, _ in state["calls"])
        assert counts["account/leverage-info"] == 2
        assert counts["account/interest-limits"] == 1
        assert counts["public/mark-price"] == 1
        assert counts["market/index-tickers"] == 2  # USD conversion and USDT catalog
        state["calls"].clear()
        individual = SimpleNamespace(
            http=gw.http, get_orderbook=gw.get_orderbook, get_instrument_meta=gw.get_instrument_meta
        )
        other, other_usd = await read_frame(
            individual, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True
        )
        assert usd == other_usd and frame.coins == other.coins
        assert replace(frame, ts_ms=other.ts_ms, balance_ts=other.balance_ts) == other
        assert sum(path == "account/leverage-info" for path, _ in state["calls"]) == 12
        state["cash_change"] = True
        with pytest.raises(ValueError, match="采样期间现货余额、负债或持仓已变化"):
            await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True)
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_bulk_retains_original_market_timestamps():
    gw, state = sample_gateway()
    state["stale_ms"] = 21000
    try:
        # The existing FX guard fires; no returned-at timestamp makes stale data valid.
        with pytest.raises(ValueError, match="USDT/USD 价格无效或过期"):
            await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True)
    finally:
        await gw.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("thin_kind", [InstrumentType.MARGIN, InstrumentType.PERP])
async def test_deep_query_only_for_insufficient_leg_with_real_ws_cache(tmp_path, thin_kind):
    engine, fake, task, _ = await setup(tmp_path, "500")
    task.request = task.request.model_copy(update={"min_acceptable_basis_bps": D("-50")})
    gw, state = sample_gateway(["SOL"])
    state["book_quantity"] = "0.3"
    original = fake.get_instrument_meta
    fake.get_orderbook = gw.get_orderbook
    fake.get_cached_orderbook = gw.get_cached_orderbook
    gw.get_instrument_meta = original
    try:
        for kind, symbol in (
            (InstrumentType.MARGIN, task.spot_symbol),
            (InstrumentType.PERP, task.perp_symbol),
        ):
            meta = await original(symbol, kind)
            gw.ws.register_instrument_meta(meta)
            await push_book(
                gw, symbol, raw_book("100", 5, now_ms(), "0.3" if kind == thin_kind else "1000000")
            )

        # Both sides of the fetched perp must match the five visible levels.
        async def get(path, params, **kwargs):
            state["calls"].append(("market/books", dict(params)))
            return [raw_book("100", int(params["sz"]), now_ms() - 20, "0.3")]

        gw.http.get = get
        await engine._prepare(task)
        from test_market_snipe_book_priority import make_book

        other_kind = (
            InstrumentType.PERP if thin_kind == InstrumentType.MARGIN else InstrumentType.MARGIN
        )
        other_symbol = task.perp_symbol if other_kind == InstrumentType.PERP else task.spot_symbol
        latest = gw.get_cached_orderbook(other_symbol, other_kind)
        task.deep_books[(other_symbol, other_kind)] = make_book(
            latest,
            400,
            D(100),
            latest.bids[0].qty_base,
            latest.ts_ms - 20,
        )
        spot, perp, _ = await engine._liquid_books(task, budget=D(500))
        assert (perp if other_kind == InstrumentType.PERP else spot) is latest
        calls = [p for path, p in state["calls"] if path == "market/books"]
        assert len(calls) == 1
        assert calls[0]["instId"] == (
            task.spot_symbol if thin_kind == InstrumentType.MARGIN else task.perp_symbol
        )
        assert calls[0]["sz"] == "400"
    finally:
        await engine.shutdown()
        await gw.close()


async def sample_pipeline(
    tmp_path, monkeypatch, target="500", *, delay=0, limited=False, thin=True, symbols=None
):
    """Real gateway reads + actual read_frame/risk/SQLite, simulated executions."""
    from test_market_snipe_latency import real_pipeline

    engine, fake, task, _ = await real_pipeline(tmp_path, monkeypatch, target)
    task.request = task.request.model_copy(update={"min_acceptable_basis_bps": D("-50")})
    books, state = sample_gateway(
        symbols or ("SOL", "BTC", "ETH", "APE", "BABY", "WLFI"), delay=delay, limited=limited
    )
    state["book_quantity"] = "0.3" if thin else "1000000"
    state["flat_target"] = True
    state["positions"] = True
    state["debt"] = "1"
    fake.http = books.http
    fake.get_funding_snapshot = books.get_funding_snapshot
    fake.get_instrument_meta = books.get_instrument_meta
    fake.get_orderbook = books.get_orderbook
    fake.get_cached_orderbook = books.get_cached_orderbook
    fake.event_bus = books.event_bus
    fake.ws = books.ws
    if hasattr(books, "get_account_sample_inputs"):
        fake.get_account_sample_inputs = books.get_account_sample_inputs
    for symbol, kind in (
        (task.spot_symbol, InstrumentType.MARGIN),
        (task.perp_symbol, InstrumentType.PERP),
    ):
        books.ws.register_instrument_meta(await books.get_instrument_meta(symbol, kind))

    async def publish():
        for symbol in (task.spot_symbol, task.perp_symbol):
            quantity = "1000000" if symbol == task.perp_symbol else state["book_quantity"]
            price = state.get("ws_price", "100") if symbol == task.spot_symbol else "100"
            await push_book(books, symbol, raw_book(price, 5, now_ms(), quantity))

    await publish()

    async def stream():
        while True:
            await asyncio.sleep(0.05)
            await publish()

    feeder = asyncio.create_task(stream())
    shutdown = engine.shutdown

    async def close():
        try:
            await shutdown()
        finally:
            feeder.cancel()
            await asyncio.gather(feeder, return_exceptions=True)
            await books.close()

    engine.shutdown = close
    return engine, fake, task, state


@pytest.mark.asyncio
async def test_inventory_window_prefetches_depth_without_early_orders(tmp_path, monkeypatch):
    import time

    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, delay=0.03)
    task.request = task.request.model_copy(update={"retry_interval_ms": 500})
    gw.fail_spot_at = {
        n: GatewayError("platform's loan quota is insufficient", code="51008") for n in range(1, 5)
    }
    prefetched = []

    async def observe(params):
        if params["sz"] == "400" and task.retry_deadline_ns is not None:
            prefetched.append(
                (
                    state["book_starts"][(params["instId"], params["sz"])],
                    task.retry_deadline_ns,
                    params["instId"],
                )
            )

    state["on_book"] = observe
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        assert prefetched and all(
            stamp < deadline and symbol == task.spot_symbol
            for stamp, deadline, symbol in prefetched
        )
        entries = sorted(
            (o for o in task.orders.values() if o.request.side.value == "sell"),
            key=lambda o: o.timings["wire_send_ts_ms"],
        )
        assert len(entries) == 5
        assert all(
            b.timings["wire_send_ts_ms"] - a.timings["wire_send_ts_ms"] >= 499
            for a, b in zip(entries, entries[1:])
        )
        assert not any(
            p["instId"] == task.perp_symbol and p["sz"] == "400"
            for path, p in state["calls"]
            if path == "market/books"
        )
        assert gw.spot + gw.perp == 0 and not task.pending
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["pause", "stop", "adverse"])
async def test_prefetch_never_bypasses_later_control_or_latest_basis(tmp_path, monkeypatch, action):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, delay=0.02)
    task.request = task.request.model_copy(update={"retry_interval_ms": 500})
    gw.fail_spot_at = {1: GatewayError("platform's loan quota is insufficient", code="51008")}
    fired = asyncio.Event()

    async def change(params):
        if params["sz"] == "400" and task.retry_deadline_ns is not None and not fired.is_set():
            fired.set()
            if action == "adverse":
                state["ws_price"] = "95"
                # Only the spot changes, retaining the real perp ask at 100.01.
                await push_book(gw, task.spot_symbol, raw_book("95", 5, now_ms(), "1000000"))
            else:
                task.control = action
                task.control_version += 1
                task.changed.set()

    state["on_book"] = change
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert fired.is_set()
        assert len(gw.requests) == 1 and task.spot_notional == 0 and not task.pending
        assert task.control in {"pause", "stop"}
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_stale_bulk_prices_cannot_gain_admission(tmp_path, monkeypatch):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch)
    state["bulk_stale_ms"] = 21000
    state["single_price_stale_ms"] = 21000
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 5)
        assert not gw.requests and task.status == "paused"
        assert "行情补查仍过期" in task.error
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_batch_read_does_not_extend_rule_cache_ttl():
    from funding_arb.risk.okx_v2 import _rule_cache, MARKET_SNIPE_RULE_TTL_MS

    gw, state = sample_gateway()
    try:
        await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True)
        state["calls"].clear()
        await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True)
        assert not any(
            path in {"account/trade-fee", "public/position-tiers"} for path, _ in state["calls"]
        )
        cache = _rule_cache(gw)
        for key, (stamp, rows) in list(cache.items()):
            cache[key] = (stamp - MARKET_SNIPE_RULE_TTL_MS - 1, rows)
        state["calls"].clear()
        await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(150), market_snipe=True)
        assert sum(path == "account/trade-fee" for path, _ in state["calls"]) == 4
        assert sum(path == "public/position-tiers" for path, _ in state["calls"]) == 12
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_failed_prefetch_is_rechecked_after_deadline_without_early_pause(
    tmp_path, monkeypatch
):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, delay=0.02)
    task.request = task.request.model_copy(update={"retry_interval_ms": 500})
    gw.fail_spot_at = {1: GatewayError("platform's loan quota is insufficient", code="51008")}
    failed = []

    async def transient(params):
        if params["sz"] == "400" and task.retry_deadline_ns is not None and not failed:
            failed.append(True)
            raise GatewayError("temporary read failure")

    state["on_book"] = transient
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert failed and task.status == "completed", task.snapshot()
        assert len(gw.requests) == 3  # one inventory miss, then paired spot/perp fills
        assert not task.pending and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()
