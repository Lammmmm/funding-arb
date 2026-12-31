"""Entries, hedges and the account sample must not queue behind background reads."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import OrderSide
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.http_client import OkxHttpClient, priority_reads
from funding_arb.gateways.okx.rate_limiter import (
    OKX_RATE_LIMIT_RULES,
    OkxRateLimiter,
    build_identity_key,
    classify_okx_endpoint_bucket,
)

BOOKS = "/api/v5/market/books"
# Documented on 2026-12-27: requests per two seconds.
OFFICIAL = {
    BOOKS: 40,
    "/api/v5/public/time": 10,
    "/api/v5/public/interest-rate-loan-quota": 2,
    "/api/v5/public/discount-rate-interest-free-quota": 2,
    "/api/v5/public/position-tiers": 10,
    "/api/v5/account/trade-fee": 5,
    "/api/v5/account/config": 5,
    "/api/v5/account/interest-limits": 5,
    "/api/v5/account/balance": 10,
    "/api/v5/account/positions": 10,
    "/api/v5/account/max-size": 20,
    "/api/v5/market/index-tickers": 20,
}


def client(limiter, handler=None):
    def ok(request):
        if request.url.path == "/api/v5/public/time":
            return httpx.Response(200, json={"code": "0", "data": [{"ts": "1798340000000"}]})
        return httpx.Response(200, json={"code": "0", "data": [{}]})

    return OkxHttpClient(
        ExchangeCredentials("k", "s", "p", simulated=False),
        transport=httpx.MockTransport(handler or ok), rate_limiter=limiter,
    )


@pytest.mark.parametrize("path, official", OFFICIAL.items())
def test_no_bucket_exceeds_the_documented_limit(path, official):
    rule = OKX_RATE_LIMIT_RULES[classify_okx_endpoint_bucket("GET", path)]
    assert (rule.max_requests + rule.priority_extra) * 2 / rule.window_sec <= official


@pytest.mark.asyncio
async def test_orders_do_not_wait_for_a_market_data_cooldown():
    """2026-12-27 02:59:02: an entry waited 6.5 s to synchronize the clock."""
    limiter = OkxRateLimiter(jitter_ratio=0)
    http = client(limiter)
    await limiter.record_rate_limit("public_market", "ip")
    try:
        async with asyncio.timeout(1):
            await http.post("/api/v5/trade/order", body={"instId": "SOL-USDT"})
    finally:
        await http.close()


@pytest.mark.asyncio
async def test_a_rejected_catalog_does_not_block_prices_or_funding():
    limiter = OkxRateLimiter(jitter_ratio=0)
    path = "/api/v5/public/interest-rate-loan-quota"
    await limiter.record_rate_limit(classify_okx_endpoint_bucket("GET", path), "ip")
    http = client(limiter)
    try:
        async with asyncio.timeout(1):
            await http.get("/api/v5/public/funding-rate", params={"instId": "SOL-USDT-SWAP"})
    finally:
        await http.close()


@pytest.mark.asyncio
async def test_every_connection_of_an_account_uses_the_same_quota():
    """2026-12-31 19:09: a close had its own count beside the borrow tasks, and OKX refused both."""
    limiter = OkxRateLimiter(jitter_ratio=0)
    shared, close = client(limiter), client(limiter)
    path = "/api/v5/account/balance"
    try:
        await close.get(path, auth=True)  # Nobody has asked for the account yet.
        shared.set_uid("42")
        for http in (shared, close):
            await http.get(path, auth=True)
        assert [len(limiter._windows["account_read", k]) for k in ("uid:42", close.quota_identity("")
                )] == [2, 2]
        await limiter.record_rate_limit("account_read", shared.quota_identity("account_read"))
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await close.get(path, auth=True)
        other = OkxHttpClient(ExchangeCredentials("other", "s", "p", simulated=False), rate_limiter=limiter)
        assert other.quota_identity("account_read").startswith("key:")
        assert close.quota_identity("public_market", auth=False) == "ip"
    finally:
        await shared.close()
        await close.close()


@pytest.mark.asyncio
async def test_orders_of_one_coin_do_not_use_up_the_slots_of_another():
    """OKX allows 60 per two seconds for every instrument."""
    limiter = OkxRateLimiter(jitter_ratio=0)
    http = client(limiter)
    http.set_uid("42")

    async def send(path, body):
        async with asyncio.timeout(0.05):
            await http.post("/api/v5/trade/" + path, body=body)

    try:
        await http.post("/api/v5/trade/order", body={"instId": "SOL-USDT"})
        for _ in range(29):
            await send("amend-order", {"instId": "SOL-USDT"})
            await send("cancel-batch-orders", [{"instId": "SOL-USDT"}, {"instId": "SOL-USDT"}])
        await send("cancel-order", {"instId": "SOL-USDT"})
        with pytest.raises(TimeoutError):
            await send("order", {"instId": "SOL-USDT"})
        await send("order", {"instId": "SOL-USDT-SWAP"})
        # Neither does a refusal.
        await limiter.record_rate_limit("trade_write", http.quota_identity("trade_write", "SOL-USDT-SWAP"))
        with pytest.raises(TimeoutError):
            await send("order", {"instId": "SOL-USDT-SWAP"})
        await send("order", {"instId": "BTC-USDT-SWAP"})
        # Batches count by order, for the whole account.
        assert http.quota_identity("batch_place", "SOL-USDT") == "uid:42"
    finally:
        await http.close()


@pytest.mark.asyncio
async def test_background_books_leave_room_for_the_entry_runner():
    limiter = OkxRateLimiter(jitter_ratio=0)
    http = client(limiter)
    try:
        async with asyncio.timeout(1):
            await asyncio.gather(*(http.get(BOOKS, params={"instId": str(i)}) for i in range(20)))
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.1):
                await http.get(BOOKS, params={"instId": "background"})

        async def runner():
            priority_reads.set(True)
            for i in range(8):
                await http.get(BOOKS, params={"instId": str(i)})
            with pytest.raises(TimeoutError):  # the shared total stays bounded
                async with asyncio.timeout(0.1):
                    await http.get(BOOKS, params={"instId": "9th"})

        async with asyncio.timeout(1):
            await asyncio.create_task(runner())
        assert priority_reads.get() is False
    finally:
        await http.close()


@pytest.mark.asyncio
async def test_rejected_books_still_stop_every_caller():
    limiter = OkxRateLimiter(jitter_ratio=0)
    await limiter.record_rate_limit("orderbook_read", "ip")
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await limiter.acquire("orderbook_read", "ip", priority=True)


@pytest.mark.asyncio
async def test_snipe_runner_and_hedger_read_books_as_entries(tmp_path):
    from test_market_snipe import finish_task, setup

    engine, gw, task, _ = await setup(tmp_path, "1500")
    lanes, book, place = [], gw.get_orderbook, gw.place_order

    async def observe(*args, **kwargs):
        lanes.append(priority_reads.get())
        return await book(*args, **kwargs)

    async def order(req, **kwargs):
        if req.side == OrderSide.BUY:
            lanes.append(priority_reads.get())
        return await place(req, **kwargs)

    gw.get_orderbook, gw.place_order = observe, order
    # A quiet coin: the pushed book is too old, so every batch reads one by REST.
    cached = gw.get_cached_orderbook
    gw.get_cached_orderbook = lambda *args, **kwargs: replace(
        cached(*args, **kwargs), ts_ms=now_ms() - 1100)
    try:
        await engine.control(task.task_id, "start")
        assert (await finish_task(engine, task))["status"] == "completed"
        assert len(lanes) > 3 and all(lanes)
        assert priority_reads.get() is False
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_patrol_prices_only_coins_it_reports(tmp_path):
    """Nine coins closed days ago were looked up every round, which filled the book quota."""
    from funding_arb.risk.global_risk import GlobalRiskConfig
    from funding_arb.risk.position_manager import PositionRiskManager

    looked_up = []

    async def book(symbol, *args, **kwargs):
        looked_up.append(symbol)
        return SimpleNamespace(mid_price=D(2))

    def balance(debt, equity="0"):
        return SimpleNamespace(liability_base=D(debt), interest_base=D(0),
                               equity_base=D(equity), cash_balance_base=D(equity))

    gw = SimpleNamespace(
        get_orderbook=book,
        get_all_swap_positions=AsyncMock(return_value=[]),
        get_account_health_and_balances=AsyncMock(return_value=(None, {
            "BARD": balance("0", "0.01"), "NOT": balance("100", "-100"),
        })),
    )
    manager = PositionRiskManager(risk_config=GlobalRiskConfig())
    manager.configure_runtime(
        gateway_provider=AsyncMock(return_value=gw),
        managed_ccys_provider=AsyncMock(return_value=["BARD", "EGLD", "NOT"]),
    )
    reports = await manager.run_patrol_once()
    assert looked_up == ["NOT-USDT-SWAP"]
    assert [r.base_ccy for r in reports] == ["NOT"] and reports[0].net_delta_usdt == D(-200)


EIGHT = ("SOL", "MOVE", "CRO", "GALA", "GRAM", "NOT", "TRUMP", "WLD")


@pytest.mark.asyncio
@pytest.mark.parametrize("busy", [False, True])
async def test_an_account_sample_is_not_slowed_by_its_own_or_background_reads(busy):
    """One sample of eight coins needs more public reads than the old shared 20 per 2 s."""
    from test_market_snipe_probe_io import sample_gateway

    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import read_frame

    gw, state = sample_gateway(EIGHT, delay=0.02, limited=True)
    state["bulk_stale_ms"] = 17000  # the usual case: every index price is read again
    state["single_price_stale_ms"] = 0
    get = gw.http.get

    async def fresh_marks(path, params=None, **kwargs):  # unlike index prices, never old
        rows = await get(path, params=params, **kwargs)
        return [{**r, "ts": str(now_ms())} for r in rows] if path.endswith("mark-price") else rows

    gw.http.get = fresh_marks

    async def sample():
        priority_reads.set(True)
        started = asyncio.get_running_loop().time()
        await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D(20), market_snipe=True)
        return asyncio.get_running_loop().time() - started

    async def background(bucket, identity):
        while True:
            await gw.http.rate_limiter.acquire(bucket, identity)

    jobs = []
    try:
        await asyncio.create_task(sample())  # rules are cached from here on
        await asyncio.sleep(2.1)
        if busy:
            uid = build_identity_key(auth=True, api_key=gw.http.credentials.api_key, uid=gw.http._uid)
            jobs = [asyncio.create_task(background(*key)) for key in (
                ("public_market", "ip"), ("orderbook_read", "ip"), ("index_read", "ip"),
                ("account_read", uid), ("positions_read", uid),
            )]
            await asyncio.sleep(0.1)
        assert await asyncio.create_task(sample()) < 1
    finally:
        for job in jobs:
            job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        await gw.close()
