"""The own first market order uses up the best bids. The rest must not follow them down at once.

ZRX, 2026-12-30: 500 USDT at market moved the best bid from 0.0637 to 0.06347. All 14 limit
orders were lowered to it after 36 ms and sold there, 0.35% below the price of a moment before.
"""

import asyncio
import time

import pytest
from loguru import logger
from test_market_snipe_limit_follow import D, Exchange, fast, flat, start, until  # noqa: F401

from funding_arb.core.enums import OrderSide, OrderType
from funding_arb.execution import limit_chase


class Dented(Exchange):
    """The market order moves the bid from 99.9 to 99.4. Some buyers would pay more than that."""

    def __init__(self, after="99.4", willing="0", coins=10**6, **options):
        super().__init__(**{"buyers": False, **options})
        self.after, self.willing, self.coins = D(after), D(willing), D(coins)
        self.asks = []  # Every price wanted, with its time, also the refused ones.

    async def fill(self, state, qty, price):
        if state.order_type == OrderType.MARKET:
            self.bid, self.dented = self.after, time.monotonic()
        await super().fill(state, qty, price)

    async def reach(self, state):
        if state.price <= self.willing and (take := min(self.coins, state.remaining_qty_base)):
            self.coins -= take
            return await self.fill(state, take, state.price)
        await super().reach(state)

    async def amend_orders(self, reqs):
        self.asks.append((time.monotonic() - self.dented, reqs[0].new_price))
        return await super().amend_orders(reqs)

    @property
    def prices(self):
        return [price for _, price in self.asks]


@pytest.fixture(autouse=True)
def glide(fast, monkeypatch):  # noqa: F811
    for name, value in dict(GLIDE_SEC=1.0, REACTION_SEC=.2, LOWER_EVERY_SEC=.4,
                            AFTER_LOCK_SEC=60, AFTER_SALE_SEC=60, POLL_EVERY_SEC=3,
                            RATES_EVERY_SEC=20, KEEP_ALIVE_EVERY_SEC=7,
                            UNPROTECTED_SEC=20).items():
        monkeypatch.setattr(limit_chase, name, value)


def limit_prices(gw):
    return [price for kind, _, price in gw.tried if kind == OrderType.LIMIT]


@pytest.mark.asyncio
async def test_the_price_comes_down_to_the_bid_in_small_steps_within_a_second(tmp_path):
    gw, lines = Dented(), []
    sink = logger.add(lambda m: lines.append(m.record["message"]), level="INFO")
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: gw.bid in gw.prices)
        # The book already showed the lower bid when the rest was priced.
        assert len(gw.batches) == 1 and set(limit_prices(gw)) <= {D("99.9"), D("99.85")}
        path = [limit_prices(gw)[0], *gw.prices]
        falls = [a - b for a, b in zip(path, path[1:], strict=False)]
        assert min(falls) > 0 and max(falls) <= D("0.2") and len(falls) >= 7  # 10 at best.
        assert .9 < gw.asks[-1][0] < 1.6
        for at, price in gw.asks[:-1]:  # Each no lower than its share of the second.
            assert price >= D("99.9") - D("0.5") * (int(at * 10) + 1) / 10
        assert {s.price for s in gw.live.values()} == {gw.bid} and not gw.cancels
        await asyncio.sleep(.2)
        assert gw.prices[-1] == gw.bid  # And stays there.
        assert not any(price % D("0.01") for price in gw.prices)
        assert sum(" -> " in line for line in lines) == len(gw.prices)  # To be read later.
    finally:
        logger.remove(sink)
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("willing", ["99.9", "99.7", "99.55"])
async def test_buyers_who_would_pay_more_than_the_bid_do(tmp_path, willing):
    gw = Dented(willing=willing)
    engine, t = await start(tmp_path, gw)
    try:
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw) and not gw.cancels, t.snapshot()
        sold = {f.fill_price for cid, fills in gw.fills.items() for f in fills
                if gw.states[cid].order_type == OrderType.LIMIT}
        assert max(sold) <= D(willing) and min(sold) >= D(willing) - D("0.1") > gw.bid
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("willing", ["99.9", "99.7"])
async def test_a_sale_on_the_way_makes_the_next_step_wait(tmp_path, willing):
    gw = Dented(willing=willing, coins=2)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: gw.bid in gw.prices)
        path = [(0, limit_prices(gw)[0]), *gw.asks]
        waits = [(b[0] - a[0], a[1]) for a, b in zip(path, path[1:], strict=False)]
        paused = [gap for gap, price in waits if price <= D(willing)][0]
        assert .19 <= paused < .45 and sum(gap >= .19 for gap, _ in waits) <= 3
        # The last step does not wait for AFTER_SALE_SEC, there is room only now.
        assert gw.asks[-1][0] < 1.8 and t.resting_price == gw.bid
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_pool_that_runs_short_ends_the_steps(tmp_path):
    """A lower price will rarely be allowed, so every chance goes for the full way."""
    gw = Dented(pool="17")
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: gw.asks)
        assert None in gw.batches[0] and any(gw.batches[0])
        assert set(limit_prices(gw)[:9]) <= {D("99.9"), D("99.85")}
        assert gw.prices[0] == gw.bid and gw.asks[0][0] < .5
        gw.pool = D(1)  # What comes back to the pool now is offered at the bid.
        await until(lambda: any(any(b) for b in gw.batches[1:]))
        assert gw.live and {s.price for s in gw.live.values()} == {gw.bid}
        # The next run finds its own first order again.
        await engine.control(t.task_id, "pause")
        await until(lambda: t.runner.done() and not t.resting and flat(gw))
        assert not t.gliding
        place, opening = gw.place_order, []

        async def watched(req, **options):
            if req.order_type == OrderType.MARKET and req.side == OrderSide.SELL:
                opening.append((t.gliding, t.first_order))
            return await place(req, **options)

        gw.place_order = watched  # The first order is known, and short of quota, within moments.
        await engine.control(t.task_id, "start")
        await until(lambda: opening)
        assert opening[0] == (True, None)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_refused_step_is_followed_by_the_full_way(tmp_path):
    gw = Dented()
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: len(gw.asks) >= 2)
        gw.lent_out = True
        held = {s.price for s in gw.live.values()}
        before = len(gw.asks)
        await until(lambda: len(gw.asks) >= before + 4)
        assert {s.price for s in gw.live.values()} == held and min(held) > gw.bid
        assert set(gw.prices[before + 1:]) == {gw.bid}
        gw.lent_out = False
        await until(lambda: {s.price for s in gw.live.values()} == {gw.bid}, 1)
        assert not gw.cancels
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_bid_that_comes_back_ends_the_way_down(tmp_path):
    gw = Dented()
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: len(gw.asks) >= 2)
        gw.bid = D("99.95")
        await asyncio.sleep(.05)
        count, price = len(gw.asks), t.resting_price
        await asyncio.sleep(1.1)
        assert len(gw.asks) == count and t.resting_price == price > D("99.4")
        # From then on it is the market that moves, and the price follows it at once.
        gw.bid = D("99.3")
        await until(lambda: {s.price for s in gw.live.values()} == {gw.bid}, .5)
        assert len(gw.asks) == count + 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_the_minimum_basis_still_limits_every_step(tmp_path):
    gw = Dented()
    engine, t = await start(tmp_path, gw, min_acceptable_basis_bps=D(5))
    try:
        await until(lambda: len(gw.asks) >= 3)
        await asyncio.sleep(1.2)
        lowest = D("99.5") * D("1.0005")
        assert lowest <= t.resting_price < lowest + D("0.02") and min(gw.prices) >= lowest
    finally:
        await engine.shutdown()
