"""After the first market fill the rest of the quota is held and sold with limit orders."""

import asyncio
import time
from collections import deque
from dataclasses import replace
from decimal import ROUND_DOWN
from types import SimpleNamespace

import pytest
from loguru import logger
from test_market_snipe import D, FakeGateway, FakeRisk

from funding_arb.core.enums import (
    InstrumentType,
    OrderSide,
    OrderStatus,
    OrderType,
    PricingMode,
    VenueId,
)
from funding_arb.core.exceptions import (
    GatewayError,
    NetworkTransientError,
    OrderNotFoundError,
    ReconciliationPendingError,
    UnfavorableYieldWait,
)
from funding_arb.core.snipe_batches import ladder
from funding_arb.core.types import OrderBookSnapshot, OrderState, PriceLevel, now_ms
from funding_arb.execution import limit_chase
from funding_arb.execution.limit_chase import LimitChaser, chase_tag, give_way, line_up
from funding_arb.execution.market_snipe import (
    MarketSnipeEngine,
    MarketSnipeRequest,
    MarketSnipeUpdate,
)
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter, classify_okx_endpoint_bucket
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.strategy.quoter import compute_basis_limit_price, compute_effective_basis_bps


def pool_empty():
    return GatewayError(
        "OKX API error [51008]: Order failed. platform's loan quota is insufficient.", code="51008")


class Exchange(FakeGateway):
    """A loan pool in coins, a book with one's own orders in it, and the countdown."""

    def __init__(self, pool="1000", bid="99.9", ask="100.3", buyers=True):
        super().__init__()
        self.pool, self.bid, self.ask = D(pool), D(bid), D(ask)
        self.front = {}  # Orders of others in front of the best ask.
        self.buyers = buyers  # Whether the best bid takes a limit order that reaches it.
        self.perp_ask = D("99.5")
        self.live, self.tags, self.tried = {}, {}, []
        self.amends, self.cancels, self.countdown = [], [], {}
        self.batches = []  # Accepted quantities of every request, None for a refusal.
        self.net_apr, self.margin = D(500), D(9)
        self.lose_reply = self.refuse_amend = self.offline = False

    def book(self, kind):
        if kind == InstrumentType.PERP:
            bids, asks = {self.perp_ask - D(".1"): D(10**6)}, {self.perp_ask: D(10**6)}
        else:
            bids, asks = {self.bid: D(10**6)}, {
                **self.front, self.ask: D(50), self.ask + 1: D(10**6)}
            for state in self.live.values():
                asks[state.price] = asks.get(state.price, D(0)) + state.remaining_qty_base
        return (tuple(PriceLevel(p, asks_or_bids[p]) for p in order)
                for asks_or_bids, order in (
                    (bids, sorted(bids, reverse=True)), (asks, sorted(asks))))

    def get_cached_orderbook(self, symbol, kind, **kwargs):
        if self.offline:
            return None
        bids, asks = self.book(kind)
        return OrderBookSnapshot(VenueId.OKX, symbol, bids, asks, inst_type=kind)

    async def get_orderbook(self, symbol, kind, **kwargs):
        if self.offline:
            raise NetworkTransientError("offline")
        return self.get_cached_orderbook(symbol, kind)

    async def place_order(self, req, *, pre_submit_check=None):
        if req.side == OrderSide.BUY:
            self.price = self.perp_ask
            return await super().place_order(req, pre_submit_check=pre_submit_check)
        if pre_submit_check:
            pre_submit_check()
        market = req.order_type == OrderType.MARKET
        # Like OKX, a market order in USDT fills whole lots.
        qty = (req.market_quote_notional_usdt / self.bid).quantize(D(".1"), ROUND_DOWN) if (
            market) else req.qty_base
        self.tried.append((req.order_type, qty, req.price))
        await asyncio.sleep(0)
        if qty > self.pool:
            raise pool_empty()
        self.pool -= qty
        self.requests.append(req)
        cid = req.client_order_id
        state = self.states[cid] = OrderState(
            cid, "x" + cid, VenueId.OKX, req.symbol, req.inst_type, req.side, req.order_type,
            req.price, qty, status=OrderStatus.OPEN)
        self.fills[cid] = []
        if market:
            await self.fill(state, qty, self.bid)
        else:
            self.live[cid], self.tags[cid] = state, req.tag
            await self.event_bus.publish(replace(state))
        if self.lose_reply:
            raise NetworkTransientError("lost acknowledgement", outcome_unknown=True)
        return replace(state)

    async def place_orders(self, reqs, *, pre_submit_check=None):
        """Like OKX: one request, the orders taken in turn, each accepted or refused alone."""
        if pre_submit_check:
            pre_submit_check()
        results = []
        for req in reqs:
            try:
                results.append(await self.place_order(req))
            except GatewayError as exc:
                results.append(exc)
        self.batches.append([None if isinstance(r, GatewayError) else r.qty_base for r in results])
        return results

    async def fill(self, state, qty, price):
        self.price = price
        last = state.filled_qty_base + qty >= state.qty_base
        paid = state.avg_fill_price * state.filled_qty_base + price * qty
        if last:
            self.live.pop(state.client_order_id, None)
        req = SimpleNamespace(client_order_id=state.client_order_id, symbol=state.symbol,
                              inst_type=state.inst_type, side=state.side)
        self.silent = getattr(self, "silent", False)
        bus, self.event_bus = self.event_bus, SimpleNamespace(publish=self.nothing) if (
            self.silent) else self.event_bus
        try:
            await self._fill(req, state, qty, last)
        finally:
            self.event_bus = bus
        state.avg_fill_price = paid / state.filled_qty_base

    async def nothing(self, *_):
        pass

    async def buy(self, qty):
        """Someone buys from the best resting orders."""
        left = D(qty)
        for state in sorted(self.live.values(), key=lambda s: s.price):
            take = min(left, state.remaining_qty_base)
            left -= take
            if take > 0:
                await self.fill(state, take, state.price)

    async def amend_orders(self, reqs):
        results = []
        for req in reqs:
            try:
                results.append(await self.amend_order(req))
            except GatewayError as exc:
                results.append(exc)
        return results

    async def cancel_orders(self, symbol, client_order_ids):
        for cid in client_order_ids:
            if cid in self.live:
                await self.cancel_order(symbol, None, client_order_id=cid)

    async def amend_order(self, req):
        state = self.live.get(req.client_order_id)
        if state is None:
            raise OrderNotFoundError("order is filled or cancelled", code="51503")
        if self.refuse_amend:
            raise GatewayError("amend refused", code="51502")
        self.amends.append((time.monotonic(), req.new_price))
        state.price = req.new_price
        if self.buyers and req.new_price <= self.bid:
            await self.fill(state, state.remaining_qty_base, self.bid)
        return replace(state)

    async def cancel_order(self, symbol, kind, *, client_order_id):
        state = self.live.pop(client_order_id, None)
        if state is None:
            raise OrderNotFoundError("already closed", code="51400")
        self.cancels.append(client_order_id)
        self.pool += state.remaining_qty_base
        state.status = OrderStatus.CANCELED
        await self.event_bus.publish(replace(state))
        return True

    async def cancel_all_after(self, seconds, *, tag):
        if self.offline:
            raise NetworkTransientError("offline")
        self.countdown[tag] = seconds

    async def get_funding_snapshot(self, symbol):
        return SimpleNamespace(funding_rate=D("-0.001"), interval_hours=4,
                               annualized_apr_pct=-(self.net_apr + 36))

    async def get_borrow_rate(self, ccy):
        return SimpleNamespace(daily_rate=D(36) / 36500)

    async def get_account_health(self):
        return SimpleNamespace(margin_ratio=self.margin)


@pytest.fixture(autouse=True)
def fast(request, monkeypatch):
    if not request.node.get_closest_marker("asyncio"):
        return  # The price rules are tested with the real numbers.
    for name, value in dict(CROSS_SEC=.4, MIN_STEP_SEC=.05, MAX_STEP_SEC=.2, REACTION_SEC=.02,
                            BOOK_LAG_SEC=.1, AMEND_SPACING_PER_ORDER_SEC=.01, POLL_EVERY_SEC=.1,
                            RATES_EVERY_SEC=.1, KEEP_ALIVE_EVERY_SEC=.05, UNPROTECTED_SEC=.6,
                            BOOK_GAP_SEC=.4, BELOW_FLOOR_SEC=.3, CANCEL_SEC=1).items():
        monkeypatch.setattr(limit_chase, name, value)
    monkeypatch.setattr(limit_chase, "QUOTING", limit_chase.QUOTING.model_copy(
        update={"min_requote_interval_ms": 30}))


async def start(tmp_path, gw, target="3500", **options):
    engine = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "market.sqlite"), risk=options.pop("risk", FakeRisk()),
        gateway_provider=lambda: asyncio.sleep(0, result=gw), confirmation_timeout_ms=400)
    await engine.initialize()
    await engine.create(MarketSnipeRequest(
        task_id="mstest123456", ccy="SOL", target_notional_usdt=D(target), retry_interval_ms=100,
        **{"limit_follow": True, "min_acceptable_basis_bps": D(-50), **options}))
    task = engine.tasks["mstest123456"]
    await engine.control(task.task_id, "start")
    return engine, task


async def until(condition, seconds=3):
    async with asyncio.timeout(seconds):
        while not condition():
            await asyncio.sleep(0.005)


def front(gw):
    """What buyers see first."""
    return min((s.price for s in gw.live.values()), default=None)


def flat(gw):
    return abs(gw.spot + gw.perp) < D(".1")


# Prices


def test_price_gives_way_from_the_quote_to_the_bid():
    step = dict(room=D(2), quote=D(100), tick=D(1), selling=False)
    assert give_way(D(0), waited_sec=29, **step) == 0
    assert give_way(D(0), waited_sec=31, **step) == 1
    assert give_way(D(2), waited_sec=999, **step) == 2  # never through the book
    assert give_way(D(0), waited_sec=99, **{**step, "selling": True}) == 0
    assert give_way(D(3), waited_sec=99, **step) == 3  # A narrow moment forgets nothing.
    assert give_way(D(0), waited_sec=99, **{**step, "room": D(-1)}) == 0


def test_fine_ticks_move_by_a_basis_point_and_no_faster_than_every_three_seconds():
    step = dict(room=D("0.5"), quote=D(100), tick=D("0.0001"), selling=False)
    assert give_way(D(0), waited_sec=2.9, **step) == 0
    assert give_way(D(0), waited_sec=3, **step) == D("0.01")


class Pricing:
    """A task with orders at given prices, and a book with lots of buyers at 0.01290."""

    def __init__(self, *resting, tick="0.00001", basis="-5"):
        self.chaser = LimitChaser(SimpleNamespace(risk=SimpleNamespace()))
        self.t = SimpleNamespace(
            resting=[], chase_shown=deque(), chase_price=None, chase_given=D(0),
            chase_top=D(0), chase_top_at=0.0, chase_since=0.0, chase_sold=D(0),
            acc=SimpleNamespace(gross_maker_filled_base=D(0)),
            spot_meta=SimpleNamespace(tick_size=D(tick), symbol="MOVE-USDT"),
            request=SimpleNamespace(min_acceptable_basis_bps=D(basis)))
        self.rest(*resting)

    def rest(self, *orders):
        self.t.resting = [
            SimpleNamespace(limit_price=D(p), unfilled=D(q), request=SimpleNamespace(price=D(p)))
            for p, q in orders]
        self.t.chase_price = D(orders[-1][0]) if orders else None

    @staticmethod
    def book(*asks, bids=(("0.01290", "900000"),)):
        return OrderBookSnapshot(VenueId.OKX, "MOVE-USDT", *(
            tuple(PriceLevel(D(p), D(q)) for p, q in side) for side in (bids, asks)))

    def quote(self, *asks):
        return self.chaser.quote(self.t, self.book(*asks))


def test_small_orders_in_front_are_ignored_as_when_closing():
    wall, tick = ("0.01300", "300000"), D("0.00001")
    assert Pricing().quote(wall) == D("0.01300") - tick
    # 10 USDT in front changes nothing, 26 USDT is worth following, also in two pieces.
    assert Pricing().quote(("0.01292", "770"), wall) == D("0.01300") - tick
    assert Pricing().quote(("0.01295", "2010"), wall) == D("0.01295") - tick
    assert Pricing().quote(("0.01292", "1000"), ("0.01295", "1010"), wall) == D("0.01295") - tick
    # Never at the bid, where it would sell at once.
    assert Pricing().quote(("0.01291", "300000")) == D("0.01291")


def test_own_orders_are_never_chased(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(limit_chase, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    wall, quote = ("0.01300", "300000"), D("0.01299")
    p = Pricing(("0.01296", "50000"), ("0.01296", "20000"))
    assert p.quote(("0.01296", "70000"), wall) == quote
    # Partly sold or moved: the book may still show how it was before.
    p.rest(("0.01296", "40000"))
    clock[0] += 1
    assert p.quote(("0.01296", "70000"), wall) == quote
    p.rest(("0.01294", "40000"))
    clock[0] += 1
    assert p.quote(("0.01296", "70000"), wall) == quote
    # Later, what still stands there belongs to someone else.
    clock[0] += 4
    assert p.quote(("0.01294", "40000"), ("0.01296", "70000"), wall) == D("0.01295")
    # Somebody joins at the own price.
    assert p.quote(("0.01294", "90000"), wall) == D("0.01293")
    # Alone in the book it stays where it is.
    p.t.chase_top = D("0.01297")
    assert p.quote(("0.01294", "40000")) == D("0.01297")


def test_one_slice_stands_in_front_and_the_next_ones_move_up():
    def orders(*rest):  # Coins left of 5 each, in the order of their prices.
        return [SimpleNamespace(limit_price=D(100 + n), unfilled=D(q),
                                request=SimpleNamespace(qty_base=D(5)))
                for n, q in enumerate(rest)]

    def prices(*rest):
        return [price for _, price in line_up(orders(*rest), D(100), D("0.1"))]

    assert prices(5, 5, 5) == [100, D("100.1"), D("100.2")]
    assert prices("2.5", 5, 5) == [100, D("100.1"), D("100.2")]
    # Less than half a slice left: the next one joins it.
    assert prices("2.4", 5, 5) == [100, 100, D("100.1")]
    # The small ones at the end stand together.
    assert prices(5, "2.5", "1.2", "0.6", "0.7") == [100, D("100.1")] + [D("100.2")] * 3
    # Whoever is cheapest already goes first, whatever its place in the list.
    first, second = orders(5, 5)
    assert [o for o, _ in line_up([second, first], D(100), D(1))] == [first, second]


def test_new_orders_start_behind_the_others():
    p = Pricing()
    step = D("0.00002")  # 10 bps, in whole ticks.
    assert p.chaser.lock_prices(p.t, D("0.01299"), 3) == [
        D("0.01299"), D("0.01299") + step, D("0.01299") + 2 * step]
    p.rest(("0.01310", "1"), ("0.01299", "1"))
    assert p.chaser.lock_prices(p.t, D("0.01299"), 1) == [D("0.01312")]


def test_undercutting_and_giving_way_never_add_up(monkeypatch):
    clock = [100.0]
    monkeypatch.setattr(limit_chase, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    p, start = Pricing(("0.01299", "300000")), D("0.01299")
    p.chaser._wait(p.t, D(0))
    p.t.chase_top, p.t.chase_top_at = start, clock[0]
    tick, bid, floor = D("0.00001"), D("0.01290"), D("0.01200")

    def after(seconds, quote, **limits):
        clock[0] += seconds
        orders = p.t.resting
        price = p.chaser.next_price(p.t, orders, **{
            "quote": D(quote), "floor": floor, "bid": bid, **limits})
        p.t.chase_price = price
        return price

    assert [after(7, "0.01299") for _ in range(4)] == [start - tick * n for n in (1, 2, 3, 4)]
    # Undercut at 0.01294: in front of it by one tick, not at the bid.
    assert after(1, "0.01293") == D("0.01293")
    assert after(1, "0.01299") == D("0.01295")  # It left at once: back to where it was.
    # It stays: after a while the waiting goes on from here, still not at the bid.
    assert {after(1, "0.01293") for _ in range(12)} == {D("0.01293")}
    assert after(20, "0.01293") == D("0.01292")
    # A rising market takes the price along, buyers at the present price hold it.
    assert after(1, "0.01310") == D("0.01309")
    p.t.acc.gross_maker_filled_base += 20000
    assert after(29, "0.01310") == D("0.01309")
    # Down to the bid in the end, never below the floor.
    assert [after(31, "0.01310") for _ in range(25)][-1] == bid
    assert after(1, "0.01310", floor=D("0.01301")) == D("0.01301")


def test_lowest_price_is_the_basis_limit_of_the_shared_module():
    perp = Pricing.book(("0.01295", "1000000"), bids=(("0.01294", "1"),))
    p = Pricing()
    lowest = p.chaser.lowest_price(p.t, p.book(("0.013", "1")), perp)
    assert lowest == compute_basis_limit_price(
        taker_book=perp, maker_side=OrderSide.SELL, min_acceptable_basis_bps=D(-5),
        tick_size=D("0.00001"), post_only=False)
    assert compute_effective_basis_bps(buy_leg_price=D("0.01295"), sell_leg_price=lowest) >= -5
    # It counts the depth that hedging everything the best bid takes would use.
    thin = Pricing.book(("0.01295", "450000"), ("0.01315", "450000"), bids=(("0.01294", "1"),))
    assert p.chaser.lowest_price(p.t, p.book(("0.013", "1")), thin) == D("0.01305")
    # Only what is visible, and the global limit when that is stricter.
    p.chaser.engine.risk.lowest_entry_price = lambda perp_price: perp_price * 2
    visible = Pricing.book(("0.01295", "10"), bids=(("0.01294", "1"),))
    assert p.chaser.lowest_price(p.t, p.book(("0.013", "1")), visible) == D("0.02590")


def test_rules_are_those_of_the_real_closing_tasks():
    config = limit_chase.QUOTING
    assert (config.pricing_mode, config.post_only) == (PricingMode.INSIDE_SPREAD, True)
    assert (config.min_requote_interval_ms, config.requote_tolerance_bps) == (400, D("1.5"))
    assert (config.min_anchor_notional_usdt, config.chase_immediately_on_undercut) == (25, True)


def test_every_task_has_its_own_valid_tag():
    tags = {chase_tag(f"mstask{n}") for n in range(50)}
    assert len(tags) == 50 and all(len(tag) == 16 and tag.isalnum() for tag in tags)


@pytest.mark.asyncio
async def test_a_refused_keep_alive_never_holds_back_orders():
    calls = []

    async def post(path, body=None, auth=False):
        calls.append((path, body, auth))
        return [{"triggerTime": "0", "tag": body["tag"], "ts": "0"}]

    await OkxExchangeGateway.cancel_all_after(SimpleNamespace(http=SimpleNamespace(post=post)), 30, tag="a1")
    assert calls == [("/api/v5/trade/cancel-all-after", {"timeOut": "30", "tag": "a1"}, True)]
    keep_alive = classify_okx_endpoint_bucket("POST", calls[0][0])
    order = classify_okx_endpoint_bucket("POST", "/api/v5/trade/order")
    assert keep_alive != order
    limiter = OkxRateLimiter()
    await limiter.record_rate_limit(keep_alive, "uid:1")
    await asyncio.wait_for(limiter.acquire(order, "uid:1", apply_jitter=False), 0.5)


# The whole flow


@pytest.mark.asyncio
async def test_first_order_is_market_and_the_rest_is_locked_then_sold_by_limit(tmp_path):
    gw, lines = Exchange(), []
    sink = logger.add(lambda m: lines.append(m.record["message"]), level="INFO")
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: gw.batches)
        assert [kind for kind, _, _ in gw.tried] == [OrderType.MARKET] + [OrderType.LIMIT] * 9
        # The whole rest in one request, in coins. The first a tick before the best ask.
        assert gw.batches == [[D(q) for q in (["4.9"] * 5 + ["2.4", "1.2", "0.6", "1.1"])]]
        price = D("100.29")
        assert min(p for _, _, p in gw.tried[1:]) == gw.tried[1][2] == price
        shown = t.snapshot()
        assert shown["limit_follow"] and shown["resting_orders"] == 9
        assert D(shown["resting_base"]) == D("29.8") and shown["next_batch_usdt"] == "0"
        await until(lambda: gw.countdown == {chase_tag(t.task_id): 30})
        # The price comes down step by step; nothing is cancelled for it.
        await until(lambda: front(gw) < price - D("0.05"))
        assert not gw.cancels
        await gw.buy("5")
        await until(lambda: gw.perp >= 10)  # Hedged while the rest still waits.
        assert t.status == "waiting_sale" and t.resting
        await asyncio.wait_for(t.runner, 8)
        shown = t.snapshot()
        assert shown["status"] == "completed", shown
        assert min(p for _, p in gw.amends) >= gw.bid and flat(gw) and not gw.cancels
        assert len(gw.batches) == 1 and gw.countdown == {chase_tag(t.task_id): 0}
        assert shown["resting_orders"] == 0 and shown["resting_price"] is None
        # What happened can be read later, in the log and on the page.
        note = shown["limit_note"]
        assert "限价单卖出 29.8 / 锁定 29.8 SOL" in note and "已撤回" not in note
        assert "比首笔市价 +" in note and "对冲均价 99.5，基差 +" in note and "底线 -50" in note
        text = "\n".join(line for line in lines if "mstest123456" in line)
        assert "locked 29.8 SOL from 100.29 up with 9 of 9 orders" in text
        assert "ms after the first order was accepted" in text
        assert "price 100.29 -> " in text and f"limit orders done: {note}" in text
    finally:
        logger.remove(sink)
        await engine.shutdown()
    again = MarketSnipeEngine(store=MarketSnipeStore(tmp_path / "market.sqlite"), risk=FakeRisk(),
                              gateway_provider=lambda: asyncio.sleep(0, result=gw))
    await again.initialize()
    assert again.tasks[t.task_id].snapshot()["limit_note"] == note
    await again.shutdown()


@pytest.mark.asyncio
async def test_a_small_pool_is_taken_in_one_request_and_more_is_locked_while_waiting(tmp_path):
    gw = Exchange(pool="17", buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.status == "waiting_inventory")
        # 12 are left after the first 5: what fits is taken, the rest is refused.
        taken = [D(q) for q in ("4.9", "4.9", "1.2", "0.6")]
        assert gw.batches[0] == [*taken[:2], *[None] * 4, *taken[2:], None]
        assert D(t.snapshot()["resting_base"]) == sum(taken) and gw.pool < D("0.6")
        assert front(gw) == t.chase_price
        # The next release is caught while the first orders still wait for buyers.
        held = set(gw.live)
        gw.pool += 100
        await until(lambda: len(gw.live) > len(held) and t.status == "waiting_sale")
        assert held <= set(gw.live) and all(k == OrderType.LIMIT for k, _, _ in gw.tried[1:])
        assert abs(t.progress_notional - 3500) < D("0.01") and engine._unlocked(t) < D("0.01")
        await until(lambda: front(gw) == t.chase_price)
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw), t.snapshot()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("ask", ["96", "104"])
async def test_target_counts_locked_coins_not_the_later_price(tmp_path, ask):
    """A lower price must not start a hunt for the last dollars, a higher one is no excess."""
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.resting and gw.perp >= 5)
        gw.ask, gw.bid, gw.perp_ask = D(ask), D(ask) - 1, D(ask) + (0 if D(ask) > 100 else -1)
        await until(lambda: t.chase_price is not None and abs(t.chase_price - D(ask)) < 1)
        await until(lambda: front(gw) == t.chase_price)
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 8)
        shown = t.snapshot()
        assert shown["status"] == "completed" and flat(gw), shown
        assert abs(t.spot_notional - 3500) > 50 and len(gw.batches) == 1
        assert "锁定的币数已全部卖出" in shown["completion_note"] or t.hedged_notional >= 3500
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_price_rises_with_the_perpetual_before_the_basis_gets_too_bad(tmp_path):
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw, min_acceptable_basis_bps=D(-5))
    try:
        await until(lambda: t.resting and gw.perp >= 5)
        gw.perp_ask = D(101)
        await until(lambda: all(s.price >= D("100.95") for s in gw.live.values()), 1)
        assert t.resting and not gw.cancels
        # A buyer now pays at least the floor.
        await gw.buy(3)
        await until(lambda: flat(gw))
        sold = [f.fill_price for cid in gw.live for f in gw.fills[cid]]
        assert sold and min(sold) >= D(101) * D("0.9995")
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_buyers_see_one_slice_at_a_time(tmp_path, monkeypatch):
    for name in ("CROSS_SEC", "MIN_STEP_SEC", "MAX_STEP_SEC"):
        monkeypatch.setattr(limit_chase, name, 60)
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: len(gw.live) == 9 and gw.perp >= 5)
        price, step = D("100.29"), D("0.11")
        level = lambda n: sum(  # noqa: E731
            s.remaining_qty_base for s in gw.live.values() if s.price == price + step * n)
        # From the first moment on, each slice one step behind the one before.
        assert [level(n) for n in range(5)] == [D("4.9")] * 5
        sent = [p for kind, _, p in gw.tried if kind == OrderType.LIMIT]
        assert sent == [price + step * n for n in range(9)]
        await until(lambda: len({s.price for s in gw.live.values()}) == 7)  # The small ones meet.
        # Half of it sold: the second one joins, the others move up.
        await gw.buy(3)
        await until(lambda: level(0) == D("6.8") and level(1) == D("4.9"), 1)
        # A large buyer gets the next ones too, at their higher prices.
        await gw.buy(10)
        await until(lambda: flat(gw) and front(gw) == price and level(0) >= D("2.5"), 1)
        assert not gw.cancels and max(f.fill_price for x in gw.fills.values() for f in x) > price
        for _ in range(12):
            await gw.buy(5)
            await asyncio.sleep(.05)
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw) and not gw.cancels, t.snapshot()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_price_follows_real_orders_both_ways_and_no_small_ones(tmp_path, monkeypatch):
    for name in ("CROSS_SEC", "MIN_STEP_SEC", "MAX_STEP_SEC"):
        monkeypatch.setattr(limit_chase, name, 60)  # Only the market moves the price here.
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.resting and gw.perp >= 5)
        gw.front = {D(100): D("0.2")}  # 20 USDT.
        await asyncio.sleep(.3)
        assert front(gw) == t.chase_price == D("100.29")
        gw.front = {D(100): D(5)}
        await until(lambda: front(gw) == D("99.99"), 1)
        gw.front = {}
        await until(lambda: front(gw) == D("100.29"), 1)
        # A jump of the spot market alone never costs the quota.
        gw.ask, gw.bid = D(120), D("99.9")
        await until(lambda: front(gw) == D("105.30"), 1)
        await asyncio.sleep(.2)
        assert t.resting and not gw.cancels and t.chase_price == D("105.30")
        # The minimum basis needing as much does: the approval was for a lower price.
        gw.perp_ask = D(120)
        await until(lambda: "底线价比锁定时高出 5%" in t.limit_note)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_switch_is_off_by_default_and_survives_storage_and_editing(tmp_path):
    gw = Exchange()
    engine, t = await start(tmp_path, gw, target="1500", limit_follow=False)
    await asyncio.wait_for(t.runner, 5)
    assert t.status == "completed" and {k for k, _, _ in gw.tried} == {OrderType.MARKET}
    assert not gw.countdown and not t.snapshot()["limit_follow"]
    stored = {k: v for k, v in t.request.model_dump(mode="json").items() if k != "limit_follow"}
    assert MarketSnipeRequest.model_validate(stored).limit_follow is False
    await engine.shutdown()

    engine, t = await start(tmp_path / "b", Exchange(pool="0"), limit_follow=False)
    try:
        await engine.control(t.task_id, "pause")
        await asyncio.wait_for(t.runner, 5)
        edit = dict(target_notional_usdt=D(2000), retry_interval_ms=100, max_slippage_bps=D(20))
        await engine.update_parameters(t.task_id, MarketSnipeUpdate(**edit, limit_follow=True))
        assert t.request.limit_follow
        await engine.update_parameters(t.task_id, MarketSnipeUpdate(**edit))
        assert t.request.limit_follow  # An older page does not send the field.
    finally:
        await engine.shutdown()


# Locking the rest


@pytest.mark.parametrize("total", [60, 100, 333, 3000, 5500, 20000])
def test_ladder_takes_whatever_a_pool_holds(total):
    sizes = ladder(D(total), D(50))
    assert sum(sizes) == total and sizes[-1] < 100 and len(sizes) <= 20
    assert all(a >= b - 1 for a, b in zip(sizes, sizes[1:], strict=False))
    for pool in range(0, total + 200, 7):
        left = D(pool)
        for size in sizes:  # The exchange takes them in turn.
            left -= size if size <= left else 0
        assert left <= sizes[-1] or left == pool - total, (pool, sizes)


def test_ladder_respects_the_largest_order():
    assert ladder(D(3000), D(50)) == [500] * 5 + [250, 125, 62, 63]
    assert ladder(D(3000), D(50), D(400))[:7] == [400] * 6 + [300]
    assert ladder(D(90), D(50)) == [90]
    assert max(ladder(D(20000), D(50))) == 1429  # Larger slices, still one request.
    huge = ladder(D(10**6), D(50), D(1000))
    assert huge == [1000] * 20  # The next request takes the rest.


@pytest.mark.asyncio
async def test_the_rest_is_locked_before_the_first_order_is_reported_filled(tmp_path):
    gw = Exchange(buyers=False)
    release = asyncio.Event()
    fill = gw.fill

    async def slow(state, qty, price):
        if state.order_type == OrderType.MARKET:  # Accepted now, filled later.
            await gw.event_bus.publish(replace(state))
            asyncio.get_running_loop().create_task(later(state, qty, price))
        else:
            await fill(state, qty, price)

    async def later(state, qty, price):
        await release.wait()
        await fill(state, qty, price)

    gw.fill = slow
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.resting)
        assert t.spot_notional == 0 and t.opening_job and gw.perp == 0
        # The accepted order counts in full, so nothing is locked beyond the target.
        assert t.opening_notional == 500 and engine._unlocked(t) < 1
        shown = t.snapshot()
        assert D(shown["next_batch_usdt"]) == 0 and t.status in {"running", "waiting_sale"}
        release.set()
        await until(lambda: gw.perp >= D("4.9"))
        assert t.opening_notional == 0 and flat(gw)
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw), t.snapshot()
    finally:
        release.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_first_order_that_does_not_fill_completely_gives_everything_back(tmp_path):
    gw = Exchange(buyers=False)
    fill = gw.fill

    async def partial(state, qty, price):
        if state.order_type != OrderType.MARKET:
            return await fill(state, qty, price)
        await fill(state, D(2), price)
        state.status = OrderStatus.CANCELED
        await gw.event_bus.publish(replace(state))

    gw.fill = partial
    engine, t = await start(tmp_path, gw)
    try:
        await asyncio.wait_for(t.runner, 5)
        assert t.status == "paused" and "未完整成交" in t.error
        assert not gw.live and not t.pending and gw.spot == -2 and flat(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_an_empty_pool_is_tried_with_all_sizes_a_few_times_then_with_one(tmp_path):
    gw = Exchange(pool="5", buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: len(gw.batches) >= 8)
        assert [len(b) for b in gw.batches[:8]] == [9] * 5 + [1] * 3 and t.misses >= 8
        assert not t.resting and t.status in {"waiting_inventory", "running"}
        gw.pool = D(1000)  # One hit, and the rest follows at once.
        await until(lambda: engine._unlocked(t) < 1 and t.status == "waiting_sale")
        assert [len(b) for b in gw.batches if b[0]] == [1, 8] and t.misses == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_another_refusal_keeps_the_accepted_orders_and_names_the_reason(tmp_path):
    gw = Exchange(buyers=False)
    place = gw.place_order

    async def margin(req, **kwargs):
        if req.order_type == OrderType.LIMIT and req.qty_base > 3:
            raise GatewayError("OKX API error [51008]: Insufficient available margin", code="51008")
        return await place(req, **kwargs)

    gw.place_order = margin
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.status == "waiting_sale" and "available margin" in t.error)
        assert t.control == "run" and len(gw.batches) == 1 and len(gw.live) == 4
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_lock_does_not_wait_for_a_new_book(tmp_path):
    """On a quiet market the pushed book may be two seconds old. Reading it takes too long."""
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.resting)
        pushed = gw.get_cached_orderbook
        gw.get_cached_orderbook = lambda s, k, max_age_ms=1000, **kw: (
            replace(pushed(s, k), ts_ms=now_ms() - 2000) if max_age_ms >= 2000 else None)
        t.deep_books.clear()
        spot, perp = engine._known_books(t)
        assert spot.best_ask and perp.best_ask
        assert engine._check_limit_entry(t, D(101)) is None
        gw.get_cached_orderbook = lambda s, k, **kw: replace(pushed(s, k), ts_ms=now_ms() - 3500)
        t.deep_books.clear()
        assert engine._known_books(t) is None
        with pytest.raises(GatewayError, match="盘口过期"):
            engine._check_limit_entry(t, D(101))
    finally:
        await engine.shutdown()


# Giving the quota back


async def resting(tmp_path, gw=None, sold="3", **options):
    gw = gw or Exchange(buyers=False)
    engine, t = await start(tmp_path, gw, **options)
    await until(lambda: t.resting and t.status == "waiting_sale")
    await gw.buy(sold)
    await until(lambda: flat(gw) and gw.perp > 0)
    return engine, gw, t


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["pause", "stop"])
async def test_pause_returns_the_quota_and_keeps_what_was_sold_hedged(tmp_path, action):
    engine, gw, t = await resting(tmp_path)
    try:
        await engine.control(t.task_id, action)
        await asyncio.wait_for(t.runner, 5)
        assert t.status == {"pause": "paused", "stop": "stopped"}[action] and not t.pending
        assert not gw.live and flat(gw) and gw.pool == 1000 + gw.spot and gw.perp > 7
        assert not t.unaudited and not engine.reconcile_blocked
        assert "限价单卖出 3 / 锁定 29.8 SOL" in t.limit_note and "任务已暂停或停止" in t.limit_note
        if action == "pause":
            # The cancelled rest counts as open again: market first, then limit.
            assert t.can_edit_parameters
            tried = len(gw.tried)
            await engine.control(t.task_id, "resume")
            await until(lambda: t.resting and t.status == "waiting_sale")
            kinds = [k for k, _, _ in gw.tried[tried:]]
            assert kinds[0] == OrderType.MARKET and set(kinds[1:]) == {OrderType.LIMIT}
            assert abs(t.progress_notional - 3500) < D("0.01")
    finally:
        await engine.shutdown()
        assert not gw.live


@pytest.mark.asyncio
async def test_failed_hedge_cancels_everything_that_could_still_sell(tmp_path):
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.resting and flat(gw) and not t.acc.in_flight_hedge_qty_base)
        gw.fail_hedge = True
        await gw.buy(3)
        await asyncio.wait_for(t.runner, 5)
        assert t.hedge_failed and not gw.live and not [o for o in t.pending if o.limit]
        assert t.status in {"error", "reconciling"} and engine.reconcile_blocked
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("cause,text", [
    ("yield", "净年化"), ("margin", "保证金率"), ("books", "读不到盘口"),
    ("keep-alive", "断线自动撤单续期失败"), ("risk", "全局已暂停开仓"), ("amend", "没能及时抬价"),
    ("rise", "高出 5%"),
])
async def test_quota_is_returned_when_it_should_no_longer_be_sold(tmp_path, cause, text):
    risk = FakeRisk()
    risk.margin_floor = lambda: D(5)
    risk.refusal = ""
    risk.resting_refusal = lambda t: risk.refusal
    engine, gw, t = await resting(tmp_path, risk=risk)
    try:
        held = set(gw.live)
        if cause == "yield":
            gw.net_apr = D(-1)
        elif cause == "margin":  # Even while the rates cannot be read.
            gw.margin, gw.get_borrow_rate = D("4.9"), gw.nothing
        elif cause == "books":
            gw.get_cached_orderbook = lambda *a, **k: None
            gw.offline = True
        elif cause == "keep-alive":
            async def refused(seconds, *, tag):
                raise NetworkTransientError("offline")
            gw.cancel_all_after = refused
        elif cause == "risk":
            risk.refusal = "全局已暂停开仓或处于仅减仓模式"
        elif cause == "amend":
            gw.refuse_amend, gw.perp_ask = True, D(103)
        elif cause == "rise":
            gw.ask = gw.bid = gw.perp_ask = D(107)
        await until(lambda: held <= set(gw.cancels))
        await until(lambda: text in t.limit_note)
        assert t.control == "run" and not t.hedge_failed, t.error
        await until(lambda: flat(gw))
    finally:
        gw.offline = False
        await engine.shutdown()
        assert not gw.live


@pytest.mark.asyncio
async def test_admission_refusing_the_yield_returns_the_quota_at_once(tmp_path, monkeypatch):
    monkeypatch.setattr(limit_chase, "RATES_EVERY_SEC", 60)
    monkeypatch.setattr(limit_chase, "POLL_EVERY_SEC", 60)
    risk = FakeRisk()
    gw = Exchange(pool="17", buyers=False)
    engine, t = await start(tmp_path, gw, risk=risk)
    try:
        await until(lambda: t.resting and t.status == "waiting_inventory")

        async def refuse(*args):
            raise UnfavorableYieldWait("当前净年化 -3.0% 低于门槛 0%")

        risk.authorize = refuse
        await until(lambda: "低于门槛" in t.limit_note)
        assert not gw.live and t.control == "run"
        await until(lambda: t.status == "waiting_yield")
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_no_room_for_more_keeps_the_quota_already_held(tmp_path):
    risk = FakeRisk()
    gw = Exchange(pool="17", buyers=False)
    engine, t = await start(tmp_path, gw, risk=risk)
    try:
        await until(lambda: t.resting and t.status == "waiting_inventory")

        async def full(*args):
            raise ValueError("可用保证金已用满")

        allowed, risk.authorize = risk.authorize, full
        await until(lambda: "可用保证金已用满" in t.error)
        assert t.status == "waiting_sale" and t.control == "run" and gw.live and not gw.cancels
        # Once nothing rests any more, the same refusal pauses the task as before.
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 5)
        assert t.status == "paused" and "可用保证金已用满" in t.error and flat(gw)
        del allowed
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_unhedged_limit_shrinks_the_lock_and_counts_all_resting_coins(tmp_path, monkeypatch):
    monkeypatch.setattr("funding_arb.execution.market_snipe.LOCK_RETRY_SEC", 0.1)
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw, max_unhedged_usdt=D(1200))
    held = lambda: sum(s.qty_base for s in gw.live.values()) * D("100.3")  # noqa: E731
    try:
        # Less at first, while the market fill still waits for its hedge.
        await until(lambda: held() > 1100 and "敞口上限" in t.error)
        await asyncio.sleep(0.3)
        assert held() <= 1200 and t.control == "run" and t.status == "waiting_sale"
    finally:
        await engine.shutdown()


# Lost messages, restarts and crashes


@pytest.mark.asyncio
async def test_lost_reply_is_resolved_by_the_original_id(tmp_path):
    gw = Exchange(buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: gw.requests)
        gw.lose_reply = True
        await until(lambda: t.resting and t.status == "waiting_sale")
        gw.lose_reply = False
        assert len(gw.live) == 9 and len(gw.batches) == 1
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 5)
        assert t.status == "completed" and flat(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_fill_the_stream_missed_is_found_and_hedged(tmp_path):
    engine, gw, t = await resting(tmp_path, sold="0")
    try:
        await until(lambda: flat(gw))
        before = gw.perp
        gw.silent = True
        await gw.buy(4)
        gw.silent = False
        await until(lambda: gw.perp > before + 3, 2)
        assert flat(gw) and t.resting
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_exchange_side_countdown_ends_the_wait_and_the_task_goes_on(tmp_path):
    engine, gw, t = await resting(tmp_path)
    try:
        gw.pool = D(0)
        for cid in list(gw.live):  # What OKX does when the renewals stop coming.
            await gw.cancel_order("", None, client_order_id=cid)
        gw.pool = D(0)
        await until(lambda: t.status == "waiting_inventory" and not t.resting)
        assert t.control == "run" and flat(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_service_stop_leaves_no_order_behind(tmp_path):
    engine, gw, t = await resting(tmp_path)
    await asyncio.wait_for(engine.shutdown(), 5)
    assert not gw.live and flat(gw) and t.status == "paused" and not t.pending


@pytest.mark.asyncio
@pytest.mark.parametrize("gone", [False, True])
async def test_after_a_crash_leftover_orders_are_closed_before_others_are_blocked(tmp_path, gone):
    engine, gw, t = await resting(tmp_path)
    await until(lambda: flat(gw) and not t.acc.in_flight_hedge_qty_base)
    await engine._audit.join()
    # The process dies: no cancelling, no final writes.
    for job in asyncio.all_tasks():
        if job.get_name().startswith("market-"):
            job.cancel()
    await asyncio.sleep(0.05)
    assert gw.live
    if gone:  # Cancelled by the countdown and forgotten by the exchange.
        for cid in list(gw.live):
            gw.states.pop(cid)
            gw.live.pop(cid)
    again = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "market.sqlite"), risk=FakeRisk(),
        gateway_provider=lambda: asyncio.sleep(0, result=gw), confirmation_timeout_ms=400)
    await again.initialize()
    try:
        left = again.tasks[t.task_id]
        assert left.status == "reconciling" and left.pending and again.reconcile_blocked
        for order in left.pending:
            order.sent_ts_ms = now_ms() - 60_000
        await again.reconcile_inactive()
        assert left.status == "paused" and not left.pending and not gw.live, left.error
        assert not again.reconcile_blocked and left.next_batch == 500
        assert left.spot_notional == t.spot_notional
    finally:
        await again.shutdown()


@pytest.mark.asyncio
async def test_other_tasks_wait_instead_of_pausing_when_the_room_is_held(tmp_path):
    """The engine treats this refusal as a wait, not as a reason to stop."""
    risk = FakeRisk()

    async def held(*args):
        raise ReconciliationPendingError("账户剩余额度正被 ME 的限价挂单占用")

    risk.authorize = held
    engine, t = await start(tmp_path, Exchange(), risk=risk, limit_follow=False)
    try:
        await until(lambda: t.status == "waiting_reconcile")
        assert t.control == "run" and "ME" in t.error
    finally:
        await engine.shutdown()
