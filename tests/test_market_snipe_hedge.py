"""The hedge of a catch must not give up. On 2027-01-01 MINA stayed 1,462 U short for an hour.

Five hedges followed each other within 0.3 seconds. The last one needed more than the five
levels of the stream showed. The deep book had enough, but a newer five-level update replaced
it, so the hedge was called impossible and never tried again.
"""

import asyncio
from dataclasses import replace
from decimal import Decimal as D

import pytest
from test_market_snipe import FakeRisk
from test_market_snipe_limit_follow import Exchange, fast, flat, start, until  # noqa: F401

from funding_arb.core.enums import InstrumentType, LegType, OrderSide, OrderStatus, VenueId
from funding_arb.core.exceptions import (
    GatewayError, NetworkTransientError, OrderNotFoundError, RateLimitError,
)
from funding_arb.core.types import OrderBookSnapshot, OrderState, PriceLevel, now_ms
from funding_arb.execution import limit_chase, market_snipe, snipe_keeper
from funding_arb.execution.market_snipe import MarketSnipeEngine
from funding_arb.risk.market_snipe import MarketSnipeRisk
from funding_arb.storage.market_snipe import MarketSnipeStore

NO_MARGIN = GatewayError("Insufficient USDT margin in account", code="51008")


def never_sent():
    exc = NetworkTransientError("OKX HTTP transport error: ConnectTimeout", outcome_unknown=True)
    exc.never_sent = True
    return exc


class Perps(Exchange):
    """Perpetual asks in levels of some coins. The stream shows five, a request shows all.

    What is bought is gone. ``stock`` is what the sellers still have.
    """

    def __init__(self, *args, level="3", stock="10000", **kwargs):
        super().__init__(*args, **kwargs)
        self.level, self.stock, self.pushes, self.deep = D(level), D(stock), 0, None
        self.refuse, self.refused = None, []  # What the exchange says to every hedge.
        self.largest = None  # Market orders above it are refused.
        self.cut = None  # The next hedge is cancelled after that many coins.
        self.lose = ""  # What happens to the next hedge, whose reply is lost.
        self.interest = D(0)

    async def get_instrument_meta(self, symbol, kind):
        meta = await super().get_instrument_meta(symbol, kind)
        return replace(meta, max_market_size=self.stated) if (
            kind == InstrumentType.PERP and self.stated) else meta

    stated = None  # The largest market order, as the exchange publishes it.

    def asks(self):
        left, levels = self.stock, []
        while left > 0 and len(levels) < 60:
            levels.append(PriceLevel(self.perp_ask + D(".02") * len(levels), min(left, self.level)))
            left -= self.level
        return tuple(levels)

    def perp_book(self, asks, age_ms=0):
        return OrderBookSnapshot(
            VenueId.OKX, "SOL-USDT-SWAP", (PriceLevel(self.perp_ask - D(".1"), D(10**6)),), asks,
            inst_type=InstrumentType.PERP, ts_ms=now_ms() - age_ms)

    def get_cached_orderbook(self, symbol, kind, **kwargs):
        if kind != InstrumentType.PERP or self.offline:
            return super().get_cached_orderbook(symbol, kind, **kwargs)
        if not (asks := self.asks()[:5]):
            return None
        # Never the same twice, as in the moments after one's own hedges.
        self.pushes += 1
        first = replace(asks[0], qty_base=asks[0].qty_base - D(self.pushes) / 10**6)
        return self.perp_book((first, *asks[1:]))

    async def get_orderbook(self, symbol, kind, **kwargs):
        if kind != InstrumentType.PERP or self.offline:
            return await super().get_orderbook(symbol, kind, **kwargs)
        if self.deep is not None and kwargs.get("depth") == 400:
            raise self.deep
        book = self.perp_book(self.asks()[:kwargs.get("depth") or 20], age_ms=3)
        await asyncio.sleep(0.002)
        return book

    async def place_order(self, req, *, pre_submit_check=None):
        if req.side == OrderSide.SELL:
            return await super().place_order(req, pre_submit_check=pre_submit_check)
        if self.refuse is not None:
            self.refused.append(req.qty_base)
            raise self.refuse
        if self.largest and req.qty_base > self.largest:
            self.refused.append(req.qty_base)
            raise GatewayError("Market order size exceeds the limit", code="51202")
        assert req.qty_base <= self.stock + D(".1"), "more than the book showed"
        lost, self.lose = self.lose, ""
        if lost == "never arrived":
            raise NetworkTransientError("OKX HTTP transport error: ReadTimeout")
        cut, self.cut = self.cut, None
        self.stock -= cut or req.qty_base
        if cut:
            return await self.stop_early(req, cut)
        state = await super().place_order(req, pre_submit_check=pre_submit_check)
        if lost:
            raise NetworkTransientError("OKX HTTP transport error: ReadTimeout")
        return state

    async def stop_early(self, req, qty):
        """The exchange cancels what is left of a market order that finds no more sellers."""
        self.requests.append(req)
        cid = req.client_order_id
        state = self.states[cid] = OrderState(
            cid, "h" + cid, VenueId.OKX, req.symbol, req.inst_type, req.side, req.order_type,
            None, req.qty_base, status=OrderStatus.OPEN)
        self.fills[cid] = []
        await self._fill(req, state, qty, False)
        state.status = OrderStatus.CANCELED
        await self.event_bus.publish(replace(state))
        return replace(state)

    async def get_order(self, symbol, kind, *, client_order_id):
        if client_order_id not in self.states:
            raise OrderNotFoundError("Order does not exist", code="51603")
        return await super().get_order(symbol, kind, client_order_id=client_order_id)

    async def get_interest_accrued(self, ccy, limit):
        return [dict(ccy=ccy, ts=now_ms(), interest=str(self.interest), mgnMode="cross", type="2")
                ] if self.interest else []


class Risk(FakeRisk):
    """With the real comparison of the account and the fills."""

    count_outside_hedge, check_positions, count_levelled = (
        MarketSnipeRisk.count_outside_hedge, MarketSnipeRisk.check_positions,
        MarketSnipeRisk.count_levelled)
    _held, _count_outside, _negligible = map(staticmethod, (
        MarketSnipeRisk._held, MarketSnipeRisk._count_outside, MarketSnipeRisk._negligible))

    async def finish(self, t):
        await super().finish(t)
        await self.check_positions(t)


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(market_snipe, "HEDGE_RETRY_SEC", (0.01, 0.03))
    monkeypatch.setattr(snipe_keeper, "POLL_SEC", 0.01)
    monkeypatch.setattr(snipe_keeper, "DELAYS_SEC", (0.02, 0.03, 0.04))
    monkeypatch.setattr(snipe_keeper, "LOOK_UP_SEC", 0.02)


def hedges(gw):
    return [r.qty_base for r in gw.requests if r.side == OrderSide.BUY]


def sales(gw):
    return sum(r.side == OrderSide.SELL for r in gw.requests)


async def offering(tmp_path, gw, **options):
    """A task that has sold 5 coins and offers 30 more with limit orders."""
    engine, t = await start(tmp_path, gw, risk=Risk(), **options)
    await until(lambda: t.resting and t.status == "waiting_sale" and flat(gw))
    return engine, t


async def offering_beside(tmp_path, gw, before):
    """The same in an account that already had a gap in this coin."""
    engine, t = await start(tmp_path, gw, risk=Risk())
    await until(lambda: t.resting and t.status == "waiting_sale"
                and abs(gw.spot + gw.perp - before) < D(".1"))
    t.baseline_spot, t.baseline_perp = before, D(0)
    return engine, t


async def sold_out(gw, t):
    """Buyers come back, and the task goes on until its target is reached."""
    gw.appetite = D(10**6)
    async with asyncio.timeout(4):
        while t.status != "completed":
            await gw.buy(1000)
            await asyncio.sleep(0.01)
    assert flat(gw) and not t.pending and not t.hedge_failed


@pytest.mark.asyncio
async def test_five_levels_of_the_stream_do_not_outweigh_the_deep_book(tmp_path):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        await gw.buy(25)  # The stream shows 15 coins for sale, the deep book 180.
        await until(lambda: flat(gw) and gw.perp > 29)
        assert 25 in [round(q) for q in hedges(gw)]  # At once and in one piece.
        assert t.control == "run" and not t.hedge_late and not gw.cancels
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_what_is_not_for_sale_yet_is_bought_later_and_nothing_is_sold_meanwhile(
        tmp_path, monkeypatch):
    monkeypatch.setattr(limit_chase, "HEDGE_LATE_SEC", 0.15)
    gw = Perps(buyers=False, stock="17")
    engine, t = await offering(tmp_path, gw)
    try:
        before = sales(gw)
        await gw.buy(25)
        left = len(gw.live)
        await until(lambda: t.status == "waiting_hedge" and t.hedge_tries > 2)
        assert gw.stock < D(".3") and not gw.cancels  # It has bought all there was.
        assert f"还差 {(-gw.spot - gw.perp).normalize()} SOL 的永续对冲" in t.error
        assert t.control == "run" and not t.hedge_failed and not t.halted
        # Resting orders still sell. They are taken back when it lasts.
        await until(lambda: not gw.live)
        await asyncio.sleep(0.1)
        assert len(gw.cancels) == left > 0 and sales(gw) == before
        gw.stock = D(1000)
        await until(lambda: flat(gw) and not t.hedge_late)
        await until(lambda: sales(gw) > before)  # Now it goes on by itself.
        await sold_out(gw, t)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("deep", [
    RateLimitError("Too Many Requests"), NetworkTransientError("ReadTimeout"), ValueError("?")])
async def test_without_the_deep_book_the_five_levels_are_bought_one_after_another(tmp_path, deep):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        gw.deep, before = deep, len(hedges(gw))
        await gw.buy(25)
        await until(lambda: flat(gw) and not t.hedge_late)
        bought = hedges(gw)[before:]
        assert len(bought) == 2 and all(q < 15 for q in bought)
        await sold_out(gw, t)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", [
    RateLimitError("Too Many Requests", code="50011"),
    GatewayError("Funding fee is being settled, try again later", code="51030"),
    GatewayError("Systems are busy", code="50013"),
    never_sent(),
])
async def test_an_order_refused_only_for_the_moment_is_sent_again(tmp_path, refusal):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        before = sales(gw)
        gw.refuse = refusal
        await gw.buy(25)
        await until(lambda: len(gw.refused) > 3)
        assert t.status == "waiting_hedge" and str(refusal) in t.error and not t.hedge_failed
        assert t.acc.in_flight_hedge_qty_base == 0 and sales(gw) == before
        gw.refuse = None
        await until(lambda: flat(gw) and not t.hedge_late)
        await sold_out(gw, t)
        assert len({r.client_order_id for r in gw.requests}) == len(gw.requests)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_refusal_that_time_does_not_cure_still_stops_the_task(tmp_path):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        gw.refuse = NO_MARGIN
        await gw.buy(25)
        await until(lambda: t.runner.done())
        assert t.hedge_failed and t.halted and not t.keep_running and len(gw.refused) == 1
        assert not gw.live and not engine.hedges_by_itself("SOL")
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_the_rest_of_a_hedge_that_the_exchange_cancels_is_bought(tmp_path):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        gw.cut, before = D(8), len(hedges(gw))
        await gw.buy(25)
        await until(lambda: flat(gw) and not t.hedge_late)
        assert len(hedges(gw)) == before + 2 and abs(hedges(gw)[-1] - 17) < 1
        await sold_out(gw, t)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_hedges_are_split_by_the_largest_market_order(tmp_path):
    """BABY, 2026-12-13: 340,480 coins in one order were refused, again and again."""
    gw = Perps(buyers=False)
    gw.stated = gw.largest = D(10)
    engine, t = await offering(tmp_path, gw)
    try:
        before = len(hedges(gw))
        await gw.buy(25)
        await until(lambda: flat(gw) and gw.perp > 29)
        assert len(hedges(gw)) == before + 3 and not gw.refused and not t.hedge_late
        # The exchange can lower the limit at any time. Then smaller orders get through.
        gw.largest = D(3)
        await gw.buy(5)
        await until(lambda: flat(gw) and not t.hedge_late)
        assert gw.refused and not t.hedge_failed and max(hedges(gw)[before + 3:]) <= 3
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["pause", "stop"])
async def test_a_pause_waits_until_the_late_hedge_is_bought(tmp_path, action):
    gw = Perps(buyers=False, stock="17")
    engine, t = await offering(tmp_path, gw)
    try:
        await gw.buy(25)
        await until(lambda: t.hedge_late and gw.stock < D(".3"))
        engine.confirmation_timeout_ms = 100
        await engine.control(t.task_id, action)
        await asyncio.sleep(0.6)  # Longer than the time for a confirmation.
        assert not t.runner.done() and not flat(gw) and not gw.live
        before, gw.stock = sales(gw), D(1000)
        await until(t.runner.done)
        assert flat(gw) and sales(gw) == before and not t.error
        assert t.status == {"pause": "paused", "stop": "stopped"}[action]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_after_a_restart_the_late_hedge_comes_before_any_sale(tmp_path):
    gw = Perps(buyers=False, stock="17")
    engine, t = await offering(tmp_path, gw)
    await gw.buy(25)
    await until(lambda: t.hedge_late and gw.stock < D(".3"))
    async with asyncio.timeout(3):  # A late hedge must not hold up the end of the service.
        await engine.shutdown()
    before = sales(gw)
    again = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "market.sqlite"), risk=Risk(),
        gateway_provider=lambda: asyncio.sleep(0, result=gw), confirmation_timeout_ms=400)
    try:
        await again.initialize()
        t = again.tasks[t.task_id]
        await until(lambda: t.status == "waiting_hedge")
        await asyncio.sleep(0.1)
        assert sales(gw) == before and not flat(gw)
        gw.stock = D(1000)
        await until(lambda: flat(gw) and not t.hedge_late)
        await sold_out(gw, t)
    finally:
        await again.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("fate", ["executed", "never arrived", "levelled by hand"])
async def test_a_hedge_whose_reply_is_lost_is_never_bought_twice(tmp_path, fate):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    gw.http = type("Http", (), {"get": staticmethod(lambda *a, **k: asyncio.sleep(0, result=[]))})
    try:
        gw.lose, before = "executed" if fate == "executed" else "never arrived", sales(gw)
        silent, gw.event_bus.publish = gw.event_bus.publish, gw.nothing
        await gw.buy(25)
        gw.event_bus.publish = silent  # Only the sale itself went unnoticed, until somebody asks.
        for o in t.pending:
            if o.limit:
                engine._on_order(gw.states[o.request.client_order_id])
        await until(lambda: t.runner.done() or flat(gw))
        if fate != "executed":
            await until(lambda: any(o.lost for o in t.pending))
            assert engine.hedges_by_itself("SOL") and engine.only_hedges("SOL")
            await asyncio.sleep(0.1)
            assert sales(gw) == before and not flat(gw)  # Too early to be certain.
            if fate == "levelled by hand":
                gw.perp = -gw.spot
            for o in t.pending:
                o.sent_ts_ms -= 120_000
        await until(lambda: flat(gw) and t.runner and not t.runner.done() and not t.hedge_late)
        assert gw.perp > 29 and bool(t.levelled_perp) == (fate == "levelled by hand")
        await sold_out(gw, t)
        assert gw.perp < 36
    finally:
        await engine.shutdown()


LEVELLED = {
    # By hand: coins, perpetuals, and interest booked since the start.
    "perpetuals": ("0", "25", "0"),
    "coins": ("25", "0", "0"),
    "both": ("10", "15", "0"),
    "the interest too": ("0", "25.5", "0.5"),
    "but the interest": ("0", "25", "0.5"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("how", LEVELLED)
async def test_a_hedge_bought_by_hand_is_not_bought_again(tmp_path, how):
    coins, perps, interest = map(D, LEVELLED[how])
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        gw.refuse = NO_MARGIN
        await gw.buy(25)
        await until(lambda: t.runner.done() and t.status == "reconciling")
        await engine.reconcile_inactive()
        assert t.hedge_failed and engine.reconcile_blocked  # Still open.
        gw.refuse = None
        gw.spot += coins - interest
        gw.perp += perps
        gw.interest = interest
        await engine.reconcile_inactive()
        assert t.status == "paused" and not t.hedge_failed and not engine.reconcile_blocked
        assert abs(D(t.snapshot()["levelled_base"]) - 25) < D(".2")
        spot, perp = t.acc.net_leg_positions()
        assert abs(spot + perp) < D(".1")  # Closing later must close this part as well.
        assert abs(perp - gw.perp) < D(".6")
    finally:
        await engine.shutdown()
    # It is still known after a restart, and going on sells and hedges only what is new.
    again = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "market.sqlite"), risk=Risk(),
        gateway_provider=lambda: asyncio.sleep(0, result=gw), confirmation_timeout_ms=400)
    try:
        await again.initialize()
        t, before, held = again.tasks[t.task_id], len(hedges(gw)), gw.spot + gw.perp
        gw.appetite = D(10**6)
        await again.control(t.task_id, "resume")
        await until(lambda: t.status == "completed")
        assert abs(sum(hedges(gw)[before:]) - 5) < 1 and abs(gw.spot + gw.perp - held) < D(".2")
        assert abs(D(t.snapshot()["levelled_base"]) - 25) < D(".2")
    finally:
        await again.shutdown()


@pytest.mark.asyncio
async def test_a_position_closed_by_hand_settles_the_stopped_task(tmp_path):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        gw.refuse = NO_MARGIN
        await gw.buy(25)
        await until(lambda: t.runner.done() and t.status == "reconciling")
        gw.spot = gw.perp = D(0)
        await engine.reconcile_inactive()
        assert t.status == "paused" and not t.hedge_failed and not engine.reconcile_blocked
        await engine.control(t.task_id, "stop")
        assert t.status == "stopped"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_hedge_bought_by_hand_while_the_task_still_tries_counts(tmp_path, monkeypatch):
    monkeypatch.setattr(market_snipe, "HEDGE_RECHECK_SEC", 0.1)
    monkeypatch.setattr(limit_chase, "HEDGE_LATE_SEC", 0.05)
    gw = Perps(buyers=False, stock="0.2")
    gw.stock = D(8)
    engine, t = await offering(tmp_path, gw)
    try:
        await gw.buy(25)
        await until(lambda: t.hedge_late and not gw.live)
        assert engine.hedges_by_itself("SOL")
        missing = -gw.spot - gw.perp
        gw.perp += missing - 10  # Only a part: whoever did that may not be done yet.
        await until(lambda: "不一致" in t.error and t.runner.done())
        gw.stock, bought = D(1000), len(hedges(gw))
        await asyncio.sleep(0.2)
        assert len(hedges(gw)) == bought and "拉平后会自动识别" in t.error
        assert t.snapshot()["auto_resume"] and not engine.hedges_by_itself("SOL")
        gw.perp += 10
        await until(lambda: t.levelled_perp)
        assert abs(D(t.snapshot()["levelled_base"]) - missing) < D(".1")
        await sold_out(gw, t)
    finally:
        await engine.shutdown()


class Thin(Perps):
    """Three coins every 0.4 %. What is bought is gone, and nobody offers more."""

    full = None

    def asks(self):
        if self.full is None:
            return super().asks()
        first, taken = divmod(self.full - self.stock, 3)
        return tuple(
            PriceLevel(self.perp_ask * (1 + D(".004") * n), D(3) - (taken if n == first else 0))
            for n in range(int(first), 60))


@pytest.mark.asyncio
async def test_repeated_hedges_do_not_chase_the_price_they_lift_themselves(tmp_path, monkeypatch):
    monkeypatch.setattr(market_snipe, "HEDGE_REFILL_SEC", 0.4)
    gw = Thin(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        t.hedge_ask = None, 0.0
        gw.full = gw.stock
        await gw.buy(25)
        await until(lambda: t.hedge_tries > 3)
        # Within 2 % there are six times three coins. Each try finds a new best ask.
        assert 17 < gw.full - gw.stock <= 18 and t.hedge_late and t.control == "run"
        await asyncio.sleep(0.15)
        assert gw.full - gw.stock <= 18
        await until(lambda: flat(gw) and not t.hedge_late)  # The market has really moved.
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_going_on_with_a_partly_levelled_position_buys_nothing(tmp_path):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        gw.refuse = NO_MARGIN
        await gw.buy(25)
        await until(lambda: t.runner.done() and t.status == "reconciling")
        gw.refuse, bought = None, len(hedges(gw))
        gw.perp += 15  # Bought at the exchange, and the rest is forgotten.
        await engine.control(t.task_id, "resume")
        await until(lambda: "拉平后会自动识别" in t.error)
        await asyncio.sleep(0.2)
        assert len(hedges(gw)) == bought and t.snapshot()["auto_resume"]
        gw.perp += 10
        await until(lambda: t.levelled_perp)
        assert abs(t.levelled_perp - 25) < D(".1")
        await sold_out(gw, t)
        assert flat(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [
    "perpetuals", "coins", "more is sold meanwhile", "a gap from before", "nothing after all",
    "no answer",
])
async def test_levelling_on_the_page_goes_together_with_the_tries_of_the_task(
        tmp_path, monkeypatch, how):
    """Its next try could come in the same second, and the account may show a purchase late."""
    monkeypatch.setattr(limit_chase, "HEDGE_LATE_SEC", 0.3)
    gw = Perps(buyers=False)
    before = D(-30) if how == "a gap from before" else D(0)
    gw.spot += before
    engine, t = await offering_beside(tmp_path, gw, before)
    try:
        gw.refuse = GatewayError("Funding fee is being settled", code="51030")
        await gw.buy(25)
        await until(lambda: t.hedge_tries > 1)
        async with engine.levelling("SOL") as count:
            tries, gw.refuse, bought = len(gw.refused), None, len(hedges(gw))
            missing = -gw.spot - gw.perp
            if how == "more is sold meanwhile":
                await gw.buy(5)
            await asyncio.sleep(0.1)  # Several tries would fit in here.
            assert len(gw.refused) == tries and len(hedges(gw)) == bought
            if how == "coins":
                gw.spot += missing
                await count(LegType.SPOT, missing)
            elif how == "no answer":
                gw.perp += missing
            elif how != "nothing after all":
                await count(LegType.PERP, missing)
                shown_later = asyncio.get_running_loop().call_later(
                    0.08, lambda: setattr(gw, "perp", gw.perp + missing))
        await until(lambda: not t.hedge_late)
        await asyncio.sleep(0.1)
        new = {"more is sold meanwhile": 5, "nothing after all": missing}.get(how, 0)
        assert abs(sum(hedges(gw)[bought:]) - new) < 1 and abs(gw.spot + gw.perp) < D(".3")
        levelled = D(0) if how == "nothing after all" else missing + before
        assert abs(D(t.snapshot()["levelled_base"]) - levelled) < D(".3")
        assert not t.hedge_recheck and t.control == "run" and not t.hedge_doubt
        await sold_out(gw, t)  # The positions are compared once more here.
        assert abs(gw.spot + gw.perp) < D(".3")
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_levelling_on_the_page_settles_a_stopped_task(tmp_path):
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        gw.refuse = NO_MARGIN
        await gw.buy(25)
        await until(lambda: t.runner.done() and t.status == "reconciling")
        missing = -gw.spot - gw.perp
        async with engine.levelling("SOL") as count:  # First a part, and then the rest.
            gw.perp += 10
            await count(LegType.PERP, D(10))
        assert t.hedge_failed and engine.reconcile_blocked
        async with engine.levelling("SOL") as count:
            gw.perp += missing - 10
            await count(LegType.PERP, missing - 10)
        assert not t.hedge_failed
        await engine.reconcile_inactive()
        assert t.status == "paused" and not engine.reconcile_blocked
        assert abs(t.levelled_perp - missing) < D(".1")
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_levelling_waits_for_a_hedge_that_is_just_being_bought(tmp_path, monkeypatch):
    monkeypatch.setattr(market_snipe, "HANDS_ON_WAIT_SEC", 0.05)
    gw = Perps(buyers=False)
    engine, t = await offering(tmp_path, gw)
    try:
        async with engine.levelling("BTC") as count:  # Another coin has nothing to do with it.
            await count(LegType.PERP, D(5))
        await t.hedge_lock.acquire()
        with pytest.raises(ValueError, match="请过几秒再试"):
            async with engine.levelling("SOL"):
                raise AssertionError("both at once")
        t.hedge_lock.release()
        async with engine.levelling("SOL") as count:
            await count(LegType.PERP, D(5))  # The task lacks nothing. So it is not its hedge.
        assert not t.levelled_perp and not t.hedge_recheck and not t.hedge_lock.locked()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_interest_booked_meanwhile_does_not_hold_up_the_hedge(tmp_path, monkeypatch):
    """Quota is released right before the full hour, when OKX also books the interest."""
    monkeypatch.setattr(market_snipe, "HEDGE_RECHECK_SEC", 0.1)
    monkeypatch.setattr(limit_chase, "HEDGE_LATE_SEC", 0.05)
    gw = Perps(buyers=False, stock="8")
    engine, t = await offering(tmp_path, gw)
    try:
        await gw.buy(25)
        await until(lambda: t.hedge_late and not gw.live)
        gw.spot -= D("0.15")  # The bill is not listed yet.
        await asyncio.sleep(0.2)
        assert t.control == "run" and not t.hedge_doubt
        gw.stock = D(1000)
        await until(lambda: not t.hedge_late)
        assert abs(gw.spot + gw.perp) < D(".26")
    finally:
        await engine.shutdown()
