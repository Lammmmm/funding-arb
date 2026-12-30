"""Others give loan quota back in several pieces: no gap between the requests after a catch.

On 2026-12-29 at 21:59:15 the pool of BARD held about 600 USDT for each of four requests that
were 200 ms apart, and then the task stopped for 1.1 s to read the account.
"""

import asyncio
import time
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe_limit_follow import D, Exchange, fast, flat, start, until  # noqa: F401
from test_market_snipe_limit_risk import MODULE, real_risk, rest
from test_market_snipe_read_ahead import _make_frame, warm_tasks

from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.exceptions import ReconciliationPendingError
from funding_arb.core.types import OrderState, now_ms
from funding_arb.execution.market_snipe import MarketSnipeEngine
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter, RateLimitRule
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.risk.market_snipe import _BatchRefused


class Refilled(Exchange):
    """A pool that gets some more every so often, and buyers who take every order at once."""

    def __init__(self, pieces=(), every=.2, **options):
        super().__init__(**options)
        self.sent, self.pieces, self.every = [], list(pieces), every

    async def refill(self):
        for piece in self.pieces:
            self.pool = D(piece)
            await asyncio.sleep(self.every)
        self.pool = D(0)

    async def place_orders(self, reqs, **options):
        first = not self.sent
        self.sent.append(time.monotonic())
        if first:
            self.job = asyncio.create_task(self.refill())
        results = await super().place_orders(reqs, **options)
        await asyncio.sleep(.03)  # OKX answers after 30 to 50 ms.
        return results

    async def cancel_order(self, *args, **options):
        """As measured on OKX: with an empty pool nothing comes back to it."""
        pool = self.pool
        try:
            return await super().cancel_order(*args, **options)
        finally:
            self.pool = pool

    @property
    def gaps(self):
        return [round(b - a, 3) for a, b in zip(self.sent, self.sent[1:], strict=False)]


async def refilled(tmp_path, monkeypatch, pieces, *, read_sec=1.1, target="5000", **options):
    """The app's own risk module, with an account that takes as long to read as on OKX."""
    engine, plain, t = await real_risk(tmp_path, monkeypatch, target=target)
    for name, value in (("IDLE_REFRESH_MS", 15000), ("FRAME_PRE_SEND_HEADROOM_MS", 2500),
                        ("BACKGROUND_REFRESH_MS", 8000)):
        monkeypatch.setattr(MODULE + name, value)
    gw = Refilled(pieces, **options)
    for name in ("http", "ws", "event_bus", "get_funding_snapshot", "get_instrument_meta",
                 "get_orderbook", "get_cached_orderbook", "get_account_sample_inputs"):
        if name in vars(plain):
            setattr(gw, name, getattr(plain, name))
    gw.bid, gw.ask, gw.perp_ask, gw.pool = plain.bid, plain.ask, plain.perp_ask, D(5)
    engine.gateway_provider = lambda: asyncio.sleep(0, result=gw)
    from funding_arb.risk import market_snipe
    read, gw.reads = market_snipe.read_frame, []

    async def slow(*args, **kwargs):
        gw.reads.append(time.monotonic())
        await asyncio.sleep(read_sec)
        return await read(*args, **kwargs)

    monkeypatch.setattr(MODULE + "read_frame", slow)
    return engine, gw, t


@pytest.mark.asyncio
async def test_the_rest_is_sent_again_without_a_gap_while_the_account_is_read(tmp_path, monkeypatch):
    # Four pieces 200 ms apart like BARD, then nothing for a moment, then three more.
    engine, gw, t = await refilled(tmp_path, monkeypatch, ["6.2"] * 4 + [0] * 3 + ["6.2"] * 3)
    risk = engine.risk
    try:
        await engine.control(t.task_id, "start")
        await until(lambda: t.spot_notional > 4300, 10)
        sold = t.spot_notional
        # The new sample contains the sales. Only then their reservation ends.
        await until(lambda: t.limit_note, 6)
        assert flat(gw) and not t.limit_held and not risk._claimed_from.get(t.task_id)
        assert risk._frames[t.task_id][2] == sold == t.spot_notional
        requests = len(gw.sent)
        await until(lambda: len(gw.sent) > requests + 2)
        assert 0 < risk.ledger.other_reserved_usd() <= 5000 - sold + 1  # Only for the open rest.
        # The old code stopped here for the 1.1 s of a reading, twice.
        assert max(gw.gaps) < .6 and sorted(gw.gaps[:10])[5] < .15, gw.gaps
        assert len(gw.reads) >= 2 and t.control == "run", t.error
        gw.pool = D(100)
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw) and risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_long_after_a_catch_the_account_is_read_first(tmp_path, monkeypatch):
    """The present sample must not decide for ever if a newer one cannot be had."""
    monkeypatch.setattr("funding_arb.execution.market_snipe.SETTLE_SEC", .5)
    engine, gw, t = await refilled(tmp_path, monkeypatch, ["6.2"], read_sec=.8)

    async def never(task):
        return False

    monkeypatch.setattr(engine.risk, "settle_sales", never)
    try:
        await engine.control(t.task_id, "start")
        await until(lambda: t.limit_note, 8)
        assert .4 < time.monotonic() - t.caught_at and engine.risk._frames.get(t.task_id) is None
        reads, requests = len(gw.reads), len(gw.sent)
        await until(lambda: len(gw.sent) > requests, 5)
        assert gw.sent[requests] - gw.reads[-1] > .8 and len(gw.reads) >= reads
        assert t.control == "run" and engine.risk._frames[t.task_id][2] == t.spot_notional
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_quota_taken_back_is_judged_by_a_new_sample_at_once(tmp_path, monkeypatch):
    engine, gw, t = await refilled(tmp_path, monkeypatch, ["6.2"], buyers=False)
    try:
        await engine.control(t.task_id, "start")
        await until(lambda: t.resting and t.protected_at, 8)
        t.chase_stop = "净年化低于门槛"
        await until(lambda: gw.cancels and not gw.live)
        back = time.monotonic()
        await until(lambda: gw.reads[-1] > back, 5)
        read = gw.reads[-1]
        await until(lambda: gw.sent[-1] > read, 5)
        # One request may have been due already. The next one waits for the whole reading.
        assert not [at for at in gw.sent if back + .2 < at < read + 1], gw.gaps
        assert "净年化低于门槛" in t.limit_note and not t.limit_held and t.control == "run"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_refusal_under_the_sample_from_before_the_catch_is_not_final(tmp_path, monkeypatch):
    engine, gw, t = await refilled(tmp_path, monkeypatch, ["6.2", "6.2"], read_sec=.3)
    risk, refused = engine.risk, []
    authorize = risk.authorize

    async def tight(task, *args):
        if task.limit_mode and task.spot_notional > risk._frames[task.task_id][2] + 600:
            refused.append(risk._frames[task.task_id][2])
            raise AdmissionDenied("可用保证金已用满")
        return await authorize(task, *args)

    monkeypatch.setattr(risk, "authorize", tight)
    try:
        await engine.control(t.task_id, "start")
        await until(lambda: refused, 8)
        requests = len(gw.sent)
        await until(lambda: len(gw.sent) > requests + 2, 6)
        assert t.control == "run" and not t.interruptions, t.error
        assert len(refused) == 1 and risk._frames[t.task_id][2] == t.spot_notional
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_fast_tries_right_after_a_catch_then_a_few_slower_ones(tmp_path, monkeypatch):
    for name, value in (("REFILL_SEC", .5), ("REFILL_RETRY_MS", 40)):
        monkeypatch.setattr("funding_arb.execution.market_snipe." + name, value)
    gw = Refilled(pool="5", buyers=False)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: len(gw.batches) and len(gw.batches[-1]) == 1, 6)
        full = [at for at, batch in zip(gw.sent, gw.batches, strict=True) if len(batch) == 9]
        fast_ones = [at for at in full if at - t.caught_at < .45]
        assert len(fast_ones) >= 5 and t.misses >= 5  # One at a time every 100 ms before.
        assert 5 <= len([at for at in full if at - t.caught_at >= .45]) <= 7
        # A hit starts all over.
        gw.pool = D("5.2")
        caught, before = t.caught_at, len(gw.batches)
        await until(lambda: t.caught_at > caught)
        await until(lambda: len(gw.batches) > before + 4)
        assert t.misses == 0 and t.control == "run"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_large_requests_are_spaced_within_the_order_limit(tmp_path, monkeypatch):
    monkeypatch.setattr("funding_arb.execution.market_snipe.REFILL_RETRY_MS", 1)
    monkeypatch.setattr(MarketSnipeEngine, "_retry_delay_ms", lambda *_: 1000)
    gw = Refilled(pool="5", buyers=False)
    engine, t = await start(tmp_path, gw, target="12000")
    try:
        await until(lambda: len(gw.sent) >= 5)
        orders = len(gw.batches[0])
        assert orders >= 18 and min(gw.gaps) >= orders * 2 / 280 - .01, gw.gaps
    finally:
        await engine.shutdown()


# The real risk module: when the reservation may end although the task never paused


def book_fill(task, coins, side=OrderSide.SELL):
    """Sold or hedged, as the engine books it."""
    cid, spot = f"{side.value}{task.activity_version}", side == OrderSide.SELL
    task.acc.apply_order_snapshot(OrderState(
        cid, "x" + cid, VenueId.OKX, task.spot_symbol if spot else task.perp_symbol,
        InstrumentType.MARGIN if spot else InstrumentType.PERP, side,
        OrderType.LIMIT if spot else OrderType.MARKET, None, D(coins), D(coins), D(100),
        status=OrderStatus.FILLED),
        leg_type=LegType.SPOT if spot else LegType.PERP,
        leg_role=LegRole.MAKER if spot else LegRole.TAKER)
    task.activity_version += 1


def sample(risk, task, stamp):
    entry = (replace(_make_frame(stamp, task.ccy), balance_ts=stamp), D(1), task.spot_notional,
             stamp, risk._ledger_watermark()[0])
    risk._store_sample(task, entry, SimpleNamespace(funding_rate=D("-0.001"), interval_hours=4))
    return entry


@pytest.mark.asyncio
@pytest.mark.parametrize("case", [
    "complete", "sold later", "hedged later", "hedge missing", "hedge on its way", "order open",
    "settled by another", "nothing sold", "no sample", "no balance time",
])
async def test_reservation_ends_only_with_a_sample_that_contains_everything(
    tmp_path, monkeypatch, case
):
    risk, ledger, (t, other), *_ = await warm_tasks(tmp_path, monkeypatch)
    try:
        t.limit_mode, start = True, now_ms() - 3000
        sample(risk, t, start)
        ledger.claim(t.task_id, D(500), 0, start, now_ms(), symbol=t.ccy)
        risk._claimed_from[t.task_id] = D(0)
        if case != "nothing sold":
            book_fill(t, 5)
        if case == "hedge missing":
            t.perp_meta = SimpleNamespace(lot_size=D(1), min_size=D(1), ct_val=D(1), min_notional=D(0),
                                          inst_type=InstrumentType.PERP, symbol=t.perp_symbol)
            monkeypatch.setattr(MODULE + "base_qty_to_exchange_size", lambda qty, *a, **k: (qty, qty))
        elif case not in ("nothing sold", "hedged later"):
            book_fill(t, 5, OrderSide.BUY)
        entry = sample(risk, t, now_ms() - 500)
        if case == "sold later":
            book_fill(t, 1)
        elif case == "hedged later":
            book_fill(t, 5, OrderSide.BUY)
        elif case == "hedge on its way":
            t.acc.lock_in_flight_hedge("h1", D(5))
        elif case == "order open":
            rest(t)
        elif case == "settled by another":
            ledger.claim(other.task_id, D(100), 0, now_ms() - 400, now_ms(), symbol=other.ccy)
            ledger.release(other.task_id, now_ms())
        elif case == "no sample":
            risk.discard_sample(t)
        elif case == "no balance time":
            risk._frames[t.task_id] = (replace(entry[0], balance_ts=0), *entry[1:])
        done = await risk.settle_sales(t)
        assert done == (case in {"complete", "nothing sold"})
        assert ledger.has_owner(t.task_id) == (case != "complete")
        if case == "complete":
            # It goes on with this very sample, which is newer than the settlement for good.
            kept = risk._frames[t.task_id]
            assert kept[0] is entry[0] and not risk._predates_release(kept)
            assert not risk.has_unsettled_burst_fills(t) and await risk.settle_sales(t)
            assert await risk._frame(t) == (entry[0], D(1), D(500))
            ledger.claim(t.task_id, D(100), kept[4], kept[0].ts_ms, now_ms(), symbol=t.ccy,
                         sampled_revision=kept[4], account_stamp=kept[0].balance_ts)
            # A sample of another task may lack the position, unless it is newer.
            assert other.task_id not in risk._frames
            for age, stale in ((400, False), (600, True)):
                stamp = now_ms() - age
                assert risk._predates_release((replace(entry[0], ts_ms=stamp, balance_ts=stamp),
                                               D(1), D(0), stamp, 0)) == stale
    finally:
        for task in (t, other):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_another_task_waits_for_the_room_of_a_catch_that_goes_on(tmp_path, monkeypatch):
    risk, ledger, (t, other), *_ = await warm_tasks(tmp_path, monkeypatch)
    try:
        refused = _BatchRefused(None, lambda: {}, lambda report: "可用额度不足")
        monkeypatch.setattr(risk, "_admit_locked", AsyncMock(side_effect=refused))
        t.limit_mode = True
        with pytest.raises(AdmissionDenied, match="可用额度不足"):
            await risk._admit_with_frame(other)
        book_fill(t, 5)
        with pytest.raises(ReconciliationPendingError, match="SOL"):
            await risk._admit_with_frame(other)
    finally:
        for task in (t, other):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_orders_of_a_batch_count_one_by_one():
    limiter = OkxRateLimiter(rules={
        "batch_place": RateLimitRule(10, .4, is_write=True), "public_market": RateLimitRule(1, 1)})
    take = lambda cost: limiter.acquire("batch_place", "uid:1", apply_jitter=False, cost=cost)  # noqa: E731
    assert await take(6) == 0 and await take(4) == 0
    await asyncio.sleep(.2)
    started = time.monotonic()
    assert await take(3) > 0 and .15 < time.monotonic() - started < .35  # Six expire together.
    assert await take(99) > 0  # Never more than fits, so it does not wait for ever.
