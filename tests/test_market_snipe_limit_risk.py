"""Resting limit orders in the real risk module: account samples, reservations, other tasks."""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe_limit_follow import D, Exchange, fast, flat, until  # noqa: F401
from test_market_snipe_probe_io import sample_pipeline
from test_market_snipe_read_ahead import warm_tasks

from funding_arb.core.enums import InstrumentType, OrderSide, OrderStatus, OrderType, VenueId
from funding_arb.core.exceptions import ReconciliationPendingError
from funding_arb.core.types import OrderRequest, OrderState, now_ms
from funding_arb.execution.market_snipe import MarketOrder, MarketSnipeRequest, MarketTask
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.risk.market_snipe import _BatchRefused
from funding_arb.risk.v2 import CloseActivity

MODULE = "funding_arb.risk.market_snipe."


def rest(task, coins=5, price=100, filled=0):
    number = len(task.orders)
    request = OrderRequest(f"limit{number}", VenueId.OKX, task.spot_symbol, InstrumentType.MARGIN,
                           OrderSide.SELL, OrderType.LIMIT, D(coins), D(price))
    order = MarketOrder(task.task_id, request, D(coins * price))
    order.state = OrderState(request.client_order_id, f"x{number}", VenueId.OKX, request.symbol,
                             request.inst_type, request.side, request.order_type, request.price,
                             request.qty_base, D(filled), status=OrderStatus.OPEN)
    order.unknown = False
    task.track_order(order)
    return order


async def real_risk(tmp_path, monkeypatch, target="3000", **options):
    """The simulated pool and book of the flow tests under the app's own risk module."""
    engine, fake, task, state = await sample_pipeline(
        tmp_path, monkeypatch, target=target, thin=False)
    task.request = task.request.model_copy(update={
        "limit_follow": True, "retry_interval_ms": 100, **options})
    for name, value in (("IDLE_REFRESH_MS", 2000), ("FRAME_PRE_SEND_HEADROOM_MS", 200),
                        ("BACKGROUND_REFRESH_MS", 300)):
        monkeypatch.setattr(MODULE + name, value)
    gw = Exchange(buyers=False)
    for name in ("http", "ws", "event_bus", "get_funding_snapshot", "get_instrument_meta",
                 "get_orderbook", "get_cached_orderbook", "get_account_sample_inputs"):
        if hasattr(fake, name):
            setattr(gw, name, getattr(fake, name))
    spot = gw.get_cached_orderbook(task.spot_symbol, InstrumentType.MARGIN)
    gw.bid, gw.ask, gw.perp_ask = spot.best_bid.price, spot.best_ask.price, spot.best_ask.price
    engine.gateway_provider = lambda: asyncio.sleep(0, result=gw)
    return engine, gw, task


@pytest.mark.asyncio
async def test_reservation_covers_what_rests_until_everything_is_done(tmp_path, monkeypatch):
    engine, gw, t = await real_risk(tmp_path, monkeypatch)
    risk = engine.risk
    reserved = risk.ledger.other_reserved_usd
    from funding_arb.risk import market_snipe
    read, own_orders = market_snipe.read_frame, []

    async def seen(*args, **kwargs):
        own_orders.append(kwargs.get("renewal_orders", ()))
        return await read(*args, **kwargs)

    monkeypatch.setattr(MODULE + "read_frame", seen)
    gw.pool = D(20)  # 5 sold at market, then most of the remaining 15 fit.
    try:
        await engine.control(t.task_id, "start")
        # The first hedge may still be on its way when the rest is already locked.
        await until(lambda: t.resting and t.status == "waiting_inventory" and flat(gw), 6)
        assert reserved() >= t.spot_notional + t.resting_notional - 1
        covered = lambda: reserved() >= t.spot_notional + t.resting_notional - 1  # noqa: E731
        # Its account sample is renewed while the order rests, and knows it as its own.
        before = len(own_orders)
        await until(lambda: len(own_orders) > before + 1, 6)
        ids = {(o.request.client_order_id, o.state.exchange_order_id) for o in t.resting}
        assert ids and set(own_orders[-1]) == ids
        # Fills are inside the new sample, yet other tasks may still use an old one.
        await gw.buy(4)
        before = len(own_orders)
        await until(lambda: len(own_orders) > before + 1 and flat(gw), 6)
        attempts = t.attempts
        await until(lambda: t.attempts > attempts + 1, 6)
        assert covered() and t.control == "run", t.error
        # More quota, then everything is sold: nothing stays reserved.
        gw.pool = D(100)
        await until(lambda: t.status == "waiting_sale" and engine._unlocked(t) < 50, 6)
        assert reserved() >= 2990
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw) and reserved() == 0, t.snapshot()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_more_quota_is_sought_while_the_price_cannot_follow_the_market(tmp_path, monkeypatch):
    """On 2026-12-28 the refused price changes spoiled every account sample for half an hour."""
    engine, gw, t = await real_risk(tmp_path, monkeypatch, min_acceptable_basis_bps=D(-500))
    gw.pool, book, fallen = D(17), gw.get_cached_orderbook, D(0)
    from funding_arb.risk import market_snipe
    read = market_snipe.read_frame

    async def slow(*args, **kwargs):
        frame = await read(*args, **kwargs)
        await asyncio.sleep(.15)  # Several refused prices fit into one reading.
        return frame

    monkeypatch.setattr(MODULE + "read_frame", slow)

    def falling(symbol, kind, **kwargs):
        now = book(symbol, kind, **kwargs)
        return now if now is None or kind == InstrumentType.PERP else replace(now, bids=tuple(
            replace(level, price=level.price - fallen) for level in now.bids))

    gw.get_cached_orderbook = falling
    try:
        await engine.control(t.task_id, "start")
        await until(lambda: t.resting and t.status == "waiting_inventory" and flat(gw), 6)
        price, held = t.resting_price, len(t.resting)
        gw.lent_out, fallen = True, D(1)
        await until(lambda: len(gw.asked) > held * 5, 6)
        attempts, tries, since = t.attempts, len(gw.asked), now_ms()
        # Until a sample read entirely during that time was good enough to use.
        await until(lambda: t.attempts > attempts + 5 and (
            engine.risk._frames.get(t.task_id, (0,) * 4)[3] > since + 200), 6)
        assert len(gw.asked) > tries and set(gw.asked) == {price - 1}
        assert t.resting_price == price and len(t.resting) == held and not gw.cancels
        # The next release: the new orders start at the bid, and the old ones join them.
        gw.lent_out, gw.pool = False, D(100)
        await until(lambda: {s.price for s in gw.live.values()} == {price - 1}, 6)
        await until(lambda: t.status == "waiting_sale" and engine._unlocked(t) < 50, 6)
        assert t.control == "run" and len(t.resting) > held, t.error
    finally:
        await engine.shutdown()
        assert not gw.live


@pytest.mark.asyncio
async def test_after_a_pause_the_reservation_is_free_again(tmp_path, monkeypatch):
    engine, gw, t = await real_risk(tmp_path, monkeypatch)
    try:
        await engine.control(t.task_id, "start")
        await until(lambda: t.resting and t.status == "waiting_sale", 6)
        await engine.control(t.task_id, "pause")
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "paused" and not gw.live and flat(gw), t.error
        assert engine.risk.ledger.other_reserved_usd() == 0
        assert not engine.risk._claimed_from
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["resting", "fill during the read"])
async def test_a_resting_order_does_not_stop_the_samples_of_another_task(
    tmp_path, monkeypatch, case
):
    risk, ledger, (seller, other), started, release, calls = await warm_tasks(tmp_path, monkeypatch)
    rest(seller)
    old = risk._frames[other.task_id]
    try:
        await asyncio.wait_for(risk.prepare(other), 0.25)
        await asyncio.wait_for(started.wait(), 1)
        if case != "resting":
            seller.activity_version += 1
        release.set()
        await asyncio.wait_for(risk._read_ahead_job, 2)
        await risk.prepare(other)
        assert (risk._frames[other.task_id] is old) == (case != "resting")
    finally:
        release.set()
        await asyncio.gather(risk._read_ahead_job, return_exceptions=True)
        for task in (seller, other):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_no_room_waits_for_resting_orders_but_is_final_without_them(tmp_path, monkeypatch):
    risk, ledger, (seller, other), *_ = await warm_tasks(tmp_path, monkeypatch)
    try:
        refused = _BatchRefused(None, lambda: {}, lambda report: "可用额度不足")
        monkeypatch.setattr(risk, "_admit_locked", AsyncMock(side_effect=refused))
        with pytest.raises(AdmissionDenied, match="可用额度不足"):
            await risk._admit_with_frame(other)
        order = rest(seller)
        with pytest.raises(ReconciliationPendingError, match="SOL 的限价挂单"):
            await risk._admit_with_frame(other)
        with pytest.raises(AdmissionDenied):  # Its own orders are no reason to wait for them.
            await risk._admit_with_frame(seller)
        order.state.status = OrderStatus.CANCELED
        seller.track_order(order)
        with pytest.raises(AdmissionDenied):
            await risk._admit_with_frame(other)
    finally:
        for task in (seller, other):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_when_resting_orders_must_go(tmp_path, monkeypatch):
    risk, ledger, (seller, other), *_ = await warm_tasks(tmp_path, monkeypatch)
    try:
        assert risk.resting_refusal(seller) == ""
        assert risk.margin_floor() == ledger.snapshot()["policy"].post_open
        assert risk.lowest_entry_price(D(103)) == 100  # The global limit is 3 percent.

        closes = CloseActivity()
        risk.close_provider = lambda: closes
        blocked = SimpleNamespace(now=True)
        risk.blocked_provider = lambda task_id: blocked.now
        assert risk.resting_refusal(seller) == ""  # Usually over within a moment.
        risk._blocked_since[seller.task_id] -= 11
        assert "迟迟未核对" in risk.resting_refusal(seller)
        blocked.now = False
        assert risk.resting_refusal(seller) == "" and not risk._blocked_since

        closes = CloseActivity(symbols=frozenset({"SOL"}))
        assert "正在平仓" in risk.resting_refusal(seller) and risk.resting_refusal(other) == ""
        cfg = risk._cfg().model_copy(update={"reduce_only_mode": True})
        risk.risk_config_provider = lambda: cfg
        assert "仅减仓" in risk.resting_refusal(other)
    finally:
        for task in (seller, other):
            ledger.unlock_executor(task.task_id)


def test_target_counts_locked_quota_at_its_price():
    task = MarketTask(MarketSnipeRequest(ccy="SOL", target_notional_usdt=D(2000)))
    order = rest(task, coins=10)
    assert (task.resting_notional, task.progress_notional, task.spot_notional) == (1000, 1000, 0)
    assert task.resting == [order] and not task.in_flight and order.unfilled == 10
    order.state = OrderState(**{f: getattr(order.state, f) for f in (
        "client_order_id", "exchange_order_id", "venue", "symbol", "inst_type", "side",
        "order_type", "price", "qty_base")}, filled_qty_base=D(4), avg_fill_price=D(97),
        status=OrderStatus.CANCELED, updated_ts_ms=now_ms())
    task.track_order(order)
    assert not task.pending and task.resting_notional == 0 and order.unfilled == 6
