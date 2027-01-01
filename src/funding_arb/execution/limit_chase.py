"""Sell a locked loan quota with resting limit orders at the best bid.

OKX takes the loan quota, in coins, when it accepts a borrow-to-sell limit order. So the
sniper takes the quota at once and this module only moves the price: never below the task's
minimum basis, never deeper than the best bid. The engine's own hedger covers every fill.

A higher price is always accepted. A lower one only while the pool still holds as many coins
as all of these orders together, which others often borrow within seconds. A smaller size,
smaller orders, or cancelling and placing again do not get around that (tried on 2026-12-29).
So everything starts at the best bid, and when the market falls the lower price is tried
again and again, to catch the moment the pool is filled up. Trying costs nothing.

The task's own first market order uses up the best bids as well, and those often come back or
someone buys in between (ZRX on 2026-12-30: 0.35% given away by following at once). So the
orders start at the bid from before that sale and come down to the present one step by step,
within a second, as long as the pool has shown no shortage.
"""

import asyncio
import hashlib
import time
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from loguru import logger

from funding_arb.core.enums import OrderSide, OrderStatus, VenueId
from funding_arb.core.exceptions import (
    FundingArbError,
    GatewayError,
    OrderNotFoundError,
    RateLimitError,
)
from funding_arb.core.precision import round_price_to_tick
from funding_arb.core.types import AmendOrderRequest, PriceLevel, now_ms
from funding_arb.strategy.quoter import close_perp_value, compute_basis_limit_price

ZERO = Decimal("0")
BPS = Decimal("10000")

# OKX cancels this task's orders by itself when the service stops renewing.
KEEP_ALIVE_SEC, KEEP_ALIVE_EVERY_SEC, UNPROTECTED_SEC = 30, 7, 20
REACTION_SEC = 0.2
LOWER_EVERY_SEC = 0.4  # Between two tries. The pool is often empty again after 1 to 3 seconds.
# The own sales use up the best bid. Lower again at once and they would push the market down
# step by step, so buyers get some time first: little after the lock, while there is room.
AFTER_LOCK_SEC, AFTER_SALE_SEC = 0.7, 10
# The way down after the first market order, counted from its acceptance. Sales on the way
# show that someone buys at this price, so the next step waits a little.
GLIDE_SEC, GLIDE_STEPS, GLIDE_PAUSE_SEC = 1.0, 10, 0.2
NO_QUOTA = "51502"  # The reply to a lower price when the pool holds too little.
RATES_EVERY_SEC, POLL_EVERY_SEC = 20, 3
BOOK_GAP_SEC, BELOW_FLOOR_SEC, CANCEL_SEC = 10, 3, 10
HEDGE_LATE_SEC = 3  # Every sale needs a hedge. Stop selling when one is held up this long.
# The approval was sized at the lock price. A better market never moves the price further up.
# When the minimum basis needs more than this, take the quota back and size again.
MAX_RISE = Decimal("1.05")
NOT_FOUND_MS = 5000
PRICE_LOG_EVERY_SEC, REFUSED_LOG_EVERY_SEC = 3, 60


@dataclass
class LimitRun:
    """From the first locked quota until nothing rests, for one summary at the end."""

    after_sequence: int
    started: float = field(default_factory=time.monotonic)
    orders: list = field(default_factory=list)
    moves: int = 0
    refused: int = 0  # Tries to lower the price that found too little in the pool.
    logged: float = 0.0
    refused_logged: float = 0.0
    reason: str = ""


def chase_tag(task_id: str) -> str:
    """One tag per task, so the countdown of one coin never touches another's orders."""
    return "ms" + hashlib.sha256(task_id.encode()).hexdigest()[:14]


class LimitChaser:
    def __init__(self, engine):
        self.engine = engine

    # Prices

    def lowest_price(self, t, spot, perp):
        """The lowest sale that still meets the minimum basis after hedging one bite of it."""
        bite = min(spot.best_bid.qty_base, sum((x.qty_base for x in perp.asks), ZERO))
        value = close_perp_value(perp, OrderSide.SELL, bite) if bite > ZERO else None
        hedge = value / bite if value else perp.best_ask.price
        tick = t.spot_meta.tick_size
        lowest = compute_basis_limit_price(
            taker_book=replace(perp, asks=(PriceLevel(hedge, bite),)), maker_side=OrderSide.SELL,
            min_acceptable_basis_bps=t.request.min_acceptable_basis_bps, tick_size=tick,
            post_only=False,
        )
        if lowest is None:
            raise ValueError("无法按当前永续盘口计算最低限价")
        limit = getattr(self.engine.risk, "lowest_entry_price", None)
        if limit:
            lowest = max(lowest, round_price_to_tick(limit(hedge), tick, OrderSide.SELL))
        return lowest

    def entry_price(self, t, spot, perp):
        """The best bid, unless the minimum basis needs more or the own sale just lowered it."""
        return max(self._wanted(t, spot.best_bid.price), self.lowest_price(t, spot, perp))

    @staticmethod
    def _glide_step(t):
        """Steps taken since the first market order, or None when the best bid is the price."""
        if not t.gliding or t.first_order is None:
            return None
        step = int((time.monotonic() - t.first_accepted) / GLIDE_SEC * GLIDE_STEPS)
        return step if step < GLIDE_STEPS else None

    def _wanted(self, t, bid):
        step = self._glide_step(t)
        if step is None or (start := t.first_order.reference_price) <= bid:
            return bid
        return round_price_to_tick(
            start - (start - bid) * step / GLIDE_STEPS, t.spot_meta.tick_size, OrderSide.SELL)

    def accepted(self, t, orders, price, refused=0):
        """The exchange holds the quota of these orders from now on."""
        # There was room a moment ago. Follow the bid once more before it is gone.
        t.chase_sold = t.acc.gross_maker_filled_base - sum(
            (o.state.filled_qty_base for o in orders), ZERO)
        pause = AFTER_LOCK_SEC if self._glide_step(t) is None else GLIDE_PAUSE_SEC
        t.chase_hold, t.chase_tried = time.monotonic() + pause, 0.0
        t.caught_at, t.misses, t.pool_empty = time.monotonic(), 0, False
        if t.limit_run is None:
            t.limit_run = LimitRun(int(orders[0].request.client_order_id[21:], 16))
        t.limit_run.orders += orders
        times, since_first = orders[0].timings, time.monotonic() - t.first_accepted
        logger.info(
            "Market snipe {} locked {} {} at {} with {} of {} orders ({} U: {}) in {} ms{}; "
            "{} U of the target left",
            t.task_id, sum(o.request.qty_base for o in orders), t.ccy, price,
            len(orders), len(orders) + refused, sum(o.budget for o in orders),
            "/".join(f"{o.budget:.0f}" for o in orders),
            now_ms() - times.get("wire_send_ts_ms", now_ms()),
            f", {since_first * 1000:.0f} ms after the first order was accepted"
            if since_first < 10 else "",
            self.engine._unlocked(t),
        )
        t.limit_held = True
        t.resting_added.set()
        t.chase_wake.set()

    # One background job per running task, next to its hedger

    async def run(self, t):
        while True:
            await t.resting_added.wait()
            t.resting_added.clear()
            if not t.resting:
                continue
            try:
                await self._sell(t)
            except Exception as exc:
                logger.exception("Market snipe {} limit chase failed", t.task_id)
                if t.control == "run":
                    t.control, t.status = "pause", "error"
                    t.error = f"限价挂单处理异常，已撤单并暂停：{exc}"
                await self.cancel(t)
                self.engine._notify(t)
            if t.resting:  # Cancelling was not confirmed. Keep managing what is left.
                t.resting_added.set()
                await asyncio.sleep(1)

    async def _sell(self, t):
        t.chase_stop, t.protected_at = "", time.monotonic()
        side = [asyncio.create_task(job(t)) for job in (self._keep_alive, self._watch, self._poll)]
        try:
            await self._move_price(t)
        finally:
            for job in side:
                job.cancel()
            await asyncio.gather(*side, return_exceptions=True)
        if not any(o.limit for o in t.pending):
            with suppress(GatewayError):  # Otherwise the countdown runs out on nothing.
                await t.gw.cancel_all_after(0, tag=chase_tag(t.task_id))

    def _refusal(self, t, now):
        """Why the quota must not be held any longer, or an empty string."""
        if t.control != "run":
            return "任务已暂停或停止"
        if t.hedge_failed:
            return "永续对冲异常"
        if t.hedge_late and now - t.hedge_late_since > HEDGE_LATE_SEC:
            return "永续对冲迟迟补不上，先不再卖出"
        if t.chase_stop:
            return t.chase_stop
        if now - t.protected_at > UNPROTECTED_SEC:
            return "断线自动撤单续期失败"
        check = getattr(self.engine.risk, "resting_refusal", None)
        return check(t) if check else ""

    async def _move_price(self, t):
        book_at, below_since, raised = time.monotonic(), None, 0.0
        while orders := t.resting:
            now = time.monotonic()
            if reason := self._refusal(t, now):
                return await self.cancel(t, reason)
            t.chase_wake.clear()
            try:
                spot, perp = await self.engine._books(t)
                floor = self.lowest_price(t, spot, perp)
            except (FundingArbError, ValueError) as exc:
                if now - book_at > BOOK_GAP_SEC:
                    return await self.cancel(t, f"连续 {BOOK_GAP_SEC} 秒读不到盘口（{exc}）")
                await asyncio.sleep(REACTION_SEC)
                continue
            now = book_at = time.monotonic()
            # The approval was sized at the lock price.
            if floor > min(o.request.price for o in orders) * MAX_RISE:
                return await self.cancel(t, "底线价比锁定时高出 5%，按最新价格重新核算")
            price = max(self._wanted(t, spot.best_bid.price), floor)
            if (low := [o for o in orders if o.limit_price < floor]) and (
                    now - raised >= REACTION_SEC):
                raised = now
                await self._amend(t, low, floor)  # A higher bid would pay more anyway.
            elif (high := [o for o in orders if o.limit_price > price]) and self._may_lower(t, now):
                t.chase_tried = now
                await self._amend(t, high, price)
            # A sale below the floor would lock in a basis the user refused.
            if any(o.limit_price < floor for o in t.resting):
                below_since = below_since or now
                if time.monotonic() - below_since > BELOW_FLOOR_SEC:
                    return await self.cancel(t, "基差变差后没能及时抬价")
            else:
                below_since = None
            pause = REACTION_SEC
            if self._glide_step(t) is not None:  # Until the next step is due.
                step = GLIDE_SEC / GLIDE_STEPS
                pause = min(pause, step - (time.monotonic() - t.first_accepted) % step)
            with suppress(TimeoutError):
                await asyncio.wait_for(t.chase_wake.wait(), pause)
            await asyncio.sleep(0.02)

    def _may_lower(self, t, now):
        every = LOWER_EVERY_SEC
        if self._glide_step(t) is not None:  # A little less, or a late step would skip the next.
            every = GLIDE_SEC / GLIDE_STEPS * 0.7
        sold = t.acc.gross_maker_filled_base > t.chase_sold
        return now - t.chase_tried >= every and (not sold or now >= t.chase_hold)

    async def _amend(self, t, orders, price):
        """Move the price only: this keeps the quota, cancelling would give it back."""
        before, sold = min(o.limit_price for o in orders), t.acc.gross_maker_filled_base
        lower = price < max(o.limit_price for o in orders)
        gliding = self._glide_step(t) is not None
        results = await t.gw.amend_orders([AmendOrderRequest(
            VenueId.OKX, o.request.symbol, o.request.inst_type,
            client_order_id=o.request.client_order_id, new_price=price, side=OrderSide.SELL,
        ) for o in orders])
        moved, refused, unclear = 0, 0, []
        for o, result in zip(orders, results, strict=True):
            if not isinstance(result, GatewayError):
                o.limit_price = price
                moved += 1
            elif result.code == NO_QUOTA:
                refused += 1
            elif o.pending and not isinstance(result, RateLimitError):
                unclear.append(o)  # Filled or cancelled meanwhile, or the reply was lost.
                failed = result
        run, now = t.limit_run or LimitRun(0), time.monotonic()
        if moved:
            run.moves += 1
            t.chase_sold = sold
            t.chase_hold = now + (GLIDE_PAUSE_SEC if gliding else AFTER_SALE_SEC)
            if now - run.logged >= PRICE_LOG_EVERY_SEC:
                if not gliding:  # Every step on the way down is logged, the last one too.
                    run.logged = now
                logger.info(
                    "Market snipe {} price {} -> {} for {} of {} orders, {} {} left",
                    t.task_id, before, price, moved, len(orders),
                    sum(o.unfilled for o in t.resting), t.ccy)
            self.engine._notify(t)
        if refused:
            t.gliding = False  # Room for a lower price is rare from now on. Use it in full.
            run.refused += lower
            if now - run.refused_logged >= REFUSED_LOG_EVERY_SEC:
                run.refused_logged = now
                logger.info(
                    "Market snipe {} price stays at {} instead of {}, too little in the loan pool "
                    "({} tries so far)", t.task_id, before, price, run.refused)
        if unclear:
            logger.info("Market snipe {} price change failed for {} of {} orders: {}",
                        t.task_id, len(unclear), len(orders), failed)
            await self._look_up(t, unclear)

    # Side jobs. None of them may delay a price change, and none may end the chase by failing.

    async def _keep_alive(self, t):
        while True:
            pause = KEEP_ALIVE_EVERY_SEC
            try:
                await t.gw.cancel_all_after(KEEP_ALIVE_SEC, tag=chase_tag(t.task_id))
                t.protected_at = time.monotonic()
            except Exception as exc:
                pause = 1.1  # OKX accepts one per second.
                logger.warning("Market snipe {} keep-alive failed: {!r}", t.task_id, exc)
            await asyncio.sleep(pause)

    async def _watch(self, t):
        """Net yield and margin ratio, which only a new entry would check otherwise."""
        await asyncio.sleep(POLL_EVERY_SEC)
        while True:
            for result in await asyncio.gather(
                self._check_yield(t), self._check_margin(t), return_exceptions=True
            ):
                if isinstance(result, Exception):
                    logger.info("Market snipe {} resting check failed: {!r}", t.task_id, result)
                elif result:
                    t.chase_stop = result
            await asyncio.sleep(RATES_EVERY_SEC)

    @staticmethod
    async def _check_yield(t):
        funding, loan = await asyncio.gather(
            t.gw.get_funding_snapshot(t.perp_symbol), t.gw.get_borrow_rate(t.ccy))
        if loan.daily_rate is None:
            raise ValueError("loan rate missing")
        interest = loan.daily_rate * 36500
        net = -funding.annualized_apr_pct - interest
        t.rates.update(
            funding_rate_pct=str(funding.funding_rate * 100),
            funding_apr_pct=str(funding.annualized_apr_pct), borrow_apr_pct=str(interest),
            borrow_hourly_pct=str(interest / 8760), net_apr_pct=str(net),
        )
        floor = t.request.min_net_apr_pct
        return f"净年化 {net:.1f}% 低于门槛 {floor:f}%" if net < floor else ""

    async def _check_margin(self, t):
        floor = getattr(self.engine.risk, "margin_floor", None)
        ratio = (await t.gw.get_account_health()).margin_ratio if floor else None
        if ratio is None or ratio >= floor():
            return ""
        return f"保证金率 {ratio * 100:.0f}% 低于开仓底线"

    async def _poll(self, t):
        """A fill the private stream missed would stay unhedged."""
        while True:
            await asyncio.sleep(POLL_EVERY_SEC)
            try:
                await self._look_up(t, t.resting)
            except Exception as exc:
                logger.warning("Market snipe {} order check failed: {!r}", t.task_id, exc)

    async def _look_up(self, t, orders):
        """All of them in one query, and one by one only those no longer listed as open."""
        if not orders:
            return
        asked = {o.request.client_order_id: o.limit_price for o in orders}
        try:
            listed = await t.gw.get_open_orders(t.spot_symbol, orders[0].request.inst_type)
        except GatewayError:
            return  # The next check is due in a few seconds.
        found, missing = {state.client_order_id: state for state in listed}, []
        for o in orders:
            state = found.get(o.request.client_order_id)
            if state is None:
                missing.append(o)
            elif o.pending:
                self._apply(t, o, state, asked[o.request.client_order_id])
        await asyncio.gather(*(self.refresh(t, o) for o in missing))

    def _apply(self, t, o, state, asked):
        """``asked`` is the price at the time of the query, which a price change may overtake."""
        self.engine._account_order(t, o, state)
        if o.resting and state.price and o.limit_price == asked:
            o.limit_price = state.price
        self.engine._queue("orders", t, o.payload(), o.request.client_order_id)

    async def refresh(self, t, o):
        cid, asked = o.request.client_order_id, o.limit_price
        try:
            state = await t.gw.get_order(o.request.symbol, o.request.inst_type, client_order_id=cid)
        except OrderNotFoundError:
            if now_ms() - o.sent_ts_ms < NOT_FOUND_MS or not o.pending:
                return
            # OKX forgets only orders that never filled. The final position check still applies.
            if o.state is None:
                o.error_code, o.error = "NOT_ON_EXCHANGE", "交易所没有这笔委托，未成交"
                o.unknown, o.rejected = False, True
                self.engine._queue("orders", t, o.payload(), cid)
                return
            state = replace(o.state, status=OrderStatus.CANCELED, updated_ts_ms=now_ms())
        except GatewayError:
            return
        if o.pending:
            self._apply(t, o, state, asked)

    # Taking orders back

    async def cancel(self, t, reason=""):
        """Cancel every limit order and return once the exchange has closed them all."""
        async with t.cancel_lock:
            if not any(o.limit for o in t.pending):
                return
            deadline = time.monotonic() + CANCEL_SEC
            while (orders := [o for o in t.pending if o.limit]) and time.monotonic() < deadline:
                await self._close(t, orders)
            left = [o.request.client_order_id for o in t.pending if o.limit]
            if left:
                logger.error("Market snipe {} orders not confirmed closed: {}", t.task_id, left)
            if reason:
                if t.limit_run:
                    t.limit_run.reason = reason
                t.limit_note = f"{self._stamp()} 已撤回限价挂单：{reason}"
                logger.info("Market snipe {} took its limit orders back: {}", t.task_id, reason)
            self.engine._notify(t)

    @staticmethod
    def _stamp():
        return datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%m-%d %H:%M:%S")

    def report(self, t):
        """Say how it went, once everything is sold or taken back and hedged."""
        run = t.limit_run
        if run is None or t.resting:
            return
        t.limit_run = None
        try:
            t.limit_note = f"{self._stamp()} {self._summary(t, run)}"
        except Exception:  # A summary must never disturb the task.
            logger.exception("Market snipe {} limit summary failed", t.task_id)
            return
        logger.info("Market snipe {} limit orders done: {}", t.task_id, t.limit_note)
        self.engine._queue("tasks", t, t.payload())
        self.engine._notify(t)

    @staticmethod
    def _summary(t, run):
        locked = sum((o.request.qty_base for o in run.orders), ZERO)
        sold = sum((t._applied(o)[0] for o in run.orders), ZERO)
        paid = sum((t._applied(o)[1] for o in run.orders), ZERO)
        took = time.monotonic() - run.started
        parts = [f"限价单卖出 {sold.normalize():f} / 锁定 {locked.normalize():f} {t.ccy}"]
        if sold > ZERO:
            price = paid / sold
            parts.append(f"均价 {price:.6g}")
            first = t.first_order.state.avg_fill_price if t.first_order else None
            if first:
                parts.append(f"比首笔市价 {(price / first - 1) * 100:+.2f}%")
            hedged, cost = LimitChaser._hedged(t, run, sold)
            if hedged > ZERO:
                cost /= hedged
                parts.append(f"对冲均价 {cost:.6g}，基差 {(price / cost - 1) * BPS:+.1f} bps"
                             f"（底线 {t.request.min_acceptable_basis_bps:f}）")
        parts.append(f"用时 {took:.0f} 秒，改价 {run.moves} 次" + (
            f"，另有 {run.refused} 次想降价但平台没有额度" if run.refused else ""))
        if sold < locked:
            why = run.reason or ("交易所撤单" if t.control == "run" else "任务已暂停或停止")
            parts.append(f"其余已撤回：{why}")
        return "；".join(parts)

    @staticmethod
    def _hedged(t, run, sold):
        """Quantity and cost of the perpetuals bought for these sales, in the order of buying.

        What was sold before, such as the first market order, may be hedged only after the
        lock. That part comes first and does not count here.
        """
        hedges = {int(cid[21:], 16): o.state for cid in t._accepted_ids
                  if (o := t.orders.get(cid)) and o.request.side == OrderSide.BUY
                  and o.state and o.state.avg_fill_price}
        later = [hedges[number] for number in sorted(hedges) if number > run.after_sequence]
        earlier = t.acc.gross_taker_filled_base - sum((s.filled_qty_base for s in later), ZERO)
        skip = max(ZERO, t.acc.gross_maker_filled_base - sold - earlier)
        hedged = cost = ZERO
        for s in later:
            qty = min(s.filled_qty_base - min(skip, s.filled_qty_base), sold - hedged)
            skip = max(ZERO, skip - s.filled_qty_base)
            hedged, cost = hedged + qty, cost + qty * s.avg_fill_price
        return hedged, cost

    async def _close(self, t, orders):
        with suppress(GatewayError):  # Already closed, or tried again by the caller.
            await t.gw.cancel_orders(t.spot_symbol, [o.request.client_order_id for o in orders])
        with suppress(TimeoutError):
            async with asyncio.timeout(0.3):
                for o in orders:
                    await o.terminal_event.wait()
        await asyncio.gather(*(self.refresh(t, o) for o in orders if o.pending))
