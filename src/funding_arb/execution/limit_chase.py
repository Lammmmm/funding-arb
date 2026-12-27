"""Sell a locked loan quota with resting limit orders, a little cheaper every few seconds.

OKX takes the loan quota, in coins, when it accepts a borrow-to-sell limit order and gives
it back when the order is cancelled. A price change keeps it. So the sniper takes the quota
at once and this module only moves the price: never below the task's minimum basis, never
deeper than the current best bid. The engine's own hedger covers every fill.
"""

import asyncio
import hashlib
import time
from contextlib import suppress
from dataclasses import dataclass, field, replace
from datetime import datetime
from decimal import ROUND_CEILING, Decimal
from zoneinfo import ZoneInfo

from loguru import logger

from funding_arb.core.enums import OrderSide, OrderStatus, VenueId
from funding_arb.core.exceptions import FundingArbError, GatewayError, OrderNotFoundError
from funding_arb.core.precision import round_price_to_tick
from funding_arb.core.types import AmendOrderRequest, now_ms

ZERO = Decimal("0")
BPS = Decimal("10000")

# OKX cancels this task's orders by itself when the service stops renewing.
KEEP_ALIVE_SEC, KEEP_ALIVE_EVERY_SEC, UNPROTECTED_SEC = 30, 7, 20
# From the best ask to the best bid in about a minute, however many ticks that is.
CROSS_SEC, MIN_STEP_SEC, MAX_STEP_SEC = 60, 3, 30
REJOIN_SEC = 1
REACTION_SEC, AMEND_SPACING_PER_ORDER_SEC = 0.2, 0.01
# A price that sold this share of the rest since the last step is good enough to keep.
SELLING_SHARE = Decimal("0.05")
RATES_EVERY_SEC, POLL_EVERY_SEC = 20, 3
BOOK_GAP_SEC, BELOW_FLOOR_SEC, CANCEL_SEC = 10, 3, 10
# The approval was sized at the lock price. Above this, take the quota back and size again.
MAX_RISE = Decimal("1.05")
NOT_FOUND_MS = 5000
PRICE_LOG_EVERY_SEC = 3


@dataclass
class LimitRun:
    """From the first locked quota until nothing rests, for one summary at the end."""

    after_sequence: int
    started: float = field(default_factory=time.monotonic)
    orders: list = field(default_factory=list)
    moves: int = 0
    logged: float = 0.0
    reason: str = ""


def chase_tag(task_id: str) -> str:
    """One tag per task, so the countdown of one coin never touches another's orders."""
    return "ms" + hashlib.sha256(task_id.encode()).hexdigest()[:14]


def average_price(levels, qty):
    """What buying ``qty`` costs on the visible levels."""
    left, paid = qty, ZERO
    for level in levels:
        take = min(left, level.qty_base)
        paid += take * level.price
        left -= take
        if left <= ZERO:
            break
    return paid / (qty - left) if qty > left else levels[0].price


def next_price(current, *, floor, bid, ask, tick, waited_sec, selling):
    """The price for the next few seconds. ``bid`` and ``ask`` are other traders' quotes."""
    highest, lowest = max(floor, ask), max(floor, bid)
    if current < floor:
        return floor
    if current > highest:
        return highest if waited_sec >= REJOIN_SEC else current
    if current <= lowest or selling:
        return current
    step = max(tick, (current / BPS / tick).to_integral_value(rounding=ROUND_CEILING) * tick)
    share = float(step / max(step, highest - lowest))  # Seconds, not money.
    pause = min(MAX_STEP_SEC, max(MIN_STEP_SEC, CROSS_SEC * share))
    return max(lowest, current - step) if waited_sec >= pause else current


class LimitChaser:
    def __init__(self, engine):
        self.engine = engine

    # Prices

    @staticmethod
    def _other_quotes(t, spot):
        """Best bid and ask without this task's own orders."""
        own: dict[Decimal, Decimal] = {}
        rest = sum((o.unfilled for o in t.resting), ZERO)
        now = time.monotonic()
        for price, since in t.chase_prices:
            # A book read just before the last change still shows the previous price.
            if price == t.chase_price or now - since < 3:
                own[price] = rest
        bid = spot.best_bid.price
        for level in spot.asks:
            if level.qty_base > own.get(level.price, ZERO):
                return bid, level.price
        return bid, max(t.chase_price or ZERO, bid + t.spot_meta.tick_size)

    def lowest_price(self, t, spot, perp):
        """The lowest sale that still meets the minimum basis after hedging one bite of it."""
        hedge = average_price(perp.asks, spot.best_bid.qty_base)
        lowest = hedge * (1 + t.request.min_acceptable_basis_bps / BPS)
        limit = getattr(self.engine.risk, "lowest_entry_price", None)
        if limit:
            lowest = max(lowest, limit(hedge))
        return round_price_to_tick(lowest, t.spot_meta.tick_size, OrderSide.SELL)

    def entry_price(self, t, spot, perp):
        _, ask = self._other_quotes(t, spot)
        price = t.chase_price if t.resting and t.chase_price else ask
        return max(price, self.lowest_price(t, spot, perp))

    @staticmethod
    def _set_price(t, price):
        t.chase_price = price
        t.chase_since = time.monotonic()
        t.chase_sold = t.acc.gross_maker_filled_base
        t.chase_prices.append((price, t.chase_since))

    def accepted(self, t, orders, refused=0):
        """The exchange holds the quota of these orders from now on."""
        if t.chase_price is None or not any(o not in orders for o in t.resting):
            self._set_price(t, orders[0].limit_price)
        if t.limit_run is None:
            t.limit_run = LimitRun(int(orders[0].request.client_order_id[21:], 16))
        t.limit_run.orders += orders
        times, since_first = orders[0].timings, time.monotonic() - t.first_accepted
        logger.info(
            "Market snipe {} locked {} {} at {} with {} of {} orders ({} U: {}) in {} ms{}; "
            "{} U of the target left",
            t.task_id, sum(o.request.qty_base for o in orders), t.ccy, orders[0].limit_price,
            len(orders), len(orders) + refused, sum(o.budget for o in orders),
            "/".join(f"{o.budget:.0f}" for o in orders),
            now_ms() - times.get("wire_send_ts_ms", now_ms()),
            f", {since_first * 1000:.0f} ms after the first order was accepted"
            if since_first < 10 else "",
            self.engine._unlocked(t),
        )
        t.limit_held = True
        t.resting_added.set()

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
        if t.chase_stop:
            return t.chase_stop
        if now - t.protected_at > UNPROTECTED_SEC:
            return "断线自动撤单续期失败"
        check = getattr(self.engine.risk, "resting_refusal", None)
        return check(t) if check else ""

    async def _move_price(self, t):
        book_at, below_since, amended = time.monotonic(), None, 0.0
        while orders := t.resting:
            now = time.monotonic()
            if reason := self._refusal(t, now):
                return await self.cancel(t, reason)
            t.chase_wake.clear()
            try:
                spot, perp = await self.engine._books(t)
            except (FundingArbError, ValueError) as exc:
                if now - book_at > BOOK_GAP_SEC:
                    return await self.cancel(t, f"连续 {BOOK_GAP_SEC} 秒读不到盘口（{exc}）")
                await asyncio.sleep(REACTION_SEC)
                continue
            now = book_at = time.monotonic()
            floor = self.lowest_price(t, spot, perp)
            bid, ask = self._other_quotes(t, spot)
            sold = t.acc.gross_maker_filled_base - t.chase_sold
            rest = sum((o.unfilled for o in orders), ZERO)
            price = next_price(
                t.chase_price, floor=floor, bid=bid, ask=ask, tick=t.spot_meta.tick_size,
                waited_sec=now - t.chase_since, selling=sold >= rest * SELLING_SHARE,
            )
            if any(price > o.request.price * MAX_RISE for o in orders):
                return await self.cancel(t, "价格比锁定时高出 5%，按最新价格重新核算")
            if price != t.chase_price:
                if run := t.limit_run:
                    run.moves += 1
                    if now - run.logged >= PRICE_LOG_EVERY_SEC:
                        run.logged = now
                        logger.info(
                            "Market snipe {} price {} -> {} (others bid {} ask {}, floor {}), "
                            "{} {} left", t.task_id, t.chase_price, price, bid, ask, floor,
                            rest, t.ccy,
                        )
                self._set_price(t, price)
            elif sold >= rest * SELLING_SHARE and now - t.chase_since >= MAX_STEP_SEC:
                self._set_price(t, price)  # Still selling here: start a new wait.
            late = [o for o in orders if o.limit_price != t.chase_price]
            spacing = max(REACTION_SEC, AMEND_SPACING_PER_ORDER_SEC * len(orders))
            if late and now - amended >= spacing:
                amended = now
                await self._amend(t, late, t.chase_price)
            # A sale below the floor would lock in a basis the user refused.
            if any(o.limit_price < floor for o in t.resting):
                below_since = below_since or now
                if time.monotonic() - below_since > BELOW_FLOOR_SEC:
                    return await self.cancel(t, "基差变差后没能及时抬价")
            else:
                below_since = None
            with suppress(TimeoutError):
                await asyncio.wait_for(t.chase_wake.wait(), REACTION_SEC)
            await asyncio.sleep(0.02)

    async def _amend(self, t, orders, price):
        """Move the price only: this keeps the quota, cancelling would give it back."""
        results = await t.gw.amend_orders([AmendOrderRequest(
            VenueId.OKX, o.request.symbol, o.request.inst_type,
            client_order_id=o.request.client_order_id, new_price=price, side=OrderSide.SELL,
        ) for o in orders])
        unclear = []
        for o, result in zip(orders, results, strict=True):
            if not isinstance(result, GatewayError):
                o.limit_price = price
            elif o.pending:  # Filled or cancelled meanwhile, or the reply was lost.
                unclear.append(o)
                failed = result
        if unclear:
            logger.info("Market snipe {} price change to {} failed for {} of {} orders: {}",
                        t.task_id, price, len(unclear), len(orders), failed)
            await asyncio.gather(*(self.refresh(t, o) for o in unclear))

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
            await asyncio.gather(*(self.refresh(t, o) for o in t.resting), return_exceptions=True)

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
        if not o.pending:
            return
        self.engine._account_order(t, o, state)
        if o.resting and state.price and o.limit_price == asked:
            o.limit_price = state.price
        self.engine._queue("orders", t, o.payload(), cid)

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
            # The hedge of the market fill may be among them when it was sent later.
            hedges = [o.state for o in (t.orders.get(cid) for cid in t._accepted_ids)
                      if o and o.request.side == OrderSide.BUY and o.state
                      and o.state.avg_fill_price
                      and int(o.request.client_order_id[21:], 16) > run.after_sequence]
            hedged = sum((s.filled_qty_base for s in hedges), ZERO)
            if hedged > ZERO:
                cost = sum((s.filled_qty_base * s.avg_fill_price for s in hedges), ZERO) / hedged
                parts.append(f"对冲均价 {cost:.6g}，基差 {(price / cost - 1) * BPS:+.1f} bps"
                             f"（底线 {t.request.min_acceptable_basis_bps:f}）")
        parts.append(f"用时 {took:.0f} 秒，改价 {run.moves} 次")
        if sold < locked:
            why = run.reason or ("交易所撤单" if t.control == "run" else "任务已暂停或停止")
            parts.append(f"其余已撤回：{why}")
        return "；".join(parts)

    async def _close(self, t, orders):
        with suppress(GatewayError):  # Already closed, or tried again by the caller.
            await t.gw.cancel_orders(t.spot_symbol, [o.request.client_order_id for o in orders])
        with suppress(TimeoutError):
            async with asyncio.timeout(0.3):
                for o in orders:
                    await o.terminal_event.wait()
        await asyncio.gather(*(self.refresh(t, o) for o in orders if o.pending))
