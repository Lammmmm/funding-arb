"""Closes a reverse position by itself once holding it has cost as much as a round trip.

One switch per coin, off by default. After every funding settlement the recorded bills say
how far funding less interest has fallen from its best point since the position was opened.
At LIMIT_PCT of the position the whole pair is closed, by the same request as the
dashboard's 限价平仓 button: passive limit orders that never turn into market orders.

The premium decides how the orders are placed, never whether to close. In the lowest
quarter of the last day they first wait for the day's median, WAIT_MS at the longest.

While a loop task is still borrowing the coin nothing is judged or started: a close would
stop the task and undo what it has just opened. A close by hand still takes precedence.
"""

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass
from decimal import Decimal
from typing import Any

from loguru import logger

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import now_ms
from funding_arb.server.closed_positions import BILLS_FRESH_MS, HOUR_MS, CarryLoss
from funding_arb.server.schemas import (
    AutoCloseResponse,
    PortfolioCloseNowRequest,
    PortfolioPairResponse,
    quantize_str,
)
from funding_arb.strategy.premium import fetch_premium_history

_ZERO = Decimal("0")
MIN_MS = 60_000
LIMIT_PCT = Decimal("0.35")
CHECK_DELAY_MS = 5 * MIN_MS
WAIT_MS = 4 * HOUR_MS
LOW_QUARTER = Decimal("25")
MAX_WAIT_BORROW_APR_PCT = Decimal("200")
MIN_DAY_BARS = 72  # of 96; a coin listed today has no usable median
DUST_USDT = Decimal("10")
ERROR_RETRY_MS, FAILED_RETRY_MS = MIN_MS, 5 * MIN_MS
MAX_FAILURES = 3
REPORT_AFTER_SEC = 1800.0

_BY_HAND = frozenset({"manual_stop", "replace_premium_close", "replace_close_with_market"})
_INTERRUPTED = frozenset({"server_shutdown", "cancelled"})
_CONFIG_KEY = "auto_close"


@dataclass(slots=True)
class Switch:
    """A coin without one is switched off."""

    status: str  # armed | closing | stuck
    enabled_ts: int
    checked_ts: int  # last settlement already judged
    task_id: str | None = None
    target_pct: str | None = None  # premium to wait for ...
    wait_until_ts: int = 0  # ... until then
    retry_ts: int = 0
    failures: int = 0
    note: str = ""


def _symbols(coin: str) -> tuple[str, str]:
    return f"{coin}-USDT", f"{coin}-USDT-SWAP"


class AutoCloser:
    def __init__(
        self,
        *,
        supervisor: Any,
        store: Any,
        ledger: Any,
        premium_watcher: Any,
        market: Callable[[], Awaitable[Any]],
        portfolio: Callable[[], Any | None],
        push: Any,
        blocked: Callable[[], bool] = lambda: False,
        borrowing: Callable[[str], bool] = lambda coin: False,
        clock: Callable[[], int] = now_ms,
    ) -> None:
        self._supervisor = supervisor
        self._store = store
        self._ledger = ledger
        self._premium_watcher = premium_watcher
        self._market = market
        self._portfolio = portfolio
        self._push = push
        self._blocked = blocked
        self._borrowing = borrowing
        self._clock = clock
        self._switches: dict[str, Switch] | None = None
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    # --- the switch --------------------------------------------------------------------

    async def switch(self, coin: str, enabled: bool) -> None:
        async with self._locks[coin]:
            await self._load()
            current = self._switches.get(coin)
            if not enabled:
                if current is None:
                    return
                if current.status == "closing" and current.task_id:
                    # Once its orders are done, let it finish repaying and clearing dust.
                    if (await self._supervisor.get_task_snapshot(current.task_id)).is_active:
                        await self._supervisor.stop_task(current.task_id)
                await self._off(coin, "手动关闭", by_hand=True)
                return
            if current is not None and current.status != "stuck":
                return
            carry = self._ledger.open_positions.get(coin)
            if not self._ledger_fresh():
                raise ValueError("账单还没同步好，请稍后再试")
            if carry is None or carry.contracts <= _ZERO or carry.held_base >= _ZERO:
                raise ValueError(f"没有找到 {coin} 的反套持仓")
            if not carry.complete:
                raise ValueError("早期账单缺失，算不出开仓以来亏了多少")
            if carry.loss is None:
                raise ValueError("合约面值还没读到，请稍后再试")
            now = self._clock()  # only a settlement still to come is judged
            self._switches[coin] = Switch("armed", enabled_ts=now, checked_ts=now)
            await self._save()
            logger.info("{} 自动平仓已打开，已亏 {}%", coin, quantize_str(carry.loss.pct, 3))

    def state(self, pair: PortfolioPairResponse) -> AutoCloseResponse | None:
        """For the position table. No request is made here."""
        if self._switches is None or pair.direction != ArbDirection.NEGATIVE.value:
            return None
        coin = pair.base_ccy.upper()
        loss, current = self._loss(coin), self._switches.get(coin)
        return AutoCloseResponse(
            status=current.status if current else "off",
            lost_pct=quantize_str(loss.pct, 2) if loss else None,
            limit_pct=str(LIMIT_PCT),
            wait_until_ts_ms=current.wait_until_ts if current and self._waiting(current) else None,
            borrowing=(current is not None and self._borrowing(coin)
                       and self._supervisor.running_close(*_symbols(coin)) is None),
            note=current.note if current else "",
        )

    async def _load(self) -> None:
        if self._switches is None:
            saved = await self._store.load_global_risk_config(config_key=_CONFIG_KEY) or {}
            if self._switches is None:
                self._switches = {coin: Switch(**row) for coin, row in saved.items()}

    async def _save(self) -> None:
        await self._store.save_global_risk_config(
            {coin: asdict(s) for coin, s in self._switches.items()}, config_key=_CONFIG_KEY)

    async def _off(self, coin: str, why: str, *, by_hand: bool = False) -> None:
        self._switches.pop(coin, None)
        await self._save()
        await self._push.resolve(f"auto-close:{coin}", quiet=by_hand)
        logger.info("{} 自动平仓已关闭：{}", coin, why)

    # --- the loop ----------------------------------------------------------------------

    async def run(self, interval_sec: float = 20.0) -> None:
        while True:
            try:
                await self._load()
                await asyncio.sleep(interval_sec)
                await self.step()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("自动平仓检查失败，稍后重试：{}", type(exc).__name__)
                await asyncio.sleep(interval_sec)

    async def step(self) -> None:
        for coin in list(self._switches):
            async with self._locks[coin]:
                s = self._switches.get(coin)
                if s is None or self._blocked() or self._clock() < s.retry_ts:
                    continue
                try:
                    if s.status == "stuck":
                        await self._report_stuck(coin, s)
                    elif s.status == "closing" or await self._due(coin, s):
                        await self._close(coin, s)
                except Exception as exc:
                    await self._trouble(coin, s, exc)

    async def _trouble(self, coin: str, s: Switch, exc: Exception) -> None:
        reason = str(exc) or type(exc).__name__
        logger.warning("{} 自动平仓这次没做成，稍后重试：{}", coin, reason)
        s.retry_ts = self._clock() + ERROR_RETRY_MS
        if s.status != "closing":
            return
        s.note = reason
        await self._save()
        await self._push.incident(
            f"auto-close:{coin}", f"{coin} 自动平仓一直没做成",
            f"还在每分钟重试：{reason}\n可以到持仓页手动平仓。", hold_sec=REPORT_AFTER_SEC)

    async def _report_stuck(self, coin: str, s: Switch) -> None:
        if self._ledger_fresh() and await self._gone(coin, s):
            await self._off(coin, "仓位已平")
            return
        await self._push.incident(
            f"auto-close:{coin}", f"{coin} 自动平仓中断，没平完",
            f"{s.note}\n剩余仓位没有再动，请到持仓页处理。")

    # --- when to close -----------------------------------------------------------------

    def _ledger_fresh(self) -> bool:
        return self._clock() - (self._ledger.synced_ts or 0) <= BILLS_FRESH_MS

    def _loss(self, coin: str) -> CarryLoss | None:
        carry = self._ledger.open_positions.get(coin)
        return carry.loss if carry is not None and carry.complete else None

    async def _gone(self, coin: str, s: Switch) -> bool:
        """Whether the position this switch was set for no longer exists."""
        carry = self._ledger.open_positions.get(coin)
        if carry is not None and carry.contracts:
            return carry.loss is not None and carry.loss.since_ts > s.enabled_ts
        return await self._capacity(coin) <= _ZERO  # the record may only be behind

    async def _due(self, coin: str, s: Switch) -> bool:
        if not self._ledger_fresh():
            return False
        if await self._gone(coin, s):
            await self._off(coin, "仓位已平")
            return False
        loss = self._loss(coin)
        if (
            loss is None
            or loss.settled_ts is None
            or loss.settled_ts <= s.checked_ts
            or self._clock() < loss.settled_ts + CHECK_DELAY_MS
            or self._borrowing(coin)  # Not checked yet: it is judged once the task has stopped.
        ):
            return False
        s.checked_ts = loss.settled_ts
        logger.info("{} 自动平仓检查：已亏 {}%，上限 {}%", coin,
                    quantize_str(loss.settled_pct, 3), LIMIT_PCT)
        if loss.settled_pct < LIMIT_PCT:
            await self._save()
            return False
        s.status = "closing"
        s.target_pct = await self._better_premium(coin, loss)
        if s.target_pct is not None:
            s.wait_until_ts = self._clock() + WAIT_MS
        await self._save()
        logger.info("{} 亏满 {}%，开始自动平仓{}", coin, LIMIT_PCT,
                    f"，先等溢价到 {s.target_pct}%" if s.target_pct else "")
        return True

    async def _better_premium(self, coin: str, loss: CarryLoss) -> str | None:
        """The day's median premium if the current one is in the day's lowest quarter."""
        if loss.borrow_apr_pct is not None and loss.borrow_apr_pct > MAX_WAIT_BORROW_APR_PCT:
            return None
        spot, perp = _symbols(coin)
        try:
            day = await fetch_premium_history(
                await self._market(), spot_symbol=spot, perp_symbol=perp, window="24h")
        except Exception as exc:
            logger.warning("{} 溢价历史读取失败，直接限价平仓：{}", coin, type(exc).__name__)
            return None
        if day.percentile is None or day.percentile >= LOW_QUARTER or len(day.points) < MIN_DAY_BARS:
            return None
        return quantize_str(day.median_rate * 100, 4)

    # --- closing -----------------------------------------------------------------------

    def _waiting(self, s: Switch) -> bool:
        return s.target_pct is not None and self._clock() < s.wait_until_ts

    async def _capacity(self, coin: str) -> Decimal:
        return await self._supervisor.get_live_close_capacity(
            *_symbols(coin), ArbDirection.NEGATIVE)

    async def _close(self, coin: str, s: Switch) -> None:
        running = self._supervisor.running_close(*_symbols(coin))
        if running is None:
            if s.task_id is not None and not await self._ended(coin, s):
                return
            # Never touch a position that was opened after this one had been closed by hand.
            if not self._ledger_fresh():
                raise ValueError("账单还没同步好")
            if await self._gone(coin, s):
                await self._off(coin, "仓位已平")
                return
            if not self._borrowing(coin):
                await self._start(coin, s)
            return
        task_id, premium = running
        if s.task_id is None:
            s.task_id = task_id
            await self._save()
        elif s.task_id != task_id:
            await self._off(coin, "已改由手动平仓", by_hand=True)
            return
        if premium is not None and not self._waiting(s):
            # Waited long enough: the same hand-over as pressing 限价平仓 on a waiting close.
            await self._start(coin, s, replace=task_id)
            return
        if s.note:
            s.note = ""
            await self._save()
        await self._push.resolve(f"auto-close:{coin}")

    async def _start(self, coin: str, s: Switch, *, replace: str | None = None) -> None:
        quantity = await self._capacity(coin)
        if quantity <= _ZERO:
            await self._off(coin, "仓位已平")
            return
        if not self._waiting(s):
            s.target_pct = None  # saved before the hand-over: see _ended
            await self._save()
        spot, perp = _symbols(coin)
        request = PortfolioCloseNowRequest(
            spot_symbol=spot, perp_symbol=perp, direction=ArbDirection.NEGATIVE,
            target_base_qty=quantity, notional_usdt=self._notional(coin),
            close_premium_pct=s.target_pct,
            replace_premium_task_id=replace,
        )
        watch = self._premium_watcher.find_active_watch(spot, perp, ArbDirection.NEGATIVE)
        if watch is not None:
            task = await self._premium_watcher.replace_watch_with_close(
                watch.watch_id, request, auto_cleanup=True)
        else:
            task = await self._supervisor.close_portfolio_position_now(request, auto_cleanup=True)
        s.task_id, s.note = task.task_id, ""
        await self._save()

    def _notional(self, coin: str) -> Decimal | None:
        """Only sizes the slices; without it the supervisor uses small ones."""
        view = self._portfolio()
        for pair in view.pairs if view is not None else ():
            if pair.base_ccy.upper() == coin and pair.direction == ArbDirection.NEGATIVE.value:
                size = Decimal(pair.arb_notional_usdt or "0")
                return size if size > _ZERO else None
        return None

    async def _ended(self, coin: str, s: Switch) -> bool:
        """Our close is no longer at work. True if a new one should take over right now."""
        task = await self._supervisor.get_task_snapshot(s.task_id)
        # With the wait over it was replaced here, and the new close did not get going.
        handed_over = task.state_reason == "replace_premium_close" and s.target_pct is None
        if task.is_terminal and task.state_reason in _BY_HAND and not handed_over:
            await self._off(coin, "平仓被手动停止或接手", by_hand=True)
            return False
        result = await self._supervisor.get_execution_settlement_status(s.task_id)
        unsettled = bool(result["open_order_count"] or result["has_unknown_orders"])
        interrupted = (
            handed_over or not task.is_terminal or task.state_reason in _INTERRUPTED)
        if not task.is_terminal or interrupted and unsettled:
            # The process went down with orders out: the same close must account for them.
            await self._supervisor.resume_task(s.task_id)
            return False
        left = await self._capacity(coin)
        price = Decimal(task.ref_price or "0")
        if left <= _ZERO or _ZERO < left * price < DUST_USDT:
            await self._off(coin, "已全部平完")
            return False
        if not interrupted:
            s.failures += 1
            s.note = task.stop_reason or task.last_error or "平仓任务结束后仍有余仓"
            loose = abs(result["unhedged_base_qty"]) * price
            if unsettled or loose >= DUST_USDT or s.failures > MAX_FAILURES:
                s.status = "stuck"
                await self._save()
                logger.warning("{} 自动平仓中断：{}", coin, s.note)
                return False
            s.retry_ts = self._clock() + FAILED_RETRY_MS
        s.task_id = None
        await self._save()
        return interrupted
