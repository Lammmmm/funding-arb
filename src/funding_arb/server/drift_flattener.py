"""Silently square the small one-sided gap that borrow interest creates on reverse pairs.

Interest is charged in the borrowed coin, so the debt slowly outgrows the perp long.
That is bookkeeping, not an incident: pick add or reduce, trade it, and log it.
Anything that does not look like interest is left alone for the exposure incident.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

from loguru import logger

from funding_arb.core.types import now_ms

_ZERO = Decimal("0")
_HOUR_MS = 3_600_000
_YEAR_HOURS = Decimal("8760")

TRIGGER_USDT = Decimal("25")  # half of the 50 U patrol limit, so entries never get paused
CAP_USDT = Decimal("200")
CAP_NOTIONAL_SHARE = Decimal("0.05")
RATE_MARGIN = Decimal("2")  # borrow APR moves; allow twice the current rate
ROUNDING_USDT = Decimal("10")  # hedge rounding left behind by entries
MIN_GAP_MS = 10 * 60_000
MAX_PER_DAY = 12


@dataclass(slots=True)
class _Track:
    debt_side: Decimal
    perp: Decimal
    ts_ms: int
    since_ms: int
    steady: int = 0
    foreign: str = ""
    usual: Decimal = _ZERO  # The gap in coins before that.


def _dec(raw: Any) -> Decimal | None:
    try:
        value = Decimal(str(raw))
    except (InvalidOperation, ValueError):
        return None
    return value if value.is_finite() else None


def choose_mode(net_apr_pct: Decimal | None, account_healthy: bool) -> str:
    """Grow the pair only while it earns and margin is comfortable; otherwise repay."""
    if account_healthy and net_apr_pct is not None and net_apr_pct > _ZERO:
        return "add"
    return "reduce"


class DriftFlattener:
    def __init__(
        self,
        *,
        execute: Callable[[Any, str, Decimal], Awaitable[Any]],
        guard: Callable[[Any], Awaitable[None]],
        account_healthy: Callable[[Decimal | None], bool],
        live: bool,
        clock: Callable[[], int] = now_ms,
    ) -> None:
        self._execute = execute
        self._guard = guard
        self._account_healthy = account_healthy
        self.live = live
        self._clock = clock
        self._tracks: dict[str, _Track] = {}
        self._next_try: dict[str, int] = {}
        self._history: dict[str, list[int]] = {}
        self._dry_logged: set[str] = set()

    async def handle(self, pair: Any, margin_ratio: Decimal | None) -> str:
        """Called with every fresh snapshot. Returns why the gap was left open, if it was."""
        ccy = pair.base_ccy
        now = self._clock()
        spot, perp, px = _dec(pair.spot_base), _dec(pair.perp_base), _dec(pair.mark_price)
        if spot is None or perp is None or px is None or px <= _ZERO:
            self._tracks.pop(ccy, None)
            return "价格或仓位未知"
        if pair.direction != "negative" or not (spot < _ZERO < perp):
            self._tracks.pop(ccy, None)
            return "不是完整的反套双腿，利息不会造成这种差额"

        gap = -(spot + perp) * px  # positive: debt is larger than the perp hedge
        track = self._observe(pair, spot, perp, px, now)
        if abs(gap) < TRIGGER_USDT:
            self._dry_logged.discard(ccy)
            return ""
        reason = self._not_interest(pair, gap, perp * px, track, now)
        if reason:
            return reason
        if track.steady < 2:
            return "正在确认仓位稳定"
        if now < self._next_try.get(ccy, 0):
            return "刚处理过，等待复核"
        recent = [ts for ts in self._history.get(ccy, []) if now - ts < 24 * _HOUR_MS]
        self._history[ccy] = recent
        if len(recent) >= MAX_PER_DAY:
            return f"24 小时内已自动拉平 {MAX_PER_DAY} 次，已停手"

        mode = choose_mode(_dec(pair.net_apr_pct), self._account_healthy(margin_ratio))
        label = "加仓拉平" if mode == "add" else "减仓拉平"
        if not self.live:
            if ccy not in self._dry_logged:
                self._dry_logged.add(ccy)
                logger.info("[演练] {} 利息漂移 {:.2f}U，将{}", ccy, gap, label)
            return "自动拉平未开启"
        try:
            await self._guard(pair)
        except Exception as exc:
            return f"该币有任务在进行：{exc}"

        self._next_try[ccy] = now + MIN_GAP_MS
        self._history[ccy] = [*recent, now]
        try:
            result = await self._execute(pair, mode, self._cap(perp * px))
        except Exception as exc:
            detail = getattr(exc, "detail", None) or str(exc) or type(exc).__name__
            logger.warning("{} 利息漂移 {:.2f}U {}失败：{}", ccy, gap, label, detail)
            return f"{label}失败：{detail}"
        track.steady = 0
        if result.warning:
            logger.warning("{} {}结果待确认：{}", ccy, label, result.warning)
            return f"{label}结果待确认：{result.warning}"
        logger.info(
            "{} 利息漂移 {:.2f}U 已{}：{} {}，剩余 {}U",
            ccy, gap, label, result.symbol, result.filled_qty_base, result.post_net_delta_usdt,
        )
        return ""

    def _observe(
        self, pair: Any, spot: Decimal, perp: Decimal, px: Decimal, now: int
    ) -> _Track:
        ccy = pair.base_ccy
        prev = self._tracks.get(ccy)
        if prev is None:
            # Unknown history (first sight or restart): interest can date back to the opening.
            opened = pair.position_created_ts_ms
            since = opened if isinstance(opened, int) and 0 < opened <= now else now
            track = self._tracks[ccy] = _Track(spot, perp, now, since, steady=1)
            return track
        grown, cut = (prev.debt_side - spot) * px, (prev.perp - perp) * px
        known, before = prev.foreign, abs(prev.debt_side + prev.perp)
        if perp != prev.perp:
            prev.steady = 1
            if cut > ROUNDING_USDT and cut + grown > ROUNDING_USDT:
                # The hedge shrank without the debt following: ADL, liquidation or a manual trade.
                prev.foreign = f"永续仓位减少了 {cut:.0f}U，负债没有同步减少"
        else:
            # Interest books hourly, so one step may carry one extra hour.
            hours = Decimal(now - prev.ts_ms) / _HOUR_MS + 1
            allowed = max(Decimal("1"), self._interest(pair, hours))
            if grown > allowed:
                prev.steady = 1
                prev.foreign = f"负债一次增加 {grown:.0f}U，不像利息"
            else:
                prev.steady += 1
        gap = abs(spot + perp) * px
        if prev.foreign and not known:
            prev.usual = before
        # A catch that was seen before its hedge is over once the gap is what it was before.
        if gap < max(TRIGGER_USDT, prev.usual * px + ROUNDING_USDT):
            prev.foreign, prev.usual = "", _ZERO
        if gap < ROUNDING_USDT:
            prev.since_ms = now
        prev.debt_side, prev.perp, prev.ts_ms = spot, perp, now
        return prev

    @staticmethod
    def _interest(pair: Any, hours: Decimal) -> Decimal:
        debt, apr = _dec(pair.spot_liability_usdt), _dec(pair.borrow_apr_pct)
        if debt is None or apr is None or debt <= _ZERO or apr <= _ZERO:
            return _ZERO
        return debt * apr / 100 / _YEAR_HOURS * hours * RATE_MARGIN

    @staticmethod
    def _cap(notional: Decimal) -> Decimal:
        return min(CAP_USDT, notional * CAP_NOTIONAL_SHARE)

    def _not_interest(
        self, pair: Any, gap: Decimal, notional: Decimal, track: _Track, now: int
    ) -> str:
        if gap < _ZERO:
            return "永续多于负债，利息不会造成这种差额"
        if track.foreign:
            return track.foreign
        if gap > self._cap(notional):
            return f"差额 {gap:.0f}U 超过自动处理上限"
        explained = self._interest(pair, Decimal(now - track.since_ms) / _HOUR_MS + 1)
        if gap > explained + ROUNDING_USDT:
            return f"差额 {gap:.0f}U 大于应计利息约 {explained:.0f}U"
        return ""
