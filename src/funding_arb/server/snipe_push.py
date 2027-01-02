"""One message per release the coin sniper caught: how much, at what prices, and is it hedged.

A release is taken by a burst of doubling orders within seconds, so the orders of one burst
are merged. Limit orders that follow a catch sell for minutes: they are announced with it and
reported once more when all of them are done, not fill by fill. This only reads the engine's
totals and never touches the order paths.

A task that stopped for good is reported once, because only the owner can start it again. An
interrupted task goes on by itself and is only reported after five minutes without success.
"""

import asyncio
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import astuple, dataclass
from decimal import Decimal
from typing import Any

from loguru import logger

from funding_arb.core.enums import OrderSide
from funding_arb.core.types import now_ms
from funding_arb.monitor.push_center import PushCenter
from funding_arb.server.funding_push import QUIET_UNTIL_HOUR, _at, _money

_ZERO = Decimal("0")
POLL_SEC, RETRY_SEC = 5, 60
# No new fill for this long means the burst is over and its hedges are done.
SETTLE_MS = 30_000
# Smaller differences are price corrections of fills that were already reported.
MIN_CAUGHT_USDT = Decimal("1")
TROUBLE_MS = 300_000


@dataclass(frozen=True, slots=True)
class Totals:
    """What a task has filled since it was created."""

    spot_base: Decimal = _ZERO
    spot_usdt: Decimal = _ZERO
    perp_base: Decimal = _ZERO
    perp_usdt: Decimal = _ZERO
    orders: Decimal = _ZERO

    @classmethod
    def of(cls, task: Any) -> "Totals":
        return cls(
            task.acc.gross_maker_filled_base, task.spot_notional,
            task.acc.gross_taker_filled_base, task.acc.taker_filled_notional_usdt,
            Decimal(task.successes),
        )

    def __sub__(self, other: "Totals") -> "Totals":
        return Totals(*(a - b for a, b in zip(astuple(self), astuple(other), strict=True)))

    def dump(self) -> list[str]:
        return [str(value) for value in astuple(self)]


def _price(value: Decimal) -> str:
    """Five significant digits, never in scientific notation."""
    return f"{value.quantize(Decimal(1).scaleb(value.adjusted() - 4)):f}"


def _progress(task: Any) -> str:
    if task.status == "completed":
        return "已到 OKX 的借币上限" if getattr(task, "loan_note", "") else "已抢满"
    if task.control == "run" or task.keep_running:
        return "继续抢"
    return "已停止" if task.control == "stop" else "⚠️ 已暂停，原因见面板"


def build_snipe_message(task: Any, caught: Totals) -> tuple[str, str]:
    title = f"🎯 抢到 {task.ccy} {caught.spot_usdt:,.2f}U"
    # A task can hold hundreds of thousands of refused orders. Walking them here would
    # stall the order loop, so read only the few the exchange accepted.
    accepted = [task.orders[order_id] for order_id in task._accepted_ids]
    last_fill = max((
        fill.ts_ms for order in accepted if order.request.side == OrderSide.SELL
        for fill in order.real_fills.values()), default=None)
    spot = caught.spot_usdt / caught.spot_base
    when = f"{_at(last_fill):%H:%M:%S} " if last_fill else ""
    lines = [f"{when}成交 {max(caught.orders, 1)} 笔订单"]
    gap = abs(task.acc.confirmed_net_exposure_base) * spot
    lines.append(
        "永续已全部对冲 ✅" if gap < MIN_CAUGHT_USDT else f"⚠️ 还有 {gap:,.2f}U 没对冲")
    if caught.perp_base > _ZERO:
        perp = caught.perp_usdt / caught.perp_base
        paired = min(caught.spot_base, caught.perp_base)
        side = "低" if perp <= spot else "高"
        lines += [
            f"现货均价 {_price(spot)}，永续均价 {_price(perp)}",
            f"开仓差价 {_money((spot - perp) * paired)}U"
            f"（永续比现货{side} {abs(perp / spot - 1) * 100:.2f}%，未扣手续费）",
        ]
    else:
        lines.append(f"现货均价 {_price(spot)}")
    if (apr := task.rates.get("net_apr_pct")) is not None:
        daily = caught.spot_usdt * Decimal(apr) / 36_500
        lines.append(
            f"{'⚠️ ' if daily < _ZERO else ''}按当前费率，这笔每天净 {_money(daily)}U"
            f"（年化 {Decimal(apr):+.1f}%）")
    if resting := getattr(task, "resting", None):
        coins = sum((order.unfilled for order in resting), _ZERO)
        lines.append(
            f"另有 {coins.normalize():,f} {task.ccy} 的额度已锁定（约 {task.resting_value:,.0f}U），"
            "限价单挂着卖，卖完再报一次")
    lines.append(
        f"任务累计 {task.spot_notional:,.0f} / {task.request.target_notional_usdt:,.0f}U，"
        f"{_progress(task)}")
    return title, "\n".join(lines)


def _standstill(task: Any, now: int) -> str:
    """Why the owner should know that the task does not run: "stopped", "stuck" or ""."""
    if task.halted:
        return "stopped"
    since = task.trouble_ts_ms
    return "stuck" if since is not None and now - since >= TROUBLE_MS else ""


def build_standstill_message(task: Any, kind: str) -> tuple[str, str]:
    progress = f"已抢 {task.spot_notional:,.0f} / {task.request.target_notional_usdt:,.0f}U"
    stopped = kind == "stopped"
    reason = f"原因：{(stopped and task.stop_reason) or task.error or '见面板'}"
    if stopped:
        advice = "处理后在面板点「核对并继续」。"
        missing = -task.acc.confirmed_net_exposure_base
        if missing > _ZERO and missing * task.spot_notional >= (
                MIN_CAUGHT_USDT * task.acc.gross_maker_filled_base):
            advice += (f"\n还有 {missing.normalize():,f} {task.ccy} 没对冲。点了会先核对持仓，再自动补上；"
                       "已经手动拉平的会认出来，不会买重。")
        return (f"⚠️ {task.ccy} 抢币已停下，不会自动继续", f"{reason}\n{progress}\n{advice}")
    return (f"⚠️ {task.ccy} 抢币中断超过 5 分钟",
            f"{reason}\n{progress}\n系统还在自动重试，恢复后会告诉你。")


async def run_snipe_push(
    *,
    push: PushCenter,
    tasks: Callable[[], Iterable[Any]],
    load_reported: Callable[[], Awaitable[dict[str, list[str]] | None]],
    save_reported: Callable[[dict[str, list[str]]], Awaitable[None]],
    clock: Callable[[], int] = now_ms,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Send each catch once. A restart neither repeats one nor loses one."""
    seen: dict[str, tuple[Totals, int]] = {}
    announced: set[str] = set()  # Tasks whose resting orders have been mentioned.
    told: dict[str, str] = {}  # Tasks reported as not running.

    async def report_standstill(task: Any, now: int, silent: bool) -> bool:
        kind = _standstill(task, now)
        before = told.get(task.task_id, "")
        if kind == before:
            return True
        if kind:
            message = build_standstill_message(task, kind)
        elif task.control == "run" and task.trouble_ts_ms is None:
            message = f"✅ {task.ccy} 抢币已恢复", "不用处理。"
        elif task.keep_running:
            return True  # Trying again just now.
        else:
            told.pop(task.task_id)  # The owner paused or stopped it, or it is complete.
            return True
        if not await push.report(*message, silent=silent):
            return False
        told[task.task_id] = kind
        return True

    async def save(done: dict[str, Totals]) -> None:
        await save_reported({task_id: totals.dump() for task_id, totals in done.items()})

    async def start() -> dict[str, Totals]:
        saved = await load_reported()
        if saved is not None:
            return {task_id: Totals(*map(Decimal, row)) for task_id, row in saved.items()}
        # First run: what was caught before this feature existed is old news.
        done = {task.task_id: Totals.of(task) for task in tasks()}
        await save(done)
        return done

    reported: dict[str, Totals] | None = None
    while reported is None:
        try:
            reported = await start()
        except Exception as exc:
            logger.warning("抢币推送记录读取失败，稍后重试：{}", type(exc).__name__)
            await sleep(RETRY_SEC)

    while True:
        await sleep(POLL_SEC)
        now, failed = clock(), False
        for task in list(tasks()):
            try:
                silent = _at(now).hour < QUIET_UNTIL_HOUR
                if not await report_standstill(task, now, silent):
                    failed = True
                    break
                totals = Totals.of(task)
                known = seen.get(task.task_id)
                if known is None or known[0] != totals:
                    known = seen[task.task_id] = (totals, now)
                caught = totals - reported.get(task.task_id, Totals())
                if caught.spot_usdt < MIN_CAUGHT_USDT or caught.spot_base <= _ZERO:
                    continue
                if now - known[1] < SETTLE_MS:
                    continue
                resting = bool(getattr(task, "resting", None))
                if resting and task.task_id in announced:
                    continue
                title, text = build_snipe_message(task, caught)
                if not await push.report(title, text, silent=silent):
                    failed = True
                    break
                reported[task.task_id] = totals
                (announced.add if resting else announced.discard)(task.task_id)
                await save(reported)
            except Exception as exc:
                # One unreadable task must not keep the others from being reported.
                failed = True
                logger.warning("{} 抢币成交推送出错，稍后重试：{}", task.ccy, type(exc).__name__)
        if failed:
            await sleep(RETRY_SEC)
