"""One short morning message: what was earned, is it safe, does the owner have to decide anything."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from loguru import logger

from funding_arb.monitor.push_center import PushCenter

_BEIJING = timezone(timedelta(hours=8))
# Below this a flipped rate is not worth anyone's attention.
MIN_DAILY_LOSS_USDT = Decimal("1")
GIVE_UP_HOURS = 3


def _dec(raw: Any) -> Decimal | None:
    return Decimal(str(raw)) if raw not in (None, "") else None


def build_daily_brief(report: dict[str, Any]) -> tuple[str, str]:
    day = report["report_date"][5:]
    net = _dec(report["net_profit_usd"])
    if net is None:
        title = f"📊 {day} 收益未取全"
    else:
        title = f"📊 {day} 净{'赚' if net >= 0 else '亏'} {abs(net):,.1f}U"

    status = [report["safety_label"]]
    ratio, equity = _dec(report["margin_ratio"]), _dec(report["account_equity_usd"])
    if ratio is not None:
        status.append(f"保证金率 {ratio * 100:.0f}%")
    if equity is not None:
        status.append(f"权益 {equity:,.0f}U")
    lines = ["｜".join(status)]
    if report["safety_level"] not in {"safe", "normal"} and report["risk_reasons"]:
        lines.append(f"⚠️ {report['risk_reasons'][0]}")

    losing = []
    for pos in report["positions"]:
        apr, notional = _dec(pos["net_apr_pct"]), _dec(pos["arb_notional_usdt"])
        if apr is None or notional is None:
            continue
        daily = notional * apr / 36500
        if daily <= -MIN_DAILY_LOSS_USDT:
            losing.append((daily, pos["base_ccy"]))
    lines.append("")
    if losing:
        lines.append("要不要平掉（按当前费率在亏）：")
        lines.extend(f"• {ccy} 每天约 -{abs(daily):.1f}U" for daily, ccy in sorted(losing))
    else:
        lines.append("今天不用操作。")
    return title, "\n".join(lines)


async def run_daily_brief(
    *,
    push: PushCenter,
    collect: Callable[[], Awaitable[dict[str, Any]]],
    load_last: Callable[[], Awaitable[str | None]],
    save_last: Callable[[str], Awaitable[None]],
    hour: int,
    clock: Callable[[], datetime] = lambda: datetime.now(_BEIJING),
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Send once per Beijing day. A restart neither repeats today's brief nor loses it."""
    while True:
        await sleep(60)
        now = clock()
        if not hour <= now.hour < hour + GIVE_UP_HOURS:
            continue
        today = now.date().isoformat()
        try:
            if await load_last() == today:
                continue
            report = await collect()
            last_chance = now.hour == hour + GIVE_UP_HOURS - 1
            if report["net_profit_usd"] is None and not last_chance:
                await sleep(600)
                continue
            if await push.report(*build_daily_brief(report)):
                await save_last(today)
            else:
                await sleep(300)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("日报生成失败，稍后重试：{}", type(exc).__name__)
            await sleep(300)
