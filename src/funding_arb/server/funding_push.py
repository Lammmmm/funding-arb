"""One message per funding settlement: what every coin earned, and what the next one looks like.

Funding and borrow interest are read from the recorded bills, so the figures are what the
exchange actually booked. Only the outlook for the next settlement is an estimate.
"""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from loguru import logger

from funding_arb.core.types import now_ms
from funding_arb.monitor.push_center import PushCenter
from funding_arb.server.closed_positions import FUNDING, INTEREST

_ZERO = Decimal("0")
_BEIJING = timezone(timedelta(hours=8))
MIN_MS, HOUR_MS = 60_000, 3_600_000
DAY_MS = 24 * HOUR_MS
# No contract settles less often than this, so it bounds the interest of one settlement.
LONGEST_INTERVAL_MS = 8 * HOUR_MS
# Interest for the same hour is booked up to two minutes after the funding.
SETTLE_WAIT_MS, GIVE_UP_WAIT_MS = 150_000, 10 * MIN_MS
CATCH_UP_MS = 3 * HOUR_MS
QUIET_UNTIL_HOUR = 8


def _hour(ts: int) -> int:
    return ts // HOUR_MS * HOUR_MS


def _at(ts: int) -> datetime:
    return datetime.fromtimestamp(ts / 1000, _BEIJING)


def _money(value: Decimal) -> str:
    return f"{value:+,.2f}"


@dataclass(slots=True)
class CoinIncome:
    funding: Decimal = _ZERO
    interest: Decimal = _ZERO
    rate: Decimal | None = None  # share of the position received; negative means paid
    interest_missing: bool = False

    @property
    def net(self) -> Decimal:
        return self.funding + self.interest


@dataclass(slots=True)
class Settlement:
    ts: int
    coins: dict[str, CoinIncome] = field(default_factory=dict)
    day_label: str = "今天"
    day_funding: Decimal = _ZERO
    day_interest: Decimal = _ZERO

    @property
    def interest_missing(self) -> bool:
        return any(c.interest_missing for c in self.coins.values())


def _day_window(ts: int) -> tuple[str, int, int]:
    """The midnight settlement closes the books of the day that just ended."""
    now = _at(ts)
    midnight = ts - (now.hour * 60 + now.minute) * MIN_MS
    if midnight == ts:
        return "昨天", ts - DAY_MS, ts
    return "今天", midnight, ts + HOUR_MS


def window_start(ts: int) -> int:
    return min(_day_window(ts)[1], ts - LONGEST_INTERVAL_MS)


def summarize_settlement(
    ts: int, bills: dict[str, list[Any]], contract_values: dict[str, Decimal]
) -> Settlement:
    """`ts` is the full hour; `bills` holds each coin's bills since `window_start(ts)`."""
    label, day_from, day_to = _day_window(ts)
    out = Settlement(ts, day_label=label)
    for coin, rows in bills.items():
        funding = [b for b in rows if b.raw["type"] == FUNDING]
        interest = [b for b in rows if b.raw["type"] == INTEREST]
        out.day_funding += sum((b.usdt for b in funding if day_from <= b.ts < day_to), _ZERO)
        out.day_interest += sum((b.usdt for b in interest if day_from <= b.ts < day_to), _ZERO)

        booked = [b for b in funding if _hour(b.ts) == ts]
        if not booked:
            continue
        # Interest accrues hourly; this settlement answers for every hour since the last one.
        since = max(
            (_hour(b.ts) for b in funding if _hour(b.ts) < ts), default=ts - LONGEST_INTERVAL_MS)
        hours = {_hour(b.ts) for b in interest}
        item = CoinIncome(
            funding=sum((b.usdt for b in booked), _ZERO),
            interest=sum((b.usdt for b in interest if since < _hour(b.ts) <= ts), _ZERO),
            interest_missing=ts - HOUR_MS in hours and ts not in hours,
        )
        size = sum((
            abs(Decimal(str(b.raw.get("sz") or "0"))) * b.price
            * contract_values.get(str(b.raw.get("instId")), _ZERO) for b in booked), _ZERO)
        if size > _ZERO:
            item.rate = item.funding / size
        out.coins[coin] = item
    return out


def _outlook(pairs: list[Any], now: int) -> list[str]:
    """Expected result of the next settlement at the current rates, interest included."""
    expected: dict[int, dict[str, Decimal]] = {}
    for pair in pairs:
        ts = pair.next_funding_ts_ms
        if not ts or ts <= now or None in (pair.net_apr_pct, pair.arb_notional_usdt):
            continue
        hours = Decimal(str(pair.interval_hours or "8"))
        net = Decimal(pair.arb_notional_usdt) * Decimal(pair.net_apr_pct) * hours / 876_000
        expected.setdefault(ts, {})[pair.base_ccy] = net
    if not expected:
        return []
    ts = min(expected)
    coins = expected[ts]
    lines = [f"下次 {_at(ts):%H:%M}：{len(coins)} 个币，按当前费率预计净 {_money(sum(coins.values()))}U"]
    losing = sorted((net, coin) for coin, net in coins.items() if net <= Decimal("-0.01"))
    if losing:
        lines.append("⚠️ 下次可能倒贴：" + "、".join(f"{c} {_money(n)}" for n, c in losing))
    return lines


def build_funding_message(
    settlement: Settlement, portfolio: Any | None, now: int
) -> tuple[str, str]:
    coins = settlement.coins
    funding = sum((c.funding for c in coins.values()), _ZERO)
    interest = sum((c.interest for c in coins.values()), _ZERO)
    title = f"💰 {_at(settlement.ts):%H:%M} 资金费 {_money(funding)}U"
    lines = [f"借币利息 {_money(interest)}，净 {_money(funding + interest)}U"]
    if settlement.interest_missing:
        lines.append("（部分利息账单还没到，净额偏高）")
    for coin, item in sorted(coins.items(), key=lambda kv: -kv[1].net):
        rate = f"（{item.rate * 100:+.3f}%）" if item.rate is not None else ""
        lines += [
            "",
            f"{'🟢' if item.net >= 0 else '🔴'} {coin} 净 {_money(item.net)}",
            f"资金费 {_money(item.funding)}{rate}｜利息 {_money(item.interest)}",
        ]
    lines.append("")
    pairs = portfolio.pairs if portfolio is not None else []
    idle = [p.base_ccy for p in pairs if p.base_ccy.upper() not in coins]
    if idle:
        lines.append(f"本次没有资金费：{'、'.join(idle)}")
    lines += _outlook(pairs, now)
    lines.append(
        f"{settlement.day_label}累计净 {_money(settlement.day_funding + settlement.day_interest)}U"
        f"（资金费 {_money(settlement.day_funding)}，利息 {_money(settlement.day_interest)}，不含手续费）")
    ratio = portfolio.account_health.margin_ratio if portfolio is not None else None
    if ratio is not None:
        lines.append(f"保证金率 {Decimal(ratio) * 100:.0f}%")
    return title, "\n".join(lines)


async def run_funding_push(
    *,
    push: PushCenter,
    ledger: Any,
    portfolio: Callable[[], Any | None],
    load_last: Callable[[], Awaitable[int | None]],
    save_last: Callable[[int], Awaitable[None]],
    clock: Callable[[], int] = now_ms,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> None:
    """Send each settlement once. A restart neither repeats one nor loses a recent one."""
    done: int | None = None
    while True:
        await sleep(30)
        try:
            if done is None:
                done = await load_last() or 0
            now = clock()
            ts = max(done + HOUR_MS, _hour(now - CATCH_UP_MS))
            if ts > now or (ledger.synced_ts or 0) < ts + SETTLE_WAIT_MS:
                continue
            bills, values = await ledger.recent(window_start(ts))
            settlement = summarize_settlement(ts, bills, values)
            if now < ts + GIVE_UP_WAIT_MS and (
                not settlement.coins or settlement.interest_missing
            ):
                continue
            if not settlement.coins:
                done = ts
                continue
            title, text = build_funding_message(settlement, portfolio(), now)
            silent = _at(now).hour < QUIET_UNTIL_HOUR
            if not await push.report(title, text, silent=silent):
                await sleep(270)
                continue
            done = ts
            await save_last(ts)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("资金费推送失败，稍后重试：{}", type(exc).__name__)
            await sleep(270)
