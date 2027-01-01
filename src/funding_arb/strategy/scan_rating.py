"""Grade a new entry from C to SSS by what comparable entries went on to earn.

The ranking answers "which rate is highest". The grade answers "would opening it now have
paid, after fees". Both start from the same whole-trade estimate (``trade_outlook``). Four
corrections came out of 90 days of hourly OKX history, entering every 4 hours and closing
by the 0.35% exit rule within 14 days:

* Funding that kept its sign for three days lasts longer than the estimate says.
* When funding has only just spiked, the past day does not cover borrow yet and drags the
  estimate down. With a wide gap between spot and perpetual such entries still paid about
  as often as grade A. With a narrow gap they nearly always lost.
* A reverse trade whose latest rate does not cover its borrow cost starts out losing.
* When quota has to be caught, the gap has narrowed by the time the order fills.

The rule was fixed on 116 coins. On 44 others, downloaded afterwards, the share of winning
entries still rose with every grade: 7, 29, 58, 61, 71 and 92%. Regressions on a dozen
features ranked unseen coins no better.

Public data cannot show that quota tends to be released when a rate is already fading. Of
22 catches on the live account up to 2027-01-01, 1 of 4 graded C made money, 8 of 11 graded
A or S did, but only 2 of 7 graded SS or SSS.
"""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.core.types import FundingHistoryPoint
from funding_arb.strategy.scan_ranking import ExpectedReturn, ZERO, trade_outlook

DAY_MS = 24 * 3600 * 1000
STEADY_MS = 3 * DAY_MS
STEADY_BONUS_BPS = Decimal("15")
# In 21 catches on the live account (14 coins) the public gap was wider than the gap that
# was filled by a median of 27 bps.
CATCH_GAP_LOSS_BPS = Decimal("25")
SPIKE_NET_APR_PCT = Decimal("70")
SPIKE_GAP_BPS = Decimal("40")
SPIKE_PROFIT_BPS = Decimal("20")
UNCOVERED_PROFIT_BPS = Decimal("-25")
# Wider quotes are broken or halted markets. The study left them out.
MAX_GAP_BPS = Decimal("200")
# Lowest estimate for each grade, and the percentage of past entries that made money after
# costs: with quota at hand, and when filled 25 bps worse as catches are.
GRADES = (
    ("SSS", Decimal("300"), 91, 90), ("SS", Decimal("130"), 73, 69), ("S", Decimal("40"), 64, 54),
    ("A", ZERO, 43, 50), ("B", Decimal("-20"), 18, 22), ("C", Decimal("-Infinity"), 5, 4),
)
LIVE_CATCHES_NOTE = "注意：实盘至 2027-01-01 抢到的 7 笔 SS/SSS 只有 2 笔赚，额度放出时费率往往已在回落"
# Positive trades: 18% of entries paid and no group of them did so reliably.
POSITIVE_TOP_GRADE = "B"


@dataclass(frozen=True, slots=True)
class SettledFunding:
    """What longs actually paid lately. Negative when shorts paid."""

    day_apr_pct: Decimal
    same_sign_ms: int  # age of the oldest settlement since the sign last changed


@dataclass(frozen=True, slots=True)
class ScanRating:
    grade: str
    profit_bps: Decimal
    notes: tuple[str, ...]


def settled_funding(points: list[FundingHistoryPoint], now: int) -> SettledFunding | None:
    if not points:
        return None
    newest_first = sorted(points, key=lambda p: p.funding_ts_ms, reverse=True)
    # Count back from the newest settlement, not from now. Between a settlement and its
    # publication a plain 24h window holds two 8-hour periods instead of three.
    start = newest_first[0].funding_ts_ms - DAY_MS
    day = sum((p.realized_rate for p in newest_first if p.funding_ts_ms > start), ZERO)
    sign, since = newest_first[0].realized_rate, now
    for point in newest_first:
        if point.realized_rate * sign <= ZERO:
            break
        since = point.funding_ts_ms
    return SettledFunding(day * 365 * 100, now - since)


def rate_entry(
    expected: ExpectedReturn | None, settled: SettledFunding | None, *, reverse: bool,
    latest_net_apr_pct: Decimal, premium_bps: Decimal | None, quota_ready: bool,
) -> ScanRating | None:
    """None when a figure the grade rests on is missing. ``premium_bps`` is perp over spot."""
    if expected is None or premium_bps is None or not premium_bps.is_finite():
        return None
    # The scan skips the 24h record where it cannot matter: these are the lowest grade anyway.
    if settled is None and latest_net_apr_pct > ZERO and expected.rate_note != "default":
        return None
    gap = min(-premium_bps if reverse else premium_bps, MAX_GAP_BPS)
    catch = reverse and not quota_ready
    if catch:
        gap -= CATCH_GAP_LOSS_BPS
    outlook = trade_outlook(expected, reverse=reverse, premium_bps=-gap if reverse else gap)
    profit = outlook.profit_bps
    notes = [f"资金费：预计 {outlook.carry_bps:+.0f} U（按最近一期与过去 24 小时较低的费率，已扣借币）"]
    if reverse:
        notes.append(f"差价：{'扣掉抢币时的收窄后，' if catch else ''}现货比合约"
                     f"{'贵' if gap >= ZERO else '便宜'} {abs(gap):.0f} bp，预计 {outlook.basis_bps:+.0f} U")
    notes.append(f"一进一出的手续费和滑点：-{outlook.cost_bps:.0f} U")
    if (reverse and settled is not None and settled.day_apr_pct < ZERO
            and settled.same_sign_ms >= STEADY_MS):
        profit += STEADY_BONUS_BPS
        notes.append(f"资金费已连续 3 天以上同方向：{STEADY_BONUS_BPS:+.0f} U")
    if reverse and expected.net_bps < ZERO < latest_net_apr_pct:
        if latest_net_apr_pct >= SPIKE_NET_APR_PCT and gap >= SPIKE_GAP_BPS:
            profit = max(profit, SPIKE_PROFIT_BPS)
            notes.append("费率刚爆发且差价大：历史上约一半能赚，按 A 级算")
        else:
            notes.append("费率刚升上来，过去 24 小时还不够付借币")
    if latest_net_apr_pct <= ZERO:
        profit = min(profit, UNCOVERED_PROFIT_BPS)
        notes.append("最近一期费率已不够付借币")
    names = [g[0] for g in GRADES]
    place = next(i for i, g in enumerate(GRADES) if profit >= g[1])
    if reverse:
        grade, _, ready_won, catch_won = GRADES[place]
        head = f"{grade} 级：按公开行情回测，同类反套约 {catch_won if catch else ready_won}% 扣完成本后赚钱"
        if catch and grade in ("SS", "SSS"):
            notes.append(LIVE_CATCHES_NOTE)
    else:
        grade = names[max(place, names.index(POSITIVE_TOP_GRADE))]
        head = f"{grade} 级：按公开行情回测，正套只有约 18% 扣完成本后赚钱，最高评到 {POSITIVE_TOP_GRADE}"
    return ScanRating(grade, profit, (head, "以下按每 1 万 U 做完一笔估算", *notes))
