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

Two signs made the estimate useless, and such entries get no more than B:

* The borrow rate has just dropped well below its past day. That looks cheap, but funding
  usually leaves with it, and at times borrow is back within the hour. On 2027-01-01 ENJ
  was graded S at 64% borrow after a day at 305%, and stood at 257% in the next hour.
* The perpetual trades too little.

The estimate was fixed on 116 coins and the two limits on all of them. On 44 coins that
played no part in the estimate, entries the limits hold back won 9% (drop) and 0% (thin).

Public data cannot show that quota tends to be released when a rate is already fading. Of
the live account's catches up to 2027-01-01 that these rules put above B, 4 of 15 made
money by their real closes, against about 70% in the study. Results did not rise with the
grade either, so a catch gets no more than A.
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
# costs with quota at hand.
GRADES = (
    ("SSS", Decimal("300"), 91), ("SS", Decimal("130"), 74), ("S", Decimal("40"), 73),
    ("A", ZERO, 55), ("B", Decimal("-20"), 19), ("C", Decimal("-Infinity"), 5),
)
FLOOR = {name: floor for name, floor, _ in GRADES}
# The same when filled 25 bps worse, as catches are. A stands for everything above B.
CATCH_WON = {"A": 71, "B": 24, "C": 4}
CATCH_TOP_GRADE = "A"
LIVE_CATCHES = "实盘到 2027-01-01 抢到的 15 笔只有 4 笔赚"
# Latest borrow rate against the median of the past day.
BORROW_DROP = Decimal("0.6")
THIN_VOLUME_USDT = Decimal("3000000")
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
    volume_usdt: Decimal, borrow_apr_pct: Decimal = ZERO,
    usual_borrow_apr_pct: Decimal | None = None,
) -> ScanRating | None:
    """None when a figure the grade rests on is missing. ``premium_bps`` is perp over spot.

    ``usual_borrow_apr_pct`` is the median borrow rate of the past day.
    """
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
    if reverse and profit >= FLOOR["A"]:
        if volume_usdt < THIN_VOLUME_USDT:
            profit = FLOOR["B"]
            notes.append(f"合约一天只成交 {volume_usdt / 10000:.0f} 万 U，太少：历史上这种只有约三成能赚。最高评到 B，按 -20 U 算")
        elif usual_borrow_apr_pct is None:
            return None  # the low rate may be an hour old
        elif borrow_apr_pct < usual_borrow_apr_pct * BORROW_DROP:
            profit = FLOOR["B"]
            notes.append(f"借币利率刚从平时的 {usual_borrow_apr_pct:.0f}% 跌到 {borrow_apr_pct:.0f}%："
                         "历史上这种只有约四分之一能赚，资金费多半跟着退，借币也可能马上涨回去。最高评到 B，按 -20 U 算")
    names = [g[0] for g in GRADES]
    place = next(i for i, g in enumerate(GRADES) if profit >= g[1])
    if catch:
        if place < names.index(CATCH_TOP_GRADE):
            place, profit = names.index(CATCH_TOP_GRADE), FLOOR["S"]
            notes.append(f"靠抢的估算最多按 {profit:+.0f} U 算")
        grade = names[place]
        head = f"{grade} 级：额度要抢。按公开行情回测，同类约 {CATCH_WON[grade]}% 扣完成本后赚钱"
        if grade == CATCH_TOP_GRADE:
            head += f"，但{LIVE_CATCHES}，所以靠抢的最高评到 {CATCH_TOP_GRADE}"
    elif reverse:
        grade, _, won = GRADES[place]
        head = f"{grade} 级：按公开行情回测，同类反套约 {won}% 扣完成本后赚钱"
    else:
        grade = names[max(place, names.index(POSITIVE_TOP_GRADE))]
        head = f"{grade} 级：按公开行情回测，正套只有约 18% 扣完成本后赚钱，最高评到 {POSITIVE_TOP_GRADE}"
    return ScanRating(grade, profit, (head, "以下按每 1 万 U 做完一笔估算", *notes))
