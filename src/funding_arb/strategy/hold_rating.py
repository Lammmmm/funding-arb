"""Is a coin that is already held worth keeping? The scan's grade, read for its holder.

The scan grades a new entry. In 90 days of OKX data (160 coins) the same letter also sorted
positions that were already open: STAYED_BETTER is how often keeping one for another three
days beat closing it at once. Closing costs the same sooner or later, so it cancels out.

C alone is no reason to close: 55% of them were gone within 4 hours. Over 53 coins of 10,000 U
each, all costs in and reopening allowed, closing at the first C made 12,799 U and closing at
0.35% lost 14,720 U. Closing once C had lasted 12 hours made 15,833 U, with money tied up for
39% of the time, and anything from 4 to 24 hours did about as well. Most of the profit comes
from a few coins, so that is "as good as the 0.35% rule", not better. Hence ``low_since``.
"""

from collections.abc import Mapping, Sequence
from dataclasses import replace
from decimal import Decimal

from funding_arb.core.types import FundingHistoryPoint
from funding_arb.strategy.scan_ranking import expected_return
from funding_arb.strategy.scan_rating import (
    THIN_VOLUME_USDT, ScanRating, SettledFunding, rate_entry, settled_funding,
)

HOUR_MS = 3600 * 1000
LOW = "C"
LOW_HOURS = 24  # how far back a run of C is followed
# What low_since needs: a day to look back over, and before it three days of one sign plus an
# 8-hour period that may be published late.
SETTLEMENT_HOURS = LOW_HOURS + 72 + 9
STAYED_BETTER = {"C": 35, "B": 59, "A": 75, "S": 81, "SS": 85, "SSS": 95}


def _rate(
    funding_apr_pct: Decimal, borrow_apr_pct: Decimal, premium_bps: Decimal,
    settled: SettledFunding | None, fees_bps: tuple[Decimal, Decimal], *,
    volume_usdt: Decimal, usual_borrow_apr_pct: Decimal | None,
) -> ScanRating | None:
    expected = expected_return(
        funding_apr_pct, borrow_apr_pct, reverse=True,
        spot_fee_bps=fees_bps[0], swap_fee_bps=fees_bps[1],
        day_funding_apr_pct=-settled.day_apr_pct if settled else None,
    )
    # The loan is already there, so nothing is taken off for quota that has to be caught.
    return rate_entry(
        expected, settled, reverse=True, latest_net_apr_pct=funding_apr_pct - borrow_apr_pct,
        premium_bps=premium_bps, quota_ready=True, volume_usdt=volume_usdt,
        borrow_apr_pct=borrow_apr_pct, usual_borrow_apr_pct=usual_borrow_apr_pct,
    )


def rate_holding(
    funding_apr_pct: Decimal, borrow_apr_pct: Decimal, premium_bps: Decimal,
    settled: SettledFunding | None, fees_bps: tuple[Decimal, Decimal], *,
    volume_usdt: Decimal, usual_borrow_apr_pct: Decimal | None,
) -> ScanRating | None:
    """Grade a reverse position. Funding is what it receives, premium is perp over spot."""
    rated = _rate(funding_apr_pct, borrow_apr_pct, premium_bps, settled, fees_bps,
                  volume_usdt=volume_usdt, usual_borrow_apr_pct=usual_borrow_apr_pct)
    if rated is None:
        return None
    notes = [f"{rated.grade} 级：按公开行情回测，同级的持仓再拿 3 天，约 {STAYED_BETTER[rated.grade]}% "
             "比马上平掉好。平仓成本早晚都要付，没有算进去"]
    if rated.grade == LOW:
        notes.append("刚变成 C 不用急着平，一半以上 4 小时内就恢复。连续 12 小时以上再平，"
                     "回测收益和亏满 0.35% 自动平仓差不多，资金占用少一半以上")
    # The first two lines of an entry say how new positions of this grade did.
    return replace(rated, notes=(*notes, "级别按现在新开 1 万 U 估算，依据如下", *rated.notes[2:]))


def low_since(
    settlements: Sequence[FundingHistoryPoint], borrow_apr_pct: Mapping[int, Decimal],
    premium_bps: Mapping[int, Decimal], fees_bps: tuple[Decimal, Decimal], now: int,
) -> int | None:
    """Since when has the grade been C at every full hour? None if it was not at the last one.

    Borrow rates and premiums are given by full hour. Funding is what had been settled by
    then, as in the study, so a forecast that has not been settled yet does not count.
    """
    known = borrow_apr_pct.keys() & premium_bps.keys()
    hour = now - now % HOUR_MS
    if hour not in known:
        hour -= HOUR_MS  # this hour is not published yet
    oldest = hour - LOW_HOURS * HOUR_MS
    points = sorted(settlements, key=lambda p: p.funding_ts_ms)
    since = None
    while hour >= oldest and hour in known:
        past = [p for p in points if p.funding_ts_ms <= hour]
        if len(past) < 2:
            break
        gap = past[-1].funding_ts_ms - past[-2].funding_ts_ms
        funding = -past[-1].realized_rate * 365 * 24 * HOUR_MS * 100 / gap
        # Volume and the usual borrow rate only ever hold a grade down to B.
        rated = _rate(funding, borrow_apr_pct[hour], premium_bps[hour],
                      settled_funding(past, hour), fees_bps,
                      volume_usdt=THIN_VOLUME_USDT, usual_borrow_apr_pct=None)
        if rated is None or rated.grade != LOW:
            break
        since = hour
        hour -= HOUR_MS
    return since
