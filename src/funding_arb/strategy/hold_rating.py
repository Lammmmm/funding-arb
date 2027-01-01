"""Is a coin that is already held worth keeping? The scan's grade, read for its holder.

The scan grades a new entry. In 90 days of OKX data (160 coins) the same letter also sorted
positions that were already open: STAYED_BETTER is how often keeping one for another three
days beat closing it at once. Closing costs the same sooner or later, so it cancels out.

C alone is no reason to close: 55% of them were gone within 4 hours. Over 53 coins of 10,000 U
each, all costs in and reopening allowed, closing at the first C made 12,799 U and closing at
0.35% lost 14,720 U. Closing once C had lasted 12 hours made 15,833 U, with money tied up for
39% of the time, and anything from 4 to 24 hours did about as well. Most of the profit comes
from a few coins, so that is "as good as the 0.35% rule", not better. Hence ``grade_runs``.

The basis moves that moment, see ``exit_advice``. In the same replay the two rules together
made 16,475 U against 15,833 U. Waiting while the basis is worse than at entry brought all of
it, and mostly in two coins (ZIL, GMT). Taking a basis profit early cost nothing (-35 U) and
freed 8% of the holding time, but only once the grade had been low for hours: at the first
B or C it cost 806 U, and at any grade 6,718 U, because good funding was given away.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Literal

from funding_arb.core.types import FundingHistoryPoint
from funding_arb.strategy.scan_ranking import expected_return
from funding_arb.strategy.scan_rating import (
    THIN_VOLUME_USDT, ScanRating, SettledFunding, rate_entry, settled_funding,
)

HOUR_MS = 3600 * 1000
LOW = "C"
DULL = ("C", "B")  # mediocre: worth leaving for a basis profit, not on its own
CLOSE_HOURS = 12  # leave once C has lasted this long
WAIT_BPS = Decimal(20)  # unless leaving now costs this much basis against the entry,
WAIT_HOURS = 48  # for this much longer at most
TAKE_BPS = Decimal(30)  # a basis profit worth leaving early for, once the grade has been
TAKE_LOW_HOURS = 6  # C for this long
TAKE_DULL_HOURS = 12  # or no better than B for this long
RUN_HOURS = CLOSE_HOURS + WAIT_HOURS  # how far back a run is followed
# What grade_runs needs: the hours it follows, and before them three days of one sign plus an
# 8-hour period that may be published late.
SETTLEMENT_HOURS = RUN_HOURS + 72 + 9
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
        notes.append("刚变成 C 不用急着平，一半以上 4 小时内就恢复")
    if rated.grade in DULL:
        notes.append(f"什么时候平：C 连续 {CLOSE_HOURS} 小时以上。这时基差比开仓时亏 {WAIT_BPS / 100:.2f}% "
                     f"以上就先等，最多再等 {WAIT_HOURS} 小时。基差已经赚 {TAKE_BPS / 100:.2f}% 以上时，"
                     f"C 满 {TAKE_LOW_HOURS} 小时，或 B、C 合计连续满 {TAKE_DULL_HOURS} 小时，就可以提前平")
    # The first two lines of an entry say how new positions of this grade did.
    return replace(rated, notes=(*notes, "级别按现在新开 1 万 U 估算，依据如下", *rated.notes[2:]))


@dataclass(frozen=True, slots=True)
class GradeRuns:
    """Full hours since which the grade has been C, and no better than B. None: it is not."""

    low: int | None = None
    dull: int | None = None


def grade_runs(
    settlements: Sequence[FundingHistoryPoint], borrow_apr_pct: Mapping[int, Decimal],
    premium_bps: Mapping[int, Decimal], fees_bps: tuple[Decimal, Decimal], now: int,
) -> GradeRuns:
    """How long the grade has been low at every full hour up to the last one.

    Borrow rates and premiums are given by full hour. Funding is what had been settled by
    then, as in the study, so a forecast that has not been settled yet does not count.
    """
    known = borrow_apr_pct.keys() & premium_bps.keys()
    hour = now - now % HOUR_MS
    if hour not in known:
        hour -= HOUR_MS  # this hour is not published yet
    oldest = hour - RUN_HOURS * HOUR_MS
    points = sorted(settlements, key=lambda p: p.funding_ts_ms)
    low = dull = None
    still_low = True
    while hour >= oldest and hour in known:
        past = [p for p in points if p.funding_ts_ms <= hour]
        if len(past) < 2:
            break
        gap = past[-1].funding_ts_ms - past[-2].funding_ts_ms
        funding = -past[-1].realized_rate * 365 * 24 * HOUR_MS * 100 / gap
        # Only the estimated profit counts here, as in the study. Thin volume and a loan that
        # just got cheap hold a good estimate down to B, and neither is a reason to leave.
        rated = _rate(funding, borrow_apr_pct[hour], premium_bps[hour],
                      settled_funding(past, hour), fees_bps,
                      volume_usdt=THIN_VOLUME_USDT, usual_borrow_apr_pct=None)
        if rated is None or rated.grade not in DULL:
            break
        still_low = still_low and rated.grade == LOW
        if still_low:
            low = hour
        dull = hour
        hour -= HOUR_MS
    return GradeRuns(low, dull)


@dataclass(frozen=True, slots=True)
class ExitAdvice:
    action: Literal["take", "wait", "close"]
    note: str


def exit_advice(
    grade: str, runs: GradeRuns, now: int, *, gain_bps: Decimal | None,
    recent_gain_bps: Decimal | None,
) -> ExitAdvice | None:
    """What the grade and the basis together say about leaving. None: nothing, so stay.

    ``gain_bps`` is what the basis has earned since the entry, before the cost of closing.
    ``recent_gain_bps`` is the same at the median basis of the last three full hours: taking
    the profit of a single moment did worse in the replay than not taking any.
    """
    if grade not in DULL:
        return None
    low, dull = [-1 if since is None else (now - since) // HOUR_MS for since in (runs.low, runs.dull)]
    basis = "" if gain_bps is None else (
        f"基差比开仓时{'赚' if gain_bps >= 0 else '亏'} {abs(gain_bps) / 100:.2f}%")
    if (gain_bps is not None and recent_gain_bps is not None
            and min(gain_bps, recent_gain_bps) >= TAKE_BPS
            and (low >= TAKE_LOW_HOURS or dull >= TAKE_DULL_HOURS)):
        why = f"C 已连续 {low} 小时" if low >= TAKE_LOW_HOURS else f"B、C 合计已连续 {dull} 小时"
        return ExitAdvice("take", f"可以提前平：{basis}（未扣平仓成本），{why}")
    if grade != LOW or low < CLOSE_HOURS:
        return None
    if gain_bps is not None and gain_bps <= -WAIT_BPS and low < RUN_HOURS:
        return ExitAdvice("wait", f"先不平：C 已连续 {low} 小时，但{basis}。等它回到亏 "
                                  f"{WAIT_BPS / 100:.2f}% 以内再平，最晚等到 C 满 {RUN_HOURS} 小时")
    more = "" if low < RUN_HOURS else "以上"
    return ExitAdvice("close", f"可以平：C 已连续 {low} 小时{more}，{basis or '开仓基差未核实，没有算进去'}")
