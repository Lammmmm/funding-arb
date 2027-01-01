"""A grade tells whether opening now would have paid after fees, not how high the rate is."""
from decimal import Decimal as D

import pytest

from funding_arb.core.types import FundingHistoryPoint
from funding_arb.strategy.scan_ranking import expected_return
from funding_arb.strategy.scan_rating import GRADES, SettledFunding, rate_entry, settled_funding

HOUR = 3600 * 1000
NOW = 1_800_000_000_000


def grade(latest, day, borrow, gap, *, reverse=True, hours=24, ready=True):
    """Rates are annualised percent in the trade's own direction, the gap its favourable bps."""
    sign = -1 if reverse else 1
    expected = expected_return(D(latest), D(borrow), reverse=reverse, spot_fee_bps=D("5.6"),
                               swap_fee_bps=D(5), day_funding_apr_pct=D(day))
    return rate_entry(expected, SettledFunding(sign * D(day), hours * HOUR), reverse=reverse,
                      latest_net_apr_pct=D(latest) - (D(borrow) if reverse else 0),
                      premium_bps=sign * D(gap), quota_ready=ready)


def test_grades_rise_with_the_rate_left_after_borrow_and_with_the_gap():
    by_rate = [grade(r, r, 100, 10).grade for r in (101, 125, 160, 250, 350, 600)]
    assert by_rate == ["C", "B", "A", "S", "SS", "SSS"]
    by_gap = [grade(60, 60, 20, g).profit_bps for g in (0, 20, 60, 120)]
    assert by_gap == sorted(by_gap) and by_gap[-1] - by_gap[0] == 72
    for won in (2, 3):
        assert [g[won] for g in GRADES] == sorted((g[won] for g in GRADES), reverse=True)


def test_a_high_rate_with_borrow_just_as_high_is_not_a_good_entry():
    assert grade(320, 320, 300, 15).grade == "B"
    lost = grade(280, 900, 300, 150)  # the latest settlement no longer pays for the loan
    assert lost.grade == "C" and "不够付借币" in lost.notes[-1]


def test_three_days_of_the_same_sign_raise_the_estimate():
    short, steady = (grade(60, 60, 20, 30, hours=h) for h in (71, 72))
    assert steady.profit_bps - short.profit_bps == 15
    assert any("连续 3 天" in n for n in steady.notes) and not any("连续 3 天" in n for n in short.notes)


def test_a_fresh_spike_counts_only_with_a_wide_gap():
    assert grade(400, 20, 100, 60).grade == "A"
    assert grade(400, 20, 100, 30).grade == "C"
    assert grade(150, 20, 100, 60).grade == "C"  # 50 points over borrow is not a spike


def test_quota_that_must_be_caught_fills_at_a_narrower_gap():
    ready, catch = (grade(400, 400, 100, 60, ready=r) for r in (True, False))
    assert ready.profit_bps - catch.profit_bps == 15  # 25 bps, of which 0.6 would have converged
    assert any("贵 35 bp" in n for n in catch.notes)
    assert grade(400, 20, 100, 60, ready=False).grade == "C"  # no longer a wide gap
    # High grades have not held up on real catches, and the page has to say so.
    warned = [any("实盘" in n for n in grade(r, r, 100, 60, ready=q).notes)
              for r, q in ((600, False), (600, True), (160, False))]
    assert warned == [True, False, False]


def test_positive_trades_never_rate_above_what_their_history_supports():
    assert grade(11, 11, 0, 20, reverse=False).grade == "C"
    top = grade(900, 900, 0, 20, reverse=False, ready=False)
    assert top.grade == "B" and top.profit_bps > 100 and "18%" in top.notes[0]


def test_the_past_day_is_not_needed_where_it_cannot_change_the_grade():
    for latest, borrow, reverse in ((10, 0, False), (40, 60, True)):  # resting rate; loan not covered
        expected = expected_return(D(latest), D(borrow), reverse=reverse, spot_fee_bps=D("5.6"), swap_fee_bps=D(5))
        got = rate_entry(expected, None, reverse=reverse, latest_net_apr_pct=D(latest - borrow),
                         premium_bps=D(-150), quota_ready=True)
        assert got.grade == "C"  # not even the wide gap of the second one helps


@pytest.mark.parametrize("missing", ["settled", "premium", "borrow"])
def test_missing_figures_leave_the_coin_ungraded(missing):
    expected = expected_return(D(300), D(0 if missing == "borrow" else 50), reverse=True,
                               spot_fee_bps=D(5), swap_fee_bps=D(5), day_funding_apr_pct=D(300))
    assert rate_entry(expected, None if missing == "settled" else SettledFunding(D(-300), 0), reverse=True,
                      latest_net_apr_pct=D(250), premium_bps=None if missing == "premium" else D(-30),
                      quota_ready=True) is None


def point(hours_ago, rate):
    return FundingHistoryPoint("X-USDT-SWAP", D(rate), D(rate), NOW - hours_ago * HOUR)


def test_settled_funding_sums_one_day_and_dates_the_last_change_of_sign():
    eight = [point(h, "-.001") for h in range(2, 82, 8)]
    got = settled_funding(eight, NOW)
    assert got.day_apr_pct == D("-109.5") and got.same_sign_ms == 74 * HOUR
    flipped = settled_funding([*eight[:4], point(34, ".0001"), *eight[5:]], NOW)
    assert flipped.day_apr_pct == D("-109.5") and flipped.same_sign_ms == 26 * HOUR
    hourly = settled_funding([point(h, ".0001") for h in range(81)], NOW)
    assert hourly.day_apr_pct == D("87.6") and hourly.same_sign_ms == 80 * HOUR
    assert settled_funding([], NOW) is None
    assert settled_funding([point(1, "0"), point(9, "-.001")], NOW).same_sign_ms == 0
