"""A grade tells whether opening now would have paid after fees, not how high the rate is."""
from decimal import Decimal as D

import pytest

from funding_arb.core.types import FundingHistoryPoint
from funding_arb.strategy.scan_ranking import expected_return
from funding_arb.strategy.scan_rating import (
    GRADES, PUBLISH_SEC, SettledFunding, rate_entry, settled_funding,
)

HOUR = 3600 * 1000
NOW = 1_800_000_000_000


def grade(latest, day, borrow, gap, *, reverse=True, hours=24, ready=True, usual="same", volume=10_000_000):
    """Rates are annualised percent in the trade's own direction, the gap its favourable bps."""
    usual = borrow if usual == "same" else usual
    sign = -1 if reverse else 1
    expected = expected_return(D(latest), D(borrow), reverse=reverse, spot_fee_bps=D("5.6"),
                               swap_fee_bps=D(5), day_funding_apr_pct=D(day))
    return rate_entry(expected, SettledFunding(sign * D(day), hours * HOUR), reverse=reverse,
                      latest_net_apr_pct=D(latest) - (D(borrow) if reverse else 0),
                      premium_bps=sign * D(gap), quota_ready=ready, volume_usdt=D(volume),
                      borrow_apr_pct=D(borrow), usual_borrow_apr_pct=None if usual is None else D(usual))


def test_grades_rise_with_the_rate_left_after_borrow_and_with_the_gap():
    by_rate = [grade(r, r, 100, 10).grade for r in (101, 125, 160, 250, 350, 600)]
    assert by_rate == ["C", "B", "A", "S", "SS", "SSS"]
    by_gap = [grade(60, 60, 20, g).profit_bps for g in (0, 20, 60, 120)]
    assert by_gap == sorted(by_gap) and by_gap[-1] - by_gap[0] == 72
    assert [g[2] for g in GRADES] == sorted((g[2] for g in GRADES), reverse=True)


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


def test_a_spike_says_at_which_gap_its_grade_turns():
    # AVNT, 2027-01-02: 79 bp and an A at 12:02, 51 bp and a C one minute later.
    avnt = dict(latest="434.9", day="-1.1", borrow=68, usual="1.6", ready=False)
    top, low = (grade(**avnt, gap=g) for g in (79, 51))
    assert (top.grade, top.turns_to, top.turns_at_bps) == ("A", "C", 65)
    assert (low.grade, low.turns_to, low.turns_at_bps) == ("C", "A", 65)
    assert top.notes[-1] == "差价低于 65 bp（扣收窄前）就变 C"
    assert low.notes[-1] == "差价到 65 bp（扣收窄前）就按 A 级算"
    at_hand = grade(**{**avnt, "ready": True}, gap=79)  # nothing is lost to catching it
    assert at_hand.turns_at_bps == 40 and at_hand.notes[-1] == "差价低于 40 bp 就变 C"
    # 12:53: so wide that even its own estimate was positive. It still ended at the same gap.
    wide = grade("434.9", 66, 68, "119.2", usual="1.6", ready=False)
    assert wide.profit_bps > 20 and (wide.grade, wide.turns_to, wide.turns_at_bps) == ("A", "B", 65)


@pytest.mark.parametrize("ready", [True, False])
@pytest.mark.parametrize("day,hours", [(-5, 24), (80, 24), (99, 24), (99, 72)])
def test_the_grade_turns_exactly_where_it_says(day, hours, ready):
    spike = dict(latest=400, day=day, borrow=100, hours=hours, ready=ready)
    sides = set()
    for gap in range(0, 260, 5):
        now = grade(**spike, gap=gap)
        if now.turns_to is None:  # better than A, or still an A below the line
            under = grade(**spike, gap=D("39.9") if ready else D("64.9")).grade
            assert now.grade in ("S", "SS", "SSS") or now.grade == under == "A"
            continue
        below, above = (grade(**spike, gap=now.turns_at_bps + d).grade for d in (D("-.01"), D(".01")))
        top = gap >= now.turns_at_bps
        assert above == "A" and below in "BC" and (now.grade == "A") == top
        assert now.turns_to == (below if top else above)
        sides.add(top)
    # After three steady days just short of the loan, its own estimate is an A below the line.
    assert sides == ({False} if hours == 72 else {False, True})


def test_only_a_grade_that_the_gap_decides_has_a_turning_point():
    spike = dict(latest=400, day=20, borrow=100, gap=60)
    assert grade(**spike).turns_to == "C"
    for other in (dict(day=400), dict(latest=150), dict(latest=90),  # the spike rule is not used
                  dict(day=99, gap=150),  # an S
                  dict(volume=2_999_999), dict(usual=300), dict(usual=300, gap=30), dict(usual=None, gap=30)):
        rated = grade(**{**spike, **other})
        assert rated.turns_to is None and rated.turns_at_bps is None, other
    assert grade(400, 20, 0, 60, reverse=False).turns_to is None


def test_quota_that_must_be_caught_fills_at_a_narrower_gap():
    ready, catch = (grade(130, 130, 100, 60, ready=r) for r in (True, False))
    assert ready.profit_bps - catch.profit_bps == 15  # 25 bps, of which 0.6 would have converged
    assert any("贵 35 bp" in n for n in catch.notes)
    assert grade(400, 20, 100, 60, ready=False).grade == "C"  # no longer a wide gap


def test_a_catch_gets_no_more_than_a_because_higher_grades_did_not_pay():
    for rate in (250, 600, 2000):
        caught = grade(rate, rate, 100, 60, ready=False)
        assert caught.grade == "A" and caught.profit_bps == 40
        assert "15 笔只有 4 笔赚" in caught.notes[0] and "+40 U" in caught.notes[-1]
        ready = grade(rate, rate, 100, 60)
        assert ready.grade in ("S", "SS", "SSS") and "实盘" not in ready.notes[0]
    weak = grade(125, 125, 100, 35, ready=False)
    assert weak.grade == "B" and "实盘" not in weak.notes[0]


def test_a_borrow_rate_that_only_just_dropped_gets_no_more_than_b():
    # ENJ, 2027-01-01 15:34: 64% after a day at 305%. An hour later it was 257% again.
    enj = dict(latest=162, day=250, borrow=64, gap=16)
    for ready in (False, True):
        before, now = (grade(**enj, ready=ready, usual=u) for u in (64, 305))
        assert before.grade in ("A", "S") and now.grade == "B" and now.profit_bps == -20
        assert any("305% 跌到 64%" in n for n in now.notes)
    assert grade(600, 600, 119, 60, usual=200).grade == "B"  # no estimate is high enough
    assert grade(600, 600, 120, 60, usual=200).grade == "SSS"
    assert grade(600, 600, 100, 60, usual=50).grade == "SSS"  # a rise is already in the cost
    assert grade(400, 20, 50, 60, usual=300).grade == "B"  # nor does a fresh spike get past it


def test_an_unknown_borrow_record_leaves_only_the_grades_it_could_lower_empty():
    assert grade(600, 600, 100, 60, usual=None) is None
    assert grade(125, 125, 100, 10, usual=None).grade == "B"
    assert grade(90, 90, 100, 10, usual=None).grade == "C"
    assert grade(600, 600, 0, 20, reverse=False, usual=None).grade == "B"


def test_thinly_traded_coins_get_no_more_than_b():
    thin, enough = (grade(400, 400, 100, 60, volume=v) for v in (2_999_999, 3_000_000))
    assert thin.grade == "B" and any("300 万 U" in n for n in thin.notes)
    assert enough.grade == "SS"
    assert grade(90, 90, 100, 10, volume=1_000_000).grade == "C"  # a limit never raises a grade


def test_positive_trades_never_rate_above_what_their_history_supports():
    assert grade(11, 11, 0, 20, reverse=False).grade == "C"
    top = grade(900, 900, 0, 20, reverse=False, ready=False)
    assert top.grade == "B" and top.profit_bps > 100 and "18%" in top.notes[0]


def test_the_past_day_is_not_needed_where_it_cannot_change_the_grade():
    for latest, borrow, reverse in ((10, 0, False), (40, 60, True)):  # resting rate; loan not covered
        expected = expected_return(D(latest), D(borrow), reverse=reverse, spot_fee_bps=D("5.6"), swap_fee_bps=D(5))
        got = rate_entry(expected, None, reverse=reverse, latest_net_apr_pct=D(latest - borrow),
                         premium_bps=D(-150), quota_ready=True, volume_usdt=D(10_000_000))
        assert got.grade == "C"  # not even the wide gap of the second one helps


@pytest.mark.parametrize("missing", ["settled", "premium", "borrow"])
def test_missing_figures_leave_the_coin_ungraded(missing):
    expected = expected_return(D(300), D(0 if missing == "borrow" else 50), reverse=True,
                               spot_fee_bps=D(5), swap_fee_bps=D(5), day_funding_apr_pct=D(300))
    assert rate_entry(expected, None if missing == "settled" else SettledFunding(D(-300), 0), reverse=True,
                      latest_net_apr_pct=D(250), premium_bps=None if missing == "premium" else D(-30),
                      quota_ready=True, volume_usdt=D(10_000_000), borrow_apr_pct=D(50),
                      usual_borrow_apr_pct=D(50)) is None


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


def test_settled_funding_is_kept_until_the_next_settlement_is_out():
    points = [FundingHistoryPoint("X-USDT-SWAP", D(1), D(1), NOW - h * HOUR) for h in (4, 8, 12)]
    settled = settled_funding(points, NOW)
    assert settled.next_ts_ms == NOW
    kept = [settled.good_for_sec(NOW + sec * 1000) for sec in (-7200, -60, 0)]
    assert kept == [600, 60 + PUBLISH_SEC, PUBLISH_SEC]
    # Not published yet: ask again soon, but not for ever. The interval may have become longer.
    assert settled.good_for_sec(NOW + 300_000) == PUBLISH_SEC
    assert settled.good_for_sec(NOW + HOUR) == 600
    assert settled_funding(points[:1], NOW).good_for_sec(NOW) == 600  # a new listing
    assert settled_funding([point(1, "0"), point(9, "-.001")], NOW).same_sign_ms == 0
