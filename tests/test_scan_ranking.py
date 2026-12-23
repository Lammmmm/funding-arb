"""Expected daily carry used to choose which coin to go after."""
from decimal import Decimal as D

import pytest

from funding_arb.strategy.scan_ranking import MAX_FUNDING_APR_PCT, expected_return


def ret(funding, borrow, day=None, reverse=True, spot="7", swap="3.5"):
    return expected_return(D(funding), D(borrow), reverse=reverse, spot_fee_bps=D(spot), swap_fee_bps=D(swap),
                           day_funding_apr_pct=None if day is None else D(day))


def test_net_is_daily_carry_and_the_one_off_cost_only_sets_breakeven_days():
    r = ret("365", "73", "365")
    assert r.funding_bps.quantize(D(".01")) == D("45.00")  # 365% a year is 1% a day, x 0.45
    assert r.borrow_bps.quantize(D(".01")) == D("15.00")
    assert r.net_bps == r.funding_bps - r.borrow_bps
    assert r.cost_bps == D("26.0") and r.breakeven_days == r.cost_bps / r.net_bps
    pricier = ret("365", "73", "365", spot="70")
    assert pricier.net_bps == r.net_bps and pricier.breakeven_days > r.breakeven_days


def test_a_single_spike_does_not_outrank_a_rate_that_held_for_a_day():
    # Live figures of 2026-12-23: EGLD's last settlement jumped from 0.04% to 0.20%.
    egld, gala = ret("444.93", "201.01", "128"), ret("170.38", "44.70", "99")
    assert ret("444.93", "201.01").net_bps > ret("170.38", "44.70").net_bps
    assert egld.net_bps < 0 < gala.net_bps
    assert egld.rate_note == "spike" and egld.breakeven_days is None and gala.rate_note is None


def test_past_day_can_only_lower_the_estimate():
    assert ret("100", "20", "900").funding_bps == ret("100", "20").funding_bps
    assert ret("100", "20", "-50").funding_bps < 0
    assert ret("100", "20").rate_note == "latest_only"
    assert ret("100", "20", "NaN") == ret("100", "20")


def test_expensive_borrow_outweighs_the_same_headline_spread():
    # Both show a 60% net APR, but borrow cost lasts longer than funding does.
    assert ret("80", "20", "80").net_bps > ret("364", "304", "364").net_bps


def test_positive_side_has_no_borrow_leg_and_is_discounted_harder():
    r = ret("50", "0", reverse=False)
    assert r.borrow_bps == 0 and r.rate_note is None and 0 < r.funding_bps < ret("50", "1").funding_bps


@pytest.mark.parametrize("borrow", ["0", "-1", "NaN"])
def test_reverse_without_a_borrow_rate_is_not_scored(borrow):
    assert ret("500", borrow) is None


def test_extreme_rate_is_capped_and_rebates_do_not_reduce_cost():
    assert ret("9000", "10").funding_bps == ret(MAX_FUNDING_APR_PCT, "10").funding_bps
    assert ret("100", "10", spot="-1", swap="-1").cost_bps == D(5)
