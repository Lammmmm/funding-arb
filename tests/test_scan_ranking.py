"""Daily carry used to choose which coin to go after."""
from decimal import Decimal as D

import pytest

from funding_arb.strategy.scan_ranking import (
    DEFAULT_FUNDING_APR_PCT, MAX_FUNDING_APR_PCT, expected_return, trade_outlook,
)


def ret(funding, borrow, day=None, reverse=True, spot="7", swap="3.5"):
    return expected_return(D(funding), D(borrow), reverse=reverse, spot_fee_bps=D(spot), swap_fee_bps=D(swap),
                           day_funding_apr_pct=None if day is None else D(day))


def test_net_is_daily_carry_and_the_one_off_cost_only_sets_breakeven_days():
    r = ret("365", "73", "365")
    assert r.funding_bps.quantize(D(".01")) == D("100.00")  # 365% a year is 1% a day
    assert r.borrow_bps.quantize(D(".01")) == D("20.00")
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


def test_expensive_borrow_is_not_penalised_beyond_its_cost():
    # Live figures of 2026-12-23. BARD paid its borrow for a full day, yet separate
    # discounts on the two legs had scored it -14.5 a day, below coins that cost money.
    bard = ret("232.70", "210.00", "330.9")
    assert bard.net_bps > 0 and bard.rate_note is None
    assert abs(bard.net_bps - D("22.70") * 100 / 365) < D(".01")
    assert abs(ret("80", "20", "80").net_bps - ret("364", "304", "364").net_bps) < D(".01")


def test_both_directions_share_one_rule():
    pos, rev = ret("60", "0", "40", reverse=False), ret("60", "10", "40")
    assert pos.borrow_bps == 0 and pos.funding_bps == rev.funding_bps
    assert pos.net_bps > rev.net_bps and pos.rate_note is rev.rate_note is None
    spike = ret("60", "0", "-6", reverse=False)
    assert spike.net_bps < 0 and spike.rate_note == "spike"


def test_positive_trade_at_the_resting_rate_is_marked():
    assert ret(DEFAULT_FUNDING_APR_PCT, "0", reverse=False).rate_note == "default"
    assert ret("14", "0", "9", reverse=False).rate_note == "default"
    assert ret("14", "0", reverse=False).rate_note == "latest_only"
    assert ret("14", "0", "14", reverse=False).rate_note is None
    assert ret("5", "1", "5").rate_note is None  # reverse funding is never the resting rate


@pytest.mark.parametrize("borrow", ["0", "-1", "NaN"])
def test_reverse_without_a_borrow_rate_is_not_scored(borrow):
    assert ret("500", borrow) is None


def test_extreme_rate_is_capped_and_rebates_do_not_reduce_cost():
    assert ret("9000", "10").funding_bps == ret(MAX_FUNDING_APR_PCT, "10").funding_bps
    assert ret("100", "10", spot="-1", swap="-1").cost_bps == D(5)


def test_trade_outlook_weighs_the_fade_the_discount_and_the_fees():
    def outlook(funding, borrow, premium, reverse=True):
        e = expected_return(D(funding), D(borrow), reverse=reverse, spot_fee_bps=D(7),
                            swap_fee_bps=D("3.6"), day_funding_apr_pct=D(funding))
        return trade_outlook(e, reverse=reverse, premium_bps=premium)

    # GALA on 2026-12-23: 25 a day and an 18 bps discount against 26.2 of costs.
    gala = outlook(134, 43, D(-18))
    assert abs(gala.carry_bps - D("32.4")) < 1 and gala.basis_bps == D("4.8") and gala.cost_bps == D("26.2")
    assert gala.profit_bps > 0
    # CRO: 8 a day does not pay for a round trip, unless the discount is wide.
    assert outlook(49, 18, D(-17)).profit_bps < 0 < outlook(49, 18, D(-50)).profit_bps
    # Buying the perpetual at a premium costs money when it closes.
    assert outlook(49, 18, D(20)).basis_bps == -18
    # Above 60% borrow the rate lasted longer. Unknown or positive prices add nothing.
    assert outlook(200, 70, None).carry_bps > outlook(190, 60, None).carry_bps * 2
    assert outlook(200, 70, None).basis_bps == 0 and outlook(40, 0, D(30), reverse=False).basis_bps == 0
