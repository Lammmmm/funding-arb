"""Shared-margin planning over tier ladders that reprice a whole leg at every step."""

import itertools
import random
from dataclasses import replace
from decimal import Decimal as D

import pytest

from funding_arb.core.enums import VenueId
from funding_arb.core.types import AccountHealth
from funding_arb.risk.tier_plan import (
    MARGIN_CHARGE, Candidate, Leg, coin_cap, plan_additions, tier_status,
)
from funding_arb.risk.v2 import Coin, RiskPolicy, Tier

INF = D("Infinity")


def ladder(*steps):
    """(end in USDT, maintenance %), with one coin worth one USDT."""
    return tuple(Tier(D(end), D(str(mm)) / 100, D(str(mm)) / 100 + D(".07"), D(10)) for end, mm in steps)


# Published OKX ladders on 2026-12-23, ends converted to USDT at that day's price.
NOT = ladder((1342, 3), (2282, 5), (3222, 6), (5504, 7), (7787, 8), (10069, 9), (12351, 10)), \
    ladder((1342, 2), (2014, 3), (2685, 4), (5370, 4.5), (8055, 5), (10740, 5.5), (13425, 6))
GALA = ladder((1836, 3), (3171, 5), (4006, 6), (5842, 7), (7677, 8), (9513, 9), (11349, 10)), \
    ladder((3755, .65), (7510, 1), (15021, 1.5))
CRO = ladder((3230, 2), (5814, 3), (7106, 5), (10336, 6), (13566, 7), (16796, 8), (20026, 9)), \
    ladder((3553, 1.25), (5330, 2), (7106, 3), (14212, 3.5), (21318, 4))


def coin(name, tiers, held=0, **kwargs):
    held = D(held)
    return Coin(name, -held, held, held, D(1), D(1), (), *tiers, D(10), D(10), D(".001"), **kwargs)


def want(name, tiers, held, quota, profit, **kwargs):
    """``profit`` is what one trade is expected to earn after costs, per 10,000 USDT."""
    return Candidate(coin(name, tiers, held), True, D(1), D(1), D(quota), D(str(profit)) / 10000, **kwargs)


def account(maintenance, equity=20118):
    maintenance = D(maintenance)
    return AccountHealth(VenueId.OKX, D(equity), D(equity) * D(".66"), maintenance,
                         D(equity) / maintenance if maintenance else None,
                         adjusted_equity_usd=D(equity), initial_margin_usd=D(equity) * D(".33"))


def plan(candidates, health=account(2661), target=6, **kwargs):
    kwargs.setdefault("fx", D(1))
    return plan_additions(candidates, health, kwargs.pop("policy", RiskPolicy()), target_mm=D(target), **kwargs)


def status(tiers, held):
    return tier_status([Leg(t, D(held), D(1)) for t in tiers])


def test_status_shows_what_a_small_addition_does_to_the_whole_position():
    s = status(NOT, 7675)
    assert s.rate == D(".13") and s.numbers == ((5, 7), (5, 7))
    # 112 more fits. The next coin reprices the full 7,787 loan from 8% to 9%.
    assert s.room == 112 and s.next_rate == D(".14") and s.jump_usd == D("77.87")
    # Closing 2,171 drops the loan a tier. The 5,504 left are still in the fifth swap tier.
    assert s.cut == 2171 and s.cut_rate == D(".12")
    assert s.cut_freed_usd == 7675 * D(".13") - 5504 * D(".12")


def test_status_when_both_legs_step_together_and_at_the_ends_of_the_ladder():
    both = status((NOT[0], ladder((1342, 2), (9000, 4))), 1000)
    assert both.room == 342 and both.next_rate == D(".09") and both.jump_usd == 1342 * D(".04")
    assert both.cut is None and both.cut_rate is None
    last = status((NOT[0], NOT[1]), 12351)
    assert last.room == 0 and last.next_rate is None and last.jump_usd is None
    with pytest.raises(ValueError):
        status(NOT, 12352)


def test_real_ladders_move_the_margin_from_a_full_tier_to_a_coin_with_room():
    # NOT pays most per USDT, but any addition lifts its loan from 8% to 9% or more. CRO
    # starts with an empty 3.25% tier, and does not earn back its costs at today's rate.
    rows = [want("NOT", NOT, 7675, 4685, 28), want("GALA", GALA, 1448, 6247, "18.5"), want("CRO", CRO, 0, 33000, -12)]
    (only,) = plan(rows)
    assert only.symbol == "GALA" and only.amount > 6000 and only.mm >= 6
    # With more margin to spend NOT is worth its next tiers as well.
    loose = {a.symbol: a.amount for a in plan(rows, target=5)}
    assert set(loose) == {"GALA", "NOT"}
    # Once CRO covers its costs, its empty first tiers take margin from both.
    rows[2] = want("CRO", CRO, 0, 33000, 15)
    assert {a.symbol for a in plan(rows)} == {"GALA", "CRO"}
    amounts = {a.symbol: a.amount for a in plan(rows, target=5)}
    assert amounts["CRO"] >= 3230 and amounts.get("NOT", 0) < loose["NOT"]
    # A coin in a dearer tier may hold less, so NOT is already past its share of the cap.
    capped = {a.symbol: a.amount for a in plan(rows, coin_cap_usdt=D(10000))}
    assert "NOT" not in capped and capped["GALA"] <= 5000 - 1448 and capped["CRO"] <= 5000


def test_cap_shrinks_as_the_margin_rate_rises():
    assert [coin_cap(D(10000), D(r)) for r in (".0365", ".04", ".0401", ".12", ".13")] == [
        10000, 10000, 5000, 5000, 2500]
    # Up to 1,836 the pair stays at 3.65%. A tighter cap bites only where the rate is higher.
    row = want("GALA", GALA, 0, 6000, 40)
    assert plan([row], coin_cap_usdt=D(2000))[0].amount == 1836


def brute_force(candidates, health, target, sizes=range(0, 6001, 250)):
    best = D(0)
    used = health.adjusted_equity_usd / health.margin_ratio
    for combo in itertools.product(sizes, repeat=len(candidates)):
        extra = cost = score = D(0)
        for c, q in zip(candidates, combo):
            if q > c.limit or 0 < q < 200:
                break
            if q:
                k = c.coin
                old, new = k.margins(k.debt, k.perp, k.px, k.mark), k.margins(k.debt + q, k.perp + q, k.px, k.mark)
                extra += new[0] - old[0] + new[2] - old[2]
                cost += q * (k.px + k.mark) * k.fee
                score += q * c.profit - (new[0] - old[0]) * MARGIN_CHARGE
        else:
            if (health.adjusted_equity_usd - cost) / (used + extra) >= target:
                best = max(best, score)
    return best


def test_plan_is_never_materially_worse_than_an_exhaustive_search():
    rng = random.Random(7)
    for _ in range(12):
        rows = [want(n, t, rng.choice([0, 1000, 2500, 5000]), rng.choice([1500, 4000, 6000]), rng.randint(3, 120))
                for n, t in (("NOT", NOT), ("GALA", GALA), ("CRO", CRO))]
        health = account(rng.choice([2400, 2800, 3100]))
        result = plan(rows, health)
        by = {c.coin.symbol: c for c in rows}
        score = sum((a.profit - a.margin_usd * MARGIN_CHARGE for a in result), D(0))
        assert all(a.amount <= by[a.symbol].limit for a in result)
        assert not result or result[-1].mm >= 6
        # The search only stops at multiples of 250, so the plan may also beat it.
        assert score >= brute_force(rows, health, D(6)) * D(".98") - D(".05")


def test_cumulative_ratio_matches_repricing_the_whole_account():
    rows = [want("GALA", GALA, 1448, 3000, 70), want("CRO", CRO, 0, 5000, 50)]
    health = account(2661)
    result = plan(rows, health, target=5)
    assert [a.order for a in result] == [1, 2] and result[0].mm > result[1].mm
    extra = cost = D(0)
    for a in result:
        k = next(c.coin for c in rows if c.coin.symbol == a.symbol)
        old, new = k.margins(k.debt, k.perp, D(1), D(1)), k.margins(k.debt + a.qty, k.perp + a.qty, D(1), D(1))
        extra += new[0] - old[0] + new[2] - old[2]
        cost += a.qty * 2 * D(".001")
        assert a.margin_usd == new[0] - old[0]
    assert abs(result[-1].mm - (health.adjusted_equity_usd - cost) / (2661 + extra)) < D("1e-12")


def test_interest_must_not_push_a_new_loan_into_the_next_tier():
    growth = D(".01")
    row = want("CRO", CRO, 0, 3230, 30, debt_growth=growth)
    (a,) = plan([row])
    debt = a.qty * (1 + growth)
    assert debt <= 3230 and a.rate == D(".0325")
    # Already inside the buffer: any addition is priced at the next tier.
    held = want("NOT", NOT, 7750, 4000, 60, debt_growth=growth)
    (b,) = plan([held])
    assert b.rate >= D(".14") and b.margin_usd > 7750 * D(".01")


def test_limits_come_from_the_target_the_policy_and_the_coin_cap():
    row = want("GALA", GALA, 1448, 6000, 40)
    assert plan([row], account(3400)) == []  # already at 592%
    assert plan([row], account(3400), target=5)[0].mm >= 5
    # A target under the policy floor never weakens the floor.
    assert plan([row], account(3900), target=2)[0].mm >= 5
    assert plan([row], coin_cap_usdt=D(1500)) == []
    assert plan([row], policy=RiskPolicy(coin_cap=D(2500)))[0].amount <= 2500 - 1448
    assert plan([replace(row, limit=D(150))]) == []  # too small for a round of orders
    assert plan([replace(row, profit=D(0))]) == [] and plan([]) == []
    with pytest.raises(ValueError):
        plan([row], replace(account(2661), adjusted_equity_usd=None))


def test_no_margin_is_spent_on_a_tier_that_adds_pocket_money():
    # 19 more USDT would lift the loan a tier for about 80 USD of margin.
    row = want("GALA", GALA, 1448, 6247, "18.5")
    (a,) = plan([row], account(2000))
    assert a.amount == 7677 - 1448 and a.rate == D(".095")


def test_cash_trades_share_one_wallet_and_pay_the_collateral_discount():
    free = (Tier(D(0), D(0), D(0), D(1)),)

    def cash(name, profit):
        c = Coin(name, D(0), D(0), D(0), D(1), D(1), ((INF, D(".9")),), free, CRO[1], D(10), D(1), D(".001"))
        return Candidate(c, False, D(1), D(1), D(4000), D(profit))

    result = plan([cash("A", ".004"), cash("B", ".003")])
    assert sum(a.amount for a in result) <= 4000 and result[0].symbol == "A"
    # A 10% haircut on 4,000 lowers equity by 400 before any maintenance is added.
    assert result[-1].mm < (20118 - 390) / D(2661)
