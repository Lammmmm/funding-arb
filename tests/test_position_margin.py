"""Per-coin maintenance and independent, read-only account MM scenarios."""

from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace

from funding_arb.core.enums import VenueId
from funding_arb.core.types import AccountHealth, PerpPositionSnapshot, SpotBalanceSnapshot
from funding_arb.gateways.okx.mapper import parse_okx_trade_fee_rates
from funding_arb.risk.v2 import Tier
from funding_arb.server.position_margin import annotate_position, project_closes

OKX = VenueId.OKX
H = AccountHealth(OKX, D(1000), D(700), D(98), D(10), adjusted_equity_usd=D(1000))
WALLET = SpotBalanceSnapshot(OKX, "X", D(-100), D(-100), D(100), equity_usd=D(-100))
POSITION = PerpPositionSnapshot(OKX, "X-USDT-SWAP", "X", "USDT", D(90), mark_price=D(2))
META = SimpleNamespace(fee_group_id="12")
LOANS = (Tier(D(99), D(".02"), D(".1"), D(10)), Tier(D(200), D(".08"), D(".2"), D(5)))
SWAPS = (Tier(D(200), D(".05"), D(".1"), D(10)),)
RULES = META, META, LOANS, SWAPS
RATES = parse_okx_trade_fee_rates(
    {"taker": "-.0005", "feeGroup": [{"groupId": "12", "taker": "-.001"}]},
    {"takerU": "-.002"},
)


def pair(income="-10"):
    return SimpleNamespace(paired_annual_income_usdt=income, close_mm_pct=None,
                           close_mm_unbounded=False, combined_apr_pct=None, maintenance_usd=None)


def test_current_tiers_use_actual_legs_fx_and_fee_groups():
    row = pair()
    scenario = annotate_position(row, H, WALLET, POSITION, RULES, D(".9"), RATES)
    assert (row.loan_mm_pct, row.swap_mm_pct, row.maintenance_pct) == ("8.00", "5.00", "13.00")
    assert row.maintenance_usd == "16.10"  # 100*.08 + 90*2*.9*.05
    assert row.maintenance_share_pct == "16.43"
    # 100 debt sits in the second of two loan tiers, 90 swap in its only one.
    assert (row.loan_tier, row.loan_tiers, row.swap_tier, row.swap_tiers) == (2, 2, 1, 1)
    # Room is counted in USDT at the mark of 2. The last tier has no next step.
    assert row.tier_pct == "13.00" and row.tier_room_usdt == "200.00"
    assert row.tier_next_pct is None and row.tier_jump_usd is None
    # One coin less puts 99 debt back at 2%: 16.10 - (99*1*.02 + 89*1.8*.05).
    assert (row.tier_cut_usdt, row.tier_cut_pct, row.tier_cut_freed_usd) == ("2.00", "7.00", "6.11")
    assert row.combined_apr_pct == "-0.900"
    assert scenario[2:] == (D(".424"), D("999.576"))
    project_closes(H, [scenario], complete=False)
    assert row.close_mm_pct == f"{D('999.576') / (D(100)-D('16.524'))*100:.2f}"
    assert D(row.close_mm_gain_pp) == D(row.close_mm_pct) - 1000


def test_independent_scenarios_reconcile_account_allowance():
    a, b = pair(), pair()
    scenarios = [(a, D(48), D(1), D(999)), (b, D(50), D(3), D(997))]
    project_closes(H, scenarios, complete=True)
    assert a.close_mm_pct == f"{D(99900)/D('51.5'):.2f}"
    assert b.close_mm_pct == f"{D(99700)/D('48.5'):.2f}"
    assert not a.close_mm_unbounded


def test_cash_spot_restores_discount_only_once_and_no_borrow_cost():
    wallet = replace(WALLET, liability_base=D(0), equity_base=D(100), equity_usd=D(100),
                     discount_equity_usd=D(75))
    row = pair("25")
    _, margin, released, equity = annotate_position(
        row, H, wallet, replace(POSITION, position_base=D(-90)), RULES, D(1), RATES
    )
    assert margin == 9 and row.maintenance_pct == "5.00" and row.loan_mm_pct == "0.00"
    assert row.loan_tier is None and row.swap_tier == 1 and row.tier_cut_usdt is None
    assert equity == D("1024.54") and released == D(".36")


def test_last_position_and_unverified_rows():
    row = pair(None)
    health = replace(H, maintenance_margin_usd=D(8), margin_ratio=D(120))
    scenario = annotate_position(row, health, WALLET, None, (META, None, LOANS, ()), D(1), RATES)
    project_closes(health, [scenario], complete=True)
    assert row.close_mm_unbounded and row.close_mm_pct is None and row.combined_apr_pct is None
    row = pair()
    assert annotate_position(row, H, WALLET, POSITION, RULES, D(1), None) is None
    assert row.maintenance_usd == "17.00" and row.close_mm_pct is None
    row = pair()
    assert annotate_position(row, H, WALLET, replace(POSITION, margin_mode="isolated"),
                             RULES, D(1), RATES) is None
    assert row.maintenance_usd is None


def test_unknown_positive_collateral_does_not_invent_close_mm():
    wallet = replace(WALLET, liability_base=D(0), equity_base=D(100), equity_usd=D(100))
    row = pair("25")
    assert annotate_position(row, H, wallet, POSITION, RULES, D(1), RATES) is None
    assert row.maintenance_usd == "9.00" and row.close_mm_pct is None
