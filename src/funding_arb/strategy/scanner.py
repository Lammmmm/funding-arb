"""
Funding Rate Opportunity Scanner: evaluates net annualized APR for positive & negative arb
after deducting margin borrow interest and amortized round-trip fee costs.
"""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import BorrowRateSnapshot, FundingSnapshot


@dataclass(frozen=True, slots=True)
class OpportunityScore:
    symbol: str
    recommended_direction: ArbDirection
    gross_funding_apr_pct: Decimal
    borrow_cost_apr_pct: Decimal
    net_apr_pct: Decimal
    breakeven_days: Decimal | None


def evaluate_funding_opportunity(
    funding: FundingSnapshot,
    base_borrow: BorrowRateSnapshot | None = None,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
) -> OpportunityScore:
    """
    Calculate net expected APR (%) for either Positive or Negative Funding Arbitrage.

    - If `funding_rate >= 0` -> Positive Arb (Long Spot + Short Perp): no coin borrow needed
      (assuming USDT collateral on hand).
    - If `funding_rate < 0`  -> Negative Arb (Borrow & Short Spot + Long Perp): must subtract
      base asset annualized borrow APR!
    """
    raw_apr = funding.annualized_apr_pct
    amortized_fee_apr = (round_trip_fee_bps / Decimal("100")) * (
        Decimal("365") / holding_days_assumption
    )

    if funding.funding_rate >= Decimal("0"):
        direction = ArbDirection.POSITIVE
        gross_apr = raw_apr
        borrow_apr = Decimal("0")
    else:
        direction = ArbDirection.NEGATIVE
        gross_apr = abs(raw_apr)
        borrow_apr = base_borrow.annualized_apr_pct if base_borrow is not None else Decimal("0")

    net_apr = gross_apr - borrow_apr - amortized_fee_apr
    daily_net_pct = (gross_apr - borrow_apr) / Decimal("365")
    round_trip_pct = round_trip_fee_bps / Decimal("100")
    breakeven_days = (
        round_trip_pct / daily_net_pct if daily_net_pct > Decimal("0") else None
    )

    return OpportunityScore(
        symbol=funding.symbol,
        recommended_direction=direction,
        gross_funding_apr_pct=gross_apr,
        borrow_cost_apr_pct=borrow_apr,
        net_apr_pct=net_apr,
        breakeven_days=breakeven_days,
    )
