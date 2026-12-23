"""Which coin is worth going after: net carry per day at today's rates, before trading costs.

Positions are held for days, so a round trip of fees is paid once and is reported as
the number of days needed to earn it back. It never changes the order.

One settlement says little about a multi-day hold. Funding is therefore the lower of
the latest rate and what was actually settled over the past 24 hours, which keeps a
single spike from ranking first. That is the only haircut. Scaling funding and borrow by
separate realised shares on top of it counted the fade twice and sank coins with
expensive borrow, which in 89 days of OKX data (96 coins, to 2026-12-22) were the ones
that paid most often. The result does not depend on how much can be borrowed right now,
so a coin with an empty pool can still rank first.

The figure is a rate, not a forecast. In the same data reverse trades went on to realise
about 60% of it over 3 days and 35% over 7 days. That average is carried by coins with scarce
borrow. Coins that could be borrowed at entry kept about 18% over 7 days (see EARNED_DAYS).
"""

from dataclasses import dataclass
from decimal import Decimal

ZERO = Decimal("0")
# A single extreme settlement is not evidence of a rate beyond this level.
MAX_FUNDING_APR_PCT = Decimal("1200")
# OKX's resting rate, 0.01% per 8 hours. Longs pay it when a coin has no real premium. Over
# the following 7 days it earned back a round trip of fees in 0.1% of cases.
DEFAULT_FUNDING_APR_PCT = Decimal("10.95")
# Both legs, in and out, on top of account taker fees.
ROUND_TRIP_SLIPPAGE_BPS = Decimal("5")
# What one whole trade went on to earn, as days of the rate shown at entry, when closed after
# both the latest and the 24-hour rate stopped covering borrow (about 3 days on average).
# Coins that are easy to borrow are the ones whose rate fades first: 324 trades gave 1.3
# days. Expensive borrow marks coins in demand: 38 trades at high rates gave 2.9. Ranking
# compares rates and ignores this. Whether an addition pays for its own fees cannot.
# Positive trades have no estimate of their own and use the lower figure.
EARNED_DAYS = Decimal("1.3")
EARNED_DAYS_SCARCE = Decimal("2.9")
SCARCE_BORROW_APR_PCT = Decimal("60")
# On those 324 trades a perpetual below spot gave back roughly this share of its discount
# beyond the usual one. A premium at entry cost the same share.
BASIS_GAIN_SHARE = Decimal("0.6")
USUAL_DISCOUNT_BPS = Decimal("10")
# One percentage point per year, held for one day, in basis points.
DAILY_BPS_PER_APR_POINT = Decimal("100") / Decimal("365")


@dataclass(frozen=True, slots=True)
class ExpectedReturn:
    """Basis points of single-leg notional. Funding and borrow are per day; cost is one-off."""

    funding_bps: Decimal
    borrow_bps: Decimal
    cost_bps: Decimal
    # spike: only the latest settlement pays for the borrow. latest_only: no 24h record.
    # default: a positive trade that earns no more than the resting rate.
    rate_note: str | None = None
    day_funding_apr_pct: Decimal | None = None

    @property
    def net_bps(self) -> Decimal:
        return self.funding_bps - self.borrow_bps

    @property
    def breakeven_days(self) -> Decimal | None:
        return self.cost_bps / self.net_bps if self.net_bps > ZERO else None


@dataclass(frozen=True, slots=True)
class TradeOutlook:
    """Historical average result of one whole trade, in basis points of single-leg notional."""

    carry_bps: Decimal
    basis_bps: Decimal
    cost_bps: Decimal

    @property
    def profit_bps(self) -> Decimal:
        return self.carry_bps + self.basis_bps - self.cost_bps


def trade_outlook(
    expected: ExpectedReturn, *, reverse: bool, premium_bps: Decimal | None,
) -> TradeOutlook:
    """Does a new entry pay for its own fees? ``premium_bps`` is the perpetual over spot."""
    scarce = reverse and expected.borrow_bps > SCARCE_BORROW_APR_PCT * DAILY_BPS_PER_APR_POINT
    basis = ZERO
    if reverse and premium_bps is not None and premium_bps.is_finite():
        basis = (-premium_bps - USUAL_DISCOUNT_BPS) * BASIS_GAIN_SHARE
    return TradeOutlook(expected.net_bps * (EARNED_DAYS_SCARCE if scarce else EARNED_DAYS),
                        basis, expected.cost_bps)


def expected_return(
    latest_funding_apr_pct: Decimal,
    borrow_apr_pct: Decimal,
    *,
    reverse: bool,
    spot_fee_bps: Decimal,
    swap_fee_bps: Decimal,
    day_funding_apr_pct: Decimal | None = None,
) -> ExpectedReturn | None:
    """Return None when a reverse trade has no usable borrow rate: free debt is not real.

    ``day_funding_apr_pct`` is the annualised funding settled over the past 24 hours, in
    the direction of the trade. It is negative when the position would have paid.
    """
    if not all(v.is_finite() for v in (latest_funding_apr_pct, borrow_apr_pct, spot_fee_bps, swap_fee_bps)):
        return None
    if reverse and borrow_apr_pct <= ZERO:
        return None
    if day_funding_apr_pct is not None and not day_funding_apr_pct.is_finite():
        day_funding_apr_pct = None
    latest = min(latest_funding_apr_pct, MAX_FUNDING_APR_PCT)
    funding = latest if day_funding_apr_pct is None else min(latest, day_funding_apr_pct)
    borrow = borrow_apr_pct if reverse else ZERO
    note = None
    if not reverse and ZERO <= funding <= DEFAULT_FUNDING_APR_PCT:
        note = "default"
    elif latest > borrow:
        note = "latest_only" if day_funding_apr_pct is None else "spike" if funding <= borrow else None
    return ExpectedReturn(
        funding_bps=funding * DAILY_BPS_PER_APR_POINT,
        borrow_bps=borrow * DAILY_BPS_PER_APR_POINT,
        cost_bps=2 * (max(ZERO, spot_fee_bps) + max(ZERO, swap_fee_bps)) + ROUND_TRIP_SLIPPAGE_BPS,
        rate_note=note,
        day_funding_apr_pct=day_funding_apr_pct,
    )
