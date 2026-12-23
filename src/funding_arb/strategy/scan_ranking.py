"""Which coin is worth going after: expected net carry per day, before trading costs.

Positions are held for days, so a round trip of fees is paid once and is reported as
the number of days needed to earn it back. It never changes the order.

One settlement says little about a multi-day hold. Funding is therefore the lower of
the latest rate and what was actually settled over the past 24 hours, which keeps a
single spike from ranking first. Both legs are then discounted to what was typically
realised over the following days. The result does not depend on how much can be
borrowed right now, so a coin with an empty pool can still rank first.

The factors come from 89 days of OKX data (96 coins, to 2026-12-22). They describe an
average, not a forecast for one coin.
"""

from dataclasses import dataclass
from decimal import Decimal

ZERO = Decimal("0")
FUNDING_REALIZED = Decimal("0.45")
BORROW_REALIZED = Decimal("0.75")
# Long-spot funding faded far faster than reverse funding in the same sample.
POSITIVE_FUNDING_REALIZED = Decimal("0.2")
# A single extreme settlement is not evidence of a rate beyond this level.
MAX_FUNDING_APR_PCT = Decimal("1200")
# Both legs, in and out, on top of account taker fees.
ROUND_TRIP_SLIPPAGE_BPS = Decimal("5")
# One percentage point per year, held for one day, in basis points.
DAILY_BPS_PER_APR_POINT = Decimal("100") / Decimal("365")


@dataclass(frozen=True, slots=True)
class ExpectedReturn:
    """Basis points of single-leg notional. Funding and borrow are per day; cost is one-off."""

    funding_bps: Decimal
    borrow_bps: Decimal
    cost_bps: Decimal
    # spike: only the latest settlement pays for the borrow. latest_only: no 24h record.
    rate_note: str | None = None
    day_funding_apr_pct: Decimal | None = None

    @property
    def net_bps(self) -> Decimal:
        return self.funding_bps - self.borrow_bps

    @property
    def breakeven_days(self) -> Decimal | None:
        return self.cost_bps / self.net_bps if self.net_bps > ZERO else None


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
    factor = (FUNDING_REALIZED if reverse else POSITIVE_FUNDING_REALIZED) * DAILY_BPS_PER_APR_POINT
    latest = min(latest_funding_apr_pct, MAX_FUNDING_APR_PCT) * factor
    funding = latest if day_funding_apr_pct is None else min(latest, day_funding_apr_pct * factor)
    borrow = borrow_apr_pct * BORROW_REALIZED * DAILY_BPS_PER_APR_POINT if reverse else ZERO
    note = None
    if reverse and latest > borrow:
        note = "latest_only" if day_funding_apr_pct is None else "spike" if funding <= borrow else None
    return ExpectedReturn(
        funding_bps=funding,
        borrow_bps=borrow,
        cost_bps=2 * (max(ZERO, spot_fee_bps) + max(ZERO, swap_fee_bps)) + ROUND_TRIP_SLIPPAGE_BPS,
        rate_note=note,
        day_funding_apr_pct=day_funding_apr_pct,
    )
