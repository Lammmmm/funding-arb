"""Shared valuation policy for immaterial single-leg inventory."""

from decimal import Decimal

SINGLE_LEG_IGNORE_USDT = Decimal("10")


def is_ignored_single_leg(spot: Decimal, perp: Decimal, price: Decimal | None) -> bool:
    """Ignore only a priced single leg strictly below 10 U; unknown is never zero."""
    return bool(
        (spot == 0) != (perp == 0)
        and price is not None and price.is_finite() and price > 0
        and abs((spot + perp) * price) < SINGLE_LEG_IGNORE_USDT
    )


DUST_LEG_LIMIT_USDT = Decimal("1")


def is_cleanup_candidate(spot: Decimal, debt: Decimal, perp: Decimal, price: Decimal) -> bool:
    """Small spot balances, liabilities and reduce-only perpetual positions."""
    return (
        price.is_finite() and price > 0
        and (perp >= 0 or not debt)
        and debt == max(Decimal("0"), -spot)
        and 0 < max(abs(spot), debt, abs(perp)) * price < DUST_LEG_LIMIT_USDT
    )
