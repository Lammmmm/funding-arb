"""Shared valuation policy for immaterial single-leg inventory."""

from decimal import Decimal

from funding_arb.core.types import InstrumentMeta

SINGLE_LEG_IGNORE_USDT = Decimal("10")


def is_ignored_single_leg(spot: Decimal, perp: Decimal, price: Decimal | None) -> bool:
    """Ignore only a priced single leg strictly below 10 U; unknown is never zero."""
    return bool(
        (spot == 0) != (perp == 0)
        and price is not None and price.is_finite() and price > 0
        and abs((spot + perp) * price) < SINGLE_LEG_IGNORE_USDT
    )


DUST_LEG_LIMIT_USDT = Decimal("1")


def min_order_notional_usdt(meta: InstrumentMeta | None, price: Decimal) -> Decimal:
    """Return the effective minimum order notional in USDT for an instrument at `price`."""
    if meta is None or not price.is_finite() or price <= Decimal("0"):
        return Decimal("0")
    min_base = meta.min_size * meta.contract_val if meta.is_contract else meta.min_size
    min_by_size = min_base * price if min_base > Decimal("0") else Decimal("0")
    min_notional = meta.min_notional if meta.min_notional > Decimal("0") else Decimal("0")
    return max(min_by_size, min_notional)


def is_cleanup_candidate(
    spot: Decimal,
    debt: Decimal,
    perp: Decimal,
    price: Decimal,
    *,
    spot_min_usdt: Decimal | None = None,
    perp_min_usdt: Decimal | None = None,
) -> bool:
    """Small spot balances, liabilities and reduce-only perpetual positions below min order size."""
    if not (price.is_finite() and price > 0):
        return False
    if not ((perp >= 0 or not debt) and debt == max(Decimal("0"), -spot)):
        return False
    spot_notional = max(abs(spot), debt) * price
    perp_notional = abs(perp) * price
    if max(spot_notional, perp_notional) <= Decimal("0"):
        return False
    eff_spot_min = spot_min_usdt if spot_min_usdt is not None and spot_min_usdt > Decimal("0") else Decimal("0")
    eff_perp_min = perp_min_usdt if perp_min_usdt is not None and perp_min_usdt > Decimal("0") else Decimal("0")
    spot_limit = max(DUST_LEG_LIMIT_USDT, eff_spot_min)
    perp_limit = max(DUST_LEG_LIMIT_USDT, eff_spot_min, eff_perp_min)
    return spot_notional < spot_limit and perp_notional < perp_limit
