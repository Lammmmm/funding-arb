"""
Exact Decimal precision utilities for tick rounding, lot truncation,
contract multiplier (`ctVal`) conversion, and base-currency fee compensation.
"""

from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, ROUND_FLOOR
from math import lcm

from funding_arb.core.enums import OrderSide
from funding_arb.core.exceptions import PrecisionConstraintError
from funding_arb.core.types import FillEvent, InstrumentMeta, OrderState


def round_price_to_tick(
    price: Decimal,
    tick_size: Decimal,
    side: OrderSide,
    *,
    aggressive: bool = False,
) -> Decimal:
    """
    Align price to `tick_size` without violating price bounds or slippage caps:
    - BUY limit / slippage-capped IOC: round FLOOR so price never exceeds the BUY cap.
    - SELL limit / slippage-capped IOC: round CEILING so price never drops below the SELL floor.
    """
    if tick_size <= Decimal("0"):
        raise ValueError(f"tick_size must be positive, got {tick_size}")

    _ = aggressive
    rounding = ROUND_FLOOR if side == OrderSide.BUY else ROUND_CEILING
    steps = (price / tick_size).to_integral_value(rounding=rounding)
    return steps * tick_size


def truncate_to_step(value: Decimal, step: Decimal) -> Decimal:
    """Truncate a non-negative quantity down (ROUND_DOWN) to an exact multiple of `step`."""
    if step <= Decimal("0"):
        raise ValueError(f"step must be positive, got {step}")
    if value <= Decimal("0"):
        return Decimal("0")
    steps = (value / step).to_integral_value(rounding=ROUND_DOWN)
    return steps * step


def base_qty_to_exchange_size(
    qty_base: Decimal,
    meta: InstrumentMeta,
    *,
    strict_min_check: bool = True,
    ref_price: Decimal | None = None,
) -> tuple[Decimal, Decimal]:
    """
    Convert normalized `qty_base` (e.g. BTC) into exchange-native order size (`sz`),
    plus any un-orderable remainder in `qty_base` (`residual_base`).

    Returns:
        `(exchange_size, actual_base_qty)`
        - For OKX BTC-USDT-SWAP (`is_contract=True, contract_val=0.01, lot_size=1`):
          `qty_base = 0.027 BTC` -> `exchange_size = 2` contracts, `actual_base_qty = 0.02 BTC`.
        - For Spot or Binance USDT-M (`is_contract=False, contract_val=1, lot_size=0.001`):
          `qty_base = 0.0279 BTC` -> `exchange_size = 0.027`, `actual_base_qty = 0.027 BTC`.
    """
    if qty_base <= Decimal("0"):
        if strict_min_check:
            raise PrecisionConstraintError(f"Order qty_base must be > 0, got {qty_base}")
        return Decimal("0"), Decimal("0")

    raw_size = qty_base / meta.contract_val if meta.is_contract else qty_base
    aligned_size = truncate_to_step(raw_size, meta.lot_size)
    actual_base_qty = aligned_size * meta.contract_val if meta.is_contract else aligned_size

    if aligned_size < meta.min_size:
        if strict_min_check:
            raise PrecisionConstraintError(
                f"{meta.symbol}: aligned size {aligned_size} < min_size {meta.min_size} "
                f"(from qty_base={qty_base}, contract_val={meta.contract_val})"
            )
        return Decimal("0"), Decimal("0")

    if ref_price is not None and meta.min_notional > Decimal("0"):
        notional = actual_base_qty * ref_price
        if notional < meta.min_notional:
            if strict_min_check:
                raise PrecisionConstraintError(
                    f"{meta.symbol}: notional {notional} < min_notional {meta.min_notional}"
                )
            return Decimal("0"), Decimal("0")

    return aligned_size, actual_base_qty


def exchange_size_to_base_qty(exchange_size: Decimal, meta: InstrumentMeta) -> Decimal:
    """Convert exchange-native size (contracts or coins) back into normalized `qty_base`."""
    return exchange_size * meta.contract_val if meta.is_contract else exchange_size


def paired_order_increment(spot: InstrumentMeta, perp: InstrumentMeta) -> Decimal:
    steps = [exchange_size_to_base_qty(m.lot_size, m) for m in (spot, perp)]
    if min(steps) <= 0:
        raise ValueError("Invalid instrument order increment")
    scale = Decimal(10) ** max(0, *(-s.as_tuple().exponent for s in steps))
    return Decimal(lcm(*(int(s*scale) for s in steps))) / scale


def compute_net_fill_delta(
    fill: FillEvent | OrderState,
    base_ccy: str,
    *,
    compensate_base_fee: bool = True,
) -> Decimal:
    """
    Compute exact net base-asset inventory delta from a `FillEvent`.

    Why this matters in live trading:
    When buying Spot BTC-USDT without VIP/OKB/BNB fee deduction, exchanges deduct the fee
    directly from the received BTC (e.g. buy 0.1000 BTC, fee = +0.0001 BTC -> net +0.0999 BTC).
    If we don't track net inventory delta, after 100 slices we accumulate a naked short Perp bias!
    """
    if isinstance(fill, OrderState):
        qty, fee = fill.filled_qty_base, fill.fee_paid
    else:
        qty, fee = fill.fill_qty_base, fill.fee
    gross_signed = qty if fill.side == OrderSide.BUY else -qty
    if compensate_base_fee and fill.fee_ccy.upper() == base_ccy.upper():
        return gross_signed - fee
    return gross_signed


def clamp_market_order_qty_base(
    qty_base: Decimal,
    meta: InstrumentMeta,
    ref_price: Decimal | None,
) -> Decimal:
    """Clamp a market order quantity to exchange max market size and notional limits."""
    if qty_base <= Decimal("0"):
        return Decimal("0")
    cap_base = qty_base
    if meta.max_market_size is not None and meta.max_market_size > Decimal("0"):
        max_sz_base = exchange_size_to_base_qty(meta.max_market_size, meta)
        cap_base = min(cap_base, max_sz_base)
    if (
        meta.max_market_notional is not None
        and meta.max_market_notional > Decimal("0")
        and ref_price is not None
        and ref_price > Decimal("0")
    ):
        # Leave 1% headroom for price movement between quote and submission.
        max_notional_base = meta.max_market_notional * Decimal("0.99") / ref_price
        cap_base = min(cap_base, max_notional_base)
    _, actual_base = base_qty_to_exchange_size(
        cap_base,
        meta,
        strict_min_check=False,
        ref_price=ref_price,
    )
    return actual_base


def rebalance_market_batches(
    qty_base: Decimal, meta: InstrumentMeta, ref_price: Decimal,
) -> tuple[Decimal, ...]:
    """Split into valid market sizes, distributing lots to avoid a dust last order."""
    size, _ = base_qty_to_exchange_size(qty_base, meta, ref_price=ref_price)
    cap = size
    if meta.max_market_size is not None and meta.max_market_size > Decimal("0"):
        cap = min(cap, meta.max_market_size)
    if meta.max_market_notional is not None and meta.max_market_notional > Decimal("0"):
        if ref_price <= Decimal("0"):
            raise ValueError("无法获取有效参考价格，禁止拆分市价单")
        # Leave 1% room for price movement between quote and submission.
        cap_base = meta.max_market_notional * Decimal("0.99") / ref_price
        cap = min(cap, cap_base / meta.contract_val if meta.is_contract else cap_base)
    cap = truncate_to_step(cap, meta.lot_size)
    if cap < meta.min_size or cap <= Decimal("0"):
        raise ValueError("市价单上限低于最小下单数量，无法执行拉平")
    count = int((size / cap).to_integral_value(rounding=ROUND_CEILING))
    lots, extra = divmod(int(size / meta.lot_size), count)
    multiplier = meta.contract_val if meta.is_contract else Decimal("1")
    batches = tuple(
        (Decimal(lots) + (1 if i < extra else 0)) * meta.lot_size * multiplier
        for i in range(count)
    )
    for qty in batches:
        try:
            base_qty_to_exchange_size(qty, meta, ref_price=ref_price)
        except PrecisionConstraintError as exc:
            raise ValueError(f"市价单分批数量低于最小下单门槛: {exc}") from exc
    return batches
