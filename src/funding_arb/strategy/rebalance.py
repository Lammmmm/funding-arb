"""Pure Decimal planner for dual-leg delta rebalance (add-leg or reduce-leg)."""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.core.enums import (
    ArbDirection,
    InstrumentType,
    LegType,
    MarginMode,
    OrderSide,
)
from funding_arb.core.exceptions import PrecisionConstraintError
from funding_arb.core.precision import base_qty_to_exchange_size
from funding_arb.core.types import InstrumentMeta

_ZERO = Decimal("0")


@dataclass(frozen=True, slots=True)
class DualLegRebalancePlan:
    """Deterministic single-leg order plan to flatten net delta between spot and perp legs."""

    direction: ArbDirection
    mode: str
    leg_type: LegType
    inst_type: InstrumentType
    symbol: str
    side: OrderSide
    margin_mode: MarginMode
    reduce_only: bool
    auto_borrow_repay: bool
    qty_base: Decimal
    exchange_size: Decimal
    ref_price: Decimal
    estimated_notional_usdt: Decimal
    current_spot_base: Decimal
    current_perp_base: Decimal
    current_net_delta_base: Decimal
    current_net_delta_usdt: Decimal
    projected_net_delta_base: Decimal
    projected_net_delta_usdt: Decimal
    action_label: str


def plan_dual_leg_rebalance(
    *,
    direction: ArbDirection,
    mode: str,
    spot_symbol: str,
    perp_symbol: str,
    spot_base: Decimal,
    perp_base: Decimal,
    spot_meta: InstrumentMeta,
    perp_meta: InstrumentMeta,
    ref_price: Decimal,
) -> DualLegRebalancePlan:
    """
    Build a dual-leg rebalance order plan for either `mode="add"` (top up the smaller leg)
    or `mode="reduce"` (trim the larger leg) across all 4 arbitrage exposure states.
    """
    norm_mode = mode.strip().lower()
    if norm_mode not in {"add", "reduce"}:
        raise ValueError(f"Unsupported rebalance mode: {mode!r}; expected 'add' or 'reduce'")
    if ref_price <= _ZERO:
        raise ValueError("无法获取有效参考价格，禁止生成拉平计划")

    net_delta = spot_base + perp_base
    delta_abs = abs(net_delta)
    if delta_abs <= _ZERO:
        raise ValueError("双腿净敞口已为 0，无需拉平")

    if direction == ArbDirection.NEGATIVE and net_delta < _ZERO:
        # Spot short liability > Perp long
        if norm_mode == "add":
            leg_type = LegType.PERP
            inst_type = InstrumentType.PERP
            symbol = perp_symbol
            side = OrderSide.BUY
            margin_mode = MarginMode.CROSS
            reduce_only = False
            auto_borrow_repay = False
            raw_qty = delta_abs
            leg_meta = perp_meta
            action_label = "永续加多补齐"
        else:
            leg_type = LegType.SPOT
            inst_type = InstrumentType.MARGIN
            symbol = spot_symbol
            side = OrderSide.BUY
            margin_mode = MarginMode.CROSS
            reduce_only = True
            auto_borrow_repay = True
            raw_qty = min(delta_abs, max(_ZERO, -spot_base))
            leg_meta = spot_meta
            action_label = "现货买回还币减仓"
    elif direction == ArbDirection.NEGATIVE and net_delta > _ZERO:
        # Perp long > Spot short liability
        if norm_mode == "add":
            leg_type = LegType.SPOT
            inst_type = InstrumentType.MARGIN
            symbol = spot_symbol
            side = OrderSide.SELL
            margin_mode = MarginMode.CROSS
            reduce_only = False
            auto_borrow_repay = True
            raw_qty = delta_abs
            leg_meta = spot_meta
            action_label = "现货借币加空补齐"
        else:
            leg_type = LegType.PERP
            inst_type = InstrumentType.PERP
            symbol = perp_symbol
            side = OrderSide.SELL
            margin_mode = MarginMode.CROSS
            reduce_only = True
            auto_borrow_repay = False
            raw_qty = min(delta_abs, max(_ZERO, perp_base))
            leg_meta = perp_meta
            action_label = "永续减多拉平"
    elif direction == ArbDirection.POSITIVE and net_delta > _ZERO:
        # Spot long > Perp short
        if norm_mode == "add":
            leg_type = LegType.PERP
            inst_type = InstrumentType.PERP
            symbol = perp_symbol
            side = OrderSide.SELL
            margin_mode = MarginMode.CROSS
            reduce_only = False
            auto_borrow_repay = False
            raw_qty = delta_abs
            leg_meta = perp_meta
            action_label = "永续加空补齐"
        else:
            leg_type = LegType.SPOT
            inst_type = InstrumentType.SPOT
            symbol = spot_symbol
            side = OrderSide.SELL
            margin_mode = MarginMode.CASH
            reduce_only = False
            auto_borrow_repay = False
            raw_qty = min(delta_abs, max(_ZERO, spot_base))
            leg_meta = spot_meta
            action_label = "现货卖出减仓"
    else:
        # POSITIVE and net_delta < 0 (Perp short > Spot long)
        if norm_mode == "add":
            leg_type = LegType.SPOT
            inst_type = InstrumentType.SPOT
            symbol = spot_symbol
            side = OrderSide.BUY
            margin_mode = MarginMode.CASH
            reduce_only = False
            auto_borrow_repay = False
            raw_qty = delta_abs
            leg_meta = spot_meta
            action_label = "现货加买补齐"
        else:
            leg_type = LegType.PERP
            inst_type = InstrumentType.PERP
            symbol = perp_symbol
            side = OrderSide.BUY
            margin_mode = MarginMode.CROSS
            reduce_only = True
            auto_borrow_repay = False
            raw_qty = min(delta_abs, max(_ZERO, -perp_base))
            leg_meta = perp_meta
            action_label = "永续平空减仓"

    if raw_qty <= _ZERO:
        raise ValueError(f"当前无可操作持仓执行「{action_label}」")

    try:
        exchange_size, actual_base = base_qty_to_exchange_size(
            raw_qty, leg_meta, strict_min_check=True, ref_price=ref_price
        )
    except PrecisionConstraintError as exc:
        raise ValueError(f"拉平数量低于交易所最小下单门槛或精度要求: {exc}") from exc

    signed_delta = actual_base if side == OrderSide.BUY else -actual_base
    projected_net_delta = net_delta + signed_delta

    return DualLegRebalancePlan(
        direction=direction,
        mode=norm_mode,
        leg_type=leg_type,
        inst_type=inst_type,
        symbol=symbol,
        side=side,
        margin_mode=margin_mode,
        reduce_only=reduce_only,
        auto_borrow_repay=auto_borrow_repay,
        qty_base=actual_base,
        exchange_size=exchange_size,
        ref_price=ref_price,
        estimated_notional_usdt=actual_base * ref_price,
        current_spot_base=spot_base,
        current_perp_base=perp_base,
        current_net_delta_base=net_delta,
        current_net_delta_usdt=net_delta * ref_price,
        projected_net_delta_base=projected_net_delta,
        projected_net_delta_usdt=projected_net_delta * ref_price,
        action_label=action_label,
    )
