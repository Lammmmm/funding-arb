"""
Arbitrage Leg Planner: deterministically maps (ArbDirection x ArbAction x maker_leg)
into concrete Spot/Margin and Perpetual `LegSpec` definitions.
"""

from dataclasses import dataclass

from funding_arb.config.schema import AppConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
)
from funding_arb.core.types import LegSpec


@dataclass(frozen=True, slots=True)
class ArbitrageLegPlan:
    """Resolved two-leg execution blueprint for an arbitrage task."""

    spot_leg: LegSpec
    perp_leg: LegSpec

    @property
    def maker_leg(self) -> LegSpec:
        return self.spot_leg if self.spot_leg.role == LegRole.MAKER else self.perp_leg

    @property
    def taker_leg(self) -> LegSpec:
        return self.perp_leg if self.spot_leg.role == LegRole.MAKER else self.spot_leg


def build_leg_plan(config: AppConfig) -> ArbitrageLegPlan:
    """
    Derive exact order sides, instrument types, borrow/repay flags, and reduce_only rules
    across all 4 quadrants of Funding Rate Arbitrage:

    1. POSITIVE + OPEN  (Funding > 0): BUY Spot       + SELL Perp
    2. POSITIVE + CLOSE (Unwind Pos) : SELL Spot      + BUY Perp (reduce_only)
    3. NEGATIVE + OPEN  (Funding < 0): SELL Margin    + BUY Perp  (auto-borrow base coin)
    4. NEGATIVE + CLOSE (Unwind Neg) : BUY Margin     + SELL Perp (auto-repay + reduce_only)
    """
    direction = config.task.direction
    action = config.task.action
    maker_choice = config.task.maker_leg
    margin_mode = config.exchange.margin_mode

    if direction == ArbDirection.POSITIVE and action == ArbAction.OPEN:
        spot_side = OrderSide.BUY
        perp_side = OrderSide.SELL
        spot_inst_type = InstrumentType.SPOT
        perp_reduce_only = False
        spot_auto_borrow = False
        spot_reduce_only = False

    elif direction == ArbDirection.POSITIVE and action == ArbAction.CLOSE:
        spot_side = OrderSide.SELL
        perp_side = OrderSide.BUY
        spot_inst_type = InstrumentType.SPOT
        perp_reduce_only = True
        spot_auto_borrow = False
        spot_reduce_only = False

    elif direction == ArbDirection.NEGATIVE and action == ArbAction.OPEN:
        # Negative arb requires borrowing base asset via Cross Margin / Unified Account
        spot_side = OrderSide.SELL
        perp_side = OrderSide.BUY
        spot_inst_type = InstrumentType.MARGIN
        perp_reduce_only = False
        spot_auto_borrow = True
        spot_reduce_only = False

    elif direction == ArbDirection.NEGATIVE and action == ArbAction.CLOSE:
        spot_side = OrderSide.BUY
        perp_side = OrderSide.SELL
        spot_inst_type = InstrumentType.MARGIN
        perp_reduce_only = True
        spot_auto_borrow = True
        spot_reduce_only = True

    else:
        raise ValueError(f"Unsupported direction/action combination: {direction} / {action}")

    spot_role = LegRole.MAKER if maker_choice == LegType.SPOT else LegRole.TAKER
    perp_role = LegRole.MAKER if maker_choice == LegType.PERP else LegRole.TAKER

    spot_margin_mode = (
        MarginMode.CASH if spot_inst_type == InstrumentType.SPOT else margin_mode
    )

    spot_leg = LegSpec(
        leg_type=LegType.SPOT,
        role=spot_role,
        inst_type=spot_inst_type,
        symbol=config.task.spot_symbol,
        side=spot_side,
        margin_mode=spot_margin_mode,
        reduce_only=spot_reduce_only,
        auto_borrow_repay=spot_auto_borrow,
    )

    perp_leg = LegSpec(
        leg_type=LegType.PERP,
        role=perp_role,
        inst_type=InstrumentType.PERP,
        symbol=config.task.perp_symbol,
        side=perp_side,
        margin_mode=margin_mode,
        reduce_only=perp_reduce_only,
        auto_borrow_repay=False,
    )

    return ArbitrageLegPlan(spot_leg=spot_leg, perp_leg=perp_leg)
