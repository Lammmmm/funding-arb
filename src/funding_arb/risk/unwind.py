"""Emergency Unwind & Legging Recovery handler."""

from collections.abc import Awaitable, Callable, Sequence
from contextlib import suppress
from decimal import Decimal
import uuid

from loguru import logger

from funding_arb.core.enums import InstrumentType, OrderSide, OrderType
from funding_arb.core.exceptions import OrderNotFoundError
from funding_arb.core.precision import base_qty_to_exchange_size
from funding_arb.core.types import (
    LegSpec,
    OrderRequest,
    OrderState,
    OwnedOrderRef,
    SpotBalanceSnapshot,
)
from funding_arb.gateways.base import BaseExchangeGateway


def compute_safe_unwind_delta(
    confirmed_net_base: Decimal,
    unresolved_taker_signed_base: Decimal,
) -> Decimal:
    """
    Compute the net base exposure that is safe to unwind immediately while accounting for
    unresolved/unknown Taker orders that may still fill on the exchange.

    Prevents an emergency unwind order and a late Taker fill from combining into a
    reversed net position.
    """
    if confirmed_net_base == Decimal("0"):
        return Decimal("0")
    projected = confirmed_net_base + unresolved_taker_signed_base
    if confirmed_net_base > Decimal("0"):
        return projected if projected > Decimal("0") else Decimal("0")
    return projected if projected < Decimal("0") else Decimal("0")


class EmergencyUnwinder:
    """
    Handles critical legging failures when the Taker leg cannot execute or exposure hits hard cap:
    1. Cancels only task-owned open Maker orders immediately (never blanket cancel_all_orders).
    2. Optionally flattens the safe unhedged Maker inventory delta via a reverse Market order
       on the Maker leg to restore Delta neutrality without creating reversed exposure.
    """

    def __init__(self, gateway: BaseExchangeGateway) -> None:
        self.gateway = gateway

    async def flatten_unhedged_delta(
        self,
        maker_leg: LegSpec,
        signed_unhedged_base: Decimal,
        *,
        auto_unwind: bool = True,
        ref_price: Decimal | None = None,
        owned_orders: Sequence[OwnedOrderRef] | None = None,
        on_order_intent: Callable[[OrderRequest], Awaitable[None]] | None = None,
    ) -> OrderState | None:
        """
        Cancel task-owned orders on `maker_leg` and submit a reverse market order
        for `abs(signed_unhedged_base)` if `auto_unwind=True` and quantity is orderable.
        """
        if owned_orders:
            for ref in owned_orders:
                if ref.symbol != maker_leg.symbol or ref.inst_type != maker_leg.inst_type:
                    continue
                with suppress(OrderNotFoundError):
                    try:
                        await self.gateway.cancel_order(
                            ref.symbol,
                            ref.inst_type,
                            client_order_id=ref.client_order_id or None,
                            exchange_order_id=ref.exchange_order_id or None,
                        )
                    except OrderNotFoundError:
                        raise
                    except Exception as exc:
                        logger.warning(
                            f"EmergencyUnwinder failed canceling owned order "
                            f"{ref.client_order_id or ref.exchange_order_id}: {exc}"
                        )

        if not auto_unwind or signed_unhedged_base == Decimal("0"):
            return None

        unwind_side = (
            OrderSide.SELL if signed_unhedged_base > Decimal("0") else OrderSide.BUY
        )
        meta = await self.gateway.get_instrument_meta(maker_leg.symbol, maker_leg.inst_type)
        _, orderable_base = base_qty_to_exchange_size(
            abs(signed_unhedged_base),
            meta,
            strict_min_check=False,
            ref_price=ref_price,
        )
        if orderable_base <= Decimal("0"):
            logger.info(
                f"EmergencyUnwinder skipped reverse market order on {maker_leg.symbol}: "
                f"unhedged={signed_unhedged_base} below exchange min_size"
            )
            return None

        # For OPEN legs (`maker_leg.reduce_only=False`), unwinding reduces the just-opened exposure
        # (`reduce_only=True` on PERP/MARGIN). For CLOSE legs (`maker_leg.reduce_only=True`),
        # unwinding re-establishes hedge neutrality and MUST NOT set `reduce_only=True`.
        reduce_only = (not maker_leg.reduce_only) and (
            maker_leg.inst_type in {InstrumentType.PERP, InstrumentType.MARGIN}
        )
        req = OrderRequest(
            client_order_id=f"unw{uuid.uuid4().hex[:20]}",
            venue=self.gateway.capabilities.venue,
            symbol=maker_leg.symbol,
            inst_type=maker_leg.inst_type,
            side=unwind_side,
            order_type=OrderType.MARKET,
            qty_base=orderable_base,
            margin_mode=maker_leg.margin_mode,
            reduce_only=reduce_only,
            auto_borrow_repay=maker_leg.auto_borrow_repay,
            tag="arbunwind",
        )
        if on_order_intent is not None:
            await on_order_intent(req)
        logger.warning(
            f"EmergencyUnwinder placing reverse MARKET {unwind_side.value.upper()} "
            f"{orderable_base} on {maker_leg.symbol} ({maker_leg.inst_type.value})"
        )
        return await self.gateway.place_order(req)


async def repay_unused_borrowed_asset(
    gateway: BaseExchangeGateway,
    ccy: str,
    *,
    balance: SpotBalanceSnapshot,
    authorized: bool = False,
) -> dict[str, str]:
    """
    Detect borrowed-but-unsold base asset (`cash_balance_base > 0` and `liability_base > 0`,
    so net equity is ~0 rather than a true short) and repay unused principal/interest cleanly.
    """
    ccy_u = ccy.strip().upper()
    liab = balance.liability_base + balance.interest_base
    if liab <= Decimal("0") or balance.cash_balance_base <= Decimal("0"):
        return {
            "ccy": ccy_u,
            "action": "none",
            "repaid_amount": "0",
            "reason": "no_unused_borrowed_balance",
        }
    repayable = min(balance.cash_balance_base, liab)
    if not authorized:
        return {
            "ccy": ccy_u,
            "action": "pending_authorization",
            "repaid_amount": str(repayable),
            "reason": "detected_unused_borrowed_asset_awaiting_repay_authorization",
        }

    repay_fn = getattr(gateway, "spot_manual_borrow_repay", None)
    if callable(repay_fn):
        try:
            await repay_fn(ccy_u, "repay", repayable, authorized=True)
            return {
                "ccy": ccy_u,
                "action": "manual_repaid",
                "repaid_amount": str(repayable),
                "reason": "ok",
            }
        except Exception as exc:
            return {
                "ccy": ccy_u,
                "action": "auto_settled_or_deferred",
                "repaid_amount": "0",
                "reason": str(exc),
            }
    return {
        "ccy": ccy_u,
        "action": "auto_settled_in_unified_margin",
        "repaid_amount": str(repayable),
        "reason": "unified_cross_margin_net_zero",
    }
