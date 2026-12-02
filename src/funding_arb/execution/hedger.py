"""
Taker Hedger: executes immediate Market or Slippage-Capped Aggressive IOC orders
on the Taker leg whenever `ExposureAccumulator` fires a `HedgeDecision`.
"""

import asyncio
from decimal import Decimal
import uuid

from funding_arb.config.schema import HedgingConfig
from funding_arb.core.enums import OrderSide, OrderType, TakerOrderMode
from funding_arb.core.exceptions import GatewayError, LeggingEmergencyError
from funding_arb.core.precision import round_price_to_tick
from funding_arb.core.types import InstrumentMeta, LegSpec, OrderBookSnapshot, OrderRequest, OrderState
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.gateways.base import BaseExchangeGateway

BPS_DIVISOR = Decimal("10000")


def compute_aggressive_ioc_price(
    book: OrderBookSnapshot,
    side: OrderSide,
    max_slippage_bps: Decimal,
    meta: InstrumentMeta,
) -> Decimal:
    """
    Compute worst-case limit price for an `AGGRESSIVE_IOC` order (synthetic slippage-capped market order).
    """
    if book.best_bid is None or book.best_ask is None:
        raise ValueError(f"Cannot compute IOC price: empty order book for {meta.symbol}")

    slip_factor = max_slippage_bps / BPS_DIVISOR
    if side == OrderSide.BUY:
        raw_cap = book.best_ask.price * (Decimal("1") + slip_factor)
        return round_price_to_tick(raw_cap, meta.tick_size, OrderSide.BUY, aggressive=True)

    raw_cap = book.best_bid.price * (Decimal("1") - slip_factor)
    return round_price_to_tick(raw_cap, meta.tick_size, OrderSide.SELL, aggressive=True)


class TakerHedger:
    """Dispatches Taker hedge orders with in-flight locking and bounded retry recovery."""

    def __init__(
        self,
        gateway: BaseExchangeGateway,
        taker_leg: LegSpec,
        taker_meta: InstrumentMeta,
        accumulator: ExposureAccumulator,
        config: HedgingConfig,
    ) -> None:
        self.gateway = gateway
        self.taker_leg = taker_leg
        self.taker_meta = taker_meta
        self.accumulator = accumulator
        self.config = config

    def build_hedge_request(
        self,
        qty_base: Decimal,
        taker_book: OrderBookSnapshot | None = None,
    ) -> OrderRequest:
        cl_ord_id = f"hdg{uuid.uuid4().hex[:20]}"
        if self.config.taker_order_type == TakerOrderMode.MARKET:
            ord_type = OrderType.MARKET
            price = None
        else:
            if taker_book is None:
                raise ValueError("taker_book required for AGGRESSIVE_IOC hedge orders")
            ord_type = OrderType.IOC
            price = compute_aggressive_ioc_price(
                taker_book,
                self.taker_leg.side,
                self.config.max_slippage_bps,
                self.taker_meta,
            )

        return OrderRequest(
            client_order_id=cl_ord_id,
            venue=self.gateway.capabilities.venue,
            symbol=self.taker_leg.symbol,
            inst_type=self.taker_leg.inst_type,
            side=self.taker_leg.side,
            order_type=ord_type,
            qty_base=qty_base,
            price=price,
            margin_mode=self.taker_leg.margin_mode,
            reduce_only=self.taker_leg.reduce_only,
            auto_borrow_repay=self.taker_leg.auto_borrow_repay,
            tag="arb_taker",
        )

    async def execute_hedge(
        self,
        qty_base: Decimal,
        taker_book: OrderBookSnapshot | None = None,
    ) -> OrderState:
        """
        Lock `qty_base` in accumulator, place Taker order, and retry transient failures.
        Raises `LeggingEmergencyError` if all retries fail so engine triggers risk protection.
        """
        last_err: Exception | None = None
        for attempt in range(1, self.config.max_hedge_retries + 1):
            req = self.build_hedge_request(qty_base=qty_base, taker_book=taker_book)
            self.accumulator.lock_in_flight_hedge(req.client_order_id, qty_base)
            try:
                order_state = await self.gateway.place_order(req)
                if order_state.status.is_terminal:
                    self.accumulator.release_in_flight_hedge(req.client_order_id)
                return order_state
            except GatewayError as exc:
                self.accumulator.release_in_flight_hedge(req.client_order_id)
                last_err = exc
                if not exc.retryable:
                    break
                await asyncio.sleep((self.config.retry_backoff_ms / 1000.0) * attempt)

        raise LeggingEmergencyError(
            f"Taker hedge failed after retries for {qty_base} {self.taker_meta.base_ccy}: {last_err}"
        ) from last_err
