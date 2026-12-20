"""
Taker Hedger: executes immediate Market or Slippage-Capped Aggressive IOC orders
on the Taker leg whenever `ExposureAccumulator` fires a `HedgeDecision`.
"""

import asyncio
from collections.abc import Awaitable, Callable
from decimal import Decimal
import uuid

from funding_arb.config.schema import HedgingConfig
from funding_arb.core.enums import LegRole, OrderPurpose, OrderSide, OrderType, TakerOrderMode
from funding_arb.core.exceptions import (
    GatewayError,
    LeggingEmergencyError,
    OrderNotFoundError,
    OrderOutcomeUnknownError,
)
from funding_arb.core.precision import clamp_market_order_qty_base, round_price_to_tick
from funding_arb.core.types import (
    InstrumentMeta,
    LegSpec,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    now_ms,
)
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
        return round_price_to_tick(raw_cap, meta.tick_size, OrderSide.BUY, aggressive=False)

    raw_cap = book.best_bid.price * (Decimal("1") - slip_factor)
    return round_price_to_tick(raw_cap, meta.tick_size, OrderSide.SELL, aggressive=False)


class TakerHedger:
    """Dispatches Taker hedge orders with in-flight locking and bounded retry recovery."""

    def __init__(
        self,
        gateway: BaseExchangeGateway,
        taker_leg: LegSpec,
        taker_meta: InstrumentMeta,
        accumulator: ExposureAccumulator,
        config: HedgingConfig,
        *,
        on_order_intent: Callable[[OrderRequest], Awaitable[None]] | None = None,
        on_order_update: Callable[[OrderState], Awaitable[None]] | None = None,
        on_order_rejected: Callable[[OrderRequest, Exception], Awaitable[None]] | None = None,
        on_order_unknown: Callable[[OrderRequest, Exception], Awaitable[None]] | None = None,
        verify_order: Callable[[OrderRequest], Awaitable[OrderState | None]] | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.gateway = gateway
        self.taker_leg = taker_leg
        self.taker_meta = taker_meta
        self.accumulator = accumulator
        self.config = config
        self.on_order_intent = on_order_intent
        self.on_order_update = on_order_update
        self.on_order_rejected = on_order_rejected
        self.on_order_unknown = on_order_unknown
        self.verify_order = verify_order
        self._clock_ms = clock_ms or now_ms

    def _resolve_market_ref_price(
        self,
        taker_book: OrderBookSnapshot | None,
        ref_price: Decimal | None,
    ) -> Decimal | None:
        if ref_price is not None and ref_price > Decimal("0"):
            return ref_price
        if taker_book is None:
            return None
        if self.taker_leg.side == OrderSide.BUY and taker_book.best_ask is not None:
            return taker_book.best_ask.price
        if self.taker_leg.side == OrderSide.SELL and taker_book.best_bid is not None:
            return taker_book.best_bid.price
        return taker_book.mid_price

    def build_hedge_request(
        self,
        qty_base: Decimal,
        taker_book: OrderBookSnapshot | None = None,
        *,
        force_market: bool = False,
        ref_price: Decimal | None = None,
    ) -> OrderRequest:
        cl_ord_id = f"hdg{uuid.uuid4().hex[:20]}"
        eff_qty = qty_base
        if force_market or self.config.taker_order_type == TakerOrderMode.MARKET:
            ord_type = OrderType.MARKET
            price = None
            has_cap = (
                (self.taker_meta.max_market_size is not None and self.taker_meta.max_market_size > Decimal("0"))
                or (self.taker_meta.max_market_notional is not None and self.taker_meta.max_market_notional > Decimal("0"))
            )
            if has_cap:
                eff_ref = self._resolve_market_ref_price(taker_book, ref_price)
                eff_qty = clamp_market_order_qty_base(qty_base, self.taker_meta, eff_ref)
                if eff_qty <= Decimal("0"):
                    raise LeggingEmergencyError(
                        f"Taker 市价单上限低于最小下单门槛，无法执行对冲: {self.taker_meta.symbol} qty={qty_base}"
                    )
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
            qty_base=eff_qty,
            price=price,
            margin_mode=self.taker_leg.margin_mode,
            reduce_only=self.taker_leg.reduce_only,
            auto_borrow_repay=self.taker_leg.auto_borrow_repay,
            tag="arbtaker",
        )

    async def _verify_unknown_order(self, req: OrderRequest) -> OrderState | None:
        if self.verify_order is not None:
            return await self.verify_order(req)
        try:
            return await self.gateway.get_order(
                req.symbol,
                req.inst_type,
                client_order_id=req.client_order_id,
            )
        except (OrderNotFoundError, GatewayError):
            return None

    async def execute_hedge(
        self,
        qty_base: Decimal,
        taker_book: OrderBookSnapshot | None = None,
        *,
        force_market: bool = False,
        ref_price: Decimal | None = None,
    ) -> OrderState:
        """
        Persist intent & lock `qty_base` before placing Taker order.
        - Definite rejections (`outcome_unknown=False`): release lock and retry if retryable.
        - Ambiguous outcomes (`outcome_unknown=True`): keep original lock/clOrdId, query original
          order, and raise `OrderOutcomeUnknownError` if still unconfirmed (never send duplicates).
        - Raises `LeggingEmergencyError` if all retries are definitely rejected.
        """
        last_err: Exception | None = None
        for attempt in range(1, self.config.max_hedge_retries + 1):
            req = self.build_hedge_request(
                qty_base=qty_base,
                taker_book=taker_book,
                force_market=force_market,
                ref_price=ref_price,
            )
            locked_qty = req.qty_base
            if self.on_order_intent is not None:
                await self.on_order_intent(req)
            self.accumulator.lock_in_flight_hedge(
                req.client_order_id,
                locked_qty,
                ts_ms=self._clock_ms(),
                unknown_outcome=False,
            )
            try:
                order_state = await self.gateway.place_order(req)
                if self.on_order_update is not None:
                    await self.on_order_update(order_state)
                if order_state.filled_qty_base > Decimal("0"):
                    self.accumulator.apply_order_snapshot(
                        order_state,
                        leg_type=self.taker_leg.leg_type,
                        leg_role=LegRole.TAKER,
                        purpose=OrderPurpose.TAKER,
                    )
                if order_state.status.is_terminal:
                    self.accumulator.release_in_flight_hedge(req.client_order_id)
                return order_state
            except GatewayError as exc:
                if exc.outcome_unknown:
                    self.accumulator.update_in_flight_hedge(
                        req.client_order_id,
                        locked_qty,
                        unknown_outcome=True,
                    )
                    if self.on_order_unknown is not None:
                        await self.on_order_unknown(req, exc)

                    verified = await self._verify_unknown_order(req)
                    if verified is not None:
                        if verified.filled_qty_base > Decimal("0"):
                            self.accumulator.apply_order_snapshot(
                                verified,
                                leg_type=self.taker_leg.leg_type,
                                leg_role=LegRole.TAKER,
                                purpose=OrderPurpose.TAKER,
                            )
                        if verified.status.is_terminal:
                            self.accumulator.release_in_flight_hedge(req.client_order_id)
                        else:
                            rem = max(Decimal("0"), locked_qty - verified.filled_qty_base)
                            self.accumulator.update_in_flight_hedge(
                                req.client_order_id,
                                rem,
                                unknown_outcome=False,
                            )
                        if self.on_order_update is not None:
                            await self.on_order_update(verified)
                        return verified

                    raise OrderOutcomeUnknownError(
                        f"Taker order {req.client_order_id} submission outcome unknown: {exc}",
                        client_order_id=req.client_order_id,
                        code=exc.code,
                    ) from exc

                self.accumulator.release_in_flight_hedge(req.client_order_id)
                if self.on_order_rejected is not None:
                    await self.on_order_rejected(req, exc)
                last_err = exc
                if not exc.retryable:
                    break
                if attempt < self.config.max_hedge_retries:
                    await asyncio.sleep((self.config.retry_backoff_ms / 1000.0) * attempt)

        raise LeggingEmergencyError(
            f"Taker hedge failed after retries for {qty_base} {self.taker_meta.base_ccy}: {last_err}"
        ) from last_err
