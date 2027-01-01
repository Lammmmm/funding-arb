"""Sequential market execution for manual portfolio rebalancing."""

import asyncio
from dataclasses import dataclass, replace
from decimal import Decimal
from uuid import uuid4

from funding_arb.core.enums import InstrumentType, OrderSide, OrderStatus
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import InstrumentMeta, OrderRequest, OrderState
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.core.precision import rebalance_market_batches


@dataclass(frozen=True)
class RebalanceExecution:
    orders: tuple[OrderState, ...]
    warning: str | None = None

    @property
    def filled_qty_base(self) -> Decimal:
        return sum((o.filled_qty_base for o in self.orders), Decimal("0"))

    def bought_base(self, ccy: str) -> Decimal | None:
        """How much a purchase added to the position. None: it was none, or that is not clear."""
        if self.warning or any(
            o.side != OrderSide.BUY or o.inst_type != InstrumentType.PERP and not o.fee_ccy
            for o in self.orders
        ):
            return None
        fees = (o.fee_paid for o in self.orders if o.fee_ccy == ccy)  # Taken from the coins.
        return self.filled_qty_base - sum(fees, Decimal("0"))

    @property
    def status(self) -> str:
        if any(not o.status.is_terminal for o in self.orders):
            return "open"
        if self.warning:
            return "partially_filled" if self.filled_qty_base > 0 else "failed"
        return "filled"


async def execute_rebalance_market(
    gateway: BaseExchangeGateway,
    request: OrderRequest,
    meta: InstrumentMeta,
    *,
    settlement_timeout_sec: float = 10,
    poll_interval_sec: float = 0.2,
) -> RebalanceExecution:
    """Wait for each fill before sending another batch. Never replay an uncertain write."""
    batches = rebalance_market_batches(request.qty_base, meta, request.price or Decimal("0"))
    orders: list[OrderState] = []
    for qty in batches:
        req = replace(request, client_order_id=f"rbl{uuid4().hex[:20]}", qty_base=qty)
        try:
            order = await gateway.place_order(req)
        except GatewayError as exc:
            if not orders:
                raise
            return RebalanceExecution(tuple(orders), f"后续订单 {req.client_order_id} 提交失败或状态待确认，已停止拉平，请核对持仓。{exc}")
        orders.append(order)
        try:
            async with asyncio.timeout(settlement_timeout_sec):
                while not order.status.is_terminal:
                    order = await gateway.get_order(
                        req.symbol, req.inst_type,
                        client_order_id=req.client_order_id,
                        exchange_order_id=order.exchange_order_id or None,
                    )
                    orders[-1] = order
                    if not order.status.is_terminal:
                        await asyncio.sleep(poll_interval_sec)
        except (TimeoutError, GatewayError) as exc:
            return RebalanceExecution(
                tuple(orders), f"订单 {req.client_order_id} 成交状态待确认，已停止后续批次，请核对持仓。{exc}",
            )
        if order.status != OrderStatus.FILLED or order.filled_qty_base != qty:
            return RebalanceExecution(tuple(orders), "市价单未足量成交，已停止后续批次，请核对持仓")
    return RebalanceExecution(tuple(orders))
