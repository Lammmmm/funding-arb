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
    unclear: bool = False  # Whether an order may have traded more than is known.

    @property
    def filled_qty_base(self) -> Decimal:
        return sum((o.filled_qty_base for o in self.orders), Decimal("0"))

    def change_base(self, ccy: str) -> Decimal | None:
        """By how much the position has grown, negative if it shrank. None: that is not clear."""
        if self.unclear or any(
            o.filled_qty_base and o.inst_type != InstrumentType.PERP and not o.fee_ccy
            for o in self.orders
        ):
            return None
        return sum((
            (o.filled_qty_base if o.side == OrderSide.BUY else -o.filled_qty_base)
            - (o.fee_paid if o.fee_ccy == ccy else 0)  # Taken from the coins.
            for o in self.orders), Decimal("0"))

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
            return RebalanceExecution(
                tuple(orders), f"后续订单 {req.client_order_id} 提交失败或状态待确认，已停止拉平，请核对持仓。{exc}",
                unclear=exc.outcome_unknown,
            )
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
                unclear=True,
            )
        if order.status != OrderStatus.FILLED or order.filled_qty_base != qty:
            return RebalanceExecution(tuple(orders), "市价单未足量成交，已停止后续批次，请核对持仓")
    return RebalanceExecution(tuple(orders))
