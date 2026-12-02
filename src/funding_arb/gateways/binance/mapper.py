"""
Binance payload & response mapper skeleton (Phase 2).

Key Binance differences vs OKX already accounted for in `OrderRequest`:
1. Binance USD-M Perp (`BTCUSDT`) places orders directly in base coin (`quantity`), NOT contracts!
   (`InstrumentMeta.is_contract = False`, `contract_val = Decimal("1")`).
2. Post-Only on Binance uses `timeInForce="GTX"` with `type="LIMIT"`.
3. Spot/Margin negative arbitrage under Portfolio Margin uses `/papi/v1/margin/order` with
   `sideEffectType="AUTO_BORROW_REPAY"` so shorting & covering automatically borrow/repay coins.
4. Spot Market BUY uses `quantity` (base coin) — NEVER `quoteOrderQty` — to match `qty_base`.
"""

from decimal import Decimal
from typing import Any

from funding_arb.core.enums import InstrumentType, OrderSide, OrderType
from funding_arb.core.precision import base_qty_to_exchange_size, round_price_to_tick
from funding_arb.core.types import InstrumentMeta, OrderRequest


def build_binance_order_payload(req: OrderRequest, meta: InstrumentMeta) -> dict[str, Any]:
    """Build normalized Binance REST order parameters (Spot / PAPI Margin / USD-M Futures)."""
    exch_size, _ = base_qty_to_exchange_size(
        req.qty_base, meta, strict_min_check=True, ref_price=req.price
    )

    payload: dict[str, Any] = {
        "symbol": req.symbol,
        "side": "BUY" if req.side == OrderSide.BUY else "SELL",
        "quantity": format(exch_size.normalize(), "f"),
        "newClientOrderId": req.client_order_id,
    }

    if req.order_type == OrderType.MARKET:
        payload["type"] = "MARKET"
    else:
        if req.price is None:
            raise ValueError(f"Price required for order_type={req.order_type}")
        is_aggressive = req.order_type in {OrderType.IOC, OrderType.FOK}
        px = round_price_to_tick(req.price, meta.tick_size, req.side, aggressive=is_aggressive)
        payload["type"] = "LIMIT"
        payload["price"] = format(px.normalize(), "f")
        if req.order_type == OrderType.POST_ONLY:
            # Spot uses LIMIT_MAKER; Futures / PAPI UM uses LIMIT + GTX
            if req.inst_type == InstrumentType.PERP:
                payload["timeInForce"] = "GTX"
            else:
                payload["type"] = "LIMIT_MAKER"
        elif req.order_type == OrderType.IOC:
            payload["timeInForce"] = "IOC"
        elif req.order_type == OrderType.FOK:
            payload["timeInForce"] = "FOK"
        else:
            payload["timeInForce"] = "GTC"

    if req.inst_type == InstrumentType.MARGIN and req.auto_borrow_repay:
        payload["sideEffectType"] = "AUTO_BORROW_REPAY"

    if req.inst_type == InstrumentType.PERP and req.reduce_only:
        payload["reduceOnly"] = "true"

    return payload
