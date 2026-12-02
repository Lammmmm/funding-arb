"""
OKX V5 payload & response mapper.

Handles OKX's critical nuances so strategy/execution layers never touch raw strings:
1. `SPOT` market BUY orders default to quote currency (`USDT`) on OKX unless `tgtCcy="base_ccy"`.
2. `SWAP` orders use contract count (`sz = qty_base / ctVal`), NOT base coin quantity.
3. Negative arbitrage (spot shorting) in Multi-Currency / Portfolio Margin uses `instType="MARGIN"`
   (or `SPOT` with `tdMode="cross"` auto-borrow enabled) with `ccy="USDT"` / base margin rules.
"""

from decimal import Decimal
from typing import Any

from funding_arb.core.enums import (
    InstrumentType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.precision import base_qty_to_exchange_size, round_price_to_tick
from funding_arb.core.types import InstrumentMeta, OrderRequest


OKX_INST_TYPE_MAP: dict[InstrumentType, str] = {
    InstrumentType.SPOT: "SPOT",
    InstrumentType.MARGIN: "MARGIN",
    InstrumentType.PERP: "SWAP",
}

OKX_ORD_TYPE_MAP: dict[OrderType, str] = {
    OrderType.LIMIT: "limit",
    OrderType.POST_ONLY: "post_only",
    OrderType.MARKET: "market",
    OrderType.IOC: "ioc",
    OrderType.FOK: "fok",
}

OKX_STATE_MAP: dict[str, OrderStatus] = {
    "live": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELED,
    "mmp_canceled": OrderStatus.CANCELED,
}


def build_okx_order_payload(req: OrderRequest, meta: InstrumentMeta) -> dict[str, Any]:
    """
    Build an exact OKX V5 `POST /api/v5/trade/order` JSON payload from `OrderRequest`.
    Ready for live/demo integration in WP-01.
    """
    exch_size, _ = base_qty_to_exchange_size(
        req.qty_base, meta, strict_min_check=True, ref_price=req.price
    )

    if req.inst_type == InstrumentType.SPOT and not req.auto_borrow_repay:
        td_mode = "cash"
    else:
        td_mode = "cross" if req.margin_mode == MarginMode.CROSS else "isolated"

    payload: dict[str, Any] = {
        "instId": req.symbol,
        "tdMode": td_mode,
        "clOrdId": req.client_order_id,
        "side": req.side.value,
        "ordType": OKX_ORD_TYPE_MAP[req.order_type],
        "sz": format(exch_size.normalize(), "f"),
    }

    # CRITICAL PITFALL GUARD: Force base_ccy sizing on OKX Spot Market orders!
    if req.inst_type == InstrumentType.SPOT and req.order_type == OrderType.MARKET:
        payload["tgtCcy"] = "base_ccy"

    # Margin currency specification when trading spot-margin (negative arb borrow/repay)
    if req.inst_type == InstrumentType.MARGIN:
        payload["ccy"] = meta.quote_ccy

    if req.reduce_only and req.inst_type in {InstrumentType.PERP, InstrumentType.MARGIN}:
        payload["reduceOnly"] = True

    if req.order_type in {OrderType.LIMIT, OrderType.POST_ONLY, OrderType.IOC, OrderType.FOK}:
        if req.price is None:
            raise ValueError(f"Price required for order_type={req.order_type}")
        is_aggressive = req.order_type in {OrderType.IOC, OrderType.FOK}
        px = round_price_to_tick(req.price, meta.tick_size, req.side, aggressive=is_aggressive)
        payload["px"] = format(px.normalize(), "f")

    if req.tag:
        payload["tag"] = req.tag[:16]

    return payload


def parse_okx_instrument_meta(raw: dict[str, Any], inst_type: InstrumentType) -> InstrumentMeta:
    """Parse an entry from OKX `GET /api/v5/public/instruments` into `InstrumentMeta`."""
    is_contract = inst_type == InstrumentType.PERP
    ct_val = Decimal(raw["ctVal"]) if is_contract and raw.get("ctVal") else Decimal("1")
    base_ccy = raw.get("ctValCcy") or raw.get("baseCcy") or ""
    quote_ccy = raw.get("settleCcy") or raw.get("quoteCcy") or "USDT"

    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol=raw["instId"],
        inst_type=inst_type,
        base_ccy=base_ccy,
        quote_ccy=quote_ccy,
        tick_size=Decimal(raw["tickSz"]),
        lot_size=Decimal(raw["lotSz"]),
        min_size=Decimal(raw["minSz"]),
        min_notional=Decimal("0"),
        is_contract=is_contract,
        contract_val=ct_val,
        max_market_size=Decimal(raw["maxMktSz"]) if raw.get("maxMktSz") else None,
    )
