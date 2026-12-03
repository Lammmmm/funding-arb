"""
OKX V5 payload & response mapper.

Handles OKX's critical nuances so strategy/execution layers never touch raw strings:
1. `SPOT` market BUY orders default to quote currency (`USDT`) on OKX unless `tgtCcy="base_ccy"`.
2. `SWAP` orders use contract count (`sz = qty_base / ctVal`), NOT base coin quantity.
3. Negative arbitrage (spot shorting) in Multi-Currency / Portfolio Margin uses `instType="MARGIN"`
   (or `SPOT` with `tdMode="cross"` auto-borrow enabled) with `ccy="USDT"` / base margin rules.
"""

from decimal import Decimal
import re
from typing import Any

from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.precision import (
    base_qty_to_exchange_size,
    exchange_size_to_base_qty,
    round_price_to_tick,
)
from funding_arb.core.types import (
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FillEvent,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PerpPositionSnapshot,
    PriceLevel,
    SpotBalanceSnapshot,
    now_ms,
)


OKX_INST_TYPE_MAP: dict[InstrumentType, str] = {
    InstrumentType.SPOT: "SPOT",
    InstrumentType.MARGIN: "MARGIN",
    InstrumentType.PERP: "SWAP",
}

OKX_INST_TYPE_REVERSE_MAP: dict[str, InstrumentType] = {
    "SPOT": InstrumentType.SPOT,
    "MARGIN": InstrumentType.MARGIN,
    "SWAP": InstrumentType.PERP,
}

OKX_ORD_TYPE_MAP: dict[OrderType, str] = {
    OrderType.LIMIT: "limit",
    OrderType.POST_ONLY: "post_only",
    OrderType.MARKET: "market",
    OrderType.IOC: "ioc",
    OrderType.FOK: "fok",
}

OKX_ORD_TYPE_REVERSE_MAP: dict[str, OrderType] = {
    "limit": OrderType.LIMIT,
    "post_only": OrderType.POST_ONLY,
    "market": OrderType.MARKET,
    "ioc": OrderType.IOC,
    "fok": OrderType.FOK,
    "optimal_limit_ioc": OrderType.IOC,
}

OKX_STATE_MAP: dict[str, OrderStatus] = {
    "live": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELED,
    "mmp_canceled": OrderStatus.CANCELED,
}


def decimal_to_str(val: Decimal) -> str:
    """Format a Decimal without scientific notation and normalize negative zero."""
    normalized = val.normalize()
    if normalized == Decimal("0"):
        return "0"
    return format(normalized, "f")


_OKX_TAG_PATTERN = re.compile(r"^[A-Za-z0-9]{1,16}$")


def sanitize_okx_tag(raw_tag: str) -> str:
    """Sanitize an order tag to strictly match OKX V5's `^[A-Za-z0-9]{1,16}$` rule."""
    cleaned = re.sub(r"[^A-Za-z0-9]", "", raw_tag)[:16]
    if not cleaned or not _OKX_TAG_PATTERN.fullmatch(cleaned):
        raise ValueError(
            f"Invalid OKX order tag {raw_tag!r}: must contain 1-16 alphanumeric characters"
        )
    return cleaned


def _dec(raw_val: Any, default: str = "0") -> Decimal:
    """Safely parse optional OKX numeric string fields into Decimal."""
    if raw_val is None or raw_val == "":
        return Decimal(default)
    return Decimal(str(raw_val))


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
        "sz": decimal_to_str(exch_size),
    }

    # CRITICAL PITFALL GUARD: Force base_ccy sizing ONLY on OKX SPOT Market orders (no `ccy`!).
    # `MARGIN` orders specify `ccy=quote_ccy`, where OKX already treats `sz` as base currency;
    # sending `tgtCcy` alongside `ccy` on MARGIN orders triggers OKX 51000 conflict.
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
        px = round_price_to_tick(req.price, meta.tick_size, req.side, aggressive=False)
        payload["px"] = decimal_to_str(px)

    if req.tag:
        payload["tag"] = sanitize_okx_tag(req.tag)

    return payload


def build_okx_amend_payload(
    req: AmendOrderRequest,
    meta: InstrumentMeta,
    *,
    side: OrderSide | None = None,
) -> dict[str, Any]:
    """Build an OKX V5 `POST /api/v5/trade/amend-order` payload with tick-aligned price."""
    if not req.client_order_id and not req.exchange_order_id:
        raise ValueError("Either `client_order_id` or `exchange_order_id` is required to amend")

    payload: dict[str, Any] = {
        "instId": req.symbol,
        "cxlOnFail": False,
    }
    if req.exchange_order_id:
        payload["ordId"] = req.exchange_order_id
    if req.client_order_id:
        payload["clOrdId"] = req.client_order_id

    aligned_new_price: Decimal | None = None
    if req.new_price is not None:
        effective_side = side or req.side or OrderSide.BUY
        aligned_new_price = round_price_to_tick(
            req.new_price, meta.tick_size, effective_side, aggressive=False
        )
        payload["newPx"] = decimal_to_str(aligned_new_price)

    if req.new_qty_base is not None:
        exch_size, _ = base_qty_to_exchange_size(
            req.new_qty_base,
            meta,
            strict_min_check=True,
            ref_price=aligned_new_price if aligned_new_price is not None else req.new_price,
        )
        payload["newSz"] = decimal_to_str(exch_size)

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


def parse_okx_orderbook(raw: dict[str, Any], meta: InstrumentMeta) -> OrderBookSnapshot:
    """Parse an OKX `books`/`books5` payload into `OrderBookSnapshot` with base quantities."""
    bids = tuple(
        PriceLevel(
            price=Decimal(str(entry[0])),
            qty_base=exchange_size_to_base_qty(Decimal(str(entry[1])), meta),
        )
        for entry in raw.get("bids", [])
    )
    asks = tuple(
        PriceLevel(
            price=Decimal(str(entry[0])),
            qty_base=exchange_size_to_base_qty(Decimal(str(entry[1])), meta),
        )
        for entry in raw.get("asks", [])
    )
    ts_ms = int(raw["ts"]) if raw.get("ts") else now_ms()
    return OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol=meta.symbol,
        bids=bids,
        asks=asks,
        ts_ms=ts_ms,
    )


def parse_okx_account_health(raw: dict[str, Any]) -> AccountHealth:
    """Parse an entry from OKX `GET /api/v5/account/balance` into `AccountHealth`."""
    total_eq = _dec(raw.get("totalEq"))
    mmr = _dec(raw.get("mmr"))

    if raw.get("availEq") not in (None, ""):
        avail_eq = _dec(raw.get("availEq"))
    elif raw.get("adjEq") not in (None, ""):
        avail_eq = max(Decimal("0"), _dec(raw.get("adjEq")) - _dec(raw.get("imr")))
    else:
        avail_eq = total_eq

    raw_mgn_ratio = raw.get("mgnRatio")
    margin_ratio = (
        Decimal(str(raw_mgn_ratio)) if raw_mgn_ratio not in (None, "") else None
    )
    ts_ms = int(raw["uTime"]) if raw.get("uTime") else now_ms()

    return AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=total_eq,
        available_margin_usd=avail_eq,
        maintenance_margin_usd=mmr,
        margin_ratio=margin_ratio,
        ts_ms=ts_ms,
    )


def parse_okx_balance_details(raw: dict[str, Any]) -> dict[str, SpotBalanceSnapshot]:
    """Parse `details[]` from OKX `GET /api/v5/account/balance` into normalized Spot/Margin snapshots."""
    balances: dict[str, SpotBalanceSnapshot] = {}
    for detail in raw.get("details", []):
        if not isinstance(detail, dict):
            continue
        ccy = str(detail.get("ccy") or "").upper()
        if not ccy:
            continue
        cash_bal = _dec(detail.get("cashBal"))
        liab = abs(_dec(detail.get("liab")))
        interest = abs(_dec(detail.get("interest")))
        if detail.get("eq") not in (None, ""):
            eq_base = Decimal(str(detail["eq"]))
        else:
            eq_base = cash_bal - liab
        eq_usd = _dec(detail.get("eqUsd"))
        balances[ccy] = SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            equity_base=eq_base,
            cash_balance_base=cash_bal,
            liability_base=liab,
            interest_base=interest,
            equity_usd=eq_usd,
        )
    return balances


def parse_okx_swap_position(
    raw: dict[str, Any], meta: InstrumentMeta
) -> PerpPositionSnapshot | None:
    """Parse an OKX `GET /api/v5/account/positions` SWAP row into `PerpPositionSnapshot` in base currency."""
    pos_raw = raw.get("pos")
    if pos_raw in (None, ""):
        return None
    pos_contracts = Decimal(str(pos_raw))
    if pos_contracts == Decimal("0"):
        return None
    pos_side = str(raw.get("posSide", "net")).lower()
    if pos_side == "short" and pos_contracts > Decimal("0"):
        pos_contracts = -pos_contracts

    position_base = exchange_size_to_base_qty(pos_contracts, meta)
    if position_base == Decimal("0"):
        return None

    lever_raw = raw.get("lever")
    leverage = Decimal(str(lever_raw)) if lever_raw not in (None, "") else None
    ts_raw = raw.get("uTime") or raw.get("cTime")
    ts_ms = int(ts_raw) if ts_raw not in (None, "") else now_ms()

    return PerpPositionSnapshot(
        venue=VenueId.OKX,
        symbol=meta.symbol,
        base_ccy=meta.base_ccy.upper(),
        quote_ccy=meta.quote_ccy.upper(),
        position_base=position_base,
        avg_price=_dec(raw.get("avgPx")),
        mark_price=_dec(raw.get("markPx")),
        unrealized_pnl_usd=_dec(raw.get("upl")),
        leverage=leverage,
        margin_mode=str(raw.get("mgnMode") or "cross").lower(),
        ts_ms=ts_ms,
    )


def parse_okx_funding_snapshot(raw: dict[str, Any]) -> FundingSnapshot:
    """Parse OKX `GET /api/v5/public/funding-rate` response using exact Decimal math."""
    funding_rate = Decimal(str(raw["fundingRate"]))
    raw_pred = raw.get("nextFundingRate")
    predicted_rate = Decimal(str(raw_pred)) if raw_pred not in (None, "") else None

    funding_ts = int(raw["fundingTime"])
    next_funding_raw = raw.get("nextFundingTime")
    prev_funding_raw = raw.get("prevFundingTime")

    if next_funding_raw not in (None, "") and int(next_funding_raw) > funding_ts:
        interval_hours = Decimal(int(next_funding_raw) - funding_ts) / Decimal("3600000")
    elif prev_funding_raw not in (None, "") and funding_ts > int(prev_funding_raw):
        interval_hours = Decimal(funding_ts - int(prev_funding_raw)) / Decimal("3600000")
    else:
        interval_hours = Decimal("8")

    ts_ms = int(raw["ts"]) if raw.get("ts") else now_ms()
    return FundingSnapshot(
        venue=VenueId.OKX,
        symbol=str(raw["instId"]),
        funding_rate=funding_rate,
        predicted_rate=predicted_rate,
        next_funding_ts_ms=funding_ts,
        interval_hours=interval_hours,
        ts_ms=ts_ms,
    )


def okx_daily_to_hourly_rate(daily_rate: Decimal) -> Decimal:
    """Convert an OKX daily interest rate (`rate`) into an hourly rate."""
    return daily_rate / Decimal("24")


def parse_okx_borrow_rate(raw: dict[str, Any], ccy: str) -> BorrowRateSnapshot:
    """Parse OKX `GET /api/v5/account/interest-limits` for a target currency.

    OKX returns `records[].rate` as a daily borrow interest rate; convert to hourly.
    """
    target_ccy = ccy.upper()
    records = raw.get("records")
    matched: dict[str, Any] | None = None

    if isinstance(records, list):
        for rec in records:
            if isinstance(rec, dict) and str(rec.get("ccy", "")).upper() == target_ccy:
                matched = rec
                break
    elif str(raw.get("ccy", "")).upper() == target_ccy:
        matched = raw

    if matched is None:
        raise GatewayError(f"OKX interest-limits missing record for currency {target_ccy}")

    daily_rate = _dec(matched.get("rate"))
    hourly_rate = okx_daily_to_hourly_rate(daily_rate)
    if matched.get("availLoan") not in (None, ""):
        max_borrowable = _dec(matched.get("availLoan"))
    elif matched.get("surplusLmt") not in (None, ""):
        max_borrowable = _dec(matched.get("surplusLmt"))
    else:
        max_borrowable = _dec(matched.get("loanQuota"))

    return BorrowRateSnapshot(
        venue=VenueId.OKX,
        ccy=target_ccy,
        hourly_rate=hourly_rate,
        max_borrowable=max_borrowable,
    )


def parse_okx_public_borrow_rates(raw: dict[str, Any]) -> dict[str, BorrowRateSnapshot]:
    """Parse OKX `GET /api/v5/public/interest-rate-loan-quota` basic daily rates to hourly."""
    rates: dict[str, BorrowRateSnapshot] = {}
    for rec in raw.get("basic", []):
        if not isinstance(rec, dict):
            continue
        ccy = str(rec.get("ccy") or "").upper()
        raw_rate = rec.get("rate")
        if not ccy or raw_rate in (None, ""):
            continue
        hourly = okx_daily_to_hourly_rate(_dec(raw_rate))
        quota = _dec(rec.get("quota"))
        rates[ccy] = BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=hourly,
            max_borrowable=quota,
        )
    return rates


def parse_okx_order_state(raw: dict[str, Any], meta: InstrumentMeta) -> OrderState:
    """Parse OKX REST/WS order payload into normalized `OrderState` in base currency."""
    raw_px = raw.get("px")
    price = Decimal(str(raw_px)) if raw_px not in (None, "") else None

    qty_base = exchange_size_to_base_qty(_dec(raw.get("sz")), meta)
    filled_qty_base = exchange_size_to_base_qty(_dec(raw.get("accFillSz")), meta)
    avg_fill_price = _dec(raw.get("avgPx"))

    # OKX uses negative `fee` for fee cost and positive for rebate; invert to our convention
    raw_fee = _dec(raw.get("fee"))
    fee_paid = -raw_fee
    if fee_paid == Decimal("0"):
        fee_paid = Decimal("0")

    side = OrderSide(str(raw["side"]).lower())
    ord_type = OKX_ORD_TYPE_REVERSE_MAP.get(str(raw.get("ordType", "limit")), OrderType.LIMIT)
    status = OKX_STATE_MAP.get(str(raw.get("state", "")), OrderStatus.OPEN)

    created_ts_ms = int(raw["cTime"]) if raw.get("cTime") else now_ms()
    updated_ts_ms = int(raw["uTime"]) if raw.get("uTime") else created_ts_ms

    return OrderState(
        client_order_id=str(raw.get("clOrdId") or ""),
        exchange_order_id=str(raw.get("ordId") or ""),
        venue=VenueId.OKX,
        symbol=meta.symbol,
        inst_type=meta.inst_type,
        side=side,
        order_type=ord_type,
        price=price,
        qty_base=qty_base,
        filled_qty_base=filled_qty_base,
        avg_fill_price=avg_fill_price,
        fee_paid=fee_paid,
        fee_ccy=str(raw.get("feeCcy") or ""),
        status=status,
        created_ts_ms=created_ts_ms,
        updated_ts_ms=updated_ts_ms,
    )


def parse_okx_fill_event(
    raw: dict[str, Any],
    meta: InstrumentMeta,
    *,
    leg_type: LegType,
    leg_role: LegRole,
    default_client_order_id: str = "",
) -> FillEvent | None:
    """
    Parse an OKX WS `orders` push or REST `/trade/fills` entry into `FillEvent`
    when `fillSz > 0` and `tradeId`/`fillId`/`billId` exists.
    Inverts OKX's signed `fillFee`/`fee` so fee cost is positive and rebate is negative.
    """
    fill_id = str(raw.get("tradeId") or raw.get("fillId") or raw.get("billId") or "")
    fill_sz_raw = raw.get("fillSz")
    if not fill_id or fill_sz_raw in (None, ""):
        return None

    fill_sz_exch = Decimal(str(fill_sz_raw))
    if fill_sz_exch <= Decimal("0"):
        return None

    fill_qty_base = exchange_size_to_base_qty(fill_sz_exch, meta)
    fill_px_raw = raw.get("fillPx") if raw.get("fillPx") not in (None, "") else raw.get("avgPx")
    fill_price = _dec(fill_px_raw)

    raw_fee_val = raw.get("fillFee") if raw.get("fillFee") not in (None, "") else raw.get("fee")
    fee = -_dec(raw_fee_val)
    if fee == Decimal("0"):
        fee = Decimal("0")

    fee_ccy = str(raw.get("fillFeeCcy") or raw.get("feeCcy") or "")
    exec_type = raw.get("execType")
    if exec_type in {"M", "T"}:
        is_maker = exec_type == "M"
    else:
        is_maker = leg_role == LegRole.MAKER

    ts_raw = raw.get("fillTime") or raw.get("ts") or raw.get("uTime")
    ts_ms = int(ts_raw) if ts_raw not in (None, "") else now_ms()

    return FillEvent(
        fill_id=fill_id,
        client_order_id=str(raw.get("clOrdId") or default_client_order_id or ""),
        exchange_order_id=str(raw.get("ordId") or ""),
        venue=VenueId.OKX,
        symbol=meta.symbol,
        inst_type=meta.inst_type,
        leg_type=leg_type,
        leg_role=leg_role,
        side=OrderSide(str(raw["side"]).lower()),
        fill_price=fill_price,
        fill_qty_base=fill_qty_base,
        fee=fee,
        fee_ccy=fee_ccy,
        is_maker=is_maker,
        ts_ms=ts_ms,
    )
