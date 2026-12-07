"""
Binance payload & response mapper for Portfolio Margin (PAPI) and Classic Spot/USD-M.

Key Binance conventions handled strictly at the gateway boundary:
1. Binance USD-M Perp (`BTCUSDT`) orders are in base coin (`is_contract=False`, `contract_val=1`).
2. Post-Only uses `LIMIT_MAKER` on Spot/Margin and `LIMIT` + `timeInForce="GTX"` on USD-M Perp.
3. Negative arbitrage Spot/Margin leg under PAPI uses `/papi/v1/margin/order` with
   `sideEffectType="AUTO_BORROW_REPAY"` (and `NO_SIDE_EFFECT` for positive-arb spot cash trades).
4. Spot Market BUY uses `quantity` (base coin) — NEVER `quoteOrderQty`.
5. Binance fee rates are positive numbers (unlike OKX negative commission sign).
"""

from decimal import Decimal, InvalidOperation
from typing import Any

from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.precision import base_qty_to_exchange_size, round_price_to_tick
from funding_arb.core.types import (
    AccountFeeRates,
    AccountHealth,
    CandleBar,
    FillEvent,
    FundingHistoryPoint,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PerpPositionSnapshot,
    PriceLevel,
    SpotBalanceSnapshot,
    TickerPriceSnapshot,
    extract_base_ccy,
    now_ms,
)

BINANCE_ORDER_STATUS_MAP: dict[str, OrderStatus] = {
    "NEW": OrderStatus.OPEN,
    "PARTIALLY_FILLED": OrderStatus.PARTIALLY_FILLED,
    "FILLED": OrderStatus.FILLED,
    "CANCELED": OrderStatus.CANCELED,
    "CANCELLED": OrderStatus.CANCELED,
    "REJECTED": OrderStatus.REJECTED,
    "EXPIRED": OrderStatus.CANCELED,
    "EXPIRED_IN_MATCH": OrderStatus.CANCELED,
}


def _dec(raw_val: Any, default: str = "0") -> Decimal:
    if raw_val is None or raw_val == "":
        return Decimal(default)
    try:
        return Decimal(str(raw_val))
    except (InvalidOperation, ValueError):
        return Decimal(default)


def _pos_dec(raw_val: Any) -> Decimal | None:
    if raw_val is None or raw_val == "":
        return None
    try:
        d = Decimal(str(raw_val))
    except (InvalidOperation, ValueError):
        return None
    return d if d > Decimal("0") else None


def _opt_dec(raw_val: Any) -> Decimal | None:
    if raw_val is None or raw_val == "":
        return None
    try:
        d = Decimal(str(raw_val))
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def build_binance_order_payload(
    req: OrderRequest,
    meta: InstrumentMeta,
    *,
    papi_margin_mode: bool = False,
) -> dict[str, Any]:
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
        px = round_price_to_tick(req.price, meta.tick_size, req.side, aggressive=False)
        payload["type"] = "LIMIT"
        payload["price"] = format(px.normalize(), "f")
        if req.order_type == OrderType.POST_ONLY:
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
    elif papi_margin_mode and req.inst_type == InstrumentType.SPOT:
        payload["sideEffectType"] = "NO_SIDE_EFFECT"

    if req.inst_type == InstrumentType.PERP and req.reduce_only:
        payload["reduceOnly"] = "true"

    return payload


def parse_binance_instrument_meta(
    raw: dict[str, Any], inst_type: InstrumentType
) -> InstrumentMeta:
    """Parse one `symbols[]` entry from Binance Spot or FAPI `exchangeInfo`."""
    filters = {f.get("filterType"): f for f in raw.get("filters", []) if isinstance(f, dict)}
    price_f = filters.get("PRICE_FILTER", {})
    lot_f = filters.get("LOT_SIZE", {})
    mkt_f = filters.get("MARKET_LOT_SIZE", {})
    notional_f = filters.get("NOTIONAL") or filters.get("MIN_NOTIONAL") or {}

    tick_size = _pos_dec(price_f.get("tickSize")) or Decimal("0.0001")
    lot_size = _pos_dec(lot_f.get("stepSize")) or Decimal("0.0001")
    min_size = _pos_dec(lot_f.get("minQty")) or lot_size
    min_notional = (
        _pos_dec(notional_f.get("minNotional"))
        or _pos_dec(notional_f.get("notional"))
        or Decimal("0")
    )
    max_mkt = _pos_dec(mkt_f.get("maxQty"))

    symbol = str(raw["symbol"]).upper()
    base_ccy = str(raw.get("baseAsset") or extract_base_ccy(symbol)).upper()
    quote_ccy = str(raw.get("quoteAsset") or "USDT").upper()

    return InstrumentMeta(
        venue=VenueId.BINANCE,
        symbol=symbol,
        inst_type=inst_type,
        base_ccy=base_ccy,
        quote_ccy=quote_ccy,
        tick_size=tick_size,
        lot_size=lot_size,
        min_size=min_size,
        min_notional=min_notional,
        is_contract=False,
        contract_val=Decimal("1"),
        max_market_size=max_mkt,
    )


def parse_binance_orderbook(
    raw: dict[str, Any], meta: InstrumentMeta
) -> OrderBookSnapshot:
    """Parse Binance `/api/v3/depth` or `/fapi/v1/depth` snapshot."""
    bids = tuple(
        PriceLevel(price=Decimal(str(entry[0])), qty_base=Decimal(str(entry[1])))
        for entry in raw.get("bids", [])
    )
    asks = tuple(
        PriceLevel(price=Decimal(str(entry[0])), qty_base=Decimal(str(entry[1])))
        for entry in raw.get("asks", [])
    )
    ts_raw = raw.get("T") or raw.get("E")
    ts_ms = int(ts_raw) if ts_raw not in (None, "") else now_ms()
    return OrderBookSnapshot(
        venue=VenueId.BINANCE,
        symbol=meta.symbol,
        bids=bids,
        asks=asks,
        ts_ms=ts_ms,
        inst_type=meta.inst_type,
    )


def parse_binance_ticker(
    book_row: dict[str, Any],
    stat24_row: dict[str, Any] | None = None,
) -> TickerPriceSnapshot | None:
    """Parse Binance `bookTicker` (optionally merged with `ticker/24hr`) into `TickerPriceSnapshot`."""
    symbol = str(book_row.get("symbol") or (stat24_row or {}).get("symbol") or "").strip().upper()
    if not symbol:
        return None
    bid = _pos_dec(book_row.get("bidPrice"))
    ask = _pos_dec(book_row.get("askPrice"))
    last = _pos_dec((stat24_row or {}).get("lastPrice") or book_row.get("lastPrice"))
    vol_usdt = _pos_dec((stat24_row or {}).get("quoteVolume")) or Decimal("0")
    ts_raw = book_row.get("time") or (stat24_row or {}).get("closeTime")
    try:
        ts_ms = int(ts_raw) if ts_raw not in (None, "") else now_ms()
    except (TypeError, ValueError):
        ts_ms = now_ms()

    return TickerPriceSnapshot(
        symbol=symbol,
        last=last,
        bid=bid,
        ask=ask,
        volume_24h_usdt=vol_usdt,
        ts_ms=ts_ms,
    )


def parse_binance_klines(rows: list[Any]) -> list[CandleBar]:
    """Parse Binance `/klines` arrays into ascending `CandleBar` objects."""
    by_ts: dict[int, CandleBar] = {}
    cur_ms = now_ms()
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 7:
            continue
        try:
            open_ts = int(row[0])
            o = Decimal(str(row[1]))
            h = Decimal(str(row[2]))
            l = Decimal(str(row[3]))
            c = Decimal(str(row[4]))
            close_ts = int(row[6])
        except (TypeError, ValueError, InvalidOperation, IndexError):
            continue
        if c <= Decimal("0"):
            continue
        by_ts[open_ts] = CandleBar(
            ts_ms=open_ts,
            open=o,
            high=h,
            low=l,
            close=c,
            confirmed=close_ts <= cur_ms,
        )
    return [by_ts[ts] for ts in sorted(by_ts.keys())]


def parse_binance_funding_snapshot(
    premium_row: dict[str, Any],
    interval_hours: Decimal = Decimal("8"),
) -> FundingSnapshot:
    """Parse Binance `/fapi/v1/premiumIndex` row + `fundingInfo` interval into `FundingSnapshot`."""
    symbol = str(premium_row["symbol"]).upper()
    rate = _dec(premium_row.get("lastFundingRate"))
    next_ts = int(premium_row.get("nextFundingTime") or now_ms())
    ts_ms = int(premium_row.get("time") or now_ms())
    mark_px = _pos_dec(premium_row.get("markPrice"))
    index_px = _pos_dec(premium_row.get("indexPrice"))
    return FundingSnapshot(
        venue=VenueId.BINANCE,
        symbol=symbol,
        funding_rate=rate,
        predicted_rate=None,
        next_funding_ts_ms=next_ts,
        interval_hours=interval_hours if interval_hours > Decimal("0") else Decimal("8"),
        mark_price=mark_px,
        index_price=index_px,
        ts_ms=ts_ms,
    )


def parse_binance_funding_history_point(raw: dict[str, Any]) -> FundingHistoryPoint | None:
    """Parse one row of Binance `GET /fapi/v1/fundingRate`."""
    symbol = str(raw.get("symbol") or "").strip().upper()
    ts_raw = raw.get("fundingTime")
    rate_raw = raw.get("fundingRate")
    if not symbol or ts_raw in (None, "") or rate_raw in (None, ""):
        return None
    try:
        ts_ms = int(ts_raw)
        rate = Decimal(str(rate_raw))
    except (TypeError, ValueError, InvalidOperation):
        return None
    return FundingHistoryPoint(
        symbol=symbol,
        funding_rate=rate,
        realized_rate=rate,
        funding_ts_ms=ts_ms,
    )


def _pos_fee_to_bps(raw_val: Any, fallback_bps: Decimal) -> tuple[Decimal, bool]:
    """Binance reports commission rates as positive decimals (e.g. 0.001 = 10 bps)."""
    if raw_val in (None, ""):
        return fallback_bps, False
    try:
        rate = Decimal(str(raw_val))
    except (InvalidOperation, ValueError):
        return fallback_bps, False
    return rate * Decimal("10000"), True


def parse_binance_trade_fee_rates(
    spot_raw: dict[str, Any] | None,
    swap_raw: dict[str, Any] | None,
) -> AccountFeeRates:
    """Parse Binance Spot `/sapi/v1/asset/tradeFee` & UM `/commissionRate` into bps."""
    spot_maker, s1 = _pos_fee_to_bps(
        spot_raw.get("makerCommission") if spot_raw else None, Decimal("10")
    )
    spot_taker, s2 = _pos_fee_to_bps(
        spot_raw.get("takerCommission") if spot_raw else None, Decimal("10")
    )
    swap_maker, p1 = _pos_fee_to_bps(
        swap_raw.get("makerCommissionRate") if swap_raw else None, Decimal("2")
    )
    swap_taker, p2 = _pos_fee_to_bps(
        swap_raw.get("takerCommissionRate") if swap_raw else None, Decimal("5")
    )
    source = "account" if (s1 or s2 or p1 or p2) else "binance_default_lv0"
    return AccountFeeRates(
        spot_maker_bps=spot_maker,
        spot_taker_bps=spot_taker,
        swap_maker_bps=swap_maker,
        swap_taker_bps=swap_taker,
        source=source,
    )


def parse_binance_papi_account_health(raw: dict[str, Any]) -> AccountHealth:
    """Parse Binance `GET /papi/v1/account` into `AccountHealth`."""
    total_eq = _dec(raw.get("actualEquity") or raw.get("accountEquity"))
    maint = _dec(raw.get("accountMaintMargin"))
    if raw.get("virtualMaxWithdrawAmount") not in (None, ""):
        avail = _dec(raw.get("virtualMaxWithdrawAmount"))
    elif raw.get("totalAvailableBalance") not in (None, ""):
        avail = _dec(raw.get("totalAvailableBalance"))
    else:
        avail = max(Decimal("0"), total_eq - _dec(raw.get("accountInitialMargin")))
    mmr_raw = raw.get("uniMMR")
    margin_ratio: Decimal | None = None
    if mmr_raw not in (None, ""):
        mmr_val = _dec(mmr_raw)
        if mmr_val > Decimal("0") and maint > Decimal("0"):
            margin_ratio = mmr_val
    ts_ms = int(raw["updateTime"]) if raw.get("updateTime") else now_ms()
    return AccountHealth(
        venue=VenueId.BINANCE,
        total_equity_usd=total_eq,
        available_margin_usd=avail,
        maintenance_margin_usd=maint,
        margin_ratio=margin_ratio,
        ts_ms=ts_ms,
        adjusted_equity_usd=_opt_dec(raw.get("accountEquity")),
        initial_margin_usd=_opt_dec(raw.get("accountInitialMargin")),
    )


def parse_binance_classic_account_health(
    fapi_raw: dict[str, Any],
    spot_usdt_equity: Decimal = Decimal("0"),
) -> AccountHealth:
    """Parse Binance Classic `/fapi/v2/account` + Spot USDT into `AccountHealth`."""
    um_eq = _dec(fapi_raw.get("totalMarginBalance"))
    avail = _dec(fapi_raw.get("availableBalance"))
    maint = _dec(fapi_raw.get("totalMaintMargin"))
    margin_ratio = (um_eq / maint) if maint > Decimal("0") else None
    ts_ms = int(fapi_raw["updateTime"]) if fapi_raw.get("updateTime") else now_ms()
    return AccountHealth(
        venue=VenueId.BINANCE,
        total_equity_usd=um_eq + spot_usdt_equity,
        available_margin_usd=avail,
        maintenance_margin_usd=maint,
        margin_ratio=margin_ratio,
        ts_ms=ts_ms,
        adjusted_equity_usd=um_eq,
        initial_margin_usd=_opt_dec(fapi_raw.get("totalInitialMargin")),
        order_frozen_margin_usd=_opt_dec(fapi_raw.get("totalOpenOrderInitialMargin")),
        unrealized_pnl_usd=_opt_dec(fapi_raw.get("totalUnrealizedProfit")),
    )


def parse_binance_papi_balances(rows: list[dict[str, Any]]) -> dict[str, SpotBalanceSnapshot]:
    """Parse Binance `GET /papi/v1/balance` rows into `SpotBalanceSnapshot` by asset."""
    out: dict[str, SpotBalanceSnapshot] = {}
    for row in rows:
        ccy = str(row.get("asset") or "").upper()
        if not ccy:
            continue
        cm_asset = _dec(row.get("crossMarginAsset"))
        um_wallet = _dec(row.get("umWalletBalance"))
        borrowed = abs(_dec(row.get("crossMarginBorrowed")))
        interest = abs(_dec(row.get("crossMarginInterest")))
        neg_bal = abs(_dec(row.get("negativeBalance")))
        liability = borrowed + neg_bal

        # For USDT, include UM wallet collateral; for base coins, track spot/cross-margin balance.
        if ccy == "USDT" and row.get("totalWalletBalance") not in (None, ""):
            cash_bal = _dec(row.get("totalWalletBalance"))
        elif row.get("crossMarginAsset") not in (None, ""):
            cash_bal = cm_asset
        else:
            cash_bal = _dec(row.get("totalWalletBalance")) - um_wallet

        eq_base = cash_bal - liability - interest
        if cash_bal == Decimal("0") and liability == Decimal("0") and eq_base == Decimal("0"):
            continue
        out[ccy] = SpotBalanceSnapshot(
            venue=VenueId.BINANCE,
            ccy=ccy,
            equity_base=eq_base,
            cash_balance_base=cash_bal,
            liability_base=liability,
            interest_base=interest,
            equity_usd=eq_base if ccy in {"USDT", "USDC", "FDUSD"} else Decimal("0"),
            available_balance_base=_opt_dec(row.get("crossMarginFree")),
        )
    return out


def parse_binance_classic_balances(
    spot_raw: dict[str, Any] | None,
    margin_raw: dict[str, Any] | None = None,
) -> dict[str, SpotBalanceSnapshot]:
    """Merge Classic Spot `/api/v3/account` & Cross-Margin `/sapi/v1/margin/account` balances."""
    cash_by_ccy: dict[str, Decimal] = {}
    liab_by_ccy: dict[str, Decimal] = {}
    int_by_ccy: dict[str, Decimal] = {}
    free_by_ccy: dict[str, Decimal] = {}
    locked_by_ccy: dict[str, Decimal] = {}

    if spot_raw:
        for b in spot_raw.get("balances", []):
            ccy = str(b.get("asset") or "").upper()
            if not ccy:
                continue
            free = _dec(b.get("free"))
            locked = _dec(b.get("locked"))
            tot = free + locked
            if tot != Decimal("0"):
                cash_by_ccy[ccy] = cash_by_ccy.get(ccy, Decimal("0")) + tot
                free_by_ccy[ccy] = free_by_ccy.get(ccy, Decimal("0")) + free
                locked_by_ccy[ccy] = locked_by_ccy.get(ccy, Decimal("0")) + locked

    if margin_raw:
        for u in margin_raw.get("userAssets", []):
            ccy = str(u.get("asset") or "").upper()
            if not ccy:
                continue
            free = _dec(u.get("free"))
            locked = _dec(u.get("locked"))
            tot = free + locked
            borrowed = abs(_dec(u.get("borrowed")))
            interest = abs(_dec(u.get("interest")))
            if tot != Decimal("0"):
                cash_by_ccy[ccy] = cash_by_ccy.get(ccy, Decimal("0")) + tot
                free_by_ccy[ccy] = free_by_ccy.get(ccy, Decimal("0")) + free
                locked_by_ccy[ccy] = locked_by_ccy.get(ccy, Decimal("0")) + locked
            if borrowed != Decimal("0"):
                liab_by_ccy[ccy] = liab_by_ccy.get(ccy, Decimal("0")) + borrowed
            if interest != Decimal("0"):
                int_by_ccy[ccy] = int_by_ccy.get(ccy, Decimal("0")) + interest

    all_ccys = set(cash_by_ccy) | set(liab_by_ccy) | set(int_by_ccy)
    out: dict[str, SpotBalanceSnapshot] = {}
    for ccy in all_ccys:
        cash = cash_by_ccy.get(ccy, Decimal("0"))
        liab = liab_by_ccy.get(ccy, Decimal("0"))
        interest = int_by_ccy.get(ccy, Decimal("0"))
        eq = cash - liab - interest
        out[ccy] = SpotBalanceSnapshot(
            venue=VenueId.BINANCE,
            ccy=ccy,
            equity_base=eq,
            cash_balance_base=cash,
            liability_base=liab,
            interest_base=interest,
            equity_usd=eq if ccy in {"USDT", "USDC", "FDUSD"} else Decimal("0"),
            available_balance_base=free_by_ccy.get(ccy) if ccy in free_by_ccy else None,
            frozen_balance_base=locked_by_ccy.get(ccy, Decimal("0")),
        )
    return out


def parse_binance_um_position(
    raw: dict[str, Any], meta: InstrumentMeta
) -> PerpPositionSnapshot | None:
    """Parse Binance PAPI `/papi/v1/um/positionRisk` or FAPI `/fapi/v2/positionRisk` row."""
    pos_amt = _dec(raw.get("positionAmt"))
    if pos_amt == Decimal("0"):
        return None
    pos_side = str(raw.get("positionSide", "BOTH")).upper()
    if pos_side == "SHORT" and pos_amt > Decimal("0"):
        pos_amt = -pos_amt
    ts_raw = raw.get("updateTime")
    ts_ms = int(ts_raw) if ts_raw not in (None, "") and int(ts_raw) > 0 else now_ms()
    raw_notional = _opt_dec(raw.get("notional"))
    notional_usd = abs(raw_notional) if raw_notional is not None else None
    return PerpPositionSnapshot(
        venue=VenueId.BINANCE,
        symbol=meta.symbol,
        base_ccy=meta.base_ccy.upper(),
        quote_ccy=meta.quote_ccy.upper(),
        position_base=pos_amt,
        avg_price=_dec(raw.get("entryPrice")),
        mark_price=_dec(raw.get("markPrice")),
        unrealized_pnl_usd=_dec(raw.get("unRealizedProfit")),
        leverage=_pos_dec(raw.get("leverage")),
        margin_mode=str(raw.get("marginType") or "cross").lower(),
        ts_ms=ts_ms,
        notional_usd=notional_usd,
        initial_margin_usd=_opt_dec(raw.get("initialMargin")),
        maintenance_margin_usd=_opt_dec(raw.get("maintMargin")),
        liquidation_price=_pos_dec(raw.get("liquidationPrice")),
    )


def _reverse_order_type(raw_type: str, tif: str = "") -> OrderType:
    t = raw_type.upper()
    if t == "MARKET":
        return OrderType.MARKET
    if t == "LIMIT_MAKER" or tif.upper() == "GTX":
        return OrderType.POST_ONLY
    if tif.upper() == "IOC":
        return OrderType.IOC
    if tif.upper() == "FOK":
        return OrderType.FOK
    return OrderType.LIMIT


def parse_binance_order_state(raw: dict[str, Any], meta: InstrumentMeta) -> OrderState:
    """Parse Binance Spot / PAPI Margin / USD-M Futures order response into `OrderState`."""
    qty_base = _dec(raw.get("origQty"))
    filled_base = _dec(raw.get("executedQty"))

    avg_px = _dec(raw.get("avgPrice"))
    if avg_px <= Decimal("0") and filled_base > Decimal("0"):
        cum_quote = _dec(raw.get("cummulativeQuoteQty") or raw.get("cumQuote"))
        if cum_quote > Decimal("0"):
            avg_px = cum_quote / filled_base

    px_raw = _dec(raw.get("price"))
    price = px_raw if px_raw > Decimal("0") else None

    side = OrderSide(str(raw.get("side") or "BUY").lower())
    ord_type = _reverse_order_type(
        str(raw.get("type") or "LIMIT"), str(raw.get("timeInForce") or "")
    )
    status = BINANCE_ORDER_STATUS_MAP.get(str(raw.get("status") or ""), OrderStatus.OPEN)

    created_ts = int(raw.get("time") or raw.get("updateTime") or now_ms())
    updated_ts = int(raw.get("updateTime") or created_ts)
    cid = str(raw.get("clientOrderId") or raw.get("origClientOrderId") or "")

    return OrderState(
        client_order_id=cid,
        exchange_order_id=str(raw.get("orderId") or ""),
        venue=VenueId.BINANCE,
        symbol=meta.symbol,
        inst_type=meta.inst_type,
        side=side,
        order_type=ord_type,
        price=price,
        qty_base=qty_base,
        filled_qty_base=filled_base,
        avg_fill_price=avg_px,
        status=status,
        created_ts_ms=created_ts,
        updated_ts_ms=updated_ts,
    )


def parse_binance_rest_fill(
    raw: dict[str, Any],
    meta: InstrumentMeta,
    *,
    leg_type: LegType,
    leg_role: LegRole,
    default_client_order_id: str = "",
) -> FillEvent | None:
    """Parse one entry from Binance `myTrades` / `userTrades` into `FillEvent`."""
    fill_id = str(raw.get("id") or "")
    qty = _dec(raw.get("qty"))
    if not fill_id or qty <= Decimal("0"):
        return None
    px = _dec(raw.get("price"))
    fee = _dec(raw.get("commission"))
    fee_ccy = str(raw.get("commissionAsset") or "")
    if "isMaker" in raw:
        is_maker = bool(raw["isMaker"])
    elif "maker" in raw:
        is_maker = bool(raw["maker"])
    else:
        is_maker = leg_role == LegRole.MAKER

    if "side" in raw and raw["side"]:
        side = OrderSide(str(raw["side"]).lower())
    elif "isBuyer" in raw:
        side = OrderSide.BUY if raw["isBuyer"] else OrderSide.SELL
    else:
        side = OrderSide.BUY

    ts_ms = int(raw.get("time") or now_ms())
    return FillEvent(
        fill_id=fill_id,
        client_order_id=default_client_order_id,
        exchange_order_id=str(raw.get("orderId") or ""),
        venue=VenueId.BINANCE,
        symbol=meta.symbol,
        inst_type=meta.inst_type,
        leg_type=leg_type,
        leg_role=leg_role,
        side=side,
        fill_price=px,
        fill_qty_base=qty,
        fee=fee,
        fee_ccy=fee_ccy,
        is_maker=is_maker,
        ts_ms=ts_ms,
    )


def parse_binance_ws_execution_report(
    raw: dict[str, Any],
    meta: InstrumentMeta,
    *,
    leg_role: LegRole,
) -> tuple[OrderState, FillEvent | None]:
    """Parse Binance Spot/Margin/PAPI `executionReport` WS event."""
    orig_cid = str(raw.get("C") or "")
    raw_cid = str(raw.get("c") or "")
    status = BINANCE_ORDER_STATUS_MAP.get(str(raw.get("X") or ""), OrderStatus.OPEN)
    cid = orig_cid if (orig_cid and status == OrderStatus.CANCELED) else (raw_cid or orig_cid)

    qty_base = _dec(raw.get("q"))
    filled_base = _dec(raw.get("z"))
    cum_quote = _dec(raw.get("Z"))
    avg_px = (cum_quote / filled_base) if filled_base > Decimal("0") and cum_quote > Decimal("0") else Decimal("0")
    px_raw = _dec(raw.get("p"))
    price = px_raw if px_raw > Decimal("0") else None
    side = OrderSide(str(raw.get("S") or "BUY").lower())
    ord_type = _reverse_order_type(str(raw.get("o") or "LIMIT"), str(raw.get("f") or ""))
    ts_ms = int(raw.get("T") or raw.get("E") or now_ms())
    ord_id = str(raw.get("i") or "")

    order_state = OrderState(
        client_order_id=cid,
        exchange_order_id=ord_id,
        venue=VenueId.BINANCE,
        symbol=meta.symbol,
        inst_type=meta.inst_type,
        side=side,
        order_type=ord_type,
        price=price,
        qty_base=qty_base,
        filled_qty_base=filled_base,
        avg_fill_price=avg_px,
        status=status,
        created_ts_ms=int(raw.get("O") or ts_ms),
        updated_ts_ms=ts_ms,
    )

    fill_event: FillEvent | None = None
    last_qty = _dec(raw.get("l"))
    trade_id = raw.get("t")
    if str(raw.get("x") or "") == "TRADE" and last_qty > Decimal("0") and trade_id not in (None, "", -1, "-1"):
        fill_event = FillEvent(
            fill_id=str(trade_id),
            client_order_id=cid,
            exchange_order_id=ord_id,
            venue=VenueId.BINANCE,
            symbol=meta.symbol,
            inst_type=meta.inst_type,
            leg_type=LegType.SPOT,
            leg_role=leg_role,
            side=side,
            fill_price=_dec(raw.get("L")),
            fill_qty_base=last_qty,
            fee=_dec(raw.get("n")),
            fee_ccy=str(raw.get("N") or ""),
            is_maker=bool(raw.get("m", leg_role == LegRole.MAKER)),
            ts_ms=ts_ms,
        )

    return order_state, fill_event


def parse_binance_ws_order_trade_update(
    raw: dict[str, Any],
    meta: InstrumentMeta,
    *,
    leg_role: LegRole,
) -> tuple[OrderState, FillEvent | None]:
    """Parse Binance USD-M Futures / PAPI UM `ORDER_TRADE_UPDATE` WS event."""
    o = raw.get("o") if isinstance(raw.get("o"), dict) else raw
    cid = str(o.get("c") or "")
    ord_id = str(o.get("i") or "")
    status = BINANCE_ORDER_STATUS_MAP.get(str(o.get("X") or ""), OrderStatus.OPEN)
    qty_base = _dec(o.get("q"))
    filled_base = _dec(o.get("z"))
    avg_px = _dec(o.get("ap"))
    px_raw = _dec(o.get("p"))
    price = px_raw if px_raw > Decimal("0") else None
    side = OrderSide(str(o.get("S") or "BUY").lower())
    ord_type = _reverse_order_type(str(o.get("o") or "LIMIT"), str(o.get("f") or ""))
    ts_ms = int(o.get("T") or raw.get("T") or raw.get("E") or now_ms())

    order_state = OrderState(
        client_order_id=cid,
        exchange_order_id=ord_id,
        venue=VenueId.BINANCE,
        symbol=meta.symbol,
        inst_type=meta.inst_type,
        side=side,
        order_type=ord_type,
        price=price,
        qty_base=qty_base,
        filled_qty_base=filled_base,
        avg_fill_price=avg_px,
        status=status,
        created_ts_ms=ts_ms,
        updated_ts_ms=ts_ms,
    )

    fill_event: FillEvent | None = None
    last_qty = _dec(o.get("l"))
    trade_id = o.get("t")
    if str(o.get("x") or "") == "TRADE" and last_qty > Decimal("0") and trade_id not in (None, "", 0, "0", -1, "-1"):
        fill_event = FillEvent(
            fill_id=str(trade_id),
            client_order_id=cid,
            exchange_order_id=ord_id,
            venue=VenueId.BINANCE,
            symbol=meta.symbol,
            inst_type=meta.inst_type,
            leg_type=LegType.PERP,
            leg_role=leg_role,
            side=side,
            fill_price=_dec(o.get("L")),
            fill_qty_base=last_qty,
            fee=_dec(o.get("n")),
            fee_ccy=str(o.get("N") or ""),
            is_maker=bool(o.get("m", leg_role == LegRole.MAKER)),
            ts_ms=ts_ms,
        )

    return order_state, fill_event
