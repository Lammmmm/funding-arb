"""
OKX V5 payload & response mapper.

Handles OKX's critical nuances so strategy/execution layers never touch raw strings:
1. `SPOT` market BUY orders default to quote currency (`USDT`) on OKX unless `tgtCcy="base_ccy"`.
2. `SWAP` orders use contract count (`sz = qty_base / ctVal`), NOT base coin quantity.
3. Negative arbitrage (spot shorting) in Multi-Currency / Portfolio Margin uses `instType="MARGIN"`
   (or `SPOT` with `tdMode="cross"` auto-borrow enabled) with `ccy="USDT"` / base margin rules.
"""

from decimal import Decimal, InvalidOperation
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
    AccountFeeRates,
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    CandleBar,
    FillEvent,
    FundingHistoryPoint,
    FundingSnapshot,
    InstrumentMeta,
    OkxAccountProfile,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PerpPositionSnapshot,
    PriceLevel,
    SpotBalanceSnapshot,
    TickerPriceSnapshot,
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


def _opt_dec(raw_val: Any) -> Decimal | None:
    """Safely parse an optional numeric string into Decimal, returning None if empty/invalid."""
    if raw_val is None or raw_val == "":
        return None
    try:
        val = Decimal(str(raw_val))
    except (InvalidOperation, ValueError):
        return None
    return val if val.is_finite() else None


def build_okx_order_payload(
    req: OrderRequest, meta: InstrumentMeta, *, spot_td_mode: str = "cash"
) -> dict[str, Any]:
    """
    Build an exact OKX V5 `POST /api/v5/trade/order` JSON payload from `OrderRequest`.
    Ready for live/demo integration in WP-01.

    `spot_td_mode` is the trade mode for non-borrowing SPOT orders: `cash` in Spot/Futures
    account modes, `cross` in Multi-currency / Portfolio margin modes (OKX rejects `cash`
    there with 51000 "Parameter tdMode error").
    """
    exch_size, _ = base_qty_to_exchange_size(
        req.qty_base, meta, strict_min_check=True, ref_price=req.price
    )

    if req.inst_type == InstrumentType.SPOT and not req.auto_borrow_repay:
        td_mode = spot_td_mode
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

    # CRITICAL PITFALL GUARD: Force base_ccy sizing on OKX SPOT Market orders AND
    # cross-margin MARKET orders in Multi-Currency / Portfolio margin (`spot_td_mode="cross"`),
    # without sending `ccy`! On OKX unified accounts (`acctLv=3/4`), sending `ccy="USDT"`
    # without `tgtCcy` causes market BUY `sz` to be interpreted as USDT instead of base coins,
    # while sending `tgtCcy` alongside `ccy` triggers OKX 51000 conflict.
    is_multi_ccy_cross_margin_market = (
        req.inst_type == InstrumentType.MARGIN
        and td_mode == "cross"
        and spot_td_mode == "cross"
        and req.order_type == OrderType.MARKET
        and req.market_quote_notional_usdt is None
    )
    if (
        (req.inst_type == InstrumentType.SPOT and req.order_type == OrderType.MARKET)
        or is_multi_ccy_cross_margin_market
    ):
        payload["tgtCcy"] = "base_ccy"

    # Margin currency specification when trading spot-margin (negative arb borrow/repay)
    if req.inst_type == InstrumentType.MARGIN and not is_multi_ccy_cross_margin_market:
        payload["ccy"] = meta.quote_ccy

    if req.market_quote_notional_usdt is not None:
        if (req.inst_type not in {InstrumentType.SPOT, InstrumentType.MARGIN}
                or req.order_type != OrderType.MARKET or req.side != OrderSide.SELL
                or req.market_quote_notional_usdt <= 0):
            raise ValueError("Quote notional sizing requires a positive spot market sell budget")
        # Received-currency market sells cap single-side proceeds, including the
        # final target remainder. Cross multi-currency does not require `ccy`;
        # `ccy` and `tgtCcy` must never be sent together.
        payload.pop("ccy", None)
        payload["tgtCcy"] = "quote_ccy"
        payload["sz"] = decimal_to_str(req.market_quote_notional_usdt)
        payload["banAmend"] = True
        if req.market_slippage_bps is not None:
            if not Decimal("0") < req.market_slippage_bps <= Decimal("500"):
                raise ValueError("Market slippage must be between 0 and 500 bps")
            payload["slippagePct"] = decimal_to_str(req.market_slippage_bps / Decimal("10000"))

    # OKX Multi-Currency / Portfolio Margin (acctLv=3/4) settles cross-margin spot trades
    # directly against currency liabilities without a separate MARGIN position object;
    # sending `reduceOnly=True` on cross MARGIN orders raises OKX 51205 ("Reduce Only is not available").
    if req.reduce_only and (
        req.inst_type == InstrumentType.PERP
        or (req.inst_type == InstrumentType.MARGIN and req.margin_mode == MarginMode.ISOLATED)
    ):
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
    if is_contract and raw.get("ctVal"):
        ct_val = Decimal(str(raw["ctVal"]))
        ct_mult_raw = raw.get("ctMult")
        if ct_mult_raw not in (None, ""):
            ct_val = ct_val * Decimal(str(ct_mult_raw))
    else:
        ct_val = Decimal("1")
    base_ccy = raw.get("ctValCcy") or raw.get("baseCcy") or ""
    quote_ccy = raw.get("settleCcy") or raw.get("quoteCcy") or ""
    market_size = Decimal(raw["maxMktSz"]) if raw.get("maxMktSz") else None
    # OKX SPOT/MARGIN maxMktSz is an amount in USDT, SWAP is contracts.
    market_amounts = [
        Decimal(str(value))
        for value in (raw.get("maxMktAmt"), market_size if not is_contract else None)
        if value not in (None, "") and Decimal(str(value)) > 0
    ] if not is_contract else []

    raw_inst_id_code = raw.get("instIdCode")
    inst_id_code: int | None = None
    if raw_inst_id_code not in (None, ""):
        try:
            parsed_code = int(str(raw_inst_id_code).strip())
            if parsed_code > 0:
                inst_id_code = parsed_code
        except (ValueError, TypeError):
            inst_id_code = None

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
        max_market_size=market_size if is_contract else None,
        max_market_notional=min(market_amounts) if market_amounts else None,
        inst_id_code=inst_id_code,
        fee_group_id=str(raw.get("groupId") or ""),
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
        inst_type=meta.inst_type,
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
    adjusted_equity_usd = _opt_dec(raw.get("adjEq"))
    initial_margin_usd = _opt_dec(raw.get("imr"))
    order_frozen_margin_usd = _opt_dec(raw.get("ordFroz"))
    position_notional_usd = _opt_dec(raw.get("notionalUsd"))
    unrealized_pnl_usd = _opt_dec(raw.get("upl"))
    isolated_equity_usd = _opt_dec(raw.get("isoEq"))

    # Single-Currency Margin (acctLv=2) leaves top-level adjEq/imr/mmr/mgnRatio/availEq empty
    # and reports them inside details[] for the settle currency (e.g. USDT).
    if all(
        raw.get(k) in (None, "")
        for k in ("adjEq", "imr", "mmr", "mgnRatio", "availEq")
    ):
        for detail in raw.get("details", []):
            if not isinstance(detail, dict):
                continue
            if str(detail.get("ccy") or "").upper() != "USDT":
                continue
            if any(
                detail.get(k) not in (None, "")
                for k in ("imr", "mmr", "mgnRatio", "availEq")
            ):
                adjusted_equity_usd = (
                    _opt_dec(detail.get("eqUsd"))
                    if detail.get("eqUsd") not in (None, "")
                    else _opt_dec(detail.get("eq"))
                )
                initial_margin_usd = _opt_dec(detail.get("imr"))
                mmr = _dec(detail.get("mmr"))
                margin_ratio = _opt_dec(detail.get("mgnRatio"))
                if detail.get("availEq") not in (None, ""):
                    avail_eq = _dec(detail.get("availEq"))
                elif detail.get("availBal") not in (None, ""):
                    avail_eq = _dec(detail.get("availBal"))
                else:
                    avail_eq = max(
                        Decimal("0"),
                        (adjusted_equity_usd or total_eq)
                        - (initial_margin_usd or Decimal("0")),
                    )
                if order_frozen_margin_usd is None:
                    order_frozen_margin_usd = _opt_dec(detail.get("ordFrozen"))
            break

    ts_ms = int(raw["uTime"]) if raw.get("uTime") else now_ms()

    return AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=total_eq,
        available_margin_usd=avail_eq,
        maintenance_margin_usd=mmr,
        margin_ratio=margin_ratio,
        ts_ms=ts_ms,
        adjusted_equity_usd=adjusted_equity_usd,
        initial_margin_usd=initial_margin_usd,
        order_frozen_margin_usd=order_frozen_margin_usd,
        position_notional_usd=position_notional_usd,
        unrealized_pnl_usd=unrealized_pnl_usd,
        isolated_equity_usd=isolated_equity_usd,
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
        dis_eq_usd = _opt_dec(detail.get("disEq"))
        avail_bal = (
            _opt_dec(detail.get("availBal"))
            if detail.get("availBal") not in (None, "")
            else _opt_dec(detail.get("availEq"))
        )
        frozen_bal = _dec(detail.get("frozenBal"))
        balances[ccy] = SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            equity_base=eq_base,
            cash_balance_base=cash_bal,
            liability_base=liab,
            interest_base=interest,
            equity_usd=eq_usd,
            discount_equity_usd=dis_eq_usd,
            available_balance_base=avail_bal,
            frozen_balance_base=frozen_bal,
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
    created_ts_ms: int | None = None
    c_raw = raw.get("cTime")
    if c_raw not in (None, ""):
        try:
            c_val = int(c_raw)
            if c_val > 0:
                created_ts_ms = c_val
        except (TypeError, ValueError):
            created_ts_ms = None
    raw_notional = _opt_dec(raw.get("notionalUsd"))
    notional_usd = abs(raw_notional) if raw_notional is not None else None
    initial_margin_usd = (
        _opt_dec(raw.get("imr"))
        if raw.get("imr") not in (None, "")
        else _opt_dec(raw.get("margin"))
    )
    maintenance_margin_usd = _opt_dec(raw.get("mmr"))
    liquidation_price = _positive_decimal(raw.get("liqPx"))
    adl_raw = raw.get("adl")
    adl_level: int | None = None
    if adl_raw not in (None, ""):
        try:
            adl_level = int(str(adl_raw))
        except (TypeError, ValueError):
            adl_level = None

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
        notional_usd=notional_usd,
        initial_margin_usd=initial_margin_usd,
        maintenance_margin_usd=maintenance_margin_usd,
        liquidation_price=liquidation_price,
        adl_level=adl_level,
        created_ts_ms=created_ts_ms,
    )


def parse_okx_funding_snapshot(raw: dict[str, Any]) -> FundingSnapshot:
    """Parse OKX `GET /api/v5/public/funding-rate` response using exact Decimal math."""
    funding_rate = _opt_dec(raw.get("fundingRate"))
    if funding_rate is None or raw.get("fundingTime") in (None, ""):
        # A just listed contract has none yet. Unknown is not zero.
        raise GatewayError(f"OKX has no funding rate for {raw.get('instId')} yet")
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


def parse_okx_interest_limit_record(rec: dict[str, Any]) -> dict[str, Any]:
    """
    Parse one `records[]` entry from `GET /api/v5/account/interest-limits`.
    NEVER fabricates `0%` borrow rate when `rate` is missing/empty!
    """
    ccy = str(rec.get("ccy") or "").upper()
    daily_rate = _opt_dec(rec.get("rate"))
    hourly_rate = okx_daily_to_hourly_rate(daily_rate) if daily_rate is not None else None
    avail_loan = _opt_dec(rec.get("availLoan"))
    surplus_lmt = _opt_dec(rec.get("surplusLmt"))
    loan_quota = _opt_dec(rec.get("loanQuota"))
    used_lmt = _opt_dec(rec.get("usedLmt"))
    interest = _opt_dec(rec.get("interest"))
    interest_free_liab = _opt_dec(rec.get("interestFreeLiab"))
    if avail_loan is not None:
        max_borrowable = avail_loan
    elif surplus_lmt is not None:
        max_borrowable = surplus_lmt
    else:
        max_borrowable = loan_quota

    return {
        "ccy": ccy,
        "daily_rate": daily_rate,
        "hourly_rate": hourly_rate,
        "rate_confirmed": daily_rate is not None,
        "max_borrowable": max_borrowable,
        "avail_loan": avail_loan,
        "loan_quota": loan_quota,
        "surplus_limit": surplus_lmt,
        "used_limit": used_lmt,
        "interest": interest,
        "interest_free_liab": interest_free_liab,
    }


def parse_okx_borrow_rate(raw: dict[str, Any], ccy: str) -> BorrowRateSnapshot:
    """Parse OKX `GET /api/v5/account/interest-limits` for a target currency.

    OKX returns `records[].rate` as a daily borrow interest rate; convert to hourly.
    Raises `GatewayError` when `rate` is missing/empty rather than fabricating 0%.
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

    parsed = parse_okx_interest_limit_record(matched)
    if not parsed["rate_confirmed"] or parsed["hourly_rate"] is None:
        raise GatewayError(f"OKX interest-limits missing borrow rate for currency {target_ccy}")

    max_borrowable = parsed["max_borrowable"] if parsed["max_borrowable"] is not None else Decimal("0")
    return BorrowRateSnapshot(
        venue=VenueId.OKX,
        ccy=target_ccy,
        hourly_rate=parsed["hourly_rate"],
        max_borrowable=max_borrowable,
        rate_confirmed=True,
        daily_rate=parsed["daily_rate"],
        loan_quota=parsed["loan_quota"],
        surplus_limit=parsed["surplus_limit"],
        used_limit=parsed["used_limit"],
        interest=parsed["interest"],
        interest_free_liab=parsed["interest_free_liab"],
        source="account_interest_limits",
    )


def parse_okx_account_interest_rate_row(raw: dict[str, Any]) -> tuple[str, Decimal] | None:
    """Parse `GET /api/v5/account/interest-rate` row (`interestRate` is ALREADY hourly)."""
    ccy = str(raw.get("ccy") or "").upper()
    hourly = _opt_dec(raw.get("interestRate"))
    if not ccy or hourly is None:
        return None
    return ccy, hourly


def parse_okx_public_borrow_rates(raw: dict[str, Any]) -> dict[str, BorrowRateSnapshot]:
    """Parse OKX `GET /api/v5/public/interest-rate-loan-quota` basic daily rates to hourly."""
    rates: dict[str, BorrowRateSnapshot] = {}
    for rec in raw.get("basic", []):
        if not isinstance(rec, dict):
            continue
        ccy = str(rec.get("ccy") or "").upper()
        daily = _opt_dec(rec.get("rate"))
        if not ccy or daily is None:
            continue
        hourly = okx_daily_to_hourly_rate(daily)
        quota = _dec(rec.get("quota"))
        rates[ccy] = BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=hourly,
            max_borrowable=quota,
            rate_confirmed=True,
            daily_rate=daily,
            loan_quota=quota,
            source="public_loan_quota",
        )
    return rates


def parse_okx_public_loan_quota_full(raw: dict[str, Any]) -> dict[str, Any]:
    """Parse full `GET /api/v5/public/interest-rate-loan-quota` payload including `stgyType` config."""
    basic: dict[str, dict[str, Any]] = {}
    for rec in raw.get("basic", []):
        if not isinstance(rec, dict):
            continue
        ccy = str(rec.get("ccy") or "").upper()
        if not ccy:
            continue
        daily = _opt_dec(rec.get("rate"))
        basic[ccy] = {
            "ccy": ccy,
            "daily_rate": daily,
            "hourly_rate": okx_daily_to_hourly_rate(daily) if daily is not None else None,
            "quota": _opt_dec(rec.get("quota")),
        }

    config_rows: list[dict[str, Any]] = []
    for rec in raw.get("config", []):
        if not isinstance(rec, dict):
            continue
        ccy = str(rec.get("ccy") or "").upper()
        if not ccy:
            continue
        config_rows.append(
            {
                "ccy": ccy,
                "level": str(rec.get("level") or ""),
                "quota": _opt_dec(rec.get("quota")),
                "stgyType": str(rec.get("stgyType") or "0"),
            }
        )

    return {
        "basic": basic,
        "vip": list(raw.get("vip") or []),
        "regular": list(raw.get("regular") or []),
        "configCcyList": list(raw.get("configCcyList") or []),
        "config": config_rows,
    }


def parse_okx_account_profile(
    acct: dict[str, Any],
    risk_state: dict[str, Any] | None = None,
) -> OkxAccountProfile:
    """Normalize `GET /api/v5/account/config` + `risk-state` into `OkxAccountProfile`."""
    acct_lv = str(acct.get("acctLv") or "")
    mode_labels = {
        "1": "简单交易模式 (Spot)",
        "2": "单币种保证金模式",
        "3": "跨币种保证金模式",
        "4": "组合保证金模式",
    }
    mode_label = mode_labels.get(acct_lv, f"未知模式 (acctLv={acct_lv or '?'})")
    spot_borrow_enabled = str(acct.get("enableSpotBorrow") or "").lower() in {"true", "1"}
    spot_manual_supported = acct_lv == "1" and spot_borrow_enabled
    cross_auto_supported = acct_lv in {"2", "3", "4"}
    at_risk = False
    is_restricted = False
    restriction_reason = ""
    if risk_state:
        raw_risk = str(risk_state.get("atRisk") or "").lower()
        at_risk = raw_risk in {"true", "1"}
        if at_risk:
            restriction_reason = f"OKX account risk-state atRisk=true (idx={risk_state.get('atRiskIdx') or ''})"

    return OkxAccountProfile(
        acct_lv=acct_lv,
        account_mode_label=mode_label,
        pos_mode=str(acct.get("posMode") or ""),
        auto_loan=bool(acct.get("autoLoan")),
        stgy_type=str(acct.get("stgyType") or "0"),
        level=str(acct.get("level") or ""),
        uid=str(acct.get("uid") or ""),
        main_uid=str(acct.get("mainUid") or ""),
        spot_manual_borrow_supported=spot_manual_supported,
        cross_margin_auto_borrow_supported=cross_auto_supported,
        risk_state_at_risk=at_risk,
        is_restricted=is_restricted,
        restriction_reason=restriction_reason,
    )


def parse_okx_order_state(raw: dict[str, Any], meta: InstrumentMeta) -> OrderState:
    """Parse OKX REST/WS order payload into normalized `OrderState` in base currency."""
    raw_px = raw.get("px")
    price = Decimal(str(raw_px)) if raw_px not in (None, "") else None

    qty_base = exchange_size_to_base_qty(_dec(raw.get("sz")), meta)
    filled_qty_base = exchange_size_to_base_qty(_dec(raw.get("accFillSz")), meta)
    avg_fill_price = _dec(raw.get("avgPx"))
    if (raw.get("ordType") == "market" and raw.get("side") == "sell"
            and raw.get("tgtCcy") == "quote_ccy" and not meta.is_contract):
        # sz is quote proceeds for this optional market order variant; executions
        # (accFillSz/fillSz) are still base. Never expose USDT as a base quantity.
        qty_base = _dec(raw.get("sz")) / avg_fill_price if avg_fill_price > 0 else filled_qty_base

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


def _positive_decimal(raw_val: Any) -> Decimal | None:
    if raw_val in (None, ""):
        return None
    try:
        val = Decimal(str(raw_val))
    except (InvalidOperation, ValueError):
        return None
    return val if val > Decimal("0") else None


def parse_okx_ticker(raw: dict[str, Any]) -> TickerPriceSnapshot | None:
    """Parse an OKX `/api/v5/market/ticker(s)` entry into `TickerPriceSnapshot`."""
    inst_id = str(raw.get("instId") or "").strip()
    if not inst_id:
        return None

    last = _positive_decimal(raw.get("last"))
    bid = _positive_decimal(raw.get("bidPx"))
    ask = _positive_decimal(raw.get("askPx"))

    inst_type = str(raw.get("instType") or "").upper()
    is_swap = inst_type == "SWAP" or (not inst_type and inst_id.endswith("-SWAP"))
    vol_ccy = _positive_decimal(raw.get("volCcy24h"))
    if vol_ccy is not None:
        if is_swap:
            vol_usdt = vol_ccy * last if last is not None else Decimal("0")
        else:
            vol_usdt = vol_ccy
    else:
        vol_usdt = Decimal("0")

    ts_raw = raw.get("ts")
    try:
        ts_ms = int(ts_raw) if ts_raw not in (None, "") else now_ms()
    except (TypeError, ValueError):
        ts_ms = now_ms()

    return TickerPriceSnapshot(
        symbol=inst_id,
        last=last,
        bid=bid,
        ask=ask,
        volume_24h_usdt=vol_usdt,
        ts_ms=ts_ms,
    )


def parse_okx_candles(rows: list[Any]) -> list[CandleBar]:
    """
    Parse OKX `/api/v5/market/candles` rows (`[ts, o, h, l, c, ..., confirm]`)
    into ascending-sorted `CandleBar` objects.
    """
    by_ts: dict[int, CandleBar] = {}
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 5:
            continue
        try:
            ts_ms = int(row[0])
            o = Decimal(str(row[1]))
            h = Decimal(str(row[2]))
            l = Decimal(str(row[3]))
            c = Decimal(str(row[4]))
        except (TypeError, ValueError, InvalidOperation, IndexError):
            continue
        if c <= Decimal("0"):
            continue
        confirmed = str(row[8]) != "0" if len(row) > 8 else True
        by_ts[ts_ms] = CandleBar(
            ts_ms=ts_ms,
            open=o,
            high=h,
            low=l,
            close=c,
            confirmed=confirmed,
        )
    return [by_ts[ts] for ts in sorted(by_ts.keys())]


def parse_okx_funding_history_point(raw: dict[str, Any]) -> FundingHistoryPoint | None:
    """Parse one row of OKX `/api/v5/public/funding-rate-history`."""
    inst_id = str(raw.get("instId") or "").strip()
    ts_raw = raw.get("fundingTime")
    rate_raw = raw.get("fundingRate")
    if not inst_id or ts_raw in (None, "") or rate_raw in (None, ""):
        return None
    try:
        funding_ts_ms = int(ts_raw)
        funding_rate = Decimal(str(rate_raw))
        realized_raw = raw.get("realizedRate")
        realized_rate = (
            Decimal(str(realized_raw))
            if realized_raw not in (None, "")
            else funding_rate
        )
    except (TypeError, ValueError, InvalidOperation):
        return None
    return FundingHistoryPoint(
        symbol=inst_id,
        funding_rate=funding_rate,
        realized_rate=realized_rate,
        funding_ts_ms=funding_ts_ms,
    )


def _negate_okx_fee_to_bps(raw_val: Any, fallback_bps: Decimal) -> tuple[Decimal, bool]:
    """OKX trade-fee uses negative numbers for fees and positive for rebates."""
    if raw_val in (None, ""):
        return fallback_bps, False
    try:
        rate = Decimal(str(raw_val))
    except (InvalidOperation, ValueError):
        return fallback_bps, False
    bps = -rate * Decimal("10000")
    if bps == Decimal("0"):
        bps = Decimal("0")
    return bps, True


def parse_okx_trade_fee_rates(
    spot_raw: dict[str, Any] | None,
    swap_raw: dict[str, Any] | None,
) -> AccountFeeRates:
    """
    Parse OKX `/api/v5/account/trade-fee` responses for SPOT and USDT-M SWAP into positive cost bps.
    Falls back to OKX Lv1 defaults (Spot 8/10 bps, Swap 2/5 bps) for missing fields.
    """
    spot_maker, s1 = _negate_okx_fee_to_bps(
        spot_raw.get("maker") if spot_raw else None, Decimal("8")
    )
    spot_taker, s2 = _negate_okx_fee_to_bps(
        spot_raw.get("taker") if spot_raw else None, Decimal("10")
    )

    swap_maker_raw = None
    swap_taker_raw = None
    if swap_raw:
        swap_maker_raw = (
            swap_raw.get("makerU") if swap_raw.get("makerU") not in (None, "") else swap_raw.get("maker")
        )
        swap_taker_raw = (
            swap_raw.get("takerU") if swap_raw.get("takerU") not in (None, "") else swap_raw.get("taker")
        )

    swap_maker, p1 = _negate_okx_fee_to_bps(swap_maker_raw, Decimal("2"))
    swap_taker, p2 = _negate_okx_fee_to_bps(swap_taker_raw, Decimal("5"))

    def groups_of(row, side):
        groups = []
        for entry in (row or {}).get("feeGroup") or ():
            if not isinstance(entry, dict) or not entry.get("groupId"):
                continue
            bps, valid = _negate_okx_fee_to_bps(entry.get(side), Decimal(0))
            if valid and bps.is_finite():
                groups.append((str(entry["groupId"]), bps))
        return tuple(groups)

    source = "account" if (s1 or s2 or p1 or p2) else "okx_default_lv1"
    return AccountFeeRates(
        spot_maker_bps=spot_maker,
        spot_taker_bps=spot_taker,
        swap_maker_bps=swap_maker,
        swap_taker_bps=swap_taker,
        spot_group_taker_bps=groups_of(spot_raw, "taker"),
        swap_group_taker_bps=groups_of(swap_raw, "taker"),
        spot_group_maker_bps=groups_of(spot_raw, "maker"),
        swap_group_maker_bps=groups_of(swap_raw, "maker"),
        source=source,
    )
