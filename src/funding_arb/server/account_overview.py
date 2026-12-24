"""Read-only account valuation and 4H / yesterday funding & interest PnL overview (REST + OKX WS live stream)."""

import asyncio
from collections.abc import Callable
from contextlib import suppress
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import inspect
import time
from typing import Any

from loguru import logger

from funding_arb.core.enums import InstrumentType, VenueId
from funding_arb.core.types import (
    AccountHealth,
    BorrowRateSnapshot,
    FundingSnapshot,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    extract_base_ccy,
    now_ms,
)
from funding_arb.gateways.okx.mapper import (
    parse_okx_account_health,
    parse_okx_balance_details,
    parse_okx_funding_snapshot,
    parse_okx_swap_position,
)
from funding_arb.monitor.alerts_v2 import previous_beijing_day_window
from funding_arb.server.schemas import dec_to_str, quantize_str

_ZERO = Decimal("0")
_HOUR_MS = 3_600_000
_FOUR_HOURS_MS = 14_400_000
_DAY_MS = 86_400_000
_BEIJING_OFFSET_MS = 28_800_000
_SETTLEMENT_GRACE_MS = 120_000
_CASH = frozenset({"USD", "USDT", "USDC"})
_STABLE_USDT = frozenset({"USDT", "USDC"})
_TZ_BJT = timezone(timedelta(hours=8))
_SLOW_META_TTL_SEC = 300.0
_MAINTENANCE_INTERVAL_SEC = 60.0
_NOTIFY_THROTTLE_SEC = 0.5


def _decimal(raw: Any) -> Decimal:
    if raw is None or raw == "" or isinstance(raw, (float, bool)):
        raise ValueError("缺少有效数值")
    value = Decimal(str(raw))
    if not value.is_finite():
        raise ValueError("数值非有限值")
    return value


def _opt_decimal(raw: Any) -> Decimal | None:
    try:
        return _decimal(raw)
    except (ValueError, InvalidOperation):
        return None


def _q(val: Decimal | None, digits: int = 4) -> str | None:
    return quantize_str(val, digits)


def four_hour_windows(ref_ts_ms: int) -> tuple[tuple[int, int], tuple[int, int]]:
    """Return ((prev_4h_start, prev_4h_end), (curr_4h_start, curr_4h_end)) in Beijing time."""
    curr_4h_start = (
        ((ref_ts_ms + _BEIJING_OFFSET_MS) // _FOUR_HOURS_MS) * _FOUR_HOURS_MS
        - _BEIJING_OFFSET_MS
    )
    curr_4h_end = curr_4h_start + _FOUR_HOURS_MS
    prev_4h_start = curr_4h_start - _FOUR_HOURS_MS
    prev_4h_end = curr_4h_start
    return (prev_4h_start, prev_4h_end), (curr_4h_start, curr_4h_end)


def _in_4h_window(ts_ms: int, w_start: int, w_end: int) -> bool:
    return (w_start + _SETTLEMENT_GRACE_MS) < ts_ms <= (w_end + _SETTLEMENT_GRACE_MS)


def _nearest_hour_ms(ts_ms: int) -> int:
    return ((ts_ms + (_HOUR_MS // 2)) // _HOUR_MS) * _HOUR_MS


def _format_4h_window_label(w_start: int, w_end: int, ref_ts_ms: int) -> str:
    ref_dt = datetime.fromtimestamp(ref_ts_ms / 1000, tz=_TZ_BJT)
    start_dt = datetime.fromtimestamp(w_start / 1000, tz=_TZ_BJT)
    end_dt = datetime.fromtimestamp(w_end / 1000, tz=_TZ_BJT)
    today = ref_dt.date()
    yday = today - timedelta(days=1)
    tomorrow = today + timedelta(days=1)
    if start_dt.date() == today and end_dt.date() == today:
        return f"{start_dt:%H:%M} - {end_dt:%H:%M}"
    if start_dt.date() == yday and end_dt.date() == today:
        return f"昨日 {start_dt:%H:%M} - 今日 {end_dt:%H:%M}"
    if start_dt.date() == today and end_dt.date() == tomorrow:
        return f"今日 {start_dt:%H:%M} - 明日 {end_dt:%H:%M}"
    if start_dt.date() == end_dt.date():
        prefix = "昨日 " if start_dt.date() == yday else f"{start_dt:%m-%d} "
        return f"{prefix}{start_dt:%H:%M} - {end_dt:%H:%M}"
    return f"{start_dt:%m-%d %H:%M} - {end_dt:%m-%d %H:%M}"


async def _fetch_bills(
    gateway: Any, kind: str, start: int, end: int, *, max_pages: int = 50
) -> list[dict[str, Any]]:
    """Bounded paginated bill query covering [start, end), failing loudly on truncation."""
    fn = getattr(gateway, "get_account_bills", None)
    if not callable(fn):
        raise ValueError("网关不支持账单查询")
    supported = inspect.signature(fn).parameters
    kwargs: dict[str, Any] = {"limit": 100}
    if "begin" in supported:
        kwargs["begin"] = start - 1
    if "end" in supported:
        kwargs["end"] = end
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    cursor: str | None = None
    for _ in range(max_pages):
        page = await fn(kind, **kwargs)
        if not page:
            return rows
        oldest = end
        for row in page:
            ts = int(row.get("ts") or 0)
            if ts <= 0:
                raise ValueError("账单缺少时间戳，无法归属统计区间")
            oldest = min(oldest, ts)
            bill_id = str(row.get("billId") or "")
            if bill_id and bill_id in seen:
                continue
            if bill_id:
                seen.add(bill_id)
            if start <= ts < end:
                rows.append(row)
        if len(page) < 100 or oldest < start:
            return rows
        next_cursor = str(page[-1].get("billId") or "")
        if "after" not in supported or not next_cursor or next_cursor == cursor:
            raise ValueError("账单分页不完整，无法确认全时段合计")
        cursor = next_cursor
        kwargs["after"] = cursor
    raise ValueError("账单超过分页上限，本期合计未确认")


def _parse_interest_coin_cost(row: dict[str, Any]) -> Decimal:
    """Return signed interest cost in base coin (positive = cost paid, negative = refund)."""
    bal_chg = row.get("balChg")
    if bal_chg not in (None, ""):
        return -_decimal(bal_chg)
    pnl = row.get("pnl")
    if pnl not in (None, ""):
        return -_decimal(pnl)
    interest = row.get("interest")
    if interest not in (None, ""):
        return abs(_decimal(interest))
    raise ValueError("计息账单缺少金额字段")


def _compute_safety_status(
    margin_ratio: Decimal | None,
    base_level: str,
    base_label: str,
) -> tuple[str, str]:
    if margin_ratio is not None:
        if margin_ratio < Decimal("1.25"):
            return "critical", "极危 · 立即减仓"
        if margin_ratio < Decimal("1.60"):
            return "danger", "高危 · 禁止加仓"
        if margin_ratio < Decimal("2.00"):
            return "warning", "警戒 · 谨慎扩仓"
    if base_level and base_level != "unknown":
        return base_level, base_label or "未知"
    if margin_ratio is None or margin_ratio >= Decimal("2.00"):
        return "safe", "安全 · 可继续套利"
    return "unknown", "未知"


def _compute_next_4h(
    *,
    generated: int,
    curr_4h_start: int,
    curr_4h_end: int,
    ccy_universe: set[str],
    spot_qty_by_ccy: dict[str, Decimal],
    perp_qty_by_ccy: dict[str, Decimal],
    liab_by_ccy: dict[str, Decimal],
    ref_price_by_ccy: dict[str, Decimal],
    arb_notional_by_ccy: dict[str, Decimal],
    interval_by_ccy: dict[str, Decimal | None],
    funding_rate_by_ccy: dict[str, Decimal | None],
    predicted_rate_by_ccy: dict[str, Decimal | None],
    next_funding_ts_by_ccy: dict[str, int | None],
    borrow_hourly_by_ccy: dict[str, Decimal],
    borrow_apr_by_ccy: dict[str, Decimal | None],
    curr4h_funding: dict[str, Decimal],
    curr4h_funding_hours: dict[str, set[int]],
    curr4h_interest: dict[str, Decimal],
    curr4h_interest_hours: dict[str, set[int]],
    funding_ok: bool,
    interest_ok: bool,
) -> dict[str, Any]:
    hourly_ticks = [curr_4h_start + k * _HOUR_MS for k in (1, 2, 3, 4)]
    next4h_rows_raw: list[tuple[Decimal, dict[str, Any]]] = []
    next4h_total_funding = _ZERO
    next4h_total_interest = _ZERO
    deferred_8h_count = 0
    deferred_next_funding_usdt = _ZERO

    for ccy in sorted(ccy_universe):
        spot_base = spot_qty_by_ccy.get(ccy, _ZERO)
        perp_base = perp_qty_by_ccy.get(ccy, _ZERO)
        liab_base = liab_by_ccy.get(ccy, _ZERO)
        ref_px = ref_price_by_ccy.get(ccy, _ZERO)

        interval_hours = interval_by_ccy.get(ccy)
        funding_rate = funding_rate_by_ccy.get(ccy)
        predicted_rate = predicted_rate_by_ccy.get(ccy)
        next_funding_ts = next_funding_ts_by_ccy.get(ccy)

        realized_f = curr4h_funding.get(ccy, _ZERO) if funding_ok else _ZERO
        settled_f_hours = curr4h_funding_hours.get(ccy, set())
        upcoming_f = _ZERO
        settles_in_window = realized_f != _ZERO
        next_settlement_est: Decimal | None = None

        if perp_base != _ZERO and ref_px > _ZERO and funding_rate is not None:
            next_settlement_est = -perp_base * ref_px * funding_rate
            if next_funding_ts is not None and next_funding_ts <= curr_4h_end + _SETTLEMENT_GRACE_MS:
                step_hours = (
                    interval_hours
                    if (interval_hours is not None and interval_hours > _ZERO)
                    else Decimal("8")
                )
                step_ms = int(step_hours * Decimal("3600000"))
                if step_ms > 0:
                    tick_ts = next_funding_ts
                    tick_idx = 0
                    while tick_ts <= curr_4h_end + _SETTLEMENT_GRACE_MS:
                        tick_hour = _nearest_hour_ms(tick_ts)
                        if (
                            tick_ts > curr_4h_start + _SETTLEMENT_GRACE_MS
                            and tick_hour not in settled_f_hours
                        ):
                            eff_rate = (
                                funding_rate
                                if tick_idx == 0
                                else (predicted_rate if predicted_rate is not None else funding_rate)
                            )
                            upcoming_f += -perp_base * ref_px * eff_rate
                            settles_in_window = True
                        tick_ts += step_ms
                        tick_idx += 1

        exp_funding = realized_f + upcoming_f
        if not settles_in_window and next_settlement_est is not None:
            deferred_8h_count += 1
            deferred_next_funding_usdt += next_settlement_est

        hourly_rate = borrow_hourly_by_ccy.get(ccy, _ZERO)
        hourly_interest_usdt = (
            liab_base * hourly_rate * ref_px
            if (liab_base > _ZERO and ref_px > _ZERO and hourly_rate > _ZERO)
            else _ZERO
        )
        settled_i_hours = curr4h_interest_hours.get(ccy, set())
        if interest_ok:
            remaining_hours = sum(
                1
                for tk in hourly_ticks
                if tk not in settled_i_hours and tk >= generated - _SETTLEMENT_GRACE_MS
            )
            realized_i = curr4h_interest.get(ccy, _ZERO)
            exp_interest = realized_i + Decimal(remaining_hours) * hourly_interest_usdt
        else:
            remaining_hours = 4
            exp_interest = Decimal("4") * hourly_interest_usdt

        exp_net = exp_funding - exp_interest
        has_active = perp_base != _ZERO or spot_base != _ZERO or liab_base > _ZERO
        if exp_funding == _ZERO and exp_interest == _ZERO and not has_active:
            continue

        next4h_total_funding += exp_funding
        next4h_total_interest += exp_interest

        direction: str | None = None
        if perp_base != _ZERO or spot_base != _ZERO or liab_base > _ZERO:
            direction = (
                "positive"
                if (perp_base < _ZERO or (perp_base == _ZERO and spot_base >= _ZERO))
                else "negative"
            )
        arb_notional = arb_notional_by_ccy.get(ccy)
        if arb_notional is None and ref_px > _ZERO and (spot_base != _ZERO or perp_base != _ZERO):
            arb_notional = max(abs(spot_base), abs(perp_base)) * ref_px

        funding_rate_pct = (
            funding_rate * Decimal("100") if funding_rate is not None else None
        )
        b_apr = borrow_apr_by_ccy.get(ccy)
        if b_apr is None and hourly_rate > _ZERO and (direction == "negative" or liab_base > _ZERO):
            b_apr = hourly_rate * Decimal("876000")

        next4h_rows_raw.append(
            (
                exp_net,
                {
                    "base_ccy": ccy,
                    "direction": direction,
                    "arb_notional_usdt": _q(arb_notional, 2),
                    "interval_hours": dec_to_str(interval_hours) if interval_hours is not None else None,
                    "funding_rate_pct": _q(funding_rate_pct, 4),
                    "borrow_apr_pct": _q(b_apr, 2),
                    "funding_usdt": _q(exp_funding, 4),
                    "interest_usdt": _q(exp_interest, 4),
                    "net_pnl_usdt": _q(exp_net, 4),
                    "settles_in_window": settles_in_window,
                    "next_funding_ts_ms": next_funding_ts,
                    "next_settlement_est_usdt": _q(next_settlement_est, 4),
                    "remaining_interest_hours": remaining_hours,
                },
            )
        )

    next4h_rows_raw.sort(key=lambda item: (item[0], item[1]["base_ccy"]), reverse=True)
    next4h_total_net = next4h_total_funding - next4h_total_interest

    return {
        "window_label": _format_4h_window_label(curr_4h_start, curr_4h_end, generated),
        "window_start_ts_ms": curr_4h_start,
        "window_end_ts_ms": curr_4h_end,
        "settle_ts_ms": curr_4h_end,
        "funding_usdt": _q(next4h_total_funding, 4),
        "interest_usdt": _q(next4h_total_interest, 4),
        "net_pnl_usdt": _q(next4h_total_net, 4),
        "deferred_8h_count": deferred_8h_count,
        "deferred_next_funding_usdt": _q(deferred_next_funding_usdt, 4),
        "coins": [item[1] for item in next4h_rows_raw],
    }


async def _collect_overview_bundle(
    portfolio: Any,
    *,
    state_store: Any = None,
    market_snipe_store: Any = None,
    force_refresh: bool = False,
    ref_ts_ms: int | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Collect overview payload alongside live hydration state for WS streaming."""
    generated = now_ms() if ref_ts_ms is None else ref_ts_ms
    yday_start, yday_end = previous_beijing_day_window(generated)
    (prev_4h_start, prev_4h_end), (curr_4h_start, curr_4h_end) = four_hour_windows(generated)

    snapshot = await portfolio.get_portfolio_snapshot(force_refresh=force_refresh)
    venue = str(snapshot.venue).upper()
    credentials_configured = bool(
        getattr(snapshot.account_health, "credentials_configured", portfolio._has_credentials())
    )
    warnings: list[str] = []
    if snapshot.warning:
        warnings.append(str(snapshot.warning))
    if 0 <= generated - prev_4h_end < _SETTLEMENT_GRACE_MS:
        warnings.append("刚过 4H 整点，交易所账单可能仍在结算入账中")

    pair_by_ccy = {pair.base_ccy.upper(): pair for pair in snapshot.pairs}
    prices: dict[str, Decimal] = {}
    for ccy, pair in pair_by_ccy.items():
        for raw_px in (pair.spot_price, pair.mark_price, pair.perp_price):
            px = _opt_decimal(raw_px)
            if px is not None and px > _ZERO:
                prices[ccy] = px
                break

    raw_account = getattr(portfolio, "_cached_raw_account", None)
    raw_health_obj = raw_account[1] if raw_account is not None and len(raw_account) > 1 else None
    raw_balances = raw_account[2] if raw_account is not None and len(raw_account) > 2 else {}
    raw_swaps = raw_account[3] if raw_account is not None and len(raw_account) > 3 else []
    cached_borrow_map = getattr(portfolio, "_cached_borrow_map", None) or {}

    trading_equity_usd = _opt_decimal(getattr(snapshot.account_health, "total_equity_usd", None))
    margin_ratio = _opt_decimal(getattr(snapshot.account_health, "margin_ratio", None))
    unrealized_pnl_usd = _opt_decimal(getattr(snapshot.account_health, "unrealized_pnl_usd", None))
    monitor = getattr(snapshot, "capital_monitor", None)
    safety_level = getattr(monitor, "safety_level", "unknown") or "unknown"
    safety_label = getattr(monitor, "safety_label", "未知") or "未知"

    usdt_usd_rate: Decimal | None = None
    asset_val: dict[str, Any] | None = None
    gateway: Any = None

    if credentials_configured:
        try:
            async with portfolio._gateway_lock:
                gateway = await portfolio._get_gateway()
                if venue == "OKX":
                    rate_fn = getattr(gateway, "get_usdt_usd_rate", None)
                    if callable(rate_fn):
                        try:
                            usdt_usd_rate = await rate_fn()
                        except Exception as exc:
                            warnings.append(f"USDT/USD 汇率查询失败：{type(exc).__name__}")
                    val_fn = getattr(gateway, "get_asset_valuation_usdt", None)
                    if callable(val_fn):
                        try:
                            asset_val = await val_fn()
                        except Exception as exc:
                            warnings.append(
                                f"全账户资产估值未获取（仅统计交易账户）：{type(exc).__name__}"
                            )
                else:
                    usdt_usd_rate = Decimal("1")
        except Exception as exc:
            warnings.append(f"账户网关连接失败：{type(exc).__name__}（{exc}）")

    # Accurate USDT valuation
    trading_equity_usdt: Decimal | None = None
    funding_account_usdt: Decimal | None = None
    earn_account_usdt: Decimal | None = None
    classic_account_usdt: Decimal | None = None
    exchange_valuation_total_usdt: Decimal | None = None
    valuation_scope = "trading_only"

    if asset_val and isinstance(asset_val, dict):
        exchange_valuation_total_usdt = _opt_decimal(asset_val.get("totalBal"))
        details = asset_val.get("details")
        if isinstance(details, dict):
            funding_account_usdt = _opt_decimal(details.get("funding"))
            earn_account_usdt = _opt_decimal(details.get("earn"))
            classic_account_usdt = _opt_decimal(details.get("classic"))
            val_trading = _opt_decimal(details.get("trading"))
        else:
            val_trading = None
    else:
        val_trading = None

    if venue == "OKX":
        if trading_equity_usd is not None and usdt_usd_rate is not None and usdt_usd_rate > _ZERO:
            trading_equity_usdt = trading_equity_usd / usdt_usd_rate
        elif val_trading is not None:
            trading_equity_usdt = val_trading
            if trading_equity_usd is not None:
                warnings.append("USDT/USD 汇率未获取，交易账户采用 OKX 资产估值接口结果")
        elif trading_equity_usd is not None:
            trading_equity_usdt = trading_equity_usd
            warnings.append("USDT/USD 汇率未获取，交易账户价值暂按 USD 权益展示")
    else:
        trading_equity_usdt = trading_equity_usd

    if asset_val and isinstance(asset_val, dict):
        extra_buckets = [
            v
            for v in (funding_account_usdt, earn_account_usdt, classic_account_usdt)
            if v is not None
        ]
        if trading_equity_usdt is not None:
            total_usdt = trading_equity_usdt + sum(extra_buckets, _ZERO)
            valuation_scope = "all_accounts"
        elif exchange_valuation_total_usdt is not None:
            total_usdt = exchange_valuation_total_usdt
            valuation_scope = "all_accounts"
        else:
            total_usdt = None
    else:
        total_usdt = trading_equity_usdt

    async def _ref_price(currency: str) -> Decimal:
        ccy = currency.upper()
        if ccy in _STABLE_USDT:
            return Decimal("1")
        if ccy == "USD":
            if usdt_usd_rate is not None and usdt_usd_rate > _ZERO:
                return Decimal("1") / usdt_usd_rate
            return Decimal("1")
        if ccy in prices:
            return prices[ccy]
        if gateway is None:
            raise ValueError(f"{ccy} 缺少 USDT 折算价")
        fn = getattr(gateway, "get_ticker", None)
        symbol = f"{ccy}USDT" if venue == "BINANCE" else f"{ccy}-USDT"
        try:
            async with portfolio._gateway_lock:
                ticker = await fn(symbol, inst_type=InstrumentType.SPOT) if callable(fn) else None
            price = _decimal(ticker.ref_price if ticker is not None else None)
            if price <= _ZERO:
                raise ValueError("现货参考价非正")
        except Exception as exc:
            raise ValueError(f"{ccy} 缺少 USDT 折算价") from exc
        prices[ccy] = price
        return price

    # Accrued unpaid interest from current balances
    accrued_unpaid_interest_usdt: Decimal | None = Decimal("0") if raw_balances else None
    if raw_balances:
        accrued_acc = _ZERO
        for ccy, bal in raw_balances.items():
            int_base = abs(getattr(bal, "interest_base", _ZERO) or _ZERO)
            if int_base <= _ZERO:
                continue
            try:
                px = await _ref_price(ccy)
                accrued_acc += int_base * px
            except ValueError as exc:
                accrued_unpaid_interest_usdt = None
                warnings.append(f"待结未扣利息未完整折算：{exc}")
                break
        else:
            accrued_unpaid_interest_usdt = accrued_acc

    # Single bounded paginated fetch for funding (type=8) and interest (type=7)
    fetch_start = min(yday_start, prev_4h_start)
    fetch_end = max(generated + 1000, curr_4h_end + _SETTLEMENT_GRACE_MS)

    funding_ok = False
    interest_ok = False
    raw_funding_rows: list[dict[str, Any]] = []
    raw_interest_rows: list[dict[str, Any]] = []

    if credentials_configured and gateway is not None:
        async with portfolio._gateway_lock:
            try:
                raw_funding_rows = await _fetch_bills(gateway, "8", fetch_start, fetch_end)
                funding_ok = True
            except Exception as exc:
                warnings.append(f"资金费账单未完整获取：{type(exc).__name__}（{exc}）")
            try:
                raw_interest_rows = await _fetch_bills(gateway, "7", fetch_start, fetch_end)
                interest_ok = True
            except Exception as exc:
                warnings.append(f"借息账单未完整获取：{type(exc).__name__}（{exc}）")
    elif not credentials_configured:
        warnings.append("未配置账户只读凭据，无法查询资金费与借息账单")

    yday_funding: dict[str, Decimal] = {}
    yday_funding_cnt: dict[str, int] = {}
    yday_interest: dict[str, Decimal] = {}
    yday_interest_coin: dict[str, Decimal] = {}
    yday_interest_cnt: dict[str, int] = {}

    last4h_funding: dict[str, Decimal] = {}
    last4h_funding_cnt: dict[str, int] = {}
    last4h_interest: dict[str, Decimal] = {}
    last4h_interest_coin: dict[str, Decimal] = {}
    last4h_interest_cnt: dict[str, int] = {}

    curr4h_funding: dict[str, Decimal] = {}
    curr4h_funding_hours: dict[str, set[int]] = {}
    curr4h_interest: dict[str, Decimal] = {}
    curr4h_interest_hours: dict[str, set[int]] = {}

    if funding_ok:
        try:
            for row in raw_funding_rows:
                ts = int(row.get("ts") or 0)
                inst = str(row.get("instId") or "")
                ccy = extract_base_ccy(inst) if inst else str(row.get("ccy") or "").upper()
                if not ccy:
                    raise ValueError("资金费账单缺少币种")
                if not inst and ccy in _CASH:
                    raise ValueError("资金费账单缺少合约，无法归属币种")
                val = row.get("pnl")
                if val is None or val == "":
                    val = row.get("balChg")
                amt = _decimal(val)
                bill_ccy = str(row.get("ccy") or "USDT").upper()
                px = await _ref_price(bill_ccy) if amt != _ZERO else Decimal("1")
                amt_usdt = amt * px
                if yday_start <= ts < yday_end:
                    yday_funding[ccy] = yday_funding.get(ccy, _ZERO) + amt_usdt
                    yday_funding_cnt[ccy] = yday_funding_cnt.get(ccy, 0) + 1
                if _in_4h_window(ts, prev_4h_start, prev_4h_end):
                    last4h_funding[ccy] = last4h_funding.get(ccy, _ZERO) + amt_usdt
                    last4h_funding_cnt[ccy] = last4h_funding_cnt.get(ccy, 0) + 1
                if _in_4h_window(ts, curr_4h_start, curr_4h_end):
                    curr4h_funding[ccy] = curr4h_funding.get(ccy, _ZERO) + amt_usdt
                    curr4h_funding_hours.setdefault(ccy, set()).add(_nearest_hour_ms(ts))
        except Exception as exc:
            funding_ok = False
            warnings.append(f"资金费账单解析失败：{type(exc).__name__}（{exc}）")

    if interest_ok:
        try:
            for row in raw_interest_rows:
                ts = int(row.get("ts") or 0)
                ccy = str(row.get("ccy") or "").upper()
                if not ccy:
                    raise ValueError("计息账单缺少币种")
                coin_cost = _parse_interest_coin_cost(row)
                px = await _ref_price(ccy) if coin_cost != _ZERO else Decimal("1")
                cost_usdt = coin_cost * px
                if yday_start <= ts < yday_end:
                    yday_interest[ccy] = yday_interest.get(ccy, _ZERO) + cost_usdt
                    yday_interest_coin[ccy] = yday_interest_coin.get(ccy, _ZERO) + coin_cost
                    yday_interest_cnt[ccy] = yday_interest_cnt.get(ccy, 0) + 1
                if _in_4h_window(ts, prev_4h_start, prev_4h_end):
                    last4h_interest[ccy] = last4h_interest.get(ccy, _ZERO) + cost_usdt
                    last4h_interest_coin[ccy] = last4h_interest_coin.get(ccy, _ZERO) + coin_cost
                    last4h_interest_cnt[ccy] = last4h_interest_cnt.get(ccy, 0) + 1
                if _in_4h_window(ts, curr_4h_start, curr_4h_end):
                    curr4h_interest[ccy] = curr4h_interest.get(ccy, _ZERO) + cost_usdt
                    curr4h_interest_hours.setdefault(ccy, set()).add(_nearest_hour_ms(ts))
        except Exception as exc:
            interest_ok = False
            warnings.append(f"借息账单解析失败：{type(exc).__name__}（{exc}）")

    # Best-effort yesterday trading fees from local fill stores
    yday_fees: dict[str, Decimal] = {}
    fees_known = state_store is not None or market_snipe_store is not None
    seen_fills: dict[tuple[str, str, str, str], dict[str, Any]] = {}
    for store_name, store in (("普通任务", state_store), ("循环市价抢币", market_snipe_store)):
        if store is None:
            continue
        try:
            limit = 10000 if store_name == "循环市价抢币" else 5000
            entries = await store.load_fills_since(yday_start, until_ts_ms=yday_end, limit=limit + 1)
            if len(entries) > limit:
                raise ValueError("成交条数超过读取上限")
            for entry in entries:
                raw = entry["fill"] if isinstance(entry, dict) else asdict(entry[1])
                if not yday_start <= int(raw["ts_ms"]) < yday_end:
                    continue
                if raw.get("fill_id") in (None, ""):
                    raise ValueError("成交缺少 fill_id")
                key = (
                    str(raw["venue"]).lower(),
                    str(raw["inst_type"]).lower(),
                    str(raw["symbol"]).upper(),
                    str(raw["fill_id"]),
                )
                seen_fills[key] = raw
        except Exception as exc:
            fees_known = False
            warnings.append(f"{store_name}昨日手续费未完整读取：{type(exc).__name__}（{exc}）")

    if fees_known:
        for raw in seen_fills.values():
            ccy = extract_base_ccy(str(raw["symbol"]))
            try:
                amount = _decimal(raw["fee"])
                fee_ccy = str(raw["fee_ccy"]).upper()
                if amount == _ZERO:
                    px = Decimal("1")
                elif fee_ccy in _STABLE_USDT:
                    px = Decimal("1")
                elif fee_ccy == "USD":
                    px = await _ref_price("USD")
                elif fee_ccy == ccy:
                    px = _decimal(raw["fill_price"])
                else:
                    px = await _ref_price(fee_ccy)
                if px <= _ZERO:
                    raise ValueError(f"{fee_ccy} 折算价非正")
                yday_fees[ccy] = yday_fees.get(ccy, _ZERO) + amount * px
            except Exception as exc:
                fees_known = False
                warnings.append(f"{ccy} 昨日手续费未完整折算：{exc}")
                break

    # --- Build Yesterday Section ---
    yday_total_funding = sum(yday_funding.values(), _ZERO) if funding_ok else None
    yday_total_interest = sum(yday_interest.values(), _ZERO) if interest_ok else None
    yday_net_pnl = (
        (yday_total_funding - yday_total_interest)
        if (yday_total_funding is not None and yday_total_interest is not None)
        else None
    )
    yday_total_fees = sum(yday_fees.values(), _ZERO) if fees_known else None
    yday_net_after_fees = (
        (yday_net_pnl - yday_total_fees)
        if (yday_net_pnl is not None and yday_total_fees is not None)
        else None
    )
    eq_for_roe = trading_equity_usdt or trading_equity_usd
    yday_roe_pct: Decimal | None = None
    yday_ann_roe_pct: Decimal | None = None
    if yday_net_pnl is not None and eq_for_roe is not None and eq_for_roe > _ZERO:
        yday_roe_pct = (yday_net_pnl / eq_for_roe) * Decimal("100")
        yday_ann_roe_pct = yday_roe_pct * Decimal("365")

    yday_ccys = set(yday_funding) | set(yday_interest) | (set(yday_fees) if fees_known else set())
    yday_rows_raw: list[tuple[Decimal, dict[str, Any]]] = []
    for ccy in sorted(yday_ccys):
        f_val = yday_funding.get(ccy, _ZERO) if funding_ok else None
        i_val = yday_interest.get(ccy, _ZERO) if interest_ok else None
        i_coin = yday_interest_coin.get(ccy, _ZERO) if interest_ok else None
        net_val = (f_val - i_val) if (f_val is not None and i_val is not None) else None
        fee_val = yday_fees.get(ccy, _ZERO) if fees_known else None
        if (
            (f_val is None or f_val == _ZERO)
            and (i_val is None or i_val == _ZERO)
            and (fee_val is None or fee_val == _ZERO)
        ):
            continue
        sort_key = net_val if net_val is not None else (f_val if f_val is not None else _ZERO)
        yday_rows_raw.append(
            (
                sort_key,
                {
                    "base_ccy": ccy,
                    "funding_usdt": _q(f_val, 4),
                    "funding_count": yday_funding_cnt.get(ccy, 0),
                    "interest_usdt": _q(i_val, 4),
                    "interest_coin": dec_to_str(i_coin) if i_coin is not None else None,
                    "interest_count": yday_interest_cnt.get(ccy, 0),
                    "net_pnl_usdt": _q(net_val, 4),
                    "trading_fee_usdt": _q(fee_val, 4),
                    "is_active_position": ccy in pair_by_ccy,
                },
            )
        )
    yday_rows_raw.sort(key=lambda item: (item[0], item[1]["base_ccy"]), reverse=True)
    yday_date_str = datetime.fromtimestamp(yday_start / 1000, tz=_TZ_BJT).strftime("%Y-%m-%d")

    # --- Build Last 4H Section ---
    last4h_total_funding = sum(last4h_funding.values(), _ZERO) if funding_ok else None
    last4h_total_interest = sum(last4h_interest.values(), _ZERO) if interest_ok else None
    last4h_net_pnl = (
        (last4h_total_funding - last4h_total_interest)
        if (last4h_total_funding is not None and last4h_total_interest is not None)
        else None
    )
    last4h_ccys = set(last4h_funding) | set(last4h_interest)
    last4h_rows_raw: list[tuple[Decimal, dict[str, Any]]] = []
    for ccy in sorted(last4h_ccys):
        f_val = last4h_funding.get(ccy, _ZERO) if funding_ok else None
        i_val = last4h_interest.get(ccy, _ZERO) if interest_ok else None
        i_coin = last4h_interest_coin.get(ccy, _ZERO) if interest_ok else None
        net_val = (f_val - i_val) if (f_val is not None and i_val is not None) else None
        if (f_val is None or f_val == _ZERO) and (i_val is None or i_val == _ZERO):
            continue
        pair = pair_by_ccy.get(ccy)
        sort_key = net_val if net_val is not None else (f_val if f_val is not None else _ZERO)
        last4h_rows_raw.append(
            (
                sort_key,
                {
                    "base_ccy": ccy,
                    "interval_hours": pair.interval_hours if pair is not None else None,
                    "funding_usdt": _q(f_val, 4),
                    "funding_count": last4h_funding_cnt.get(ccy, 0),
                    "interest_usdt": _q(i_val, 4),
                    "interest_coin": dec_to_str(i_coin) if i_coin is not None else None,
                    "interest_count": last4h_interest_cnt.get(ccy, 0),
                    "net_pnl_usdt": _q(net_val, 4),
                    "is_active_position": pair is not None,
                },
            )
        )
    last4h_rows_raw.sort(key=lambda item: (item[0], item[1]["base_ccy"]), reverse=True)

    # --- Build Next 4H Estimate Section ---
    next_ccys = (
        set(pair_by_ccy)
        | {
            ccy.upper()
            for ccy, bal in raw_balances.items()
            if (getattr(bal, "liability_base", _ZERO) or _ZERO) > _ZERO
        }
        | set(curr4h_funding)
        | set(curr4h_interest)
    )
    spot_qty_by_ccy: dict[str, Decimal] = {}
    perp_qty_by_ccy: dict[str, Decimal] = {}
    liab_by_ccy: dict[str, Decimal] = {}
    ref_price_by_ccy: dict[str, Decimal] = {}
    arb_notional_by_ccy: dict[str, Decimal] = {}
    interval_by_ccy: dict[str, Decimal | None] = {}
    funding_rate_by_ccy: dict[str, Decimal | None] = {}
    predicted_rate_by_ccy: dict[str, Decimal | None] = {}
    next_funding_ts_by_ccy: dict[str, int | None] = {}
    borrow_hourly_by_ccy: dict[str, Decimal] = {}
    borrow_apr_by_ccy: dict[str, Decimal | None] = {}
    funding_snaps_by_sym: dict[str, FundingSnapshot] = {}
    mark_prices_by_sym: dict[str, Decimal] = {}

    for ccy in next_ccys:
        pair = pair_by_ccy.get(ccy)
        spot_val = (
            _opt_decimal(getattr(pair, "spot_base", None))
            if pair is not None
            else (getattr(raw_balances.get(ccy), "equity_base", _ZERO) or _ZERO)
        )
        spot_qty_by_ccy[ccy] = spot_val if spot_val is not None else _ZERO
        perp_val = _opt_decimal(pair.perp_base) if pair is not None else _ZERO
        perp_qty_by_ccy[ccy] = perp_val if perp_val is not None else _ZERO
        liab_by_ccy[ccy] = (
            (_opt_decimal(pair.spot_liability_base) or _ZERO)
            if pair is not None
            else (getattr(raw_balances.get(ccy), "liability_base", _ZERO) or _ZERO)
        )
        ref_px = _ZERO
        if pair is not None:
            for cand in (pair.mark_price, pair.perp_price, pair.spot_price):
                c_dec = _opt_decimal(cand)
                if c_dec is not None and c_dec > _ZERO:
                    ref_px = c_dec
                    break
            m_px = _opt_decimal(pair.mark_price)
            if m_px is not None and m_px > _ZERO and getattr(pair, "perp_symbol", None):
                mark_prices_by_sym[str(pair.perp_symbol)] = m_px
        if ref_px <= _ZERO:
            if ccy in _STABLE_USDT:
                ref_px = Decimal("1")
            elif ccy == "USD":
                ref_px = (
                    Decimal("1") / usdt_usd_rate
                    if (usdt_usd_rate is not None and usdt_usd_rate > _ZERO)
                    else Decimal("1")
                )
            elif ccy in prices:
                ref_px = prices[ccy]
        ref_price_by_ccy[ccy] = ref_px
        if pair is not None:
            arb_n = _opt_decimal(pair.arb_notional_usdt)
            if arb_n is not None:
                arb_notional_by_ccy[ccy] = arb_n
            intv = _opt_decimal(pair.interval_hours) if pair.interval_hours else None
            f_rate = _opt_decimal(pair.funding_rate)
            p_rate = _opt_decimal(pair.predicted_rate)
            n_ts = pair.next_funding_ts_ms
            interval_by_ccy[ccy] = intv
            funding_rate_by_ccy[ccy] = f_rate
            predicted_rate_by_ccy[ccy] = p_rate
            next_funding_ts_by_ccy[ccy] = n_ts
            if getattr(pair, "perp_symbol", None) and f_rate is not None and n_ts is not None:
                funding_snaps_by_sym[str(pair.perp_symbol)] = FundingSnapshot(
                    venue=VenueId.OKX if venue == "OKX" else VenueId.BINANCE,
                    symbol=str(pair.perp_symbol),
                    funding_rate=f_rate,
                    predicted_rate=p_rate,
                    next_funding_ts_ms=int(n_ts),
                    interval_hours=intv or Decimal("8"),
                    mark_price=_opt_decimal(pair.mark_price),
                )
            b_apr = _opt_decimal(pair.borrow_apr_pct)
            borrow_apr_by_ccy[ccy] = b_apr

        borrow_snap = cached_borrow_map.get(ccy)
        if borrow_snap is not None and getattr(borrow_snap, "hourly_rate", None) is not None:
            borrow_hourly_by_ccy[ccy] = borrow_snap.hourly_rate
            if ccy not in borrow_apr_by_ccy or borrow_apr_by_ccy[ccy] is None:
                borrow_apr_by_ccy[ccy] = borrow_snap.annualized_apr_pct
        elif pair is not None and pair.borrow_apr_pct is not None:
            b_apr_val = _opt_decimal(pair.borrow_apr_pct) or _ZERO
            borrow_hourly_by_ccy[ccy] = b_apr_val / Decimal("876000")
        else:
            borrow_hourly_by_ccy[ccy] = _ZERO

    next4h_dict = _compute_next_4h(
        generated=generated,
        curr_4h_start=curr_4h_start,
        curr_4h_end=curr_4h_end,
        ccy_universe=next_ccys,
        spot_qty_by_ccy=spot_qty_by_ccy,
        perp_qty_by_ccy=perp_qty_by_ccy,
        liab_by_ccy=liab_by_ccy,
        ref_price_by_ccy=ref_price_by_ccy,
        arb_notional_by_ccy=arb_notional_by_ccy,
        interval_by_ccy=interval_by_ccy,
        funding_rate_by_ccy=funding_rate_by_ccy,
        predicted_rate_by_ccy=predicted_rate_by_ccy,
        next_funding_ts_by_ccy=next_funding_ts_by_ccy,
        borrow_hourly_by_ccy=borrow_hourly_by_ccy,
        borrow_apr_by_ccy=borrow_apr_by_ccy,
        curr4h_funding=curr4h_funding,
        curr4h_funding_hours=curr4h_funding_hours,
        curr4h_interest=curr4h_interest,
        curr4h_interest_hours=curr4h_interest_hours,
        funding_ok=funding_ok,
        interest_ok=interest_ok,
    )

    dedup_warnings = list(dict.fromkeys(warnings))
    payload = {
        "venue": venue.lower(),
        "stream_mode": "rest",
        "credentials_configured": credentials_configured,
        "generated_ts_ms": generated,
        "warnings": dedup_warnings,
        "valuation": {
            "total_usdt": _q(total_usdt, 2),
            "trading_equity_usdt": _q(trading_equity_usdt, 2),
            "trading_equity_usd": _q(trading_equity_usd, 2),
            "usdt_usd_rate": dec_to_str(usdt_usd_rate) if usdt_usd_rate is not None else None,
            "funding_account_usdt": _q(funding_account_usdt, 2),
            "earn_account_usdt": _q(earn_account_usdt, 2),
            "classic_account_usdt": _q(classic_account_usdt, 2),
            "exchange_valuation_total_usdt": _q(exchange_valuation_total_usdt, 2),
            "valuation_scope": valuation_scope,
            "unrealized_pnl_usd": _q(unrealized_pnl_usd, 2),
            "accrued_unpaid_interest_usdt": _q(accrued_unpaid_interest_usdt, 4),
            "margin_ratio": _q(margin_ratio, 2),
            "safety_level": safety_level,
            "safety_label": safety_label,
        },
        "yesterday": {
            "date": yday_date_str,
            "window_start_ts_ms": yday_start,
            "window_end_ts_ms": yday_end,
            "funding_usdt": _q(yday_total_funding, 4),
            "interest_usdt": _q(yday_total_interest, 4),
            "net_pnl_usdt": _q(yday_net_pnl, 4),
            "trading_fee_usdt": _q(yday_total_fees, 4),
            "net_after_fees_usdt": _q(yday_net_after_fees, 4),
            "daily_roe_pct": _q(yday_roe_pct, 4),
            "annualized_roe_pct": _q(yday_ann_roe_pct, 2),
            "coins": [item[1] for item in yday_rows_raw],
        },
        "last_4h": {
            "window_label": _format_4h_window_label(prev_4h_start, prev_4h_end, generated),
            "window_start_ts_ms": prev_4h_start,
            "window_end_ts_ms": prev_4h_end,
            "funding_usdt": _q(last4h_total_funding, 4),
            "interest_usdt": _q(last4h_total_interest, 4),
            "net_pnl_usdt": _q(last4h_net_pnl, 4),
            "coins": [item[1] for item in last4h_rows_raw],
        },
        "next_4h": next4h_dict,
    }

    hydration = {
        "health": raw_health_obj,
        "balances": dict(raw_balances) if raw_balances else {},
        "positions": {pos.base_ccy.upper(): pos for pos in (raw_swaps or [])},
        "pairs": list(snapshot.pairs),
        "usdt_usd_rate": usdt_usd_rate,
        "funding_map": funding_snaps_by_sym,
        "mark_prices": mark_prices_by_sym,
        "spot_prices": prices,
        "borrow_map": dict(cached_borrow_map),
        "funding_account_usdt": funding_account_usdt,
        "earn_account_usdt": earn_account_usdt,
        "classic_account_usdt": classic_account_usdt,
        "exchange_valuation_total_usdt": exchange_valuation_total_usdt,
        "valuation_scope": valuation_scope,
        "curr4h_funding": curr4h_funding,
        "curr4h_funding_hours": curr4h_funding_hours,
        "curr4h_interest": curr4h_interest,
        "curr4h_interest_hours": curr4h_interest_hours,
        "funding_ok": funding_ok,
        "interest_ok": interest_ok,
        "base_safety_level": safety_level,
        "base_safety_label": safety_label,
        "base_warnings": [
            w for w in dedup_warnings if w != "刚过 4H 整点，交易所账单可能仍在结算入账中"
        ],
        "yday_net_pnl": yday_net_pnl,
    }
    return payload, hydration


async def collect_account_overview(
    portfolio: Any,
    *,
    state_store: Any = None,
    market_snipe_store: Any = None,
    force_refresh: bool = False,
    ref_ts_ms: int | None = None,
) -> dict[str, Any]:
    """Collect accurate USDT valuation, yesterday PnL, last 4H and next 4H funding/interest."""
    payload, _ = await _collect_overview_bundle(
        portfolio,
        state_store=state_store,
        market_snipe_store=market_snipe_store,
        force_refresh=force_refresh,
        ref_ts_ms=ref_ts_ms,
    )
    return payload


class AccountOverviewLiveService:
    """Real-time OKX WS-backed account overview stream with boundary-only REST bill caching."""

    def __init__(
        self,
        portfolio: Any,
        *,
        state_store: Any = None,
        market_snipe_store: Any = None,
        on_update: Callable[[], None] | None = None,
    ) -> None:
        self._portfolio = portfolio
        self._state_store = state_store
        self._market_snipe_store = market_snipe_store
        self._on_update = on_update

        self._running = False
        self._task: asyncio.Task[None] | None = None
        self._bg_tasks: set[asyncio.Task[None]] = set()
        self._refresh_lock = asyncio.Lock()

        self._ws_attached_gw: Any = None
        self._base_on_account: Callable[[dict[str, Any]], Any] | None = None
        self._ws_active = False
        self._last_ws_ts_ms = 0
        self._subscribed_perps: set[str] = set()

        # Live WS-updated fields
        self._health: AccountHealth | None = None
        self._balances: dict[str, SpotBalanceSnapshot] = {}
        self._positions: dict[str, PerpPositionSnapshot] = {}
        self._usdt_usd_rate: Decimal | None = None
        self._funding: dict[str, FundingSnapshot] = {}
        self._mark_prices: dict[str, Decimal] = {}
        self._prices: dict[str, Decimal] = {}
        self._borrow_map: dict[str, BorrowRateSnapshot] = {}

        # Slow / boundary-cached fields
        self._base_overview: dict[str, Any] | None = None
        self._funding_account_usdt: Decimal | None = None
        self._earn_account_usdt: Decimal | None = None
        self._classic_account_usdt: Decimal | None = None
        self._exchange_valuation_total_usdt: Decimal | None = None
        self._valuation_scope: str = "trading_only"
        self._base_safety_level: str = "unknown"
        self._base_safety_label: str = "未知"
        self._base_warnings: list[str] = []
        self._yday_net_pnl: Decimal | None = None

        self._curr4h_funding: dict[str, Decimal] = {}
        self._curr4h_funding_hours: dict[str, set[int]] = {}
        self._curr4h_interest: dict[str, Decimal] = {}
        self._curr4h_interest_hours: dict[str, set[int]] = {}
        self._funding_ok: bool = False
        self._interest_ok: bool = False

        self._yday_cache_key: tuple[str, bool] | None = None
        self._last4h_cache_key: tuple[int, bool] | None = None
        self._curr4h_cache_key: tuple[int, int, bool] | None = None
        self._slow_meta_mono: float = 0.0

        # When each live value last arrived, so readers can prefer the newer of WS and REST.
        self._seen: dict[tuple[str, str], int] = {}

        self._cached_payload: dict[str, Any] | None = None
        self._dirty = False
        self._revision: int = 0
        self._last_notify_mono: float = 0.0

    @property
    def is_running(self) -> bool:
        return self._running

    def get_latest(self) -> tuple[int, dict[str, Any] | None]:
        if self._dirty:
            self._recompute()
        return self._revision, self._cached_payload

    def _changed(self, kind: str = "", key: str = "") -> None:
        """Record a push. Dozens arrive per second, so the overview is computed when read."""
        self._last_ws_ts_ms = now_ms()
        if kind:
            self._seen[(kind, key)] = self._last_ws_ts_ms
        if self._base_overview is None:
            return
        self._dirty = True
        self._notify()

    def seen_ms(self, kind: str, key: str = "") -> int:
        return self._seen.get((kind, key), 0)

    @property
    def account(self) -> tuple[AccountHealth | None, dict[str, SpotBalanceSnapshot]]:
        return self._health, self._balances

    @property
    def positions(self) -> dict[str, PerpPositionSnapshot]:
        return self._positions

    @property
    def funding(self) -> dict[str, FundingSnapshot]:
        return self._funding

    @property
    def mark_prices(self) -> dict[str, Decimal]:
        return self._mark_prices

    @property
    def borrow_rates(self) -> dict[str, BorrowRateSnapshot]:
        return self._borrow_map

    @property
    def usdt_usd_rate(self) -> Decimal | None:
        return self._usdt_usd_rate

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run_loop(), name="account-overview-ws")

    async def stop(self) -> None:
        self._running = False
        self._ws_active = False
        if self._task is not None and not self._task.done():
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
        self._task = None
        for task in list(self._bg_tasks):
            if not task.done():
                task.cancel()
        if self._bg_tasks:
            await asyncio.gather(*self._bg_tasks, return_exceptions=True)
        self._bg_tasks.clear()

    def _spawn_bg(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    def _mark_boundary_keys(self, ts_ms: int) -> None:
        y_start, y_end = previous_beijing_day_window(ts_ms)
        y_date = datetime.fromtimestamp(y_start / 1000, tz=_TZ_BJT).strftime("%Y-%m-%d")
        y_past_grace = (ts_ms - y_end) >= _SETTLEMENT_GRACE_MS
        self._yday_cache_key = (y_date, y_past_grace)

        (_, prev_end), (curr_start, _) = four_hour_windows(ts_ms)
        l4_past_grace = (ts_ms - prev_end) >= _SETTLEMENT_GRACE_MS
        self._last4h_cache_key = (prev_end, l4_past_grace)

        curr_hour = ((ts_ms + _BEIJING_OFFSET_MS) // _HOUR_MS) * _HOUR_MS - _BEIJING_OFFSET_MS
        h_past_grace = (ts_ms - curr_hour) >= _SETTLEMENT_GRACE_MS
        self._curr4h_cache_key = (curr_start, curr_hour, h_past_grace)
        self._slow_meta_mono = time.monotonic()

    def _needs_boundary_refresh(self, ts_ms: int) -> bool:
        if self._base_overview is None:
            return True
        y_start, y_end = previous_beijing_day_window(ts_ms)
        y_date = datetime.fromtimestamp(y_start / 1000, tz=_TZ_BJT).strftime("%Y-%m-%d")
        y_past_grace = (ts_ms - y_end) >= _SETTLEMENT_GRACE_MS
        if self._yday_cache_key != (y_date, y_past_grace):
            return True

        (_, prev_end), (curr_start, _) = four_hour_windows(ts_ms)
        l4_past_grace = (ts_ms - prev_end) >= _SETTLEMENT_GRACE_MS
        if self._last4h_cache_key != (prev_end, l4_past_grace):
            return True

        curr_hour = ((ts_ms + _BEIJING_OFFSET_MS) // _HOUR_MS) * _HOUR_MS - _BEIJING_OFFSET_MS
        h_past_grace = (ts_ms - curr_hour) >= _SETTLEMENT_GRACE_MS
        if self._curr4h_cache_key != (curr_start, curr_hour, h_past_grace):
            return True

        return False

    async def refresh_now(self, *, force_bills: bool = True) -> dict[str, Any]:
        """Run a full REST hydration and recompute the live overview snapshot."""
        async with self._refresh_lock:
            payload, hydration = await _collect_overview_bundle(
                self._portfolio,
                state_store=self._state_store,
                market_snipe_store=self._market_snipe_store,
                force_refresh=force_bills,
            )
            self._base_overview = payload
            if hydration["health"] is not None:
                self._health = hydration["health"]
            self._balances = hydration["balances"]
            self._positions = hydration["positions"]
            if hydration["usdt_usd_rate"] is not None:
                self._usdt_usd_rate = hydration["usdt_usd_rate"]
            for sym, f_snap in hydration["funding_map"].items():
                self._funding[sym] = f_snap
            for sym, m_px in hydration["mark_prices"].items():
                self._mark_prices[sym] = m_px
            for ccy, s_px in hydration["spot_prices"].items():
                self._prices.setdefault(ccy, s_px)
            self._borrow_map = hydration["borrow_map"]
            self._funding_account_usdt = hydration["funding_account_usdt"]
            self._earn_account_usdt = hydration["earn_account_usdt"]
            self._classic_account_usdt = hydration["classic_account_usdt"]
            self._exchange_valuation_total_usdt = hydration["exchange_valuation_total_usdt"]
            self._valuation_scope = hydration["valuation_scope"]
            self._curr4h_funding = hydration["curr4h_funding"]
            self._curr4h_funding_hours = hydration["curr4h_funding_hours"]
            self._curr4h_interest = hydration["curr4h_interest"]
            self._curr4h_interest_hours = hydration["curr4h_interest_hours"]
            self._funding_ok = hydration["funding_ok"]
            self._interest_ok = hydration["interest_ok"]
            self._base_safety_level = hydration["base_safety_level"]
            self._base_safety_label = hydration["base_safety_label"]
            self._base_warnings = hydration["base_warnings"]
            self._yday_net_pnl = hydration["yday_net_pnl"]
            self._mark_boundary_keys(payload["generated_ts_ms"])

            if self._ws_active:
                await self._ensure_perp_subscriptions()

            self._recompute_and_notify(force_notify=True)
            return self._cached_payload or payload

    async def _refresh_slow_meta(self) -> None:
        if not self._portfolio._has_credentials():
            return
        try:
            async with self._portfolio._gateway_lock:
                gw = await self._portfolio._get_gateway()
                get_br = getattr(gw, "get_all_borrow_rates", None)
                if callable(get_br):
                    with suppress(Exception):
                        self._borrow_map = await get_br()
                get_val = getattr(gw, "get_asset_valuation_usdt", None)
                if callable(get_val):
                    with suppress(Exception):
                        asset_val = await get_val()
                        if isinstance(asset_val, dict):
                            self._exchange_valuation_total_usdt = _opt_decimal(asset_val.get("totalBal"))
                            details = asset_val.get("details")
                            if isinstance(details, dict):
                                self._funding_account_usdt = _opt_decimal(details.get("funding"))
                                self._earn_account_usdt = _opt_decimal(details.get("earn"))
                                self._classic_account_usdt = _opt_decimal(details.get("classic"))
                                self._valuation_scope = "all_accounts"
            self._slow_meta_mono = time.monotonic()
            self._recompute_and_notify()
        except Exception as exc:
            logger.debug("AccountOverview slow meta refresh skipped: {}", exc)

    async def _ensure_perp_subscriptions(self) -> None:
        gw = self._ws_attached_gw
        if gw is None:
            return
        perps = {pos.symbol for pos in self._positions.values()} | set(self._funding)
        missing = sorted(p for p in perps if p and p not in self._subscribed_perps)
        if not missing:
            return
        sub_fn = getattr(gw.ws, "subscribe_funding_and_mark", None)
        if not callable(sub_fn):
            return
        with suppress(Exception):
            await sub_fn(missing)
            self._subscribed_perps.update(missing)

    async def _hydrate_new_position(self, gw: Any, row: dict[str, Any]) -> None:
        inst_id = str(row.get("instId") or "")
        if not inst_id:
            return
        with suppress(Exception):
            meta = await gw.get_instrument_meta(inst_id, InstrumentType.PERP)
            snap = parse_okx_swap_position(row, meta)
            base_ccy = extract_base_ccy(inst_id)
            if snap is None:
                self._positions.pop(base_ccy, None)
            else:
                self._positions[base_ccy] = snap
            await self._ensure_perp_subscriptions()
            self._changed("position", base_ccy)

    async def _attach_ws(self) -> None:
        async with self._portfolio._gateway_lock:
            gw = await self._portfolio._get_gateway()

        if self._ws_attached_gw is not gw:
            self._base_on_account = getattr(gw, "_on_ws_account_push", None) or gw.ws._on_account_push
            self._ws_attached_gw = gw
            self._subscribed_perps.clear()

        def on_account(raw_row: dict[str, Any]) -> None:
            if callable(self._base_on_account):
                with suppress(Exception):
                    self._base_on_account(raw_row)
            with suppress(Exception):
                health = parse_okx_account_health(raw_row)
                balances = parse_okx_balance_details(raw_row)
                self._health = health
                self._balances = balances
                self._changed("account")

        def on_positions(rows: list[dict[str, Any]]) -> None:
            need_meta: list[dict[str, Any]] = []
            need_sub = False
            for row in rows or []:
                inst_id = str(row.get("instId") or "")
                if not inst_id.endswith("-USDT-SWAP"):
                    continue
                base_ccy = extract_base_ccy(inst_id)
                pos_raw = row.get("pos")
                pos_dec = _opt_decimal(pos_raw)
                if pos_raw in (None, "") or pos_dec == _ZERO:
                    self._positions.pop(base_ccy, None)
                    self._changed("position", base_ccy)
                    continue
                meta = gw._meta_cache.get((inst_id, InstrumentType.PERP))
                if meta is None:
                    need_meta.append(row)
                    continue
                self._changed("position", base_ccy)
                snap = parse_okx_swap_position(row, meta)
                if snap is None:
                    self._positions.pop(base_ccy, None)
                else:
                    self._positions[base_ccy] = snap
                    if inst_id not in self._subscribed_perps:
                        need_sub = True
            for row in need_meta:
                self._spawn_bg(self._hydrate_new_position(gw, row))
            if need_sub:
                self._spawn_bg(self._ensure_perp_subscriptions())
            self._changed()

        def on_index_ticker(row: dict[str, Any]) -> None:
            if str(row.get("instId") or "") != "USDT-USD":
                return
            rate = _opt_decimal(row.get("idxPx"))
            if rate is not None and rate > _ZERO:
                self._usdt_usd_rate = rate
                self._changed()

        def on_funding_rate(row: dict[str, Any]) -> None:
            with suppress(Exception):
                snap = parse_okx_funding_snapshot(row)
                self._funding[snap.symbol] = snap
                self._changed("funding", snap.symbol)

        def on_mark_price(row: dict[str, Any]) -> None:
            inst_id = str(row.get("instId") or "")
            px = _opt_decimal(row.get("markPx"))
            if inst_id and px is not None and px > _ZERO:
                self._mark_prices[inst_id] = px
                if inst_id.endswith("-USDT-SWAP"):
                    self._prices[extract_base_ccy(inst_id)] = px
                self._changed("mark", inst_id)

        gw.ws.set_account_callbacks(on_account=on_account, on_positions=on_positions)
        if hasattr(gw.ws, "set_market_callbacks"):
            gw.ws.set_market_callbacks(
                on_index_ticker=on_index_ticker,
                on_funding_rate=on_funding_rate,
                on_mark_price=on_mark_price,
            )

        await gw.ws.subscribe_account_and_positions()
        if hasattr(gw.ws, "subscribe_index_tickers"):
            await gw.ws.subscribe_index_tickers(["USDT-USD"])
        perps = sorted({pos.symbol for pos in self._positions.values()} | set(self._funding))
        if perps and hasattr(gw.ws, "subscribe_funding_and_mark"):
            await gw.ws.subscribe_funding_and_mark(perps)
            self._subscribed_perps.update(perps)

        self._ws_active = True
        if self._last_ws_ts_ms == 0:
            self._last_ws_ts_ms = now_ms()
        self._recompute_and_notify(force_notify=True)
        logger.info(
            "AccountOverview WS streams subscribed (account, positions, USDT-USD, {} swaps)",
            len(perps),
        )

    def _recompute_and_notify(self, *, force_notify: bool = False) -> None:
        if self._base_overview is None:
            return
        self._recompute()
        self._notify(force=force_notify)

    def _notify(self, *, force: bool = False) -> None:
        now_mono = time.monotonic()
        if self._on_update is not None and (
            force or (now_mono - self._last_notify_mono) >= _NOTIFY_THROTTLE_SEC
        ):
            self._last_notify_mono = now_mono
            with suppress(Exception):
                self._on_update()

    def _recompute(self) -> None:
        self._dirty = False
        generated = now_ms()
        base = self._base_overview
        valuation = dict(base.get("valuation") or {})
        yesterday = dict(base.get("yesterday") or {})
        last_4h = dict(base.get("last_4h") or {})

        # 1. Recompute accurate USDT valuation from live WS health/balances/fx
        health = self._health
        trading_equity_usd = (
            _opt_decimal(health.total_equity_usd)
            if health is not None
            else _opt_decimal(valuation.get("trading_equity_usd"))
        )
        margin_ratio = (
            _opt_decimal(health.margin_ratio)
            if health is not None
            else _opt_decimal(valuation.get("margin_ratio"))
        )
        unrealized_pnl_usd = (
            _opt_decimal(health.unrealized_pnl_usd)
            if health is not None
            else _opt_decimal(valuation.get("unrealized_pnl_usd"))
        )
        usdt_usd_rate = self._usdt_usd_rate or _opt_decimal(valuation.get("usdt_usd_rate"))

        trading_equity_usdt: Decimal | None = None
        if trading_equity_usd is not None and usdt_usd_rate is not None and usdt_usd_rate > _ZERO:
            trading_equity_usdt = trading_equity_usd / usdt_usd_rate
        else:
            trading_equity_usdt = _opt_decimal(valuation.get("trading_equity_usdt")) or trading_equity_usd

        extra_buckets = [
            v
            for v in (self._funding_account_usdt, self._earn_account_usdt, self._classic_account_usdt)
            if v is not None
        ]
        if trading_equity_usdt is not None:
            total_usdt: Decimal | None = trading_equity_usdt + sum(extra_buckets, _ZERO)
        else:
            total_usdt = _opt_decimal(valuation.get("total_usdt"))

        # Live accrued unpaid interest from WS balances
        accrued_unpaid: Decimal | None = Decimal("0") if self._balances else _opt_decimal(
            valuation.get("accrued_unpaid_interest_usdt")
        )
        if self._balances:
            acc = _ZERO
            for ccy, bal in self._balances.items():
                int_base = abs(getattr(bal, "interest_base", _ZERO) or _ZERO)
                if int_base <= _ZERO:
                    continue
                u = ccy.upper()
                if u in _STABLE_USDT:
                    px = Decimal("1")
                elif u == "USD":
                    px = (
                        Decimal("1") / usdt_usd_rate
                        if (usdt_usd_rate is not None and usdt_usd_rate > _ZERO)
                        else Decimal("1")
                    )
                else:
                    px = self._mark_prices.get(f"{u}-USDT-SWAP") or self._prices.get(u) or _ZERO
                if px <= _ZERO:
                    accrued_unpaid = None
                    break
                acc += int_base * px
            else:
                accrued_unpaid = acc

        safety_level, safety_label = _compute_safety_status(
            margin_ratio, self._base_safety_level, self._base_safety_label
        )
        valuation.update(
            {
                "total_usdt": _q(total_usdt, 2),
                "trading_equity_usdt": _q(trading_equity_usdt, 2),
                "trading_equity_usd": _q(trading_equity_usd, 2),
                "usdt_usd_rate": dec_to_str(usdt_usd_rate) if usdt_usd_rate is not None else None,
                "funding_account_usdt": _q(self._funding_account_usdt, 2),
                "earn_account_usdt": _q(self._earn_account_usdt, 2),
                "classic_account_usdt": _q(self._classic_account_usdt, 2),
                "exchange_valuation_total_usdt": _q(self._exchange_valuation_total_usdt, 2),
                "valuation_scope": self._valuation_scope,
                "unrealized_pnl_usd": _q(unrealized_pnl_usd, 2),
                "accrued_unpaid_interest_usdt": _q(accrued_unpaid, 4),
                "margin_ratio": _q(margin_ratio, 2),
                "safety_level": safety_level,
                "safety_label": safety_label,
            }
        )

        # 2. Update yesterday ROE against live trading equity
        eq_for_roe = trading_equity_usdt or trading_equity_usd
        if self._yday_net_pnl is not None and eq_for_roe is not None and eq_for_roe > _ZERO:
            roe_pct = (self._yday_net_pnl / eq_for_roe) * Decimal("100")
            yesterday["daily_roe_pct"] = _q(roe_pct, 4)
            yesterday["annualized_roe_pct"] = _q(roe_pct * Decimal("365"), 2)

        # 3. Recompute next_4h from live WS positions, balances, funding, mark prices
        (_, prev_4h_end), (curr_4h_start, curr_4h_end) = four_hour_windows(generated)
        if last_4h.get("window_start_ts_ms") is not None and last_4h.get("window_end_ts_ms") is not None:
            last_4h["window_label"] = _format_4h_window_label(
                int(last_4h["window_start_ts_ms"]), int(last_4h["window_end_ts_ms"]), generated
            )

        next_ccys = (
            set(self._positions)
            | {
                ccy.upper()
                for ccy, bal in self._balances.items()
                if ccy.upper() not in _CASH
                and (
                    (getattr(bal, "liability_base", _ZERO) or _ZERO) > _ZERO
                    or (getattr(bal, "equity_base", _ZERO) or _ZERO) != _ZERO
                )
            }
            | {
                ccy.upper()
                for ccy, bal in self._balances.items()
                if (getattr(bal, "liability_base", _ZERO) or _ZERO) > _ZERO
            }
            | set(self._curr4h_funding)
            | set(self._curr4h_interest)
        )
        spot_qty_by_ccy: dict[str, Decimal] = {}
        perp_qty_by_ccy: dict[str, Decimal] = {}
        liab_by_ccy: dict[str, Decimal] = {}
        ref_price_by_ccy: dict[str, Decimal] = {}
        arb_notional_by_ccy: dict[str, Decimal] = {}
        interval_by_ccy: dict[str, Decimal | None] = {}
        funding_rate_by_ccy: dict[str, Decimal | None] = {}
        predicted_rate_by_ccy: dict[str, Decimal | None] = {}
        next_funding_ts_by_ccy: dict[str, int | None] = {}
        borrow_hourly_by_ccy: dict[str, Decimal] = {}
        borrow_apr_by_ccy: dict[str, Decimal | None] = {}

        for ccy in next_ccys:
            bal = self._balances.get(ccy)
            pos = self._positions.get(ccy)
            perp_sym = pos.symbol if pos is not None else f"{ccy}-USDT-SWAP"
            f_snap = self._funding.get(perp_sym)

            spot_base = getattr(bal, "equity_base", _ZERO) if bal is not None else _ZERO
            liab_base = getattr(bal, "liability_base", _ZERO) if bal is not None else _ZERO
            perp_base = pos.position_base if pos is not None else _ZERO
            # Ignore dust single-leg non-perp cash balances unless there's liability or curr4h activity
            if (
                perp_base == _ZERO
                and liab_base == _ZERO
                and ccy not in self._curr4h_funding
                and ccy not in self._curr4h_interest
            ):
                m_px = self._mark_prices.get(perp_sym) or self._prices.get(ccy) or _ZERO
                if abs(spot_base) * m_px < Decimal("5"):
                    spot_base = _ZERO

            spot_qty_by_ccy[ccy] = spot_base
            perp_qty_by_ccy[ccy] = perp_base
            liab_by_ccy[ccy] = liab_base

            ref_px = _ZERO
            for cand in (
                self._mark_prices.get(perp_sym),
                pos.mark_price if pos is not None else None,
                f_snap.mark_price if f_snap is not None else None,
                self._prices.get(ccy),
            ):
                if cand is not None and cand > _ZERO:
                    ref_px = cand
                    break
            if ref_px <= _ZERO:
                if ccy in _STABLE_USDT:
                    ref_px = Decimal("1")
                elif ccy == "USD":
                    ref_px = (
                        Decimal("1") / usdt_usd_rate
                        if (usdt_usd_rate is not None and usdt_usd_rate > _ZERO)
                        else Decimal("1")
                    )
            ref_price_by_ccy[ccy] = ref_px
            if ref_px > _ZERO and (spot_base != _ZERO or perp_base != _ZERO):
                arb_notional_by_ccy[ccy] = max(abs(spot_base), abs(perp_base)) * ref_px

            interval_by_ccy[ccy] = f_snap.interval_hours if f_snap is not None else None
            funding_rate_by_ccy[ccy] = f_snap.funding_rate if f_snap is not None else None
            predicted_rate_by_ccy[ccy] = f_snap.predicted_rate if f_snap is not None else None
            next_funding_ts_by_ccy[ccy] = f_snap.next_funding_ts_ms if f_snap is not None else None

            b_snap = self._borrow_map.get(ccy)
            if b_snap is not None and getattr(b_snap, "hourly_rate", None) is not None:
                borrow_hourly_by_ccy[ccy] = b_snap.hourly_rate
                if perp_base > _ZERO or liab_base > _ZERO:
                    borrow_apr_by_ccy[ccy] = b_snap.annualized_apr_pct
                else:
                    borrow_apr_by_ccy[ccy] = Decimal("0")
            else:
                borrow_hourly_by_ccy[ccy] = _ZERO
                borrow_apr_by_ccy[ccy] = Decimal("0")

        next_4h = _compute_next_4h(
            generated=generated,
            curr_4h_start=curr_4h_start,
            curr_4h_end=curr_4h_end,
            ccy_universe=next_ccys,
            spot_qty_by_ccy=spot_qty_by_ccy,
            perp_qty_by_ccy=perp_qty_by_ccy,
            liab_by_ccy=liab_by_ccy,
            ref_price_by_ccy=ref_price_by_ccy,
            arb_notional_by_ccy=arb_notional_by_ccy,
            interval_by_ccy=interval_by_ccy,
            funding_rate_by_ccy=funding_rate_by_ccy,
            predicted_rate_by_ccy=predicted_rate_by_ccy,
            next_funding_ts_by_ccy=next_funding_ts_by_ccy,
            borrow_hourly_by_ccy=borrow_hourly_by_ccy,
            borrow_apr_by_ccy=borrow_apr_by_ccy,
            curr4h_funding=self._curr4h_funding,
            curr4h_funding_hours=self._curr4h_funding_hours,
            curr4h_interest=self._curr4h_interest,
            curr4h_interest_hours=self._curr4h_interest_hours,
            funding_ok=self._funding_ok,
            interest_ok=self._interest_ok,
        )

        warnings = list(self._base_warnings)
        if 0 <= generated - prev_4h_end < _SETTLEMENT_GRACE_MS:
            warnings.append("刚过 4H 整点，交易所账单可能仍在结算入账中")

        self._cached_payload = {
            **base,
            "stream_mode": "ws" if (self._ws_active and self._last_ws_ts_ms > 0) else "rest",
            "generated_ts_ms": generated,
            "warnings": list(dict.fromkeys(warnings)),
            "valuation": valuation,
            "yesterday": yesterday,
            "last_4h": last_4h,
            "next_4h": next_4h,
        }
        self._revision += 1

    async def _run_loop(self) -> None:
        backoff = 2.0
        while self._running:
            try:
                if self._base_overview is None:
                    await self.refresh_now(force_bills=True)
                if not self._ws_active:
                    await self._attach_ws()
                backoff = 2.0

                while self._running:
                    await asyncio.sleep(_MAINTENANCE_INTERVAL_SEC)
                    if not self._running:
                        break
                    ts_now = now_ms()
                    if self._needs_boundary_refresh(ts_now):
                        await self.refresh_now(force_bills=True)
                    elif (time.monotonic() - self._slow_meta_mono) >= _SLOW_META_TTL_SEC:
                        await self._refresh_slow_meta()
                    elif self._ws_active:
                        await self._ensure_perp_subscriptions()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._ws_active = False
                logger.warning("AccountOverview live WS loop error (retrying in {:.0f}s): {}", backoff, exc)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 30.0)
