"""Pure-Decimal pre-trade entry basis preview and post-fill locked entry basis helpers."""

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal

from funding_arb.core.enums import ArbAction, ArbDirection, LegType, OrderSide
from funding_arb.core.types import (
    AccountFeeRates,
    BorrowRateSnapshot,
    FundingSnapshot,
    OrderBookSnapshot,
    PriceLevel,
)
from funding_arb.strategy.premium import compute_premium_rate
from funding_arb.strategy.quoter import compute_effective_basis_bps

_ZERO = Decimal("0")
_PCT = Decimal("100")
_BPS = Decimal("10000")
_HOURS_PER_YEAR = Decimal("8760")
_STABLE_FEE_CCYS = frozenset({"USDT", "USDC", "USD", ""})


def _dec_str(val: Decimal | None) -> str | None:
    if val is None:
        return None
    if not val.is_finite():
        return None
    if val == _ZERO:
        return "0"
    norm = val.normalize()
    if norm == _ZERO:
        return "0"
    return format(norm, "f")


def _quant_str(val: Decimal | None, places: int = 2) -> str | None:
    if val is None or not val.is_finite():
        return None
    q = Decimal("1").scaleb(-places)
    rounded = val.quantize(q, rounding=ROUND_HALF_UP)
    if rounded == _ZERO:
        rounded = _ZERO.quantize(q)
    return format(rounded, "f")


def _fmt_price(val: Decimal | None) -> str | None:
    if val is None or not val.is_finite():
        return None
    if abs(val) >= Decimal("0.01"):
        return _quant_str(val, 6)
    return _dec_str(val)


def _fmt_signed(val: Decimal, places: int = 2) -> str:
    q = Decimal("1").scaleb(-places)
    rounded = val.quantize(q, rounding=ROUND_HALF_UP)
    if rounded == _ZERO:
        return f"+{format(_ZERO.quantize(q), 'f')}"
    if rounded > _ZERO:
        return f"+{format(rounded, 'f')}"
    return format(rounded, "f")


def resolve_leg_sides(direction: ArbDirection, action: ArbAction) -> tuple[OrderSide, OrderSide]:
    """Return `(spot_side, perp_side)` for any `(direction, action)` quadrant."""
    if direction == ArbDirection.POSITIVE:
        return (OrderSide.BUY, OrderSide.SELL) if action == ArbAction.OPEN else (OrderSide.SELL, OrderSide.BUY)
    return (OrderSide.SELL, OrderSide.BUY) if action == ArbAction.OPEN else (OrderSide.BUY, OrderSide.SELL)


def compute_net_apr_pct(
    funding_snap: FundingSnapshot | None,
    borrow_snap: BorrowRateSnapshot | None,
    direction: ArbDirection,
) -> Decimal | None:
    """Compute instant net APR percentage (funding minus borrow cost for negative arb)."""
    if funding_snap is None:
        return None
    interval_h = funding_snap.interval_hours if funding_snap.interval_hours > _ZERO else Decimal("8")
    periods_per_year = _HOURS_PER_YEAR / interval_h
    signed_rate = funding_snap.funding_rate if direction == ArbDirection.POSITIVE else -funding_snap.funding_rate
    gross_apr_pct = signed_rate * periods_per_year * _PCT
    borrow_apr_pct = (
        borrow_snap.annualized_apr_pct
        if direction == ArbDirection.NEGATIVE and borrow_snap is not None
        else _ZERO
    )
    return gross_apr_pct - borrow_apr_pct


def compute_book_vwap_for_notional(
    levels: tuple[PriceLevel, ...],
    notional_usdt: Decimal,
) -> tuple[Decimal | None, bool]:
    """Walk L2 levels for a target quote notional; return `(vwap, sufficient)`."""
    if not levels or notional_usdt <= _ZERO:
        return None, False
    remaining = notional_usdt
    total_base = _ZERO
    total_notional = _ZERO
    for lv in levels:
        if lv.price <= _ZERO or lv.qty_base <= _ZERO:
            continue
        lv_notional = lv.price * lv.qty_base
        take_notional = min(remaining, lv_notional)
        total_base += take_notional / lv.price
        total_notional += take_notional
        remaining -= take_notional
        if remaining <= _ZERO:
            break
    if total_base <= _ZERO:
        return None, False
    return total_notional / total_base, remaining <= _ZERO


def compute_book_vwap_for_base(
    levels: tuple[PriceLevel, ...],
    qty_base: Decimal,
) -> tuple[Decimal | None, bool]:
    """Walk L2 levels for a target base quantity; return `(vwap, sufficient)`."""
    if not levels or qty_base <= _ZERO:
        return None, False
    remaining = qty_base
    total_base = _ZERO
    total_notional = _ZERO
    for lv in levels:
        if lv.price <= _ZERO or lv.qty_base <= _ZERO:
            continue
        take_base = min(remaining, lv.qty_base)
        total_base += take_base
        total_notional += take_base * lv.price
        remaining -= take_base
        if remaining <= _ZERO:
            break
    if total_base <= _ZERO:
        return None, False
    return total_notional / total_base, remaining <= _ZERO


@dataclass(frozen=True, slots=True)
class EntryBasisPreview:
    """Estimated L2 execution basis, fees, net start PnL, and breakeven horizon."""

    est_spot_price: Decimal | None = None
    est_perp_price: Decimal | None = None
    est_market_premium_pct: Decimal | None = None
    est_market_premium_bps: Decimal | None = None
    est_effective_basis_bps: Decimal | None = None
    est_entry_spread_pnl_usdt: Decimal | None = None
    est_open_fee_bps: Decimal | None = None
    est_open_fee_usdt: Decimal | None = None
    est_net_open_start_usdt: Decimal | None = None
    est_net_apr_pct: Decimal | None = None
    est_open_breakeven_hours: Decimal | None = None
    est_open_breakeven_note: str | None = None
    est_depth_sufficient: bool = False


def estimate_entry_basis_preview(
    *,
    direction: ArbDirection,
    action: ArbAction,
    notional_usdt: Decimal,
    spot_book: OrderBookSnapshot | None,
    perp_book: OrderBookSnapshot | None,
    fee_rates: AccountFeeRates,
    mode: Literal["maker_taker", "dual_taker"],
    maker_leg: LegType = LegType.SPOT,
    clip_usdt: Decimal | None = None,
    net_apr_pct: Decimal | None = None,
) -> EntryBasisPreview:
    """Estimate pre-trade basis and opening net start PnL strictly in Decimal."""
    spot_side, perp_side = resolve_leg_sides(direction, action)
    eff_clip = clip_usdt if (clip_usdt is not None and clip_usdt > _ZERO) else notional_usdt

    est_spot_price: Decimal | None = None
    est_perp_price: Decimal | None = None
    depth_sufficient = False

    if mode == "maker_taker":
        if maker_leg == LegType.SPOT:
            maker_book, taker_book = spot_book, perp_book
            maker_side, taker_side = spot_side, perp_side
            open_fee_bps = fee_rates.spot_maker_bps + fee_rates.swap_taker_bps
        else:
            maker_book, taker_book = perp_book, spot_book
            maker_side, taker_side = perp_side, spot_side
            open_fee_bps = fee_rates.swap_maker_bps + fee_rates.spot_taker_bps

        maker_px: Decimal | None = None
        if maker_book is not None:
            level = maker_book.best_bid if maker_side == OrderSide.BUY else maker_book.best_ask
            if level is not None and level.price > _ZERO:
                maker_px = level.price

        taker_px: Decimal | None = None
        taker_ok = False
        if taker_book is not None and eff_clip > _ZERO:
            levels = taker_book.asks if taker_side == OrderSide.BUY else taker_book.bids
            taker_px, taker_ok = compute_book_vwap_for_notional(levels, eff_clip)

        depth_sufficient = maker_px is not None and taker_px is not None and taker_ok
        if maker_leg == LegType.SPOT:
            est_spot_price, est_perp_price = maker_px, taker_px
        else:
            est_perp_price, est_spot_price = maker_px, taker_px
    else:
        open_fee_bps = fee_rates.spot_taker_bps + fee_rates.swap_taker_bps
        spot_ok = False
        perp_ok = False
        if spot_book is not None and eff_clip > _ZERO:
            spot_levels = spot_book.bids if spot_side == OrderSide.SELL else spot_book.asks
            est_spot_price, spot_ok = compute_book_vwap_for_notional(spot_levels, eff_clip)
        if perp_book is not None and eff_clip > _ZERO:
            perp_levels = perp_book.asks if perp_side == OrderSide.BUY else perp_book.bids
            if est_spot_price is not None and est_spot_price > _ZERO:
                est_qty = eff_clip / est_spot_price
                est_perp_price, perp_ok = compute_book_vwap_for_base(perp_levels, est_qty)
            else:
                est_perp_price, perp_ok = compute_book_vwap_for_notional(perp_levels, eff_clip)
        depth_sufficient = spot_ok and perp_ok

    est_open_fee_usdt = (
        (notional_usdt * open_fee_bps) / _BPS if notional_usdt > _ZERO else _ZERO
    )

    est_market_premium_pct: Decimal | None = None
    est_market_premium_bps: Decimal | None = None
    est_effective_basis_bps: Decimal | None = None
    est_entry_spread_pnl_usdt: Decimal | None = None
    est_net_open_start_usdt: Decimal | None = None
    est_open_breakeven_hours: Decimal | None = None
    est_open_breakeven_note: str | None = None

    if (
        est_spot_price is not None
        and est_perp_price is not None
        and est_spot_price > _ZERO
        and est_perp_price > _ZERO
    ):
        prem_rate = compute_premium_rate(est_spot_price, est_perp_price)
        if prem_rate is not None:
            est_market_premium_pct = prem_rate * _PCT
            est_market_premium_bps = prem_rate * _BPS
        buy_px = est_spot_price if spot_side == OrderSide.BUY else est_perp_price
        sell_px = est_perp_price if perp_side == OrderSide.SELL else est_spot_price
        est_effective_basis_bps = compute_effective_basis_bps(
            buy_leg_price=buy_px,
            sell_leg_price=sell_px,
        )
        est_entry_spread_pnl_usdt = (notional_usdt * est_effective_basis_bps) / _BPS
        est_net_open_start_usdt = est_entry_spread_pnl_usdt - est_open_fee_usdt

        if est_net_open_start_usdt >= _ZERO:
            est_open_breakeven_hours = _ZERO
            est_open_breakeven_note = None
        elif net_apr_pct is not None and net_apr_pct > _ZERO:
            hourly_profit = (notional_usdt * net_apr_pct) / Decimal("876000")
            if hourly_profit > _ZERO:
                est_open_breakeven_hours = (-est_net_open_start_usdt) / hourly_profit
        elif net_apr_pct is not None and net_apr_pct <= _ZERO:
            est_open_breakeven_hours = None
            est_open_breakeven_note = "息差倒挂无法回本"

    return EntryBasisPreview(
        est_spot_price=est_spot_price,
        est_perp_price=est_perp_price,
        est_market_premium_pct=est_market_premium_pct,
        est_market_premium_bps=est_market_premium_bps,
        est_effective_basis_bps=est_effective_basis_bps,
        est_entry_spread_pnl_usdt=est_entry_spread_pnl_usdt,
        est_open_fee_bps=open_fee_bps,
        est_open_fee_usdt=est_open_fee_usdt,
        est_net_open_start_usdt=est_net_open_start_usdt,
        est_net_apr_pct=net_apr_pct,
        est_open_breakeven_hours=est_open_breakeven_hours,
        est_open_breakeven_note=est_open_breakeven_note,
        est_depth_sufficient=depth_sufficient,
    )


def serialize_entry_basis_preview(preview: EntryBasisPreview) -> dict[str, Any]:
    """Serialize `EntryBasisPreview` into JSON-safe fixed-precision Decimal strings."""
    return {
        "est_spot_price": _fmt_price(preview.est_spot_price),
        "est_perp_price": _fmt_price(preview.est_perp_price),
        "est_market_premium_pct": _quant_str(preview.est_market_premium_pct, 4),
        "est_market_premium_bps": _quant_str(preview.est_market_premium_bps, 2),
        "est_effective_basis_bps": _quant_str(preview.est_effective_basis_bps, 2),
        "est_entry_spread_pnl_usdt": _quant_str(preview.est_entry_spread_pnl_usdt, 2),
        "est_open_fee_bps": _quant_str(preview.est_open_fee_bps, 2),
        "est_open_fee_usdt": _quant_str(preview.est_open_fee_usdt, 2),
        "est_net_open_start_usdt": _quant_str(preview.est_net_open_start_usdt, 2),
        "est_net_apr_pct": _quant_str(preview.est_net_apr_pct, 2),
        "est_open_breakeven_hours": _quant_str(preview.est_open_breakeven_hours, 2),
        "est_open_breakeven_note": preview.est_open_breakeven_note,
        "est_depth_sufficient": preview.est_depth_sufficient,
    }


@dataclass(frozen=True, slots=True)
class LockedEntryBasisSummary:
    """Post-fill locked entry basis summary for an opening task."""

    status: Literal["locked", "pending"]
    paired_filled_base: Decimal | None = None
    locked_spot_vwap: Decimal | None = None
    locked_perp_vwap: Decimal | None = None
    locked_entry_premium_pct: Decimal | None = None
    locked_entry_premium_bps: Decimal | None = None
    locked_effective_basis_bps: Decimal | None = None
    locked_entry_spread_pnl_usdt: Decimal | None = None
    locked_open_fee_usdt: Decimal | None = None
    locked_net_open_start_usdt: Decimal | None = None
    note: str = ""


def compute_locked_entry_basis(
    *,
    direction: ArbDirection,
    maker_leg: LegType,
    symbol_base: str,
    gross_maker_filled_base: Decimal,
    maker_filled_notional_usdt: Decimal,
    gross_taker_filled_base: Decimal,
    taker_filled_notional_usdt: Decimal,
    maker_net_base: Decimal,
    taker_net_base: Decimal,
    total_fees_by_ccy: dict[str, Decimal],
) -> LockedEntryBasisSummary:
    """Compute exact locked entry basis metrics from paired fills."""
    paired_filled_base = min(abs(maker_net_base), abs(taker_net_base))
    if (
        gross_maker_filled_base <= _ZERO
        or gross_taker_filled_base <= _ZERO
        or paired_filled_base <= _ZERO
    ):
        return LockedEntryBasisSummary(status="pending", note="待双腿成交后确认")

    maker_avg = maker_filled_notional_usdt / gross_maker_filled_base
    taker_avg = taker_filled_notional_usdt / gross_taker_filled_base
    if maker_leg == LegType.SPOT:
        spot_vwap, perp_vwap = maker_avg, taker_avg
    else:
        perp_vwap, spot_vwap = maker_avg, taker_avg

    if spot_vwap <= _ZERO or perp_vwap <= _ZERO:
        return LockedEntryBasisSummary(status="pending", note="待双腿成交后确认")

    prem_rate = compute_premium_rate(spot_vwap, perp_vwap)
    prem_pct = prem_rate * _PCT if prem_rate is not None else None
    prem_bps = prem_rate * _BPS if prem_rate is not None else None

    if direction == ArbDirection.POSITIVE:
        buy_px, sell_px = spot_vwap, perp_vwap
    else:
        buy_px, sell_px = perp_vwap, spot_vwap

    eff_basis_bps = compute_effective_basis_bps(buy_leg_price=buy_px, sell_leg_price=sell_px)
    spread_pnl_usdt = (sell_px - buy_px) * paired_filled_base

    base_upper = symbol_base.strip().upper()
    fee_sum = _ZERO
    fee_known = True
    fee_note = ""
    for raw_ccy, raw_amt in total_fees_by_ccy.items():
        if raw_amt == _ZERO:
            continue
        ccy = raw_ccy.strip().upper()
        if ccy in _STABLE_FEE_CCYS:
            fee_sum += raw_amt
        elif base_upper and ccy == base_upper:
            fee_sum += raw_amt * spot_vwap
        else:
            fee_known = False
            fee_note = f"存在非 USDT/{base_upper} 手续费币种 {ccy}，缺少参考价暂不折算"
            break

    locked_fee = fee_sum if fee_known else None
    locked_net = (spread_pnl_usdt - fee_sum) if fee_known else None

    return LockedEntryBasisSummary(
        status="locked",
        paired_filled_base=paired_filled_base,
        locked_spot_vwap=spot_vwap,
        locked_perp_vwap=perp_vwap,
        locked_entry_premium_pct=prem_pct,
        locked_entry_premium_bps=prem_bps,
        locked_effective_basis_bps=eff_basis_bps,
        locked_entry_spread_pnl_usdt=spread_pnl_usdt,
        locked_open_fee_usdt=locked_fee,
        locked_net_open_start_usdt=locked_net,
        note=fee_note,
    )


def serialize_locked_entry_basis(summary: LockedEntryBasisSummary) -> dict[str, Any]:
    """Serialize `LockedEntryBasisSummary` into JSON-safe Decimal strings."""
    return {
        "locked_spot_vwap": _fmt_price(summary.locked_spot_vwap),
        "locked_perp_vwap": _fmt_price(summary.locked_perp_vwap),
        "locked_entry_premium_pct": _quant_str(summary.locked_entry_premium_pct, 4),
        "locked_entry_premium_bps": _quant_str(summary.locked_entry_premium_bps, 2),
        "locked_effective_basis_bps": _quant_str(summary.locked_effective_basis_bps, 2),
        "locked_entry_spread_pnl_usdt": _quant_str(summary.locked_entry_spread_pnl_usdt, 2),
        "locked_open_fee_usdt": _quant_str(summary.locked_open_fee_usdt, 2),
        "locked_net_open_start_usdt": _quant_str(summary.locked_net_open_start_usdt, 2),
        "locked_basis_status": summary.status,
        "locked_basis_note": summary.note or None,
    }


def format_locked_entry_basis_line(summary: LockedEntryBasisSummary) -> str:
    """Format a concise Chinese Telegram/UI summary line for a locked entry basis."""
    if (
        summary.status != "locked"
        or summary.locked_entry_premium_bps is None
        or summary.locked_spot_vwap is None
        or summary.locked_perp_vwap is None
        or summary.locked_entry_spread_pnl_usdt is None
    ):
        return "⏳ 开仓基差：待双腿成交后确认"

    signed_prem_bps = _fmt_signed(summary.locked_entry_premium_bps, 2)
    spot_str = _fmt_price(summary.locked_spot_vwap) or "--"
    perp_str = _fmt_price(summary.locked_perp_vwap) or "--"
    signed_spread = _fmt_signed(summary.locked_entry_spread_pnl_usdt, 2)

    if summary.locked_entry_spread_pnl_usdt >= _ZERO:
        if summary.locked_open_fee_usdt is not None and summary.locked_net_open_start_usdt is not None:
            fee_str = _quant_str(summary.locked_open_fee_usdt, 2) or "0.00"
            signed_net = _fmt_signed(summary.locked_net_open_start_usdt, 2)
            tail = f"（扣手续费 {fee_str} U 后净起步 {signed_net} U）"
        else:
            tail = f"（{summary.note or '手续费暂未折算'}）"
        return (
            f"🎯 开仓基差已锁定：{signed_prem_bps} bps（现均 {spot_str} / 约均 {perp_str}）"
            f"｜入场锁盈 {signed_spread} U{tail}"
        )

    if summary.locked_open_fee_usdt is not None and summary.locked_net_open_start_usdt is not None:
        fee_str = _quant_str(summary.locked_open_fee_usdt, 2) or "0.00"
        signed_net = _fmt_signed(summary.locked_net_open_start_usdt, 2)
        tail = f"（含手续费 {fee_str} U 后净起步 {signed_net} U）"
    else:
        tail = f"（{summary.note or '手续费暂未折算'}）"
    return (
        f"⚠️ 开仓基差损耗：{signed_prem_bps} bps（现均 {spot_str} / 约均 {perp_str}）"
        f"｜入场损耗 {signed_spread} U{tail}"
    )
