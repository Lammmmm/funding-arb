"""
Data-driven smart parameter recommender for low-exposure funding arbitrage tasks.

Combines:
1. Target notional scale (`sqrt(T)` pacing rule).
2. Live L2 orderbook depth & spread on the Taker / Maker legs (strictly `Decimal`).
3. Historical execution quality (`hedge_metrics`: slippage percentiles & timeout rate).
4. Exchange contract / notional limits (`min_size`, `min_notional`, `max_market_size/notional`).
5. Optional OKX position/borrow tier-fitted leverage caps.

Causal sizing order (prevents hard-cap false trips):
    target_notional -> single_slice_usdt -> hedge_threshold_usdt -> hard_max_unhedged_usdt
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, ROUND_HALF_UP, Decimal
from typing import Literal

from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    LegType,
    OrderSide,
    TakerOrderMode,
)
from funding_arb.core.types import (
    HedgeLatencySample,
    InstrumentMeta,
    OrderBookSnapshot,
    now_ms,
)
from funding_arb.strategy.quoter import compute_effective_basis_bps

_ZERO = Decimal("0")
_ONE = Decimal("1")
_TWO = Decimal("2")
_BPS_DIVISOR = Decimal("10000")
_DEFAULT_MAX_AGE_MS = 30 * 86400 * 1000
_MIN_HISTORY_SAMPLES = 5

LiquidityTier = Literal["deep", "medium", "thin"]


@dataclass(frozen=True, slots=True)
class HistoricalExecutionStats:
    """Aggregated historical Taker hedge quality for one perp/spot symbol."""

    sample_count: int
    p50_slippage_bps: Decimal
    p90_slippage_bps: Decimal
    p95_slippage_bps: Decimal
    timeout_rate_pct: Decimal
    safe_notional_cap_usdt: Decimal | None


@dataclass(frozen=True, slots=True)
class TakerDepthMetrics:
    """Depth & spread summary derived strictly in Decimal from a live L2 orderbook."""

    mid_price: Decimal | None
    spread_bps: Decimal | None
    depth_5bps_usdt: Decimal
    depth_10bps_usdt: Decimal
    max_clip_at_target_impact_usdt: Decimal | None


@dataclass(frozen=True, slots=True)
class TaskParamRecommendation:
    """Validated low-exposure parameter bundle returned to the UI/API."""

    target_notional_usdt: Decimal
    ref_price: Decimal | None
    hard_max_unhedged_usdt: Decimal
    single_slice_usdt: Decimal
    hedge_threshold_usdt: Decimal
    max_unhedged_sec: int
    adverse_move_bps: Decimal
    min_acceptable_basis_bps: Decimal
    taker_order_type: TakerOrderMode
    max_slippage_bps: Decimal
    leverage: int
    margin_leverage: int
    maker_leg: LegType
    liquidity_tier: LiquidityTier
    estimated_slices: int
    taker_depth_5bps_usdt: Decimal | None
    taker_depth_10bps_usdt: Decimal | None
    taker_spread_bps: Decimal | None
    live_basis_bps: Decimal | None
    est_slice_slippage_bps: Decimal | None
    history_sample_count: int
    history_p90_slippage_bps: Decimal | None
    history_timeout_rate_pct: Decimal | None
    tier_leverage_applied: bool
    basis_warning: str | None
    summary_notes: list[str]


def _round_to_step(val: Decimal, step: Decimal, *, rounding: str = ROUND_HALF_UP) -> Decimal:
    return (val / step).to_integral_value(rounding=rounding) * step


def round_clean_usdt(val: Decimal) -> Decimal:
    """Round a positive USDT notional to a clean human-friendly step."""
    if not val.is_finite() or val <= _ZERO:
        return Decimal("0.01")
    if val >= Decimal("500"):
        return _round_to_step(val, Decimal("50"))
    if val >= Decimal("200"):
        return _round_to_step(val, Decimal("25"))
    if val >= Decimal("100"):
        return _round_to_step(val, Decimal("10"))
    if val >= Decimal("20"):
        return _round_to_step(val, Decimal("5"))
    if val >= Decimal("2"):
        return _round_to_step(val, _ONE)
    rounded = val.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return rounded if rounded > _ZERO else Decimal("0.01")


def _decimal_percentile(sorted_vals: list[Decimal], pct: Decimal) -> Decimal:
    if not sorted_vals:
        return _ZERO
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    rank = (pct / Decimal("100")) * Decimal(len(sorted_vals) - 1)
    idx = int(rank.to_integral_value(rounding=ROUND_HALF_UP))
    idx = max(0, min(len(sorted_vals) - 1, idx))
    return sorted_vals[idx]


def summarize_historical_hedge_metrics(
    samples: list[HedgeLatencySample],
    *,
    symbol: str,
    max_age_ms: int = _DEFAULT_MAX_AGE_MS,
    now_ts_ms: int | None = None,
) -> HistoricalExecutionStats | None:
    """Aggregate recent successful hedge samples for `symbol`; returns None if < 5 samples."""
    sym_upper = symbol.strip().upper()
    ref_now = now_ts_ms if now_ts_ms is not None else now_ms()
    cutoff = ref_now - max_age_ms if max_age_ms > 0 else 0

    filtered = [
        s
        for s in samples
        if s.succeeded
        and s.symbol.strip().upper() == sym_upper
        and (max_age_ms <= 0 or s.maker_fill_ts_ms >= cutoff)
    ]
    n = len(filtered)
    if n < _MIN_HISTORY_SAMPLES:
        return None

    slips = sorted(max(_ZERO, s.slippage_bps) for s in filtered)
    p50 = _decimal_percentile(slips, Decimal("50"))
    p90 = _decimal_percentile(slips, Decimal("90"))
    p95 = _decimal_percentile(slips, Decimal("95"))
    timed_out_cnt = sum(1 for s in filtered if s.timed_out)
    timeout_rate = (Decimal(timed_out_cnt) * Decimal("100")) / Decimal(n)

    safe_cap: Decimal | None = None
    if p90 > Decimal("14") or timeout_rate > Decimal("40"):
        safe_cap = Decimal("150")
    elif p90 > Decimal("10") or timeout_rate > Decimal("25"):
        safe_cap = Decimal("200")

    return HistoricalExecutionStats(
        sample_count=n,
        p50_slippage_bps=p50,
        p90_slippage_bps=p90,
        p95_slippage_bps=p95,
        timeout_rate_pct=timeout_rate,
        safe_notional_cap_usdt=safe_cap,
    )


def _book_mid_and_spread(book: OrderBookSnapshot | None) -> tuple[Decimal | None, Decimal | None]:
    if (
        book is None
        or book.best_bid is None
        or book.best_ask is None
        or book.best_bid.price <= _ZERO
        or book.best_ask.price <= _ZERO
    ):
        return None, None
    bid = book.best_bid.price
    ask = book.best_ask.price
    if ask < bid:
        return None, None
    mid = (bid + ask) / _TWO
    spread_bps = ((ask - bid) / mid) * _BPS_DIVISOR
    return mid, spread_bps


def compute_book_depth_metrics(
    book: OrderBookSnapshot | None,
    side: OrderSide,
    *,
    target_impact_bps: Decimal = Decimal("4"),
) -> TakerDepthMetrics:
    """Measure executable L2 depth within 5/10bps and max clip under `target_impact_bps` VWAP impact."""
    mid, spread_bps = _book_mid_and_spread(book)
    if mid is None or book is None:
        return TakerDepthMetrics(
            mid_price=None,
            spread_bps=None,
            depth_5bps_usdt=_ZERO,
            depth_10bps_usdt=_ZERO,
            max_clip_at_target_impact_usdt=None,
        )

    levels = book.asks if side == OrderSide.BUY else book.bids
    if not levels:
        return TakerDepthMetrics(
            mid_price=mid,
            spread_bps=spread_bps,
            depth_5bps_usdt=_ZERO,
            depth_10bps_usdt=_ZERO,
            max_clip_at_target_impact_usdt=_ZERO,
        )

    bbo = levels[0].price
    if bbo <= _ZERO:
        return TakerDepthMetrics(
            mid_price=mid,
            spread_bps=spread_bps,
            depth_5bps_usdt=_ZERO,
            depth_10bps_usdt=_ZERO,
            max_clip_at_target_impact_usdt=_ZERO,
        )

    limit_5 = (
        bbo * (_ONE + Decimal("5") / _BPS_DIVISOR)
        if side == OrderSide.BUY
        else bbo * (_ONE - Decimal("5") / _BPS_DIVISOR)
    )
    limit_10 = (
        bbo * (_ONE + Decimal("10") / _BPS_DIVISOR)
        if side == OrderSide.BUY
        else bbo * (_ONE - Decimal("10") / _BPS_DIVISOR)
    )

    depth_5 = _ZERO
    depth_10 = _ZERO
    cum_qty = _ZERO
    cum_notional = _ZERO
    max_clip: Decimal | None = None
    cap_bps = max(_ZERO, target_impact_bps)

    for lvl in levels:
        px = lvl.price
        qty = lvl.qty_base
        if px <= _ZERO or qty <= _ZERO:
            continue
        lvl_notional = px * qty
        if side == OrderSide.BUY:
            if px <= limit_5:
                depth_5 += lvl_notional
            if px <= limit_10:
                depth_10 += lvl_notional
        else:
            if px >= limit_5:
                depth_5 += lvl_notional
            if px >= limit_10:
                depth_10 += lvl_notional

        if max_clip is None:
            new_qty = cum_qty + qty
            new_notional = cum_notional + lvl_notional
            vwap = new_notional / new_qty
            impact = (
                ((vwap - bbo) / bbo) * _BPS_DIVISOR
                if side == OrderSide.BUY
                else ((bbo - vwap) / bbo) * _BPS_DIVISOR
            )
            if impact <= cap_bps:
                cum_qty = new_qty
                cum_notional = new_notional
            else:
                # Linear solve for additional qty `x` at price `px` hitting exact `cap_bps` VWAP impact.
                target_vwap = (
                    bbo * (_ONE + cap_bps / _BPS_DIVISOR)
                    if side == OrderSide.BUY
                    else bbo * (_ONE - cap_bps / _BPS_DIVISOR)
                )
                denom = (px - target_vwap) if side == OrderSide.BUY else (target_vwap - px)
                num = (
                    (target_vwap * cum_qty - cum_notional)
                    if side == OrderSide.BUY
                    else (cum_notional - target_vwap * cum_qty)
                )
                if denom > _ZERO and num > _ZERO:
                    x = min(qty, num / denom)
                    max_clip = cum_notional + x * px
                else:
                    max_clip = cum_notional

    if max_clip is None:
        max_clip = cum_notional

    return TakerDepthMetrics(
        mid_price=mid,
        spread_bps=spread_bps,
        depth_5bps_usdt=depth_5,
        depth_10bps_usdt=depth_10,
        max_clip_at_target_impact_usdt=max_clip,
    )


def estimate_clip_slippage_bps(
    book: OrderBookSnapshot | None,
    side: OrderSide,
    clip_usdt: Decimal,
) -> Decimal | None:
    """Estimate executable VWAP slippage vs BBO in bps for a Taker order of `clip_usdt`."""
    if book is None or clip_usdt <= _ZERO:
        return None
    levels = book.asks if side == OrderSide.BUY else book.bids
    if not levels or levels[0].price <= _ZERO:
        return None
    bbo = levels[0].price

    rem_usdt = clip_usdt
    filled_qty = _ZERO
    filled_usdt = _ZERO
    for lvl in levels:
        px = lvl.price
        qty = lvl.qty_base
        if px <= _ZERO or qty <= _ZERO:
            continue
        lvl_notional = px * qty
        take_usdt = min(rem_usdt, lvl_notional)
        take_qty = take_usdt / px
        filled_usdt += take_usdt
        filled_qty += take_qty
        rem_usdt -= take_usdt
        if rem_usdt <= _ZERO:
            break

    if filled_qty <= _ZERO:
        return None
    vwap = filled_usdt / filled_qty
    slip = (
        ((vwap - bbo) / bbo) * _BPS_DIVISOR
        if side == OrderSide.BUY
        else ((bbo - vwap) / bbo) * _BPS_DIVISOR
    )
    return max(_ZERO, slip)


def _resolve_sides(direction: ArbDirection, action: ArbAction, maker_leg: LegType) -> tuple[OrderSide, OrderSide]:
    if direction == ArbDirection.POSITIVE and action == ArbAction.OPEN:
        spot_side, perp_side = OrderSide.BUY, OrderSide.SELL
    elif direction == ArbDirection.POSITIVE and action == ArbAction.CLOSE:
        spot_side, perp_side = OrderSide.SELL, OrderSide.BUY
    elif direction == ArbDirection.NEGATIVE and action == ArbAction.OPEN:
        spot_side, perp_side = OrderSide.SELL, OrderSide.BUY
    else:
        spot_side, perp_side = OrderSide.BUY, OrderSide.SELL
    if maker_leg == LegType.SPOT:
        return spot_side, perp_side
    return perp_side, spot_side


def _meta_min_notional_usdt(meta: InstrumentMeta | None, ref_price: Decimal | None) -> Decimal:
    if meta is None:
        return _ZERO
    min_not = max(_ZERO, meta.min_notional)
    if ref_price is not None and ref_price > _ZERO:
        unit_qty = meta.min_size * (meta.contract_val if meta.is_contract else _ONE)
        size_not = max(_ZERO, unit_qty * ref_price)
        if size_not > min_not:
            min_not = size_not
    return min_not


def _meta_market_cap_usdt(meta: InstrumentMeta | None, ref_price: Decimal | None) -> Decimal | None:
    if meta is None:
        return None
    caps: list[Decimal] = []
    if meta.max_market_notional is not None and meta.max_market_notional > _ZERO:
        caps.append(meta.max_market_notional)
    if meta.max_market_size is not None and meta.max_market_size > _ZERO and ref_price is not None and ref_price > _ZERO:
        unit_qty = meta.max_market_size * (meta.contract_val if meta.is_contract else _ONE)
        caps.append(unit_qty * ref_price)
    return min(caps) if caps else None


def _compute_live_basis_bps(
    maker_book: OrderBookSnapshot | None,
    taker_book: OrderBookSnapshot | None,
    maker_side: OrderSide,
    taker_side: OrderSide,
) -> Decimal | None:
    if maker_book is None or taker_book is None:
        return None
    if maker_side == OrderSide.BUY:
        if maker_book.best_bid is None or taker_book.best_bid is None:
            return None
        buy_px, sell_px = maker_book.best_bid.price, taker_book.best_bid.price
    else:
        if maker_book.best_ask is None or taker_book.best_ask is None:
            return None
        buy_px, sell_px = taker_book.best_ask.price, maker_book.best_ask.price
    if taker_side == maker_side or buy_px <= _ZERO or sell_px <= _ZERO:
        return None
    return compute_effective_basis_bps(buy_leg_price=buy_px, sell_leg_price=sell_px)


def recommend_task_params(
    *,
    direction: ArbDirection,
    action: ArbAction,
    maker_leg: LegType = LegType.SPOT,
    target_notional_usdt: Decimal | None = None,
    target_base_qty: Decimal | None = None,
    spot_book: OrderBookSnapshot | None = None,
    perp_book: OrderBookSnapshot | None = None,
    spot_meta: InstrumentMeta | None = None,
    perp_meta: InstrumentMeta | None = None,
    historical_stats: HistoricalExecutionStats | None = None,
    tier_perp_leverage: int | None = None,
    tier_margin_leverage: int | None = None,
) -> TaskParamRecommendation:
    """Compute a complete, invariant-safe recommended parameter set."""
    maker_side, taker_side = _resolve_sides(direction, action, maker_leg)
    maker_book = spot_book if maker_leg == LegType.SPOT else perp_book
    taker_book = perp_book if maker_leg == LegType.SPOT else spot_book
    maker_meta = spot_meta if maker_leg == LegType.SPOT else perp_meta
    taker_meta = perp_meta if maker_leg == LegType.SPOT else spot_meta

    taker_depth = compute_book_depth_metrics(taker_book, taker_side, target_impact_bps=Decimal("4"))
    maker_mid, maker_spread_bps = _book_mid_and_spread(maker_book)
    ref_price = taker_depth.mid_price if taker_depth.mid_price is not None else maker_mid

    if target_notional_usdt is not None and target_notional_usdt > _ZERO:
        eff_target = target_notional_usdt
    elif target_base_qty is not None and target_base_qty > _ZERO and ref_price is not None and ref_price > _ZERO:
        eff_target = target_base_qty * ref_price
    else:
        eff_target = Decimal("500")

    taker_min_notional = _meta_min_notional_usdt(taker_meta, ref_price)
    maker_min_notional = _meta_min_notional_usdt(maker_meta, ref_price)
    raw_min_tradable = max(Decimal("20"), _TWO * taker_min_notional, _TWO * maker_min_notional)
    min_tradable_usdt = max(_ONE, min(eff_target, raw_min_tradable))

    # 1. Single slice (sqrt scaling capped by L2 depth, history, and exchange market cap)
    sqrt_term = (Decimal("4.5") * eff_target.sqrt())
    size_floor = min(eff_target, Decimal("50"))
    size_ceil = min(eff_target, Decimal("1000"))
    size_slice = max(size_floor, min(size_ceil, sqrt_term))

    slice_candidates: list[Decimal] = [size_slice, eff_target]
    if taker_depth.mid_price is not None:
        book_caps = [
            v
            for v in (
                taker_depth.depth_10bps_usdt * Decimal("0.30"),
                taker_depth.max_clip_at_target_impact_usdt,
            )
            if v is not None and v > _ZERO
        ]
        if book_caps:
            slice_candidates.append(max(min_tradable_usdt, min(book_caps)))

    if historical_stats is not None and historical_stats.safe_notional_cap_usdt is not None:
        slice_candidates.append(max(min_tradable_usdt, historical_stats.safe_notional_cap_usdt))

    raw_market_cap = _meta_market_cap_usdt(taker_meta, ref_price)
    if raw_market_cap is not None:
        half_cap = raw_market_cap * Decimal("0.50")
        if half_cap >= min_tradable_usdt:
            slice_candidates.append(half_cap)

    raw_slice = max(min(eff_target, min_tradable_usdt), min(slice_candidates))
    single_slice = min(eff_target, round_clean_usdt(raw_slice))
    if single_slice <= _ZERO:
        single_slice = max(Decimal("0.01"), eff_target.quantize(Decimal("0.01"), rounding=ROUND_FLOOR))

    # 2. Liquidity tier classification
    has_taker_book = taker_depth.mid_price is not None
    is_thin = (
        (taker_depth.spread_bps is not None and taker_depth.spread_bps > Decimal("5"))
        or (has_taker_book and taker_depth.depth_10bps_usdt < Decimal("1200"))
        or (
            historical_stats is not None
            and (
                historical_stats.p90_slippage_bps > Decimal("12")
                or historical_stats.timeout_rate_pct > Decimal("30")
            )
        )
    )
    is_deep = (
        not is_thin
        and taker_depth.spread_bps is not None
        and taker_depth.spread_bps <= Decimal("2")
        and (not has_taker_book or taker_depth.depth_10bps_usdt >= Decimal("3000"))
        and (
            historical_stats is None
            or (
                historical_stats.p90_slippage_bps <= Decimal("5")
                and historical_stats.timeout_rate_pct <= Decimal("10")
            )
        )
    )
    liquidity_tier: LiquidityTier = "thin" if is_thin else ("deep" if is_deep else "medium")

    # 3. Hedge trigger threshold
    thresh_ratio = {
        "deep": Decimal("0.45"),
        "medium": Decimal("0.35"),
        "thin": Decimal("0.30"),
    }[liquidity_tier]
    min_taker_thresh = Decimal("1.2") * taker_min_notional
    raw_thresh = max(Decimal("20"), min_taker_thresh, single_slice * thresh_ratio)
    ratio_cap = single_slice * Decimal("0.60")
    if single_slice > Decimal("20") and raw_thresh > ratio_cap:
        raw_thresh = max(min_taker_thresh, ratio_cap)
    raw_thresh = min(raw_thresh, single_slice)
    hedge_threshold = min(single_slice, round_clean_usdt(raw_thresh))
    if hedge_threshold <= _ZERO:
        hedge_threshold = max(Decimal("0.01"), min(single_slice, Decimal("1")))

    # 4. Hard max unhedged exposure (strictly derived AFTER slice & threshold)
    raw_hard_max = max(
        single_slice * Decimal("2.5"),
        (single_slice + hedge_threshold) * Decimal("1.6"),
        Decimal("150"),
    )
    hard_max = min(Decimal("2500"), round_clean_usdt(raw_hard_max))

    # Guarantee AppConfig.validate_exposure_invariants unconditionally
    if single_slice > hard_max:
        single_slice = hard_max
    if hedge_threshold >= hard_max:
        hedge_threshold = max(
            Decimal("0.01"),
            (hard_max * Decimal("0.45")).quantize(Decimal("0.01"), rounding=ROUND_FLOOR),
        )
    if hedge_threshold >= hard_max:
        hard_max = (hedge_threshold + Decimal("1")).quantize(Decimal("1"), rounding=ROUND_CEILING)

    # 5. Timeout & adverse move thresholds
    max_unhedged_sec = {"deep": 12, "medium": 8, "thin": 6}[liquidity_tier]
    adv_base = {"deep": Decimal("10.0"), "medium": Decimal("12.0"), "thin": Decimal("15.0")}[liquidity_tier]
    if maker_spread_bps is not None:
        adv_raw = max(adv_base, maker_spread_bps * Decimal("2.5"))
    else:
        adv_raw = adv_base
    adv_clamped = max(Decimal("8.0"), min(Decimal("18.0"), adv_raw))
    adverse_move_bps = _round_to_step(adv_clamped, Decimal("0.5"), rounding=ROUND_HALF_UP).quantize(
        Decimal("0.1")
    )

    # 6. Minimum acceptable basis gate (open vs close)
    live_basis_bps = _compute_live_basis_bps(maker_book, taker_book, maker_side, taker_side)
    basis_warning: str | None = None
    if action == ArbAction.CLOSE:
        if live_basis_bps is None:
            min_basis_bps = Decimal("-50.0")
        else:
            raw_close = live_basis_bps - Decimal("15")
            floored_close = _round_to_step(raw_close, Decimal("5"), rounding=ROUND_FLOOR)
            min_basis_bps = max(Decimal("-80.0"), min(Decimal("-30.0"), floored_close)).quantize(
                Decimal("0.1")
            )
    else:
        if live_basis_bps is None or live_basis_bps >= _ZERO:
            min_basis_bps = Decimal("-5.0")
        else:
            spread_for_cushion = taker_depth.spread_bps if taker_depth.spread_bps is not None else Decimal("2")
            cushion = max(Decimal("5"), min(Decimal("8"), spread_for_cushion + Decimal("3")))
            floored_open = (live_basis_bps - cushion).to_integral_value(rounding=ROUND_FLOOR)
            min_basis_bps = max(Decimal("-25.0"), min(Decimal("-5.0"), floored_open)).quantize(
                Decimal("0.1")
            )
            if live_basis_bps < Decimal("-10"):
                basis_warning = (
                    f"当前实时开仓基差偏负（{live_basis_bps:.1f}bps），"
                    f"已保守放宽准入线至 {min_basis_bps:.1f}bps（封顶 -25bps），请确认预期费率足够覆盖开仓价差。"
                )

    # 7. Taker mode & slippage cap
    est_slice_slip = estimate_clip_slippage_bps(taker_book, taker_side, single_slice)
    spread_term = taker_depth.spread_bps if taker_depth.spread_bps is not None else _ZERO
    slip_candidate = (est_slice_slip * Decimal("2.5") + spread_term) if est_slice_slip is not None else spread_term
    hist_slip_term = (
        historical_stats.p95_slippage_bps * Decimal("1.3")
        if historical_stats is not None
        else _ZERO
    )
    raw_max_slip = max(Decimal("15"), slip_candidate, hist_slip_term)
    ceil_max_slip = _round_to_step(raw_max_slip, Decimal("5"), rounding=ROUND_CEILING)
    max_slippage_bps = max(Decimal("15.0"), min(Decimal("50.0"), ceil_max_slip)).quantize(Decimal("0.1"))

    # 8. Leverage caps (tier-fitted when available, capped at 10x)
    tier_applied = tier_perp_leverage is not None or tier_margin_leverage is not None
    perp_lev = min(10, max(1, int(tier_perp_leverage))) if tier_perp_leverage is not None else 10
    margin_lev = min(10, max(1, int(tier_margin_leverage))) if tier_margin_leverage is not None else 10

    est_slices = max(
        1,
        int((eff_target / single_slice).to_integral_value(rounding=ROUND_CEILING)),
    )

    tier_label = {"deep": "深盘口", "medium": "中盘口", "thin": "薄盘口"}[liquidity_tier]
    notes: list[str] = []
    if has_taker_book:
        depth_disp = int(taker_depth.depth_10bps_usdt.to_integral_value(rounding=ROUND_HALF_UP))
        notes.append(f"{tier_label}(Taker 10bps深度 {depth_disp:,}U)")
    else:
        notes.append("无实时盘口(按规模公式兜底)")
    if historical_stats is not None:
        notes.append(
            f"历史{historical_stats.sample_count}笔对冲 P90滑点 {historical_stats.p90_slippage_bps:.1f}bps / 超时 {historical_stats.timeout_rate_pct:.0f}%"
        )
    notes.append(f"预计约 {est_slices} 片")
    if live_basis_bps is not None:
        notes.append(f"实时基差 {live_basis_bps:+.1f}bps")
    if tier_applied:
        notes.append(f"阶梯杠杆 {perp_lev}x/{margin_lev}x")

    return TaskParamRecommendation(
        target_notional_usdt=eff_target,
        ref_price=ref_price,
        hard_max_unhedged_usdt=hard_max,
        single_slice_usdt=single_slice,
        hedge_threshold_usdt=hedge_threshold,
        max_unhedged_sec=max_unhedged_sec,
        adverse_move_bps=adverse_move_bps,
        min_acceptable_basis_bps=min_basis_bps,
        taker_order_type=TakerOrderMode.MARKET,
        max_slippage_bps=max_slippage_bps,
        leverage=perp_lev,
        margin_leverage=margin_lev,
        maker_leg=maker_leg,
        liquidity_tier=liquidity_tier,
        estimated_slices=est_slices,
        taker_depth_5bps_usdt=taker_depth.depth_5bps_usdt if has_taker_book else None,
        taker_depth_10bps_usdt=taker_depth.depth_10bps_usdt if has_taker_book else None,
        taker_spread_bps=taker_depth.spread_bps,
        live_basis_bps=live_basis_bps,
        est_slice_slippage_bps=est_slice_slip,
        history_sample_count=historical_stats.sample_count if historical_stats is not None else 0,
        history_p90_slippage_bps=(
            historical_stats.p90_slippage_bps if historical_stats is not None else None
        ),
        history_timeout_rate_pct=(
            historical_stats.timeout_rate_pct if historical_stats is not None else None
        ),
        tier_leverage_applied=tier_applied,
        basis_warning=basis_warning,
        summary_notes=notes,
    )
