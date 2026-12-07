"""
Pure-Decimal Funding History Analytics (1d / 3d / 7d), Maker+Taker L2 Orderbook Cost
Decomposition, and Breakeven Period Estimator.
"""

from decimal import Decimal

from funding_arb.core.enums import ArbAction, ArbDirection, LegType, OrderSide, VenueId
from funding_arb.core.types import (
    AccountFeeRates,
    BreakevenScenario,
    ConservativeYieldBreakdown,
    ExecutionCostEstimate,
    FundingDynamics,
    FundingHistoryPoint,
    FundingWindowStats,
    OrderBookSnapshot,
    PriceLevel,
)
from funding_arb.strategy.quoter import BPS_DIVISOR, compute_effective_basis_bps

_DAY_MS = 24 * 3600 * 1000
_PCT_MULTIPLIER = Decimal("100")
_DAYS_PER_YEAR = Decimal("365")

# OKX regular Lv1 fee baseline (bps): Spot 0.08% / 0.10%, USDT-M Swap 0.02% / 0.05%
DEFAULT_OKX_FEE_RATES = AccountFeeRates(
    spot_maker_bps=Decimal("8"),
    spot_taker_bps=Decimal("10"),
    swap_maker_bps=Decimal("2"),
    swap_taker_bps=Decimal("5"),
    source="okx_default_lv1",
)

# Binance regular Lv0 fee baseline (bps): Spot 0.10% / 0.10%, USD-M Perp 0.02% / 0.05%
DEFAULT_BINANCE_FEE_RATES = AccountFeeRates(
    spot_maker_bps=Decimal("10"),
    spot_taker_bps=Decimal("10"),
    swap_maker_bps=Decimal("2"),
    swap_taker_bps=Decimal("5"),
    source="binance_default_lv0",
)


def default_fee_rates_for_venue(venue: VenueId) -> AccountFeeRates:
    if venue == VenueId.BINANCE:
        return DEFAULT_BINANCE_FEE_RATES
    return DEFAULT_OKX_FEE_RATES


def summarize_funding_window_hours(
    points: list[FundingHistoryPoint],
    *,
    window: str,
    window_hours: Decimal,
    direction: ArbDirection,
    borrow_apr_pct: Decimal,
    default_interval_hours: Decimal,
    ref_ts_ms: int,
) -> FundingWindowStats:
    """Summarize realized funding history over a trailing `window_hours` horizon using actual records."""
    cutoff_ms = ref_ts_ms - int(window_hours * Decimal("3600000"))
    window_days = max(1, int((window_hours / Decimal("24")).to_integral_value()))
    sub = sorted(
        (p for p in points if p.funding_ts_ms >= cutoff_ms),
        key=lambda p: p.funding_ts_ms,
    )
    daily_borrow_rate = (
        (borrow_apr_pct / _PCT_MULTIPLIER) / _DAYS_PER_YEAR
        if direction == ArbDirection.NEGATIVE and borrow_apr_pct > Decimal("0")
        else Decimal("0")
    )

    if not sub:
        return FundingWindowStats(
            window=window,
            window_days=window_days,
            settlement_count=0,
            covered_days=Decimal("0"),
            cumulative_rate=Decimal("0"),
            directional_cumulative_rate=Decimal("0"),
            avg_rate=Decimal("0"),
            min_rate=Decimal("0"),
            max_rate=Decimal("0"),
            positive_count=0,
            negative_count=0,
            favorable_count=0,
            consistency_pct=Decimal("0"),
            daily_gross_rate=Decimal("0"),
            daily_borrow_rate=daily_borrow_rate,
            daily_net_rate=Decimal("0"),
            gross_apr_pct=Decimal("0"),
            net_apr_pct=Decimal("0"),
        )

    n = len(sub)
    default_period_days = default_interval_hours / Decimal("24")
    if n == 1:
        covered_days = default_period_days
    else:
        last_gap_ms = sub[-1].funding_ts_ms - sub[-2].funding_ts_ms
        span_ms = (sub[-1].funding_ts_ms - sub[0].funding_ts_ms) + last_gap_ms
        raw_days = Decimal(span_ms) / Decimal(_DAY_MS)
        covered_days = raw_days if raw_days > default_period_days else default_period_days

    rates = [p.realized_rate for p in sub]
    cumulative_rate = sum(rates, Decimal("0"))
    directional_cumulative_rate = (
        cumulative_rate if direction == ArbDirection.POSITIVE else -cumulative_rate
    )
    avg_rate = cumulative_rate / Decimal(n)
    min_rate = min(rates)
    max_rate = max(rates)

    positive_count = sum(1 for r in rates if r > Decimal("0"))
    negative_count = sum(1 for r in rates if r < Decimal("0"))
    favorable_count = (
        positive_count if direction == ArbDirection.POSITIVE else negative_count
    )
    consistency_pct = (Decimal(favorable_count) / Decimal(n)) * _PCT_MULTIPLIER

    daily_gross_rate = directional_cumulative_rate / covered_days
    daily_net_rate = daily_gross_rate - daily_borrow_rate
    gross_apr_pct = daily_gross_rate * _DAYS_PER_YEAR * _PCT_MULTIPLIER
    net_apr_pct = daily_net_rate * _DAYS_PER_YEAR * _PCT_MULTIPLIER

    return FundingWindowStats(
        window=window,
        window_days=window_days,
        settlement_count=n,
        covered_days=covered_days,
        cumulative_rate=cumulative_rate,
        directional_cumulative_rate=directional_cumulative_rate,
        avg_rate=avg_rate,
        min_rate=min_rate,
        max_rate=max_rate,
        positive_count=positive_count,
        negative_count=negative_count,
        favorable_count=favorable_count,
        consistency_pct=consistency_pct,
        daily_gross_rate=daily_gross_rate,
        daily_borrow_rate=daily_borrow_rate,
        daily_net_rate=daily_net_rate,
        gross_apr_pct=gross_apr_pct,
        net_apr_pct=net_apr_pct,
    )


def summarize_funding_window(
    points: list[FundingHistoryPoint],
    *,
    window: str,
    window_days: int,
    direction: ArbDirection,
    borrow_apr_pct: Decimal,
    default_interval_hours: Decimal,
    ref_ts_ms: int,
) -> FundingWindowStats:
    """Summarize realized funding history over the trailing `window_days` days."""
    return summarize_funding_window_hours(
        points,
        window=window,
        window_hours=Decimal(window_days) * Decimal("24"),
        direction=direction,
        borrow_apr_pct=borrow_apr_pct,
        default_interval_hours=default_interval_hours,
        ref_ts_ms=ref_ts_ms,
    )


def analyze_funding_dynamics(
    points: list[FundingHistoryPoint],
    *,
    direction: ArbDirection,
    min_coverage_hours: Decimal = Decimal("24"),
) -> FundingDynamics:
    """Detect settlement interval shifts, funding decay speed, and historical coverage hours."""
    ordered = sorted(points, key=lambda p: p.funding_ts_ms)
    if len(ordered) < 2:
        return FundingDynamics(
            interval_changes=(),
            decay_rate_pct_per_day=None,
            history_coverage_hours=Decimal("0"),
            meets_min_coverage=False,
        )

    changes: list[tuple[int, Decimal]] = []
    prev_hours: Decimal | None = None
    for idx in range(1, len(ordered)):
        gap_ms = ordered[idx].funding_ts_ms - ordered[idx - 1].funding_ts_ms
        if gap_ms <= 0:
            continue
        hours = (Decimal(gap_ms) / Decimal("3600000")).quantize(Decimal("0.01"))
        if prev_hours is None or abs(hours - prev_hours) >= Decimal("0.25"):
            changes.append((ordered[idx].funding_ts_ms, hours))
            prev_hours = hours

    first_ts = ordered[0].funding_ts_ms
    last_ts = ordered[-1].funding_ts_ms
    last_gap_ms = ordered[-1].funding_ts_ms - ordered[-2].funding_ts_ms
    coverage_hours = Decimal((last_ts - first_ts) + max(0, last_gap_ms)) / Decimal("3600000")

    def _dir_daily(pt_idx: int) -> Decimal:
        pt = ordered[pt_idx]
        gap = (
            ordered[pt_idx].funding_ts_ms - ordered[pt_idx - 1].funding_ts_ms
            if pt_idx > 0
            else last_gap_ms
        )
        interval_h = max(Decimal("1"), Decimal(gap) / Decimal("3600000"))
        signed_r = pt.realized_rate if direction == ArbDirection.POSITIVE else -pt.realized_rate
        return signed_r * (Decimal("24") / interval_h)

    half = max(1, len(ordered) // 2)
    early_rates = [_dir_daily(i) for i in range(half)]
    late_rates = [_dir_daily(i) for i in range(half, len(ordered))]
    decay_pct_per_day: Decimal | None = None
    if early_rates and late_rates:
        early_avg = sum(early_rates, Decimal("0")) / Decimal(len(early_rates))
        late_avg = sum(late_rates, Decimal("0")) / Decimal(len(late_rates))
        mid_span_days = max(Decimal("0.25"), (coverage_hours / Decimal("2")) / Decimal("24"))
        # Annualized APR change per day (negative = decaying favorable funding)
        decay_pct_per_day = (
            ((late_avg - early_avg) * _DAYS_PER_YEAR * _PCT_MULTIPLIER) / mid_span_days
        )

    return FundingDynamics(
        interval_changes=tuple(changes),
        decay_rate_pct_per_day=decay_pct_per_day,
        history_coverage_hours=coverage_hours,
        meets_min_coverage=coverage_hours >= min_coverage_hours,
    )


def compute_incremental_margin_ratio(
    direction: ArbDirection,
    *,
    perp_leverage: Decimal = Decimal("3"),
    margin_leverage: Decimal = Decimal("3"),
    spot_collateral_discount: Decimal = Decimal("0.85"),
) -> Decimal:
    """
    Compute actual or verified incremental margin requirement ratio per 1 USDT pair notional.
    - Negative Arb (Borrow & Sell Spot + Long Perp): `(1 / perp_leverage) + (1 / margin_leverage)`
    - Positive Arb (Buy Spot + Short Perp): `max(1, (1 - spot_collateral_discount) + (1 / perp_leverage))`
    """
    p_lev = perp_leverage if perp_leverage > Decimal("0") else Decimal("3")
    m_lev = margin_leverage if margin_leverage > Decimal("0") else Decimal("3")
    if direction == ArbDirection.NEGATIVE:
        return (Decimal("1") / p_lev) + (Decimal("1") / m_lev)
    haircut = max(Decimal("0"), Decimal("1") - spot_collateral_discount)
    return max(Decimal("1"), haircut + (Decimal("1") / p_lev))


def compute_conservative_yield(
    *,
    current_funding_rate: Decimal,
    interval_hours: Decimal,
    direction: ArbDirection,
    borrow_apr_pct: Decimal | None,
    borrow_rate_confirmed: bool,
    windows: list[FundingWindowStats],
    open_fee_bps: Decimal = Decimal("10"),
    close_fee_bps: Decimal = Decimal("10"),
    open_slippage_bps: Decimal = Decimal("3"),
    close_slippage_bps: Decimal = Decimal("3"),
    basis_stress_bps: Decimal = Decimal("0"),
    risk_buffer_bps: Decimal = Decimal("0"),
    holding_days_assumption: Decimal = Decimal("7"),
    persistence_discount: Decimal = Decimal("0.7"),
    equity_leverage: Decimal | None = None,
    incremental_margin_ratio: Decimal | None = None,
) -> ConservativeYieldBreakdown:
    """
    Compute Instant, Historical, and Conservative net APRs + Capital ROE.

    Formula:
      conservative_daily_funding = max(0, min(current_daily, avg_24h_daily, avg_3d_daily)) * discount
    If `direction == NEGATIVE` and `borrow_rate_confirmed` is False (or `borrow_apr_pct is None`),
    conservative & net APRs are returned as `None` (never coerced to 0% borrow cost).
    Capital ROE uses actual `incremental_margin_ratio` when provided (`1 / incremental_margin_ratio`),
    never fabricating a hardcoded `1.5x` default multiplier.
    """
    eff_interval = interval_hours if interval_hours > Decimal("0") else Decimal("8")
    periods_per_day = Decimal("24") / eff_interval
    directional_current = (
        current_funding_rate if direction == ArbDirection.POSITIVE else -current_funding_rate
    )
    current_daily_gross = directional_current * periods_per_day

    win_by_name = {w.window: w for w in windows}
    w_1d = win_by_name.get("1d")
    w_3d = win_by_name.get("3d")

    total_friction_bps = (
        open_fee_bps
        + close_fee_bps
        + open_slippage_bps
        + close_slippage_bps
        + basis_stress_bps
        + risk_buffer_bps
    )
    eff_hold = holding_days_assumption if holding_days_assumption > Decimal("0") else Decimal("7")
    daily_friction_rate = (total_friction_bps / BPS_DIVISOR) / eff_hold

    if incremental_margin_ratio is not None and incremental_margin_ratio > Decimal("0"):
        eff_lev = Decimal("1") / incremental_margin_ratio
        roe_note = f"按实际增量保证金占用 {(incremental_margin_ratio * _PCT_MULTIPLIER):.1f}% 计算"
    elif equity_leverage is not None and equity_leverage > Decimal("0"):
        eff_lev = equity_leverage
        roe_note = f"按指定资本杠杆 {equity_leverage:.2f}x 计算"
    else:
        eff_lev = Decimal("1")
        roe_note = "按1.0x名义本金口径(未传入增量保证金占用)"

    if direction == ArbDirection.NEGATIVE and (not borrow_rate_confirmed or borrow_apr_pct is None):
        return ConservativeYieldBreakdown(
            instant_net_apr_pct=None,
            historical_net_apr_pct=None,
            conservative_net_apr_pct=None,
            conservative_daily_funding_rate=None,
            conservative_daily_net_rate=None,
            capital_roe_pct=None,
            persistence_discount=persistence_discount,
            borrow_apr_pct=None,
            borrow_rate_confirmed=False,
            equity_denominator_leverage=eff_lev,
            incremental_margin_ratio=incremental_margin_ratio,
            roe_basis_note=roe_note,
        )

    eff_borrow_apr = (
        borrow_apr_pct
        if (direction == ArbDirection.NEGATIVE and borrow_apr_pct is not None)
        else Decimal("0")
    )
    daily_borrow_rate = (eff_borrow_apr / _PCT_MULTIPLIER) / _DAYS_PER_YEAR

    instant_daily_net = current_daily_gross - daily_borrow_rate - daily_friction_rate
    instant_net_apr = instant_daily_net * _DAYS_PER_YEAR * _PCT_MULTIPLIER

    hist_daily_gross = (
        w_3d.daily_gross_rate
        if (w_3d is not None and w_3d.settlement_count > 0)
        else (w_1d.daily_gross_rate if (w_1d is not None and w_1d.settlement_count > 0) else None)
    )
    historical_net_apr = (
        (hist_daily_gross - daily_borrow_rate - daily_friction_rate)
        * _DAYS_PER_YEAR
        * _PCT_MULTIPLIER
        if hist_daily_gross is not None
        else None
    )

    candidates = [current_daily_gross]
    if w_1d is not None and w_1d.settlement_count > 0:
        candidates.append(w_1d.daily_gross_rate)
    if w_3d is not None and w_3d.settlement_count > 0:
        candidates.append(w_3d.daily_gross_rate)
    min_daily_gross = min(candidates)
    conservative_daily_funding = max(Decimal("0"), min_daily_gross) * persistence_discount
    conservative_daily_net = conservative_daily_funding - daily_borrow_rate - daily_friction_rate
    conservative_net_apr = conservative_daily_net * _DAYS_PER_YEAR * _PCT_MULTIPLIER
    capital_roe = conservative_net_apr * eff_lev

    return ConservativeYieldBreakdown(
        instant_net_apr_pct=instant_net_apr,
        historical_net_apr_pct=historical_net_apr,
        conservative_net_apr_pct=conservative_net_apr,
        conservative_daily_funding_rate=conservative_daily_funding,
        conservative_daily_net_rate=conservative_daily_net,
        capital_roe_pct=capital_roe,
        persistence_discount=persistence_discount,
        borrow_apr_pct=eff_borrow_apr,
        borrow_rate_confirmed=True,
        equity_denominator_leverage=eff_lev,
        incremental_margin_ratio=incremental_margin_ratio,
        roe_basis_note=roe_note,
    )


def walk_orderbook_vwap_usdt(
    levels: tuple[PriceLevel, ...],
    target_usdt: Decimal,
) -> tuple[Decimal | None, Decimal, Decimal, bool]:
    """
    Walk one side of a normalized orderbook until `target_usdt` notional is filled.
    Returns `(vwap_price, filled_usdt, filled_base, depth_sufficient)`.
    """
    if target_usdt <= Decimal("0") or not levels:
        return None, Decimal("0"), Decimal("0"), False

    remaining_usdt = target_usdt
    filled_usdt = Decimal("0")
    filled_base = Decimal("0")

    for level in levels:
        if level.price <= Decimal("0") or level.qty_base <= Decimal("0"):
            continue
        level_usdt = level.price * level.qty_base
        take_usdt = remaining_usdt if remaining_usdt <= level_usdt else level_usdt
        take_base = take_usdt / level.price
        filled_usdt += take_usdt
        filled_base += take_base
        remaining_usdt -= take_usdt
        if remaining_usdt <= Decimal("0"):
            break

    if filled_base <= Decimal("0"):
        return None, Decimal("0"), Decimal("0"), False

    vwap = filled_usdt / filled_base
    return vwap, filled_usdt, filled_base, remaining_usdt <= Decimal("0")


def _leg_sides_for_direction(
    direction: ArbDirection,
    action: ArbAction,
) -> tuple[OrderSide, OrderSide]:
    """Return `(spot_side, perp_side)` for the requested direction and action."""
    if direction == ArbDirection.POSITIVE:
        if action == ArbAction.OPEN:
            return OrderSide.BUY, OrderSide.SELL
        return OrderSide.SELL, OrderSide.BUY
    if action == ArbAction.OPEN:
        return OrderSide.SELL, OrderSide.BUY
    return OrderSide.BUY, OrderSide.SELL


def _book_top_spread_bps(
    book: OrderBookSnapshot | None,
) -> tuple[Decimal | None, Decimal | None, Decimal | None]:
    if book is None or book.best_bid is None or book.best_ask is None:
        return None, None, None
    bid_px = book.best_bid.price
    ask_px = book.best_ask.price
    mid_px = book.mid_price
    if mid_px is None or mid_px <= Decimal("0"):
        return bid_px, ask_px, None
    spread_bps = ((ask_px - bid_px) / mid_px) * BPS_DIVISOR
    return bid_px, ask_px, spread_bps


def _taker_slippage_from_book(
    book: OrderBookSnapshot | None,
    side: OrderSide,
    clip_usdt: Decimal,
) -> tuple[Decimal | None, Decimal, Decimal, Decimal, bool]:
    """
    Compute `(vwap_price, half_spread_bps, depth_slippage_bps, total_slippage_bps, sufficient)`
    relative to `book.mid_price`.
    """
    if (
        book is None
        or book.best_bid is None
        or book.best_ask is None
        or book.mid_price is None
        or book.mid_price <= Decimal("0")
    ):
        return None, Decimal("0"), Decimal("0"), Decimal("0"), False

    mid = book.mid_price
    if side == OrderSide.BUY:
        levels = book.asks
        touch_px = book.best_ask.price
        vwap, _, _, sufficient = walk_orderbook_vwap_usdt(levels, clip_usdt)
        half_spread = max(Decimal("0"), ((touch_px - mid) / mid) * BPS_DIVISOR)
        if vwap is None:
            return None, half_spread, Decimal("0"), half_spread, False
        depth_slip = max(Decimal("0"), ((vwap - touch_px) / mid) * BPS_DIVISOR)
        total_slip = max(Decimal("0"), ((vwap - mid) / mid) * BPS_DIVISOR)
        return vwap, half_spread, depth_slip, total_slip, sufficient

    levels = book.bids
    touch_px = book.best_bid.price
    vwap, _, _, sufficient = walk_orderbook_vwap_usdt(levels, clip_usdt)
    half_spread = max(Decimal("0"), ((mid - touch_px) / mid) * BPS_DIVISOR)
    if vwap is None:
        return None, half_spread, Decimal("0"), half_spread, False
    depth_slip = max(Decimal("0"), ((touch_px - vwap) / mid) * BPS_DIVISOR)
    total_slip = max(Decimal("0"), ((mid - vwap) / mid) * BPS_DIVISOR)
    return vwap, half_spread, depth_slip, total_slip, sufficient


def estimate_maker_taker_costs(
    *,
    direction: ArbDirection,
    maker_leg: LegType,
    notional_usdt: Decimal,
    slice_usdt: Decimal,
    spot_book: OrderBookSnapshot | None,
    perp_book: OrderBookSnapshot | None,
    fee_rates: AccountFeeRates,
    venue: VenueId = VenueId.OKX,
    maker_fee_bps_override: Decimal | None = None,
    taker_fee_bps_override: Decimal | None = None,
) -> ExecutionCostEstimate:
    """
    Estimate Maker+Taker opening & round-trip execution costs from real L2 orderbooks.

    - `open_friction_cost_bps = open_fee_bps + open_taker_slippage_bps`
    - `open_net_with_basis_bps = open_fee_bps - entry_basis_bps` (when both spot & perp books exist,
      already incorporating spread & depth impact via Maker touch + Taker VWAP).
    """
    clip_usdt = notional_usdt if notional_usdt <= slice_usdt else slice_usdt
    if maker_leg == LegType.SPOT:
        default_maker_fee = fee_rates.spot_maker_bps
        default_taker_fee = fee_rates.swap_taker_bps
    else:
        default_maker_fee = fee_rates.swap_maker_bps
        default_taker_fee = fee_rates.spot_taker_bps

    maker_fee_bps = (
        maker_fee_bps_override if maker_fee_bps_override is not None else default_maker_fee
    )
    taker_fee_bps = (
        taker_fee_bps_override if taker_fee_bps_override is not None else default_taker_fee
    )
    fee_source = (
        "custom"
        if (maker_fee_bps_override is not None or taker_fee_bps_override is not None)
        else fee_rates.source
    )

    open_fee_bps = maker_fee_bps + taker_fee_bps
    open_fee_usdt = (notional_usdt * open_fee_bps) / BPS_DIVISOR
    round_trip_fee_bps = open_fee_bps * Decimal("2")

    spot_bid, spot_ask, spot_spread_bps = _book_top_spread_bps(spot_book)
    perp_bid, perp_ask, perp_spread_bps = _book_top_spread_bps(perp_book)
    has_spot_market = spot_bid is not None and spot_ask is not None

    open_spot_side, open_perp_side = _leg_sides_for_direction(direction, ArbAction.OPEN)
    close_spot_side, close_perp_side = _leg_sides_for_direction(direction, ArbAction.CLOSE)

    if maker_leg == LegType.SPOT:
        maker_book = spot_book
        taker_book = perp_book
        open_maker_side = open_spot_side
        open_taker_side = open_perp_side
        close_taker_side = close_perp_side
    else:
        maker_book = perp_book
        taker_book = spot_book
        open_maker_side = open_perp_side
        open_taker_side = open_spot_side
        close_taker_side = close_spot_side

    (
        taker_vwap_price,
        taker_half_spread_bps,
        taker_depth_slippage_bps,
        open_taker_slippage_bps,
        taker_depth_sufficient,
    ) = _taker_slippage_from_book(taker_book, open_taker_side, clip_usdt)

    _, _, _, close_taker_slippage_bps, close_depth_sufficient = _taker_slippage_from_book(
        taker_book, close_taker_side, clip_usdt
    )

    open_taker_slippage_usdt = (notional_usdt * open_taker_slippage_bps) / BPS_DIVISOR
    open_friction_cost_bps = open_fee_bps + open_taker_slippage_bps
    open_friction_cost_usdt = (notional_usdt * open_friction_cost_bps) / BPS_DIVISOR

    round_trip_friction_cost_bps = (
        round_trip_fee_bps + open_taker_slippage_bps + close_taker_slippage_bps
    )
    round_trip_friction_cost_usdt = (notional_usdt * round_trip_friction_cost_bps) / BPS_DIVISOR

    maker_quote_price: Decimal | None = None
    if maker_book is not None and maker_book.best_bid is not None and maker_book.best_ask is not None:
        maker_quote_price = (
            maker_book.best_bid.price
            if open_maker_side == OrderSide.BUY
            else maker_book.best_ask.price
        )

    mid_premium_bps: Decimal | None = None
    entry_basis_bps: Decimal | None = None
    open_net_with_basis_bps: Decimal | None = None
    open_net_with_basis_usdt: Decimal | None = None
    round_trip_with_basis_bps: Decimal | None = None
    round_trip_with_basis_usdt: Decimal | None = None

    if (
        has_spot_market
        and spot_book is not None
        and spot_book.mid_price is not None
        and spot_book.mid_price > Decimal("0")
        and perp_book is not None
        and perp_book.mid_price is not None
    ):
        mid_premium_bps = (
            (perp_book.mid_price - spot_book.mid_price) / spot_book.mid_price
        ) * BPS_DIVISOR

    if has_spot_market and maker_quote_price is not None and taker_vwap_price is not None:
        if open_taker_side == OrderSide.BUY:
            buy_px = taker_vwap_price
            sell_px = maker_quote_price
        else:
            buy_px = maker_quote_price
            sell_px = taker_vwap_price
        entry_basis_bps = compute_effective_basis_bps(
            buy_leg_price=buy_px,
            sell_leg_price=sell_px,
        )
        open_net_with_basis_bps = open_fee_bps - entry_basis_bps
        open_net_with_basis_usdt = (notional_usdt * open_net_with_basis_bps) / BPS_DIVISOR
        round_trip_with_basis_bps = (
            open_net_with_basis_bps + open_fee_bps + close_taker_slippage_bps
        )
        round_trip_with_basis_usdt = (notional_usdt * round_trip_with_basis_bps) / BPS_DIVISOR

    warning: str | None = None
    if not has_spot_market:
        venue_label = "Binance" if venue == VenueId.BINANCE else "OKX"
        warning = (
            f"该永续合约在 {venue_label} 无现货交易对，无法进行期现双腿下单；"
            "以下仅展示手续费与合约盘口参考，基差项置空。"
        )
    elif not taker_depth_sufficient or not close_depth_sufficient:
        warning = "吃单侧当前 20 档盘口深度不足单次切片规模，已按可用深度估算滑点。"

    return ExecutionCostEstimate(
        direction=direction,
        maker_leg=maker_leg,
        notional_usdt=notional_usdt,
        slice_usdt=slice_usdt,
        clip_usdt=clip_usdt,
        has_spot_market=has_spot_market,
        fee_source=fee_source,
        maker_fee_bps=maker_fee_bps,
        taker_fee_bps=taker_fee_bps,
        open_fee_bps=open_fee_bps,
        open_fee_usdt=open_fee_usdt,
        spot_best_bid=spot_bid,
        spot_best_ask=spot_ask,
        spot_spread_bps=spot_spread_bps,
        perp_best_bid=perp_bid,
        perp_best_ask=perp_ask,
        perp_spread_bps=perp_spread_bps,
        maker_quote_price=maker_quote_price,
        taker_vwap_price=taker_vwap_price,
        taker_depth_sufficient=taker_depth_sufficient,
        taker_half_spread_bps=taker_half_spread_bps,
        taker_depth_slippage_bps=taker_depth_slippage_bps,
        open_taker_slippage_bps=open_taker_slippage_bps,
        open_taker_slippage_usdt=open_taker_slippage_usdt,
        close_taker_slippage_bps=close_taker_slippage_bps,
        open_friction_cost_bps=open_friction_cost_bps,
        open_friction_cost_usdt=open_friction_cost_usdt,
        mid_premium_bps=mid_premium_bps,
        entry_basis_bps=entry_basis_bps,
        open_net_with_basis_bps=open_net_with_basis_bps,
        open_net_with_basis_usdt=open_net_with_basis_usdt,
        round_trip_fee_bps=round_trip_fee_bps,
        round_trip_friction_cost_bps=round_trip_friction_cost_bps,
        round_trip_friction_cost_usdt=round_trip_friction_cost_usdt,
        round_trip_with_basis_bps=round_trip_with_basis_bps,
        round_trip_with_basis_usdt=round_trip_with_basis_usdt,
        warning=warning,
    )


def _solve_breakeven(
    cost_bps: Decimal | None,
    daily_net_bps: Decimal,
    interval_hours: Decimal,
) -> tuple[Decimal | None, Decimal | None, Decimal | None]:
    if cost_bps is None or daily_net_bps <= Decimal("0"):
        return None, None, None
    if cost_bps <= Decimal("0"):
        return Decimal("0"), Decimal("0"), Decimal("0")
    days = cost_bps / daily_net_bps
    hours = days * Decimal("24")
    periods = hours / interval_hours if interval_hours > Decimal("0") else None
    return days, hours, periods


def compute_breakeven_scenarios(
    *,
    current_funding_rate: Decimal,
    interval_hours: Decimal,
    direction: ArbDirection,
    borrow_apr_pct: Decimal,
    windows: list[FundingWindowStats],
    cost_estimate: ExecutionCostEstimate,
    stress_basis_bps: Decimal = Decimal("300"),
) -> list[BreakevenScenario]:
    """
    Compute 4-mode breakeven timelines across `current`, `6h`, `1d`, `3d`, and `7d` baselines:
    1. Pure funding coverage of round-trip fees + slippage (`pure_funding_breakeven_days`).
    2. Basis unchanged (`basis_unchanged_breakeven_days`).
    3. Projected if basis converges to 0 (`basis_converge_projected_days`, never labeled risk-free 0).
    4. Adverse basis stress (`basis_stress_breakeven_days`, default +3% / 300 bps).
    """
    periods_per_day = Decimal("24") / interval_hours
    directional_current = (
        current_funding_rate if direction == ArbDirection.POSITIVE else -current_funding_rate
    )
    daily_borrow_rate = (
        (borrow_apr_pct / _PCT_MULTIPLIER) / _DAYS_PER_YEAR
        if direction == ArbDirection.NEGATIVE and borrow_apr_pct > Decimal("0")
        else Decimal("0")
    )
    current_daily_net = (directional_current * periods_per_day) - daily_borrow_rate
    current_net_apr_pct = current_daily_net * _DAYS_PER_YEAR * _PCT_MULTIPLIER

    window_labels = {
        "6h": "近 6 小时均值",
        "1d": "近 1 天均值",
        "3d": "近 3 天均值",
        "7d": "近 7 天均值",
    }
    baselines: list[tuple[str, str, Decimal, Decimal]] = [
        ("current", "当期费率", current_daily_net, current_net_apr_pct),
    ]
    for win_stat in windows:
        baselines.append(
            (
                win_stat.window,
                window_labels.get(win_stat.window, win_stat.window),
                win_stat.daily_net_rate,
                win_stat.net_apr_pct,
            )
        )

    scenarios: list[BreakevenScenario] = []
    for basis_key, label, daily_net_rate, net_apr_pct in baselines:
        daily_net_bps = daily_net_rate * BPS_DIVISOR
        daily_net_profit_usdt = cost_estimate.notional_usdt * daily_net_rate

        open_days, open_hours, open_periods = _solve_breakeven(
            cost_estimate.open_friction_cost_bps, daily_net_bps, interval_hours
        )
        basis_days, _, _ = _solve_breakeven(
            cost_estimate.open_net_with_basis_bps, daily_net_bps, interval_hours
        )
        rt_days, rt_hours, rt_periods = _solve_breakeven(
            cost_estimate.round_trip_friction_cost_bps, daily_net_bps, interval_hours
        )
        pure_days, _, _ = _solve_breakeven(
            cost_estimate.round_trip_friction_cost_bps, daily_net_bps, interval_hours
        )
        basis_unchanged_days = pure_days

        converge_days: Decimal | None = None
        converge_note = ""
        if cost_estimate.round_trip_with_basis_bps is not None:
            if cost_estimate.round_trip_with_basis_bps <= Decimal("0"):
                converge_days = Decimal("0")
                converge_note = "仅假设基差完全收敛时的预测值，非无风险0天回本"
            else:
                converge_days, _, _ = _solve_breakeven(
                    cost_estimate.round_trip_with_basis_bps, daily_net_bps, interval_hours
                )
                converge_note = "假设退出时基差完全收敛至0"

        stress_days, _, _ = _solve_breakeven(
            cost_estimate.round_trip_friction_cost_bps + stress_basis_bps,
            daily_net_bps,
            interval_hours,
        )
        scenarios.append(
            BreakevenScenario(
                basis=basis_key,
                label=label,
                daily_net_rate=daily_net_rate,
                daily_net_profit_usdt=daily_net_profit_usdt,
                net_apr_pct=net_apr_pct,
                open_breakeven_days=open_days,
                open_breakeven_hours=open_hours,
                open_breakeven_periods=open_periods,
                open_with_basis_breakeven_days=basis_days,
                round_trip_breakeven_days=rt_days,
                round_trip_breakeven_hours=rt_hours,
                round_trip_breakeven_periods=rt_periods,
                pure_funding_breakeven_days=pure_days,
                basis_unchanged_breakeven_days=basis_unchanged_days,
                basis_converge_projected_days=converge_days,
                basis_stress_breakeven_days=stress_days,
                basis_converge_note=converge_note,
            )
        )
    return scenarios
