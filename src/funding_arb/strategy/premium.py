"""
Perpetual-vs-Spot Premium Analytics (`(perp - spot) / spot`):
pure `Decimal` computation, candle alignment, summary statistics, and OKX history loader.
"""

import asyncio
from contextlib import suppress
from decimal import Decimal
from typing import TYPE_CHECKING

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import (
    AccountHealth,
    BasisAnalytics,
    BasisStressScenario,
    CandleBar,
    PremiumHistorySeries,
    PremiumPoint,
    PremiumStats,
    TickerPriceSnapshot,
)

if TYPE_CHECKING:
    from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
    from funding_arb.gateways.okx.gateway import OkxExchangeGateway

PREMIUM_WINDOW_SPECS: dict[str, tuple[str, int]] = {
    "24h": ("15m", 96),
    "7d": ("1H", 168),
    "30d": ("4H", 180),
}

_DAY_MS = 24 * 3600 * 1000
_PCT_MULTIPLIER = Decimal("100")


def compute_premium_rate(
    spot_price: Decimal | None,
    perp_price: Decimal | None,
) -> Decimal | None:
    """Compute `(perp_price - spot_price) / spot_price` in exact Decimal."""
    if (
        spot_price is None
        or perp_price is None
        or spot_price <= Decimal("0")
        or perp_price <= Decimal("0")
    ):
        return None
    return (perp_price - spot_price) / spot_price


def build_aligned_premium_points(
    spot_candles: list[CandleBar],
    perp_candles: list[CandleBar],
) -> tuple[PremiumPoint, ...]:
    """Align spot and perpetual candles by matching open timestamp `ts_ms`."""
    spot_by_ts = {
        bar.ts_ms: bar.close
        for bar in spot_candles
        if bar.close > Decimal("0")
    }
    perp_by_ts = {
        bar.ts_ms: bar.close
        for bar in perp_candles
        if bar.close > Decimal("0")
    }
    common_ts = sorted(spot_by_ts.keys() & perp_by_ts.keys())
    points: list[PremiumPoint] = []
    for ts in common_ts:
        spot_px = spot_by_ts[ts]
        perp_px = perp_by_ts[ts]
        rate = (perp_px - spot_px) / spot_px
        points.append(
            PremiumPoint(
                ts_ms=ts,
                spot_price=spot_px,
                perp_price=perp_px,
                premium_rate=rate,
            )
        )
    return tuple(points)


def compute_series_stats(
    points: tuple[PremiumPoint, ...],
    current_rate: Decimal | None = None,
) -> tuple[
    Decimal | None,
    Decimal | None,
    Decimal | None,
    Decimal | None,
    Decimal | None,
]:
    """Return `(avg, median, min, max, percentile)` for aligned `PremiumPoint` values."""
    if not points:
        return None, None, None, None, None

    rates = [p.premium_rate for p in points]
    count = len(rates)
    avg_rate = sum(rates, Decimal("0")) / Decimal(count)
    sorted_rates = sorted(rates)
    mid = count // 2
    if count % 2 == 1:
        median_rate = sorted_rates[mid]
    else:
        median_rate = (sorted_rates[mid - 1] + sorted_rates[mid]) / Decimal("2")
    min_rate = sorted_rates[0]
    max_rate = sorted_rates[-1]

    percentile: Decimal | None = None
    if current_rate is not None:
        if min_rate == max_rate:
            if current_rate < min_rate:
                percentile = Decimal("0")
            elif current_rate > max_rate:
                percentile = Decimal("100")
            else:
                percentile = Decimal("50")
        elif current_rate <= min_rate:
            percentile = Decimal("0")
        elif current_rate >= max_rate:
            percentile = Decimal("100")
        else:
            less = sum(1 for r in sorted_rates if r < current_rate)
            equal = sum(1 for r in sorted_rates if r == current_rate)
            percentile = (
                (Decimal(less) + Decimal("0.5") * Decimal(equal)) / Decimal(count)
            ) * _PCT_MULTIPLIER

    return avg_rate, median_rate, min_rate, max_rate, percentile


def summarize_7d_premium(
    points_1h: tuple[PremiumPoint, ...],
    *,
    spot_price: Decimal | None,
    perp_price: Decimal | None,
) -> PremiumStats:
    """Summarize live premium alongside 24h and 7d historical statistics."""
    current_rate = compute_premium_rate(spot_price, perp_price)
    avg_7d, median_7d, min_7d, max_7d, percentile_7d = compute_series_stats(
        points_1h, current_rate
    )

    avg_24h: Decimal | None = None
    if points_1h:
        cutoff = points_1h[-1].ts_ms - _DAY_MS
        last_24h = [p.premium_rate for p in points_1h if p.ts_ms >= cutoff]
        if not last_24h:
            last_24h = [p.premium_rate for p in points_1h]
        avg_24h = sum(last_24h, Decimal("0")) / Decimal(len(last_24h))

    return PremiumStats(
        spot_price=spot_price,
        perp_price=perp_price,
        current_premium_rate=current_rate,
        avg_24h_rate=avg_24h,
        avg_7d_rate=avg_7d,
        median_7d_rate=median_7d,
        min_7d_rate=min_7d,
        max_7d_rate=max_7d,
        percentile_7d=percentile_7d,
        sample_count_7d=len(points_1h),
    )


def compute_basis_pnl_usdt(
    *,
    qty_base: Decimal,
    open_spot_price: Decimal,
    open_perp_price: Decimal,
    close_spot_price: Decimal,
    close_perp_price: Decimal,
    direction: ArbDirection = ArbDirection.NEGATIVE,
) -> Decimal:
    """
    Exact basis PnL for quantity `Q`:
    - Negative Arb (Short Spot + Long Perp): `Q * [(close_perp - close_spot) - (open_perp - open_spot)]`
    - Positive Arb (Long Spot + Short Perp): `Q * [(close_spot - close_perp) - (open_spot - open_perp)]`
    """
    neg_pnl = qty_base * (
        (close_perp_price - close_spot_price) - (open_perp_price - open_spot_price)
    )
    return neg_pnl if direction == ArbDirection.NEGATIVE else -neg_pnl


def compute_basis_change_metrics(
    *,
    direction: ArbDirection,
    current_spot_price: Decimal | None,
    current_perp_price: Decimal | None,
    entry_spot_price: Decimal | None = None,
    entry_perp_price: Decimal | None = None,
) -> dict[str, Decimal | None]:
    """
    Explicitly separate:
    - `absolute_basis_pct`: `(current_perp - current_spot) / current_spot * 100`
    - `entry_basis_pct`: `(entry_perp - entry_spot) / entry_spot * 100`
    - `current_basis_pct`: same signed market basis in %
    - `basis_change_since_entry_pct`: `current_basis_pct - entry_basis_pct`
    - `adverse_basis_change_since_entry_pct`: positive value representing unfavorable move since entry:
        - Negative Arb (short spot + long perp): entry_basis - current_basis (perp falling vs spot)
        - Positive Arb (long spot + short perp): current_basis - entry_basis (perp rising vs spot)
    """
    cur_rate = compute_premium_rate(current_spot_price, current_perp_price)
    cur_pct = cur_rate * _PCT_MULTIPLIER if cur_rate is not None else None
    entry_rate = compute_premium_rate(entry_spot_price, entry_perp_price)
    entry_pct = entry_rate * _PCT_MULTIPLIER if entry_rate is not None else None

    change_pct: Decimal | None = None
    adverse_pct: Decimal | None = None
    if cur_pct is not None and entry_pct is not None:
        change_pct = cur_pct - entry_pct
        raw_adv = -change_pct if direction == ArbDirection.NEGATIVE else change_pct
        adverse_pct = max(Decimal("0"), raw_adv)

    return {
        "absolute_basis_pct": abs(cur_pct) if cur_pct is not None else None,
        "entry_basis_pct": entry_pct,
        "current_basis_pct": cur_pct,
        "basis_change_since_entry_pct": change_pct,
        "adverse_basis_change_since_entry_pct": adverse_pct,
    }


def _max_adverse_move_over_horizon(
    points: tuple[PremiumPoint, ...],
    horizon_ms: int,
    direction: ArbDirection,
) -> Decimal | None:
    if len(points) < 2:
        return None
    latest_ts = points[-1].ts_ms
    cutoff = latest_ts - horizon_ms
    sub = [p for p in points if p.ts_ms >= cutoff]
    if len(sub) < 2:
        sub = list(points[-2:])
    worst: Decimal | None = None
    for i in range(1, len(sub)):
        diff_pct = (sub[i].premium_rate - sub[i - 1].premium_rate) * _PCT_MULTIPLIER
        # For NEGATIVE arb, perp discount widening (diff_pct < 0) is adverse.
        # For POSITIVE arb, perp premium widening (diff_pct > 0) is adverse when closing/holding short perp?
        # On open positive arb, short perp + long spot loses when (perp - spot) rises (diff_pct > 0).
        adverse = -diff_pct if direction == ArbDirection.NEGATIVE else diff_pct
        if adverse > Decimal("0") and (worst is None or adverse > worst):
            worst = adverse
    return worst if worst is not None else Decimal("0")


def compute_basis_analytics(
    points_1h: tuple[PremiumPoint, ...],
    *,
    points_1m: tuple[PremiumPoint, ...] = (),
    current_rate: Decimal | None = None,
    notional_usdt: Decimal = Decimal("1000"),
    direction: ArbDirection = ArbDirection.NEGATIVE,
    daily_net_profit_usdt: Decimal = Decimal("0"),
    account_health: AccountHealth | None = None,
    exit_cost_bps: Decimal = Decimal("0"),
) -> BasisAnalytics:
    """
    Compute 24h/7d basis percentiles, historical max discount, std dev, velocity,
    1m/5m/1h adverse moves, exit cost, and 1%/3%/5%/10%/20% adverse basis stress tests.
    """
    _, _, _, _, percentile_7d = compute_series_stats(points_1h, current_rate)
    percentile_24h: Decimal | None = None
    max_discount_pct: Decimal | None = None
    std_dev_pct: Decimal | None = None
    velocity_bps_per_hour: Decimal | None = None

    if points_1h:
        cutoff_24h = points_1h[-1].ts_ms - _DAY_MS
        pts_24h = tuple(p for p in points_1h if p.ts_ms >= cutoff_24h)
        if pts_24h:
            _, _, _, _, percentile_24h = compute_series_stats(pts_24h, current_rate)
        min_rate = min(p.premium_rate for p in points_1h)
        max_discount_pct = min_rate * _PCT_MULTIPLIER

        pct_vals = [p.premium_rate * _PCT_MULTIPLIER for p in points_1h]
        n = Decimal(len(pct_vals))
        mean = sum(pct_vals, Decimal("0")) / n
        var = sum(((x - mean) * (x - mean) for x in pct_vals), Decimal("0")) / n
        std_dev_pct = var.sqrt() if var > Decimal("0") else Decimal("0")

        if len(points_1h) >= 2:
            tail = points_1h[-4:] if len(points_1h) >= 4 else points_1h
            dt_hours = Decimal(tail[-1].ts_ms - tail[0].ts_ms) / Decimal("3600000")
            if dt_hours > Decimal("0"):
                velocity_bps_per_hour = (
                    (tail[-1].premium_rate - tail[0].premium_rate) * Decimal("10000")
                ) / dt_hours

    src_fast = points_1m if len(points_1m) >= 2 else points_1h
    max_1m = _max_adverse_move_over_horizon(src_fast, 60_000, direction)
    max_5m = _max_adverse_move_over_horizon(src_fast, 300_000, direction)
    max_1h = _max_adverse_move_over_horizon(points_1h, 3_600_000, direction)

    shocks = (Decimal("1"), Decimal("3"), Decimal("5"), Decimal("10"), Decimal("20"))
    stress_results: list[BasisStressScenario] = []
    for shock_pct in shocks:
        est_loss = notional_usdt * (shock_pct / _PCT_MULTIPLIER)
        proj_ratio: Decimal | None = None
        survives = True
        status = "safe"
        if account_health is not None and account_health.maintenance_margin_usd > Decimal("0"):
            base_eq = (
                account_health.adjusted_equity_usd
                if account_health.adjusted_equity_usd is not None
                else account_health.total_equity_usd
            )
            proj_eq = base_eq - est_loss
            proj_ratio = proj_eq / account_health.maintenance_margin_usd
            if proj_ratio <= Decimal("1.00"):
                survives = False
                status = "liquidated"
            elif proj_ratio < Decimal("1.25"):
                status = "danger"
            elif proj_ratio < Decimal("1.60"):
                status = "warning"
        recovery_days = (
            est_loss / daily_net_profit_usdt
            if daily_net_profit_usdt > Decimal("0")
            else None
        )
        stress_results.append(
            BasisStressScenario(
                shock_pct=shock_pct,
                estimated_loss_usdt=est_loss,
                projected_margin_ratio=proj_ratio,
                recovery_days=recovery_days,
                survives=survives,
                status=status,
            )
        )

    return BasisAnalytics(
        percentile_24h=percentile_24h,
        percentile_7d=percentile_7d,
        max_discount_pct=max_discount_pct,
        std_dev_pct=std_dev_pct,
        velocity_bps_per_hour=velocity_bps_per_hour,
        max_adverse_1m_pct=max_1m,
        max_adverse_5m_pct=max_5m,
        max_adverse_1h_pct=max_1h,
        estimated_exit_cost_bps=exit_cost_bps,
        stress_scenarios=tuple(stress_results),
    )


async def fetch_premium_history(
    gateway: "OkxExchangeGateway | BinanceExchangeGateway",
    *,
    spot_symbol: str,
    perp_symbol: str,
    window: str = "7d",
    spot_price: Decimal | None = None,
    perp_price: Decimal | None = None,
) -> PremiumHistorySeries:
    """Fetch aligned historical spot/perp candles and live ticker snapshot from OKX or Binance."""
    window_norm = window.strip().lower()
    if window_norm not in PREMIUM_WINDOW_SPECS:
        raise ValueError(
            f"Unsupported premium window {window!r}; expected one of: {', '.join(PREMIUM_WINDOW_SPECS)}"
        )
    bar, limit = PREMIUM_WINDOW_SPECS[window_norm]

    async def _safe_ticker(
        symbol: str, inst_type: InstrumentType
    ) -> TickerPriceSnapshot | None:
        with suppress(GatewayError):
            return await gateway.get_ticker(symbol, inst_type=inst_type)
        return None

    spot_candles_coro = gateway.get_candles(
        spot_symbol, bar=bar, limit=limit, inst_type=InstrumentType.SPOT
    )
    perp_candles_coro = gateway.get_candles(
        perp_symbol, bar=bar, limit=limit, inst_type=InstrumentType.PERP
    )

    if spot_price is None and perp_price is None:
        spot_candles, perp_candles, spot_tick, perp_tick = await asyncio.gather(
            spot_candles_coro,
            perp_candles_coro,
            _safe_ticker(spot_symbol, InstrumentType.SPOT),
            _safe_ticker(perp_symbol, InstrumentType.PERP),
        )
        eff_spot = spot_tick.ref_price if spot_tick is not None else None
        eff_perp = perp_tick.ref_price if perp_tick is not None else None
    elif spot_price is None:
        spot_candles, perp_candles, spot_tick = await asyncio.gather(
            spot_candles_coro,
            perp_candles_coro,
            _safe_ticker(spot_symbol, InstrumentType.SPOT),
        )
        eff_spot = spot_tick.ref_price if spot_tick is not None else None
        eff_perp = perp_price
    elif perp_price is None:
        spot_candles, perp_candles, perp_tick = await asyncio.gather(
            spot_candles_coro,
            perp_candles_coro,
            _safe_ticker(perp_symbol, InstrumentType.PERP),
        )
        eff_spot = spot_price
        eff_perp = perp_tick.ref_price if perp_tick is not None else None
    else:
        spot_candles, perp_candles = await asyncio.gather(
            spot_candles_coro,
            perp_candles_coro,
        )
        eff_spot = spot_price
        eff_perp = perp_price

    points = build_aligned_premium_points(spot_candles, perp_candles)
    current_rate = compute_premium_rate(eff_spot, eff_perp)
    avg_rate, median_rate, min_rate, max_rate, percentile = compute_series_stats(
        points, current_rate
    )

    return PremiumHistorySeries(
        spot_symbol=spot_symbol,
        perp_symbol=perp_symbol,
        window=window_norm,
        bar=bar,
        current_spot_price=eff_spot,
        current_perp_price=eff_perp,
        current_premium_rate=current_rate,
        avg_rate=avg_rate,
        median_rate=median_rate,
        min_rate=min_rate,
        max_rate=max_rate,
        percentile=percentile,
        points=points,
    )


fetch_okx_premium_history = fetch_premium_history
