"""
Perpetual-vs-Spot Premium Analytics (`(perp - spot) / spot`):
pure `Decimal` computation, candle alignment, summary statistics, and OKX history loader.
"""

import asyncio
from contextlib import suppress
from decimal import Decimal
from typing import TYPE_CHECKING

from funding_arb.core.enums import InstrumentType
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import (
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
