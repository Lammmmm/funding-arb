"""
Funding Rate Opportunity Scanner: evaluates net annualized APR for positive & negative arb
after deducting margin borrow interest and amortized round-trip fee costs.
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING

from funding_arb.core.enums import ArbDirection, InstrumentType, VenueId
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import (
    BorrowRateSnapshot,
    FundingSnapshot,
    PremiumStats,
    TickerPriceSnapshot,
    extract_base_ccy,
    format_spot_symbol,
)
from funding_arb.strategy.premium import fetch_premium_history, summarize_7d_premium

if TYPE_CHECKING:
    from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
    from funding_arb.gateways.okx.gateway import OkxExchangeGateway


@dataclass(frozen=True, slots=True)
class OpportunityScore:
    symbol: str
    recommended_direction: ArbDirection
    gross_funding_apr_pct: Decimal
    borrow_cost_apr_pct: Decimal
    net_apr_pct: Decimal
    breakeven_days: Decimal | None


@dataclass(frozen=True, slots=True)
class MarketOpportunity:
    """Ranked market arbitrage opportunity combining funding rate, borrow cost, volume, and premium."""

    symbol: str
    base_ccy: str
    funding_rate: Decimal
    predicted_rate: Decimal | None
    interval_hours: Decimal
    volume_24h_usdt: Decimal
    score: OpportunityScore
    premium: PremiumStats | None = None


def evaluate_funding_opportunity(
    funding: FundingSnapshot,
    base_borrow: BorrowRateSnapshot | None = None,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
) -> OpportunityScore:
    """
    Calculate net expected APR (%) for either Positive or Negative Funding Arbitrage.

    - If `funding_rate >= 0` -> Positive Arb (Long Spot + Short Perp): no coin borrow needed
      (assuming USDT collateral on hand).
    - If `funding_rate < 0`  -> Negative Arb (Borrow & Short Spot + Long Perp): must subtract
      base asset annualized borrow APR!
    """
    raw_apr = funding.annualized_apr_pct
    amortized_fee_apr = (round_trip_fee_bps / Decimal("100")) * (
        Decimal("365") / holding_days_assumption
    )

    if funding.funding_rate >= Decimal("0"):
        direction = ArbDirection.POSITIVE
        gross_apr = raw_apr
        borrow_apr = Decimal("0")
    else:
        direction = ArbDirection.NEGATIVE
        gross_apr = abs(raw_apr)
        borrow_apr = base_borrow.annualized_apr_pct if base_borrow is not None else Decimal("0")

    net_apr = gross_apr - borrow_apr - amortized_fee_apr
    daily_net_pct = (gross_apr - borrow_apr) / Decimal("365")
    round_trip_pct = round_trip_fee_bps / Decimal("100")
    breakeven_days = (
        round_trip_pct / daily_net_pct if daily_net_pct > Decimal("0") else None
    )

    return OpportunityScore(
        symbol=funding.symbol,
        recommended_direction=direction,
        gross_funding_apr_pct=gross_apr,
        borrow_cost_apr_pct=borrow_apr,
        net_apr_pct=net_apr,
        breakeven_days=breakeven_days,
    )


async def scan_funding_opportunities(
    gateway: "OkxExchangeGateway | BinanceExchangeGateway",
    *,
    venue: VenueId = VenueId.OKX,
    min_volume_24h_usdt: Decimal = Decimal("5000000"),
    direction_filter: str = "all",
    top_n: int = 15,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
    include_premium_history: bool = True,
    history_fetcher: Callable[
        [str, str, Decimal | None, Decimal | None], Awaitable[PremiumStats | None]
    ]
    | None = None,
) -> list[MarketOpportunity]:
    """Scan a single venue's USDT perpetual markets and rank opportunities by net APR."""

    async def _safe_spot_tickers() -> dict[str, TickerPriceSnapshot]:
        try:
            return await gateway.get_tickers(InstrumentType.SPOT)
        except GatewayError:
            return {}

    markets, swap_tickers, spot_tickers, borrow_rates = await asyncio.gather(
        gateway.list_usdt_swap_markets(),
        gateway.get_tickers(InstrumentType.PERP),
        _safe_spot_tickers(),
        gateway.get_all_borrow_rates(),
    )

    filtered_markets: list[tuple[str, str, Decimal]] = []
    for market in markets:
        symbol = str(market.get("instId") or "")
        if not symbol:
            continue
        swap_tick = swap_tickers.get(symbol)
        vol = swap_tick.volume_24h_usdt if swap_tick is not None else Decimal("0")
        if vol < min_volume_24h_usdt:
            continue
        base_ccy = str(market.get("ctValCcy") or extract_base_ccy(symbol)).upper()
        filtered_markets.append((symbol, base_ccy, vol))

    if not filtered_markets:
        return []

    funding_map = await gateway.get_all_funding_snapshots(
        symbols=[sym for sym, _, _ in filtered_markets]
    )

    dir_norm = direction_filter.lower().strip()
    opportunities: list[MarketOpportunity] = []
    for symbol, base_ccy, vol in filtered_markets:
        funding = funding_map.get(symbol)
        if funding is None:
            continue
        borrow = borrow_rates.get(base_ccy)
        score = evaluate_funding_opportunity(
            funding,
            borrow,
            round_trip_fee_bps=round_trip_fee_bps,
            holding_days_assumption=holding_days_assumption,
        )
        if dir_norm == "positive" and score.recommended_direction != ArbDirection.POSITIVE:
            continue
        if dir_norm == "negative" and score.recommended_direction != ArbDirection.NEGATIVE:
            continue

        opportunities.append(
            MarketOpportunity(
                symbol=symbol,
                base_ccy=base_ccy,
                funding_rate=funding.funding_rate,
                predicted_rate=funding.predicted_rate,
                interval_hours=funding.interval_hours,
                volume_24h_usdt=vol,
                score=score,
            )
        )

    opportunities.sort(key=lambda item: item.score.net_apr_pct, reverse=True)
    top_items = opportunities[:top_n]
    if not top_items:
        return []

    sem = asyncio.Semaphore(4)
    pace_needed = len(top_items) > 15

    async def _enrich(idx: int, item: MarketOpportunity) -> MarketOpportunity:
        spot_symbol = format_spot_symbol(venue, item.base_ccy)
        spot_tick = spot_tickers.get(spot_symbol)
        swap_tick = swap_tickers.get(item.symbol)
        spot_price = spot_tick.ref_price if spot_tick is not None else None
        perp_price = swap_tick.ref_price if swap_tick is not None else None

        stats: PremiumStats | None = None
        if include_premium_history and spot_symbol in spot_tickers:
            async with sem:
                if pace_needed and idx > 0:
                    await asyncio.sleep(0.05)
                if history_fetcher is not None:
                    with suppress(GatewayError):
                        stats = await history_fetcher(
                            spot_symbol, item.symbol, spot_price, perp_price
                        )
                else:
                    with suppress(GatewayError):
                        series = await fetch_premium_history(
                            gateway,
                            spot_symbol=spot_symbol,
                            perp_symbol=item.symbol,
                            window="7d",
                            spot_price=spot_price,
                            perp_price=perp_price,
                        )
                        stats = summarize_7d_premium(
                            series.points,
                            spot_price=spot_price,
                            perp_price=perp_price,
                        )

        if stats is None and (spot_price is not None or perp_price is not None):
            stats = summarize_7d_premium(
                (),
                spot_price=spot_price,
                perp_price=perp_price,
            )

        return MarketOpportunity(
            symbol=item.symbol,
            base_ccy=item.base_ccy,
            funding_rate=item.funding_rate,
            predicted_rate=item.predicted_rate,
            interval_hours=item.interval_hours,
            volume_24h_usdt=item.volume_24h_usdt,
            score=item.score,
            premium=stats,
        )

    return list(
        await asyncio.gather(*(_enrich(idx, item) for idx, item in enumerate(top_items)))
    )


async def scan_okx_funding_opportunities(
    gateway: "OkxExchangeGateway",
    *,
    min_volume_24h_usdt: Decimal = Decimal("5000000"),
    direction_filter: str = "all",
    top_n: int = 15,
    round_trip_fee_bps: Decimal = Decimal("12"),
    holding_days_assumption: Decimal = Decimal("7"),
    include_premium_history: bool = True,
    history_fetcher: Callable[
        [str, str, Decimal | None, Decimal | None], Awaitable[PremiumStats | None]
    ]
    | None = None,
) -> list[MarketOpportunity]:
    """Backwards-compatible OKX wrapper around `scan_funding_opportunities`."""
    return await scan_funding_opportunities(
        gateway,
        venue=VenueId.OKX,
        min_volume_24h_usdt=min_volume_24h_usdt,
        direction_filter=direction_filter,
        top_n=top_n,
        round_trip_fee_bps=round_trip_fee_bps,
        holding_days_assumption=holding_days_assumption,
        include_premium_history=include_premium_history,
        history_fetcher=history_fetcher,
    )


def _fmt_signed_pct(val: Decimal | None) -> str:
    if val is None:
        return "N/A"
    return f"{val:+.2f}%"


def format_opportunities_table(items: list[MarketOpportunity]) -> str:
    """Format ranked `MarketOpportunity` entries into a readable fixed-width CLI table."""
    if not items:
        return "No matching funding rate arbitrage opportunities found."

    header = (
        f"{'Rank':<4} | {'Symbol':<18} | {'Dir':<8} | {'Rate(%)':>9} | {'Int':>4} | "
        f"{'Prem%':>8} | {'24hAvg%':>8} | {'7dAvg%':>8} | "
        f"{'GrossAPR%':>9} | {'BorrowAPR%':>10} | {'NetAPR%':>9} | {'BE(d)':>6} | {'24hVol(M)':>10}"
    )
    sep = "-" * len(header)
    lines = [sep, header, sep]

    for idx, item in enumerate(items, start=1):
        rate_pct = item.funding_rate * Decimal("100")
        vol_m = item.volume_24h_usdt / Decimal("1000000")
        be_str = (
            f"{item.score.breakeven_days:.1f}"
            if item.score.breakeven_days is not None
            else "N/A"
        )
        prem = item.premium
        prem_str = _fmt_signed_pct(prem.current_premium_pct if prem is not None else None)
        avg24_str = _fmt_signed_pct(prem.avg_24h_pct if prem is not None else None)
        avg7d_str = _fmt_signed_pct(prem.avg_7d_pct if prem is not None else None)
        lines.append(
            f"{idx:<4} | {item.symbol:<18} | {item.score.recommended_direction.value:<8} | "
            f"{rate_pct:>9.4f} | {item.interval_hours:>3.0f}h | "
            f"{prem_str:>8} | {avg24_str:>8} | {avg7d_str:>8} | "
            f"{item.score.gross_funding_apr_pct:>9.2f} | {item.score.borrow_cost_apr_pct:>10.2f} | "
            f"{item.score.net_apr_pct:>9.2f} | {be_str:>6} | {vol_m:>10.2f}"
        )
    lines.append(sep)
    return "\n".join(lines)
