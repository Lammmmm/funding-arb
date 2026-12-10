"""Unit tests for 1d/3d/7d funding history analysis, Maker+Taker cost estimation, and breakeven."""

import asyncio
from decimal import Decimal
import httpx
from okx_test_transport import OkxMockTransport

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import ArbDirection, InstrumentType, LegType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountFeeRates,
    FundingHistoryPoint,
    OrderBookSnapshot,
    PriceLevel,
)
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.mapper import parse_okx_trade_fee_rates
from funding_arb.strategy.funding_analysis import (
    DEFAULT_OKX_FEE_RATES,
    compute_breakeven_scenarios,
    estimate_maker_taker_costs,
    summarize_funding_window,
    walk_orderbook_vwap_usdt,
)


def test_summarize_funding_window_fixed_dynamic_and_negative_borrow() -> None:
    day_ms = 24 * 3600 * 1000
    ref_ts = 1_700_000_000_000 + 7 * day_ms

    # Build 7d of 8h settlements (21 points), with last 1d switching to 4h (extra points)
    points: list[FundingHistoryPoint] = []
    # First 6 days at 8h (18 points): +0.0002 except one negative point -0.0001
    for i in range(18):
        ts = ref_ts - 7 * day_ms + (i + 1) * 8 * 3600_000
        rate = Decimal("-0.0001") if i == 0 else Decimal("0.0002")
        points.append(FundingHistoryPoint("BTC-USDT-SWAP", rate, rate, ts))
    # Last 1 day at 4h (6 points): +0.0004 each -> 1d cumulative = 0.0024 (0.24%)
    last_day_start = points[-1].funding_ts_ms
    for j in range(6):
        ts = last_day_start + (j + 1) * 4 * 3600_000
        points.append(
            FundingHistoryPoint("BTC-USDT-SWAP", Decimal("0.0004"), Decimal("0.0004"), ts)
        )

    w1 = summarize_funding_window(
        points,
        window="1d",
        window_days=1,
        direction=ArbDirection.POSITIVE,
        borrow_apr_pct=Decimal("10"),
        default_interval_hours=Decimal("4"),
        ref_ts_ms=points[-1].funding_ts_ms,
    )
    assert w1.settlement_count == 7  # includes boundary point at exact -24h
    assert w1.favorable_count == 7
    assert w1.consistency_pct == Decimal("100")
    assert w1.daily_borrow_rate == Decimal("0")
    assert w1.daily_net_rate > Decimal("0.002")

    # Negative direction with borrow APR deduction
    neg_pts = [
        FundingHistoryPoint(
            "SOL-USDT-SWAP",
            Decimal("-0.0005"),
            Decimal("-0.0005"),
            ref_ts - (2 - i) * 8 * 3600_000,
        )
        for i in range(3)
    ]
    w_neg = summarize_funding_window(
        neg_pts,
        window="1d",
        window_days=1,
        direction=ArbDirection.NEGATIVE,
        borrow_apr_pct=Decimal("8.76"),
        default_interval_hours=Decimal("8"),
        ref_ts_ms=ref_ts,
    )
    assert w_neg.settlement_count == 3
    assert w_neg.directional_cumulative_rate == Decimal("0.0015")
    assert w_neg.favorable_count == 3
    # 8.76% / 365 = 0.024% daily = 0.00024
    assert w_neg.daily_borrow_rate == Decimal("0.00024")
    assert w_neg.daily_net_rate == Decimal("0.0015") - Decimal("0.00024")

    # Empty / newly listed symbol
    w_empty = summarize_funding_window(
        [],
        window="7d",
        window_days=7,
        direction=ArbDirection.POSITIVE,
        borrow_apr_pct=Decimal("0"),
        default_interval_hours=Decimal("8"),
        ref_ts_ms=ref_ts,
    )
    assert w_empty.settlement_count == 0
    assert w_empty.net_apr_pct == Decimal("0")


def test_walk_orderbook_vwap_usdt() -> None:
    levels = (
        PriceLevel(Decimal("100"), Decimal("2")),  # 200 USDT
        PriceLevel(Decimal("101"), Decimal("5")),  # 505 USDT
    )
    vwap_single, filled_u, filled_b, ok = walk_orderbook_vwap_usdt(levels, Decimal("100"))
    assert ok is True
    assert vwap_single == Decimal("100")
    assert filled_u == Decimal("100")
    assert filled_b == Decimal("1")

    vwap_multi, filled_u2, filled_b2, ok2 = walk_orderbook_vwap_usdt(levels, Decimal("402"))
    # 200 USDT @ 100 (2 base) + 202 USDT @ 101 (2 base) -> 402 / 4 = 100.5
    assert ok2 is True
    assert filled_u2 == Decimal("402")
    assert filled_b2 == Decimal("4")
    assert vwap_multi == Decimal("100.5")

    vwap_short, filled_u3, _, ok3 = walk_orderbook_vwap_usdt(levels, Decimal("1000"))
    assert ok3 is False
    assert filled_u3 == Decimal("705")
    assert vwap_short is not None


def test_estimate_maker_taker_costs_no_double_count_and_swap_only() -> None:
    spot_book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        bids=(PriceLevel(Decimal("99.95"), Decimal("20")),),
        asks=(PriceLevel(Decimal("100.05"), Decimal("20")),),
    )
    # Perp mid = 100.10 (+10 bps over spot mid 100.00), bid=100.08, ask=100.12
    perp_book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="BTC-USDT-SWAP",
        bids=(
            PriceLevel(Decimal("100.08"), Decimal("2")),   # 200.16 U
            PriceLevel(Decimal("100.06"), Decimal("20")),
        ),
        asks=(PriceLevel(Decimal("100.12"), Decimal("20")),),
    )

    est = estimate_maker_taker_costs(
        direction=ArbDirection.POSITIVE,
        maker_leg=LegType.SPOT,
        notional_usdt=Decimal("2000"),
        slice_usdt=Decimal("500"),
        spot_book=spot_book,
        perp_book=perp_book,
        fee_rates=DEFAULT_OKX_FEE_RATES,
    )
    assert est.has_spot_market is True
    assert est.open_fee_bps == Decimal("13")  # Spot maker 8 + Swap taker 5
    assert est.open_fee_usdt == Decimal("2.60")
    assert est.maker_quote_price == Decimal("99.95")  # Buy Spot passive bid
    assert est.taker_vwap_price is not None
    assert est.taker_vwap_price < Decimal("100.08")
    assert est.taker_half_spread_bps > Decimal("0")
    assert est.taker_depth_slippage_bps > Decimal("0")
    assert est.open_friction_cost_bps == est.open_fee_bps + est.open_taker_slippage_bps
    assert est.entry_basis_bps is not None
    # No double-counting: open_net_with_basis_bps = open_fee_bps - entry_basis_bps
    assert est.open_net_with_basis_bps == est.open_fee_bps - est.entry_basis_bps
    assert est.warning is None

    # Switch to Perp Maker -> uses Swap maker (2 bps) + Spot taker (10 bps) = 12 bps
    est_perp_maker = estimate_maker_taker_costs(
        direction=ArbDirection.POSITIVE,
        maker_leg=LegType.PERP,
        notional_usdt=Decimal("2000"),
        slice_usdt=Decimal("500"),
        spot_book=spot_book,
        perp_book=perp_book,
        fee_rates=DEFAULT_OKX_FEE_RATES,
    )
    assert est_perp_maker.maker_fee_bps == Decimal("2")
    assert est_perp_maker.taker_fee_bps == Decimal("10")
    assert est_perp_maker.open_fee_bps == Decimal("12")

    # Swap-only symbol (no spot book)
    est_swap_only = estimate_maker_taker_costs(
        direction=ArbDirection.POSITIVE,
        maker_leg=LegType.SPOT,
        notional_usdt=Decimal("2000"),
        slice_usdt=Decimal("500"),
        spot_book=None,
        perp_book=perp_book,
        fee_rates=DEFAULT_OKX_FEE_RATES,
    )
    assert est_swap_only.has_spot_market is False
    assert est_swap_only.entry_basis_bps is None
    assert est_swap_only.open_net_with_basis_bps is None
    assert est_swap_only.open_friction_cost_bps > est_swap_only.open_fee_bps
    assert est_swap_only.warning is not None


def test_compute_breakeven_scenarios_including_instant_basis_and_unprofitable() -> None:
    spot_book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="ETH-USDT",
        bids=(PriceLevel(Decimal("100.00"), Decimal("50")),),
        asks=(PriceLevel(Decimal("100.02"), Decimal("50")),),
    )
    # Huge contango: Perp bid 100.30 (+30 bps over spot bid 100.00) -> exceeds 13 bps open fee!
    perp_book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="ETH-USDT-SWAP",
        bids=(PriceLevel(Decimal("100.30"), Decimal("50")),),
        asks=(PriceLevel(Decimal("100.32"), Decimal("50")),),
    )
    est = estimate_maker_taker_costs(
        direction=ArbDirection.POSITIVE,
        maker_leg=LegType.SPOT,
        notional_usdt=Decimal("2000"),
        slice_usdt=Decimal("500"),
        spot_book=spot_book,
        perp_book=perp_book,
        fee_rates=DEFAULT_OKX_FEE_RATES,
    )
    assert est.open_net_with_basis_bps is not None
    assert est.open_net_with_basis_bps < Decimal("0")

    ref_ts = 1_700_000_000_000
    w_neg_yield = summarize_funding_window(
        [FundingHistoryPoint("ETH-USDT-SWAP", Decimal("-0.0002"), Decimal("-0.0002"), ref_ts)],
        window="1d",
        window_days=1,
        direction=ArbDirection.POSITIVE,
        borrow_apr_pct=Decimal("0"),
        default_interval_hours=Decimal("8"),
        ref_ts_ms=ref_ts,
    )
    scenarios = compute_breakeven_scenarios(
        current_funding_rate=Decimal("0.0005"),  # 15 bps/day at 8h
        interval_hours=Decimal("8"),
        direction=ArbDirection.POSITIVE,
        borrow_apr_pct=Decimal("0"),
        windows=[w_neg_yield],
        cost_estimate=est,
    )
    cur = scenarios[0]
    assert cur.basis == "current"
    assert cur.open_with_basis_breakeven_days == Decimal("0")
    assert cur.open_breakeven_days is not None and cur.open_breakeven_days > Decimal("0")
    assert cur.round_trip_breakeven_days is not None and cur.round_trip_breakeven_days > cur.open_breakeven_days

    hist_neg = scenarios[1]
    assert hist_neg.basis == "1d"
    assert hist_neg.open_breakeven_days is None
    assert hist_neg.round_trip_breakeven_days is None


def test_parse_okx_trade_fee_rates_and_paginated_funding_history() -> None:
    parsed_fees = parse_okx_trade_fee_rates(
        {"maker": "-0.0006", "taker": "-0.0008"},
        {"makerU": "0.00005", "takerU": "-0.0003"},  # maker rebate -0.5 bps, taker 3 bps
    )
    assert parsed_fees.source == "account"
    assert parsed_fees.spot_maker_bps == Decimal("6")
    assert parsed_fees.spot_taker_bps == Decimal("8")
    assert parsed_fees.swap_maker_bps == Decimal("-0.5")
    assert parsed_fees.swap_taker_bps == Decimal("3")

    # Test 2-page pagination (>100 hourly points)
    newest_ts = 1_700_000_000_000 + 168 * 3600_000
    all_rows = [
        {
            "instId": "MEME-USDT-SWAP",
            "fundingRate": "-0.0005",
            "realizedRate": "-0.0005",
            "fundingTime": str(newest_ts - i * 3600_000),
        }
        for i in range(168)
    ]
    calls: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = dict(request.url.params)
        if path == "/api/v5/public/funding-rate-history":
            calls.append(q)
            after = int(q["after"]) if "after" in q else None
            filtered = [r for r in all_rows if after is None or int(r["fundingTime"]) < after]
            limit = int(q.get("limit", "100"))
            return httpx.Response(200, json={"code": "0", "data": filtered[:limit]})
        if path == "/api/v5/account/trade-fee":
            if q.get("instType") == "SPOT":
                return httpx.Response(200, json={"code": "0", "data": [{"maker": "-0.0007", "taker": "-0.0009"}]})
            return httpx.Response(200, json={"code": "0", "data": [{"makerU": "-0.00015", "takerU": "-0.0004"}]})
        raise AssertionError(f"Unexpected: {request.url}")

    async def _run() -> None:
        gw = OkxExchangeGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("k", "s", "p", simulated=True),
            AsyncEventBus(),
            http_transport=OkxMockTransport(handler),
        )
        await gw.connect()
        try:
            pts = await gw.get_funding_rate_history(
                "MEME-USDT-SWAP",
                since_ts_ms=newest_ts - 167 * 3600_000,
                limit_per_page=100,
                max_pages=3,
            )
            assert len(calls) == 2
            assert len(pts) == 168
            assert pts[0].funding_ts_ms < pts[-1].funding_ts_ms

            fees = await gw.get_account_trade_fee_rates()
            assert fees == AccountFeeRates(
                spot_maker_bps=Decimal("7"),
                spot_taker_bps=Decimal("9"),
                swap_maker_bps=Decimal("1.5"),
                swap_taker_bps=Decimal("4"),
                source="account",
                ts_ms=fees.ts_ms,
            )
        finally:
            await gw.close()

    asyncio.run(_run())
