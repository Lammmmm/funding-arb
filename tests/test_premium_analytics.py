"""Unit tests for perpetual-vs-spot premium analytics and OKX market ticker/candle helpers."""

import asyncio
from decimal import Decimal
import httpx
from okx_test_transport import OkxMockTransport
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import InstrumentType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import CandleBar, PremiumPoint
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.mapper import parse_okx_candles, parse_okx_ticker
from funding_arb.strategy.premium import (
    build_aligned_premium_points,
    compute_premium_rate,
    compute_series_stats,
    fetch_okx_premium_history,
    summarize_7d_premium,
)


def test_compute_premium_rate_exact_decimal() -> None:
    assert compute_premium_rate(Decimal("60000"), Decimal("60060")) == Decimal("0.001")
    assert compute_premium_rate(Decimal("150"), Decimal("149.85")) == Decimal("-0.001")
    assert compute_premium_rate(Decimal("100"), Decimal("100")) == Decimal("0")
    assert compute_premium_rate(None, Decimal("100")) is None
    assert compute_premium_rate(Decimal("0"), Decimal("100")) is None
    assert compute_premium_rate(Decimal("100"), Decimal("0")) is None


def test_parse_candles_and_align_by_timestamp() -> None:
    # Unsorted, contains one malformed row and one non-overlapping timestamp
    spot_bars = parse_okx_candles(
        [
            ["1700007200000", "100", "101", "99", "100", "10", "1000", "1000", "0"],
            ["bad-row"],
            ["1700003600000", "100", "102", "98", "100", "10", "1000", "1000", "1"],
            ["1700000000000", "100", "101", "99", "100", "10", "1000", "1000", "1"],
        ]
    )
    perp_bars = parse_okx_candles(
        [
            ["1700007200000", "100", "101", "99", "100.20", "10", "1000", "1000", "0"],
            ["1700010800000", "100", "101", "99", "100.50", "10", "1000", "1000", "1"],
            ["1700000000000", "100", "101", "99", "99.90", "10", "1000", "1000", "1"],
        ]
    )
    assert [b.ts_ms for b in spot_bars] == [1700000000000, 1700003600000, 1700007200000]
    assert spot_bars[-1].confirmed is False

    points = build_aligned_premium_points(spot_bars, perp_bars)
    assert len(points) == 2
    assert points[0].ts_ms == 1700000000000
    assert points[0].premium_rate == Decimal("-0.001")
    assert points[0].premium_pct == Decimal("-0.1")
    assert points[0].premium_bps == Decimal("-10")
    assert points[1].ts_ms == 1700007200000
    assert points[1].premium_rate == Decimal("0.002")


def test_compute_series_stats_odd_even_and_percentiles() -> None:
    odd_pts = tuple(
        PremiumPoint(
            ts_ms=1700000000000 + i * 3600_000,
            spot_price=Decimal("100"),
            perp_price=Decimal("100") * (Decimal("1") + r),
            premium_rate=r,
        )
        for i, r in enumerate([Decimal("0.001"), Decimal("0.003"), Decimal("0.002")])
    )
    avg_o, med_o, min_o, max_o, pct_mid = compute_series_stats(odd_pts, Decimal("0.002"))
    assert avg_o == Decimal("0.002")
    assert med_o == Decimal("0.002")
    assert min_o == Decimal("0.001")
    assert max_o == Decimal("0.003")
    assert pct_mid == Decimal("50.0")

    _, _, _, _, pct_min = compute_series_stats(odd_pts, Decimal("0.001"))
    _, _, _, _, pct_max = compute_series_stats(odd_pts, Decimal("0.003"))
    assert pct_min == Decimal("0")
    assert pct_max == Decimal("100")

    even_pts = odd_pts + (
        PremiumPoint(
            ts_ms=1700010800000,
            spot_price=Decimal("100"),
            perp_price=Decimal("100.4"),
            premium_rate=Decimal("0.004"),
        ),
    )
    avg_e, med_e, _, _, _ = compute_series_stats(even_pts, Decimal("0.0025"))
    assert avg_e == Decimal("0.0025")
    assert med_e == Decimal("0.0025")


def test_summarize_7d_premium_splits_24h_vs_7d() -> None:
    base_ts = 1700000000000
    # 48 hourly bars: first 24h at +0.001, last 24h (and latest) at +0.003
    pts: list[PremiumPoint] = []
    for h in range(48):
        rate = Decimal("0.001") if h < 23 else Decimal("0.003")
        pts.append(
            PremiumPoint(
                ts_ms=base_ts + h * 3600_000,
                spot_price=Decimal("100"),
                perp_price=Decimal("100") * (Decimal("1") + rate),
                premium_rate=rate,
            )
        )

    stats = summarize_7d_premium(
        tuple(pts),
        spot_price=Decimal("100"),
        perp_price=Decimal("100.3"),
    )
    assert stats.current_premium_pct == Decimal("0.3")
    assert stats.avg_24h_pct == Decimal("0.3")
    assert stats.min_7d_pct == Decimal("0.1")
    assert stats.max_7d_pct == Decimal("0.3")
    assert stats.sample_count_7d == 48


def test_parse_okx_ticker_spot_vs_swap_and_ref_price() -> None:
    spot_snap = parse_okx_ticker(
        {
            "instType": "SPOT",
            "instId": "BTC-USDT",
            "last": "60000",
            "bidPx": "59999",
            "askPx": "60001",
            "volCcy24h": "150000000",
            "ts": "1700000000000",
        }
    )
    assert spot_snap is not None
    assert spot_snap.ref_price == Decimal("60000")
    assert spot_snap.volume_24h_usdt == Decimal("150000000")

    swap_snap = parse_okx_ticker(
        {
            "instType": "SWAP",
            "instId": "BTC-USDT-SWAP",
            "last": "60060",
            "bidPx": "",
            "askPx": "",
            "volCcy24h": "2000",
            "ts": "1700000000000",
        }
    )
    assert swap_snap is not None
    assert swap_snap.ref_price == Decimal("60060")
    assert swap_snap.volume_24h_usdt == Decimal("120120000")


def test_gateway_tickers_candles_and_fetch_history() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert "x-simulated-trading" not in request.headers
        assert "OK-ACCESS-KEY" not in request.headers
        path = request.url.path
        q = request.url.params

        if path == "/api/v5/market/tickers" and q.get("instType") == "SPOT":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instType": "SPOT",
                            "instId": "BTC-USDT",
                            "last": "60000",
                            "bidPx": "59999",
                            "askPx": "60001",
                            "volCcy24h": "50000000",
                            "ts": "1700000000000",
                        }
                    ],
                },
            )
        if path == "/api/v5/market/ticker":
            if q.get("instId") == "BTC-USDT":
                return httpx.Response(
                    200,
                    json={
                        "code": "0",
                        "data": [
                            {
                                "instType": "SPOT",
                                "instId": "BTC-USDT",
                                "last": "60000",
                                "bidPx": "59999",
                                "askPx": "60001",
                                "ts": "1700000000000",
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instType": "SWAP",
                            "instId": "BTC-USDT-SWAP",
                            "last": "60060",
                            "bidPx": "60059",
                            "askPx": "60061",
                            "ts": "1700000000000",
                        }
                    ],
                },
            )
        if path == "/api/v5/market/candles":
            inst = q.get("instId")
            assert q.get("bar") == "15m"
            assert q.get("limit") == "96"
            px = "60000" if inst == "BTC-USDT" else "60030"
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        ["1700000900000", px, px, px, px, "10", "10", "10", "1"],
                        ["1700000000000", px, px, px, px, "10", "10", "10", "1"],
                    ],
                },
            )
        raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    async def _run() -> None:
        gw = OkxExchangeGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("", "", simulated=False),
            AsyncEventBus(),
            http_transport=OkxMockTransport(handler),
        )
        await gw.connect()
        try:
            spot_tickers = await gw.get_tickers(InstrumentType.SPOT)
            assert spot_tickers["BTC-USDT"].ref_price == Decimal("60000")
            series = await fetch_okx_premium_history(
                gw,
                spot_symbol="BTC-USDT",
                perp_symbol="BTC-USDT-SWAP",
                window="24h",
            )
            assert series.window == "24h"
            assert series.bar == "15m"
            assert len(series.points) == 2
            assert series.current_premium_rate == Decimal("0.001")
            assert series.avg_rate == Decimal("0.0005")
        finally:
            await gw.close()

    asyncio.run(_run())


def test_fetch_okx_premium_history_rejects_invalid_window() -> None:
    async def _run() -> None:
        gw = OkxExchangeGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("", "", simulated=False),
            AsyncEventBus(),
        )
        with pytest.raises(ValueError, match="Unsupported premium window"):
            await fetch_okx_premium_history(
                gw, spot_symbol="BTC-USDT", perp_symbol="BTC-USDT-SWAP", window="99d"
            )

    asyncio.run(_run())
