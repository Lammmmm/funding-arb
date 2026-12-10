"""Integration tests for Binance funding scanner, FastAPI dashboard server, and CLI."""

import asyncio
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
from okx_test_transport import OkxMockTransport
from click.testing import CliRunner
from fastapi.testclient import TestClient

from funding_arb.cli import main as cli_main
from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import AccountMode, ArbDirection, Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import now_ms
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.server.app import create_app
from funding_arb.strategy.scanner import scan_funding_opportunities


def _recent_klines(base_px: Decimal, prem_offset_pct: Decimal, count: int = 180) -> list[list[Any]]:
    hour_ms = 3600 * 1000
    cur = (now_ms() // hour_ms) * hour_ms
    start = cur - count * hour_ms
    rows: list[list[Any]] = []
    px = base_px * (Decimal("1") + prem_offset_pct / Decimal("100"))
    for i in range(count):
        t_open = start + i * hour_ms
        t_close = t_open + hour_ms - 1
        rows.append([t_open, str(px), str(px), str(px), str(px), "100", t_close])
    return rows


def _recent_funding_history(count: int = 24) -> list[dict[str, Any]]:
    cur = now_ms()
    step = 8 * 3600 * 1000
    start = cur - count * step
    rows: list[dict[str, Any]] = []
    for i in range(count):
        ts = start + i * step
        rate = "0.00030" if i % 2 == 0 else "0.00020"
        rows.append({"symbol": "BTCUSDT", "fundingTime": ts, "fundingRate": rate})
    return rows


def _mock_binance_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    qs = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
    sym = qs.get("symbol", "").upper()
    cur = now_ms()
    next_funding = cur + 3 * 3600 * 1000

    if path == "/fapi/v1/exchangeInfo":
        return httpx.Response(
            200,
            json={
                "symbols": [
                    {
                        "symbol": "BTCUSDT",
                        "baseAsset": "BTC",
                        "quoteAsset": "USDT",
                        "contractType": "PERPETUAL",
                        "status": "TRADING",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5"},
                        ],
                    },
                    {
                        "symbol": "ETHUSDT",
                        "baseAsset": "ETH",
                        "quoteAsset": "USDT",
                        "contractType": "PERPETUAL",
                        "status": "TRADING",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5"},
                        ],
                    },
                    {
                        "symbol": "1000PEPEUSDT",
                        "baseAsset": "1000PEPE",
                        "quoteAsset": "USDT",
                        "contractType": "PERPETUAL",
                        "status": "TRADING",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.000001"},
                            {"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5"},
                        ],
                    },
                ]
            },
        )

    if path == "/api/v3/exchangeInfo":
        all_spots = [
            {
                "symbol": "BTCUSDT",
                "baseAsset": "BTC",
                "quoteAsset": "USDT",
                "status": "TRADING",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.00001", "minQty": "0.00001"},
                    {"filterType": "NOTIONAL", "minNotional": "5"},
                ],
            },
            {
                "symbol": "ETHUSDT",
                "baseAsset": "ETH",
                "quoteAsset": "USDT",
                "status": "TRADING",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.0001", "minQty": "0.0001"},
                    {"filterType": "NOTIONAL", "minNotional": "5"},
                ],
            },
        ]
        matched = [s for s in all_spots if not sym or s["symbol"] == sym]
        return httpx.Response(200, json={"symbols": matched})

    if path == "/fapi/v1/fundingInfo":
        return httpx.Response(
            200,
            json=[
                {"symbol": "BTCUSDT", "fundingIntervalHours": 8},
                {"symbol": "ETHUSDT", "fundingIntervalHours": 8},
                {"symbol": "1000PEPEUSDT", "fundingIntervalHours": 4},
            ],
        )

    if path == "/fapi/v1/premiumIndex":
        all_rows = [
            {
                "symbol": "BTCUSDT",
                "markPrice": "60060.0",
                "indexPrice": "60000.0",
                "lastFundingRate": "0.00025",
                "nextFundingTime": next_funding,
                "time": cur,
            },
            {
                "symbol": "ETHUSDT",
                "markPrice": "3006.00",
                "indexPrice": "3000.00",
                "lastFundingRate": "0.00040",
                "nextFundingTime": next_funding,
                "time": cur,
            },
            {
                "symbol": "1000PEPEUSDT",
                "markPrice": "0.012000",
                "indexPrice": "0.011990",
                "lastFundingRate": "0.00030",
                "nextFundingTime": next_funding,
                "time": cur,
            },
        ]
        if sym:
            row = next((r for r in all_rows if r["symbol"] == sym), all_rows[0])
            return httpx.Response(200, json=row)
        return httpx.Response(200, json=all_rows)

    if path == "/fapi/v1/ticker/bookTicker":
        rows = [
            {"symbol": "BTCUSDT", "bidPrice": "60059.0", "askPrice": "60061.0", "time": cur},
            {"symbol": "ETHUSDT", "bidPrice": "3005.50", "askPrice": "3006.50", "time": cur},
            {"symbol": "1000PEPEUSDT", "bidPrice": "0.011995", "askPrice": "0.012005", "time": cur},
        ]
        if sym:
            return httpx.Response(200, json=next(r for r in rows if r["symbol"] == sym))
        return httpx.Response(200, json=rows)

    if path == "/fapi/v1/ticker/24hr":
        return httpx.Response(
            200,
            json=[
                {"symbol": "BTCUSDT", "lastPrice": "60060.0", "quoteVolume": "900000000", "closeTime": cur},
                {"symbol": "ETHUSDT", "lastPrice": "3006.0", "quoteVolume": "500000000", "closeTime": cur},
                {"symbol": "1000PEPEUSDT", "lastPrice": "0.0120", "quoteVolume": "120000000", "closeTime": cur},
            ],
        )

    if path == "/api/v3/ticker/bookTicker":
        # Intentionally exclude 1000PEPEUSDT so scanner skips spot lookup instead of 1000x mismatch
        rows = [
            {"symbol": "BTCUSDT", "bidPrice": "59999.00", "askPrice": "60001.00"},
            {"symbol": "ETHUSDT", "bidPrice": "2999.50", "askPrice": "3000.50"},
        ]
        if sym:
            found = [r for r in rows if r["symbol"] == sym]
            return httpx.Response(200, json=found[0] if found else {})
        return httpx.Response(200, json=rows)

    if path == "/api/v3/klines":
        base = Decimal("3000") if sym == "ETHUSDT" else Decimal("60000")
        return httpx.Response(200, json=_recent_klines(base, Decimal("0")))

    if path == "/fapi/v1/klines":
        if sym == "ETHUSDT":
            return httpx.Response(200, json=_recent_klines(Decimal("3000"), Decimal("0.20")))
        return httpx.Response(200, json=_recent_klines(Decimal("60000"), Decimal("0.10")))

    if path == "/api/v3/depth":
        return httpx.Response(
            200,
            json={
                "lastUpdateId": 10,
                "bids": [["59999.50", "2.0"]],
                "asks": [["60000.50", "2.0"]],
            },
        )

    if path == "/fapi/v1/depth":
        return httpx.Response(
            200,
            json={
                "lastUpdateId": 11,
                "E": cur,
                "bids": [["60059.5", "3.0"]],
                "asks": [["60060.5", "3.0"]],
            },
        )

    if path == "/fapi/v1/fundingRate":
        return httpx.Response(200, json=_recent_funding_history())

    if path == "/papi/v1/account":
        return httpx.Response(
            200,
            json={
                "uniMMR": "6.50",
                "accountEquity": "25000.00",
                "totalAvailableBalance": "19000.00",
                "accountMaintMargin": "500.00",
                "accountStatus": "NORMAL",
                "updateTime": cur,
            },
        )

    if path == "/papi/v1/balance":
        return httpx.Response(
            200,
            json=[
                {
                    "asset": "BTC",
                    "crossMarginAsset": "0.1000",
                    "crossMarginBorrowed": "0",
                    "crossMarginInterest": "0",
                    "umWalletBalance": "0",
                    "totalWalletBalance": "0.1000",
                    "updateTime": cur,
                },
                {
                    "asset": "USDT",
                    "crossMarginAsset": "10000",
                    "crossMarginBorrowed": "0",
                    "crossMarginInterest": "0",
                    "umWalletBalance": "5000",
                    "totalWalletBalance": "15000",
                    "updateTime": cur,
                },
            ],
        )

    if path == "/papi/v1/um/positionRisk":
        return httpx.Response(
            200,
            json=[
                {
                    "symbol": "BTCUSDT",
                    "positionAmt": "-0.100",
                    "entryPrice": "59500.0",
                    "markPrice": "60060.0",
                    "unRealizedProfit": "-56.00",
                    "leverage": "3",
                    "marginType": "cross",
                    "positionSide": "BOTH",
                    "updateTime": cur,
                }
            ],
        )

    if path == "/sapi/v1/margin/next-hourly-interest-rate":
        return httpx.Response(200, json=[])

    if path in {"/sapi/v1/asset/tradeFee", "/papi/v1/um/commissionRate"}:
        return httpx.Response(401, json={"code": -2015, "msg": "Invalid API-key"})

    raise AssertionError(f"Unhandled mock endpoint: {request.method} {request.url}")


def test_binance_scanner_pairs_same_symbol_and_ignores_1000x_spot_mismatch() -> None:
    async def _run() -> None:
        transport = httpx.MockTransport(_mock_binance_handler)
        gw = BinanceExchangeGateway(
            ExchangeConfig(venue=VenueId.BINANCE, account_mode=AccountMode.PORTFOLIO_MARGIN),
            ExchangeCredentials("", "", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        await gw.connect()
        try:
            items = await scan_funding_opportunities(
                gw,
                venue=VenueId.BINANCE,
                min_volume_24h_usdt=Decimal("5000000"),
                direction_filter="positive",
                top_n=10,
                round_trip_fee_bps=Decimal("12"),
                holding_days_assumption=Decimal("7"),
            )
        finally:
            await gw.close()

        by_sym = {item.symbol: item for item in items}
        assert set(by_sym.keys()) == {"ETHUSDT", "1000PEPEUSDT", "BTCUSDT"}

        btc = by_sym["BTCUSDT"]
        assert btc.base_ccy == "BTC"
        assert btc.score.recommended_direction == ArbDirection.POSITIVE
        assert btc.premium is not None
        assert btc.premium.current_premium_pct == Decimal("0.1")
        assert btc.premium.avg_7d_pct == Decimal("0.1")

        # 1000PEPEUSDT has no `1000PEPEUSDT` spot market -> must leave spot/perp premium None (never 1000x)
        pepe = by_sym["1000PEPEUSDT"]
        assert pepe.base_ccy == "1000PEPE"
        assert pepe.premium is not None
        assert pepe.premium.current_premium_pct is None
        assert pepe.premium.avg_7d_pct is None

    asyncio.run(_run())


def test_binance_fastapi_app_endpoints_and_preview_validation(tmp_path: Path) -> None:
    transport = httpx.MockTransport(_mock_binance_handler)

    def _gw_factory(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> BinanceExchangeGateway:
        return BinanceExchangeGateway(cfg, creds, bus, http_transport=transport)

    app = create_app(
        venue=VenueId.BINANCE,
        account_mode=AccountMode.PORTFOLIO_MARGIN,
        db_path=tmp_path / "binance_test.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("bn_k", "bn_s", simulated=True),
        gateway_factory=_gw_factory,
        portfolio_gateway_factory=_gw_factory,
        dashboard_token="",
    )

    with TestClient(app) as client:
        # 1. Status identifies venue=binance & account health
        st_resp = client.get("/api/status")
        assert st_resp.status_code == 200, st_resp.text
        st = st_resp.json()
        assert st["venue"] == "binance"
        assert st["env"] == "demo"
        assert st["simulated"] is True
        assert Decimal(st["account_health"]["total_equity_usd"]) == Decimal("25000.00")

        # 2. Portfolio pairs same-symbol BTCUSDT Spot + UM Perp
        pf_resp = client.get("/api/portfolio?refresh=true")
        assert pf_resp.status_code == 200, pf_resp.text
        pf = pf_resp.json()
        assert len(pf["pairs"]) == 1
        btc_pair = pf["pairs"][0]
        assert btc_pair["spot_symbol"] == "BTCUSDT"
        assert btc_pair["perp_symbol"] == "BTCUSDT"
        assert Decimal(btc_pair["net_delta_base"]) == Decimal("0")
        assert Decimal(btc_pair["premium_pct"]) == Decimal("0.1000")

        # 3. Scanner endpoint returns Binance contracts
        sc_resp = client.get("/api/scan?top=5&min_volume=5000000")
        assert sc_resp.status_code == 200, sc_resp.text
        sc = sc_resp.json()
        assert any(row["perp_symbol"] == "BTCUSDT" and row["spot_symbol"] == "BTCUSDT" for row in sc)

        # 4. Historical premium routes Spot vs Perp properly despite identical BTCUSDT symbol
        pm_resp = client.get(
            "/api/premium/history?spot_symbol=BTCUSDT&perp_symbol=BTCUSDT&window=7d"
        )
        assert pm_resp.status_code == 200, pm_resp.text
        pm = pm_resp.json()
        assert pm["spot_symbol"] == "BTCUSDT"
        assert pm["perp_symbol"] == "BTCUSDT"
        assert Decimal(pm["avg_premium_pct"]) == Decimal("0.1000")
        assert pm["sample_count"] > 10

        # 5. Opportunity detail uses Binance default Lv0 fees (10/10 spot, 2/5 perp)
        dt_resp = client.get("/api/opportunity/detail?perp_symbol=BTCUSDT")
        assert dt_resp.status_code == 200, dt_resp.text
        dt = dt_resp.json()
        assert dt["has_spot_market"] is True
        assert dt["spot_symbol"] == "BTCUSDT"
        assert dt["fee_source"] == "binance_default_lv0"
        assert dt["fee_rates_spot_maker_bps"] == "10"
        assert dt["fee_rates_swap_taker_bps"] == "5"
        assert [w["window"] for w in dt["windows"]] == ["1d", "3d", "7d"]
        assert Decimal(dt["cost_estimate"]["open_fee_bps"]) == Decimal("15")

        # 6. Task preview accepts Binance same-symbol pair & rejects OKX-formatted symbol
        prev_resp = client.post(
            "/api/tasks/preview",
            json={
                "spot_symbol": "BTCUSDT",
                "perp_symbol": "BTCUSDT",
                "direction": "positive",
                "action": "open",
                "maker_leg": "spot",
                "target_notional_usdt": "2000",
                "exchange": {"account_mode": "classic_split", "leverage": 3},
            },
        )
        assert prev_resp.status_code == 200, prev_resp.text
        prev = prev_resp.json()
        assert prev["maker_leg"]["symbol"] == "BTCUSDT"
        assert prev["taker_leg"]["symbol"] == "BTCUSDT"

        bad_resp = client.post(
            "/api/tasks/preview",
            json={
                "spot_symbol": "BTC-USDT",
                "perp_symbol": "BTC-USDT-SWAP",
                "direction": "positive",
                "action": "open",
                "maker_leg": "spot",
                "target_notional_usdt": "2000",
            },
        )
        assert bad_resp.status_code == 400


def test_cli_binance_preview_and_scan(monkeypatch: Any) -> None:
    import funding_arb.cli as cli_mod

    runner = CliRunner()
    example_cfg = Path(__file__).resolve().parent.parent / "configs" / "binance_arb.example.yaml"
    res_prev = runner.invoke(cli_main, ["preview", "-c", str(example_cfg)])
    assert res_prev.exit_code == 0, res_prev.output
    assert "ETHUSDT" in res_prev.output

    transport = httpx.MockTransport(_mock_binance_handler)

    def _fake_create_gw(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> BinanceExchangeGateway:
        assert cfg.venue == VenueId.BINANCE
        return BinanceExchangeGateway(cfg, creds, bus, http_transport=transport)

    monkeypatch.setattr(cli_mod, "create_gateway", _fake_create_gw)
    res_scan = runner.invoke(
        cli_main,
        ["scan", "--venue", "binance", "--top", "5", "--min-volume", "5000000"],
    )
    assert res_scan.exit_code == 0, res_scan.output
    assert "BTCUSDT" in res_scan.output
    assert "ETHUSDT" in res_scan.output


def _mock_okx_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    q = request.url.params
    cur = now_ms()
    next_funding = cur + 4 * 3600 * 1000
    if path == "/api/v5/public/instruments" and q.get("instType") == "MARGIN":
        return httpx.Response(200, json={"code": "0", "data": [
            {"instId": "BTC-USDT", "baseCcy": "BTC", "quoteCcy": "USDT", "state": "live"}
        ]})
    if path == "/api/v5/account/max-loan":
        return httpx.Response(200, json={"code": "0", "data": [
            {"instId": pair, "side": "sell", "maxLoan": "10"}
            for pair in q.get("instId", "").split(",") if pair
        ]})

    if path == "/api/v5/public/instruments" and q.get("instType") == "SWAP":
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {
                        "instId": "BTC-USDT-SWAP",
                        "ctValCcy": "BTC",
                        "settleCcy": "USDT",
                        "state": "live",
                    }
                ],
            },
        )
    if path == "/api/v5/market/tickers" and q.get("instType") == "SWAP":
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
                        "volCcy24h": "2500",
                    }
                ],
            },
        )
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
                        "volCcy24h": "120000000",
                    }
                ],
            },
        )
    if path == "/api/v5/public/funding-rate":
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {
                        "instId": "BTC-USDT-SWAP",
                        "fundingRate": "0.0002",
                        "nextFundingRate": "0.00022",
                        "fundingTime": str(cur),
                        "nextFundingTime": str(next_funding),
                    }
                ],
            },
        )
    if path == "/api/v5/market/candles":
        hour_ms = 3600 * 1000
        snapped = (cur // hour_ms) * hour_ms
        inst_id = q.get("instId")
        px = "60060" if inst_id == "BTC-USDT-SWAP" else "60000"
        rows = [
            [str(snapped - (48 - i) * hour_ms), px, px, px, px, "10", "10", "10", "1"]
            for i in range(48)
        ]
        return httpx.Response(200, json={"code": "0", "data": rows})
    if path == "/api/v5/public/interest-rate-loan-quota":
        return httpx.Response(200, json={"code": "0", "data": [{"basic": []}]})
    return httpx.Response(200, json={"code": "0", "data": []})


def test_unified_multi_venue_app_switches_okx_and_binance_in_isolation(
    tmp_path: Path,
) -> None:
    okx_transport = OkxMockTransport(_mock_okx_handler)
    bn_transport = httpx.MockTransport(_mock_binance_handler)

    def _dual_gw_factory(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> BaseExchangeGateway:
        if cfg.venue == VenueId.OKX:
            return OkxExchangeGateway(cfg, creds, bus, http_transport=okx_transport)
        if cfg.venue == VenueId.BINANCE:
            return BinanceExchangeGateway(cfg, creds, bus, http_transport=bn_transport)
        raise AssertionError(f"Unexpected venue: {cfg.venue}")

    app = create_app(
        venues=[VenueId.OKX, VenueId.BINANCE],
        db_path=tmp_path / "okx_unified.sqlite3",
        binance_db_path=tmp_path / "bn_unified.sqlite3",
        server_envs={VenueId.OKX: Environment.LIVE, VenueId.BINANCE: Environment.DEMO},
        credentials_providers={
            VenueId.OKX: lambda: ExchangeCredentials("okx_k", "okx_s", "okx_p", simulated=False),
            VenueId.BINANCE: lambda: ExchangeCredentials("bn_k", "bn_s", simulated=True),
        },
        gateway_factory=_dual_gw_factory,
        portfolio_gateway_factory=_dual_gw_factory,
        dashboard_token="",
    )

    with TestClient(app) as client:
        # 1. HTML includes topbar venue switcher
        html_resp = client.get("/")
        assert html_resp.status_code == 200
        assert 'id="venue-switcher"' in html_resp.text

        # 2. Status defaults to OKX (LIVE) & switches cleanly to Binance (DEMO)
        st_default = client.get("/api/status").json()
        assert st_default["venue"] == "okx"
        assert st_default["env"] == "live"
        assert st_default["simulated"] is False
        assert st_default["available_venues"] == ["okx", "binance"]

        st_bn = client.get("/api/status?venue=binance").json()
        assert st_bn["venue"] == "binance"
        assert st_bn["env"] == "demo"
        assert st_bn["simulated"] is True
        assert st_bn["available_venues"] == ["okx", "binance"]

        bad_venue = client.get("/api/status?venue=bybit")
        assert bad_venue.status_code == 400

        # 3. Scan routes per-venue cleanly without mixing symbols
        okx_scan = client.get("/api/scan?venue=okx&top=5&min_volume=5000000")
        assert okx_scan.status_code == 200, okx_scan.text
        assert [r["perp_symbol"] for r in okx_scan.json()] == ["BTC-USDT-SWAP"]

        bn_scan = client.get("/api/scan?venue=binance&top=5&min_volume=5000000")
        assert bn_scan.status_code == 200, bn_scan.text
        bn_syms = [r["perp_symbol"] for r in bn_scan.json()]
        assert "BTCUSDT" in bn_syms and "BTC-USDT-SWAP" not in bn_syms

        # 4. Preview enforces strict intra-venue symbol rules per selected runtime
        okx_ok = client.post(
            "/api/tasks/preview?venue=okx",
            json={
                "spot_symbol": "BTC-USDT",
                "perp_symbol": "BTC-USDT-SWAP",
                "direction": "positive",
                "action": "open",
                "maker_leg": "spot",
                "target_notional_usdt": "2000",
            },
        )
        assert okx_ok.status_code == 200, okx_ok.text
        assert okx_ok.json()["maker_leg"]["symbol"] == "BTC-USDT"

        okx_reject = client.post(
            "/api/tasks/preview?venue=okx",
            json={
                "spot_symbol": "BTCUSDT",
                "perp_symbol": "BTCUSDT",
                "direction": "positive",
                "action": "open",
                "maker_leg": "spot",
                "target_notional_usdt": "2000",
            },
        )
        assert okx_reject.status_code == 400

        bn_ok = client.post(
            "/api/tasks/preview?venue=binance",
            json={
                "spot_symbol": "BTCUSDT",
                "perp_symbol": "BTCUSDT",
                "direction": "positive",
                "action": "open",
                "maker_leg": "spot",
                "target_notional_usdt": "2000",
                "exchange": {"account_mode": "portfolio_margin", "leverage": 3},
            },
        )
        assert bn_ok.status_code == 200, bn_ok.text
        assert bn_ok.json()["maker_leg"]["symbol"] == "BTCUSDT"

        bn_reject = client.post(
            "/api/tasks/preview?venue=binance",
            json={
                "spot_symbol": "BTC-USDT",
                "perp_symbol": "BTC-USDT-SWAP",
                "direction": "positive",
                "action": "open",
                "maker_leg": "spot",
                "target_notional_usdt": "2000",
            },
        )
        assert bn_reject.status_code == 400

        # 5. Premium & detail route cleanly to Binance when ?venue=binance
        pm = client.get(
            "/api/premium/history?venue=binance&spot_symbol=BTCUSDT&perp_symbol=BTCUSDT&window=7d"
        )
        assert pm.status_code == 200, pm.text
        assert Decimal(pm.json()["avg_premium_pct"]) == Decimal("0.1000")

        dt = client.get("/api/opportunity/detail?venue=binance&perp_symbol=BTCUSDT")
        assert dt.status_code == 200, dt.text
        assert dt.json()["fee_source"] == "binance_default_lv0"

        # 6. WebSocket binds to requested venue stream
        with client.websocket_connect("/ws/dashboard?venue=okx") as ws_okx:
            snap_okx = ws_okx.receive_json()
            assert snap_okx["venue"] == "okx"
            assert snap_okx["env"] == "live"

        with client.websocket_connect("/ws/dashboard?venue=binance") as ws_bn:
            snap_bn = ws_bn.receive_json()
            assert snap_bn["venue"] == "binance"
            assert snap_bn["env"] == "demo"

        # 7. Scan borrow filter params & validation
        scan_filtered = client.get(
            "/api/scan?venue=okx&only_borrowable=true&min_borrow_usdt=100&check_borrow=true"
        )
        assert scan_filtered.status_code == 200, scan_filtered.text
        assert "borrow_supported" in scan_filtered.json()[0]

        bad_min_borrow = client.get("/api/scan?venue=okx&min_borrow_usdt=-5")
        assert bad_min_borrow.status_code == 400


def test_binance_scan_borrow_quota_filtering_no_key_and_live_inventory() -> None:
    def _bn_borrow_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        cur = now_ms()
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {"symbol": "ETHUSDT", "baseAsset": "ETH", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "TRADING", "filters": []},
                        {"symbol": "LOWUSDT", "baseAsset": "LOW", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "TRADING", "filters": []},
                        {"symbol": "NOBORRUSDT", "baseAsset": "NOBORR", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "TRADING", "filters": []},
                        {"symbol": "FUTONLYUSDT", "baseAsset": "FUTONLY", "quoteAsset": "USDT", "contractType": "PERPETUAL", "status": "TRADING", "filters": []},
                    ]
                },
            )
        if path == "/api/v3/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {"symbol": "ETHUSDT", "baseAsset": "ETH", "quoteAsset": "USDT", "status": "TRADING", "isMarginTradingAllowed": True, "filters": []},
                        {"symbol": "LOWUSDT", "baseAsset": "LOW", "quoteAsset": "USDT", "status": "TRADING", "isMarginTradingAllowed": True, "filters": []},
                        {"symbol": "NOBORRUSDT", "baseAsset": "NOBORR", "quoteAsset": "USDT", "status": "TRADING", "isMarginTradingAllowed": True, "filters": []},
                        {"symbol": "FUTONLYUSDT", "baseAsset": "FUTONLY", "quoteAsset": "USDT", "status": "TRADING", "isMarginTradingAllowed": False, "filters": []},
                    ]
                },
            )
        if path == "/fapi/v1/fundingInfo":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "ETHUSDT", "lastFundingRate": "-0.0003", "nextFundingTime": cur + 3600000, "time": cur},
                    {"symbol": "LOWUSDT", "lastFundingRate": "-0.0006", "nextFundingTime": cur + 3600000, "time": cur},
                    {"symbol": "NOBORRUSDT", "lastFundingRate": "-0.0007", "nextFundingTime": cur + 3600000, "time": cur},
                    {"symbol": "FUTONLYUSDT", "lastFundingRate": "-0.0009", "nextFundingTime": cur + 3600000, "time": cur},
                ],
            )
        if path == "/fapi/v1/ticker/bookTicker":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "ETHUSDT", "bidPrice": "3000", "askPrice": "3001", "time": cur},
                    {"symbol": "LOWUSDT", "bidPrice": "10", "askPrice": "10", "time": cur},
                    {"symbol": "NOBORRUSDT", "bidPrice": "5", "askPrice": "5", "time": cur},
                    {"symbol": "FUTONLYUSDT", "bidPrice": "2", "askPrice": "2", "time": cur},
                ],
            )
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "ETHUSDT", "lastPrice": "3000", "quoteVolume": "10000000", "closeTime": cur},
                    {"symbol": "LOWUSDT", "lastPrice": "10", "quoteVolume": "10000000", "closeTime": cur},
                    {"symbol": "NOBORRUSDT", "lastPrice": "5", "quoteVolume": "10000000", "closeTime": cur},
                    {"symbol": "FUTONLYUSDT", "lastPrice": "2", "quoteVolume": "10000000", "closeTime": cur},
                ],
            )
        if path == "/api/v3/ticker/bookTicker":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "ETHUSDT", "bidPrice": "3000", "askPrice": "3000"},
                    {"symbol": "LOWUSDT", "bidPrice": "10", "askPrice": "10"},
                    {"symbol": "NOBORRUSDT", "bidPrice": "5", "askPrice": "5"},
                ],
            )
        if path == "/sapi/v1/margin/next-hourly-interest-rate":
            return httpx.Response(
                200,
                json=[
                    {"asset": "ETH", "nextHourlyInterestRate": "0.00001"},
                    {"asset": "LOW", "nextHourlyInterestRate": "0.00001"},
                    {"asset": "NOBORR", "nextHourlyInterestRate": "0.00001"},
                ],
            )
        if path == "/sapi/v1/margin/available-inventory":
            return httpx.Response(
                200,
                json={"assets": {"ETH": "10", "LOW": "0.5", "NOBORR": "1000"}, "updateTime": cur},
            )
        if path == "/sapi/v1/margin/allAssets":
            return httpx.Response(
                200,
                json=[
                    {"assetName": "ETH", "isBorrowable": True},
                    {"assetName": "LOW", "isBorrowable": True},
                    {"assetName": "NOBORR", "isBorrowable": False},
                ],
            )
        raise AssertionError(f"Unhandled Binance borrow mock: {path}")

    async def _run() -> None:
        transport = httpx.MockTransport(_bn_borrow_handler)
        pub_gw = BinanceExchangeGateway(
            ExchangeConfig(venue=VenueId.BINANCE),
            ExchangeCredentials("", "", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        auth_gw = BinanceExchangeGateway(
            ExchangeConfig(venue=VenueId.BINANCE),
            ExchangeCredentials("k", "s", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        await pub_gw.connect()
        await auth_gw.connect()
        try:
            # Without API key: non-margin FUTONLYUSDT excluded, margin-allowed coins kept
            no_key_items = await scan_funding_opportunities(
                pub_gw,
                venue=VenueId.BINANCE,
                min_volume_24h_usdt=Decimal("5000000"),
                direction_filter="negative",
                top_n=10,
                include_premium_history=False,
                only_borrowable=True,
                min_borrow_usdt=Decimal("100"),
                check_borrow_availability=True,
            )
            assert [i.symbol for i in no_key_items] == ["NOBORRUSDT", "LOWUSDT", "ETHUSDT"]
            assert all(i.borrow_quota_source == "margin_supported_no_key" for i in no_key_items)

            # With live SAPI credentials: FUTONLY (unsupported), NOBORR (isBorrowable=False),
            # LOW (0.5 * 10 = 5 U < 100 U) are filtered out; only ETH (10 * 3000 = 30000 U) remains.
            live_items = await scan_funding_opportunities(
                pub_gw,
                venue=VenueId.BINANCE,
                min_volume_24h_usdt=Decimal("5000000"),
                direction_filter="negative",
                top_n=10,
                include_premium_history=False,
                only_borrowable=True,
                min_borrow_usdt=Decimal("100"),
                check_borrow_availability=True,
                auth_gateway=auth_gw,
            )
            assert [i.symbol for i in live_items] == ["ETHUSDT"]
            assert live_items[0].borrow_quota_source == "platform_inventory"
            assert live_items[0].borrow_available_base == Decimal("10")
            assert live_items[0].borrow_available_usdt == Decimal("30000")
        finally:
            await auth_gw.close()
            await pub_gw.close()

    asyncio.run(_run())
