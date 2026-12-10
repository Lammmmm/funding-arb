"""Unit tests for WP-06: OKX funding rate scanner & `funding-arb scan` CLI command."""

import asyncio
from decimal import Decimal
from typing import Any

from click.testing import CliRunner
import httpx
from okx_test_transport import OkxMockTransport
import pytest

from funding_arb.cli import main as cli_main
from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import ArbDirection, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.strategy.scanner import (
    format_opportunities_table,
    scan_okx_funding_opportunities,
)


def _mock_okx_scan_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    q = request.url.params
    if path in {"/api/v5/public/discount-rate-interest-free-quota", "/api/v5/account/collateral-assets"}:
        return httpx.Response(200, json={"code": "0", "data": []})

    if path == "/api/v5/public/instruments" and q.get("instType") == "SWAP":
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {"instId": "BTC-USDT-SWAP", "ctValCcy": "BTC", "settleCcy": "USDT", "state": "live"},
                    {"instId": "SOL-USDT-SWAP", "ctValCcy": "SOL", "settleCcy": "USDT", "state": "live"},
                    {"instId": "DOGE-USDT-SWAP", "ctValCcy": "DOGE", "settleCcy": "USDT", "state": "live"},
                    {"instId": "TINY-USDT-SWAP", "ctValCcy": "TINY", "settleCcy": "USDT", "state": "live"},
                    {"instId": "BTC-USD-SWAP", "ctValCcy": "USD", "settleCcy": "BTC", "state": "live"},
                ],
            },
        )

    if path == "/api/v5/market/tickers" and q.get("instType") == "SWAP":
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {"instType": "SWAP", "instId": "BTC-USDT-SWAP", "last": "60000", "bidPx": "60059", "askPx": "60061", "volCcy24h": "2000"},   # 120M, ref=60060 (+0.10%)
                    {"instType": "SWAP", "instId": "SOL-USDT-SWAP", "last": "150", "bidPx": "149.80", "askPx": "149.90", "volCcy24h": "400000"},   # 60M, ref=149.85 (-0.10%)
                    {"instType": "SWAP", "instId": "DOGE-USDT-SWAP", "last": "0.2", "volCcy24h": "50000000"},  # 10M (swap-only: no DOGE-USDT spot!)
                    {"instType": "SWAP", "instId": "TINY-USDT-SWAP", "last": "1", "volCcy24h": "500000"},    # 0.5M (filtered!)
                ],
            },
        )

    if path == "/api/v5/market/tickers" and q.get("instType") == "SPOT":
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {"instType": "SPOT", "instId": "BTC-USDT", "last": "60000", "bidPx": "59999", "askPx": "60001", "volCcy24h": "100000000"},
                    {"instType": "SPOT", "instId": "SOL-USDT", "last": "150", "bidPx": "149.95", "askPx": "150.05", "volCcy24h": "40000000"},
                ],
            },
        )

    if path == "/api/v5/market/candles":
        inst_id = q.get("instId")
        assert inst_id != "DOGE-USDT", "Swap-only symbol must not query missing spot candles"
        base_ts = 1700000000000
        if inst_id == "BTC-USDT":
            rows = [
                [str(base_ts + i * 3600_000), "60000", "60000", "60000", "60000", "10", "10", "10", "1"]
                for i in range(48)
            ]
            return httpx.Response(200, json={"code": "0", "data": rows})
        if inst_id == "BTC-USDT-SWAP":
            rows = [
                [
                    str(base_ts + i * 3600_000),
                    "60030",
                    "60030",
                    "60030",
                    "60030" if i < 23 else "60060",
                    "10",
                    "10",
                    "10",
                    "1",
                ]
                for i in range(48)
            ]
            return httpx.Response(200, json={"code": "0", "data": rows})
        if inst_id == "SOL-USDT":
            rows = [
                [str(base_ts + i * 3600_000), "150", "150", "150", "150", "10", "10", "10", "1"]
                for i in range(48)
            ]
            return httpx.Response(200, json={"code": "0", "data": rows})
        if inst_id == "SOL-USDT-SWAP":
            rows = [
                [str(base_ts + i * 3600_000), "149.70", "149.70", "149.70", "149.70", "10", "10", "10", "1"]
                for i in range(48)
            ]
            return httpx.Response(200, json={"code": "0", "data": rows})
        return httpx.Response(200, json={"code": "0", "data": []})

    if path == "/api/v5/public/funding-rate":
        inst_id = q.get("instId")
        rates: dict[str, dict[str, Any]] = {
            "BTC-USDT-SWAP": {
                "instId": "BTC-USDT-SWAP",
                "fundingRate": "0.0002",   # +21.90% gross APR
                "nextFundingRate": "0.00022",
                "fundingTime": "1700028800000",
                "nextFundingTime": "1700057600000",  # 8h
            },
            "SOL-USDT-SWAP": {
                "instId": "SOL-USDT-SWAP",
                "fundingRate": "-0.0005",  # 54.75% gross APR (negative arb)
                "nextFundingRate": "-0.00045",
                "fundingTime": "1700028800000",
                "nextFundingTime": "1700057600000",  # 8h
            },
            "DOGE-USDT-SWAP": {
                "instId": "DOGE-USDT-SWAP",
                "fundingRate": "-0.0003",  # 32.85% gross APR, but high borrow cost!
                "nextFundingRate": "-0.0003",
                "fundingTime": "1700028800000",
                "nextFundingTime": "1700057600000",
            },
        }
        if inst_id == "ANY":
            return httpx.Response(200, json={"code": "0", "data": list(rates.values())})
        if inst_id in rates:
            return httpx.Response(200, json={"code": "0", "data": [rates[inst_id]]})
        return httpx.Response(200, json={"code": "0", "data": []})

    if path == "/api/v5/account/interest-limits":
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {
                        "records": [
                            {"ccy": "SOL", "rate": "0.00024", "availLoan": "1000"},   # 0.00001/hr = 8.76% APR
                            {"ccy": "DOGE", "rate": "0.00072", "availLoan": "50000"},  # 0.00003/hr = 26.28% APR
                        ]
                    }
                ],
            },
        )

    if path == "/api/v5/public/interest-rate-loan-quota":
        return httpx.Response(
            200,
            json={
                "code": "0",
                "data": [
                    {
                        "basic": [
                            {"ccy": "SOL", "rate": "0.00024", "quota": "500"},   # 0.00001/hr = 8.76% APR
                            {"ccy": "DOGE", "rate": "0.00072", "quota": "50000"},  # 0.00003/hr = 26.28% APR
                        ]
                    }
                ],
            },
        )

    raise AssertionError(f"Unexpected request: {request.method} {request.url}")


def test_scan_okx_funding_opportunities_filters_ranks_and_falls_back_to_public_borrow() -> None:
    transport = OkxMockTransport(_mock_okx_scan_handler)

    async def _run() -> None:
        # 1. Authenticated scan
        gw_auth = OkxExchangeGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("ak", "sec", "pass", simulated=True),
            AsyncEventBus(),
            http_transport=transport,
        )
        await gw_auth.connect()
        items = await scan_okx_funding_opportunities(
            gw_auth,
            min_volume_24h_usdt=Decimal("5000000"),
            direction_filter="all",
            top_n=10,
            round_trip_fee_bps=Decimal("12"),
            holding_days_assumption=Decimal("7"),
        )
        await gw_auth.close()

        # TINY-USDT-SWAP (0.5M) and BTC-USD-SWAP (coin-margined) excluded -> 3 items
        assert [i.symbol for i in items] == [
            "SOL-USDT-SWAP",
            "BTC-USDT-SWAP",
            "DOGE-USDT-SWAP",
        ]
        sol, btc, doge = items
        assert sol.score.recommended_direction == ArbDirection.NEGATIVE
        assert sol.score.gross_funding_apr_pct == Decimal("54.75")
        assert sol.score.borrow_cost_apr_pct == Decimal("8.76")
        assert btc.score.recommended_direction == ArbDirection.POSITIVE
        assert btc.score.borrow_cost_apr_pct == Decimal("0")
        assert doge.score.borrow_cost_apr_pct == Decimal("26.28")
        assert sol.score.net_apr_pct > btc.score.net_apr_pct > doge.score.net_apr_pct
        assert btc.premium is not None
        assert btc.premium.current_premium_pct == Decimal("0.1")
        assert btc.premium.avg_24h_pct == Decimal("0.1")
        assert sol.premium is not None
        assert sol.premium.current_premium_pct == Decimal("-0.1")
        assert sol.premium.avg_7d_pct == Decimal("-0.2")
        assert doge.premium is not None
        assert doge.premium.current_premium_pct is None
        assert doge.premium.avg_7d_pct is None

        # Table formatting check
        table = format_opportunities_table(items)
        assert "SOL-USDT-SWAP" in table
        assert "BTC-USDT-SWAP" in table
        assert "Prem%" in table
        assert "24hAvg%" in table
        assert "7dAvg%" in table
        assert "+0.10%" in table
        assert "-0.10%" in table
        assert "N/A" in table

        # 2. Unauthenticated scan falls back cleanly to public interest-rate-loan-quota
        gw_pub = OkxExchangeGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("", "", "", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        await gw_pub.connect()
        neg_only = await scan_okx_funding_opportunities(
            gw_pub,
            min_volume_24h_usdt=Decimal("5000000"),
            direction_filter="negative",
            top_n=1,
        )
        await gw_pub.close()
        assert len(neg_only) == 1
        assert neg_only[0].symbol == "SOL-USDT-SWAP"
        assert neg_only[0].score.borrow_cost_apr_pct == Decimal("8.76")

    asyncio.run(_run())


def test_cli_scan_command_renders_table(monkeypatch: Any) -> None:
    import funding_arb.cli as cli_mod

    transport = OkxMockTransport(_mock_okx_scan_handler)

    def _patched_gateway(
        config: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> OkxExchangeGateway:
        assert creds == ExchangeCredentials("", "", simulated=False)
        return OkxExchangeGateway(config, creds, bus, http_transport=transport)

    monkeypatch.setattr(cli_mod, "OkxExchangeGateway", _patched_gateway)
    monkeypatch.setattr(
        cli_mod,
        "load_credentials",
        lambda *_: pytest.fail("Public scan attempted to load trading credentials"),
    )

    runner = CliRunner()
    result = runner.invoke(
        cli_main,
        ["scan", "--venue", "okx", "--top", "5", "--min-volume", "5000000"],
    )
    assert result.exit_code == 0, result.output
    assert "SOL-USDT-SWAP" in result.output
    assert "BTC-USDT-SWAP" in result.output
    assert "Prem%" in result.output
    assert "NetAPR%" in result.output


def test_okx_scan_borrow_quota_filtering_with_max_loan() -> None:
    from funding_arb.core.enums import VenueId as _VenueId
    from funding_arb.strategy.scanner import scan_funding_opportunities

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = request.url.params

        if path == "/api/v5/public/instruments" and q.get("instType") == "SWAP":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instId": "BTC-USDT-SWAP", "ctValCcy": "BTC", "settleCcy": "USDT", "state": "live"},
                        {"instId": "MEME-USDT-SWAP", "ctValCcy": "MEME", "settleCcy": "USDT", "state": "live"},
                        {"instId": "WLFI-USDT-SWAP", "ctValCcy": "WLFI", "settleCcy": "USDT", "state": "live"},
                        {"instId": "ALGO-USDT-SWAP", "ctValCcy": "ALGO", "settleCcy": "USDT", "state": "live"},
                    ],
                },
            )
        if path == "/api/v5/public/instruments" and q.get("instType") == "MARGIN":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instId": "BTC-USDT", "baseCcy": "BTC", "quoteCcy": "USDT", "state": "live"},
                        {"instId": "WLFI-USDT", "baseCcy": "WLFI", "quoteCcy": "USDT", "state": "live"},
                        {"instId": "ALGO-USDT", "baseCcy": "ALGO", "quoteCcy": "USDT", "state": "live"},
                    ],
                },
            )
        if path == "/api/v5/market/tickers" and q.get("instType") == "SWAP":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instType": "SWAP", "instId": "BTC-USDT-SWAP", "last": "60000", "volCcy24h": "2000"},
                        {"instType": "SWAP", "instId": "MEME-USDT-SWAP", "last": "0.01", "volCcy24h": "2000000000"},
                        {"instType": "SWAP", "instId": "WLFI-USDT-SWAP", "last": "0.185", "volCcy24h": "100000000"},
                        {"instType": "SWAP", "instId": "ALGO-USDT-SWAP", "last": "0.13", "volCcy24h": "80000000"},
                    ],
                },
            )
        if path == "/api/v5/market/tickers" and q.get("instType") == "SPOT":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instType": "SPOT", "instId": "BTC-USDT", "last": "60000", "volCcy24h": "100000000"},
                        {"instType": "SPOT", "instId": "WLFI-USDT", "last": "0.185", "volCcy24h": "20000000"},
                        {"instType": "SPOT", "instId": "ALGO-USDT", "last": "0.13", "volCcy24h": "10000000"},
                    ],
                },
            )
        if path == "/api/v5/public/funding-rate":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instId": "BTC-USDT-SWAP", "fundingRate": "0.0002", "nextFundingTime": "1700057600000", "fundingTime": "1700028800000"},
                        {"instId": "MEME-USDT-SWAP", "fundingRate": "-0.0010", "nextFundingTime": "1700057600000", "fundingTime": "1700028800000"},
                        {"instId": "WLFI-USDT-SWAP", "fundingRate": "-0.0008", "nextFundingTime": "1700057600000", "fundingTime": "1700028800000"},
                        {"instId": "ALGO-USDT-SWAP", "fundingRate": "-0.0005", "nextFundingTime": "1700057600000", "fundingTime": "1700028800000"},
                    ],
                },
            )
        if path == "/api/v5/account/interest-limits":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "records": [
                                {"ccy": "WLFI", "rate": "0.00024", "surplusLmt": "3600000"},
                                {"ccy": "ALGO", "rate": "0.00024", "surplusLmt": "4000000"},
                            ]
                        }
                    ],
                },
            )
        if path == "/api/v5/account/max-loan":
            requested = [s.strip().upper() for s in str(q.get("instId", "")).split(",") if s.strip()]
            loan_map = {"WLFI-USDT": "10", "ALGO-USDT": "4000", "BTC-USDT": "1"}
            rows = []
            for sym in requested:
                ccy = sym.split("-")[0]
                rows.append({"instId": sym, "ccy": ccy, "side": "buy", "maxLoan": "1000"})
                rows.append({"instId": sym, "ccy": ccy, "side": "sell", "maxLoan": loan_map.get(sym, "0")})
            return httpx.Response(200, json={"code": "0", "data": rows})
        return httpx.Response(200, json={"code": "0", "data": []})

    async def _run() -> None:
        transport = OkxMockTransport(_handler)
        pub_gw = OkxExchangeGateway(
            ExchangeConfig(venue=_VenueId.OKX),
            ExchangeCredentials("", "", "", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        auth_gw = OkxExchangeGateway(
            ExchangeConfig(venue=_VenueId.OKX),
            ExchangeCredentials("k", "s", "p", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        await pub_gw.connect()
        await auth_gw.connect()
        try:
            filtered = await scan_funding_opportunities(
                pub_gw,
                venue=_VenueId.OKX,
                min_volume_24h_usdt=Decimal("5000000"),
                direction_filter="all",
                top_n=10,
                include_premium_history=False,
                only_borrowable=True,
                min_borrow_usdt=Decimal("100"),
                check_borrow_availability=True,
                auth_gateway=auth_gw,
            )
            assert [i.symbol for i in filtered] == ["ALGO-USDT-SWAP", "BTC-USDT-SWAP"]
            assert filtered[0].borrow_quota_source == "account_max_loan"
            assert filtered[0].borrow_available_base == Decimal("4000")
            assert filtered[0].borrow_available_usdt == Decimal("520.00")
            assert filtered[1].borrow_quota_source == "not_needed"
            assert filtered[1].borrow_available_usdt is None

            unfiltered = await scan_funding_opportunities(
                pub_gw,
                venue=_VenueId.OKX,
                min_volume_24h_usdt=Decimal("5000000"),
                direction_filter="all",
                top_n=10,
                include_premium_history=False,
                only_borrowable=False,
                check_borrow_availability=True,
                auth_gateway=auth_gw,
            )
            by_sym = {i.symbol: i for i in unfiltered}
            assert set(by_sym.keys()) == {
                "MEME-USDT-SWAP",
                "WLFI-USDT-SWAP",
                "ALGO-USDT-SWAP",
                "BTC-USDT-SWAP",
            }
            assert by_sym["MEME-USDT-SWAP"].borrow_quota_source == "unsupported"
            assert by_sym["MEME-USDT-SWAP"].borrow_available_usdt == Decimal("0")
            assert by_sym["WLFI-USDT-SWAP"].borrow_quota_source == "account_max_loan"
            assert by_sym["WLFI-USDT-SWAP"].borrow_available_usdt == Decimal("1.850")
        finally:
            await auth_gw.close()
            await pub_gw.close()

    asyncio.run(_run())
