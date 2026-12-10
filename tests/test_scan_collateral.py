"""Account collateral eligibility, failure semantics, and filtering before Top N."""

from decimal import Decimal
from types import SimpleNamespace

import httpx
from okx_test_transport import OkxMockTransport
import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import Environment, InstrumentType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import FundingSnapshot, SpotCollateralInfo, now_ms
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.server.app import create_app
from funding_arb.server.portfolio import VenuePortfolioService
from funding_arb.strategy.scanner import scan_funding_opportunities

D = Decimal


def _tier(rate="0.98"):
    return {"tier": "1", "minAmt": "0", "maxAmt": "", "discountRate": rate}


@pytest.mark.asyncio
async def test_bulk_collateral_flags_tiers_and_cache():
    public = [
        {"ccy": "BTC", "details": [_tier()]},
        {"ccy": "VVV", "details": []},
        {"ccy": "OFF", "details": [_tier("0.8")]},
        {"ccy": "ZERO", "details": [_tier("0")]},
        {"ccy": "MISSING"},
        {"ccy": "NAN", "details": [_tier("NaN")]},
        {"ccy": "UNKNOWN", "details": [_tier("0.9")]},
        {"ccy": "RESTRICTED", "colRes": "2", "details": [_tier("0.5")]},
    ]
    counts = {}

    def handler(req):
        path = req.url.path
        counts[path] = counts.get(path, 0) + 1
        if path == "/api/v5/public/discount-rate-interest-free-quota":
            assert not req.url.params  # A single bulk query, not one request per coin.
            return httpx.Response(200, json={"code": "0", "data": public})
        if path == "/api/v5/account/collateral-assets":
            return httpx.Response(200, json={"code": "0", "data": [
                {"ccy": "BTC", "collateralEnabled": True},
                {"ccy": "OFF", "collateralEnabled": False},
                {"ccy": "MISSING", "collateralEnabled": True},
                {"ccy": "NAN", "collateralEnabled": True},
                {"ccy": "RESTRICTED", "collateralEnabled": True},
            ]})
        raise AssertionError(path)

    gw = OkxExchangeGateway(
        ExchangeConfig(), ExchangeCredentials("test", "secret", "pass", simulated=False),
        AsyncEventBus(), http_transport=OkxMockTransport(handler),
    )
    try:
        result = await gw.get_spot_collateral_info([r["ccy"] for r in public] + ["ABSENT"])
        assert result["BTC"].eligible is True
        assert result["BTC"].discount_rate == D("0.98")
        assert result["VVV"].eligible is False
        assert result["VVV"].discount_rate == 0
        assert result["OFF"].eligible is False
        assert "未开启" in result["OFF"].reason
        assert result["ZERO"].eligible is False
        for ccy in ["MISSING", "NAN", "UNKNOWN", "ABSENT"]:
            assert result[ccy].eligible is None
        # colRes=2 restricts new orders; OKX still includes collateral in adjEq.
        assert result["RESTRICTED"].eligible is True
        assert "新增抵押受限" in result["RESTRICTED"].reason
        assert (await gw.get_spot_collateral_info(["BTC"]))["BTC"] == result["BTC"]
        assert all(n == 1 for n in counts.values())
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_failed_account_lookup_is_unknown_and_retried():
    calls = 0

    def handler(req):
        nonlocal calls
        if req.url.path.endswith("discount-rate-interest-free-quota"):
            return httpx.Response(200, json={"code": "0", "data": [{"ccy": "BTC", "details": [_tier()]}]})
        calls += 1
        if calls == 1:
            return httpx.Response(200, json={"code": "50120", "msg": "Permission denied", "data": []})
        return httpx.Response(200, json={"code": "0", "data": [{"ccy": "BTC", "collateralEnabled": True}]})

    gw = OkxExchangeGateway(
        ExchangeConfig(), ExchangeCredentials("test", "secret", "pass", simulated=False),
        AsyncEventBus(), http_transport=OkxMockTransport(handler),
    )
    try:
        assert (await gw.get_spot_collateral_info(["BTC"]))["BTC"].eligible is None
        assert (await gw.get_spot_collateral_info(["BTC"]))["BTC"].eligible is True
    finally:
        await gw.close()


class _ScanGateway:
    async def list_usdt_swap_markets(self):
        return [{"instId": c + "-USDT-SWAP", "ctValCcy": c} for c in ["VVV", "UNKNOWN", "BTC", "ETH", "ZK"]]

    async def get_tickers(self, inst_type):
        if inst_type == InstrumentType.SPOT:
            return {}
        return {r["instId"]: SimpleNamespace(volume_24h_usdt=D("10000000"), ref_price=D("100"))
                for r in await self.list_usdt_swap_markets()}

    async def get_all_borrow_rates(self):
        return {}

    async def get_all_funding_snapshots(self, symbols):
        return {c + "-USDT-SWAP": FundingSnapshot(
            VenueId.OKX, c + "-USDT-SWAP", D(rate), None, now_ms() + 100000,
        ) for c, rate in [("VVV", "0.01"), ("UNKNOWN", "0.009"), ("BTC", "0.002"), ("ETH", "0.001"), ("ZK", "-0.001")]}

    async def get_spot_collateral_info(self, assets):
        return {"VVV": SpotCollateralInfo(False, D("0")),
                "BTC": SpotCollateralInfo(True, D("0.98")),
                "ETH": SpotCollateralInfo(True, D("0.98"))}


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,expected", [("all", "VVV"), ("eligible", "BTC"), ("ineligible", "VVV")])
async def test_collateral_filter_precedes_top_n_and_preserves_fields(mode, expected):
    rows = await scan_funding_opportunities(
        _ScanGateway(), direction_filter="positive", positive_collateral=mode,
        top_n=1, include_premium_history=False,
    )
    assert [r.base_ccy for r in rows] == [expected]
    assert rows[0].spot_collateral_eligible is (expected == "BTC")
    assert rows[0].spot_collateral_discount_rate == (D("0.98") if expected == "BTC" else 0)


@pytest.mark.asyncio
async def test_negative_rows_unchanged_and_unknown_never_matches_either_filter():
    gw = _ScanGateway()
    for mode in ["eligible", "ineligible"]:
        rows = await scan_funding_opportunities(gw, positive_collateral=mode, top_n=20, include_premium_history=False)
        assert "ZK" in [r.base_ccy for r in rows]
        assert "UNKNOWN" not in [r.base_ccy for r in rows]
    async def failure(assets):
        raise GatewayError("unavailable")
    gw.get_spot_collateral_info = failure
    for mode in ["eligible", "ineligible"]:
        rows = await scan_funding_opportunities(gw, positive_collateral=mode, direction_filter="positive", include_premium_history=False)
        assert rows == []
    rows = await scan_funding_opportunities(gw, direction_filter="positive", include_premium_history=False)
    assert len(rows) == 4
    assert all(r.spot_collateral_eligible is None for r in rows)


def test_scan_api_passes_and_validates_collateral_filter(tmp_path, monkeypatch):
    calls = []
    async def scan(self, **kwargs):
        calls.append(kwargs)
        return []
    monkeypatch.setattr(VenuePortfolioService, "scan_opportunities", scan)
    app = create_app(
        db_path=tmp_path / "state.sqlite3", dashboard_token="", server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=True), risk_alert_enabled=False,
    )
    with TestClient(app) as client:
        assert client.get("/api/scan?positive_collateral=eligible").status_code == 200
        assert calls[-1]["positive_collateral"] == "eligible"
        assert client.get("/api/scan?positive_collateral=ineligible").status_code == 200
        assert calls[-1]["positive_collateral"] == "ineligible"
        assert client.get("/api/scan?positive_collateral=invalid").status_code == 422
        assert client.get("/api/scan").status_code == 200
        assert calls[-1]["positive_collateral"] == "all"
        for mode in ["all", "supported", "available", "zero", "unsupported", "unknown"]:
            assert client.get("/api/scan?borrow_filter="+mode).status_code == 200
            assert calls[-1]["borrow_filter"] == mode
        assert client.get("/api/scan?borrow_filter=invalid").status_code == 422
