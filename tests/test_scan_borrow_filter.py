"""Borrow support, zero account capacity, and unknown capacity are distinct scanner states."""

from decimal import Decimal
from types import SimpleNamespace

import httpx
from okx_test_transport import OkxMockTransport
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import InstrumentType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import BorrowRateSnapshot, FundingSnapshot, now_ms
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.server.portfolio import VenuePortfolioService
from funding_arb.strategy.scanner import scan_funding_opportunities

D = Decimal
COINS = ["NO", "ZERO", "HAS", "ERR", "MISSING", "NEGZERO"]


class _BorrowScanGateway:
    def __init__(self):
        self.catalog_failed = False
        self.queries = []

    async def list_usdt_swap_markets(self):
        return [{"instId": c+"-USDT-SWAP", "ctValCcy": c} for c in COINS]

    async def list_usdt_margin_markets(self):
        if self.catalog_failed:
            raise GatewayError("catalog failed")
        return {c+"-USDT" for c in COINS if c != "NO"}

    async def get_tickers(self, inst_type):
        suffix = "-USDT-SWAP" if inst_type == InstrumentType.PERP else "-USDT"
        return {c+suffix: SimpleNamespace(volume_24h_usdt=D("10000000"), ref_price=D("100")) for c in COINS}

    async def get_all_funding_snapshots(self, symbols):
        return {c+"-USDT-SWAP": FundingSnapshot(
            VenueId.OKX, c+"-USDT-SWAP", D("0.01") if c == "NO" else D("-0.001") if c == "NEGZERO" else D("0.001"),
            None, now_ms()+100000,
        ) for c in COINS}

    async def get_all_borrow_rates(self):
        # Public allowance exists for unsupported NO, while HAS has zero public allowance.
        # Neither proves current borrowing support or live inventory.
        return {c: BorrowRateSnapshot(VenueId.OKX, c, D("0.00001"), D("1000") if c == "NO" else D("0")) for c in COINS}

    async def get_max_loan_detailed(self, pairs):
        self.queries.extend(pairs)
        return {"ZERO-USDT": D("0"), "HAS-USDT": D("2"), "NEGZERO-USDT": D("0"), "ERR-USDT": D("0")}, {"ERR-USDT": "unconfirmed response"}


async def _scan(gw, mode="all", **kwargs):
    return await scan_funding_opportunities(
        gw, auth_gateway=gw, borrow_filter=mode, include_premium_history=False, top_n=20,
        **kwargs,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode,expected", [
    ("all", set(COINS)),
    ("supported", {"ZERO", "HAS", "ERR", "MISSING", "NEGZERO"}),
    ("available", {"HAS"}),
    ("zero", {"ZERO", "NEGZERO"}),
    ("unsupported", {"NO"}),
    ("unknown", {"ERR", "MISSING"}),
])
async def test_borrow_filter_separates_capability_zero_and_query_errors(mode, expected):
    gw = _BorrowScanGateway()
    rows = await _scan(gw, mode)
    assert {r.base_ccy for r in rows} == expected
    assert "NO-USDT" not in gw.queries
    for r in rows:
        if r.base_ccy == "NO":
            assert r.borrow_supported is False
            assert r.borrow_availability_status == "unsupported"
            assert r.borrow_available_base is None
        elif r.base_ccy in {"ZERO", "NEGZERO"}:
            assert r.borrow_supported is True
            assert r.borrow_available_base == 0
            assert r.borrow_availability_status == "zero"
        elif r.base_ccy in {"ERR", "MISSING"}:
            assert r.borrow_supported is True
            assert r.borrow_available_base is None
            assert r.borrow_availability_status == "unknown"
        elif r.base_ccy == "HAS":
            assert r.borrow_supported is True
            assert r.borrow_available_usdt == D("200")
            assert r.borrow_availability_status == "available"


@pytest.mark.asyncio
async def test_borrow_filter_runs_before_top_n_and_threshold_does_not_erase_zero():
    gw = _BorrowScanGateway()
    rows = await scan_funding_opportunities(
        gw, auth_gateway=gw, borrow_filter="zero", min_borrow_usdt=D("100"),
        top_n=1, include_premium_history=False,
    )
    assert len(rows) == 1 and rows[0].base_ccy == "ZERO"
    assert await _scan(gw, "available", min_borrow_usdt=D("201")) == []
    assert {r.base_ccy for r in await _scan(gw, "supported", min_borrow_usdt=D("100"))} >= {"ZERO", "NEGZERO"}


@pytest.mark.asyncio
async def test_borrow_filter_applies_to_positive_and_negative_and_catalog_errors_stay_unknown():
    gw = _BorrowScanGateway()
    assert [r.base_ccy for r in await _scan(gw, "zero", direction_filter="positive")] == ["ZERO"]
    assert [r.base_ccy for r in await _scan(gw, "zero", direction_filter="negative")] == ["NEGZERO"]
    gw.catalog_failed = True
    gw.queries.clear()
    rows = await _scan(gw)
    assert len(rows) == len(COINS)
    assert all(r.borrow_supported is None and r.borrow_availability_status == "unknown" for r in rows)
    assert not gw.queries
    assert await _scan(gw, "unsupported") == []


@pytest.mark.asyncio
async def test_public_quota_without_account_query_is_not_live_inventory():
    gw = _BorrowScanGateway()
    rows = await scan_funding_opportunities(gw, borrow_filter="all", include_premium_history=False)
    supported = [r for r in rows if r.borrow_supported is True]
    assert supported
    assert all(r.borrow_available_base is None and r.borrow_availability_status == "unknown" for r in supported)
    assert await scan_funding_opportunities(gw, borrow_filter="zero", include_premium_history=False) == []


@pytest.mark.asyncio
async def test_confirmed_zero_needs_no_price_to_display_zero_usdt():
    gw = _BorrowScanGateway()
    tickers = gw.get_tickers
    async def no_prices(inst_type):
        values = await tickers(inst_type)
        for value in values.values():
            value.ref_price = None
        return values
    gw.get_tickers = no_prices
    rows = await _scan(gw, "zero")
    assert {r.base_ccy for r in rows} == {"ZERO", "NEGZERO"}
    assert all(r.borrow_available_usdt == 0 for r in rows)


@pytest.mark.asyncio
async def test_tiny_positive_capacity_is_not_serialized_as_zero(monkeypatch):
    gw = _BorrowScanGateway()
    async def tiny_loan(pairs):
        return {"ZERO-USDT": D("0"), "HAS-USDT": D("0.00000001")}, {}
    gw.get_max_loan_detailed = tiny_loan
    items = await _scan(gw)
    async def scan(*args, **kwargs):
        return items
    async def market():
        return gw
    monkeypatch.setattr("funding_arb.server.portfolio.scan_funding_opportunities", scan)
    service = object.__new__(VenuePortfolioService)
    service.venue = VenueId.OKX
    service.simulated = True
    service._get_market_gateway = market
    result = {r.base_ccy: r for r in await service.scan_opportunities()}
    assert result["HAS"].borrow_availability_status == "available"
    assert D(result["HAS"].borrow_available_usdt) == D("0.000001")
    assert result["ZERO"].borrow_availability_status == "zero"
    assert result["ZERO"].borrow_available_usdt == "0.00"


@pytest.mark.asyncio
@pytest.mark.parametrize("raw", ["", None, "NaN", "Infinity", "-1", "not-a-number", "0"])
async def test_max_loan_detailed_only_treats_confirmed_valid_zero_as_zero(raw):
    def handler(req):
        return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT", "side": "sell", "maxLoan": raw}]})
    gw = OkxExchangeGateway(
        ExchangeConfig(), ExchangeCredentials("test", "secret", "pass", simulated=False),
        AsyncEventBus(), http_transport=OkxMockTransport(handler),
    )
    try:
        loans, errors = await gw.get_max_loan_detailed(["SOL-USDT"])
        if raw == "0":
            assert loans == {"SOL-USDT": D("0")} and errors == {}
        else:
            assert loans == {} and "SOL-USDT" in errors
    finally:
        await gw.close()
