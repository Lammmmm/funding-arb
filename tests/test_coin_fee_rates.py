"""Coins are in fee groups, and most pay more than the account's headline spot rate."""

from dataclasses import replace
from decimal import Decimal as D
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from test_server_supervisor_and_api import _mock_okx_portfolio_transport

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, VenueId
from funding_arb.execution.market_snipe import BatchLimits
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.mapper import parse_okx_trade_fee_rates
from funding_arb.server.app import create_app

# The rates of the live account on 2027-01-02. Its bills show 6 and 7 bps for all 29 coins.
RATES = parse_okx_trade_fee_rates(
    {"maker": "-0.00045", "taker": "-0.0005", "feeGroup": [
        {"groupId": "1", "maker": "-0.0006", "taker": "-0.0007"},
        {"groupId": "2", "taker": "-0.0009"}, {"maker": "-0.01", "taker": "-0.01"}]},
    {"makerU": "-0.00015", "takerU": "-0.00036", "feeGroup": [
        {"groupId": "7", "maker": "-0.0002", "taker": "-0.0005"}]},
)


def four(rates):
    return rates.spot_maker_bps, rates.spot_taker_bps, rates.swap_maker_bps, rates.swap_taker_bps


def test_a_coin_pays_the_rates_of_its_groups():
    assert four(RATES) == (D("4.5"), 5, D("1.5"), D("3.6"))
    assert four(RATES.for_groups("1", "7")) == (6, 7, 2, 5)
    assert four(RATES.for_groups("1", "")) == (6, 7, D("1.5"), D("3.6"))
    assert four(RATES.for_groups("2", "9")) == (D("4.5"), 9, D("1.5"), D("3.6"))  # No maker rate given.
    assert RATES.for_groups("1", "7").source == "account"


@pytest.fixture
def client(tmp_path):
    app = create_app(
        venues=[VenueId.OKX], db_path=tmp_path / "fees.sqlite3", dashboard_token="",
        server_env=Environment.DEMO, risk_alert_enabled=False,
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=False),
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport()),
    )
    with TestClient(app) as made:
        made.portfolio = app.state.runtimes[VenueId.OKX].portfolio
        made.portfolio._get_effective_fee_rates = AsyncMock(return_value=RATES)
        made.portal.call(put_in_group, made.portfolio)
        yield made


async def put_in_group(portfolio):
    gw = await portfolio._get_market_gateway()
    read = gw.get_instrument_meta

    async def meta(symbol, inst_type):
        return replace(await read(symbol, inst_type), fee_group_id="1")

    gw.get_instrument_meta = meta


def test_detail_shows_and_charges_what_the_coin_pays(client):
    url = "/api/opportunity/detail?perp_symbol=BTC-USDT-SWAP&spot_symbol=BTC-USDT"
    got = client.get(url).json()
    assert (got["fee_rates_spot_maker_bps"], got["fee_rates_spot_taker_bps"]) == ("6", "7")
    assert (got["fee_rates_swap_maker_bps"], got["fee_rates_swap_taker_bps"]) == ("1.5", "3.6")
    assert got["cost_estimate"]["open_fee_bps"] == "9.60"
    assert got["cost_estimate"]["round_trip_fee_bps"] == "19.20"
    assert client.get(url + "&maker_leg=perp").json()["cost_estimate"]["open_fee_bps"] == "8.50"


def test_an_unknown_coin_group_falls_back_to_the_headline_rates(client):
    async def fail(symbol, inst_type):
        raise RuntimeError("down")

    async def rates():
        gw = await client.portfolio._get_market_gateway()
        gw.get_instrument_meta = fail
        return await client.portfolio.get_coin_fee_rates(
            use_account_fees=True, spot_symbol="BTC-USDT", perp_symbol="BTC-USDT-SWAP")

    assert four(client.portal.call(rates)) == four(RATES)


def test_recommended_entry_basis_charges_what_the_coin_pays(client):
    got = client.get("/api/tasks/recommend-params", params=dict(
        perp_symbol="BTC-USDT-SWAP", direction="negative", target_notional_usdt="2000"))
    assert got.status_code == 200, got.text
    assert got.json()["est_open_fee_bps"] == "9.60"


def test_the_preview_of_a_catch_charges_what_the_coin_pays(client, monkeypatch):
    monkeypatch.setattr("funding_arb.server.app.preview_batch_limits",
                        AsyncMock(return_value=BatchLimits(None, D(1), D(1))))
    got = client.get("/api/v2/market-snipe/plan", params=dict(ccy="BTC", target_notional_usdt="2000"))
    assert got.status_code == 200, got.text
    assert got.json()["est_open_fee_bps"] == "10.60"  # Both legs take.
