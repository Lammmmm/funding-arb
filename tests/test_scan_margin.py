"""Opportunity ranking must size every candidate before taking the first page."""
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.core.enums import InstrumentType, VenueId
from funding_arb.core.types import AccountHealth, BorrowRateSnapshot, FundingSnapshot, now_ms
from funding_arb.risk.scan_margin import estimate_addition
from funding_arb.risk.v2 import Coin, RiskPolicy, Tier
from funding_arb.server.portfolio import VenuePortfolioService
from funding_arb.server.scan_margin import OkxScanMargin

HEALTH = AccountHealth(VenueId.OKX, D(1000), D(900), D(100), D(10),
                       adjusted_equity_usd=D(1000), initial_margin_usd=D(100))
LOW = Tier(D(10000), D(".02"), D(".05"), D(20))
COIN = Coin("X", D(0), D(0), D(0), D(1), D(1), (), (LOW,), (LOW,), D(20), D(20), D(0))


def size(coin=COIN, reverse=True, limit=D(10000), **kwargs):
    return estimate_addition(coin, HEALTH, RiskPolicy(), reverse=reverse, fx=D(1),
                             step=D(1), minimum=D(1), limit=limit, net_apr=D(20), **kwargs)


def test_same_equity_and_zero_versus_unverified_inventory():
    result = size()
    assert result.amount == 2500 and result.income == 500 and result.combined == 50
    assert result.swap_rate + result.loan_rate == D(".04")
    assert size(limit=D("123.99")).amount == 123
    assert size(limit=D(0)).income == 0
    assert size(limit=None).income is None
    assert size(blocked="busy").income is None


def test_crossing_tier_reprices_existing_holdings_and_rounds_to_last_valid_lot():
    # One extra unit after 1000 reprices the whole loan, consuming >100 of room.
    coin = replace(COIN, debt=D(900), spot=D(-900), perp=D(900),
                   margin_tiers=(replace(LOW, end=D(1000)), Tier(D(10000), D(".15"), D(".2"), D(5))))
    assert size(coin).amount == 100
    assert size(coin).loan_rate == D(".02")
    assert size(replace(coin, debt=D(0), spot=D(0), perp=D(0))).amount == 1000


def test_cash_spot_has_no_borrow_leg_but_discounts_reduce_capacity():
    free = replace(COIN, discounts=((D("Infinity"), D(1)),))
    discounted = replace(COIN, discounts=((D("Infinity"), D(".5")),))
    assert size(free, False).loan_rate == 0
    assert size(free, False).amount == 5000
    assert size(discounted, False).amount == 833
    assert size(free, False, D(50)).amount == 50


@pytest.mark.asyncio
async def test_lower_apr_wins_before_top_one_with_real_scanner_and_rule_cache():
    symbols = ["EXPENSIVE", "CHEAP", "EMPTY", "MISSING"]
    gateway = SimpleNamespace()
    gateway.list_usdt_swap_markets = AsyncMock(return_value=[
        dict(instId=s+"-USDT-SWAP", ctValCcy=s) for s in symbols])
    gateway.list_usdt_margin_markets = AsyncMock(return_value={s+"-USDT" for s in symbols})

    async def tickers(kind):
        return {s+("-USDT" if kind == InstrumentType.SPOT else "-USDT-SWAP"):
                SimpleNamespace(volume_24h_usdt=D(9000000), ref_price=D(1)) for s in symbols}

    gateway.get_tickers = tickers
    gateway.get_all_funding_snapshots = AsyncMock(return_value={
        s+"-USDT-SWAP": FundingSnapshot(VenueId.OKX, s+"-USDT-SWAP",
                                       D("-.0002") if s == "CHEAP" else D("-.0005"), None, now_ms()+60000)
        for s in symbols})
    gateway.get_all_borrow_rates = AsyncMock(return_value={
        s: BorrowRateSnapshot(VenueId.OKX, s, D("0.000001"), D(50000)) for s in symbols})
    gateway.get_max_loan_detailed = AsyncMock(return_value=(
        {"EXPENSIVE-USDT": D(50000), "CHEAP-USDT": D(50000), "EMPTY-USDT": D(0)}, {}))
    gateway.get_account_health_and_balances = AsyncMock(return_value=(replace(HEALTH, ts_ms=now_ms()), {}))
    gateway.get_all_swap_positions = AsyncMock(return_value=[])
    gateway.get_usdt_usd_rate = AsyncMock(return_value=D(1))
    gateway.get_account_trade_fee_rates = AsyncMock(return_value=SimpleNamespace(
        source="account", spot_taker_bps=D(0), swap_taker_bps=D(0)))
    gateway.get_account_config = AsyncMock(return_value=SimpleNamespace(
        acct_lv="3", pos_mode="net_mode", auto_loan=True, is_restricted=False, risk_state_at_risk=False))

    async def get(path, params, auth):
        assert not auth
        if path.endswith("/instruments"):
            swap = params["instType"] == "SWAP"
            return [dict(instId=s+("-USDT-SWAP" if swap else "-USDT"), ctValCcy=s,
                         state="live", ctVal="2", tickSz=".01", lotSz="1", minSz="1") for s in symbols]
        assert path.endswith("/position-tiers")
        if "instFamily" in params:
            names = params["instFamily"].split(",")
            assert len(names) <= 5
        else:
            names = [params["ccy"]]
        return [dict(instFamily=name, minSz="0", maxSz="10000", tier="1", imr=".1",
                     mmr=".09" if name.startswith("EXPENSIVE") else ".02", maxLever="10")
                for name in names]

    gateway.http = SimpleNamespace(get=AsyncMock(side_effect=get))
    service = object.__new__(VenuePortfolioService)
    service.venue, service.simulated = VenueId.OKX, False
    service._has_credentials = lambda: True
    service._get_market_gateway = service._get_gateway = AsyncMock(return_value=gateway)
    service._scan_margin = OkxScanMargin()
    context = AsyncMock(return_value={})
    first = await service.scan_opportunities(top=1, margin_context=context, borrow_filter="supported")
    assert first[0].base_ccy == "CHEAP" and first[0].rank == 1
    assert first[0].estimated_add_usdt == "2500.00" and first[0].maintenance_pct == "4.00"
    reads = gateway.http.get.await_count
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    assert gateway.http.get.await_count == reads and gateway.get_account_health_and_balances.await_count == 2
    assert [r.base_ccy for r in rows] == ["CHEAP", "EXPENSIVE", "EMPTY", "MISSING"]
    assert rows[1].maintenance_pct == "18.00" and rows[1].estimated_add_usdt == "554.00"
    assert rows[2].combined_apr_pct == "0.000" and rows[3].combined_apr_pct is None
    assert rows[0].premium_pct == "0.0000"
