"""Holdings show confirmed account borrowing capacity, never infer zero on errors."""

from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import BorrowRateSnapshot, FundingSnapshot, PerpPositionSnapshot, SpotBalanceSnapshot
from funding_arb.server.portfolio import OkxPortfolioService, aggregate_arb_portfolio
from test_portfolio_pair_detail import _DetailMockGateway


def service(**kwargs):
    return OkxPortfolioService(
        env=Environment.LIVE, simulated=False,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
        **kwargs,
    )


def summary():
    coins = ["APE", "BERA", "UMA", "WLFI"]
    result = aggregate_arb_portfolio(
        env=Environment.LIVE, simulated=False, health=None,
        balances={c: SpotBalanceSnapshot(VenueId.OKX, c, D("-10"), D("0"), D("10")) for c in coins},
        swap_positions=[PerpPositionSnapshot(VenueId.OKX, c + "-USDT-SWAP", c, "USDT", D("10"),
                                            mark_price=D("2")) for c in coins],
        funding_map={}, borrow_map={},
    )
    for p in result.pairs:
        p.spot_price = "0.05"
    return result


@pytest.mark.asyncio
async def test_batch_inventory_uses_exact_coin_qty_spot_price_and_preserves_unknowns():
    result = summary()
    gw = SimpleNamespace(get_max_loan_detailed=AsyncMock(return_value=(
        {"APE-USDT": D("123456.123456789123"), "BERA-USDT": D("0"), "UMA-USDT": D("0")},
        {"UMA-USDT": "query_failed"},
    )))
    await service()._enrich_portfolio_borrow_inventory(result, gw)
    gw.get_max_loan_detailed.assert_awaited_once_with([p.spot_symbol for p in result.pairs])
    pairs = {p.base_ccy: p for p in result.pairs}
    assert pairs["APE"].borrow_available_base == "123456.123456789123"
    assert pairs["APE"].borrow_available_usdt == "6172.81"  # Real spot quote, not perp mark 2.
    assert pairs["APE"].borrow_inventory_checked_ts_ms is not None
    assert "非平台借币池总库存" in pairs["APE"].borrow_inventory_note
    assert pairs["BERA"].borrow_available_usdt == "0.00"
    assert pairs["BERA"].borrow_inventory_status == "zero"
    for coin in ["UMA", "WLFI"]:
        assert pairs[coin].borrow_available_base is pairs[coin].borrow_available_usdt is None
        assert pairs[coin].borrow_inventory_status == "unknown"


@pytest.mark.asyncio
@pytest.mark.parametrize("qty", [D("-1"), D("NaN"), D("Infinity")])
async def test_invalid_inventory_never_becomes_a_confirmed_zero(qty):
    result = summary()
    gw = SimpleNamespace(get_max_loan_detailed=AsyncMock(return_value=({"APE-USDT": qty}, {})))
    await service()._enrich_portfolio_borrow_inventory(result, gw)
    pair = result.pairs[0]
    assert pair.borrow_available_base is None and pair.borrow_inventory_status == "unknown"


@pytest.mark.asyncio
async def test_tiny_nonzero_loan_keeps_precision_and_unpriced_qty_stays_visible():
    result = summary()
    result.pairs[1].spot_price, result.pairs[1].mark_price = None, "0"
    gw = SimpleNamespace(get_max_loan_detailed=AsyncMock(return_value=(
        {"APE-USDT": D("0.00000001"), "BERA-USDT": D("500")}, {},
    )))
    await service()._enrich_portfolio_borrow_inventory(result, gw)
    assert D(result.pairs[0].borrow_available_usdt) == D("0.0000000005")
    assert result.pairs[0].borrow_inventory_status == "available"
    assert result.pairs[1].borrow_available_base == "500"
    assert result.pairs[1].borrow_available_usdt is None


@pytest.mark.asyncio
async def test_snapshot_cache_refresh_and_failed_quote_do_not_reuse_old_capacity():
    creds = ExchangeCredentials("k", "s", "p", simulated=False)
    gw = _DetailMockGateway(
        ExchangeConfig(), creds, AsyncEventBus(),
        balances={"ALGO": SpotBalanceSnapshot(VenueId.OKX, "ALGO", D("-10"), D("0"), D("10"))},
        positions=[PerpPositionSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", "ALGO", "USDT", D("10"), mark_price=D("0.1"))],
        funding=FundingSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", D("-0.001"), None, 0, mark_price=D("0.1")),
        borrow=BorrowRateSnapshot(VenueId.OKX, "ALGO", D("0.0001"), D("10000")),
        interest_bills=[], funding_bills=[],
    )
    gw.get_max_loan_detailed = AsyncMock(side_effect=[
        ({"ALGO-USDT": D("100")}, {}), ({"ALGO-USDT": D("0")}, {}), GatewayError("rate limited"),
    ])
    svc = service(gateway_factory=lambda *_: gw)
    first = await svc.get_portfolio_snapshot(force_refresh=True)
    assert first.pairs[0].borrow_available_base == "100"
    assert await svc.get_portfolio_snapshot(force_refresh=False) is first
    assert gw.get_max_loan_detailed.await_count == 1
    second = await svc.get_portfolio_snapshot(force_refresh=True)
    assert second.pairs[0].borrow_inventory_status == "zero"
    third = await svc.get_portfolio_snapshot(force_refresh=True)
    assert third.pairs[0].borrow_available_base is None
    assert third.pairs[0].borrow_inventory_status == "unknown"
    assert third.pairs[0].spot_liability_base == "10"  # Failure leaves the holdings view usable.
