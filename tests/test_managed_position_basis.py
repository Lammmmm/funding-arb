"""Basis display uses audited remaining inventory and independent live leg quotes."""

from dataclasses import replace
from decimal import Decimal as D

import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    ArbDirection, Environment, InstrumentType, LegRole, LegType, OrderPurpose,
    OrderSide, OrderStatus, OrderType, VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    BorrowRateSnapshot, FundingSnapshot, OrderState, PerpPositionSnapshot,
    PersistedOrderRecord, SpotBalanceSnapshot, TickerPriceSnapshot, now_ms,
)
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.server.portfolio import OkxPortfolioService, _market_open_records
from funding_arb.server.position_basis import position_basis_fields
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.storage.state_store import SqliteStateStore
from test_portfolio_pair_detail import _capture_history, _DetailMockGateway


def order(leg, side, qty, price, ts=1):
    perp = leg == "perp"
    cid = f"{leg}-{side}-{ts}"
    return PersistedOrderRecord(
        "task", OrderState(
            cid, f"ex-{cid}", VenueId.OKX, "ALGO-USDT-SWAP" if perp else "ALGO-USDT",
            InstrumentType.PERP if perp else InstrumentType.MARGIN, OrderSide(side),
            OrderType.MARKET, None, D(qty), filled_qty_base=D(qty), avg_fill_price=D(price),
            status=OrderStatus.FILLED, created_ts_ms=ts, updated_ts_ms=ts,
        ), LegType.PERP if perp else LegType.SPOT, LegRole.TAKER, OrderPurpose.TAKER,
    )


def value(orders, *, direction=ArbDirection.NEGATIVE, spot="-10", perp="10", sp="100", pp="102"):
    return position_basis_fields(
        orders=orders, direction=direction, spot_qty=D(spot), perp_qty=D(perp),
        spot_price=D(sp) if sp else None, perp_price=D(pp) if pp else None,
    )


@pytest.mark.parametrize("direction,spot,perp,ss,ps,pnl", [
    (ArbDirection.NEGATIVE, "-10", "10", "sell", "buy", "30.0000"),
    (ArbDirection.POSITIVE, "10", "-10", "buy", "sell", "-30.0000"),
])
def test_direction_sign_and_distinct_live_prices(direction, spot, perp, ss, ps, pnl):
    result = value([order("spot", ss, "10", "100"), order("perp", ps, "10", "99")],
                   direction=direction, spot=spot, perp=perp)
    assert result["basis_floating_pnl_usd"] == pnl
    assert result["basis_pnl_scope"] == "full"


def test_small_price_precision_is_preserved_for_large_positions():
    result = value([
        order("spot", "sell", "1000000000", "0.0000000123"),
        order("perp", "buy", "1000000000", "0.0000000122"),
    ], spot="-1000000000", perp="1000000000", sp="0.0000000123", pp="0.0000000121")
    assert result["basis_floating_pnl_usd"] == "-0.1000"


def test_closed_cycle_and_duplicate_native_orders_do_not_pollute_new_entry():
    rows = [order("spot", "sell", "10", "200"), order("perp", "buy", "10", "180"),
            order("spot", "buy", "10", "300", 2), order("perp", "sell", "10", "250", 2),
            order("spot", "sell", "10", "100", 3), order("perp", "buy", "10", "99", 3)]
    # A different client alias still points to the same exchange order.
    rows.append(replace(rows[-1], order=replace(rows[-1].order, client_order_id="alias")))
    result = value(rows)
    assert result["basis_verified_qty_base"] == "10"
    assert result["basis_perp_open_price"] == "99"
    assert result["basis_floating_pnl_usd"] == "30.0000"


def test_partial_close_followed_by_addition_uses_remaining_weighted_cost():
    result = value([
        order("spot", "sell", "10", "100"), order("perp", "buy", "10", "99"),
        order("spot", "buy", "5", "130", 2), order("perp", "sell", "5", "120", 2),
        order("spot", "sell", "5", "200", 3), order("perp", "buy", "5", "190", 3),
    ], sp="160", pp="158")
    assert result["basis_spot_open_price"] == "150"
    assert result["basis_perp_open_price"] == "144.5"
    assert result["basis_floating_pnl_usd"] == "35.0000"


def test_partial_history_prices_only_verified_paired_quantity():
    result = value([order("spot", "sell", "7", "100"), order("perp", "buy", "5", "99")])
    assert result["basis_pnl_scope"] == "partial"
    assert result["basis_coverage_pct"] == "50.00"
    assert result["basis_verified_qty_base"] == "5"
    assert result["basis_floating_pnl_usd"] == "15.0000"


def test_unmatched_exposure_is_excluded_from_basis_pnl():
    result = value([order("spot", "sell", "12", "100"), order("perp", "buy", "10", "99")],
                   spot="-12", perp="10")
    assert result["basis_floating_pnl_usd"] == "30.0000"
    assert result["basis_paired_qty_base"] == result["basis_verified_qty_base"] == "10"
    assert result["basis_pnl_scope"] == "full"


@pytest.mark.parametrize("sp,pp", [(None, "102"), ("100", None), ("NaN", "102"), ("0", "102")])
def test_missing_quote_is_not_replaced_by_mark_or_zero(sp, pp):
    result = value([order("spot", "sell", "10", "100"), order("perp", "buy", "10", "99")],
                   sp=sp, pp=pp)
    assert result["basis_floating_pnl_usd"] is None
    assert "实时价格" in result["basis_pnl_note"]


def test_unknown_cost_and_real_zero_are_distinct():
    rows = [order("spot", "sell", "10", "100"), order("perp", "buy", "10", "0")]
    assert value(rows)["basis_floating_pnl_usd"] is None
    assert value([])["basis_floating_pnl_usd"] is None
    rows[-1] = order("perp", "buy", "10", "102")
    assert value(rows)["basis_floating_pnl_usd"] == "0.0000"
    assert value([], perp="0")["basis_pnl_scope"] == "unpaired"
    assert value(rows, spot="10")["basis_floating_pnl_usd"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_quote,broken_history", [(False, False), (True, False), (False, True)])
async def test_managed_positions_load_old_capture_fills_without_mutating_patrol(
    tmp_path, monkeypatch, missing_quote, broken_history,
):
    market = MarketSnipeStore(tmp_path / "capture.sqlite3")
    await market.initialize()
    await _capture_history(market, opened=now_ms() - 72 * 3600000,
                           spot_price="0.10000001", perp_price="0.09900002")
    legacy = SqliteStateStore(tmp_path / "legacy.sqlite3")
    await legacy.initialize()
    try:
        # A second store contains the same native orders with rounded snapshot prices.
        _, orders, _, _, _ = _market_open_records(await market.load_pair_history("ALGO"))
        for rec in orders:
            await legacy.save_order_record(replace(rec, order=replace(rec.order, avg_fill_price=D("9"))))

        class Gateway(_DetailMockGateway):
            async def get_tickers(self, inst_type):
                if missing_quote and inst_type == InstrumentType.SPOT:
                    return {}
                symbol = "ALGO-USDT" if inst_type == InstrumentType.SPOT else "ALGO-USDT-SWAP"
                return {symbol: TickerPriceSnapshot(
                    symbol=symbol, last=D("0.100") if inst_type == InstrumentType.SPOT else D("0.102"),
                    bid=None, ask=None,
                )}

        creds = ExchangeCredentials("k", "s", "p", simulated=False)
        gw = Gateway(
            ExchangeConfig(), creds, AsyncEventBus(),
            balances={"ALGO": SpotBalanceSnapshot(VenueId.OKX, "ALGO", D("-5000"), D("0"), D("5000"))},
            positions=[PerpPositionSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", "ALGO", "USDT",
                                           D("5000"), mark_price=D("0.5"))],
            funding=FundingSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", D("-0.001"), None, 0),
            borrow=BorrowRateSnapshot(VenueId.OKX, "ALGO", D("0.0001"), D("10000")),
            interest_bills=[], funding_bills=[],
        )
        svc = OkxPortfolioService(
            env=Environment.LIVE, simulated=False, credentials_provider=lambda: creds,
            gateway_factory=lambda *_: gw,
        )
        if broken_history:
            async def fail_history(*args):
                raise RuntimeError("audit unavailable")
            monkeypatch.setattr(market, "load_pair_history", fail_history)
        mgr = PositionRiskManager()
        rows = await svc.get_managed_positions(
            position_manager=mgr, state_store=legacy, market_snipe_store=market,
        )
        row = rows[0]
        assert mgr._entry_basis_by_ccy == {}
        assert not row["exit_signal"]
        if missing_quote or broken_history:
            assert row["basis_floating_pnl_usd"] is None
            assert row["estimated_net_exit_pnl_usd"] is None
        else:
            assert row["basis_floating_pnl_usd"] == "15.0000", row
            assert row["basis_spot_open_price"] == "0.10000001"
            assert row["basis_pnl_scope"] == "full"
            assert "开仓基差未获取" not in row["data_completeness_note"]
            assert row["basis_verified_qty_base"] == "5000"
    finally:
        await legacy.close()
