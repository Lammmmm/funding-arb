"""Tests for V2 conservative yield, 4-mode breakeven, basis stress, extreme stress, and 3-zone ranking."""

from decimal import Decimal

import httpx
from okx_test_transport import OkxMockTransport
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import AccountMode, ArbDirection, BorrowStatus, InstrumentType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountFeeRates,
    AccountHealth,
    FundingHistoryPoint,
    OrderBookSnapshot,
    PerpPositionSnapshot,
    PriceLevel,
    PremiumPoint,
    SpotBalanceSnapshot,
)
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.capital import run_extreme_stress_suite
from funding_arb.strategy.funding_analysis import (
    analyze_funding_dynamics,
    compute_breakeven_scenarios,
    compute_conservative_yield,
    estimate_maker_taker_costs,
    summarize_funding_window,
    summarize_funding_window_hours,
)
from funding_arb.strategy.premium import compute_basis_analytics, compute_basis_pnl_usdt
from funding_arb.strategy.scanner import scan_v2_okx_opportunities


def test_conservative_yield_and_four_mode_breakeven_never_show_fake_zero_days() -> None:
    now_ms = 1_700_000_000_000
    pts: list[FundingHistoryPoint] = []
    # Build 72 hourly settlements (3 days) where rate decays from -0.002 to -0.0005
    for i in range(72):
        ts = now_ms - (72 - i) * 3600 * 1000
        rate = Decimal("-0.0020") if i < 36 else Decimal("-0.0005")
        pts.append(FundingHistoryPoint(symbol="SOL-USDT-SWAP", funding_rate=rate, realized_rate=rate, funding_ts_ms=ts))

    dyn = analyze_funding_dynamics(pts, direction=ArbDirection.NEGATIVE)
    assert dyn.meets_min_coverage is True
    assert dyn.history_coverage_hours >= Decimal("71")
    assert dyn.decay_rate_pct_per_day is not None and dyn.decay_rate_pct_per_day < Decimal("0")

    w6h = summarize_funding_window_hours(
        pts, window="6h", window_hours=Decimal("6"),
        direction=ArbDirection.NEGATIVE, borrow_apr_pct=Decimal("10"),
        default_interval_hours=Decimal("1"), ref_ts_ms=now_ms,
    )
    w1d = summarize_funding_window(
        pts, window="1d", window_days=1,
        direction=ArbDirection.NEGATIVE, borrow_apr_pct=Decimal("10"),
        default_interval_hours=Decimal("1"), ref_ts_ms=now_ms,
    )
    w3d = summarize_funding_window(
        pts, window="3d", window_days=3,
        direction=ArbDirection.NEGATIVE, borrow_apr_pct=Decimal("10"),
        default_interval_hours=Decimal("1"), ref_ts_ms=now_ms,
    )
    assert w6h.settlement_count > 0

    yld = compute_conservative_yield(
        current_funding_rate=Decimal("-0.0005"),
        interval_hours=Decimal("1"),
        direction=ArbDirection.NEGATIVE,
        borrow_apr_pct=Decimal("10"),
        borrow_rate_confirmed=True,
        windows=[w1d, w3d],
        persistence_discount=Decimal("0.7"),
        equity_leverage=Decimal("2"),
    )
    assert yld.conservative_net_apr_pct is not None
    assert yld.instant_net_apr_pct is not None
    assert yld.conservative_net_apr_pct < yld.instant_net_apr_pct
    assert yld.capital_roe_pct == yld.conservative_net_apr_pct * Decimal("2")

    # Unknown borrow rate -> returns None conservative APR
    yld_unk = compute_conservative_yield(
        current_funding_rate=Decimal("-0.0005"),
        interval_hours=Decimal("1"),
        direction=ArbDirection.NEGATIVE,
        borrow_apr_pct=None,
        borrow_rate_confirmed=False,
        windows=[w1d, w3d],
    )
    assert yld_unk.conservative_net_apr_pct is None

    # 4-mode breakeven: even when entry discount > round-trip fees, pure_funding_breakeven_days > 0
    spot_book = OrderBookSnapshot(
        venue=VenueId.OKX, symbol="SOL-USDT",
        bids=(PriceLevel(Decimal("100.00"), Decimal("50")),),
        asks=(PriceLevel(Decimal("100.10"), Decimal("50")),),
    )
    perp_book = OrderBookSnapshot(
        venue=VenueId.OKX, symbol="SOL-USDT-SWAP",
        bids=(PriceLevel(Decimal("99.50"), Decimal("50")),),
        asks=(PriceLevel(Decimal("99.60"), Decimal("50")),),
    )
    cost = estimate_maker_taker_costs(
        direction=ArbDirection.NEGATIVE,
        maker_leg="spot",  # type: ignore[arg-type]
        notional_usdt=Decimal("2000"),
        slice_usdt=Decimal("500"),
        spot_book=spot_book,
        perp_book=perp_book,
        fee_rates=AccountFeeRates(Decimal("8"), Decimal("10"), Decimal("2"), Decimal("5")),
    )
    scenarios = compute_breakeven_scenarios(
        current_funding_rate=Decimal("-0.0005"),
        interval_hours=Decimal("1"),
        direction=ArbDirection.NEGATIVE,
        borrow_apr_pct=Decimal("10"),
        windows=[w6h, w1d, w3d],
        cost_estimate=cost,
    )
    cur = scenarios[0]
    assert cur.pure_funding_breakeven_days is not None and cur.pure_funding_breakeven_days > Decimal("0")
    assert cur.basis_unchanged_breakeven_days == cur.pure_funding_breakeven_days
    assert cur.basis_converge_projected_days == Decimal("0")
    assert "非无风险0天回本" in cur.basis_converge_note
    assert cur.basis_stress_breakeven_days is not None and cur.basis_stress_breakeven_days > cur.pure_funding_breakeven_days


def test_basis_pnl_analytics_and_extreme_stress_suite() -> None:
    # Basis PnL formula: Q * [(close_perp - close_spot) - (open_perp - open_spot)]
    pnl = compute_basis_pnl_usdt(
        qty_base=Decimal("10"),
        open_spot_price=Decimal("100"),
        open_perp_price=Decimal("99"),
        close_spot_price=Decimal("105"),
        close_perp_price=Decimal("105"),
        direction=ArbDirection.NEGATIVE,
    )
    assert pnl == Decimal("10")

    pts = tuple(
        PremiumPoint(
            ts_ms=1_700_000_000_000 + i * 3600_000,
            spot_price=Decimal("100"),
            perp_price=Decimal("99.5") if i % 2 == 0 else Decimal("100.2"),
            premium_rate=(Decimal("-0.005") if i % 2 == 0 else Decimal("0.002")),
        )
        for i in range(48)
    )
    ba = compute_basis_analytics(
        pts,
        current_rate=Decimal("-0.005"),
        notional_usdt=Decimal("10000"),
        direction=ArbDirection.NEGATIVE,
        daily_net_profit_usdt=Decimal("20"),
    )
    assert [s.shock_pct for s in ba.stress_scenarios] == [
        Decimal("1"), Decimal("3"), Decimal("5"), Decimal("10"), Decimal("20")
    ]
    assert ba.stress_scenarios[-1].estimated_loss_usdt == Decimal("2000")

    # 7 extreme stress scenarios
    health = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=Decimal("10000"),
        available_margin_usd=Decimal("6000"),
        maintenance_margin_usd=Decimal("500"),
        margin_ratio=Decimal("20"),
        adjusted_equity_usd=Decimal("10000"),
        initial_margin_usd=Decimal("4000"),
    )
    balances = {
        "USDT": SpotBalanceSnapshot(VenueId.OKX, "USDT", Decimal("10000"), Decimal("10000"), Decimal("0"), equity_usd=Decimal("10000")),
        "SOL": SpotBalanceSnapshot(VenueId.OKX, "SOL", Decimal("-50"), Decimal("0"), Decimal("50"), equity_usd=Decimal("-5000")),
    }
    positions = [
        PerpPositionSnapshot(
            venue=VenueId.OKX, symbol="SOL-USDT-SWAP", base_ccy="SOL", quote_ccy="USDT",
            position_base=Decimal("50"), mark_price=Decimal("100"), notional_usd=Decimal("5000"),
            maintenance_margin_usd=Decimal("100"),
        )
    ]
    suite = run_extreme_stress_suite(
        venue=VenueId.OKX,
        account_mode=AccountMode.UNIFIED_MULTI_CCY,
        health=health,
        balances=balances,
        swap_positions=positions,
        current_funding_daily_usd=Decimal("15"),
    )
    keys = {row["key"] for row in suite}
    assert {
        "price_plus_100",
        "price_plus_300",
        "price_minus_80",
        "basis_shock_10",
        "basis_shock_20",
        "funding_zero_or_flip",
        "borrow_5x_spike",
        "single_leg_adl_or_forced_repay",
    }.issubset(keys)


@pytest.mark.asyncio
async def test_v2_scanner_ranks_by_executable_daily_profit_over_raw_apr() -> None:
    """
    Section 2.2 canonical example:
    - A (AAA-USDT-SWAP): 1000% APR, borrowable=0 -> waiting_borrow
    - B (BBB-USDT-SWAP): 300% APR, borrowable=500U -> executable (smaller daily profit)
    - C (CCC-USDT-SWAP): 100% APR, borrowable=20000U -> executable #1 (largest daily profit)
    """
    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = dict(request.url.params)
        if path == "/api/v5/public/instruments":
            it = q.get("instType")
            if it == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": [
                    {"instId": "AAA-USDT-SWAP", "settleCcy": "USDT", "ctValCcy": "AAA", "state": "live"},
                    {"instId": "BBB-USDT-SWAP", "settleCcy": "USDT", "ctValCcy": "BBB", "state": "live"},
                    {"instId": "CCC-USDT-SWAP", "settleCcy": "USDT", "ctValCcy": "CCC", "state": "live"},
                    {"instId": "NOS-USDT-SWAP", "settleCcy": "USDT", "ctValCcy": "NOS", "state": "live"},
                ]})
            if it in {"SPOT", "MARGIN"}:
                rows = [
                    {"instId": "AAA-USDT", "quoteCcy": "USDT", "state": "live"},
                    {"instId": "BBB-USDT", "quoteCcy": "USDT", "state": "live"},
                    {"instId": "CCC-USDT", "quoteCcy": "USDT", "state": "live"},
                ]
                if it == "SPOT":
                    rows.append({"instId": "NOS-USDT", "quoteCcy": "USDT", "state": "live"})
                return httpx.Response(200, json={"code": "0", "data": rows})
        if path == "/api/v5/market/tickers":
            it = q.get("instType")
            if it == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": [
                    {"instId": "AAA-USDT-SWAP", "instType": "SWAP", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "5000000"},
                    {"instId": "BBB-USDT-SWAP", "instType": "SWAP", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "5000000"},
                    {"instId": "CCC-USDT-SWAP", "instType": "SWAP", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "5000000"},
                    {"instId": "NOS-USDT-SWAP", "instType": "SWAP", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "5000000"},
                ]})
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": "AAA-USDT", "instType": "SPOT", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "50000000"},
                {"instId": "BBB-USDT", "instType": "SPOT", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "50000000"},
                {"instId": "CCC-USDT", "instType": "SPOT", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "50000000"},
                {"instId": "NOS-USDT", "instType": "SPOT", "last": "10", "bidPx": "9.99", "askPx": "10.01", "volCcy24h": "50000000"},
            ]})
        if path == "/api/v5/public/funding-rate":
            # 1000% APR ~ -0.009132/8h; 300% ~ -0.002740/8h; 100% ~ -0.0009132/8h
            import time as _t
            cur_ms = int(_t.time() * 1000)
            ts = str(cur_ms)
            nxt = str(cur_ms + 28800000)
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": "AAA-USDT-SWAP", "fundingRate": "-0.009132", "fundingTime": ts, "nextFundingTime": nxt},
                {"instId": "BBB-USDT-SWAP", "fundingRate": "-0.002740", "fundingTime": ts, "nextFundingTime": nxt},
                {"instId": "CCC-USDT-SWAP", "fundingRate": "-0.0009132", "fundingTime": ts, "nextFundingTime": nxt},
                {"instId": "NOS-USDT-SWAP", "fundingRate": "-0.005000", "fundingTime": ts, "nextFundingTime": nxt},
            ]})
        if path == "/api/v5/public/funding-rate-history":
            import time as _t
            cur_ms = int(_t.time() * 1000)
            inst = q.get("instId")
            rate_map = {
                "AAA-USDT-SWAP": "-0.009132",
                "BBB-USDT-SWAP": "-0.002740",
                "CCC-USDT-SWAP": "-0.0009132",
                "NOS-USDT-SWAP": "-0.005000",
            }
            r = rate_map.get(inst, "-0.001")
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": inst, "fundingRate": r, "realizedRate": r, "fundingTime": str(cur_ms - i * 28800000)}
                for i in range(10)
            ]})
        if path == "/api/v5/public/interest-rate-loan-quota":
            return httpx.Response(200, json={"code": "0", "data": [{"basic": [
                {"ccy": "AAA", "rate": "0.0001", "quota": "1000"},
                {"ccy": "BBB", "rate": "0.0001", "quota": "1000"},
                {"ccy": "CCC", "rate": "0.0001", "quota": "5000"},
                {"ccy": "NOS", "rate": "0.0001", "quota": "1000"},
            ]}]})
        if path == "/api/v5/account/interest-limits":
            return httpx.Response(200, json={"code": "0", "data": [{"records": [
                {"ccy": "AAA", "rate": "0.0001", "loanQuota": "1000", "surplusLmt": "1000", "usedLmt": "0"},
                {"ccy": "BBB", "rate": "0.0001", "loanQuota": "1000", "surplusLmt": "1000", "usedLmt": "0"},
                {"ccy": "CCC", "rate": "0.0001", "loanQuota": "5000", "surplusLmt": "5000", "usedLmt": "0"},
            ]}]})
        if path == "/api/v5/account/max-loan":
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": "AAA-USDT", "side": "sell", "maxLoan": "0"},
                {"instId": "BBB-USDT", "side": "sell", "maxLoan": "50"},     # 500 U
                {"instId": "CCC-USDT", "side": "sell", "maxLoan": "2000"},   # 20,000 U
            ]})
        if path == "/api/v5/account/config":
            return httpx.Response(200, json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": True, "stgyType": "0", "level": "Lv1"}]})
        if path == "/api/v5/account/risk-state":
            return httpx.Response(200, json={"code": "0", "data": [{"atRisk": "false"}]})
        return httpx.Response(200, json={"code": "0", "data": []})

    transport = OkxMockTransport(_handler)
    pub_gw = OkxExchangeGateway(ExchangeConfig(), ExchangeCredentials("", "", simulated=False), AsyncEventBus(), http_transport=transport)
    auth_gw = OkxExchangeGateway(ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=False), AsyncEventBus(), http_transport=transport)
    await pub_gw.connect()
    await auth_gw.connect()
    try:
        res = await scan_v2_okx_opportunities(
            pub_gw,
            auth_gateway=auth_gw,
            target_notional_usdt=Decimal("20000"),
            single_exec_max_usdt=Decimal("20000"),
            include_premium_history=False,
        )
        exec_syms = [x.symbol for x in res["executable"]]
        wait_syms = [x.symbol for x in res["waiting_borrow"]]
        non_syms = [x.symbol for x in res["non_executable"]]
        assert exec_syms == ["CCC-USDT-SWAP", "BBB-USDT-SWAP"]
        assert wait_syms == ["AAA-USDT-SWAP"]
        assert "NOS-USDT-SWAP" in non_syms
    finally:
        await pub_gw.close()
        await auth_gw.close()
