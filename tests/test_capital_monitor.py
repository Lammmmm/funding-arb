"""Unit and FastAPI integration tests for cross-margin capital safety & capacity monitor."""

from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from okx_test_transport import OkxMockTransport
import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import AccountMode, Environment, InstrumentType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountHealth,
    InstrumentMeta,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
)
from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
from funding_arb.gateways.binance.mapper import (
    parse_binance_classic_account_health,
    parse_binance_classic_balances,
    parse_binance_papi_account_health,
    parse_binance_papi_balances,
    parse_binance_um_position,
)
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.mapper import (
    parse_okx_account_health,
    parse_okx_balance_details,
    parse_okx_swap_position,
)
from funding_arb.risk.capital import (
    CapitalSizingParams,
    analyze_account_capital,
    validate_capital_sizing_params,
)
from funding_arb.server.app import create_app


def _make_okx_swap_meta(symbol: str = "ETH-USDT-SWAP", base: str = "ETH") -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=InstrumentType.PERP,
        base_ccy=base,
        quote_ccy="USDT",
        tick_size=Decimal("0.01"),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        is_contract=True,
        contract_val=Decimal("0.1"),
    )


def _make_binance_um_meta(symbol: str = "BTCUSDT", base: str = "BTC") -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.BINANCE,
        symbol=symbol,
        inst_type=InstrumentType.PERP,
        base_ccy=base,
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.001"),
        min_size=Decimal("0.001"),
        is_contract=False,
        contract_val=Decimal("1"),
    )


def test_okx_and_binance_mapper_margin_enrichment() -> None:
    # 1. OKX Multi-Currency Margin
    raw_okx = {
        "totalEq": "10000",
        "adjEq": "9200",
        "imr": "2500",
        "mmr": "600",
        "availEq": "6700",
        "ordFroz": "150",
        "notionalUsd": "18000",
        "upl": "-120",
        "isoEq": "0",
        "mgnRatio": "15.3333",
        "uTime": "1700000000000",
        "details": [
            {
                "ccy": "USDT",
                "eq": "7500",
                "cashBal": "7500",
                "liab": "0",
                "eqUsd": "7500",
                "disEq": "7500",
                "availBal": "5200",
                "availEq": "5200",
                "frozenBal": "300",
            },
            {
                "ccy": "SOL",
                "eq": "-10",
                "cashBal": "0",
                "liab": "10",
                "eqUsd": "-1500",
                "disEq": "-1500",
                "availBal": "0",
                "frozenBal": "0",
            },
        ],
    }
    health = parse_okx_account_health(raw_okx)
    assert health.adjusted_equity_usd == Decimal("9200")
    assert health.initial_margin_usd == Decimal("2500")
    assert health.order_frozen_margin_usd == Decimal("150")
    assert health.position_notional_usd == Decimal("18000")
    assert health.unrealized_pnl_usd == Decimal("-120")
    assert health.isolated_equity_usd == Decimal("0")
    assert health.margin_ratio == Decimal("15.3333")

    bals = parse_okx_balance_details(raw_okx)
    assert bals["USDT"].discount_equity_usd == Decimal("7500")
    assert bals["USDT"].available_balance_base == Decimal("5200")
    assert bals["USDT"].frozen_balance_base == Decimal("300")

    pos = parse_okx_swap_position(
        {
            "instId": "ETH-USDT-SWAP",
            "pos": "30",
            "posSide": "net",
            "avgPx": "3000",
            "markPx": "3100",
            "upl": "300",
            "lever": "3",
            "mgnMode": "cross",
            "notionalUsd": "9300",
            "imr": "3100",
            "mmr": "139.5",
            "liqPx": "1850.5",
            "uTime": "1700000001000",
        },
        _make_okx_swap_meta(),
    )
    assert pos is not None
    assert pos.notional_usd == Decimal("9300")
    assert pos.initial_margin_usd == Decimal("3100")
    assert pos.maintenance_margin_usd == Decimal("139.5")
    assert pos.liquidation_price == Decimal("1850.5")

    # 2. OKX Single-Currency Margin (acctLv=2) fallback
    raw_single = {
        "totalEq": "5000",
        "adjEq": "",
        "imr": "",
        "mmr": "",
        "mgnRatio": "",
        "availEq": "",
        "uTime": "1700000000000",
        "details": [
            {
                "ccy": "USDT",
                "eq": "5000",
                "eqUsd": "5000",
                "imr": "1000",
                "mmr": "200",
                "mgnRatio": "25.0",
                "availEq": "4000",
                "ordFrozen": "50",
            }
        ],
    }
    h_single = parse_okx_account_health(raw_single)
    assert h_single.adjusted_equity_usd == Decimal("5000")
    assert h_single.initial_margin_usd == Decimal("1000")
    assert h_single.maintenance_margin_usd == Decimal("200")
    assert h_single.margin_ratio == Decimal("25.0")
    assert h_single.available_margin_usd == Decimal("4000")
    assert h_single.order_frozen_margin_usd == Decimal("50")

    # 3. Binance PAPI & Classic mappers
    papi_h = parse_binance_papi_account_health(
        {
            "actualEquity": "25000",
            "accountEquity": "24000",
            "accountInitialMargin": "6000",
            "accountMaintMargin": "1000",
            "totalAvailableBalance": "18000",
            "uniMMR": "24.0",
            "updateTime": 1700000000000,
        }
    )
    assert papi_h.total_equity_usd == Decimal("25000")
    assert papi_h.adjusted_equity_usd == Decimal("24000")
    assert papi_h.initial_margin_usd == Decimal("6000")
    assert papi_h.maintenance_margin_usd == Decimal("1000")

    papi_bals = parse_binance_papi_balances(
        [
            {
                "asset": "USDT",
                "crossMarginAsset": "10000",
                "crossMarginFree": "8500",
                "crossMarginBorrowed": "0",
                "crossMarginInterest": "0",
                "umWalletBalance": "5000",
                "totalWalletBalance": "15000",
            }
        ]
    )
    assert papi_bals["USDT"].available_balance_base == Decimal("8500")

    classic_h = parse_binance_classic_account_health(
        {
            "totalMarginBalance": "8000",
            "availableBalance": "5500",
            "totalInitialMargin": "2500",
            "totalMaintMargin": "400",
            "totalOpenOrderInitialMargin": "120",
            "totalUnrealizedProfit": "45",
            "updateTime": 1700000000000,
        },
        spot_usdt_equity=Decimal("2000"),
    )
    assert classic_h.adjusted_equity_usd == Decimal("8000")
    assert classic_h.initial_margin_usd == Decimal("2500")
    assert classic_h.order_frozen_margin_usd == Decimal("120")
    assert classic_h.unrealized_pnl_usd == Decimal("45")

    classic_bals = parse_binance_classic_balances(
        {"balances": [{"asset": "USDT", "free": "1800", "locked": "200"}]},
        margin_raw=None,
    )
    assert classic_bals["USDT"].available_balance_base == Decimal("1800")
    assert classic_bals["USDT"].frozen_balance_base == Decimal("200")

    bn_pos = parse_binance_um_position(
        {
            "symbol": "BTCUSDT",
            "positionAmt": "-0.1",
            "entryPrice": "60000",
            "markPrice": "60500",
            "unRealizedProfit": "-50",
            "leverage": "3",
            "marginType": "cross",
            "notional": "-6050",
            "initialMargin": "2016.67",
            "maintMargin": "30.25",
            "liquidationPrice": "88000",
            "updateTime": 1700000000000,
        },
        _make_binance_um_meta(),
    )
    assert bn_pos is not None
    assert bn_pos.notional_usd == Decimal("6050")
    assert bn_pos.initial_margin_usd == Decimal("2016.67")
    assert bn_pos.maintenance_margin_usd == Decimal("30.25")
    assert bn_pos.liquidation_price == Decimal("88000")


def test_capital_closed_form_math_negative_and_positive_bottlenecks() -> None:
    # Account with $10,000 totalEq, $9,000 adjEq (haircut $1,000), $6,000 avail, $3,000 IMR, $1,000 MMR
    health = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=Decimal("10000"),
        adjusted_equity_usd=Decimal("9000"),
        available_margin_usd=Decimal("6000"),
        initial_margin_usd=Decimal("3000"),
        maintenance_margin_usd=Decimal("1000"),
        margin_ratio=Decimal("9.00"),
    )
    balances = {
        "USDT": SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy="USDT",
            equity_base=Decimal("9000"),
            cash_balance_base=Decimal("9000"),
            liability_base=Decimal("0"),
            equity_usd=Decimal("9000"),
            available_balance_base=Decimal("4200"),
        ),
        "ALGO": SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy="ALGO",
            equity_base=Decimal("-10000"),
            cash_balance_base=Decimal("0"),
            liability_base=Decimal("10000"),
            equity_usd=Decimal("-2000"),
        ),
    }
    positions = [
        PerpPositionSnapshot(
            venue=VenueId.OKX,
            symbol="ALGO-USDT-SWAP",
            base_ccy="ALGO",
            quote_ccy="USDT",
            position_base=Decimal("10000"),
            avg_price=Decimal("0.20"),
            mark_price=Decimal("0.20"),
            leverage=Decimal("3"),
            notional_usd=Decimal("2000"),
            maintenance_margin_usd=Decimal("30"),
        )
    ]

    params = CapitalSizingParams(
        target_margin_ratio=Decimal("2.00"),
        planned_perp_leverage=Decimal("3"),
        planned_margin_leverage=Decimal("3"),
        reserve_margin_pct=Decimal("10"),
        spot_collateral_discount=Decimal("0"),  # small-cap altcoin zero collateral
        assumed_perp_mmr_pct=Decimal("1.5"),
        assumed_margin_mmr_pct=Decimal("5.0"),
        stress_price_move_pct=Decimal("30"),
        stress_basis_shock_pct=Decimal("2"),
    )

    snap = analyze_account_capital(
        venue=VenueId.OKX,
        account_mode=AccountMode.UNIFIED_MULTI_CCY,
        health=health,
        balances=balances,
        swap_positions=positions,
        params=params,
        active_open_tasks_remaining_usdt=Decimal("600"),
    )

    assert snap.safety_level == "safe"
    assert snap.collateral_haircut_usd == Decimal("1000")
    assert snap.collateral_ratio_pct == Decimal("90")
    assert snap.reserve_margin_usd == Decimal("900")  # 10% of 9000 adjEq
    assert snap.deployable_margin_usd == Decimal("5100")  # 6000 - 900
    assert snap.free_usdt_usd == Decimal("4200")
    assert snap.total_arb_notional_usd == Decimal("2000")
    assert snap.abs_net_delta_usd == Decimal("0")

    # Negative Arb:
    # r_imr = 1/3 + 1/3 = 2/3 -> cap_imr = 5100 / (2/3) = 7650
    # cap_mmr = (9000 - 2*1000) / (2 * 0.065) = 7000 / 0.13 = 53846.15...
    # Positive Arb:
    # spot_collateral_discount=0 => h=1.0, c_avail=1 + 1/3 = 4/3 -> cap_imr = 5100 / (4/3) = 3825
    # cap_cash = 4200 -> bottleneck for positive arb is imr_margin (3825 < 4200)!
    assert snap.negative_capacity.bottleneck_key == "imr_margin"
    assert abs(snap.negative_capacity.gross_max_new_usdt - Decimal("7650")) < Decimal("0.0001")
    assert abs(snap.negative_capacity.net_max_new_usdt - Decimal("7050")) < Decimal("0.0001")

    assert snap.positive_capacity.bottleneck_key == "imr_margin"
    assert abs(snap.positive_capacity.gross_max_new_usdt - Decimal("3825")) < Decimal("0.0001")
    assert abs(snap.positive_capacity.net_max_new_usdt - Decimal("3225")) < Decimal("0.0001")

    # Now raise available margin high enough so Positive Arb is capped by free USDT cash (4200)
    health_high_avail = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=Decimal("10000"),
        adjusted_equity_usd=Decimal("9000"),
        available_margin_usd=Decimal("8000"),
        initial_margin_usd=Decimal("1000"),
        maintenance_margin_usd=Decimal("200"),
        margin_ratio=Decimal("45"),
    )
    snap_cash = analyze_account_capital(
        venue=VenueId.OKX,
        account_mode=AccountMode.UNIFIED_MULTI_CCY,
        health=health_high_avail,
        balances=balances,
        swap_positions=positions,
        params=params,
    )
    assert snap_cash.positive_capacity.bottleneck_key == "usdt_cash"
    assert snap_cash.positive_capacity.gross_max_new_usdt == Decimal("4200")


def test_capital_safety_levels_flat_account_and_deleverage() -> None:
    # 1. Flat zero-position account (margin_ratio=None, mmr=0) -> no division errors
    flat_health = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=Decimal("5000"),
        available_margin_usd=Decimal("5000"),
        maintenance_margin_usd=Decimal("0"),
        margin_ratio=None,
    )
    flat_snap = analyze_account_capital(
        venue=VenueId.OKX,
        account_mode=AccountMode.UNIFIED_MULTI_CCY,
        health=flat_health,
        balances={
            "USDT": SpotBalanceSnapshot(
                venue=VenueId.OKX,
                ccy="USDT",
                equity_base=Decimal("5000"),
                cash_balance_base=Decimal("5000"),
                liability_base=Decimal("0"),
                equity_usd=Decimal("5000"),
                available_balance_base=Decimal("5000"),
            )
        },
        swap_positions=[],
    )
    assert flat_snap.safety_level == "safe"
    assert flat_snap.margin_ratio is None
    assert flat_snap.max_survivable_pump_pct is None
    assert flat_snap.negative_capacity.gross_max_new_usdt > Decimal("0")
    assert flat_snap.positive_capacity.gross_max_new_usdt > Decimal("0")

    # 2. Critical / Below target margin ratio account -> suggests deleverage & 0 capacity
    crit_health = AccountHealth(
        venue=VenueId.BINANCE,
        total_equity_usd=Decimal("10000"),
        adjusted_equity_usd=Decimal("9000"),
        available_margin_usd=Decimal("200"),
        initial_margin_usd=Decimal("8800"),
        maintenance_margin_usd=Decimal("7500"),
        margin_ratio=Decimal("1.20"),
    )
    crit_snap = analyze_account_capital(
        venue=VenueId.BINANCE,
        account_mode=AccountMode.PORTFOLIO_MARGIN,
        health=crit_health,
        balances={},
        swap_positions=[
            PerpPositionSnapshot(
                venue=VenueId.BINANCE,
                symbol="BTCUSDT",
                base_ccy="BTC",
                quote_ccy="USDT",
                position_base=Decimal("-0.5"),
                mark_price=Decimal("60000"),
                notional_usd=Decimal("30000"),
            )
        ],
    )
    assert crit_snap.liquidation_margin_ratio == Decimal("1.05")
    assert crit_snap.safety_level == "critical"
    assert crit_snap.suggested_deleverage_usdt > Decimal("0")
    assert crit_snap.negative_capacity.net_max_new_usdt == Decimal("0")
    assert crit_snap.positive_capacity.net_max_new_usdt == Decimal("0")


def test_capital_empirical_mmr_inference_and_param_validation() -> None:
    health = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=Decimal("20000"),
        adjusted_equity_usd=Decimal("20000"),
        available_margin_usd=Decimal("15000"),
        initial_margin_usd=Decimal("5000"),
        maintenance_margin_usd=Decimal("1100"),
        margin_ratio=Decimal("18.18"),
    )
    balances = {
        "USDT": SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy="USDT",
            equity_base=Decimal("20000"),
            cash_balance_base=Decimal("20000"),
            liability_base=Decimal("0"),
            equity_usd=Decimal("20000"),
            available_balance_base=Decimal("15000"),
        ),
        "ETH": SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy="ETH",
            equity_base=Decimal("-4"),
            cash_balance_base=Decimal("0"),
            liability_base=Decimal("4"),
            equity_usd=Decimal("-10000"),
        ),
    }
    positions = [
        PerpPositionSnapshot(
            venue=VenueId.OKX,
            symbol="ETH-USDT-SWAP",
            base_ccy="ETH",
            quote_ccy="USDT",
            position_base=Decimal("4"),
            mark_price=Decimal("2500"),
            notional_usd=Decimal("10000"),
            maintenance_margin_usd=Decimal("200"),
        )
    ]
    snap = analyze_account_capital(
        venue=VenueId.OKX,
        account_mode=AccountMode.UNIFIED_MULTI_CCY,
        health=health,
        balances=balances,
        swap_positions=positions,
    )
    # 200 / 10000 = 2.0%, (1100 - 200) / 10000 = 9.0%
    assert snap.mmr_rate_source == "empirical"
    assert snap.effective_perp_mmr_pct == Decimal("2.0")
    assert snap.effective_margin_mmr_pct == Decimal("9.0")

    with pytest.raises(ValueError):
        validate_capital_sizing_params(CapitalSizingParams(target_margin_ratio=Decimal("1.05")))
    with pytest.raises(ValueError):
        validate_capital_sizing_params(CapitalSizingParams(planned_perp_leverage=Decimal("25")))
    with pytest.raises(ValueError):
        validate_capital_sizing_params(CapitalSizingParams(spot_collateral_discount=Decimal("1.2")))


def test_fastapi_account_capital_endpoints_okx_and_binance(tmp_path: Path) -> None:
    def _okx_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v5/account/balance":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "totalEq": "12000",
                            "adjEq": "11400",
                            "imr": "3000",
                            "mmr": "600",
                            "availEq": "8400",
                            "ordFroz": "100",
                            "mgnRatio": "19.0",
                            "uTime": "1700000000000",
                            "details": [
                                {
                                    "ccy": "USDT",
                                    "eq": "10000",
                                    "cashBal": "10000",
                                    "liab": "0",
                                    "eqUsd": "10000",
                                    "availBal": "7000",
                                    "frozenBal": "100",
                                }
                            ],
                        }
                    ],
                },
            )
        if path == "/api/v5/account/positions":
            return httpx.Response(200, json={"code": "0", "data": []})
        raise AssertionError(f"Unexpected OKX mock request: {request.method} {path}")

    okx_transport = OkxMockTransport(_okx_handler)

    def _okx_gw_factory(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> OkxExchangeGateway:
        return OkxExchangeGateway(cfg, creds, bus, http_transport=okx_transport)

    app = create_app(
        venue=VenueId.OKX,
        db_path=tmp_path / "okx_cap.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=_okx_gw_factory,
        portfolio_gateway_factory=_okx_gw_factory,
        dashboard_token="secret-tok",
    )

    with TestClient(app) as client:
        # Unauthenticated request (before cookie is set) -> 401
        unauth_resp = client.get("/api/account/capital")
        assert unauth_resp.status_code == 401

        # HTML renders new capital monitor panel
        html_resp = client.get("/?token=secret-tok")
        assert html_resp.status_code == 200
        assert 'id="capital-monitor-panel"' in html_resp.text

        # Authenticated request with preset params
        headers = {"X-Dashboard-Token": "secret-tok"}
        cap_resp = client.get(
            "/api/account/capital?target_margin_ratio=1.50&reserve_margin_pct=5&stress_price_move_pct=20",
            headers=headers,
        )
        assert cap_resp.status_code == 200, cap_resp.text
        cap = cap_resp.json()
        assert cap["venue"] == "okx"
        assert cap["safety_level"] == "safe"
        assert Decimal(cap["adjusted_equity_usd"]) == Decimal("11400.00")
        assert Decimal(cap["initial_margin_usd"]) == Decimal("3000.00")
        assert Decimal(cap["free_usdt_usd"]) == Decimal("7000.00")
        assert Decimal(cap["negative_capacity"]["net_max_new_usdt"]) > Decimal("0")
        assert Decimal(cap["positive_capacity"]["net_max_new_usdt"]) > Decimal("0")

        # Invalid numeric parameter -> 400
        bad_resp = client.get(
            "/api/account/capital?target_margin_ratio=0.90",
            headers=headers,
        )
        assert bad_resp.status_code == 400

    # Unconfigured credentials -> graceful response without crash
    app_nokey = create_app(
        venue=VenueId.BINANCE,
        db_path=tmp_path / "bn_nokey.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=True),
        dashboard_token="",
    )
    with TestClient(app_nokey) as client_nk:
        nk_resp = client_nk.get("/api/account/capital")
        assert nk_resp.status_code == 200
        nk = nk_resp.json()
        assert nk["credentials_configured"] is False
        assert nk["safety_level"] == "unknown"
        assert nk["error"] is not None

    # Binance PAPI integration check
    def _bn_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/papi/v1/account":
            return httpx.Response(
                200,
                json={
                    "actualEquity": "20000",
                    "accountEquity": "19500",
                    "accountInitialMargin": "4000",
                    "accountMaintMargin": "800",
                    "totalAvailableBalance": "15500",
                    "uniMMR": "24.375",
                    "updateTime": 1700000000000,
                },
            )
        if path == "/papi/v1/balance":
            return httpx.Response(
                200,
                json=[
                    {
                        "asset": "USDT",
                        "crossMarginAsset": "12000",
                        "crossMarginFree": "11000",
                        "crossMarginBorrowed": "0",
                        "crossMarginInterest": "0",
                        "umWalletBalance": "8000",
                        "totalWalletBalance": "20000",
                    }
                ],
            )
        if path == "/papi/v1/um/positionRisk":
            return httpx.Response(200, json=[])
        raise AssertionError(f"Unexpected Binance mock request: {request.method} {path}")

    bn_transport = httpx.MockTransport(_bn_handler)

    def _bn_gw_factory(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> BinanceExchangeGateway:
        return BinanceExchangeGateway(cfg, creds, bus, http_transport=bn_transport)

    app_bn = create_app(
        venue=VenueId.BINANCE,
        account_mode=AccountMode.PORTFOLIO_MARGIN,
        db_path=tmp_path / "bn_cap.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("bn_k", "bn_s", simulated=True),
        gateway_factory=_bn_gw_factory,
        portfolio_gateway_factory=_bn_gw_factory,
        dashboard_token="",
    )
    with TestClient(app_bn) as client_bn:
        bn_resp = client_bn.get("/api/account/capital")
        assert bn_resp.status_code == 200, bn_resp.text
        bn = bn_resp.json()
        assert bn["venue"] == "binance"
        assert bn["liquidation_margin_ratio"] == "1.05"
        assert bn["account_mode_label"] == "统一账户 PAPI"
        assert Decimal(bn["free_usdt_usd"]) == Decimal("11000.00")
        assert Decimal(bn["negative_capacity"]["net_max_new_usdt"]) > Decimal("0")


@pytest.mark.parametrize('live', [False, True])
def test_capital_active_open_tasks_deduction_via_api(tmp_path: Path, live) -> None:
    from funding_arb.server.app import _compute_active_open_tasks_remaining_usdt
    from funding_arb.server.schemas import TaskSnapshotResponse

    active_open = TaskSnapshotResponse(
        task_id="t-open-1",
        venue="okx",
        env="demo",
        spot_symbol="BTC-USDT",
        perp_symbol="BTC-USDT-SWAP",
        symbol_base="BTC",
        symbol_quote="USDT",
        direction="negative",
        action="open",
        maker_leg="spot",
        state="RUNNING",
        is_active=True,
        is_terminal=False,
        can_resume=False,
        can_create_close=False,
        target_notional_usdt="1000",
        target_display="1000 USDT",
        progress_pct="40.00",
        gross_maker_filled_base="0.005",
        maker_filled_notional_usdt="400",
        gross_taker_filled_base="0.005",
        taker_filled_notional_usdt="400",
        unhedged_net_base="0",
        in_flight_hedge_base="0",
        projected_unhedged_base="0",
        total_fees_by_ccy={},
        fill_count=1,
        updated_ts_ms=1700000000000,
    )
    active_close = active_open.model_copy(
        update={"task_id": "t-close-1", "action": "close"}
    )
    assert _compute_active_open_tasks_remaining_usdt([active_open, active_close]) == Decimal("600")

    def _okx_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/balance":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "totalEq": "12000",
                            "adjEq": "12000",
                            "imr": "2000",
                            "mmr": "400",
                            "availEq": "10000",
                            "mgnRatio": "30.0",
                            "details": [
                                {"ccy": "USDT", "eq": "10000", "cashBal": "10000", "availBal": "8000"}
                            ],
                        }
                    ],
                },
            )
        if request.url.path == "/api/v5/account/positions":
            return httpx.Response(200, json={"code": "0", "data": []})
        raise AssertionError(f"Unexpected request: {request.url.path}")

    transport = OkxMockTransport(_okx_handler)

    def _gw_factory(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> OkxExchangeGateway:
        return OkxExchangeGateway(cfg, creds, bus, http_transport=transport)

    app = create_app(
        venue=VenueId.OKX,
        db_path=tmp_path / "okx_active.sqlite3",
        server_env=Environment.LIVE if live else Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=not live),
        gateway_factory=_gw_factory,
        portfolio_gateway_factory=_gw_factory,
        dashboard_token="",
    )

    with TestClient(app) as client:
        base_cap = client.get("/api/account/capital").json()
        assert Decimal(base_cap["active_open_tasks_remaining_usdt"]) == Decimal("0.00")

        async def _fake_list_tasks() -> list[TaskSnapshotResponse]:
            return [active_open, active_close]

        app.state.runtimes[VenueId.OKX].supervisor.list_tasks = _fake_list_tasks  # type: ignore[method-assign]
        ded_cap = client.get("/api/account/capital?refresh=false").json()
        assert Decimal(ded_cap["active_open_tasks_remaining_usdt"]) == Decimal("600.00")
        assert Decimal(ded_cap["negative_capacity"]["net_max_new_usdt"]) == (
            Decimal(base_cap["negative_capacity"]["gross_max_new_usdt"]) - Decimal("600.00")
        )
        if live:
            from funding_arb.execution.market_snipe import MarketSnipeRequest
            rt = app.state.runtimes[VenueId.OKX]
            async def seed():
                await rt.market_snipe.create(MarketSnipeRequest(task_id='mstestuma', ccy='UMA',
                                                               target_notional_usdt=Decimal('1800')))
                rt.market_snipe.tasks['mstestuma'].control = 'run'  # No runner or live order.
                await rt.reservation_manager.restore_reservation('mstestuma', 'UMA', Decimal('1800'))
                await rt.reservation_manager.restore_reservation('t-open-1', 'BTC', Decimal('600'))
            client.portal.call(seed)
            capital = client.get('/api/account/capital?refresh=false&target_margin_ratio=1.5&reserve_margin_pct=5').json()
            assert Decimal(capital['params']['target_margin_ratio']) == Decimal('5.0')
            assert Decimal(capital['params']['reserve_margin_pct']) == Decimal('0')
            assert Decimal(capital['active_open_tasks_remaining_usdt']) == Decimal('2400')
            assert capital['execution_policy']['post_open'] == '5.0'
            assert capital['execution_policy']['busy_symbols'] == ['BTC', 'UMA']
            # The task and its manager reservation are counted together once.
            assert Decimal(capital['negative_capacity']['gross_max_new_usdt']) - Decimal(capital['negative_capacity']['net_max_new_usdt']) == Decimal('2400')
            rt.market_snipe.tasks['mstestuma'].control = 'pause'
