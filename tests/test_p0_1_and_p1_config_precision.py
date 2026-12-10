"""Regression tests for P0-1 (env safety), P1-1 (OKX borrow unit), P1-2 (IOC tick), P1-3 (target XOR)."""

import asyncio
import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from okx_test_transport import OkxMockTransport
import pytest
import yaml
from click.testing import CliRunner

import funding_arb.cli as cli_mod
from funding_arb.config.loader import (
    ExchangeCredentials,
    load_app_config,
    load_credentials,
    resolve_runtime_environment,
)
from funding_arb.config.schema import (
    AppConfig,
    ExchangeConfig,
    HedgingConfig,
    QuotingConfig,
    RiskConfig,
    SystemConfig,
    TaskTargetConfig,
)
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    PricingMode,
    TakerOrderMode,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import ConfigValidationError, PreTradeCheckError
from funding_arb.core.types import (
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FillEvent,
    FundingSnapshot,
    InstrumentMeta,
    LegSpec,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PriceLevel,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.hedger import TakerHedger, compute_aggressive_ioc_price
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.binance.mapper import build_binance_order_payload
from funding_arb.gateways.okx.constants import (
    OKX_DEMO_WS_PRIVATE_URL,
    OKX_DEMO_WS_PUBLIC_URL,
    OKX_WS_PRIVATE_URL,
    OKX_WS_PUBLIC_URL,
)
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.http_client import OkxHttpClient
from funding_arb.gateways.okx.mapper import build_okx_order_payload
from funding_arb.gateways.okx.ws_manager import OkxWsManager
from funding_arb.risk.pre_trade import PreTradeChecker
from funding_arb.strategy.quoter import MakerQuoter
from funding_arb.strategy.scanner import scan_okx_funding_opportunities


def _write_yaml(
    path: Path,
    *,
    env: str = "demo",
    venue: str = "okx",
    target_notional_usdt: str | None = "1000",
    target_base_qty: str | None = None,
) -> Path:
    data = {
        "system": {
            "env": env,
            "log_level": "INFO",
            "state_db_path": str(path.parent / "state.sqlite3"),
            "reconcile_interval_sec": 10.0,
        },
        "exchange": {
            "venue": venue,
            "account_mode": "unified_multi_ccy" if venue == "okx" else "portfolio_margin",
            "margin_mode": "cross",
            "leverage": 3,
            "pos_mode": "net",
            "recv_window_ms": 5000,
        },
        "task": {
            "task_id": "test-task-001",
            "symbol_base": "BTC",
            "symbol_quote": "USDT",
            "spot_symbol": "BTC-USDT" if venue == "okx" else "BTCUSDT",
            "perp_symbol": "BTC-USDT-SWAP" if venue == "okx" else "BTCUSDT",
            "direction": "positive",
            "action": "open",
            "target_notional_usdt": target_notional_usdt,
            "target_base_qty": target_base_qty,
            "maker_leg": "spot",
        },
        "quoting": {
            "pricing_mode": "inside_spread",
            "single_slice_usdt": "500",
            "min_acceptable_basis_bps": "-10.0",
        },
        "hedging": {
            "hedge_threshold_usdt": "500",
            "taker_order_type": "market",
        },
        "risk": {
            "hard_max_unhedged_usdt": "2500",
            "min_margin_ratio": "1.50",
        },
    }
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return path


class _SpyGateway(BaseExchangeGateway):
    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.connect_calls = 0
        self.configure_calls = 0
        self.place_calls = 0

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=self.config.venue,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
        )

    async def connect(self) -> None:
        self.connect_calls += 1

    async def close(self) -> None:
        return None

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        raise AssertionError("Should not be called")

    async def get_account_health(self) -> AccountHealth:
        raise AssertionError("Should not be called")

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        self.configure_calls += 1

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        return Decimal("0")

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        raise AssertionError("Should not be called")

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        raise AssertionError("Should not be called")

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        raise AssertionError("Should not be called")

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.place_calls += 1
        raise AssertionError("Should not be called")

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        raise AssertionError("Should not be called")

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        return True

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        return 0

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        raise AssertionError("Should not be called")

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        return []

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None


# ============================================================================
# [P0-1] Prevent demo config from hitting live environment
# ============================================================================


@pytest.mark.parametrize(
    ("yaml_env", "env_val", "expected_env", "expected_sim"),
    [
        ("demo", None, Environment.DEMO, True),
        ("demo", "1", Environment.DEMO, True),
        ("demo", "true", Environment.DEMO, True),
        ("live", None, Environment.LIVE, False),
        ("live", "0", Environment.LIVE, False),
        ("live", "false", Environment.LIVE, False),
    ],
)
def test_p0_1_valid_env_resolution_headers_and_ws_urls(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    yaml_env: str,
    env_val: str | None,
    expected_env: Environment,
    expected_sim: bool,
) -> None:
    monkeypatch.chdir(tmp_path)
    if env_val is None:
        monkeypatch.delenv("OKX_SIMULATED", raising=False)
    else:
        monkeypatch.setenv("OKX_SIMULATED", env_val)

    cfg_path = _write_yaml(tmp_path / f"{yaml_env}.yaml", env=yaml_env)
    cfg = load_app_config(cfg_path)
    resolved = resolve_runtime_environment(cfg.exchange.venue, cfg.system.env)
    creds = load_credentials(cfg.exchange.venue, expected_env=cfg.system.env)

    assert resolved.env == expected_env
    assert resolved.simulated is expected_sim
    assert creds.simulated is expected_sim

    # Preview reflects exact resolved environment
    runner = CliRunner()
    prev_res = runner.invoke(cli_mod.main, ["preview", "-c", str(cfg_path)])
    assert prev_res.exit_code == 0, prev_res.output
    assert f"OKX ({expected_env.value})" in prev_res.output

    # REST header & WS URL match resolved environment
    seen_headers: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append(dict(request.headers))
        return httpx.Response(200, json={"code": "0", "data": []})

    async def _check_http() -> None:
        client = OkxHttpClient(creds, transport=httpx.MockTransport(handler))
        await client.get("/api/v5/public/time")
        await client.close()

    asyncio.run(_check_http())
    if expected_sim:
        assert seen_headers[0].get("x-simulated-trading") == "1"
    else:
        assert "x-simulated-trading" not in seen_headers[0]

    ws_mgr = OkxWsManager(creds, AsyncEventBus())
    if expected_sim:
        assert ws_mgr.public_url == OKX_DEMO_WS_PUBLIC_URL
        assert ws_mgr.private_url == OKX_DEMO_WS_PRIVATE_URL
    else:
        assert ws_mgr.public_url == OKX_WS_PUBLIC_URL
        assert ws_mgr.private_url == OKX_WS_PRIVATE_URL


@pytest.mark.parametrize(
    ("yaml_env", "env_val"),
    [
        ("demo", "0"),
        ("demo", "false"),
        ("live", "1"),
        ("live", "true"),
        ("demo", ""),
        ("demo", "yes"),
        ("demo", "no"),
        ("demo", "2"),
        ("live", "invalid"),
    ],
)
def test_p0_1_conflicts_and_invalid_env_fail_before_gateway_connect_or_config(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    yaml_env: str,
    env_val: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("OKX_SIMULATED", env_val)
    cfg_path = _write_yaml(tmp_path / "conflict.yaml", env=yaml_env)

    runner = CliRunner()
    created_gateways: list[_SpyGateway] = []

    def _spy_create(cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus) -> _SpyGateway:
        gw = _SpyGateway(cfg, creds, bus)
        created_gateways.append(gw)
        return gw

    monkeypatch.setattr(cli_mod, "create_gateway", _spy_create)

    # Both preview and run must fail before creating/connecting/configuring any gateway
    preview_res = runner.invoke(cli_mod.main, ["preview", "-c", str(cfg_path)])
    assert preview_res.exit_code != 0
    assert isinstance(preview_res.exception, ConfigValidationError)

    run_res = runner.invoke(cli_mod.main, ["run", "-c", str(cfg_path)])
    assert run_res.exit_code != 0
    assert isinstance(run_res.exception, ConfigValidationError)
    assert len(created_gateways) == 0

    # Defense-in-depth: engine.start() also rejects mismatched creds before connect/configure
    cfg = load_app_config(cfg_path)
    mismatched_creds = ExchangeCredentials(
        "k", "s", "p", simulated=(cfg.system.env != Environment.DEMO)
    )
    spy_gw = _SpyGateway(cfg.exchange, mismatched_creds, AsyncEventBus())
    engine = ArbitrageExecutionEngine(cfg, spy_gw, spy_gw.event_bus)
    with pytest.raises(ConfigValidationError):
        asyncio.run(engine.start())
    assert spy_gw.connect_calls == 0
    assert spy_gw.configure_calls == 0
    assert spy_gw.place_calls == 0


def test_p0_1_missing_env_without_yaml_never_defaults_to_live(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OKX_SIMULATED", raising=False)
    monkeypatch.delenv("BINANCE_TESTNET", raising=False)
    assert load_credentials(VenueId.OKX).simulated is True
    assert load_credentials(VenueId.BINANCE).simulated is True


# ============================================================================
# [P1-1] OKX private borrow interest rate daily->hourly conversion
# ============================================================================


def test_p1_1_okx_private_and_public_borrow_rates_match_and_pretrade_uses_corrected_apr() -> None:
    # Daily rate 0.0001 -> hourly = 0.0001 / 24 -> simple APR = 0.0001 * 365 * 100 = 3.65%
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = request.url.params
        if path == "/api/v5/account/interest-limits":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "records": [
                                {"ccy": "ETH", "rate": "0.0001", "availLoan": "100"},
                                {"ccy": "SOL", "rate": "0.0005", "availLoan": "100"},  # 18.25% APR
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
                                {"ccy": "ETH", "rate": "0.0001", "quota": "100"},
                                {"ccy": "SOL", "rate": "0.0005", "quota": "100"},
                            ]
                        }
                    ],
                },
            )
        if path == "/api/v5/public/instruments" and q.get("instType") == "SWAP":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instId": "ETH-USDT-SWAP", "ctValCcy": "ETH", "settleCcy": "USDT", "state": "live"},
                        {"instId": "SOL-USDT-SWAP", "ctValCcy": "SOL", "settleCcy": "USDT", "state": "live"},
                    ],
                },
            )
        if path == "/api/v5/market/tickers":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instId": "ETH-USDT-SWAP", "last": "3000", "volCcy24h": "10000"},
                        {"instId": "SOL-USDT-SWAP", "last": "150", "volCcy24h": "100000"},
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
                            "instId": "ETH-USDT-SWAP",
                            "fundingRate": "-0.0002",
                            "fundingTime": "1700028800000",
                            "nextFundingTime": "1700057600000",
                        },
                        {
                            "instId": "SOL-USDT-SWAP",
                            "fundingRate": "-0.0002",
                            "fundingTime": "1700028800000",
                            "nextFundingTime": "1700057600000",
                        },
                    ],
                },
            )
        if path == "/api/v5/account/balance":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [{"totalEq": "100000", "availEq": "80000", "mmr": "1000", "mgnRatio": "5.0"}],
                },
            )
        if path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": True}]},
            )
        raise AssertionError(f"Unexpected request: {path}")

    transport = OkxMockTransport(handler)

    async def _run() -> None:
        gw_priv = OkxExchangeGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("ak", "sec", "pass", simulated=True),
            AsyncEventBus(),
            http_transport=transport,
        )
        gw_pub = OkxExchangeGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("", "", "", simulated=True),
            AsyncEventBus(),
            http_transport=transport,
        )
        await gw_priv.connect()
        await gw_pub.connect()

        eth_priv = await gw_priv.get_borrow_rate("ETH")
        priv_map = await gw_priv.get_all_borrow_rates()
        pub_map = await gw_pub.get_all_borrow_rates()

        assert eth_priv.hourly_rate == pub_map["ETH"].hourly_rate
        assert priv_map["ETH"].hourly_rate == pub_map["ETH"].hourly_rate
        assert eth_priv.annualized_apr_pct == Decimal("3.65")
        assert pub_map["ETH"].annualized_apr_pct == Decimal("3.65")

        # Scanner ranking & borrow APR match across private/public paths
        priv_scan = await scan_okx_funding_opportunities(gw_priv, min_volume_24h_usdt=Decimal("1000000"))
        pub_scan = await scan_okx_funding_opportunities(gw_pub, min_volume_24h_usdt=Decimal("1000000"))
        assert [i.symbol for i in priv_scan] == ["ETH-USDT-SWAP", "SOL-USDT-SWAP"]
        assert [i.symbol for i in pub_scan] == ["ETH-USDT-SWAP", "SOL-USDT-SWAP"]
        assert priv_scan[0].score.borrow_cost_apr_pct == Decimal("3.65")
        assert pub_scan[0].score.borrow_cost_apr_pct == Decimal("3.65")

        # PreTradeChecker max_borrow_apr_pct=15%: ETH (3.65%) passes, SOL (18.25%) fails
        eth_cfg = AppConfig(
            task=TaskTargetConfig(
                task_id="neg-eth-ok",
                symbol_base="ETH",
                spot_symbol="ETH-USDT",
                perp_symbol="ETH-USDT-SWAP",
                direction=ArbDirection.NEGATIVE,
                action=ArbAction.OPEN,
                target_notional_usdt=Decimal("3000"),
            ),
            risk=RiskConfig(max_borrow_apr_pct=Decimal("15.0")),
        )
        await PreTradeChecker(eth_cfg, gw_priv).verify_all(ref_price=Decimal("3000"))

        sol_cfg = AppConfig(
            task=TaskTargetConfig(
                task_id="neg-sol-fail",
                symbol_base="SOL",
                spot_symbol="SOL-USDT",
                perp_symbol="SOL-USDT-SWAP",
                direction=ArbDirection.NEGATIVE,
                action=ArbAction.OPEN,
                target_notional_usdt=Decimal("1500"),
            ),
            risk=RiskConfig(max_borrow_apr_pct=Decimal("15.0")),
        )
        with pytest.raises(PreTradeCheckError, match="18.25%"):
            await PreTradeChecker(sol_cfg, gw_priv).verify_all(ref_price=Decimal("150"))

        # Default RiskConfig() removes the max_borrow_apr_pct block while keeping quota check
        sol_default_cfg = AppConfig(
            task=TaskTargetConfig(
                task_id="neg-sol-default-ok",
                symbol_base="SOL",
                spot_symbol="SOL-USDT",
                perp_symbol="SOL-USDT-SWAP",
                direction=ArbDirection.NEGATIVE,
                action=ArbAction.OPEN,
                target_notional_usdt=Decimal("1500"),
            ),
        )
        assert sol_default_cfg.risk.max_borrow_apr_pct is None
        await PreTradeChecker(sol_default_cfg, gw_priv).verify_all(ref_price=Decimal("150"))

        sol_too_big_cfg = AppConfig(
            task=TaskTargetConfig(
                task_id="neg-sol-quota-fail",
                symbol_base="SOL",
                spot_symbol="SOL-USDT",
                perp_symbol="SOL-USDT-SWAP",
                direction=ArbDirection.NEGATIVE,
                action=ArbAction.OPEN,
                target_notional_usdt=Decimal("1500000"),
            ),
        )
        with pytest.raises(PreTradeCheckError, match="Insufficient borrow quota"):
            await PreTradeChecker(sol_too_big_cfg, gw_priv).verify_all(ref_price=Decimal("150"))

        await gw_priv.close()
        await gw_pub.close()

    asyncio.run(_run())


# ============================================================================
# [P1-2] IOC price tick rounding never exceeds slippage cap
# ============================================================================


@pytest.mark.parametrize(
    ("side", "bid", "ask", "slip_bps", "tick", "raw_limit", "expected_px"),
    [
        # Off-tick BUY: ask=100, +1bp -> 100.01 -> floor to 100.0 (never 100.1!)
        (OrderSide.BUY, "99.9", "100.0", "1", "0.1", "100.01", "100.0"),
        # Exact-tick BUY: ask=100, +10bp -> 100.1 -> 100.1
        (OrderSide.BUY, "99.9", "100.0", "10", "0.1", "100.10", "100.1"),
        # Off-tick SELL: bid=100, -1bp -> 99.99 -> ceiling to 100.0 (never 99.9!)
        (OrderSide.SELL, "100.0", "100.1", "1", "0.1", "99.99", "100.0"),
        # Exact-tick SELL: bid=100, -10bp -> 99.9 -> 99.9
        (OrderSide.SELL, "100.0", "100.1", "10", "0.1", "99.90", "99.9"),
    ],
)
def test_p1_2_ioc_tick_rounding_respects_slippage_cap_end_to_end(
    side: OrderSide,
    bid: str,
    ask: str,
    slip_bps: str,
    tick: str,
    raw_limit: str,
    expected_px: str,
) -> None:
    meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="TEST-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="TEST",
        quote_ccy="USDT",
        tick_size=Decimal(tick),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        is_contract=True,
        contract_val=Decimal("1"),
    )
    book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="TEST-USDT-SWAP",
        bids=(PriceLevel(Decimal(bid), Decimal("10")),),
        asks=(PriceLevel(Decimal(ask), Decimal("10")),),
    )

    ioc_px = compute_aggressive_ioc_price(book, side, Decimal(slip_bps), meta)
    assert ioc_px == Decimal(expected_px)
    if side == OrderSide.BUY:
        assert ioc_px <= Decimal(raw_limit)
    else:
        assert ioc_px >= Decimal(raw_limit)

    # Mapper path must ALSO enforce inward rounding (even if raw_limit passed directly)
    okx_req = OrderRequest(
        client_order_id="ioc_test_1",
        venue=VenueId.OKX,
        symbol="TEST-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        side=side,
        order_type=OrderType.IOC,
        qty_base=Decimal("5"),
        price=Decimal(raw_limit),
    )
    okx_payload = build_okx_order_payload(okx_req, meta)
    assert Decimal(okx_payload["px"]) == Decimal(expected_px)

    bn_meta = InstrumentMeta(
        venue=VenueId.BINANCE,
        symbol="TESTUSDT",
        inst_type=InstrumentType.PERP,
        base_ccy="TEST",
        quote_ccy="USDT",
        tick_size=Decimal(tick),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
    )
    bn_req = OrderRequest(
        client_order_id="bn_ioc_1",
        venue=VenueId.BINANCE,
        symbol="TESTUSDT",
        inst_type=InstrumentType.PERP,
        side=side,
        order_type=OrderType.IOC,
        qty_base=Decimal("5"),
        price=Decimal(raw_limit),
    )
    bn_payload = build_binance_order_payload(bn_req, bn_meta)
    assert Decimal(bn_payload["price"]) == Decimal(expected_px)


def test_p1_2_maker_quoting_semantics_preserved_and_ioc_unfilled_recovers() -> None:
    # Maker BUY inside spread still rounds inward & respects post-only
    quoter = MakerQuoter(QuotingConfig(pricing_mode=PricingMode.OFFSET_BPS, offset_bps=Decimal("1")))
    meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="TEST-USDT",
        inst_type=InstrumentType.SPOT,
        base_ccy="TEST",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.01"),
        min_size=Decimal("0.01"),
    )
    book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="TEST-USDT",
        bids=(PriceLevel(Decimal("100.0"), Decimal("10")),),
        asks=(PriceLevel(Decimal("100.2"), Decimal("10")),),
    )
    assert quoter.compute_maker_price(book, OrderSide.BUY, meta) == Decimal("99.9")
    assert quoter.compute_maker_price(book, OrderSide.SELL, meta) == Decimal("100.3")

    # IOC unfilled (CANCELED with filled=0) releases lock so next hedge succeeds cleanly
    class IocNoFillThenFillGateway(_SpyGateway):
        def __init__(self) -> None:
            super().__init__(
                ExchangeConfig(venue=VenueId.OKX),
                ExchangeCredentials("k", "s", "p", simulated=True),
                AsyncEventBus(),
            )
            self.calls = 0

        async def place_order(self, req: OrderRequest) -> OrderState:
            self.calls += 1
            if self.calls == 1:
                return OrderState(
                    client_order_id=req.client_order_id,
                    exchange_order_id="ex_ioc_1",
                    venue=req.venue,
                    symbol=req.symbol,
                    inst_type=req.inst_type,
                    side=req.side,
                    order_type=req.order_type,
                    price=req.price,
                    qty_base=req.qty_base,
                    filled_qty_base=Decimal("0"),
                    status=OrderStatus.CANCELED,
                )
            return OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id="ex_ioc_2",
                venue=req.venue,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=req.order_type,
                price=req.price,
                qty_base=req.qty_base,
                filled_qty_base=req.qty_base,
                avg_fill_price=Decimal("100.0"),
                status=OrderStatus.FILLED,
            )

    gw = IocNoFillThenFillGateway()
    acc = ExposureAccumulator("TEST", OrderSide.SELL, HedgingConfig(taker_order_type=TakerOrderMode.AGGRESSIVE_IOC, max_slippage_bps=Decimal("1")))
    acc.record_fill(
        FillEvent(
            fill_id="m1",
            client_order_id="mkr_1",
            exchange_order_id="ex_m1",
            venue=VenueId.OKX,
            symbol="TEST-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=OrderSide.BUY,
            fill_price=Decimal("100"),
            fill_qty_base=Decimal("10"),
            fee=Decimal("0"),
            fee_ccy="USDT",
            is_maker=True,
        )
    )
    hedger = TakerHedger(
        gw,
        LegSpec(LegType.PERP, LegRole.TAKER, InstrumentType.PERP, "TEST-USDT-SWAP", OrderSide.SELL, MarginMode.CROSS),
        meta,
        acc,
        HedgingConfig(taker_order_type=TakerOrderMode.AGGRESSIVE_IOC, max_slippage_bps=Decimal("1")),
    )

    async def _run() -> None:
        st1 = await hedger.execute_hedge(Decimal("10"), taker_book=book)
        assert st1.status == OrderStatus.CANCELED
        assert acc.in_flight_hedge_qty_base == Decimal("0")
        assert acc.confirmed_net_exposure_base == Decimal("10")

        st2 = await hedger.execute_hedge(Decimal("10"), taker_book=book)
        assert st2.status == OrderStatus.FILLED
        assert acc.confirmed_net_exposure_base == Decimal("0")

    asyncio.run(_run())


# ============================================================================
# [P1-3] Target mutual exclusivity & unified preview/execution semantics
# ============================================================================


@pytest.mark.parametrize(
    ("notional", "base_qty", "err_fragment"),
    [
        ("1000", "0.02", "not both"),
        (None, None, "Either"),
    ],
)
def test_p1_3_invalid_target_combinations_fail_before_gateway(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    notional: str | None,
    base_qty: str | None,
    err_fragment: str,
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OKX_SIMULATED", raising=False)
    cfg_path = _write_yaml(
        tmp_path / "bad_target.yaml",
        target_notional_usdt=notional,
        target_base_qty=base_qty,
    )
    with pytest.raises(ConfigValidationError, match=err_fragment):
        load_app_config(cfg_path)

    called_gateway = False

    def _fail_if_called(*_a: Any, **_kw: Any) -> Any:
        nonlocal called_gateway
        called_gateway = True
        raise AssertionError("Gateway should not be constructed")

    monkeypatch.setattr(cli_mod, "create_gateway", _fail_if_called)
    runner = CliRunner()
    prev_res = runner.invoke(cli_mod.main, ["preview", "-c", str(cfg_path)])
    run_res = runner.invoke(cli_mod.main, ["run", "-c", str(cfg_path)])
    assert prev_res.exit_code != 0
    assert run_res.exit_code != 0
    assert not called_gateway


def test_p1_3_single_target_modes_match_between_preview_and_execution(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    from test_engine_simulation import SimulatedExchangeGateway, _book

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("OKX_SIMULATED", raising=False)
    runner = CliRunner()

    # 1. Notional only
    notional_path = _write_yaml(
        tmp_path / "notional.yaml",
        target_notional_usdt="1200",
        target_base_qty=None,
    )
    prev_notional = runner.invoke(cli_mod.main, ["preview", "-c", str(notional_path)])
    assert prev_notional.exit_code == 0, prev_notional.output
    assert "1200 USDT" in prev_notional.output

    # 2. Base qty only
    base_path = _write_yaml(
        tmp_path / "base.yaml",
        target_notional_usdt=None,
        target_base_qty="0.03",
    )
    prev_base = runner.invoke(cli_mod.main, ["preview", "-c", str(base_path)])
    assert prev_base.exit_code == 0, prev_base.output
    assert "0.03 BTC" in prev_base.output

    for label, cfg_path, expected_maker_qty in [
        ("notional", notional_path, Decimal("0.02")),
        ("base", base_path, Decimal("0.03")),
    ]:
        cfg = load_app_config(cfg_path)
        bus = AsyncEventBus()
        gw = SimulatedExchangeGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=True),
            bus,
            spot_meta=okx_btc_spot_meta,
            perp_meta=okx_btc_perp_meta,
            initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
            initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
            spot_buy_base_fee_rate=Decimal("0"),
        )
        eng = ArbitrageExecutionEngine(cfg, gw, bus, tick_interval_sec=0.02)

        async def _drive(engine: ArbitrageExecutionEngine = eng, gateway: SimulatedExchangeGateway = gw) -> None:
            for _ in range(40):
                if engine.fsm.state == TaskState.RUNNING and gateway.open_orders:
                    break
                await asyncio.sleep(0.01)
            steps = 0
            while not engine.fsm.is_terminal and steps < 30:
                steps += 1
                await gateway.fill_open_maker_order(Decimal("0.005"), ts_ms=1000 + steps * 50)
                await asyncio.sleep(0.015)

        async def _run(engine: ArbitrageExecutionEngine = eng, gateway: SimulatedExchangeGateway = gw) -> None:
            await asyncio.wait_for(asyncio.gather(engine.start(), _drive(engine, gateway)), timeout=5.0)

        asyncio.run(_run())
        if label == "notional":
            assert eng.fsm.state == TaskState.HALTED, label
            assert "最小下单" in eng.last_state_reason
            assert not cfg.task.is_target_filled(eng.accumulator.gross_maker_filled_base,
                                                 eng.accumulator.maker_filled_notional_usdt)
        else:
            assert eng.fsm.state == TaskState.COMPLETED, label
        assert eng.accumulator.gross_maker_filled_base >= expected_maker_qty - Decimal("0.001"), label


def test_load_credentials_reads_systemd_credentials_directory_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cred_dir = tmp_path / "creds"
    cred_dir.mkdir()
    (cred_dir / "okx-api-key").write_text("dummy-okx-key\n", encoding="utf-8")
    (cred_dir / "okx-api-secret").write_text("dummy-okx-secret\n", encoding="utf-8")
    (cred_dir / "okx-api-passphrase").write_text("dummy-okx-pass\n", encoding="utf-8")
    (cred_dir / "binance-api-key").write_text("dummy-bn-key\n", encoding="utf-8")
    (cred_dir / "binance-api-secret").write_text("dummy-bn-secret\n", encoding="utf-8")

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(cred_dir))
    for k in (
        "OKX_API_KEY",
        "OKX_API_SECRET",
        "OKX_PASSPHRASE",
        "OKX_SIMULATED",
        "BINANCE_API_KEY",
        "BINANCE_API_SECRET",
        "BINANCE_TESTNET",
    ):
        monkeypatch.delenv(k, raising=False)

    okx_creds = load_credentials(VenueId.OKX)
    assert okx_creds.api_key == "dummy-okx-key"
    assert okx_creds.api_secret == "dummy-okx-secret"
    assert okx_creds.passphrase == "dummy-okx-pass"

    # Explicit env var / .env takes precedence over systemd CREDENTIALS_DIRECTORY
    monkeypatch.setenv("OKX_API_KEY", "override-env-key")
    okx_override = load_credentials(VenueId.OKX)
    assert okx_override.api_key == "override-env-key"
    assert okx_override.api_secret == "dummy-okx-secret"

    bn_creds = load_credentials(VenueId.BINANCE)
    assert bn_creds.api_key == "dummy-bn-key"
    assert bn_creds.api_secret == "dummy-bn-secret"
