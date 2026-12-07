"""Unit and simulation tests for Binance PAPI/Classic HTTP signing, gateway, WS, and engine."""

import asyncio
import hashlib
import hmac
import json
from decimal import Decimal
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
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
    AccountMode,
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
from funding_arb.core.exceptions import (
    GatewayError,
    InsufficientMarginError,
    NetworkTransientError,
    OrderNotFoundError,
    PermissionDeniedError,
    PostOnlyRejectedError,
    RateLimitError,
)
from funding_arb.core.types import (
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FillEvent,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PriceLevel,
)
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.binance.constants import (
    BINANCE_FAPI_REST_URL,
    BINANCE_FAPI_TESTNET_REST_URL,
    BINANCE_PAPI_REST_URL,
    BINANCE_SPOT_REST_URL,
    BINANCE_SPOT_TESTNET_REST_URL,
)
from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
from funding_arb.gateways.binance.http_client import (
    BinanceHttpClient,
    raise_for_binance_error,
    sign_binance_query,
)
from funding_arb.gateways.binance.mapper import build_binance_order_payload
from funding_arb.gateways.binance.ws_manager import BinanceWsManager


def _spot_meta_btc() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.BINANCE,
        symbol="BTCUSDT",
        inst_type=InstrumentType.SPOT,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.01"),
        lot_size=Decimal("0.00001"),
        min_size=Decimal("0.00001"),
        min_notional=Decimal("5"),
        is_contract=False,
        contract_val=Decimal("1"),
    )


def _perp_meta_btc() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.BINANCE,
        symbol="BTCUSDT",
        inst_type=InstrumentType.PERP,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.001"),
        min_size=Decimal("0.001"),
        min_notional=Decimal("5"),
        is_contract=False,
        contract_val=Decimal("1"),
    )


def test_binance_signing_routing_and_error_mapping() -> None:
    query = "symbol=BTCUSDT&side=BUY&recvWindow=5000&timestamp=1700000000000"
    secret = "my_secret_key"
    expected_sig = hmac.new(secret.encode(), query.encode(), hashlib.sha256).hexdigest()
    assert sign_binance_query(query, secret) == expected_sig

    live_client = BinanceHttpClient(
        ExchangeCredentials("k", "s", simulated=False),
        account_mode=AccountMode.PORTFOLIO_MARGIN,
    )
    assert live_client.resolve_base_url("spot", auth=True) == BINANCE_SPOT_REST_URL
    assert live_client.resolve_base_url("fapi", auth=True) == BINANCE_FAPI_REST_URL
    assert live_client.resolve_base_url("papi", auth=True) == BINANCE_PAPI_REST_URL
    assert live_client.resolve_base_url("sapi", auth=True) == BINANCE_SPOT_REST_URL

    demo_client = BinanceHttpClient(
        ExchangeCredentials("k", "s", simulated=True),
        account_mode=AccountMode.CLASSIC_SPLIT,
    )
    # Public calls (auth=False) always route to live market data hosts
    assert demo_client.resolve_base_url("spot", auth=False) == BINANCE_SPOT_REST_URL
    assert demo_client.resolve_base_url("fapi", auth=False) == BINANCE_FAPI_REST_URL
    # Private testnet calls route to testnet hosts
    assert demo_client.resolve_base_url("spot", auth=True) == BINANCE_SPOT_TESTNET_REST_URL
    assert demo_client.resolve_base_url("sapi", auth=True) == BINANCE_SPOT_TESTNET_REST_URL
    assert demo_client.resolve_base_url("fapi", auth=True) == BINANCE_FAPI_TESTNET_REST_URL
    assert demo_client.resolve_base_url("papi", auth=True) == BINANCE_FAPI_TESTNET_REST_URL

    with pytest.raises(RateLimitError):
        raise_for_binance_error(-1003, "Too many requests")
    with pytest.raises(OrderNotFoundError):
        raise_for_binance_error(-2011, "Unknown order sent")
    with pytest.raises(InsufficientMarginError):
        raise_for_binance_error(-2019, "Margin is insufficient")
    with pytest.raises(PostOnlyRejectedError):
        raise_for_binance_error(-5022, "Post Only order rejected")
    with pytest.raises(PostOnlyRejectedError):
        raise_for_binance_error(-2010, "Order would immediately match and take")
    with pytest.raises(NetworkTransientError):
        raise_for_binance_error(-1007, "Timeout waiting for response", outcome_unknown=True)
    with pytest.raises(PermissionDeniedError):
        raise_for_binance_error(-2015, "Invalid API-key, IP, or permissions for action.")
    with pytest.raises(PermissionDeniedError):
        raise_for_binance_error(-2014, "API-key format invalid.")
    with pytest.raises(PermissionDeniedError):
        raise_for_binance_error(-1022, "Signature for this request is not valid.")
    with pytest.raises(GatewayError):
        raise_for_binance_error(-1121, "Invalid symbol")

    async def _test_http_403() -> None:
        client = BinanceHttpClient(
            ExchangeCredentials("k", "s", simulated=False),
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(403, json={"msg": "Forbidden"})
            ),
        )
        with pytest.raises(PermissionDeniedError):
            await client.get("spot", "/api/v3/account", auth=True)
        await client.close()

    asyncio.run(_test_http_403())


def test_build_binance_order_payload_rules() -> None:
    spot_meta = _spot_meta_btc()
    perp_meta = _perp_meta_btc()

    # 1. Spot Market BUY must send base `quantity`, never quoteOrderQty, + NO_SIDE_EFFECT in PAPI
    mkt_buy = build_binance_order_payload(
        OrderRequest(
            client_order_id="bn-buy-1",
            venue=VenueId.BINANCE,
            symbol="BTCUSDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            qty_base=Decimal("0.012349"),
            auto_borrow_repay=False,
        ),
        spot_meta,
        papi_margin_mode=True,
    )
    assert mkt_buy["quantity"] == "0.01234"
    assert "quoteOrderQty" not in mkt_buy
    assert mkt_buy["sideEffectType"] == "NO_SIDE_EFFECT"

    # 2. PAPI Negative-Arb borrow-and-sell uses LIMIT_MAKER + AUTO_BORROW_REPAY
    maker_sell = build_binance_order_payload(
        OrderRequest(
            client_order_id="bn-maker-sell-1",
            venue=VenueId.BINANCE,
            symbol="BTCUSDT",
            inst_type=InstrumentType.MARGIN,
            side=OrderSide.SELL,
            order_type=OrderType.POST_ONLY,
            qty_base=Decimal("0.05"),
            price=Decimal("65000.124"),
            auto_borrow_repay=True,
        ),
        spot_meta,
        papi_margin_mode=True,
    )
    assert maker_sell["type"] == "LIMIT_MAKER"
    assert maker_sell["price"] == "65000.13"  # SELL rounds CEILING to tick 0.01
    assert maker_sell["sideEffectType"] == "AUTO_BORROW_REPAY"

    # 3. USD-M Perp POST_ONLY uses LIMIT + GTX, and reduceOnly for close legs
    perp_post = build_binance_order_payload(
        OrderRequest(
            client_order_id="bn-perp-post-1",
            venue=VenueId.BINANCE,
            symbol="BTCUSDT",
            inst_type=InstrumentType.PERP,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            qty_base=Decimal("0.0509"),
            price=Decimal("65000.18"),
            reduce_only=True,
        ),
        perp_meta,
        papi_margin_mode=True,
    )
    assert perp_post["type"] == "LIMIT"
    assert perp_post["timeInForce"] == "GTX"
    assert perp_post["quantity"] == "0.05"
    assert perp_post["price"] == "65000.1"  # BUY rounds FLOOR to tick 0.1
    assert perp_post["reduceOnly"] == "true"


def test_binance_gateway_papi_and_classic_rest_flows() -> None:
    recorded: list[tuple[str, str, dict[str, str]]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        qs = {k: v[0] for k, v in parse_qs(request.url.query.decode()).items()}
        body_qs = {}
        if request.content:
            body_qs = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
        params = {**qs, **body_qs}
        recorded.append((request.method, f"{request.url.host}{request.url.path}", params))
        path = request.url.path
        host = request.url.host

        if path == "/api/v3/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "BTCUSDT",
                            "baseAsset": "BTC",
                            "quoteAsset": "USDT",
                            "status": "TRADING",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.00001", "minQty": "0.00001"},
                                {"filterType": "NOTIONAL", "minNotional": "5"},
                            ],
                        }
                    ]
                },
            )
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "BTCUSDT",
                            "baseAsset": "BTC",
                            "quoteAsset": "USDT",
                            "contractType": "PERPETUAL",
                            "status": "TRADING",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        }
                    ]
                },
            )
        if path == "/papi/v1/account":
            return httpx.Response(
                200,
                json={
                    "uniMMR": "5.25",
                    "accountEquity": "12500.50",
                    "totalAvailableBalance": "8400.10",
                    "accountMaintMargin": "200.00",
                    "accountStatus": "NORMAL",
                    "updateTime": 1700000000000,
                },
            )
        if path == "/papi/v1/balance":
            return httpx.Response(
                200,
                json=[
                    {
                        "asset": "BTC",
                        "crossMarginAsset": "0.25",
                        "crossMarginBorrowed": "0",
                        "crossMarginInterest": "0",
                        "umWalletBalance": "0",
                        "totalWalletBalance": "0.25",
                        "updateTime": 1700000000000,
                    },
                    {
                        "asset": "USDT",
                        "crossMarginAsset": "5000",
                        "crossMarginBorrowed": "0",
                        "crossMarginInterest": "0",
                        "umWalletBalance": "2000",
                        "totalWalletBalance": "7000",
                        "updateTime": 1700000000000,
                    },
                ],
            )
        if path == "/papi/v1/um/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "BTCUSDT",
                        "positionAmt": "-0.250",
                        "entryPrice": "64000",
                        "markPrice": "64500",
                        "unRealizedProfit": "-125.0",
                        "leverage": "3",
                        "marginType": "cross",
                        "positionSide": "BOTH",
                        "updateTime": 1700000000000,
                    }
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "markPrice": "64500",
                    "indexPrice": "64480",
                    "lastFundingRate": "0.00025",
                    "nextFundingTime": 1700006400000,
                    "time": 1700000000000,
                },
            )
        if path == "/fapi/v1/fundingInfo":
            return httpx.Response(
                200, json=[{"symbol": "BTCUSDT", "fundingIntervalHours": 8}]
            )
        if path == "/fapi/v1/fundingRate":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "fundingTime": 1700000000000, "fundingRate": "0.00020"},
                    {"symbol": "BTCUSDT", "fundingTime": 1700028800000, "fundingRate": "0.00025"},
                ],
            )
        if path == "/sapi/v1/asset/tradeFee":
            return httpx.Response(
                200,
                json=[{"symbol": "BTCUSDT", "makerCommission": "0.001", "takerCommission": "0.001"}],
            )
        if path == "/papi/v1/um/commissionRate":
            return httpx.Response(
                200,
                json={"symbol": "BTCUSDT", "makerCommissionRate": "0.0002", "takerCommissionRate": "0.0005"},
            )
        if path in {"/papi/v1/margin/order", "/papi/v1/um/order"} and request.method in {"POST", "PUT"}:
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "orderId": 998877,
                    "clientOrderId": params.get("newClientOrderId") or params.get("origClientOrderId") or "cid",
                    "price": params.get("price", "64500"),
                    "origQty": params.get("quantity", "0.01"),
                    "executedQty": "0",
                    "status": "NEW",
                    "timeInForce": params.get("timeInForce", "GTC"),
                    "type": params.get("type", "LIMIT"),
                    "side": params.get("side", "BUY"),
                    "updateTime": 1700000001000,
                },
            )
        if path in {"/papi/v1/margin/order", "/papi/v1/um/order"} and request.method == "DELETE":
            return httpx.Response(
                200,
                json={
                    "symbol": "BTCUSDT",
                    "orderId": 998877,
                    "clientOrderId": params.get("origClientOrderId", "cid"),
                    "status": "CANCELED",
                },
            )
        if path == "/papi/v1/um/userTrades":
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 5551,
                        "orderId": 998877,
                        "symbol": "BTCUSDT",
                        "side": "SELL",
                        "price": "64500.5",
                        "qty": "0.010",
                        "commission": "0.3225025",
                        "commissionAsset": "USDT",
                        "maker": False,
                        "time": 1700000002000,
                    }
                ],
            )
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "4000",
                    "availableBalance": "3200",
                    "totalMaintMargin": "100",
                    "canTrade": True,
                },
            )
        if path == "/api/v3/account":
            return httpx.Response(
                200,
                json={
                    "balances": [
                        {"asset": "USDT", "free": "1500", "locked": "0"},
                        {"asset": "ETH", "free": "1.25", "locked": "0.25"},
                    ]
                },
            )
        if path == "/sapi/v1/margin/account":
            return httpx.Response(
                200,
                json={
                    "userAssets": [
                        {"asset": "SOL", "free": "0", "locked": "0", "borrowed": "10", "interest": "0.1"}
                    ]
                },
            )
        raise AssertionError(f"Unexpected mock request: {request.method} {host}{path}")

    async def _run() -> None:
        transport = httpx.MockTransport(_handler)
        papi_gw = BinanceExchangeGateway(
            ExchangeConfig(venue=VenueId.BINANCE, account_mode=AccountMode.PORTFOLIO_MARGIN),
            ExchangeCredentials("bn_key", "bn_secret", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        await papi_gw.connect()
        try:
            health, balances = await papi_gw.get_account_health_and_balances()
            assert health.total_equity_usd == Decimal("12500.50")
            assert health.margin_ratio == Decimal("5.25")
            assert balances["BTC"].equity_base == Decimal("0.25")

            positions = await papi_gw.get_all_swap_positions()
            assert len(positions) == 1
            assert positions[0].symbol == "BTCUSDT"
            assert positions[0].position_base == Decimal("-0.250")

            snap = await papi_gw.get_funding_snapshot("BTCUSDT")
            assert snap.funding_rate == Decimal("0.00025")
            assert snap.interval_hours == Decimal("8")

            hist = await papi_gw.get_funding_rate_history("BTCUSDT")
            assert len(hist) == 2
            assert hist[0].funding_rate == Decimal("0.00020")

            fees = await papi_gw.get_account_trade_fee_rates("BTCUSDT")
            assert fees.spot_maker_bps == Decimal("10")
            assert fees.swap_taker_bps == Decimal("5")

            order_state = await papi_gw.place_order(
                OrderRequest(
                    client_order_id="bn-cid-1",
                    venue=VenueId.BINANCE,
                    symbol="BTCUSDT",
                    inst_type=InstrumentType.PERP,
                    side=OrderSide.SELL,
                    order_type=OrderType.POST_ONLY,
                    qty_base=Decimal("0.01"),
                    price=Decimal("64500.5"),
                )
            )
            assert order_state.exchange_order_id == "998877"

            # Amend on PERP quantizes price/qty cleanly via tick_size/lot_size
            amended = await papi_gw.amend_order(
                AmendOrderRequest(
                    venue=VenueId.BINANCE,
                    symbol="BTCUSDT",
                    inst_type=InstrumentType.PERP,
                    client_order_id="bn-cid-1",
                    side=OrderSide.BUY,
                    new_price=Decimal("64510.19"),
                    new_qty_base=Decimal("0.0159"),
                )
            )
            assert amended.price == Decimal("64510.1")
            assert amended.qty_base == Decimal("0.015")

            canceled = await papi_gw.cancel_order(
                "BTCUSDT", InstrumentType.PERP, client_order_id="bn-cid-1"
            )
            assert canceled is True

            fills = await papi_gw.get_order_fills(
                "BTCUSDT",
                InstrumentType.PERP,
                client_order_id="bn-cid-1",
                exchange_order_id="998877",
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
            )
            assert fills is not None and len(fills) == 1
            assert fills[0].fee == Decimal("0.3225025")
            assert fills[0].fee_ccy == "USDT"
        finally:
            await papi_gw.close()

        # Classic Split mode checks
        classic_gw = BinanceExchangeGateway(
            ExchangeConfig(venue=VenueId.BINANCE, account_mode=AccountMode.CLASSIC_SPLIT),
            ExchangeCredentials("bn_key", "bn_secret", simulated=False),
            AsyncEventBus(),
            http_transport=transport,
        )
        await classic_gw.connect()
        try:
            health_c, balances_c = await classic_gw.get_account_health_and_balances()
            assert health_c.total_equity_usd == Decimal("5500")
            assert balances_c["ETH"].equity_base == Decimal("1.50")
            assert balances_c["SOL"].liability_base == Decimal("10")
            assert balances_c["SOL"].equity_base == Decimal("-10.1")
        finally:
            await classic_gw.close()

    asyncio.run(_run())


def test_binance_ws_same_symbol_book_and_private_events() -> None:
    async def _run() -> None:
        bus = AsyncEventBus()
        books: list[OrderBookSnapshot] = []
        orders: list[OrderState] = []
        fills: list[FillEvent] = []

        async def _rec_book(ev: OrderBookSnapshot) -> None:
            books.append(ev)

        async def _rec_order(ev: OrderState) -> None:
            orders.append(ev)

        async def _rec_fill(ev: FillEvent) -> None:
            fills.append(ev)

        bus.subscribe(OrderBookSnapshot, _rec_book)
        bus.subscribe(OrderState, _rec_order)
        bus.subscribe(FillEvent, _rec_fill)

        ws = BinanceWsManager(
            ExchangeCredentials("k", "s", simulated=False),
            bus,
            account_mode=AccountMode.PORTFOLIO_MARGIN,
        )
        ws.register_instrument_meta(_spot_meta_btc())
        ws.register_instrument_meta(
            InstrumentMeta(
                venue=VenueId.BINANCE,
                symbol="BTCUSDT",
                inst_type=InstrumentType.MARGIN,
                base_ccy="BTC",
                quote_ccy="USDT",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.00001"),
                min_size=Decimal("0.00001"),
                min_notional=Decimal("5"),
                is_contract=False,
                contract_val=Decimal("1"),
            )
        )
        ws.register_instrument_meta(_perp_meta_btc())
        ws.register_order_role("bn-maker-1", LegRole.MAKER, InstrumentType.MARGIN)
        ws.register_order_role("bn-taker-1", LegRole.TAKER, InstrumentType.PERP)

        # 1. Same symbol `BTCUSDT` emitted for SPOT vs PERP with distinct inst_type
        await ws.handle_public_depth_message(
            {
                "stream": "btcusdt@depth5@100ms",
                "data": {"bids": [["64000.10", "1.5"]], "asks": [["64001.20", "2.0"]], "E": 1700000000001},
            },
            symbol="BTCUSDT",
            inst_type=InstrumentType.SPOT,
        )
        await ws.handle_public_depth_message(
            {
                "stream": "btcusdt@depth5@100ms",
                "data": {"bids": [["64020.0", "3.0"]], "asks": [["64021.0", "4.0"]], "E": 1700000000002},
            },
            symbol="BTCUSDT",
            inst_type=InstrumentType.PERP,
        )

        assert len(books) == 2
        assert books[0].symbol == "BTCUSDT" and books[0].inst_type == InstrumentType.SPOT
        assert books[0].best_bid is not None and books[0].best_bid.price == Decimal("64000.10")
        assert books[1].symbol == "BTCUSDT" and books[1].inst_type == InstrumentType.PERP
        assert books[1].best_bid is not None and books[1].best_bid.price == Decimal("64020.0")

        # 2. Private WS Spot/Margin executionReport (BUY with BTC fee deduction)
        await ws.handle_private_message(
            {
                "e": "executionReport",
                "E": 1700000001000,
                "s": "BTCUSDT",
                "c": "bn-maker-1",
                "S": "BUY",
                "o": "LIMIT_MAKER",
                "f": "GTC",
                "q": "0.01000",
                "p": "64000.00",
                "X": "FILLED",
                "x": "TRADE",
                "i": 1001,
                "l": "0.01000",
                "z": "0.01000",
                "L": "64000.00",
                "n": "0.00001",
                "N": "BTC",
                "Z": "640.00",
                "T": 1700000001001,
                "t": 9001,
                "m": True,
            }
        )
        # 3. Private WS UM Futures ORDER_TRADE_UPDATE
        await ws.handle_private_message(
            {
                "e": "ORDER_TRADE_UPDATE",
                "E": 1700000002000,
                "T": 1700000002001,
                "o": {
                    "s": "BTCUSDT",
                    "c": "bn-taker-1",
                    "S": "SELL",
                    "o": "MARKET",
                    "q": "0.010",
                    "p": "0",
                    "ap": "64020.0",
                    "X": "FILLED",
                    "x": "TRADE",
                    "i": 2001,
                    "l": "0.010",
                    "z": "0.010",
                    "L": "64020.0",
                    "n": "0.3201",
                    "N": "USDT",
                    "T": 1700000002001,
                    "t": 9002,
                    "m": False,
                },
            }
        )
        assert len(orders) == 2
        assert orders[0].inst_type == InstrumentType.MARGIN
        assert orders[1].inst_type == InstrumentType.PERP
        assert len(fills) == 2
        assert fills[0].fee == Decimal("0.00001")
        assert fills[0].fee_ccy == "BTC"
        assert fills[0].leg_type == LegType.SPOT
        assert fills[1].fee == Decimal("0.3201")
        assert fills[1].leg_type == LegType.PERP

    asyncio.run(_run())


class _FakeSameSymbolBinanceGateway(BaseExchangeGateway):
    """Minimal Binance gateway simulator with identical `BTCUSDT` symbols for Spot and Perp."""

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.spot_meta = _spot_meta_btc()
        self.margin_meta = InstrumentMeta(
            venue=VenueId.BINANCE,
            symbol="BTCUSDT",
            inst_type=InstrumentType.MARGIN,
            base_ccy="BTC",
            quote_ccy="USDT",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.00001"),
            min_size=Decimal("0.00001"),
            min_notional=Decimal("5"),
            is_contract=False,
            contract_val=Decimal("1"),
        )
        self.perp_meta = _perp_meta_btc()
        self._spot_book = OrderBookSnapshot(
            venue=VenueId.BINANCE,
            symbol="BTCUSDT",
            bids=(PriceLevel(Decimal("60000.00"), Decimal("2")),),
            asks=(PriceLevel(Decimal("60001.00"), Decimal("2")),),
            ts_ms=1000,
            inst_type=InstrumentType.SPOT,
        )
        self._perp_book = OrderBookSnapshot(
            venue=VenueId.BINANCE,
            symbol="BTCUSDT",
            bids=(PriceLevel(Decimal("60020.0"), Decimal("2")),),
            asks=(PriceLevel(Decimal("60021.0"), Decimal("2")),),
            ts_ms=1000,
            inst_type=InstrumentType.PERP,
        )
        self.open_orders: dict[str, OrderState] = {}
        self._seq = 0

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.BINANCE,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
            requires_internal_transfer=False,
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        if inst_type == InstrumentType.PERP:
            return self.perp_meta
        if inst_type == InstrumentType.MARGIN:
            return self.margin_meta
        return self.spot_meta

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.BINANCE,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("500"),
            margin_ratio=Decimal("10"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_borrow_rate(self, asset: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.BINANCE, ccy=asset, hourly_rate=Decimal("0"), max_borrowable=Decimal("10")
        )

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.BINANCE,
            symbol=perp_symbol,
            funding_rate=Decimal("0.0002"),
            interval_hours=Decimal("8"),
            next_funding_ts_ms=2000,
        )

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        return self._perp_book if inst_type == InstrumentType.PERP else self._spot_book

    async def get_spot_balance(self, asset: str) -> Decimal:
        return Decimal("0")

    async def get_perp_position(self, perp_symbol: str) -> Decimal:
        return Decimal("0")

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        return Decimal("0")

    async def place_order(self, req: OrderRequest) -> OrderState:
        self._seq += 1
        exch_id = str(self._seq)
        px = req.price or (Decimal("60020.0") if req.inst_type == InstrumentType.PERP else Decimal("60000.00"))
        state = OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=exch_id,
            venue=VenueId.BINANCE,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=px,
            qty_base=req.qty_base,
            filled_qty_base=Decimal("0"),
            avg_fill_price=Decimal("0"),
            status=OrderStatus.OPEN,
            created_ts_ms=1000,
            updated_ts_ms=1000,
        )
        if req.order_type in {OrderType.MARKET, OrderType.IOC, OrderType.FOK}:
            filled = replace_filled(state, px)
            await self.event_bus.publish(filled)
            await self.event_bus.publish(
                FillEvent(
                    fill_id=f"fill-{exch_id}",
                    client_order_id=req.client_order_id,
                    exchange_order_id=exch_id,
                    venue=VenueId.BINANCE,
                    symbol=req.symbol,
                    inst_type=req.inst_type,
                    leg_type=LegType.PERP if req.inst_type == InstrumentType.PERP else LegType.SPOT,
                    leg_role=LegRole.TAKER,
                    side=req.side,
                    fill_price=px,
                    fill_qty_base=req.qty_base,
                    fee=Decimal("0.01"),
                    fee_ccy="USDT",
                    is_maker=False,
                    ts_ms=1010,
                )
            )
            return filled
        self.open_orders[req.client_order_id] = state
        return state

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        st = self.open_orders[req.client_order_id]
        st.price = req.new_price or st.price
        return st

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        if client_order_id:
            self.open_orders.pop(client_order_id, None)
        return True

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        self.open_orders.clear()
        return 0

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        if client_order_id and client_order_id in self.open_orders:
            return self.open_orders[client_order_id]
        raise OrderNotFoundError("not found")

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType) -> list[OrderState]:
        return [o for o in self.open_orders.values() if o.inst_type == inst_type]

    async def get_order_fills(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
        leg_type: LegType | None = None,
        leg_role: LegRole | None = None,
    ) -> list[FillEvent] | None:
        return []

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def trigger_fill_open_maker(self) -> None:
        cid, st = next(iter(self.open_orders.items()))
        rem = st.qty_base - st.filled_qty_base
        self.open_orders.pop(cid, None)
        px = st.price or Decimal("60000.00")
        filled = replace_filled(st, px)
        await self.event_bus.publish(filled)
        await self.event_bus.publish(
            FillEvent(
                fill_id=f"maker-fill-{cid}",
                client_order_id=cid,
                exchange_order_id=st.exchange_order_id,
                venue=VenueId.BINANCE,
                symbol="BTCUSDT",
                inst_type=st.inst_type,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                side=st.side,
                fill_price=px,
                fill_qty_base=rem,
                fee=Decimal("0"),
                fee_ccy="USDT",
                is_maker=True,
                ts_ms=1005,
            )
        )


def replace_filled(st: OrderState, px: Decimal) -> OrderState:
    return OrderState(
        client_order_id=st.client_order_id,
        exchange_order_id=st.exchange_order_id,
        venue=st.venue,
        symbol=st.symbol,
        inst_type=st.inst_type,
        side=st.side,
        order_type=st.order_type,
        price=st.price,
        qty_base=st.qty_base,
        filled_qty_base=st.qty_base,
        avg_fill_price=px,
        status=OrderStatus.FILLED,
        created_ts_ms=st.created_ts_ms,
        updated_ts_ms=st.updated_ts_ms + 5,
    )


def test_engine_same_symbol_binance_disambiguates_spot_and_perp_books() -> None:
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO),
        exchange=ExchangeConfig(
            venue=VenueId.BINANCE,
            account_mode=AccountMode.PORTFOLIO_MARGIN,
            margin_mode=MarginMode.CROSS,
            leverage=3,
        ),
        task=TaskTargetConfig(
            task_id="bn-same-sym-test",
            symbol_base="BTC",
            symbol_quote="USDT",
            spot_symbol="BTCUSDT",
            perp_symbol="BTCUSDT",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
            target_base_qty=Decimal("0.01"),
        ),
        quoting=QuotingConfig(
            pricing_mode=PricingMode.BEST_TOUCH,
            single_slice_usdt=Decimal("600"),
            min_acceptable_basis_bps=Decimal("-5"),
        ),
        hedging=HedgingConfig(
            hedge_threshold_usdt=Decimal("100"),
            max_unhedged_sec=10.0,
            adverse_move_bps=Decimal("15"),
            taker_order_type=TakerOrderMode.MARKET,
            max_slippage_bps=Decimal("25"),
        ),
        risk=RiskConfig(hard_max_unhedged_usdt=Decimal("1500")),
    )

    async def _run() -> None:
        bus = AsyncEventBus()
        gw = _FakeSameSymbolBinanceGateway(
            cfg.exchange, ExchangeCredentials("k", "s", simulated=True), bus
        )
        engine = ArbitrageExecutionEngine(cfg, gw, bus, tick_interval_sec=0.02)

        async def _drive() -> None:
            for _ in range(50):
                if engine.fsm.state == TaskState.RUNNING and gw.open_orders:
                    break
                await asyncio.sleep(0.01)
            spot_book = engine.get_book_for_leg(engine.leg_plan.spot_leg)
            perp_book = engine.get_book_for_leg(engine.leg_plan.perp_leg)
            assert spot_book is not None and spot_book.best_bid is not None
            assert perp_book is not None and perp_book.best_bid is not None
            assert spot_book.best_bid.price == Decimal("60000.00")
            assert perp_book.best_bid.price == Decimal("60020.0")
            assert engine._maker_meta is not None and engine._maker_meta.inst_type != InstrumentType.PERP
            assert engine._taker_meta is not None and engine._taker_meta.inst_type == InstrumentType.PERP

            await gw.trigger_fill_open_maker()

        await asyncio.gather(asyncio.wait_for(engine.start(), timeout=5.0), _drive())
        assert engine.fsm.state == TaskState.COMPLETED
        assert abs(engine.accumulator.effective_unhedged_signed_base) < Decimal("0.001")

    asyncio.run(_run())
