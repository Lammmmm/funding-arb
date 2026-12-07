"""Unit tests for WP-01: OKX V5 REST Gateway, HMAC-SHA256 signer, and error mappings."""

import asyncio
import base64
from decimal import Decimal
import hashlib
import hmac
import json
from typing import Any

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    AccountMode,
    InstrumentType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    PositionMode,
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
    PreTradeCheckError,
    RateLimitError,
)
from funding_arb.core.types import AmendOrderRequest, InstrumentMeta, OrderRequest, OrderState
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.http_client import OkxHttpClient, sign_okx_request
from funding_arb.gateways.okx.mapper import (
    build_okx_amend_payload,
    build_okx_order_payload,
    sanitize_okx_tag,
)


def _spot_instrument_raw() -> dict[str, Any]:
    return {
        "instType": "SPOT",
        "instId": "BTC-USDT",
        "baseCcy": "BTC",
        "quoteCcy": "USDT",
        "tickSz": "0.1",
        "lotSz": "0.00001",
        "minSz": "0.00001",
        "maxMktSz": "100",
    }


def _swap_instrument_raw() -> dict[str, Any]:
    return {
        "instType": "SWAP",
        "instId": "BTC-USDT-SWAP",
        "ctVal": "0.01",
        "ctValCcy": "BTC",
        "settleCcy": "USDT",
        "tickSz": "0.1",
        "lotSz": "1",
        "minSz": "1",
        "maxMktSz": "10000",
    }


def _make_gateway(
    handler: Any,
    *,
    simulated: bool = True,
    account_mode: AccountMode = AccountMode.UNIFIED_MULTI_CCY,
    pos_mode: PositionMode = PositionMode.NET,
) -> OkxExchangeGateway:
    cfg = ExchangeConfig(
        venue=VenueId.OKX,
        account_mode=account_mode,
        margin_mode=MarginMode.CROSS,
        leverage=3,
        pos_mode=pos_mode,
    )
    creds = ExchangeCredentials(
        api_key="test_api_key",
        api_secret="test_api_secret",
        passphrase="test_passphrase",
        simulated=simulated,
    )
    bus = AsyncEventBus()
    transport = httpx.MockTransport(handler)
    return OkxExchangeGateway(cfg, creds, bus, http_transport=transport)


def test_okx_hmac_signing_and_simulated_header() -> None:
    captured: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"code": "0", "msg": "", "data": [{"ok": True}]})

    async def _run() -> None:
        creds_demo = ExchangeCredentials(
            api_key="k1", api_secret="secret123", passphrase="p1", simulated=True
        )
        client = OkxHttpClient(
            creds_demo,
            transport=httpx.MockTransport(handler),
            timestamp_provider=lambda: "2026-01-01T00:00:00.123Z",
        )
        await client.get("/api/v5/account/balance", params={"ccy": "BTC"}, auth=True)
        await client.post("/api/v5/trade/order", body={"instId": "BTC-USDT", "sz": "0.01"}, auth=True)
        await client.close()

        creds_live = ExchangeCredentials(
            api_key="k1", api_secret="secret123", passphrase="p1", simulated=False
        )
        live_client = OkxHttpClient(
            creds_live,
            transport=httpx.MockTransport(handler),
            timestamp_provider=lambda: "2026-01-01T00:00:00.123Z",
        )
        await live_client.get("/api/v5/public/instruments", params={"instType": "SPOT"}, auth=False)
        await live_client.close()

    asyncio.run(_run())
    assert len(captured) == 3

    get_req, post_req, live_pub_req = captured
    assert get_req.headers["x-simulated-trading"] == "1"
    assert get_req.headers["OK-ACCESS-KEY"] == "k1"
    assert get_req.headers["OK-ACCESS-TIMESTAMP"] == "2026-01-01T00:00:00.123Z"
    assert get_req.headers["OK-ACCESS-PASSPHRASE"] == "p1"

    expected_get_prehash = "2026-01-01T00:00:00.123ZGET/api/v5/account/balance?ccy=BTC"
    expected_get_sig = base64.b64encode(
        hmac.new(b"secret123", expected_get_prehash.encode("utf-8"), hashlib.sha256).digest()
    ).decode("ascii")
    assert get_req.headers["OK-ACCESS-SIGN"] == expected_get_sig
    assert sign_okx_request(
        "2026-01-01T00:00:00.123Z", "GET", "/api/v5/account/balance?ccy=BTC", "", "secret123"
    ) == expected_get_sig

    expected_body = '{"instId":"BTC-USDT","sz":"0.01"}'
    expected_post_prehash = f"2026-01-01T00:00:00.123ZPOST/api/v5/trade/order{expected_body}"
    expected_post_sig = base64.b64encode(
        hmac.new(b"secret123", expected_post_prehash.encode("utf-8"), hashlib.sha256).digest()
    ).decode("ascii")
    assert post_req.headers["OK-ACCESS-SIGN"] == expected_post_sig
    assert post_req.content.decode("utf-8") == expected_body

    assert "x-simulated-trading" not in live_pub_req.headers
    assert "OK-ACCESS-SIGN" not in live_pub_req.headers


def test_okx_gateway_instruments_orders_amend_and_cancel() -> None:
    calls: list[tuple[str, str, dict[str, Any] | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8")) if request.content else None
        calls.append((request.method, str(request.url.raw_path.decode("ascii")), body))
        path = request.url.path
        q = request.url.params

        if path == "/api/v5/public/instruments":
            if q.get("instId") == "BTC-USDT":
                return httpx.Response(200, json={"code": "0", "data": [_spot_instrument_raw()]})
            if q.get("instId") == "BTC-USDT-SWAP":
                return httpx.Response(200, json={"code": "0", "data": [_swap_instrument_raw()]})

        if path == "/api/v5/trade/order" and request.method == "POST":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [{"clOrdId": body["clOrdId"], "ordId": "okx_ord_1", "sCode": "0", "sMsg": ""}],
                },
            )

        if path == "/api/v5/trade/amend-order":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [{"clOrdId": body.get("clOrdId", ""), "ordId": body.get("ordId", ""), "sCode": "0", "sMsg": ""}],
                },
            )

        if path == "/api/v5/trade/order" and request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instId": "BTC-USDT-SWAP",
                            "ordId": "okx_ord_1",
                            "clOrdId": "perp_cl_1",
                            "px": "60010.0",
                            "sz": "3",
                            "accFillSz": "2",
                            "avgPx": "60009.5",
                            "fee": "-0.600095",
                            "feeCcy": "USDT",
                            "side": "sell",
                            "ordType": "market",
                            "state": "partially_filled",
                            "cTime": "1700000001000",
                            "uTime": "1700000002000",
                        }
                    ],
                },
            )

        if path == "/api/v5/trade/orders-pending":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instId": "BTC-USDT",
                            "ordId": "spot_o1",
                            "clOrdId": "spot_cl_1",
                            "px": "60000.0",
                            "sz": "0.02",
                            "accFillSz": "0",
                            "avgPx": "0",
                            "fee": "0",
                            "feeCcy": "BTC",
                            "side": "buy",
                            "ordType": "post_only",
                            "state": "live",
                            "cTime": "1700000001000",
                            "uTime": "1700000001000",
                        },
                        {
                            "instId": "BTC-USDT",
                            "ordId": "spot_o2",
                            "clOrdId": "spot_cl_2",
                            "px": "59999.0",
                            "sz": "0.01",
                            "accFillSz": "0",
                            "avgPx": "0",
                            "fee": "0",
                            "feeCcy": "BTC",
                            "side": "buy",
                            "ordType": "post_only",
                            "state": "live",
                            "cTime": "1700000001000",
                            "uTime": "1700000001000",
                        },
                    ],
                },
            )

        if path == "/api/v5/trade/cancel-order":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"ordId": "okx_ord_1", "sCode": "0", "sMsg": ""}]},
            )

        if path == "/api/v5/trade/cancel-batch-orders":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"ordId": item["ordId"], "sCode": "0", "sMsg": ""} for item in body
                    ],
                },
            )

        raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    async def _run() -> None:
        gw = _make_gateway(handler)
        await gw.connect()

        # Meta cache verification (called twice -> 1 HTTP call per instrument)
        spot_meta = await gw.get_instrument_meta("BTC-USDT", InstrumentType.SPOT)
        spot_meta_2 = await gw.get_instrument_meta("BTC-USDT", InstrumentType.SPOT)
        perp_meta = await gw.get_instrument_meta("BTC-USDT-SWAP", InstrumentType.PERP)
        assert spot_meta is spot_meta_2
        assert spot_meta.contract_val == Decimal("1")
        assert perp_meta.is_contract and perp_meta.contract_val == Decimal("0.01")

        # Spot market buy enforces tgtCcy="base_ccy"
        spot_state = await gw.place_order(
            OrderRequest(
                client_order_id="spot_mkt_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.SPOT,
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                qty_base=Decimal("0.02"),
            )
        )
        assert spot_state.qty_base == Decimal("0.02")
        spot_post = [b for m, p, b in calls if m == "POST" and p == "/api/v5/trade/order"][0]
        assert spot_post["tgtCcy"] == "base_ccy"
        assert spot_post["tdMode"] == "cash"

        # Swap order converts 0.03 BTC -> 3 contracts
        perp_state = await gw.place_order(
            OrderRequest(
                client_order_id="perp_cl_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                side=OrderSide.SELL,
                order_type=OrderType.POST_ONLY,
                qty_base=Decimal("0.03"),
                price=Decimal("60000.0"),
                margin_mode=MarginMode.CROSS,
            )
        )
        assert perp_state.qty_base == Decimal("0.03")
        perp_post = [b for m, p, b in calls if m == "POST" and p == "/api/v5/trade/order"][1]
        assert perp_post["sz"] == "3"
        assert perp_post["ordType"] == "post_only"

        # Amend swap order: 0.02 BTC -> newSz="2"
        amended = await gw.amend_order(
            AmendOrderRequest(
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                client_order_id="perp_cl_1",
                exchange_order_id="okx_ord_1",
                new_price=Decimal("60010.0"),
                new_qty_base=Decimal("0.02"),
            )
        )
        assert amended.price == Decimal("60010.0")
        assert amended.qty_base == Decimal("0.02")
        amend_body = [b for m, p, b in calls if p == "/api/v5/trade/amend-order"][0]
        assert amend_body["newSz"] == "2"
        assert amend_body["newPx"] == "60010"

        # Get order converts contracts back to base and inverts OKX negative fee -> positive cost
        queried = await gw.get_order(
            "BTC-USDT-SWAP", InstrumentType.PERP, client_order_id="perp_cl_1"
        )
        assert queried.qty_base == Decimal("0.03")
        assert queried.filled_qty_base == Decimal("0.02")
        assert queried.fee_paid == Decimal("0.600095")
        assert queried.status == OrderStatus.PARTIALLY_FILLED

        assert await gw.cancel_order("BTC-USDT-SWAP", InstrumentType.PERP, client_order_id="perp_cl_1")
        canceled_cnt = await gw.cancel_all_orders("BTC-USDT", InstrumentType.SPOT)
        assert canceled_cnt == 2

        await gw.close()

    asyncio.run(_run())


def test_okx_tag_sanitization_and_margin_market_payload(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    assert sanitize_okx_tag("arb_maker") == "arbmaker"
    assert sanitize_okx_tag("arb-taker-123") == "arbtaker123"
    with pytest.raises(ValueError, match="Invalid OKX order tag"):
        sanitize_okx_tag("___---")

    margin_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.00001"),
        min_size=Decimal("0.00001"),
    )
    margin_mkt_req = OrderRequest(
        client_order_id="cl_mgn_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        margin_mode=MarginMode.CROSS,
        auto_borrow_repay=True,
        reduce_only=True,
        tag="arb_taker",
    )
    margin_payload = build_okx_order_payload(margin_mkt_req, margin_meta)
    assert margin_payload["ccy"] == "USDT"
    assert "tgtCcy" not in margin_payload
    assert margin_payload["tag"] == "arbtaker"

    spot_mkt_req = OrderRequest(
        client_order_id="cl_spot_mkt",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        tag="arbmaker",
    )
    spot_payload = build_okx_order_payload(spot_mkt_req, okx_btc_spot_meta)
    assert spot_payload["tgtCcy"] == "base_ccy"
    assert "ccy" not in spot_payload
    assert spot_payload["tag"] == "arbmaker"


def test_okx_margin_meta_queries_margin_and_amend_tick_preserves_fills(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    queried_inst_types: list[str] = []

    def make_gateway_with_inflight_ws_fill() -> tuple[OkxExchangeGateway, AsyncEventBus]:
        bus = AsyncEventBus()
        cfg = ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3)
        creds = ExchangeCredentials("k", "s", "p", simulated=True)

        async def async_handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/api/v5/public/instruments":
                inst_type_param = request.url.params.get("instType", "")
                queried_inst_types.append(inst_type_param)
                raw = _spot_instrument_raw()
                raw["instType"] = inst_type_param
                return httpx.Response(200, json={"code": "0", "data": [raw]})
            if path == "/api/v5/trade/order":
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            if path == "/api/v5/trade/amend-order":
                # Simulate WS OrderState update arriving while amend HTTP request is in flight!
                await bus.publish(
                    OrderState(
                        client_order_id="cl_am_1",
                        exchange_order_id="ord_am_1",
                        venue=VenueId.OKX,
                        symbol="BTC-USDT",
                        inst_type=InstrumentType.MARGIN,
                        side=OrderSide.SELL,
                        order_type=OrderType.POST_ONLY,
                        price=Decimal("60000.0"),
                        qty_base=Decimal("0.1"),
                        filled_qty_base=Decimal("0.04"),
                        avg_fill_price=Decimal("60000.0"),
                        status=OrderStatus.PARTIALLY_FILLED,
                        created_ts_ms=111111,
                    )
                )
                body = json.loads(request.content.decode("utf-8"))
                # SELL unaligned 60001.23 -> ceiling to 60001.3
                assert body["newPx"] == "60001.3"
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            raise AssertionError(f"Unexpected path: {path}")

        transport = httpx.MockTransport(async_handler)
        gw = OkxExchangeGateway(cfg, creds, bus, http_transport=transport)
        return gw, bus

    # Verify build_okx_amend_payload tick rounding directly for BUY (floor) vs SELL (ceiling)
    buy_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.29"),
            side=OrderSide.BUY,
        ),
        okx_btc_spot_meta,
    )
    assert buy_amend["newPx"] == "60001.2"
    sell_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.21"),
            side=OrderSide.SELL,
        ),
        okx_btc_spot_meta,
    )
    assert sell_amend["newPx"] == "60001.3"

    async def _run() -> None:
        gw, _ = make_gateway_with_inflight_ws_fill()
        await gw.connect()
        meta = await gw.get_instrument_meta("BTC-USDT", InstrumentType.MARGIN)
        assert meta.inst_type == InstrumentType.MARGIN
        assert queried_inst_types == ["MARGIN"]

        await gw.place_order(
            OrderRequest(
                client_order_id="cl_am_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                side=OrderSide.SELL,
                order_type=OrderType.POST_ONLY,
                qty_base=Decimal("0.1"),
                price=Decimal("60000.0"),
            )
        )
        amended = await gw.amend_order(
            AmendOrderRequest(
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                client_order_id="cl_am_1",
                exchange_order_id="ord_am_1",
                new_price=Decimal("60001.23"),
                side=OrderSide.SELL,
            )
        )
        assert amended.filled_qty_base == Decimal("0.04")
        assert amended.status == OrderStatus.PARTIALLY_FILLED
        assert amended.created_ts_ms == 111111
        assert amended.price == Decimal("60001.3")
        await gw.close()

    asyncio.run(_run())


def test_okx_auto_loan_enable_and_failure_blocking() -> None:
    set_auto_loan_calls: list[dict[str, Any]] = []

    def handler_ok(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            body = json.loads(request.content.decode("utf-8"))
            set_auto_loan_calls.append(body)
            return httpx.Response(200, json={"code": "0", "data": [{"autoLoan": True}]})
        if request.url.path == "/api/v5/account/set-leverage":
            return httpx.Response(200, json={"code": "0", "data": [{"lever": "3"}]})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    def handler_fail(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            return httpx.Response(200, json={"code": "51000", "msg": "Cannot enable autoLoan", "data": []})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    async def _run() -> None:
        gw_ok = _make_gateway(handler_ok)
        await gw_ok.connect()
        await gw_ok.configure_account_for_arb("BTC-USDT-SWAP", 3, MarginMode.CROSS)
        await gw_ok.ensure_auto_loan_enabled()
        await gw_ok.close()
        assert set_auto_loan_calls == [{"autoLoan": True}]

        gw_fail = _make_gateway(handler_fail)
        await gw_fail.connect()
        with pytest.raises(PreTradeCheckError, match="autoLoan"):
            await gw_fail.ensure_auto_loan_enabled()
        await gw_fail.close()

    asyncio.run(_run())

    instrument_gets = [c for c in calls if c[0] == "GET" and "/public/instruments" in c[1]]
    assert len(instrument_gets) == 2  # Spot cached on second call


def test_okx_gateway_market_data_account_and_positions() -> None:
    post_bodies: list[tuple[str, dict[str, Any]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = request.url.params
        if request.method == "POST":
            body = json.loads(request.content.decode("utf-8"))
            post_bodies.append((path, body))

        if path == "/api/v5/public/instruments":
            if q.get("instId") == "BTC-USDT":
                return httpx.Response(200, json={"code": "0", "data": [_spot_instrument_raw()]})
            return httpx.Response(200, json={"code": "0", "data": [_swap_instrument_raw()]})

        if path == "/api/v5/account/balance":
            if q.get("ccy") == "BTC":
                return httpx.Response(
                    200,
                    json={
                        "code": "0",
                        "data": [
                            {
                                "totalEq": "100000.5",
                                "details": [
                                    {"ccy": "BTC", "eq": "-0.25", "cashBal": "0", "liab": "0.25"}
                                ],
                            }
                        ],
                    },
                )
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "totalEq": "100000.50",
                            "availEq": "85000.25",
                            "mmr": "1200.00",
                            "mgnRatio": "",
                            "uTime": "1700000005000",
                        }
                    ],
                },
            )

        if path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [{"acctLv": "3", "posMode": "long_short_mode", "autoLoan": True}],
                },
            )

        if path in {"/api/v5/account/set-position-mode", "/api/v5/account/set-leverage"}:
            return httpx.Response(200, json={"code": "0", "data": [{"ok": True}]})

        if path == "/api/v5/account/positions":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"instId": "BTC-USDT-SWAP", "pos": "-25", "posSide": "net"}]},
            )

        if path == "/api/v5/market/books":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "bids": [["60000.0", "15", "0", "2"]],
                            "asks": [["60001.0", "20", "0", "3"]],
                            "ts": "1700000006000",
                        }
                    ],
                },
            )

        if path == "/api/v5/public/funding-rate":
            # 4-hour interval (14,400,000 ms)
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instId": "ETH-USDT-SWAP",
                            "fundingRate": "0.00015",
                            "nextFundingRate": "0.00018",
                            "fundingTime": "1700014400000",
                            "nextFundingTime": "1700028800000",
                            "ts": "1700005000000",
                        }
                    ],
                },
            )

        if path == "/api/v5/account/interest-limits":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "records": [
                                {
                                    "ccy": "BTC",
                                    "rate": "0.000096",  # daily rate -> 0.000004/hr
                                    "availLoan": "12.5",
                                    "loanQuota": "20",
                                }
                            ]
                        }
                    ],
                },
            )

        raise AssertionError(f"Unexpected request: {request.method} {request.url}")

    async def _run() -> None:
        gw = _make_gateway(handler)
        await gw.connect()

        health = await gw.get_account_health()
        assert health.total_equity_usd == Decimal("100000.50")
        assert health.available_margin_usd == Decimal("85000.25")
        assert health.margin_ratio is None

        await gw.configure_account_for_arb("BTC-USDT-SWAP", leverage=3, margin_mode=MarginMode.CROSS)

        spot_pos = await gw.get_net_position_base("BTC-USDT", InstrumentType.MARGIN)
        perp_pos = await gw.get_net_position_base("BTC-USDT-SWAP", InstrumentType.PERP)
        assert spot_pos == Decimal("-0.25")
        assert perp_pos == Decimal("-0.25")  # -25 contracts * 0.01 ctVal

        book = await gw.get_orderbook("BTC-USDT-SWAP", InstrumentType.PERP, depth=5)
        assert book.best_bid is not None and book.best_bid.qty_base == Decimal("0.15")
        assert book.best_ask is not None and book.best_ask.qty_base == Decimal("0.20")

        funding = await gw.get_funding_snapshot("ETH-USDT-SWAP")
        assert funding.interval_hours == Decimal("4")
        assert funding.funding_rate == Decimal("0.00015")
        assert funding.predicted_rate == Decimal("0.00018")

        borrow = await gw.get_borrow_rate("BTC")
        assert borrow.hourly_rate == Decimal("0.000004")
        assert borrow.max_borrowable == Decimal("12.5")

        await gw.close()

    asyncio.run(_run())


def test_okx_tag_sanitization_and_margin_market_payload(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    assert sanitize_okx_tag("arb_maker") == "arbmaker"
    assert sanitize_okx_tag("arb-taker-123") == "arbtaker123"
    with pytest.raises(ValueError, match="Invalid OKX order tag"):
        sanitize_okx_tag("___---")

    margin_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.00001"),
        min_size=Decimal("0.00001"),
    )
    margin_mkt_req = OrderRequest(
        client_order_id="cl_mgn_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        margin_mode=MarginMode.CROSS,
        auto_borrow_repay=True,
        reduce_only=True,
        tag="arb_taker",
    )
    margin_payload = build_okx_order_payload(margin_mkt_req, margin_meta)
    assert margin_payload["ccy"] == "USDT"
    assert "tgtCcy" not in margin_payload
    assert margin_payload["tag"] == "arbtaker"

    spot_mkt_req = OrderRequest(
        client_order_id="cl_spot_mkt",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        tag="arbmaker",
    )
    spot_payload = build_okx_order_payload(spot_mkt_req, okx_btc_spot_meta)
    assert spot_payload["tgtCcy"] == "base_ccy"
    assert "ccy" not in spot_payload
    assert spot_payload["tag"] == "arbmaker"


def test_okx_margin_meta_queries_margin_and_amend_tick_preserves_fills(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    queried_inst_types: list[str] = []

    def make_gateway_with_inflight_ws_fill() -> tuple[OkxExchangeGateway, AsyncEventBus]:
        bus = AsyncEventBus()
        cfg = ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3)
        creds = ExchangeCredentials("k", "s", "p", simulated=True)

        async def async_handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/api/v5/public/instruments":
                inst_type_param = request.url.params.get("instType", "")
                queried_inst_types.append(inst_type_param)
                raw = _spot_instrument_raw()
                raw["instType"] = inst_type_param
                return httpx.Response(200, json={"code": "0", "data": [raw]})
            if path == "/api/v5/trade/order":
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            if path == "/api/v5/trade/amend-order":
                # Simulate WS OrderState update arriving while amend HTTP request is in flight!
                await bus.publish(
                    OrderState(
                        client_order_id="cl_am_1",
                        exchange_order_id="ord_am_1",
                        venue=VenueId.OKX,
                        symbol="BTC-USDT",
                        inst_type=InstrumentType.MARGIN,
                        side=OrderSide.SELL,
                        order_type=OrderType.POST_ONLY,
                        price=Decimal("60000.0"),
                        qty_base=Decimal("0.1"),
                        filled_qty_base=Decimal("0.04"),
                        avg_fill_price=Decimal("60000.0"),
                        status=OrderStatus.PARTIALLY_FILLED,
                        created_ts_ms=111111,
                    )
                )
                body = json.loads(request.content.decode("utf-8"))
                # SELL unaligned 60001.23 -> ceiling to 60001.3
                assert body["newPx"] == "60001.3"
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            raise AssertionError(f"Unexpected path: {path}")

        transport = httpx.MockTransport(async_handler)
        gw = OkxExchangeGateway(cfg, creds, bus, http_transport=transport)
        return gw, bus

    # Verify build_okx_amend_payload tick rounding directly for BUY (floor) vs SELL (ceiling)
    buy_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.29"),
            side=OrderSide.BUY,
        ),
        okx_btc_spot_meta,
    )
    assert buy_amend["newPx"] == "60001.2"
    sell_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.21"),
            side=OrderSide.SELL,
        ),
        okx_btc_spot_meta,
    )
    assert sell_amend["newPx"] == "60001.3"

    async def _run() -> None:
        gw, _ = make_gateway_with_inflight_ws_fill()
        await gw.connect()
        meta = await gw.get_instrument_meta("BTC-USDT", InstrumentType.MARGIN)
        assert meta.inst_type == InstrumentType.MARGIN
        assert queried_inst_types == ["MARGIN"]

        await gw.place_order(
            OrderRequest(
                client_order_id="cl_am_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                side=OrderSide.SELL,
                order_type=OrderType.POST_ONLY,
                qty_base=Decimal("0.1"),
                price=Decimal("60000.0"),
            )
        )
        amended = await gw.amend_order(
            AmendOrderRequest(
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                client_order_id="cl_am_1",
                exchange_order_id="ord_am_1",
                new_price=Decimal("60001.23"),
                side=OrderSide.SELL,
            )
        )
        assert amended.filled_qty_base == Decimal("0.04")
        assert amended.status == OrderStatus.PARTIALLY_FILLED
        assert amended.created_ts_ms == 111111
        assert amended.price == Decimal("60001.3")
        await gw.close()

    asyncio.run(_run())


def test_okx_auto_loan_enable_and_failure_blocking() -> None:
    set_auto_loan_calls: list[dict[str, Any]] = []

    def handler_ok(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            body = json.loads(request.content.decode("utf-8"))
            set_auto_loan_calls.append(body)
            return httpx.Response(200, json={"code": "0", "data": [{"autoLoan": True}]})
        if request.url.path == "/api/v5/account/set-leverage":
            return httpx.Response(200, json={"code": "0", "data": [{"lever": "3"}]})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    def handler_fail(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            return httpx.Response(200, json={"code": "51000", "msg": "Cannot enable autoLoan", "data": []})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    async def _run() -> None:
        gw_ok = _make_gateway(handler_ok)
        await gw_ok.connect()
        await gw_ok.configure_account_for_arb("BTC-USDT-SWAP", 3, MarginMode.CROSS)
        await gw_ok.ensure_auto_loan_enabled()
        await gw_ok.close()
        assert set_auto_loan_calls == [{"autoLoan": True}]

        gw_fail = _make_gateway(handler_fail)
        await gw_fail.connect()
        with pytest.raises(PreTradeCheckError, match="autoLoan"):
            await gw_fail.ensure_auto_loan_enabled()
        await gw_fail.close()

    asyncio.run(_run())

    assert ("/api/v5/account/set-position-mode", {"posMode": "net_mode"}) in post_bodies
    assert (
        "/api/v5/account/set-leverage",
        {"instId": "BTC-USDT-SWAP", "lever": "3", "mgnMode": "cross"},
    ) in post_bodies


def test_okx_account_mode_incompatible_raises_pretrade_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "1", "posMode": "net_mode"}]},
            )
        raise AssertionError(f"Unexpected call: {request.url}")

    async def _run() -> None:
        gw = _make_gateway(handler)
        await gw.connect()
        with pytest.raises(PreTradeCheckError, match="acctLv='1'"):
            await gw.configure_account_for_arb("BTC-USDT-SWAP", 3, MarginMode.CROSS)
        await gw.close()

    asyncio.run(_run())


def test_okx_tag_sanitization_and_margin_market_payload(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    assert sanitize_okx_tag("arb_maker") == "arbmaker"
    assert sanitize_okx_tag("arb-taker-123") == "arbtaker123"
    with pytest.raises(ValueError, match="Invalid OKX order tag"):
        sanitize_okx_tag("___---")

    margin_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.00001"),
        min_size=Decimal("0.00001"),
    )
    margin_mkt_req = OrderRequest(
        client_order_id="cl_mgn_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        margin_mode=MarginMode.CROSS,
        auto_borrow_repay=True,
        reduce_only=True,
        tag="arb_taker",
    )
    margin_payload = build_okx_order_payload(margin_mkt_req, margin_meta)
    assert margin_payload["ccy"] == "USDT"
    assert "tgtCcy" not in margin_payload
    assert margin_payload["tag"] == "arbtaker"

    spot_mkt_req = OrderRequest(
        client_order_id="cl_spot_mkt",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        tag="arbmaker",
    )
    spot_payload = build_okx_order_payload(spot_mkt_req, okx_btc_spot_meta)
    assert spot_payload["tgtCcy"] == "base_ccy"
    assert "ccy" not in spot_payload
    assert spot_payload["tag"] == "arbmaker"


def test_okx_margin_meta_queries_margin_and_amend_tick_preserves_fills(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    queried_inst_types: list[str] = []

    def make_gateway_with_inflight_ws_fill() -> tuple[OkxExchangeGateway, AsyncEventBus]:
        bus = AsyncEventBus()
        cfg = ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3)
        creds = ExchangeCredentials("k", "s", "p", simulated=True)

        async def async_handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/api/v5/public/instruments":
                inst_type_param = request.url.params.get("instType", "")
                queried_inst_types.append(inst_type_param)
                raw = _spot_instrument_raw()
                raw["instType"] = inst_type_param
                return httpx.Response(200, json={"code": "0", "data": [raw]})
            if path == "/api/v5/trade/order":
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            if path == "/api/v5/trade/amend-order":
                # Simulate WS OrderState update arriving while amend HTTP request is in flight!
                await bus.publish(
                    OrderState(
                        client_order_id="cl_am_1",
                        exchange_order_id="ord_am_1",
                        venue=VenueId.OKX,
                        symbol="BTC-USDT",
                        inst_type=InstrumentType.MARGIN,
                        side=OrderSide.SELL,
                        order_type=OrderType.POST_ONLY,
                        price=Decimal("60000.0"),
                        qty_base=Decimal("0.1"),
                        filled_qty_base=Decimal("0.04"),
                        avg_fill_price=Decimal("60000.0"),
                        status=OrderStatus.PARTIALLY_FILLED,
                        created_ts_ms=111111,
                    )
                )
                body = json.loads(request.content.decode("utf-8"))
                # SELL unaligned 60001.23 -> ceiling to 60001.3
                assert body["newPx"] == "60001.3"
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            raise AssertionError(f"Unexpected path: {path}")

        transport = httpx.MockTransport(async_handler)
        gw = OkxExchangeGateway(cfg, creds, bus, http_transport=transport)
        return gw, bus

    # Verify build_okx_amend_payload tick rounding directly for BUY (floor) vs SELL (ceiling)
    buy_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.29"),
            side=OrderSide.BUY,
        ),
        okx_btc_spot_meta,
    )
    assert buy_amend["newPx"] == "60001.2"
    sell_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.21"),
            side=OrderSide.SELL,
        ),
        okx_btc_spot_meta,
    )
    assert sell_amend["newPx"] == "60001.3"

    async def _run() -> None:
        gw, _ = make_gateway_with_inflight_ws_fill()
        await gw.connect()
        meta = await gw.get_instrument_meta("BTC-USDT", InstrumentType.MARGIN)
        assert meta.inst_type == InstrumentType.MARGIN
        assert queried_inst_types == ["MARGIN"]

        await gw.place_order(
            OrderRequest(
                client_order_id="cl_am_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                side=OrderSide.SELL,
                order_type=OrderType.POST_ONLY,
                qty_base=Decimal("0.1"),
                price=Decimal("60000.0"),
            )
        )
        amended = await gw.amend_order(
            AmendOrderRequest(
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                client_order_id="cl_am_1",
                exchange_order_id="ord_am_1",
                new_price=Decimal("60001.23"),
                side=OrderSide.SELL,
            )
        )
        assert amended.filled_qty_base == Decimal("0.04")
        assert amended.status == OrderStatus.PARTIALLY_FILLED
        assert amended.created_ts_ms == 111111
        assert amended.price == Decimal("60001.3")
        await gw.close()

    asyncio.run(_run())


def test_okx_auto_loan_enable_and_failure_blocking() -> None:
    set_auto_loan_calls: list[dict[str, Any]] = []

    def handler_ok(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            body = json.loads(request.content.decode("utf-8"))
            set_auto_loan_calls.append(body)
            return httpx.Response(200, json={"code": "0", "data": [{"autoLoan": True}]})
        if request.url.path == "/api/v5/account/set-leverage":
            return httpx.Response(200, json={"code": "0", "data": [{"lever": "3"}]})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    def handler_fail(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            return httpx.Response(200, json={"code": "51000", "msg": "Cannot enable autoLoan", "data": []})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    async def _run() -> None:
        gw_ok = _make_gateway(handler_ok)
        await gw_ok.connect()
        await gw_ok.configure_account_for_arb("BTC-USDT-SWAP", 3, MarginMode.CROSS)
        await gw_ok.ensure_auto_loan_enabled()
        await gw_ok.close()
        assert set_auto_loan_calls == [{"autoLoan": True}]

        gw_fail = _make_gateway(handler_fail)
        await gw_fail.connect()
        with pytest.raises(PreTradeCheckError, match="autoLoan"):
            await gw_fail.ensure_auto_loan_enabled()
        await gw_fail.close()

    asyncio.run(_run())



@pytest.mark.parametrize(
    ("status_code", "payload", "expected_exc"),
    [
        (200, {"code": "50011", "msg": "Too Many Requests", "data": []}, RateLimitError),
        (
            200,
            {
                "code": "1",
                "msg": "All operations failed",
                "data": [{"sCode": "51019", "sMsg": "Post only order failed"}],
            },
            PostOnlyRejectedError,
        ),
        (
            200,
            {
                "code": "1",
                "msg": "Order placement failed",
                "data": [{"sCode": "51008", "sMsg": "Insufficient margin"}],
            },
            InsufficientMarginError,
        ),
        (
            200,
            {
                "code": "1",
                "msg": "Order cancellation failed",
                "data": [{"sCode": "51400", "sMsg": "Order does not exist"}],
            },
            OrderNotFoundError,
        ),
        (
            200,
            {
                "code": "1",
                "msg": "Order amendment failed",
                "data": [{"sCode": "51502", "sMsg": "Order already filled"}],
            },
            OrderNotFoundError,
        ),
        (
            200,
            {
                "code": "1",
                "msg": "Order amendment failed",
                "data": [{"sCode": "51503", "sMsg": "Your order has already been filled or canceled."}],
            },
            OrderNotFoundError,
        ),
        (
            200,
            {
                "code": "1",
                "msg": "All operations failed",
                "data": [
                    {
                        "sCode": "50124",
                        "sMsg": "This API Key does not have trading permission for the market",
                    }
                ],
            },
            PermissionDeniedError,
        ),
        (200, {"code": "50110", "msg": "IP not allowed", "data": []}, PermissionDeniedError),
        (200, {"code": "50120", "msg": "Permission denied", "data": []}, PermissionDeniedError),
        (
            200,
            {
                "code": "1",
                "msg": "Order failed",
                "data": [{"sCode": "51010", "sMsg": "Request unsupported under current account mode"}],
            },
            PermissionDeniedError,
        ),
        (401, {"code": "0", "msg": "Unauthorized"}, PermissionDeniedError),
        (403, {"code": "0", "msg": "Forbidden"}, PermissionDeniedError),
        (429, {"code": "50011", "msg": "Rate limit"}, RateLimitError),
        (502, {"message": "Bad Gateway"}, NetworkTransientError),
    ],
)
def test_okx_error_code_mapping(
    status_code: int,
    payload: dict[str, Any],
    expected_exc: type[Exception],
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/public/instruments":
            return httpx.Response(200, json={"code": "0", "data": [_spot_instrument_raw()]})
        return httpx.Response(status_code, json=payload)

    async def _run() -> None:
        gw = _make_gateway(handler)
        await gw.connect()
        with pytest.raises(expected_exc):
            await gw.place_order(
                OrderRequest(
                    client_order_id="err_cl_1",
                    venue=VenueId.OKX,
                    symbol="BTC-USDT",
                    inst_type=InstrumentType.SPOT,
                    side=OrderSide.BUY,
                    order_type=OrderType.POST_ONLY,
                    qty_base=Decimal("0.01"),
                    price=Decimal("60000"),
                )
            )
        await gw.close()

    asyncio.run(_run())


def test_okx_tag_sanitization_and_margin_market_payload(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    assert sanitize_okx_tag("arb_maker") == "arbmaker"
    assert sanitize_okx_tag("arb-taker-123") == "arbtaker123"
    with pytest.raises(ValueError, match="Invalid OKX order tag"):
        sanitize_okx_tag("___---")

    margin_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.00001"),
        min_size=Decimal("0.00001"),
    )
    margin_mkt_req = OrderRequest(
        client_order_id="cl_mgn_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        margin_mode=MarginMode.CROSS,
        auto_borrow_repay=True,
        reduce_only=True,
        tag="arb_taker",
    )
    margin_payload = build_okx_order_payload(margin_mkt_req, margin_meta)
    assert margin_payload["ccy"] == "USDT"
    assert "tgtCcy" not in margin_payload
    assert margin_payload["tag"] == "arbtaker"

    spot_mkt_req = OrderRequest(
        client_order_id="cl_spot_mkt",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
        tag="arbmaker",
    )
    spot_payload = build_okx_order_payload(spot_mkt_req, okx_btc_spot_meta)
    assert spot_payload["tgtCcy"] == "base_ccy"
    assert "ccy" not in spot_payload
    assert spot_payload["tag"] == "arbmaker"


def test_okx_margin_meta_queries_margin_and_amend_tick_preserves_fills(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    queried_inst_types: list[str] = []

    def make_gateway_with_inflight_ws_fill() -> tuple[OkxExchangeGateway, AsyncEventBus]:
        bus = AsyncEventBus()
        cfg = ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3)
        creds = ExchangeCredentials("k", "s", "p", simulated=True)

        async def async_handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/api/v5/public/instruments":
                inst_type_param = request.url.params.get("instType", "")
                queried_inst_types.append(inst_type_param)
                raw = _spot_instrument_raw()
                raw["instType"] = inst_type_param
                return httpx.Response(200, json={"code": "0", "data": [raw]})
            if path == "/api/v5/trade/order":
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            if path == "/api/v5/trade/amend-order":
                # Simulate WS OrderState update arriving while amend HTTP request is in flight!
                await bus.publish(
                    OrderState(
                        client_order_id="cl_am_1",
                        exchange_order_id="ord_am_1",
                        venue=VenueId.OKX,
                        symbol="BTC-USDT",
                        inst_type=InstrumentType.MARGIN,
                        side=OrderSide.SELL,
                        order_type=OrderType.POST_ONLY,
                        price=Decimal("60000.0"),
                        qty_base=Decimal("0.1"),
                        filled_qty_base=Decimal("0.04"),
                        avg_fill_price=Decimal("60000.0"),
                        status=OrderStatus.PARTIALLY_FILLED,
                        created_ts_ms=111111,
                    )
                )
                body = json.loads(request.content.decode("utf-8"))
                # SELL unaligned 60001.23 -> ceiling to 60001.3
                assert body["newPx"] == "60001.3"
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"clOrdId": "cl_am_1", "ordId": "ord_am_1", "sCode": "0"}]},
                )
            raise AssertionError(f"Unexpected path: {path}")

        transport = httpx.MockTransport(async_handler)
        gw = OkxExchangeGateway(cfg, creds, bus, http_transport=transport)
        return gw, bus

    # Verify build_okx_amend_payload tick rounding directly for BUY (floor) vs SELL (ceiling)
    buy_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.29"),
            side=OrderSide.BUY,
        ),
        okx_btc_spot_meta,
    )
    assert buy_amend["newPx"] == "60001.2"
    sell_amend = build_okx_amend_payload(
        AmendOrderRequest(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            client_order_id="c1",
            new_price=Decimal("60001.21"),
            side=OrderSide.SELL,
        ),
        okx_btc_spot_meta,
    )
    assert sell_amend["newPx"] == "60001.3"

    async def _run() -> None:
        gw, _ = make_gateway_with_inflight_ws_fill()
        await gw.connect()
        meta = await gw.get_instrument_meta("BTC-USDT", InstrumentType.MARGIN)
        assert meta.inst_type == InstrumentType.MARGIN
        assert queried_inst_types == ["MARGIN"]

        await gw.place_order(
            OrderRequest(
                client_order_id="cl_am_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                side=OrderSide.SELL,
                order_type=OrderType.POST_ONLY,
                qty_base=Decimal("0.1"),
                price=Decimal("60000.0"),
            )
        )
        amended = await gw.amend_order(
            AmendOrderRequest(
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.MARGIN,
                client_order_id="cl_am_1",
                exchange_order_id="ord_am_1",
                new_price=Decimal("60001.23"),
                side=OrderSide.SELL,
            )
        )
        assert amended.filled_qty_base == Decimal("0.04")
        assert amended.status == OrderStatus.PARTIALLY_FILLED
        assert amended.created_ts_ms == 111111
        assert amended.price == Decimal("60001.3")
        await gw.close()

    asyncio.run(_run())


def test_okx_auto_loan_enable_and_failure_blocking() -> None:
    set_auto_loan_calls: list[dict[str, Any]] = []

    def handler_ok(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            body = json.loads(request.content.decode("utf-8"))
            set_auto_loan_calls.append(body)
            return httpx.Response(200, json={"code": "0", "data": [{"autoLoan": True}]})
        if request.url.path == "/api/v5/account/set-leverage":
            return httpx.Response(200, json={"code": "0", "data": [{"lever": "3"}]})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    def handler_fail(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": "3", "posMode": "net_mode", "autoLoan": False}]},
            )
        if request.url.path == "/api/v5/account/set-auto-loan":
            return httpx.Response(200, json={"code": "51000", "msg": "Cannot enable autoLoan", "data": []})
        raise AssertionError(f"Unexpected path: {request.url.path}")

    async def _run() -> None:
        gw_ok = _make_gateway(handler_ok)
        await gw_ok.connect()
        await gw_ok.configure_account_for_arb("BTC-USDT-SWAP", 3, MarginMode.CROSS)
        await gw_ok.ensure_auto_loan_enabled()
        await gw_ok.close()
        assert set_auto_loan_calls == [{"autoLoan": True}]

        gw_fail = _make_gateway(handler_fail)
        await gw_fail.connect()
        with pytest.raises(PreTradeCheckError, match="autoLoan"):
            await gw_fail.ensure_auto_loan_enabled()
        await gw_fail.close()

    asyncio.run(_run())

