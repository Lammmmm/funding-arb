"""Unit tests for WP-02: OKX V5 WebSocket Manager, parsers, heartbeat, and reconnect."""

import asyncio
import base64
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
import hashlib
import hmac
import json
from typing import Any

import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    OrderStatus,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.precision import compute_net_fill_delta
from funding_arb.core.types import FillEvent, InstrumentMeta, OrderBookSnapshot, OrderState
from funding_arb.gateways.okx.constants import (
    OKX_DEMO_WS_PRIVATE_URL,
    OKX_DEMO_WS_PUBLIC_URL,
    OKX_WS_PRIVATE_URL,
    OKX_WS_PUBLIC_URL,
)
from funding_arb.gateways.okx.ws_manager import OkxWsManager


class FakeWebSocket:
    """In-memory async fake WebSocket simulating OKX Public/Private streams."""

    def __init__(self, incoming: list[str | Exception]) -> None:
        self._queue: asyncio.Queue[str | Exception] = asyncio.Queue()
        for item in incoming:
            self._queue.put_nowait(item)
        self.sent: list[str] = []
        self.closed = False

    def push(self, item: str | Exception) -> None:
        self._queue.put_nowait(item)

    async def send(self, data: str) -> None:
        self.sent.append(data)
        if data == "ping":
            self._queue.put_nowait("pong")
            return
        try:
            payload = json.loads(data)
        except ValueError:
            return
        if payload.get("op") == "login":
            self._queue.put_nowait(json.dumps({"event": "login", "code": "0", "msg": ""}))
        elif payload.get("op") == "subscribe":
            for arg in payload.get("args", []):
                self._queue.put_nowait(json.dumps({"event": "subscribe", "arg": arg}))

    async def recv(self) -> str:
        item = await self._queue.get()
        if isinstance(item, Exception):
            raise item
        return item

    async def close(self) -> None:
        self.closed = True


def test_okx_ws_urls_and_login_signature() -> None:
    bus = AsyncEventBus()
    demo_ws = OkxWsManager(
        ExchangeCredentials("ak1", "sec1", "pass1", simulated=True),
        bus,
    )
    assert demo_ws.public_url == OKX_DEMO_WS_PUBLIC_URL
    assert demo_ws.private_url == OKX_DEMO_WS_PRIVATE_URL

    live_ws = OkxWsManager(
        ExchangeCredentials("ak1", "sec1", "pass1", simulated=False),
        bus,
    )
    assert live_ws.public_url == OKX_WS_PUBLIC_URL
    assert live_ws.private_url == OKX_WS_PRIVATE_URL

    login = live_ws.build_ws_login_payload(timestamp="1700000000")
    assert login["op"] == "login"
    arg = login["args"][0]
    expected_sign = base64.b64encode(
        hmac.new(
            b"sec1",
            b"1700000000GET/users/self/verify",
            hashlib.sha256,
        ).digest()
    ).decode("ascii")
    assert arg["apiKey"] == "ak1"
    assert arg["passphrase"] == "pass1"
    assert arg["timestamp"] == "1700000000"
    assert arg["sign"] == expected_sign


def test_okx_ws_books5_parser_spot_and_swap(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    bus = AsyncEventBus()
    received: list[OrderBookSnapshot] = []

    async def on_book(snap: OrderBookSnapshot) -> None:
        received.append(snap)

    bus.subscribe(OrderBookSnapshot, on_book)
    ws_mgr = OkxWsManager(
        ExchangeCredentials("ak", "sec", "pass", simulated=True),
        bus,
        meta_registry={
            ("BTC-USDT", InstrumentType.SPOT): okx_btc_spot_meta,
            ("BTC-USDT-SWAP", InstrumentType.PERP): okx_btc_perp_meta,
        },
    )

    spot_msg = json.dumps(
        {
            "arg": {"channel": "books5", "instId": "BTC-USDT"},
            "data": [
                {
                    "asks": [["60001.5", "0.75", "0", "2"]],
                    "bids": [["60000.0", "1.25", "0", "4"]],
                    "ts": "1700000001000",
                }
            ],
        }
    )
    swap_msg = json.dumps(
        {
            "arg": {"channel": "books5", "instId": "BTC-USDT-SWAP"},
            "data": [
                {
                    "asks": [["60010.0", "25", "0", "3"]],
                    "bids": [["60008.0", "40", "0", "5"]],
                    "ts": "1700000002000",
                }
            ],
        }
    )

    async def _run() -> None:
        await ws_mgr.handle_public_message(spot_msg)
        await ws_mgr.handle_public_message(swap_msg)

    asyncio.run(_run())
    assert len(received) == 2

    spot_book, swap_book = received
    assert spot_book.venue == VenueId.OKX
    assert spot_book.symbol == "BTC-USDT"
    assert spot_book.best_bid is not None and spot_book.best_bid.qty_base == Decimal("1.25")
    assert spot_book.best_ask is not None and spot_book.best_ask.qty_base == Decimal("0.75")

    assert swap_book.symbol == "BTC-USDT-SWAP"
    # 40 contracts * 0.01 ctVal = 0.40 BTC; 25 contracts * 0.01 = 0.25 BTC
    assert swap_book.best_bid is not None and swap_book.best_bid.qty_base == Decimal("0.40")
    assert swap_book.best_ask is not None and swap_book.best_ask.qty_base == Decimal("0.25")


def test_okx_ws_orders_parser_fills_fees_and_ordering(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    bus = AsyncEventBus()
    events: list[FillEvent | OrderState] = []

    async def on_fill(fill: FillEvent) -> None:
        events.append(fill)

    async def on_order(order: OrderState) -> None:
        events.append(order)

    bus.subscribe(FillEvent, on_fill)
    bus.subscribe(OrderState, on_order)

    ws_mgr = OkxWsManager(
        ExchangeCredentials("ak", "sec", "pass", simulated=True),
        bus,
        meta_registry={
            ("BTC-USDT", InstrumentType.SPOT): okx_btc_spot_meta,
            ("BTC-USDT-SWAP", InstrumentType.PERP): okx_btc_perp_meta,
        },
    )
    ws_mgr.register_order_role("mkr_spot_1", LegRole.MAKER)
    ws_mgr.register_order_role("hdg_perp_1", LegRole.TAKER)

    # 1. Live order resting with no fill -> only OrderState
    live_msg = json.dumps(
        {
            "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
            "data": [
                {
                    "instType": "SPOT",
                    "instId": "BTC-USDT",
                    "ordId": "o_live_1",
                    "clOrdId": "mkr_spot_1",
                    "px": "60000.0",
                    "sz": "0.1",
                    "accFillSz": "0",
                    "avgPx": "0",
                    "fillSz": "0",
                    "fillPx": "",
                    "tradeId": "",
                    "fee": "0",
                    "feeCcy": "BTC",
                    "side": "buy",
                    "ordType": "post_only",
                    "state": "live",
                    "cTime": "1700000000000",
                    "uTime": "1700000000100",
                }
            ],
        }
    )

    # 2. Spot buy filled with base-currency fee deducted (OKX fee negative -> our FillEvent positive)
    spot_fill_msg = json.dumps(
        {
            "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
            "data": [
                {
                    "instType": "SPOT",
                    "instId": "BTC-USDT",
                    "ordId": "o_live_1",
                    "clOrdId": "mkr_spot_1",
                    "px": "60000.0",
                    "sz": "0.1",
                    "accFillSz": "0.1",
                    "avgPx": "60000.0",
                    "fillSz": "0.1",
                    "fillPx": "60000.0",
                    "tradeId": "trd_spot_1",
                    "fillFee": "-0.0001",
                    "fillFeeCcy": "BTC",
                    "fee": "-0.0001",
                    "feeCcy": "BTC",
                    "execType": "M",
                    "side": "buy",
                    "ordType": "post_only",
                    "state": "filled",
                    "fillTime": "1700000001000",
                    "cTime": "1700000000000",
                    "uTime": "1700000001000",
                }
            ],
        }
    )

    # 3. Maker rebate case (OKX positive fillFee -> negative cost in our FillEvent)
    rebate_msg = json.dumps(
        {
            "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
            "data": [
                {
                    "instType": "SPOT",
                    "instId": "BTC-USDT",
                    "ordId": "o_rebate",
                    "clOrdId": "mkr_spot_2",
                    "px": "60000.0",
                    "sz": "0.05",
                    "accFillSz": "0.05",
                    "avgPx": "60000.0",
                    "fillSz": "0.05",
                    "fillPx": "60000.0",
                    "tradeId": "trd_rebate_1",
                    "fillFee": "0.00002",
                    "fillFeeCcy": "USDT",
                    "execType": "M",
                    "side": "buy",
                    "ordType": "post_only",
                    "state": "filled",
                    "fillTime": "1700000002000",
                }
            ],
        }
    )

    # 4. SWAP Taker fill: sz=3, fillSz=2 contracts -> 0.03 / 0.02 BTC
    swap_fill_msg = json.dumps(
        {
            "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
            "data": [
                {
                    "instType": "SWAP",
                    "instId": "BTC-USDT-SWAP",
                    "ordId": "o_swap_1",
                    "clOrdId": "hdg_perp_1",
                    "px": "",
                    "sz": "3",
                    "accFillSz": "2",
                    "avgPx": "60005.0",
                    "fillSz": "2",
                    "fillPx": "60005.0",
                    "tradeId": "trd_swap_1",
                    "fillFee": "-0.6",
                    "fillFeeCcy": "USDT",
                    "fee": "-0.6",
                    "feeCcy": "USDT",
                    "execType": "T",
                    "side": "sell",
                    "ordType": "market",
                    "state": "partially_filled",
                    "fillTime": "1700000003000",
                }
            ],
        }
    )

    async def _run() -> None:
        await ws_mgr.handle_private_message(live_msg)
        await ws_mgr.handle_private_message(spot_fill_msg)
        await ws_mgr.handle_private_message(rebate_msg)
        await ws_mgr.handle_private_message(swap_fill_msg)

    asyncio.run(_run())

    # Event 0: OrderState(live)
    assert isinstance(events[0], OrderState)
    assert events[0].status == OrderStatus.OPEN

    # Event 1 & 2: FillEvent BEFORE OrderState
    assert isinstance(events[1], FillEvent)
    assert isinstance(events[2], OrderState)
    spot_fill = events[1]
    assert spot_fill.leg_type == LegType.SPOT
    assert spot_fill.leg_role == LegRole.MAKER
    assert spot_fill.fill_qty_base == Decimal("0.1")
    assert spot_fill.fee == Decimal("0.0001")
    assert spot_fill.fee_ccy == "BTC"
    assert compute_net_fill_delta(spot_fill, "BTC", compensate_base_fee=True) == Decimal("0.0999")

    # Event 3 & 4: Rebate negative cost
    assert isinstance(events[3], FillEvent)
    assert events[3].fee == Decimal("-0.00002")

    # Event 5 & 6: SWAP contract conversion & fee inversion
    assert isinstance(events[5], FillEvent)
    assert isinstance(events[6], OrderState)
    swap_fill, swap_order = events[5], events[6]
    assert swap_fill.leg_type == LegType.PERP
    assert swap_fill.leg_role == LegRole.TAKER
    assert swap_fill.fill_qty_base == Decimal("0.02")
    assert swap_fill.fee == Decimal("0.6")
    assert not swap_fill.is_maker
    assert swap_order.qty_base == Decimal("0.03")
    assert swap_order.filled_qty_base == Decimal("0.02")
    assert swap_order.fee_paid == Decimal("0.6")


def test_okx_ws_heartbeat_and_reconnect_replay(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    bus = AsyncEventBus()
    received_books: list[OrderBookSnapshot] = []
    connections: list[tuple[str, FakeWebSocket]] = []
    pub_attempt = 0

    async def on_book(snap: OrderBookSnapshot) -> None:
        received_books.append(snap)

    bus.subscribe(OrderBookSnapshot, on_book)

    book_payload = json.dumps(
        {
            "arg": {"channel": "books5", "instId": "BTC-USDT"},
            "data": [{"bids": [["60000.0", "1.0", "0", "1"]], "asks": [["60001.0", "1.0", "0", "1"]], "ts": "1700000010000"}],
        }
    )

    @asynccontextmanager
    async def fake_connect(url: str, **kwargs: Any) -> AsyncIterator[FakeWebSocket]:
        nonlocal pub_attempt
        if "public" in url:
            pub_attempt += 1
            if pub_attempt == 1:
                # First connection drops after idle heartbeat triggers ping/pong
                ws = FakeWebSocket([ConnectionError("simulated drop")])
            else:
                ws = FakeWebSocket([book_payload])
        else:
            ws = FakeWebSocket([])
        connections.append((url, ws))
        yield ws

    async def _run() -> None:
        ws_mgr = OkxWsManager(
            ExchangeCredentials("ak", "sec", "pass", simulated=True),
            bus,
            connect_fn=fake_connect,
            heartbeat_interval_sec=0.05,
            pong_timeout_sec=0.5,
            subscribe_timeout_sec=2.0,
            reconnect_base_delay_sec=0.01,
            reconnect_max_delay_sec=0.02,
            meta_registry={("BTC-USDT", InstrumentType.SPOT): okx_btc_spot_meta},
        )
        await ws_mgr.subscribe_books([("BTC-USDT", InstrumentType.SPOT)])
        await ws_mgr.subscribe_orders([("BTC-USDT", InstrumentType.SPOT)])

        # Wait until book snapshot arrives after reconnect and private WS receives ping
        for _ in range(40):
            if received_books and any("ping" in ws.sent for _, ws in connections):
                break
            await asyncio.sleep(0.02)
        await ws_mgr.stop()

    asyncio.run(_run())
    assert len(received_books) >= 1

    pub_conns = [ws for url, ws in connections if "public" in url]
    priv_conns = [ws for url, ws in connections if "private" in url]
    assert len(pub_conns) >= 2
    assert len(priv_conns) >= 1

    # Reconnected public WS replayed the books5 subscription
    assert any('"op": "subscribe"' in msg and "books5" in msg for msg in pub_conns[1].sent)
    # Private WS sent login, orders subscription, and idle heartbeat ping
    assert any('"op": "login"' in msg for msg in priv_conns[0].sent)
    assert any('"op": "subscribe"' in msg and "orders" in msg for msg in priv_conns[0].sent)
    assert "ping" in priv_conns[0].sent


def test_okx_ws_subscribe_waits_for_ack_and_fails_on_timeout_or_error(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    class SilentAckFakeWs(FakeWebSocket):
        async def send(self, data: str) -> None:
            self.sent.append(data)
            if data == "ping":
                self._queue.put_nowait("pong")
                return
            payload = json.loads(data)
            if payload.get("op") == "login":
                self._queue.put_nowait(json.dumps({"event": "login", "code": "0", "msg": ""}))
            # Deliberately DO NOT emit {"event": "subscribe"} ack!

    class ErrorAckFakeWs(FakeWebSocket):
        async def send(self, data: str) -> None:
            self.sent.append(data)
            payload = json.loads(data)
            if payload.get("op") == "subscribe":
                for arg in payload.get("args", []):
                    self._queue.put_nowait(
                        json.dumps(
                            {"event": "error", "code": "60018", "msg": "Invalid instId", "arg": arg}
                        )
                    )

    @asynccontextmanager
    async def silent_connect(url: str, **kwargs: Any) -> AsyncIterator[SilentAckFakeWs]:
        ws = SilentAckFakeWs([])
        yield ws

    @asynccontextmanager
    async def error_connect(url: str, **kwargs: Any) -> AsyncIterator[ErrorAckFakeWs]:
        ws = ErrorAckFakeWs([])
        yield ws

    async def _run() -> None:
        bus = AsyncEventBus()
        mgr_timeout = OkxWsManager(
            ExchangeCredentials("ak", "sec", "pass", simulated=True),
            bus,
            connect_fn=silent_connect,
            subscribe_timeout_sec=0.05,
            meta_registry={("BTC-USDT", InstrumentType.SPOT): okx_btc_spot_meta},
        )
        with pytest.raises(GatewayError, match="timed out"):
            await mgr_timeout.subscribe_orders([("BTC-USDT", InstrumentType.SPOT)])
        await mgr_timeout.stop()

        mgr_err = OkxWsManager(
            ExchangeCredentials("ak", "sec", "pass", simulated=True),
            bus,
            connect_fn=error_connect,
            subscribe_timeout_sec=1.0,
            meta_registry={("BTC-USDT", InstrumentType.SPOT): okx_btc_spot_meta},
        )
        with pytest.raises(GatewayError, match="Invalid instId"):
            await mgr_err.subscribe_books([("BTC-USDT", InstrumentType.SPOT)])
        await mgr_err.stop()

    asyncio.run(_run())


@pytest.mark.asyncio
async def test_okx_gateway_books5_multi_subscriber_and_mixed_event_bus(
    okx_btc_spot_meta: InstrumentMeta,
) -> None:
    from funding_arb.config.schema import ExchangeConfig
    from funding_arb.gateways.okx.gateway import OkxExchangeGateway

    bus = AsyncEventBus()
    gw = OkxExchangeGateway(
        ExchangeConfig(),
        ExchangeCredentials("ak", "sec", "pass", simulated=True),
        bus,
    )
    gw.ws.register_instrument_meta(okx_btc_spot_meta)

    seen_engine: list[OrderBookSnapshot] = []
    seen_sync: list[str] = []

    async def on_engine_book(snap: OrderBookSnapshot) -> None:
        seen_engine.append(snap)

    def on_sync_book(snap: OrderBookSnapshot) -> None:
        seen_sync.append(snap.symbol)

    bus.subscribe(OrderBookSnapshot, on_engine_book)
    bus.subscribe(OrderBookSnapshot, on_sync_book)

    msg = json.dumps(
        {
            "arg": {"channel": "books5", "instId": "BTC-USDT"},
            "data": [
                {
                    "asks": [["60001.5", "0.75", "0", "2"]],
                    "bids": [["60000.0", "1.25", "0", "4"]],
                    "ts": "1700000001000",
                }
            ],
        }
    )
    await gw.ws.handle_public_message(msg)

    assert len(seen_engine) == 1
    assert seen_sync == ["BTC-USDT"]
    cached = gw.get_cached_orderbook("BTC-USDT", InstrumentType.SPOT, max_age_ms=10**13)
    assert cached is not None
    assert cached.best_bid is not None and cached.best_bid.price == Decimal("60000.0")
    await gw.close()
