"""Tests for OKX server supervisor, portfolio monitor, REST API, and WS dashboard."""

import asyncio
import json
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from okx_test_transport import OkxMockTransport
import pytest
from click.testing import CliRunner
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from funding_arb.cli import main as cli_main
from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError, PermissionDeniedError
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
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier
from funding_arb.server.app import create_app
from funding_arb.server.portfolio import OkxPortfolioService
from funding_arb.storage.state_store import SqliteStateStore


class _SpyNotifier(BaseNotifier):
    def __init__(self) -> None:
        self.alerts: list[tuple[str, str, AlertSeverity]] = []

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
    ) -> None:
        self.alerts.append((title, message, severity))


class _FakeExecutionGateway(BaseExchangeGateway):
    """Deterministic async gateway supporting concurrent BTC & ETH simulated execution."""

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.closed = False
        self.canceled_orders: list[str] = []
        self.placed_orders: list[OrderRequest] = []
        self._open_orders: dict[str, OrderState] = {}
        self._fill_seq = 0

        self._meta_cache[("BTC-USDT", InstrumentType.SPOT)] = InstrumentMeta(
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            base_ccy="BTC",
            quote_ccy="USDT",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("0.0001"),
            min_size=Decimal("0.0001"),
            is_contract=False,
            contract_val=Decimal("1"),
        )
        self._meta_cache[("BTC-USDT-SWAP", InstrumentType.PERP)] = InstrumentMeta(
            venue=VenueId.OKX,
            symbol="BTC-USDT-SWAP",
            inst_type=InstrumentType.PERP,
            base_ccy="BTC",
            quote_ccy="USDT",
            tick_size=Decimal("0.1"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            is_contract=True,
            contract_val=Decimal("0.01"),
        )
        self._meta_cache[("ETH-USDT", InstrumentType.SPOT)] = InstrumentMeta(
            venue=VenueId.OKX,
            symbol="ETH-USDT",
            inst_type=InstrumentType.SPOT,
            base_ccy="ETH",
            quote_ccy="USDT",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("0.001"),
            min_size=Decimal("0.001"),
            is_contract=False,
            contract_val=Decimal("1"),
        )
        self._meta_cache[("ETH-USDT-SWAP", InstrumentType.PERP)] = InstrumentMeta(
            venue=VenueId.OKX,
            symbol="ETH-USDT-SWAP",
            inst_type=InstrumentType.PERP,
            base_ccy="ETH",
            quote_ccy="USDT",
            tick_size=Decimal("0.01"),
            lot_size=Decimal("1"),
            min_size=Decimal("1"),
            is_contract=True,
            contract_val=Decimal("0.1"),
        )

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.OKX,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        self.closed = True

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        return self._meta_cache[(symbol, inst_type)]

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("85000"),
            maintenance_margin_usd=Decimal("2000"),
            margin_ratio=Decimal("6.50"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        return Decimal("0")

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        if symbol.startswith("BTC"):
            bid_px, ask_px = (
                (Decimal("60000.0"), Decimal("60002.0"))
                if inst_type == InstrumentType.SPOT
                else (Decimal("60015.0"), Decimal("60017.0"))
            )
        else:
            bid_px, ask_px = (
                (Decimal("3000.00"), Decimal("3000.20"))
                if inst_type == InstrumentType.SPOT
                else (Decimal("3001.50"), Decimal("3001.70"))
            )
        return OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol=symbol,
            bids=(PriceLevel(bid_px, Decimal("5")),),
            asks=(PriceLevel(ask_px, Decimal("5")),),
        )

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=Decimal("0.0002"),
            predicted_rate=Decimal("0.0002"),
            next_funding_ts_ms=int(time.time() * 1000) + 3600_000,
        )

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=Decimal("0.000005"),
            max_borrowable=Decimal("100"),
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed_orders.append(req)
        ex_id = f"ex_{len(self.placed_orders)}"
        if req.order_type == OrderType.MARKET:
            fill_px = Decimal("60015.0") if req.symbol.startswith("BTC") else Decimal("3001.50")
            self._fill_seq += 1
            fill = FillEvent(
                fill_id=f"fill_{self._fill_seq}",
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=VenueId.OKX,
                symbol=req.symbol,
                inst_type=req.inst_type,
                leg_type=LegType.PERP if req.inst_type == InstrumentType.PERP else LegType.SPOT,
                leg_role=LegRole.TAKER,
                side=req.side,
                fill_price=fill_px,
                fill_qty_base=req.qty_base,
                fee=Decimal("0.15"),
                fee_ccy="USDT",
                is_maker=False,
            )
            state = OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=VenueId.OKX,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=req.order_type,
                price=fill_px,
                qty_base=req.qty_base,
                filled_qty_base=req.qty_base,
                avg_fill_price=fill_px,
                fee_paid=Decimal("0.15"),
                fee_ccy="USDT",
                status=OrderStatus.FILLED,
            )
            await self.event_bus.publish(fill)
            await self.event_bus.publish(state)
            return state

        state = OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=ex_id,
            venue=VenueId.OKX,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            qty_base=req.qty_base,
            status=OrderStatus.OPEN,
        )
        self._open_orders[req.client_order_id] = state
        return state

    async def emit_maker_fill(self, client_order_id: str, fill_qty: Decimal) -> None:
        order = self._open_orders[client_order_id]
        self._fill_seq += 1
        fill_px = order.price or Decimal("60000.1")
        fill = FillEvent(
            fill_id=f"mfill_{self._fill_seq}",
            client_order_id=client_order_id,
            exchange_order_id=order.exchange_order_id,
            venue=VenueId.OKX,
            symbol=order.symbol,
            inst_type=order.inst_type,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=order.side,
            fill_price=fill_px,
            fill_qty_base=fill_qty,
            fee=Decimal("0.00001"),
            fee_ccy=order.symbol.split("-")[0],
            is_maker=True,
        )
        order.filled_qty_base += fill_qty
        order.avg_fill_price = fill_px
        order.status = (
            OrderStatus.FILLED
            if order.filled_qty_base >= order.qty_base
            else OrderStatus.PARTIALLY_FILLED
        )
        await self.event_bus.publish(fill)
        await self.event_bus.publish(order)

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        assert req.client_order_id is not None
        order = self._open_orders[req.client_order_id]
        if req.new_price is not None:
            order.price = req.new_price
        return order

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        cid = client_order_id or ""
        self.canceled_orders.append(cid)
        order = self._open_orders.get(cid)
        if order is not None and not order.status.is_terminal:
            order.status = OrderStatus.CANCELED
            await self.event_bus.publish(order)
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
        assert client_order_id is not None
        return self._open_orders[client_order_id]

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType) -> list[OrderState]:
        return [
            o for o in self._open_orders.values() if o.symbol == symbol and not o.status.is_terminal
        ]

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        return None


def _mock_okx_portfolio_transport(
    *,
    margin_ratio: str = "4.25",
    sol_funding_rate: str = "-0.0005",
    request_counts: dict[str, int] | None = None,
) -> httpx.MockTransport:
    next_ts = str(int(time.time() * 1000) + 3600_000)
    base_candle_ts = 1700000000000

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path in {"/api/v5/public/discount-rate-interest-free-quota", "/api/v5/account/collateral-assets"}:
            return httpx.Response(200, json={"code": "0", "data": []})
        if path == "/api/v5/public/instruments" and request.url.params.get("instType") == "MARGIN":
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": c+"-USDT", "baseCcy": c, "quoteCcy": "USDT", "state": "live"}
                for c in ["BTC", "SOL"]
            ]})
        if path == "/api/v5/account/max-loan":
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": pair, "side": "sell", "maxLoan": "10"}
                for pair in request.url.params.get("instId", "").split(",") if pair
            ]})
        q = request.url.params
        if request_counts is not None:
            request_counts[path] = request_counts.get(path, 0) + 1

        if path == "/api/v5/account/balance":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "totalEq": "125000.50",
                            "availEq": "98000.25",
                            "mmr": "2500.00",
                            "mgnRatio": margin_ratio,
                            "uTime": "1700000000000",
                            "details": [
                                {
                                    "ccy": "USDT",
                                    "eq": "60000",
                                    "cashBal": "60000",
                                    "liab": "0",
                                    "eqUsd": "60000",
                                },
                                {
                                    "ccy": "BTC",
                                    "eq": "0.2005",
                                    "cashBal": "0.2005",
                                    "liab": "0",
                                    "eqUsd": "12030",
                                },
                                {
                                    "ccy": "SOL",
                                    "eq": "-10",
                                    "cashBal": "0",
                                    "liab": "10",
                                    "interest": "0.002",
                                    "eqUsd": "-1500",
                                },
                            ],
                        }
                    ],
                },
            )

        if path == "/api/v5/account/positions":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instType": "SWAP",
                            "instId": "BTC-USDT-SWAP",
                            "posSide": "net",
                            "pos": "-20",  # -20 * 0.01 = -0.20 BTC
                            "avgPx": "59950",
                            "markPx": "60000",
                            "upl": "-10",
                            "lever": "3",
                            "mgnMode": "cross",
                            "uTime": "1700000001000",
                        },
                        {
                            "instType": "SWAP",
                            "instId": "SOL-USDT-SWAP",
                            "posSide": "net",
                            "pos": "10",  # 10 * 1 = +10 SOL
                            "avgPx": "148",
                            "markPx": "150",
                            "upl": "20",
                            "lever": "3",
                            "mgnMode": "cross",
                            "uTime": "1700000001000",
                        },
                    ],
                },
            )

        if path == "/api/v5/public/instruments":
            inst_type = q.get("instType")
            inst_id = q.get("instId")
            swap_rows = [
                {
                    "instId": "BTC-USDT-SWAP",
                    "ctValCcy": "BTC",
                    "settleCcy": "USDT",
                    "tickSz": "0.1",
                    "lotSz": "1",
                    "minSz": "1",
                    "ctVal": "0.01",
                    "state": "live",
                },
                {
                    "instId": "SOL-USDT-SWAP",
                    "ctValCcy": "SOL",
                    "settleCcy": "USDT",
                    "tickSz": "0.01",
                    "lotSz": "1",
                    "minSz": "1",
                    "ctVal": "1",
                    "state": "live",
                },
                {
                    "instId": "CRCL-USDT-SWAP",
                    "ctValCcy": "CRCL",
                    "settleCcy": "USDT",
                    "tickSz": "0.01",
                    "lotSz": "1",
                    "minSz": "1",
                    "ctVal": "1",
                    "state": "live",
                },
            ]
            spot_rows = [
                {
                    "instId": "BTC-USDT",
                    "baseCcy": "BTC",
                    "quoteCcy": "USDT",
                    "tickSz": "0.1",
                    "lotSz": "0.0001",
                    "minSz": "0.0001",
                    "state": "live",
                },
                {
                    "instId": "SOL-USDT",
                    "baseCcy": "SOL",
                    "quoteCcy": "USDT",
                    "tickSz": "0.01",
                    "lotSz": "0.01",
                    "minSz": "0.01",
                    "state": "live",
                },
            ]
            if inst_type == "SWAP" and inst_id:
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [r for r in swap_rows if r["instId"] == inst_id]},
                )
            if inst_type == "SWAP":
                # Existing portfolio/scan tests expect BTC and SOL in SWAP list; CRCL only queried by instId
                return httpx.Response(200, json={"code": "0", "data": swap_rows[:2]})
            if inst_type == "SPOT" and inst_id:
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [r for r in spot_rows if r["instId"] == inst_id]},
                )
            if inst_type == "SPOT":
                return httpx.Response(200, json={"code": "0", "data": spot_rows})

        if path == "/api/v5/market/tickers" and q.get("instType") == "SWAP":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instType": "SWAP",
                            "instId": "BTC-USDT-SWAP",
                            "last": "60060",
                            "bidPx": "60059",
                            "askPx": "60061",
                            "volCcy24h": "2000",
                        },
                        {
                            "instType": "SWAP",
                            "instId": "SOL-USDT-SWAP",
                            "last": "149.85",
                            "bidPx": "149.80",
                            "askPx": "149.90",
                            "volCcy24h": "400000",
                        },
                    ],
                },
            )

        if path == "/api/v5/market/tickers" and q.get("instType") == "SPOT":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instType": "SPOT",
                            "instId": "BTC-USDT",
                            "last": "60000",
                            "bidPx": "59999",
                            "askPx": "60001",
                            "volCcy24h": "120000000",
                        },
                        {
                            "instType": "SPOT",
                            "instId": "SOL-USDT",
                            "last": "150",
                            "bidPx": "149.95",
                            "askPx": "150.05",
                            "volCcy24h": "60000000",
                        },
                    ],
                },
            )

        if path == "/api/v5/market/ticker":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            inst_id = q.get("instId")
            ticker_map = {
                "BTC-USDT": {"instType": "SPOT", "instId": "BTC-USDT", "last": "60000", "bidPx": "59999", "askPx": "60001"},
                "BTC-USDT-SWAP": {"instType": "SWAP", "instId": "BTC-USDT-SWAP", "last": "60060", "bidPx": "60059", "askPx": "60061"},
                "SOL-USDT": {"instType": "SPOT", "instId": "SOL-USDT", "last": "150", "bidPx": "149.95", "askPx": "150.05"},
                "SOL-USDT-SWAP": {"instType": "SWAP", "instId": "SOL-USDT-SWAP", "last": "149.85", "bidPx": "149.80", "askPx": "149.90"},
            }
            row = ticker_map.get(inst_id or "")
            return httpx.Response(200, json={"code": "0", "data": [row] if row else []})

        if path == "/api/v5/market/candles":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            inst_id = q.get("instId")
            bar = q.get("bar", "1H")
            step_ms = {"15m": 900_000, "1H": 3600_000, "4H": 14400_000}.get(bar, 3600_000)
            if inst_id == "BTC-USDT":
                rows = [
                    [str(base_candle_ts + i * step_ms), "60000", "60000", "60000", "60000", "10", "10", "10", "1"]
                    for i in range(48)
                ]
                return httpx.Response(200, json={"code": "0", "data": rows})
            if inst_id == "BTC-USDT-SWAP":
                rows = [
                    [str(base_candle_ts + i * step_ms), "60030", "60030", "60030", "60030" if i < 23 else "60060", "10", "10", "10", "1"]
                    for i in range(48)
                ]
                return httpx.Response(200, json={"code": "0", "data": rows})
            if inst_id == "SOL-USDT":
                rows = [
                    [str(base_candle_ts + i * step_ms), "150", "150", "150", "150", "10", "10", "10", "1"]
                    for i in range(48)
                ]
                return httpx.Response(200, json={"code": "0", "data": rows})
            if inst_id == "SOL-USDT-SWAP":
                rows = [
                    [str(base_candle_ts + i * step_ms), "149.70", "149.70", "149.70", "149.70", "10", "10", "10", "1"]
                    for i in range(48)
                ]
                return httpx.Response(200, json={"code": "0", "data": rows})
            return httpx.Response(200, json={"code": "0", "data": []})

        if path == "/api/v5/public/funding-rate":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            rates = [
                {
                    "instId": "BTC-USDT-SWAP",
                    "fundingRate": "0.0002",
                    "nextFundingRate": "0.00025",
                    "fundingTime": next_ts,
                    "nextFundingTime": str(int(next_ts) + 28800_000),
                },
                {
                    "instId": "SOL-USDT-SWAP",
                    "fundingRate": sol_funding_rate,
                    "nextFundingRate": sol_funding_rate,
                    "fundingTime": next_ts,
                    "nextFundingTime": str(int(next_ts) + 28800_000),
                },
                {
                    "instId": "CRCL-USDT-SWAP",
                    "fundingRate": "0.0007",
                    "nextFundingRate": "0.0007",
                    "fundingTime": next_ts,
                    "nextFundingTime": str(int(next_ts) + 28800_000),
                },
            ]
            if q.get("instId") == "ANY":
                return httpx.Response(200, json={"code": "0", "data": rates[:2]})
            return httpx.Response(
                200,
                json={"code": "0", "data": [r for r in rates if r["instId"] == q.get("instId")]},
            )

        if path == "/api/v5/public/funding-rate-history":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            inst_id = q.get("instId")
            now_anchor = int(time.time() * 1000) - 3600_000
            rate_val = (
                sol_funding_rate
                if inst_id == "SOL-USDT-SWAP"
                else ("0.0007" if inst_id == "CRCL-USDT-SWAP" else "0.0002")
            )
            rows = [
                {
                    "instId": inst_id,
                    "fundingRate": rate_val,
                    "realizedRate": rate_val,
                    "fundingTime": str(now_anchor - i * 8 * 3600_000),
                }
                for i in range(21)  # 7 days at 8h
            ]
            after = int(q["after"]) if "after" in q else None
            filtered = [r for r in rows if after is None or int(r["fundingTime"]) < after]
            limit = int(q.get("limit", "100"))
            return httpx.Response(200, json={"code": "0", "data": filtered[:limit]})

        if path == "/api/v5/market/books":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            inst_id = q.get("instId")
            books_map = {
                "BTC-USDT": {
                    "bids": [["59999", "2", "0", "1"]],
                    "asks": [["60001", "2", "0", "1"]],
                    "ts": "1700000000000",
                },
                "BTC-USDT-SWAP": {
                    "bids": [["60059", "50", "0", "1"], ["60050", "200", "0", "1"]],
                    "asks": [["60061", "50", "0", "1"], ["60070", "200", "0", "1"]],
                    "ts": "1700000000000",
                },
                "SOL-USDT": {
                    "bids": [["149.95", "100", "0", "1"]],
                    "asks": [["150.05", "100", "0", "1"]],
                    "ts": "1700000000000",
                },
                "SOL-USDT-SWAP": {
                    "bids": [["149.80", "100", "0", "1"]],
                    "asks": [["149.90", "100", "0", "1"]],
                    "ts": "1700000000000",
                },
                "CRCL-USDT-SWAP": {
                    "bids": [["42.60", "200", "0", "1"]],
                    "asks": [["42.70", "200", "0", "1"]],
                    "ts": "1700000000000",
                },
            }
            book_row = books_map.get(inst_id or "")
            return httpx.Response(200, json={"code": "0", "data": [book_row] if book_row else []})

        if path == "/api/v5/account/trade-fee":
            inst_type = q.get("instType")
            if inst_type == "SPOT":
                return httpx.Response(
                    200, json={"code": "0", "data": [{"maker": "-0.0006", "taker": "-0.0008"}]}
                )
            return httpx.Response(
                200, json={"code": "0", "data": [{"makerU": "-0.0001", "takerU": "-0.0004"}]}
            )

        if path == "/api/v5/public/interest-rate-loan-quota":
            assert "x-simulated-trading" not in request.headers
            assert "OK-ACCESS-KEY" not in request.headers
            return httpx.Response(200, json={"code": "0", "data": [{"basic": [
                {"ccy": "SOL", "rate": "0.00024", "quota": "500"}
            ]}]})

        if path == "/api/v5/account/interest-limits":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "records": [
                                {"ccy": "BTC", "rate": "0.00012", "availLoan": "10"},
                                {"ccy": "SOL", "rate": "0.00024", "availLoan": "500"},
                            ]
                        }
                    ],
                },
            )

        raise AssertionError(f"Unexpected HTTP request: {request.method} {request.url}")

    return OkxMockTransport(handler)


def test_scan_uses_public_live_market_without_account_credentials(tmp_path: Path) -> None:
    def no_trading_credentials() -> ExchangeCredentials:
        pytest.fail("Market scan must not read trading credentials")

    app = create_app(
        db_path=tmp_path / "public.sqlite3", dashboard_token="", server_env=Environment.DEMO,
        credentials_provider=no_trading_credentials, risk_alert_enabled=False,
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport()
        ),
    )
    with TestClient(app) as client:
        response = client.get("/api/scan?top=5&min_volume=1000000")
        assert response.status_code == 200, response.text
        rows = response.json()
        assert rows[0]["perp_symbol"] == "SOL-USDT-SWAP"
        assert rows[0]["premium_pct"] == "-0.1000"
        assert rows[0]["premium_bps"] == "-10.00"
        assert rows[0]["premium_24h_avg_pct"] == "-0.2000"
        assert rows[0]["premium_7d_avg_pct"] == "-0.2000"
        # Public ranking has no fixed transaction-fee assumption or fee query parameter.
        for row in rows:
            assert Decimal(row["net_apr_pct"]) == (
                Decimal(row["gross_funding_apr_pct"]) - Decimal(row["borrow_cost_apr_pct"])
            )
            assert row["breakeven_days"] is None
        scan_params = app.openapi()["paths"]["/api/scan"]["get"]["parameters"]
        assert "fee_bps" not in {param["name"] for param in scan_params}
        # An old bookmarked URL cannot reintroduce the deleted fixed-fee deduction.
        legacy = client.get("/api/scan?top=5&min_volume=1000000&fee_bps=12")
        assert legacy.status_code == 200
        assert [r["net_apr_pct"] for r in legacy.json()] == [r["net_apr_pct"] for r in rows]


def test_premium_history_api_and_cache(tmp_path: Path) -> None:
    counts: dict[str, int] = {}

    def no_trading_credentials() -> ExchangeCredentials:
        pytest.fail("Premium history must not read trading credentials")

    app = create_app(
        db_path=tmp_path / "prem.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=no_trading_credentials,
        risk_alert_enabled=False,
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport(request_counts=counts)
        ),
    )
    with TestClient(app) as client:
        bad = client.get(
            "/api/premium/history?spot_symbol=BTC-USDT&perp_symbol=BTC-USDT-SWAP&window=99d"
        )
        assert bad.status_code == 400

        r1 = client.get(
            "/api/premium/history?spot_symbol=BTC-USDT&perp_symbol=BTC-USDT-SWAP&window=24h"
        )
        assert r1.status_code == 200, r1.text
        body1 = r1.json()
        assert body1["window"] == "24h"
        assert body1["bar"] == "15m"
        assert body1["current_premium_pct"] == "0.1000"
        assert body1["current_premium_bps"] == "10.00"
        assert body1["sample_count"] == 48
        assert len(body1["points"]) == 48
        assert counts.get("/api/v5/market/candles") == 2

        # Second request within TTL reuses cached aligned candle series
        r2 = client.get(
            "/api/premium/history?spot_symbol=BTC-USDT&perp_symbol=BTC-USDT-SWAP&window=24h"
        )
        assert r2.status_code == 200
        assert counts.get("/api/v5/market/candles") == 2

        # Force refresh bypasses cache
        r3 = client.get(
            "/api/premium/history?spot_symbol=BTC-USDT&perp_symbol=BTC-USDT-SWAP&window=24h&refresh=true"
        )
        assert r3.status_code == 200
        assert counts.get("/api/v5/market/candles") == 4


def test_dashboard_html_contains_premium_elements(tmp_path: Path) -> None:
    app = create_app(
        db_path=tmp_path / "ui.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=False),
        risk_alert_enabled=False,
    )
    with TestClient(app) as client:
        res = client.get("/")
        assert res.status_code == 200
        assert "开仓 → 当前基差 / 损益" in res.text
        assert "历史溢价 (24h / 7d)" in res.text
        portfolio = res.text.split('id="portfolio-table"', 1)[1].split("</table>", 1)[0]
        for field in ("arb_notional_usdt", "premium_pct", "net_apr_pct", "combined_apr_pct",
                      "maintenance_pct", "maintenance_usd", "close_mm_pct", "rating_profit_bps"):
            assert f'data-pf-sort="{field}"' in portfolio
        assert "开仓时间" in portfolio and "累计盈利 (USDT)" in portfolio
        assert portfolio.count("<th") - portfolio.count("<thead") == 9
        assert 'colspan="9"' in portfolio
        assert 'id="btn-toggle-portfolio"' in res.text
        assert 'id="premium-modal"' in res.text
        assert 'id="btn-view-form-premium"' in res.text
        assert 'id="detail-modal"' in res.text
        assert 'id="btn-view-form-detail"' in res.text


def test_opportunity_detail_api_spot_and_swap_only_and_cache(tmp_path: Path) -> None:
    counts: dict[str, int] = {}

    def no_trading_credentials() -> ExchangeCredentials:
        pytest.fail("Public opportunity detail must not read trading credentials when use_account_fees=false")

    app_pub = create_app(
        db_path=tmp_path / "detail_pub.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=no_trading_credentials,
        risk_alert_enabled=False,
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport(request_counts=counts)
        ),
    )
    with TestClient(app_pub) as client:
        # Invalid parameter validation
        assert client.get("/api/opportunity/detail?perp_symbol=BTC-USDT-SWAP&maker_leg=bad").status_code == 400
        assert client.get("/api/opportunity/detail?perp_symbol=BTC-USDT-SWAP&notional_usdt=-1").status_code == 400

        # 1. BTC spot+perp with public Lv1 default fees (use_account_fees=false)
        r1 = client.get(
            "/api/opportunity/detail?perp_symbol=BTC-USDT-SWAP&spot_symbol=BTC-USDT&notional_usdt=2000&slice_usdt=500&use_account_fees=false"
        )
        assert r1.status_code == 200, r1.text
        d1 = r1.json()
        assert d1["has_spot_market"] is True
        assert d1["direction"] == "positive"
        assert d1["fee_source"] == "okx_default_lv1"
        assert [w["window"] for w in d1["windows"]] == ["1d", "3d", "7d"]
        assert d1["windows"][2]["settlement_count"] == 21
        assert d1["cost_estimate"]["open_fee_bps"] == "13.00"
        assert len(d1["breakeven_scenarios"]) == 4
        assert len(d1["history_points"]) == 21
        assert counts.get("/api/v5/public/funding-rate-history") == 1

        # 2. Second call reuses 60s funding history cache and tests maker_leg=perp + custom fees
        r2 = client.get(
            "/api/opportunity/detail?perp_symbol=BTC-USDT-SWAP&maker_leg=perp&maker_fee_bps=1.5&taker_fee_bps=9.0&use_account_fees=false"
        )
        assert r2.status_code == 200
        d2 = r2.json()
        assert counts.get("/api/v5/public/funding-rate-history") == 1
        assert d2["fee_source"] == "custom"
        assert d2["cost_estimate"]["maker_leg"] == "perp"
        assert d2["cost_estimate"]["open_fee_bps"] == "10.50"

        # 3. Swap-only symbol (CRCL-USDT-SWAP) degrades gracefully without crashing
        r_swap = client.get(
            "/api/opportunity/detail?perp_symbol=CRCL-USDT-SWAP&use_account_fees=false"
        )
        assert r_swap.status_code == 200, r_swap.text
        ds = r_swap.json()
        assert ds["has_spot_market"] is False
        assert ds["cost_estimate"]["entry_basis_bps"] is None
        assert ds["cost_estimate"]["warning"] is not None
        assert len(ds["windows"]) == 3
        assert len(ds["breakeven_scenarios"]) == 4

    # 4. Authenticated mode loads account trade fees from /api/v5/account/trade-fee
    creds = ExchangeCredentials("ak", "sec", "pass", simulated=True)
    app_auth = create_app(
        db_path=tmp_path / "detail_auth.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        risk_alert_enabled=False,
        gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport()
        ),
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport()
        ),
    )
    with TestClient(app_auth) as client:
        r_auth = client.get(
            "/api/opportunity/detail?perp_symbol=SOL-USDT-SWAP&spot_symbol=SOL-USDT"
        )
        assert r_auth.status_code == 200, r_auth.text
        da = r_auth.json()
        assert da["fee_source"] == "account"
        assert da["direction"] == "negative"
        assert da["cost_estimate"]["maker_fee_bps"] == "6.00"  # spot maker from account
        assert da["cost_estimate"]["taker_fee_bps"] == "4.00"  # swap taker from account
        assert da["cost_estimate"]["open_fee_bps"] == "10.00"


def _sample_task_payload(
    *,
    task_id: str | None = None,
    spot_symbol: str = "BTC-USDT",
    perp_symbol: str = "BTC-USDT-SWAP",
    direction: str = "positive",
    action: str = "open",
    env: str = "demo",
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "env": env,
        "spot_symbol": spot_symbol,
        "perp_symbol": perp_symbol,
        "direction": direction,
        "action": action,
        "maker_leg": "spot",
        "target_notional_usdt": "1200",
        "quoting": {
            "single_slice_usdt": "1200",
            "min_acceptable_basis_bps": "-5.0",
        },
        "hedging": {
            "hedge_threshold_usdt": "500",
            "max_unhedged_sec": 12.0,
            "adverse_move_bps": "12.0",
            "taker_order_type": "market",
            "max_slippage_bps": "20.0",
        },
        "risk": {
            "hard_max_unhedged_usdt": "2500",
            "min_margin_ratio": "1.50",
        },
    }
    if task_id is not None:
        payload["task_id"] = task_id
    return payload


def test_auth_token_env_guard_and_secret_non_leakage(tmp_path: Path) -> None:
    sentinel_key = "SENTINEL_KEY_NO_LEAK_123"
    sentinel_sec = "SENTINEL_SECRET_NO_LEAK_456"
    sentinel_pass = "SENTINEL_PASS_NO_LEAK_789"
    sentinel_token = "DASHBOARD_SECRET_TOK_XYZ"

    creds = ExchangeCredentials(
        api_key=sentinel_key,
        api_secret=sentinel_sec,
        passphrase=sentinel_pass,
        simulated=True,
    )
    app = create_app(
        db_path=tmp_path / "auth.sqlite3",
        dashboard_token=sentinel_token,
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        gateway_factory=lambda cfg, c, bus: _FakeExecutionGateway(cfg, c, bus),
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport()
        ),
    )

    with TestClient(app) as client:
        # Unauthenticated HTTP blocked
        r_unauth = client.get("/api/status")
        assert r_unauth.status_code == 401

        # Unauthenticated WS blocked (4401)
        with pytest.raises(WebSocketDisconnect):
            with client.websocket_connect("/ws/dashboard"):
                pass

        # Authenticated via header
        headers = {"X-Dashboard-Token": sentinel_token}
        r_status = client.get("/api/status", headers=headers)
        assert r_status.status_code == 200
        status_json = r_status.json()
        assert status_json["env"] == "demo"
        assert status_json["simulated"] is True
        assert status_json["auth_required"] is True

        # Env mismatch rejected
        bad_payload = _sample_task_payload(env="live")
        r_mismatch = client.post("/api/tasks/preview", json=bad_payload, headers=headers)
        assert r_mismatch.status_code == 400

        # Preview valid positive & negative
        r_prev = client.post("/api/tasks/preview", json=_sample_task_payload(), headers=headers)
        assert r_prev.status_code == 200
        prev = r_prev.json()
        assert prev["maker_leg"]["side"] == "buy"
        assert prev["taker_leg"]["side"] == "sell"
        assert isinstance(prev["single_slice_usdt"], str)

        r_neg_prev = client.post(
            "/api/tasks/preview",
            json=_sample_task_payload(direction="negative", action="close"),
            headers=headers,
        )
        assert r_neg_prev.status_code == 200
        neg_prev = r_neg_prev.json()
        assert neg_prev["maker_leg"]["inst_type"] == "margin"
        assert neg_prev["maker_leg"]["auto_borrow_repay"] is True
        assert neg_prev["taker_leg"]["reduce_only"] is True

        # Ensure secrets never appear in API payloads
        for resp_text in (r_status.text, r_mismatch.text, r_prev.text, r_neg_prev.text):
            assert sentinel_key not in resp_text
            assert sentinel_sec not in resp_text
            assert sentinel_pass not in resp_text
            assert sentinel_token not in resp_text

        # Static UI index & assets served
        r_html = client.get(f"/?token={sentinel_token}")
        assert r_html.status_code == 200
        assert "正在读取交易环境" in r_html.text
        assert "OKX 实盘公开资金费率" in r_html.text
        assert client.get("/static/styles.css").status_code == 200
        assert client.get("/static/app.js").status_code == 200


def test_supervisor_symbol_mutex_concurrent_tasks_ws_stop_and_create_close(tmp_path: Path) -> None:
    gateways_by_symbol: dict[str, _FakeExecutionGateway] = {}

    def _gw_factory(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> _FakeExecutionGateway:
        gw = _FakeExecutionGateway(cfg, creds, bus)
        async def held_position(symbol: str, kind: InstrumentType) -> Decimal:
            return Decimal("-0.01") if kind == InstrumentType.PERP else Decimal("0.01")
        gw.get_net_position_base = held_position
        gateways_by_symbol[f"latest_{len(gateways_by_symbol)}"] = gw
        return gw

    creds = ExchangeCredentials("k", "s", "p", simulated=True)
    app = create_app(
        db_path=tmp_path / "tasks.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        gateway_factory=_gw_factory,
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport()
        ),
        ws_push_interval_sec=0.05,
    )

    with TestClient(app) as client:
        # 1. Start BTC task
        r1 = client.post(
            "/api/tasks",
            json=_sample_task_payload(
                task_id="task-btc-open-1",
                spot_symbol="BTC-USDT",
                perp_symbol="BTC-USDT-SWAP",
            ),
        )
        assert r1.status_code == 201, r1.text

        # 2. Same-symbol concurrency conflict -> 409
        r_dup_sym = client.post(
            "/api/tasks",
            json=_sample_task_payload(
                task_id="task-btc-open-2",
                spot_symbol="BTC-USDT",
                perp_symbol="BTC-USDT-SWAP",
            ),
        )
        assert r_dup_sym.status_code == 409

        # 3. Different symbol (ETH) runs concurrently!
        r_eth = client.post(
            "/api/tasks",
            json=_sample_task_payload(
                task_id="task-eth-open-1",
                spot_symbol="ETH-USDT",
                perp_symbol="ETH-USDT-SWAP",
            ),
        )
        assert r_eth.status_code == 201, r_eth.text

        # Wait briefly for BTC Maker order placement
        deadline = time.time() + 3.0
        btc_gw = gateways_by_symbol["latest_0"]
        while time.time() < deadline and not btc_gw.placed_orders:
            time.sleep(0.02)
        assert btc_gw.placed_orders
        maker_cid = btc_gw.placed_orders[0].client_order_id

        # Trigger 0.012 BTC Maker fill -> net > 0.01 BTC -> 1-contract (0.01 BTC) Taker hedge
        sup = app.state.supervisor
        btc_managed = sup._active_tasks["task-btc-open-1"]
        fut = asyncio.run_coroutine_threadsafe(
            btc_gw.emit_maker_fill(maker_cid, Decimal("0.012")),
            btc_managed.runner.get_loop(),  # type: ignore[union-attr]
        )
        fut.result(timeout=2.0)

        # Wait until Taker hedge fill is recorded
        deadline = time.time() + 3.0
        while time.time() < deadline:
            tasks_resp = client.get("/api/tasks").json()
            btc_snap = next(t for t in tasks_resp if t["task_id"] == "task-btc-open-1")
            if Decimal(btc_snap["gross_taker_filled_base"]) > Decimal("0"):
                break
            time.sleep(0.03)

        assert Decimal(btc_snap["gross_maker_filled_base"]) == Decimal("0.012")
        assert Decimal(btc_snap["gross_taker_filled_base"]) == Decimal("0.01")
        assert btc_snap["maker_avg_price"] is not None
        assert btc_snap["taker_avg_price"] is not None

        # Verify fills endpoint
        fills_resp = client.get("/api/tasks/task-btc-open-1/fills")
        assert fills_resp.status_code == 200
        assert len(fills_resp.json()) >= 2

        # Verify WebSocket snapshot pushes real-time state, basis, exposure, avg price, fills
        with client.websocket_connect("/ws/dashboard") as ws:
            msg = ws.receive_json()
            assert msg["type"] == "dashboard_snapshot"
            assert msg["active_task_count"] == 2
            ws_btc = next(t for t in msg["tasks"] if t["task_id"] == "task-btc-open-1")
            assert ws_btc["state"] in {"RUNNING", "HEDGING", "PAUSED_BASIS"}
            assert "current_basis_bps" in ws_btc
            assert "unhedged_net_base" in ws_btc
            assert "unhedged_net_usdt" in ws_btc
            assert "total_fees_by_ccy" in ws_btc
            assert len(ws_btc["recent_fills"]) >= 2

        # 4. Generate one-click close draft from BTC open task
        r_close_draft = client.post("/api/tasks/task-btc-open-1/create-close")
        assert r_close_draft.status_code == 200, r_close_draft.text
        cd = r_close_draft.json()
        assert cd["source_gross_maker_filled_base"] == "0.012"
        assert cd["draft"]["action"] == "close"
        assert cd["draft"]["direction"] == "positive"
        assert cd["draft"]["target_base_qty"] == "0.01"
        assert cd["draft"]["target_notional_usdt"] is None
        assert cd["preview"]["maker_leg"]["side"] == "sell"
        assert cd["preview"]["taker_leg"]["side"] == "buy"
        assert cd["preview"]["taker_leg"]["reduce_only"] is True

        # 5. Graceful stop BTC task -> mutex released, state HALTED
        r_stop = client.post("/api/tasks/task-btc-open-1/stop", json={"reason": "manual_stop"})
        assert r_stop.status_code == 200
        stopped = r_stop.json()
        assert stopped["state"] == "HALTED"
        assert stopped["is_active"] is False
        historical = client.post("/api/tasks/task-btc-open-1/create-close")
        assert historical.status_code == 200
        assert historical.json()["draft"]["target_base_qty"] == cd["draft"]["target_base_qty"]
        # A filled linked close consumes inventory before another draft can be confirmed.
        filled_close = historical.json()["draft"]
        assert filled_close["source_open_task_id"] == "task-btc-open-1"
        closing = client.post("/api/tasks", json=filled_close)
        assert closing.status_code == 201
        close_gw = gateways_by_symbol["latest_2"]
        deadline = time.time() + 3
        while not close_gw.placed_orders and time.time() < deadline:
            time.sleep(0.02)
        assert close_gw.placed_orders
        close_managed = sup._active_tasks[filled_close["task_id"]]
        asyncio.run_coroutine_threadsafe(
            close_gw.emit_maker_fill(close_gw.placed_orders[0].client_order_id, Decimal("0.01")),
            close_managed.runner.get_loop(),
        ).result(timeout=2)
        assert client.post(f"/api/tasks/{filled_close['task_id']}/stop").status_code == 200
        stale = client.post("/api/tasks", json=cd["draft"])
        assert stale.status_code == 400
        assert "remaining paired quantity" in stale.json()["detail"]

        # Symbol lock released: new BTC task can now start
        r_btc2 = client.post(
            "/api/tasks",
            json=_sample_task_payload(
                task_id="task-btc-open-2",
                spot_symbol="BTC-USDT",
                perp_symbol="BTC-USDT-SWAP",
            ),
        )
        assert r_btc2.status_code == 201

    # On TestClient exit (lifespan shutdown), active tasks (ETH & BTC-2) were gracefully closed
    eth_gw = gateways_by_symbol["latest_1"]
    assert eth_gw.closed is True


@pytest.mark.parametrize("checkpoint", [TaskState.HALTED, TaskState.RUNNING])
def test_server_restart_reload_and_resume_endpoint(tmp_path: Path, checkpoint: TaskState) -> None:
    db_file = tmp_path / "restart.sqlite3"
    creds = ExchangeCredentials("k", "s", "p", simulated=True)

    # First server run: seed an interrupted task checkpoint in SQLite
    async def _seed_interrupted_task() -> None:
        store = SqliteStateStore(db_file)
        await store.initialize()
        cfg = (
            __import__("funding_arb.server.schemas", fromlist=["TaskCreateRequest"])
            .TaskCreateRequest.model_validate(_sample_task_payload(task_id="task-resume-1"))
            .to_app_config(
                resolved_env=Environment.DEMO,
                state_db_path=str(db_file),
                resolved_task_id="task-resume-1",
            )
        )
        await store.save_task_config(
            "task-resume-1",
            cfg.model_dump_json(),
            state=TaskState.HALTED,
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
        )
        await store.save_task_baseline(
            "task-resume-1",
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
            baseline_spot_base=Decimal("0"),
            baseline_perp_base=Decimal("0"),
        )
        await store.save_task_state(
            "task-resume-1", checkpoint, json.dumps({"halt_reason": "server_shutdown"})
        )
        await store.close()

    asyncio.run(_seed_interrupted_task())

    app = create_app(
        db_path=db_file,
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        gateway_factory=lambda cfg, c, bus: _FakeExecutionGateway(cfg, c, bus),
    )
    with TestClient(app) as client:
        tasks = client.get("/api/tasks").json()
        assert len(tasks) == 1
        assert tasks[0]["task_id"] == "task-resume-1"
        assert tasks[0]["can_resume"] is True

        if checkpoint == TaskState.RUNNING:
            blocked = client.post("/api/tasks", json=_sample_task_payload(task_id="other-btc"))
            assert blocked.status_code == 409
            assert "task-resume-1" in blocked.json()["detail"]

        wrong = _sample_task_payload(task_id="review-wrong-pair")
        wrong["perp_symbol"] = "ETH-USDT-SWAP"
        for endpoint in ("/api/tasks/preview", "/api/tasks"):
            assert client.post(endpoint, json=wrong).status_code == 400

        r_res = client.post("/api/tasks/task-resume-1/resume")
        assert r_res.status_code == 200, r_res.text
        assert r_res.json()["is_active"] is True

        r_stop = client.post("/api/tasks/task-resume-1/stop")
        assert r_stop.status_code == 200
        assert r_stop.json()["state"] == "HALTED"


def test_portfolio_aggregation_scan_and_risk_alerts(tmp_path: Path) -> None:
    creds = ExchangeCredentials("ak", "sec", "pass", simulated=True)
    app = create_app(
        db_path=tmp_path / "pf.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        portfolio_gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg, c, bus, http_transport=_mock_okx_portfolio_transport()
        ),
    )

    with TestClient(app) as client:
        r_pf = client.get("/api/portfolio")
        assert r_pf.status_code == 200, r_pf.text
        pf = r_pf.json()
        assert pf["account_health"]["total_equity_usd"] == "125000.50"
        assert pf["account_health"]["margin_ratio"] == "4.2500"
        assert len(pf["pairs"]) == 2

        btc = next(p for p in pf["pairs"] if p["base_ccy"] == "BTC")
        assert btc["direction"] == "positive"
        assert btc["spot_base"] == "0.2005"
        assert btc["perp_base"] == "-0.2"  # -20 contracts * 0.01 ctVal
        assert btc["net_delta_base"] == "0.0005"
        assert btc["net_delta_usdt"] == "30.00"
        assert btc["is_rate_inverted"] is False
        assert btc["premium_pct"] == "0.1000"
        assert btc["premium_bps"] == "10.00"
        assert btc["premium_24h_avg_pct"] == "0.1000"
        assert btc["premium_7d_percentile"] == "100.0"

        sol = next(p for p in pf["pairs"] if p["base_ccy"] == "SOL")
        assert sol["direction"] == "negative"
        assert sol["spot_base"] == "-10"
        assert sol["spot_liability_base"] == "10"
        assert sol["perp_base"] == "10"
        assert sol["net_delta_base"] == "0"
        assert Decimal(sol["borrow_apr_pct"]) == Decimal("8.76")
        assert Decimal(sol["funding_apr_pct"]) == Decimal("54.75")
        assert Decimal(sol["net_apr_pct"]) == Decimal("45.99")
        assert sol["premium_pct"] == "-0.1000"
        assert sol["premium_bps"] == "-10.00"
        assert sol["premium_7d_avg_pct"] == "-0.2000"

        # Scan endpoint
        r_scan = client.get("/api/scan?top=5&min_volume=1000000")
        assert r_scan.status_code == 200, r_scan.text
        scan_rows = r_scan.json()
        assert scan_rows[0]["perp_symbol"] == "SOL-USDT-SWAP"
        assert scan_rows[0]["spot_symbol"] == "SOL-USDT"
        assert scan_rows[0]["premium_pct"] == "-0.1000"
        assert scan_rows[0]["premium_7d_avg_pct"] == "-0.2000"

    # Risk monitor alert test (low margin + inverted negative-arb funding rate)
    spy = _SpyNotifier()
    svc = OkxPortfolioService(
        env=Environment.DEMO,
        simulated=True,
        credentials_provider=lambda: creds,
        notifier=spy,
        gateway_factory=lambda cfg, c, bus: OkxExchangeGateway(
            cfg,
            c,
            bus,
            http_transport=_mock_okx_portfolio_transport(
                margin_ratio="1.25",
                # SOL negative-arb now paying positive funding -> inverted!
                sol_funding_rate="0.0002",
            ),
        ),
        min_margin_ratio_alert=Decimal("1.50"),
        inverted_rate_checks_threshold=2,
        alert_cooldown_sec=0.0,
    )

    async def _run_checks() -> None:
        await svc.check_risk_and_alert_once()
        await svc.check_risk_and_alert_once()
        await svc.close()

    asyncio.run(_run_checks())
    assert any(
        sev == AlertSeverity.CRITICAL and "Margin Ratio" in title for title, _, sev in spy.alerts
    )
    assert any(
        sev == AlertSeverity.WARNING and "Inversion" in title for title, _, sev in spy.alerts
    )


def test_cli_serve_help() -> None:
    runner = CliRunner()
    res = runner.invoke(cli_main, ["serve", "--help"])
    assert res.exit_code == 0, res.output
    assert "127.0.0.1" in res.output
    assert "8787" in res.output


def test_active_task_snapshot_includes_live_orderbooks_and_events(tmp_path: Path) -> None:
    creds = ExchangeCredentials("ak", "sec", "pass", simulated=True)
    app = create_app(
        db_path=tmp_path / "books.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        gateway_factory=lambda cfg, c, bus: _FakeExecutionGateway(cfg, c, bus),
    )

    with TestClient(app) as client:
        r_create = client.post(
            "/api/tasks",
            json=_sample_task_payload(task_id="task-books-1"),
        )
        assert r_create.status_code == 201, r_create.text

        deadline = time.time() + 3.0
        snap: dict[str, Any] = {}
        while time.time() < deadline:
            rows = client.get("/api/tasks").json()
            snap = next(t for t in rows if t["task_id"] == "task-books-1")
            if (
                snap.get("spot_orderbook") is not None
                and snap.get("perp_orderbook") is not None
                and snap.get("active_maker_order_price") is not None
                and snap.get("recent_events")
            ):
                break
            time.sleep(0.02)

        assert snap["spot_orderbook"] is not None
        assert snap["perp_orderbook"] is not None
        spot_ob = snap["spot_orderbook"]
        perp_ob = snap["perp_orderbook"]
        assert spot_ob["symbol"] == "BTC-USDT"
        assert spot_ob["leg_role"] == "maker"
        assert spot_ob["side"] == "buy"
        assert spot_ob["best_bid"] == "60000"
        assert spot_ob["best_ask"] == "60002"
        assert spot_ob["spread_bps"] is not None
        assert len(spot_ob["bids"]) == 1
        assert len(spot_ob["asks"]) == 1
        assert spot_ob["bids"][0]["price"] == "60000"
        assert spot_ob["bids"][0]["qty_base"] == "5"
        assert spot_ob["bids"][0]["notional_usdt"] == "300000.00"

        assert perp_ob["symbol"] == "BTC-USDT-SWAP"
        assert perp_ob["leg_role"] == "taker"
        assert perp_ob["side"] == "sell"
        assert perp_ob["best_bid"] == "60015"
        assert perp_ob["best_ask"] == "60017"

        assert snap["target_quote_price"] == "60000.1"
        assert snap["quote_basis_allowed"] is True
        assert snap["active_maker_order_price"] == "60000.1"
        assert snap["active_maker_order_side"] == "buy"
        assert snap["active_maker_order_status"] == "open"
        assert any(ev["event_type"] == "maker_place" for ev in snap["recent_events"])

        with client.websocket_connect("/ws/dashboard") as ws:
            msg = ws.receive_json()
            assert msg["type"] == "dashboard_snapshot"
            ws_task = next(t for t in msg["tasks"] if t["task_id"] == "task-books-1")
            assert ws_task["spot_orderbook"]["symbol"] == "BTC-USDT"
            assert ws_task["perp_orderbook"]["symbol"] == "BTC-USDT-SWAP"

        r_stop = client.post("/api/tasks/task-books-1/stop")
        assert r_stop.status_code == 200


def test_active_task_exposes_api_error_in_paused_risk(tmp_path: Path) -> None:
    class _PermissionDeniedGateway(_FakeExecutionGateway):
        async def place_order(self, req: OrderRequest) -> OrderState:
            raise GatewayError(
                "OKX API error [50124]: This API Key does not have trading permission for the market",
                code="50124",
                retryable=False,
            )

    creds = ExchangeCredentials("ak", "sec", "pass", simulated=True)
    app = create_app(
        db_path=tmp_path / "err_diag.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        gateway_factory=lambda cfg, c, bus: _PermissionDeniedGateway(cfg, c, bus),
    )

    payload = _sample_task_payload(task_id="task-perm-err-1")
    payload["risk"] = {
        "hard_max_unhedged_usdt": "2500",
        "max_consecutive_api_errors": 2,
    }

    with TestClient(app) as client:
        r_create = client.post("/api/tasks", json=payload)
        assert r_create.status_code == 201, r_create.text

        deadline = time.time() + 4.0
        snap: dict[str, Any] = {}
        while time.time() < deadline:
            rows = client.get("/api/tasks").json()
            snap = next(t for t in rows if t["task_id"] == "task-perm-err-1")
            if snap["state"] == "PAUSED_RISK" and snap.get("last_error"):
                break
            time.sleep(0.02)

        assert snap["state"] == "PAUSED_RISK"
        assert snap["state_reason"] is not None
        assert "50124" in snap["last_error"]
        assert snap["spot_orderbook"] is not None
        assert snap["perp_orderbook"] is not None
        assert any(ev["event_type"] == "api_error" and "50124" in ev["message"] for ev in snap["recent_events"])

        r_stop = client.post("/api/tasks/task-perm-err-1/stop")
        assert r_stop.status_code == 200


def test_permission_denied_task_halts_and_persists_last_error_across_reload(tmp_path: Path) -> None:
    db_file = tmp_path / "perm_persist.sqlite3"
    place_calls = 0

    class _FatalPermissionGateway(_FakeExecutionGateway):
        async def place_order(self, req: OrderRequest) -> OrderState:
            nonlocal place_calls
            place_calls += 1
            raise PermissionDeniedError(
                "OKX API error [50124]: This API Key does not have trading permission for the market",
                code="50124",
            )

    creds = ExchangeCredentials("ak", "sec", "pass", simulated=True)
    app1 = create_app(
        db_path=db_file,
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        gateway_factory=lambda cfg, c, bus: _FatalPermissionGateway(cfg, c, bus),
    )

    payload = _sample_task_payload(task_id="task-perm-halt-1")
    payload["risk"] = {
        "hard_max_unhedged_usdt": "2500",
        "max_consecutive_api_errors": 5,
    }

    with TestClient(app1) as client1:
        r_create = client1.post("/api/tasks", json=payload)
        assert r_create.status_code == 201, r_create.text

        deadline = time.time() + 4.0
        snap: dict[str, Any] = {}
        while time.time() < deadline:
            rows = client1.get("/api/tasks").json()
            snap = next(t for t in rows if t["task_id"] == "task-perm-halt-1")
            if snap["state"] == "HALTED":
                break
            time.sleep(0.02)

        assert snap["state"] == "HALTED"
        assert place_calls == 1
        assert snap["last_error"] is not None and "50124" in snap["last_error"]
        assert snap["state_reason"] is not None and "50124" in snap["state_reason"]

    # Reload a fresh app / TaskSupervisor against the same SQLite DB
    app2 = create_app(
        db_path=db_file,
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: creds,
        gateway_factory=lambda cfg, c, bus: _FatalPermissionGateway(cfg, c, bus),
    )
    with TestClient(app2) as client2:
        rows2 = client2.get("/api/tasks").json()
        snap2 = next(t for t in rows2 if t["task_id"] == "task-perm-halt-1")
        assert snap2["state"] == "HALTED"
        assert snap2["last_error"] is not None and "50124" in snap2["last_error"]
        assert snap2["state_reason"] is not None and "50124" in snap2["state_reason"]
