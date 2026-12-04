"""Tests for OKX server supervisor, portfolio monitor, REST API, and WS dashboard."""

import asyncio
import json
import time
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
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
    *, margin_ratio: str = "4.25", sol_funding_rate: str = "-0.0005"
) -> httpx.MockTransport:
    next_ts = str(int(time.time() * 1000) + 3600_000)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = request.url.params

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
            ]
            if inst_type == "SWAP" and inst_id:
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [r for r in swap_rows if r["instId"] == inst_id]},
                )
            if inst_type == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": swap_rows})

        if path == "/api/v5/market/tickers" and q.get("instType") == "SWAP":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {"instId": "BTC-USDT-SWAP", "last": "60000", "volCcy24h": "2000"},
                        {"instId": "SOL-USDT-SWAP", "last": "150", "volCcy24h": "400000"},
                    ],
                },
            )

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
            ]
            if q.get("instId") == "ANY":
                return httpx.Response(200, json={"code": "0", "data": rates})
            return httpx.Response(
                200,
                json={"code": "0", "data": [r for r in rates if r["instId"] == q.get("instId")]},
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

    return httpx.MockTransport(handler)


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
        assert response.json()[0]["perp_symbol"] == "SOL-USDT-SWAP"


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

        sol = next(p for p in pf["pairs"] if p["base_ccy"] == "SOL")
        assert sol["direction"] == "negative"
        assert sol["spot_base"] == "-10"
        assert sol["spot_liability_base"] == "10"
        assert sol["perp_base"] == "10"
        assert sol["net_delta_base"] == "0"
        assert Decimal(sol["borrow_apr_pct"]) == Decimal("8.76")
        assert Decimal(sol["funding_apr_pct"]) == Decimal("54.75")
        assert Decimal(sol["net_apr_pct"]) == Decimal("45.99")

        # Scan endpoint
        r_scan = client.get("/api/scan?top=5&min_volume=1000000")
        assert r_scan.status_code == 200, r_scan.text
        scan_rows = r_scan.json()
        assert scan_rows[0]["perp_symbol"] == "SOL-USDT-SWAP"
        assert scan_rows[0]["spot_symbol"] == "SOL-USDT"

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
