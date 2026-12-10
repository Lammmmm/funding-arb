"""Tests for OKX 51205 reduceOnly fix, close pre-trade check, and direct one-click close APIs."""

import asyncio
from decimal import Decimal
from pathlib import Path
import time
from typing import Any

from fastapi.testclient import TestClient
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import AppConfig, ExchangeConfig, RiskConfig, SystemConfig, TaskTargetConfig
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
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import PreTradeCheckError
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
from funding_arb.gateways.okx.mapper import build_okx_order_payload
from funding_arb.risk.pre_trade import PreTradeChecker
from funding_arb.server.app import create_app


def _strk_spot_meta() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="STRK-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="STRK",
        quote_ccy="USDT",
        tick_size=Decimal("0.0001"),
        lot_size=Decimal("0.1"),
        min_size=Decimal("0.1"),
        is_contract=False,
        contract_val=Decimal("1"),
    )


def _strk_perp_meta() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="STRK-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="STRK",
        quote_ccy="USDT",
        tick_size=Decimal("0.0001"),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        is_contract=True,
        contract_val=Decimal("1"),
    )


def test_okx_cross_margin_omits_reduce_only_while_perp_and_isolated_keep_it() -> None:
    margin_meta = _strk_spot_meta()
    perp_meta = _strk_perp_meta()

    # Cross MARGIN + reduce_only=True MUST omit reduceOnly to avoid OKX 51205
    cross_margin_req = OrderRequest(
        client_order_id="cl_mgn_cross",
        venue=VenueId.OKX,
        symbol="STRK-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY,
        order_type=OrderType.POST_ONLY,
        qty_base=Decimal("100"),
        price=Decimal("0.055"),
        margin_mode=MarginMode.CROSS,
        auto_borrow_repay=True,
        reduce_only=True,
    )
    cross_payload = build_okx_order_payload(cross_margin_req, margin_meta)
    assert cross_payload["tdMode"] == "cross"
    assert cross_payload["ccy"] == "USDT"
    assert "reduceOnly" not in cross_payload

    # Isolated MARGIN + reduce_only=True MUST keep reduceOnly=True
    iso_margin_req = OrderRequest(
        client_order_id="cl_mgn_iso",
        venue=VenueId.OKX,
        symbol="STRK-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("100"),
        margin_mode=MarginMode.ISOLATED,
        auto_borrow_repay=True,
        reduce_only=True,
    )
    iso_payload = build_okx_order_payload(iso_margin_req, margin_meta)
    assert iso_payload["tdMode"] == "isolated"
    assert iso_payload["reduceOnly"] is True

    # PERP + reduce_only=True MUST keep reduceOnly=True
    perp_req = OrderRequest(
        client_order_id="cl_perp_close",
        venue=VenueId.OKX,
        symbol="STRK-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        qty_base=Decimal("100"),
        margin_mode=MarginMode.CROSS,
        reduce_only=True,
    )
    perp_payload = build_okx_order_payload(perp_req, perp_meta)
    assert perp_payload["reduceOnly"] is True


class _LowMarginGateway(BaseExchangeGateway):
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
        return None

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        return _strk_perp_meta() if inst_type == InstrumentType.PERP else _strk_spot_meta()

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("1000"),
            available_margin_usd=Decimal("50"),
            maintenance_margin_usd=Decimal("800"),
            margin_ratio=Decimal("1.25"),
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
        raise NotImplementedError

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        raise NotImplementedError

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=Decimal("0.00001"),
            max_borrowable=Decimal("100000"),
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        raise NotImplementedError

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        raise NotImplementedError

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
        raise NotImplementedError

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType) -> list[OrderState]:
        return []

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None


def test_pre_trade_checker_allows_close_under_low_margin_ratio() -> None:
    bus = AsyncEventBus()
    gw = _LowMarginGateway(
        ExchangeConfig(venue=VenueId.OKX),
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
    )

    open_cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO),
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id="t-open",
            symbol_base="STRK",
            spot_symbol="STRK-USDT",
            perp_symbol="STRK-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.OPEN,
            target_notional_usdt=Decimal("500"),
        ),
        risk=RiskConfig(min_margin_ratio=Decimal("1.50")),
    )
    close_cfg = open_cfg.model_copy(
        update={
            "task": open_cfg.task.model_copy(
                update={"task_id": "t-close", "action": ArbAction.CLOSE}
            )
        }
    )

    async def _run() -> None:
        with pytest.raises(PreTradeCheckError, match="below minimum"):
            await PreTradeChecker(open_cfg, gw).verify_all(Decimal("0.055"))
        # CLOSE must be allowed so users can deleverage
        await PreTradeChecker(close_cfg, gw).verify_all(Decimal("0.055"))

    asyncio.run(_run())


class _FakeCloseTestGateway(BaseExchangeGateway):
    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.placed_orders: list[OrderRequest] = []
        self._open_orders: dict[str, OrderState] = {}
        self._fill_seq = 0
        self._meta_cache[("STRK-USDT", InstrumentType.SPOT)] = InstrumentMeta(
            venue=VenueId.OKX,
            symbol="STRK-USDT",
            inst_type=InstrumentType.SPOT,
            base_ccy="STRK",
            quote_ccy="USDT",
            tick_size=Decimal("0.0001"),
            lot_size=Decimal("0.1"),
            min_size=Decimal("0.1"),
            is_contract=False,
            contract_val=Decimal("1"),
        )
        self._meta_cache[("STRK-USDT-SWAP", InstrumentType.PERP)] = _strk_perp_meta()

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
        return None

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        if inst_type == InstrumentType.MARGIN:
            return _strk_spot_meta()
        return self._meta_cache[(symbol, inst_type)]

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("50000"),
            available_margin_usd=Decimal("40000"),
            maintenance_margin_usd=Decimal("200"),
            margin_ratio=Decimal("10.0"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        if symbol.startswith("ETH"):
            return Decimal("-0.5") if inst_type == InstrumentType.PERP else Decimal("0.5")
        return Decimal("5000") if inst_type == InstrumentType.PERP else Decimal("-5000")

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        bid_px, ask_px = (
            (Decimal("0.0558"), Decimal("0.0560"))
            if inst_type != InstrumentType.PERP
            else (Decimal("0.0557"), Decimal("0.0559"))
        )
        return OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol=symbol,
            bids=(PriceLevel(bid_px, Decimal("50000")),),
            asks=(PriceLevel(ask_px, Decimal("50000")),),
        )

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=Decimal("-0.0005"),
            predicted_rate=Decimal("-0.0004"),
            next_funding_ts_ms=int(time.time() * 1000) + 3600_000,
        )

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=Decimal("0.000005"),
            max_borrowable=Decimal("500000"),
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed_orders.append(req)
        ex_id = f"ex_{len(self.placed_orders)}"
        if req.order_type == OrderType.MARKET:
            fill_px = Decimal("0.0559")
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
                fee=Decimal("0.05"),
                fee_ccy="USDT",
                is_maker=False,
            )
            st = OrderState(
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
                fee_paid=Decimal("0.05"),
                fee_ccy="USDT",
                status=OrderStatus.FILLED,
            )
            await self.event_bus.publish(fill)
            await self.event_bus.publish(st)
            return st

        st = OrderState(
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
        self._open_orders[req.client_order_id] = st
        return st

    async def emit_maker_fill(self, client_order_id: str, fill_qty: Decimal) -> None:
        order = self._open_orders[client_order_id]
        self._fill_seq += 1
        fill_px = order.price or Decimal("0.0559")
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
            fee=Decimal("0.02"),
            fee_ccy="USDT",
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

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None


def test_direct_close_now_and_portfolio_close_now_endpoints(tmp_path: Path) -> None:
    gateways: list[_FakeCloseTestGateway] = []

    def _gw_factory(
        cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> _FakeCloseTestGateway:
        gw = _FakeCloseTestGateway(cfg, creds, bus)
        gateways.append(gw)
        return gw

    app = create_app(
        venue=VenueId.OKX,
        db_path=tmp_path / "close_now.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=_gw_factory,
        portfolio_gateway_factory=_gw_factory,
        dashboard_token="",
    )

    with TestClient(app) as client:
        # 1. Start a negative OPEN task and simulate partial hedged fills
        open_payload = {
            "task_id": "okx-strk-neg-open-test1",
            "env": "demo",
            "spot_symbol": "STRK-USDT",
            "perp_symbol": "STRK-USDT-SWAP",
            "direction": "negative",
            "action": "open",
            "maker_leg": "spot",
            "target_notional_usdt": "1000",
            "quoting": {"single_slice_usdt": "400", "min_acceptable_basis_bps": "-5.0"},
            "hedging": {"hedge_threshold_usdt": "100"},
            "risk": {"hard_max_unhedged_usdt": "600"},
        }
        r_open = client.post("/api/tasks", json=open_payload)
        assert r_open.status_code == 201, r_open.text
        open_gw = gateways[0]

        deadline = time.time() + 3.0
        while not open_gw.placed_orders and time.time() < deadline:
            time.sleep(0.02)
        assert open_gw.placed_orders

        sup = app.state.supervisor
        open_managed = sup._active_tasks["okx-strk-neg-open-test1"]
        asyncio.run_coroutine_threadsafe(
            open_gw.emit_maker_fill(open_gw.placed_orders[0].client_order_id, Decimal("5000")),
            open_managed.runner.get_loop(),
        ).result(timeout=2)

        # Wait for taker hedge fill to settle
        deadline = time.time() + 3.0
        while time.time() < deadline:
            snap = client.get("/api/tasks").json()[0]
            if Decimal(snap["gross_taker_filled_base"]) >= Decimal("5000"):
                break
            time.sleep(0.02)
        assert Decimal(snap["gross_taker_filled_base"]) >= Decimal("5000")

        # 2. Call POST /api/tasks/{id}/close-now WHILE open task is still RUNNING!
        # It must stop the open task, relax close basis gate, and start the linked close task immediately.
        r_close = client.post("/api/tasks/okx-strk-neg-open-test1/close-now")
        assert r_close.status_code == 200, r_close.text
        close_snap = r_close.json()
        assert close_snap["action"] == "close"
        assert close_snap["direction"] == "negative"
        assert close_snap["source_open_task_id"] == "okx-strk-neg-open-test1"
        assert Decimal(close_snap["target_base_qty"]) == Decimal("5000")

        close_cfg = sup._history_configs[close_snap["task_id"]]
        assert close_cfg.quoting.min_acceptable_basis_bps <= Decimal("-50")

        # 3. Duplicate close-now while active close is running -> 409 Conflict
        r_dup = client.post("/api/tasks/okx-strk-neg-open-test1/close-now")
        assert r_dup.status_code == 409

        # 4. Portfolio close-now while matching linked close is already running -> 409 Conflict
        r_pf_dup = client.post(
            "/api/portfolio/close-now",
            json={
                "spot_symbol": "STRK-USDT",
                "perp_symbol": "STRK-USDT-SWAP",
                "direction": "negative",
                "target_base_qty": "5000",
                "notional_usdt": "280",
            },
        )
        assert r_pf_dup.status_code == 409

        # 5. Simulate a fill on the close task and verify include_linked=true returns combined open+close fills
        close_gw = gateways[1]
        deadline = time.time() + 3.0
        while not close_gw.placed_orders and time.time() < deadline:
            time.sleep(0.02)
        assert close_gw.placed_orders
        close_managed = sup._active_tasks[close_snap["task_id"]]
        asyncio.run_coroutine_threadsafe(
            close_gw.emit_maker_fill(close_gw.placed_orders[0].client_order_id, Decimal("1000")),
            close_managed.runner.get_loop(),
        ).result(timeout=2)

        r_fills = client.get("/api/tasks/okx-strk-neg-open-test1/fills?include_linked=true")
        assert r_fills.status_code == 200
        fills = r_fills.json()
        task_ids_in_fills = {f["task_id"] for f in fills}
        assert "okx-strk-neg-open-test1" in task_ids_in_fills
        assert close_snap["task_id"] in task_ids_in_fills

        # Stop close task, then test standalone portfolio close-now on a manual pair (BTC-USDT)
        assert client.post(f"/api/tasks/{close_snap['task_id']}/stop").status_code == 200

        # Ensure ETH portfolio close-now works without a prior open task
        gateways[0]._meta_cache[("ETH-USDT", InstrumentType.SPOT)] = InstrumentMeta(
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
        r_pf_new = client.post(
            "/api/portfolio/close-now",
            json={
                "spot_symbol": "ETH-USDT",
                "perp_symbol": "ETH-USDT-SWAP",
                "direction": "positive",
                "target_base_qty": "0.5",
                "notional_usdt": "1500",
            },
        )
        assert r_pf_new.status_code == 201 or r_pf_new.status_code == 200, r_pf_new.text
        pf_snap = r_pf_new.json()
        assert pf_snap["action"] == "close"
        assert pf_snap["direction"] == "positive"
        assert pf_snap["source_open_task_id"] is None
        assert Decimal(pf_snap["target_base_qty"]) == Decimal("0.5")
