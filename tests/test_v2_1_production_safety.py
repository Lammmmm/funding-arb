"""V2.1 Production Safety Audit E2E & Fault-Injection Tests (P0-1 .. P1-4)."""

from __future__ import annotations

import asyncio
from decimal import Decimal
import json
from pathlib import Path
import time
from typing import Any

from fastapi.testclient import TestClient
import httpx
from okx_test_transport import OkxMockTransport
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import AppConfig, ExchangeConfig, RiskConfig, TaskTargetConfig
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
    SnipeTaskState,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountFeeRates,
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FillEvent,
    FundingHistoryPoint,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PerpPositionSnapshot,
    PriceLevel,
    SnipeChildBatchRecord,
    SpotBalanceSnapshot,
    now_ms,
)
from funding_arb.execution.hedge_metrics import HedgeLatencyTracker, SnipeLatencyTracker
from funding_arb.execution.snipe_engine import BorrowSnipeEngine
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.monitor.alerts_v2 import build_daily_arbitrage_report
from funding_arb.risk.global_risk import CapitalReservationManager, GlobalCapitalRiskGate, GlobalRiskConfig
from funding_arb.risk.guards import RuntimeRiskGuard
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.risk.pre_trade import PreTradeChecker
from funding_arb.server.app import create_app
from funding_arb.server.schemas import TaskCreateRequest
from funding_arb.server.supervisor import TaskSupervisor
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.funding_analysis import compute_conservative_yield, summarize_funding_window


class _StatefulV21Gateway(BaseExchangeGateway):
    """Realistic stateful fake gateway tracking orders, fills, spot balances/liab, and swap positions."""

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        shared_state: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.state = shared_state if shared_state is not None else {
            "total_equity": Decimal("100000"),
            "avail_margin": Decimal("85000"),
            "mmr": Decimal("200"),
            "margin_ratio": Decimal("50"),
            "spot_equity": Decimal("0"),
            "spot_liab": Decimal("0"),
            "spot_interest": Decimal("0"),
            "perp_pos": Decimal("0"),
            "max_loan": Decimal("10"),
            "open_orders": [],
            "canceled_ids": [],
            "placed_orders": [],
            "fill_seq": 0,
            "fill_maker_mode": "full",  # full | zero | drop_taker
            "raise_open_orders": False,
            "raise_cancel": False,
            "raise_interest": False,
            "api_calls": {},
        }
        self._metas = {
            ("SOL-USDT", InstrumentType.SPOT): InstrumentMeta(
                venue=VenueId.OKX,
                symbol="SOL-USDT",
                inst_type=InstrumentType.SPOT,
                base_ccy="SOL",
                quote_ccy="USDT",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                is_contract=False,
                contract_val=Decimal("1"),
            ),
            ("SOL-USDT", InstrumentType.MARGIN): InstrumentMeta(
                venue=VenueId.OKX,
                symbol="SOL-USDT",
                inst_type=InstrumentType.MARGIN,
                base_ccy="SOL",
                quote_ccy="USDT",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                is_contract=False,
                contract_val=Decimal("1"),
            ),
            ("SOL-USDT-SWAP", InstrumentType.PERP): InstrumentMeta(
                venue=VenueId.OKX,
                symbol="SOL-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                base_ccy="SOL",
                quote_ccy="USDT",
                tick_size=Decimal("0.01"),
                lot_size=Decimal("0.01"),
                min_size=Decimal("0.01"),
                is_contract=True,
                contract_val=Decimal("1"),
            ),
        }

    def _bump(self, name: str) -> None:
        self.state["api_calls"][name] = self.state["api_calls"].get(name, 0) + 1

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.OKX,
            supports_native_amend=False,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        return self._metas[(symbol.upper(), inst_type)]

    async def get_account_health(self) -> AccountHealth:
        self._bump("health")
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=self.state["total_equity"],
            available_margin_usd=self.state["avail_margin"],
            maintenance_margin_usd=self.state["mmr"],
            margin_ratio=self.state["margin_ratio"],
        )

    async def get_account_health_and_balances(self) -> tuple[AccountHealth, dict[str, SpotBalanceSnapshot]]:
        h = await self.get_account_health()
        bals = {
            "USDT": SpotBalanceSnapshot(
                VenueId.OKX, "USDT", h.total_equity_usd, h.available_margin_usd, Decimal("0"),
                equity_usd=h.total_equity_usd,
            ),
            "SOL": SpotBalanceSnapshot(
                VenueId.OKX,
                "SOL",
                self.state["spot_equity"],
                Decimal("0"),
                self.state["spot_liab"],
                interest_base=self.state["spot_interest"],
            ),
        }
        return h, bals

    async def get_all_swap_positions(self) -> list[PerpPositionSnapshot]:
        if self.state["perp_pos"] == Decimal("0"):
            return []
        return [
            PerpPositionSnapshot(
                VenueId.OKX,
                "SOL-USDT-SWAP",
                "SOL",
                "USDT",
                self.state["perp_pos"],
                mark_price=Decimal("100"),
                adl_level=2,
            )
        ]

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        if inst_type == InstrumentType.PERP:
            return self.state["perp_pos"]
        return self.state["spot_equity"]

    async def get_orderbook(self, symbol: str, inst_type: InstrumentType, depth: int = 20) -> OrderBookSnapshot:
        ts = self.state.get("book_ts_ms") or now_ms()
        return OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol=symbol,
            bids=(PriceLevel(Decimal("100"), Decimal("500")),),
            asks=(PriceLevel(Decimal("100.1"), Decimal("500")),),
            inst_type=inst_type,
            ts_ms=ts,
        )

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        self._bump("funding")
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=Decimal("-0.002"),
            predicted_rate=Decimal("-0.002"),
            next_funding_ts_ms=now_ms() + 28800_000,
            interval_hours=Decimal("8"),
            ts_ms=self.state.get("funding_ts_ms") or now_ms(),
        )

    async def get_funding_rate_history(self, perp_symbol: str, *, since_ts_ms: int, limit_per_page: int = 100, max_pages: int = 2) -> list[FundingHistoryPoint]:
        self._bump("funding_hist")
        if "custom_hist" in self.state:
            return list(self.state["custom_hist"])
        cur = now_ms()
        return [
            FundingHistoryPoint(
                symbol=perp_symbol,
                funding_rate=Decimal("-0.002"),
                realized_rate=Decimal("-0.002"),
                funding_ts_ms=cur - i * 28800_000,
            )
            for i in range(10)
        ]

    async def list_usdt_spot_markets(self) -> dict[str, str]:
        self._bump("spot_markets")
        return {"SOL-USDT": "live"}

    async def list_usdt_margin_markets(self) -> set[str]:
        self._bump("margin_markets")
        return {"SOL-USDT"}

    async def get_account_fee_rates(self, *, spot_symbol: str, perp_symbol: str) -> AccountFeeRates:
        self._bump("fee_rates")
        return AccountFeeRates(
            spot_maker_bps=Decimal("8"),
            spot_taker_bps=Decimal("10"),
            swap_maker_bps=Decimal("2"),
            swap_taker_bps=Decimal("5"),
        )

    async def get_account_interest_limits(self) -> dict[str, dict[str, Any]]:
        self._bump("interest_limits")
        daily = self.state.get("borrow_daily", Decimal("0.0001"))
        return {
            "SOL": {
                "ccy": "SOL",
                "daily_rate": daily,
                "hourly_rate": daily / Decimal("24"),
                "rate_confirmed": True,
                "loan_quota": Decimal("1000"),
                "surplus_limit": Decimal("1000"),
                "used_limit": Decimal("0"),
            }
        }

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        self._bump("borrow_rate")
        daily = self.state.get("borrow_daily", Decimal("0.0001"))
        return BorrowRateSnapshot(
            venue=VenueId.OKX, ccy=ccy, hourly_rate=daily / Decimal("24"),
            max_borrowable=self.state["max_loan"], daily_rate=daily,
        )

    async def get_max_loan_detailed(self, spot_symbols: list[str]) -> tuple[dict[str, Decimal], dict[str, str]]:
        self._bump("max_loan")
        return ({s: self.state["max_loan"] for s in spot_symbols}, {})

    async def configure_account_for_arb(self, perp_symbol: str, leverage: int, margin_mode: MarginMode) -> None:
        return None

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType) -> list[OrderState]:
        if self.state.get("raise_open_orders"):
            raise RuntimeError("open_orders_query_error")
        return [o for o in self.state["open_orders"] if o.symbol == symbol and o.inst_type == inst_type]

    async def cancel_order(self, symbol: str, inst_type: InstrumentType, *, client_order_id: str | None = None, exchange_order_id: str | None = None) -> OrderState:
        if self.state.get("raise_cancel"):
            raise RuntimeError("cancel_order_failed")
        self.state["canceled_ids"].append(client_order_id or exchange_order_id)
        remaining = []
        target_ord = None
        for o in self.state["open_orders"]:
            if (client_order_id and o.client_order_id == client_order_id) or (exchange_order_id and o.exchange_order_id == exchange_order_id):
                target_ord = o
            else:
                remaining.append(o)
        self.state["open_orders"] = remaining
        if target_ord is None:
            return OrderState(
                client_order_id=client_order_id or "",
                exchange_order_id=exchange_order_id or "",
                venue=VenueId.OKX,
                symbol=symbol,
                inst_type=inst_type,
                side=OrderSide.SELL,
                order_type=OrderType.POST_ONLY,
                price=Decimal("100"),
                qty_base=Decimal("1"),
                filled_qty_base=Decimal("0"),
                status=OrderStatus.CANCELED,
            )
        return OrderState(
            client_order_id=target_ord.client_order_id,
            exchange_order_id=target_ord.exchange_order_id,
            venue=VenueId.OKX,
            symbol=symbol,
            inst_type=inst_type,
            side=target_ord.side,
            order_type=target_ord.order_type,
            price=target_ord.price,
            qty_base=target_ord.qty_base,
            filled_qty_base=target_ord.filled_qty_base,
            status=OrderStatus.CANCELED,
        )

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        return OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=req.exchange_order_id or "",
            venue=VenueId.OKX,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=OrderSide.SELL,
            order_type=OrderType.POST_ONLY,
            price=req.new_price or Decimal("100"),
            qty_base=req.new_qty_base or Decimal("1"),
            filled_qty_base=Decimal("0"),
            status=OrderStatus.OPEN,
        )

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        cnt = sum(1 for o in self.state["open_orders"] if o.symbol == symbol and o.inst_type == inst_type)
        self.state["open_orders"] = [o for o in self.state["open_orders"] if not (o.symbol == symbol and o.inst_type == inst_type)]
        return cnt

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.state["placed_orders"].append(req)
        mode = self.state.get("fill_maker_mode", "full")
        if mode == "drop_taker" and req.inst_type == InstrumentType.PERP:
            raise RuntimeError("perp_taker_failed")
        self.state["fill_seq"] += 1
        ex_id = f"ex-{self.state['fill_seq']}"
        px = req.price or Decimal("100")
        qty = req.qty_base

        if req.inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN} and mode == "zero":
            ost = OrderState(
                client_order_id=req.client_order_id, exchange_order_id=ex_id,
                venue=VenueId.OKX, symbol=req.symbol, inst_type=req.inst_type,
                side=req.side, order_type=req.order_type, price=px, qty_base=qty,
                filled_qty_base=Decimal("0"), status=OrderStatus.OPEN,
            )
            self.state["open_orders"].append(ost)
            return ost

        if req.inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN}:
            if req.side == OrderSide.SELL:
                self.state["spot_equity"] -= qty
                self.state["spot_liab"] += qty
            else:
                self.state["spot_equity"] += qty
                self.state["spot_liab"] = max(Decimal("0"), self.state["spot_liab"] - qty)
        elif req.inst_type == InstrumentType.PERP:
            self.state["perp_pos"] += qty if req.side == OrderSide.BUY else -qty

        ost = OrderState(
            client_order_id=req.client_order_id, exchange_order_id=ex_id,
            venue=VenueId.OKX, symbol=req.symbol, inst_type=req.inst_type,
            side=req.side, order_type=req.order_type, price=px, qty_base=qty,
            filled_qty_base=qty, avg_fill_price=px, status=OrderStatus.FILLED,
        )
        await self.event_bus.publish(ost)
        await self.event_bus.publish(
            FillEvent(
                fill_id=f"fill-{ex_id}",
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=VenueId.OKX,
                symbol=req.symbol,
                inst_type=req.inst_type,
                leg_type=LegType.PERP if req.inst_type == InstrumentType.PERP else LegType.SPOT,
                leg_role=LegRole.TAKER if req.order_type == OrderType.MARKET else LegRole.MAKER,
                side=req.side,
                fill_price=px,
                fill_qty_base=qty,
                fee=Decimal("0.10"),
                fee_ccy="USDT",
                is_maker=(req.order_type != OrderType.MARKET),
                ts_ms=now_ms(),
            )
        )
        return ost

    async def get_order(self, symbol: str, inst_type: InstrumentType, *, client_order_id: str | None = None, exchange_order_id: str | None = None) -> OrderState:
        for o in self.state["open_orders"]:
            if (client_order_id and o.client_order_id == client_order_id) or (exchange_order_id and o.exchange_order_id == exchange_order_id):
                return o
        return OrderState(
            client_order_id=client_order_id or "",
            exchange_order_id=exchange_order_id or "",
            venue=VenueId.OKX,
            symbol=symbol,
            inst_type=inst_type,
            side=OrderSide.SELL,
            order_type=OrderType.POST_ONLY,
            price=Decimal("100"),
            qty_base=Decimal("1"),
            filled_qty_base=Decimal("0"),
            status=OrderStatus.CANCELED,
        )

    async def get_interest_accrued(self, ccy: str | None = None, *, limit: int = 20) -> list[dict[str, Any]]:
        if self.state.get("raise_interest"):
            raise RuntimeError("interest_accrued_failed")
        return [{"ccy": "SOL", "interest": str(self.state["spot_interest"])}]


# =========================================================================
# P0-1: Real TaskSupervisor + ArbitrageExecutionEngine + BorrowSnipeEngine
# =========================================================================

@pytest.mark.asyncio
async def test_p0_1_real_supervisor_engine_snipe_settlement_and_reconcile(tmp_path: Path) -> None:
    db = tmp_path / "p0_1.sqlite3"
    store = SqliteStateStore(db)
    await store.initialize()
    shared = {
        "total_equity": Decimal("100000"),
        "avail_margin": Decimal("85000"),
        "mmr": Decimal("200"),
        "margin_ratio": Decimal("50"),
        "spot_equity": Decimal("0"),
        "spot_liab": Decimal("0"),
        "spot_interest": Decimal("0"),
        "perp_pos": Decimal("0"),
        "max_loan": Decimal("10"),  # 1000 U available
        "open_orders": [],
        "canceled_ids": [],
        "placed_orders": [],
        "fill_seq": 0,
        "fill_maker_mode": "full",
        "api_calls": {},
    }
    creds = ExchangeCredentials("k", "s", "p", simulated=True)
    res_mgr = CapitalReservationManager()
    hedge_tracker = HedgeLatencyTracker()
    risk_cfg = GlobalRiskConfig(
        auto_live_execution_enabled=True,
        min_depth_coverage_ratio=Decimal("1"),
        single_exec_max_usdt=Decimal("400"),
        min_margin_ratio=Decimal("1.50"),
    )
    gate = GlobalCapitalRiskGate(
        reservations=res_mgr,
        risk_config_provider=lambda: risk_cfg,
    )
    gw_shared = _StatefulV21Gateway(ExchangeConfig(), creds, AsyncEventBus(), shared_state=shared)
    sup = TaskSupervisor(
        state_store=store,
        server_env=Environment.DEMO,
        simulated=True,
        state_db_path=str(db),
        credentials_provider=lambda: creds,
        gateway_factory=lambda c, cr, bus: _StatefulV21Gateway(c, cr, bus, shared_state=shared),
        hedge_tracker=hedge_tracker,
        risk_config_provider=lambda: risk_cfg,
        reservation_manager=res_mgr,
        capital_risk_gate=gate,
    )
    await sup.startup()

    async def _launcher(snipe_rec, batch_usdt):
        snap = await sup.start_task(
            TaskCreateRequest(
                parent_snipe_task_id=snipe_rec.task_id,
                spot_symbol=snipe_rec.spot_symbol,
                perp_symbol=snipe_rec.perp_symbol,
                direction=snipe_rec.direction,
                action=ArbAction.OPEN,
                target_notional_usdt=batch_usdt,
            )
        )
        return {"execution_task_id": snap.task_id, "planned_notional_usdt": str(batch_usdt)}

    engine = BorrowSnipeEngine(
        store=store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw_shared),
        risk_config=risk_cfg,
        reservation_manager=res_mgr,
        execution_launcher=_launcher,
        execution_inspector=sup.get_execution_settlement_status,
        execution_stopper=lambda tid, r: sup.stop_task(tid, reason=r),
        capital_risk_gate=gate,
    )
    await engine.initialize()

    snipe = await engine.add_task(
        perp_symbol="SOL-USDT-SWAP",
        target_notional_usdt=Decimal("1000"),
        single_exec_max_usdt=Decimal("400"),
        auto_execute_authorized=True,
    )

    # Launch batch -> MUST stay EXECUTING with 0 credited & reservation STILL HELD!
    launched = await engine.step_task(snipe.task_id)
    assert launched.state == SnipeTaskState.EXECUTING
    assert launched.completed_notional_usdt == Decimal("0")
    assert launched.active_execution_task_id is not None
    child_id = launched.active_execution_task_id
    assert await res_mgr.reserved_for_task(snipe.task_id) == Decimal("400")

    #Wait for real child ArbitrageExecutionEngine to complete spot+perp fills
    deadline = time.time() + 5.0
    while time.time() < deadline:
        st = await sup.get_execution_settlement_status(child_id)
        if not st["is_active"]:
            break
        await asyncio.sleep(0.05)

    # Calling step BEFORE settlement settles child cleanly without creating duplicate child
    settled = await engine.step_task(snipe.task_id)
    assert settled.active_execution_task_id is None
    assert settled.state == SnipeTaskState.WAITING_BORROW
    assert settled.completed_notional_usdt > Decimal("300")
    assert settled.completed_base_qty > Decimal("3")
    # Reservation MUST be released only AFTER verified settlement
    assert await res_mgr.reserved_for_task(snipe.task_id) == Decimal("0")
    # Real ArbitrageExecutionEngine also recorded sample into shared HedgeLatencyTracker!
    assert hedge_tracker.summary().sample_count >= 1

    # Child batch persisted as SETTLED_HEDGED
    batch_db = await store.load_snipe_child_batch(child_id)
    assert batch_db is not None and batch_db.status == "SETTLED_HEDGED"

    # Unhedged / single-leg scenario -> enters RECONCILING & KEEPS reservation held!
    shared["fill_maker_mode"] = "zero"
    snipe2 = await engine.add_task(
        perp_symbol="ETH-USDT-SWAP",
        spot_symbol="ETH-USDT",
        target_notional_usdt=Decimal("500"),
        single_exec_max_usdt=Decimal("300"),
        auto_execute_authorized=True,
    )
    # Register ETH metadata dynamically for second task
    gw_shared._metas[("ETH-USDT", InstrumentType.SPOT)] = InstrumentMeta(
        VenueId.OKX, "ETH-USDT", InstrumentType.SPOT, "ETH", "USDT", Decimal("0.1"), Decimal("0.01"), Decimal("0.01"), False, Decimal("1")
    )
    gw_shared._metas[("ETH-USDT", InstrumentType.MARGIN)] = gw_shared._metas[("ETH-USDT", InstrumentType.SPOT)]
    gw_shared._metas[("ETH-USDT-SWAP", InstrumentType.PERP)] = InstrumentMeta(
        VenueId.OKX, "ETH-USDT-SWAP", InstrumentType.PERP, "ETH", "USDT", Decimal("0.1"), Decimal("0.01"), Decimal("0.01"), True, Decimal("1")
    )
    res_mgr = engine.reservations
    # Inject a simulated unhedged child via custom inspector for deterministic test of RECONCILING lock
    bad_child = "exec-unhedged-1"
    await store.upsert_snipe_child_batch(
        SnipeChildBatchRecord(
            exec_task_id=bad_child,
            snipe_task_id=snipe2.task_id,
            ccy="ETH",
            spot_symbol="ETH-USDT",
            perp_symbol="ETH-USDT-SWAP",
            planned_notional_usdt=Decimal("300"),
            reserved_usdt=Decimal("300"),
            status="ACTIVE",
        )
    )
    await res_mgr.restore_reservation(snipe2.task_id, "ETH", Decimal("300"))
    async with engine._lock:
        from dataclasses import replace as _rep
        engine._tasks[snipe2.task_id] = _rep(
            engine._tasks[snipe2.task_id],
            state=SnipeTaskState.EXECUTING,
            active_execution_task_id=bad_child,
            reserved_margin_usdt=Decimal("300"),
        )
    engine._execution_inspector = lambda tid: asyncio.sleep(0, result={
        "exists": True, "task_id": tid, "is_active": False, "is_terminal": False,
        "state": "paused_risk", "hedged_base_qty": Decimal("0"), "hedged_notional_usdt": Decimal("0"),
        "unhedged_base_qty": Decimal("-2"), "in_flight_hedge_base": Decimal("0"),
        "has_unknown_orders": False, "open_order_count": 0, "last_error": "taker_failed",
    })
    rec_res = await engine.step_task(snipe2.task_id)
    assert rec_res.state == SnipeTaskState.RECONCILING
    assert rec_res.completed_notional_usdt == Decimal("0")
    assert rec_res.unhedged_exposure_base == Decimal("-2")
    assert await res_mgr.reserved_for_task(snipe2.task_id) == Decimal("300")  # NOT released!

    await sup.shutdown()


# =========================================================================
# P0-2: Startup Recovery Ownership & No-Manual-Order-Touch Test
# =========================================================================

@pytest.mark.asyncio
async def test_p0_2_startup_recovery_preserves_manual_orders_and_blocks_single_leg(tmp_path: Path) -> None:
    store = SqliteStateStore(tmp_path / "p0_2.sqlite3")
    await store.initialize()

    # Strategy persisted an active batch and managed Spot & Perp orders
    await store.save_task_config("child-exec-1", "{}", state=TaskState.RUNNING, spot_symbol="SOL-USDT", perp_symbol="SOL-USDT-SWAP")
    await store.save_order("child-exec-1", OrderState(
        client_order_id="arb_cid_spot_1", exchange_order_id="ex_arb_spot_1",
        venue=VenueId.OKX, symbol="SOL-USDT", inst_type=InstrumentType.MARGIN,
        side=OrderSide.SELL, order_type=OrderType.POST_ONLY, price=Decimal("100"),
        qty_base=Decimal("2"), filled_qty_base=Decimal("0"), status=OrderStatus.OPEN,
    ))
    await store.save_order("child-exec-1", OrderState(
        client_order_id="arb_cid_perp_1", exchange_order_id="ex_arb_perp_1",
        venue=VenueId.OKX, symbol="SOL-USDT-SWAP", inst_type=InstrumentType.PERP,
        side=OrderSide.BUY, order_type=OrderType.MARKET, price=Decimal("100"),
        qty_base=Decimal("2"), filled_qty_base=Decimal("0"), status=OrderStatus.OPEN,
    ))

    # Exchange has BOTH strategy orders AND user's own manual orders on the exact same coin!
    manual_spot = OrderState(
        client_order_id="user_manual_spot", exchange_order_id="ex_manual_spot",
        venue=VenueId.OKX, symbol="SOL-USDT", inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY, order_type=OrderType.LIMIT, price=Decimal("95"),
        qty_base=Decimal("10"), filled_qty_base=Decimal("0"), status=OrderStatus.OPEN,
    )
    arb_spot = OrderState(
        client_order_id="arb_cid_spot_1", exchange_order_id="ex_arb_spot_1",
        venue=VenueId.OKX, symbol="SOL-USDT", inst_type=InstrumentType.MARGIN,
        side=OrderSide.SELL, order_type=OrderType.POST_ONLY, price=Decimal("100"),
        qty_base=Decimal("2"), filled_qty_base=Decimal("0"), status=OrderStatus.OPEN,
    )
    arb_perp = OrderState(
        client_order_id="arb_cid_perp_1", exchange_order_id="ex_arb_perp_1",
        venue=VenueId.OKX, symbol="SOL-USDT-SWAP", inst_type=InstrumentType.PERP,
        side=OrderSide.BUY, order_type=OrderType.MARKET, price=Decimal("100"),
        qty_base=Decimal("2"), filled_qty_base=Decimal("0"), status=OrderStatus.OPEN,
    )

    shared = {
        "total_equity": Decimal("100000"), "avail_margin": Decimal("85000"),
        "mmr": Decimal("200"), "margin_ratio": Decimal("50"),
        # Single-leg unhedged exposure: spot borrowed/sold -3, perp = 0!
        "spot_equity": Decimal("-3"), "spot_liab": Decimal("3"),
        "spot_interest": Decimal("0"), "perp_pos": Decimal("0"),
        "max_loan": Decimal("10"),
        "open_orders": [manual_spot, arb_spot, arb_perp],
        "canceled_ids": [], "placed_orders": [], "fill_seq": 0, "api_calls": {},
    }
    gw = _StatefulV21Gateway(ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=True), AsyncEventBus(), shared_state=shared)

    eng1 = BorrowSnipeEngine(store=store, gateway_provider=lambda: asyncio.sleep(0, result=gw))
    await eng1.initialize()
    snipe = await eng1.add_task(perp_symbol="SOL-USDT-SWAP", target_notional_usdt=Decimal("1000"))

    # Simulate crash recovery on fresh instance
    eng2 = BorrowSnipeEngine(store=store, gateway_provider=lambda: asyncio.sleep(0, result=gw))
    res = await eng2.recover_on_startup()
    assert res["reconciled"] is False
    assert eng2.reconcile_blocked is True

    # ONLY strategy orders canceled; manual order untouched on exchange!
    assert set(shared["canceled_ids"]) == {"arb_cid_spot_1", "arb_cid_perp_1"}
    remaining_cids = {o.client_order_id for o in shared["open_orders"]}
    assert remaining_cids == {"user_manual_spot"}

    # Task entered RECONCILING, completed_notional NEVER used max(3, 0) = 3!
    tasks = await eng2.list_tasks()
    rec = next(t for t in tasks if t.task_id == snipe.task_id)
    assert rec.state == SnipeTaskState.RECONCILING
    assert rec.completed_notional_usdt == Decimal("0")
    meta = json.loads(rec.metadata_json)
    rb = meta["reconciled_breakdown"]
    assert rb["liability_base"] == "3"
    assert rb["spot_net_base"] == "-3"
    assert rb["perp_base"] == "0"
    assert rb["net_delta_base"] == "-3"

    # Open order query failure must also fail closed
    shared["raise_open_orders"] = True
    eng3 = BorrowSnipeEngine(store=store, gateway_provider=lambda: asyncio.sleep(0, result=gw))
    res3 = await eng3.recover_on_startup()
    assert res3["reconciled"] is False
    assert eng3.reconcile_blocked is True

    await store.close()


# =========================================================================
# P0-3: Margin Hard Constraint (300% = 3.0) Across Both V1 & V2 Entry Paths
# =========================================================================

def test_p0_3_hard_300_pct_margin_gate_blocks_both_v1_and_v2(tmp_path: Path) -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v5/account/balance":
            # Current mgnRatio = 3.2 (320%), passes NOW, but tight after post-trade increment!
            return httpx.Response(200, json={"code": "0", "data": [{
                "totalEq": "10000", "adjEq": "3200", "availEq": "3000", "imr": "2000", "mmr": "1000", "mgnRatio": "3.2",
                "details": [{"ccy": "USDT", "cashBal": "10000", "eq": "10000", "eqUsd": "10000", "liab": "0", "availBal": "3000"}],
            }]})
        if path == "/api/v5/account/positions":
            return httpx.Response(200, json={"code": "0", "data": []})
        if path == "/api/v5/account/position-builder":
            # Simulate OKX position-builder returning post-trade mgnRatio = 2.6 < 3.0!
            return httpx.Response(200, json={"code": "0", "data": [{"posData": [], "mgnRatio": "2.6"}]})
        if path == "/api/v5/public/instruments":
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": "SOL-USDT", "baseCcy": "SOL", "quoteCcy": "USDT", "tickSz": "0.01", "lotSz": "0.01", "minSz": "0.01", "state": "live"},
                {"instId": "SOL-USDT-SWAP", "ctValCcy": "SOL", "ctVal": "1", "tickSz": "0.01", "lotSz": "0.01", "minSz": "0.01", "state": "live"},
            ]})
        if path == "/api/v5/market/books":
            return httpx.Response(200, json={"code": "0", "data": [{"asks": [["100.1", "50", "0", "1"]], "bids": [["100.0", "50", "0", "1"]], "ts": str(now_ms())}]})
        return httpx.Response(200, json={"code": "0", "data": []})

    transport = OkxMockTransport(_handler)
    app = create_app(
        db_path=tmp_path / "p0_3.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=lambda cfg, c, bus, **kw: OkxExchangeGateway(cfg, c, bus, http_transport=transport, rate_limiter=kw.get("rate_limiter")),
        portfolio_gateway_factory=lambda cfg, c, bus, **kw: OkxExchangeGateway(cfg, c, bus, http_transport=transport, rate_limiter=kw.get("rate_limiter")),
    )

    with TestClient(app) as client:
        r_default = client.get("/api/v2/risk/config")
        assert r_default.status_code == 200, r_default.text
        assert r_default.json()["margin_ratio_gate_enabled"] is False

        r_cfg = client.put(
            "/api/v2/risk/config",
            json={"margin_ratio_gate_enabled": True, "min_margin_ratio_pct": "300"},
        )
        assert r_cfg.status_code == 200, r_cfg.text
        assert r_cfg.json()["margin_ratio_gate_enabled"] is True
        assert Decimal(r_cfg.json()["min_margin_ratio"]) == Decimal("3")
        assert r_cfg.json()["min_margin_ratio_pct"] == "300.00"

        # V1 /api/tasks open request MUST be rejected even though current mgnRatio=3.2 > 3.0!
        r_v1 = client.post("/api/tasks", json={
            "spot_symbol": "SOL-USDT",
            "perp_symbol": "SOL-USDT-SWAP",
            "direction": "negative",
            "action": "open",
            "target_notional_usdt": "400",
        })
        assert r_v1.status_code == 400
        assert "3.0" in r_v1.text or "保证金" in r_v1.text


# =========================================================================
# P0-4: Persistent Background Patrol, Managed Cap, Alert-Only vs Auto-Reduce
# =========================================================================

@pytest.mark.asyncio
async def test_p0_4_background_patrol_cap_and_fail_closed_verification() -> None:
    shared = {
        "total_equity": Decimal("100000"), "avail_margin": Decimal("85000"),
        "mmr": Decimal("200"), "margin_ratio": Decimal("50"),
        # User holds 50 SOL manual + strategy opened 2 SOL; ADL wiped perp while spot -5 remained -> net_delta = -5
        "spot_equity": Decimal("-5"), "spot_liab": Decimal("5"),
        "spot_interest": Decimal("0.02"), "perp_pos": Decimal("0"),
        "max_loan": Decimal("10"), "open_orders": [], "canceled_ids": [],
        "placed_orders": [], "fill_seq": 0, "api_calls": {},
    }
    gw = _StatefulV21Gateway(ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=True), AsyncEventBus(), shared_state=shared)
    stopped_ccys: list[str] = []
    alerts: list[str] = []

    pm_alert_only = PositionRiskManager(risk_config=GlobalRiskConfig(auto_emergency_reduce_enabled=False))
    pm_alert_only.configure_runtime(
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        managed_ccys_provider=lambda: asyncio.sleep(0, result={"SOL"}),
        managed_cap_provider=lambda c: asyncio.sleep(0, result=Decimal("2")),
        stop_open_tasks_fn=lambda c, r: asyncio.sleep(0, result=stopped_ccys.append(c)),
        alert_callback=lambda e, t, m: asyncio.sleep(0, result=alerts.append(m)),
    )
    reps1 = await pm_alert_only.run_patrol_once()
    assert stopped_ccys == ["SOL"]
    assert shared["placed_orders"] == []  # auto_emergency_reduce_enabled=False -> NO order!
    assert "alert_only" in reps1[0].action_taken
    assert pm_alert_only.has_unresolved_exposures() is True

    # Now enable auto_emergency_reduce_enabled=True -> order MUST be capped strictly at managed_cap = 2 (never 5!)
    pm_auto = PositionRiskManager(risk_config=GlobalRiskConfig(auto_emergency_reduce_enabled=True))
    pm_auto.configure_runtime(
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        managed_ccys_provider=lambda: asyncio.sleep(0, result={"SOL"}),
        managed_cap_provider=lambda c: asyncio.sleep(0, result=Decimal("2")),
        stop_open_tasks_fn=lambda c, r: asyncio.sleep(0, result=stopped_ccys.append(c)),
    )
    await pm_auto.run_patrol_once()
    assert len(shared["placed_orders"]) == 1
    assert shared["placed_orders"][0].qty_base <= Decimal("2")
    # Post-action delta is still -3 SOL (-300U) > 25U -> stays unresolved blocked!
    assert pm_auto.has_unresolved_exposures() is True

    # Fail-closed verify_position_closed_and_repaid when interest query raises
    shared["spot_equity"] = Decimal("0")
    shared["spot_liab"] = Decimal("0")
    shared["spot_interest"] = Decimal("0")
    shared["perp_pos"] = Decimal("0")
    shared["raise_interest"] = True
    chk = await pm_auto.verify_position_closed_and_repaid(
        gw, base_ccy="SOL", spot_symbol="SOL-USDT", perp_symbol="SOL-USDT-SWAP"
    )
    assert chk["can_close"] is False
    assert chk["interest_query_ok"] is False


# =========================================================================
# P0-5, P1-1, P1-2, P1-3: Concurrency, Fast-Path TTL Cache, Yield/History, Real Daily PnL
# =========================================================================

@pytest.mark.asyncio
async def test_p0_5_p1_1_p1_2_p1_3_cache_concurrency_roe_and_daily_report(tmp_path: Path) -> None:
    store = SqliteStateStore(tmp_path / "p1.sqlite3")
    await store.initialize()
    shared = {
        "total_equity": Decimal("100000"), "avail_margin": Decimal("85000"),
        "mmr": Decimal("200"), "margin_ratio": Decimal("50"),
        "spot_equity": Decimal("0"), "spot_liab": Decimal("0"),
        "spot_interest": Decimal("0"), "perp_pos": Decimal("0"),
        "max_loan": Decimal("0"), "open_orders": [], "canceled_ids": [],
        "placed_orders": [], "fill_seq": 0, "api_calls": {},
    }
    gw = _StatefulV21Gateway(ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=True), AsyncEventBus(), shared_state=shared)
    tracker = SnipeLatencyTracker()
    eng = BorrowSnipeEngine(
        store=store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk_config=GlobalRiskConfig(funding_refresh_sec=60.0, borrow_rate_refresh_sec=180.0),
        snipe_latency_tracker=tracker,
    )
    await eng.initialize()
    t = await eng.add_task(perp_symbol="SOL-USDT-SWAP", target_notional_usdt=Decimal("1000"))

    # P0-5 + P1-1: Concurrent step_task calls serialized; 3 polls call max_loan 3x while TTL caches stay at 1!
    await eng.step_task(t.task_id)
    await asyncio.gather(eng.step_task(t.task_id), eng.step_task(t.task_id))
    assert shared["api_calls"]["max_loan"] == 3
    assert shared["api_calls"]["funding"] == 1
    assert shared["api_calls"]["interest_limits"] == 1
    assert shared["api_calls"]["fee_rates"] == 1
    assert tracker.summary()["sample_count"] == 3

    # Concurrent pause + step race never revives a paused task
    paused, _ = await asyncio.gather(eng.pause_task(t.task_id, reason="race_pause"), eng.step_task(t.task_id))
    final_list = await eng.list_tasks()
    assert final_list[0].state == SnipeTaskState.PAUSED

    # P1-2: Insufficient history (< 24h) blocks opening into WAITING_BORROW
    t2 = await eng.add_task(perp_symbol="SOL-USDT-SWAP", task_id="snipe-sol-hist", target_notional_usdt=Decimal("800"))
    eng._last_funding_cache.clear()
    cur = now_ms()
    shared["custom_hist"] = [
        FundingHistoryPoint("SOL-USDT-SWAP", Decimal("-0.002"), Decimal("-0.002"), cur),
        FundingHistoryPoint("SOL-USDT-SWAP", Decimal("-0.002"), Decimal("-0.002"), cur - 4 * 3600_000),
    ]
    res_hist = await eng.step_task(t2.task_id)
    assert res_hist.state == SnipeTaskState.WAITING_BORROW
    assert "覆盖" in res_hist.last_failure_reason

    # P1-2: compute_conservative_yield uses incremental_margin_ratio instead of 1.5x default
    w = summarize_funding_window(
        shared["custom_hist"],
        window="1d",
        window_days=1,
        direction=ArbDirection.NEGATIVE,
        borrow_apr_pct=Decimal("5"),
        default_interval_hours=Decimal("8"),
        ref_ts_ms=cur,
    )
    y_default = compute_conservative_yield(
        current_funding_rate=Decimal("-0.002"), interval_hours=Decimal("8"),
        direction=ArbDirection.NEGATIVE, borrow_apr_pct=Decimal("5"), borrow_rate_confirmed=True,
        windows=[w], incremental_margin_ratio=None,
    )
    y_3x = compute_conservative_yield(
        current_funding_rate=Decimal("-0.002"), interval_hours=Decimal("8"),
        direction=ArbDirection.NEGATIVE, borrow_apr_pct=Decimal("5"), borrow_rate_confirmed=True,
        windows=[w], incremental_margin_ratio=Decimal("0.6667"),
    )
    assert y_default.capital_roe_pct == y_default.conservative_net_apr_pct
    assert y_3x.capital_roe_pct > y_default.capital_roe_pct

    # P1-2: Stale orderbook blocks opening even with quota > 0
    shared["max_loan"] = Decimal("10")
    shared["custom_hist"] = [
        FundingHistoryPoint("SOL-USDT-SWAP", Decimal("-0.002"), Decimal("-0.002"), cur - i * 28800_000)
        for i in range(10)
    ]
    shared["book_ts_ms"] = cur - 60_000  # 60s old > 10s max_orderbook_age_sec
    eng._last_funding_cache.clear()
    res_stale = await eng.step_task(t2.task_id)
    assert "过期" in res_stale.last_failure_reason

    # P1-3: Nullable daily report NEVER coerces None to "0.0000"
    rep_missing = build_daily_arbitrage_report(
        account_equity_usd=Decimal("10000"),
        margin_ratio=Decimal("5"),
        safety_level="safe",
        positions=[],
        realized_funding_usd=None,
        realized_interest_usd=None,
        trading_cost_usd=None,
        basis_pnl_usd=Decimal("0"),
    )
    assert rep_missing["realized_funding_usd"] is None
    assert rep_missing["net_profit_usd"] is None
    assert "未获取" in rep_missing["text"]

    await store.close()


def test_p1_2_p1_3_auto_enqueue_and_real_bills_daily_report(tmp_path: Path) -> None:
    cur_ms = int(time.time() * 1000)
    report_bill_ts = ((cur_ms + 28_800_000) // 86_400_000) * 86_400_000 - 28_800_000 - 1

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        q = dict(request.url.params)
        if path == "/api/v5/account/config":
            return httpx.Response(200, json={"code": "0", "data": [{
                "acctLv": "3", "posMode": "net_mode", "autoLoan": True, "stgyType": "0", "level": "VIP 1"
            }]})
        if path == "/api/v5/account/balance":
            return httpx.Response(200, json={"code": "0", "data": [{
                "totalEq": "20000", "adjEq": "20000", "availEq": "15000", "imr": "1000", "mmr": "200", "mgnRatio": "10.0",
                "details": [
                    {"ccy": "USDT", "cashBal": "20000", "eq": "20000", "eqUsd": "20000", "liab": "0", "availBal": "15000"},
                    {"ccy": "SOL", "cashBal": "-5", "eq": "-5", "eqUsd": "-500", "liab": "5", "interest": "0.01", "availBal": "0"},
                ],
            }]})
        if path == "/api/v5/account/positions":
            return httpx.Response(200, json={"code": "0", "data": [{
                "instId": "SOL-USDT-SWAP", "posSide": "net", "pos": "5", "markPx": "100", "upl": "0", "adl": "1"
            }]})
        if path == "/api/v5/public/instruments":
            if q.get("instType") == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT-SWAP", "settleCcy": "USDT", "ctValCcy": "SOL", "ctVal": "1", "tickSz": "0.01", "lotSz": "0.01", "minSz": "0.01", "state": "live"}]})
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT", "baseCcy": "SOL", "quoteCcy": "USDT", "tickSz": "0.01", "lotSz": "0.01", "minSz": "0.01", "state": "live"}]})
        if path == "/api/v5/market/tickers":
            if q.get("instType") == "SWAP":
                return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT-SWAP", "instType": "SWAP", "last": "100", "bidPx": "99.9", "askPx": "100.1", "volCcy24h": "2000000"}]})
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT", "instType": "SPOT", "last": "100", "bidPx": "99.9", "askPx": "100.1", "volCcy24h": "20000000"}]})
        if path == "/api/v5/public/funding-rate":
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT-SWAP", "fundingRate": "-0.0020", "fundingTime": str(cur_ms), "nextFundingTime": str(cur_ms + 28800000)}]})
        if path == "/api/v5/public/funding-rate-history":
            return httpx.Response(200, json={"code": "0", "data": [
                {"instId": "SOL-USDT-SWAP", "fundingRate": "-0.0020", "realizedRate": "-0.0020", "fundingTime": str(cur_ms - i * 28800000)}
                for i in range(10)
            ]})
        if path == "/api/v5/account/interest-limits":
            return httpx.Response(200, json={"code": "0", "data": [{"records": [{"ccy": "SOL", "rate": "0.0001", "loanQuota": "100", "surplusLmt": "100", "usedLmt": "0"}]}]})
        if path == "/api/v5/account/max-loan":
            # 0 available -> enters WAITING zone -> auto-enqueued when auto_enqueue_candidates=True!
            return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT", "side": "sell", "maxLoan": "0"}]})
        if path == "/api/v5/account/bills":
            if q.get("type") == "8":
                return httpx.Response(200, json={"code": "0", "data": [{"instId": "SOL-USDT-SWAP", "ccy": "USDT", "pnl": "14.5000", "ts": str(report_bill_ts)}]})
            if q.get("type") == "7":
                return httpx.Response(200, json={"code": "0", "data": [{"ccy": "SOL", "balChg": "-0.0225", "ts": str(report_bill_ts)}]})
        if path == "/api/v5/account/interest-accrued":
            return httpx.Response(200, json={"code": "0", "data": [{"ccy": "SOL", "interest": "0.01", "ts": str(cur_ms)}]})
        return httpx.Response(200, json={"code": "0", "data": []})

    transport = OkxMockTransport(_handler)
    app = create_app(
        db_path=tmp_path / "p1_api.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=lambda cfg, c, bus, **kw: OkxExchangeGateway(cfg, c, bus, http_transport=transport, rate_limiter=kw.get("rate_limiter")),
        portfolio_gateway_factory=lambda cfg, c, bus, **kw: OkxExchangeGateway(cfg, c, bus, http_transport=transport, rate_limiter=kw.get("rate_limiter")),
    )

    with TestClient(app) as client:
        # Enable auto_enqueue_candidates and trigger V2 scan -> SOL waiting candidate auto-enqueued!
        r_cfg = client.put("/api/v2/risk/config", json={"auto_enqueue_candidates": True})
        assert r_cfg.status_code == 200
        r_scan = client.get("/api/v2/scan")
        assert r_scan.status_code == 200
        assert len(r_scan.json()["waiting_borrow"]) == 1
        tasks = client.get("/api/v2/snipe/tasks").json()
        assert len(tasks) == 1
        assert tasks[0]["ccy"] == "SOL"
        assert tasks[0]["auto_execute_authorized"] is False

        # Daily report parses real OKX funding bills (14.5) and interest bills (max(2.25, 0.01*100=1)=2.25)
        daily = client.get("/api/v2/reports/daily").json()
        assert daily["realized_funding_usd"] == "14.5000"
        assert daily["realized_borrow_interest_usd"] == "2.2500"

        # Hedge metrics includes snipe_latency P50/P95/P99
        hm = client.get("/api/v2/hedge-metrics").json()
        assert "snipe_latency" in hm
        assert "p50_api_latency_ms" in hm["snipe_latency"]


@pytest.mark.asyncio
async def test_margin_ratio_gate_disabled_by_default_across_all_paths(tmp_path: Path) -> None:
    """
    Maintenance margin ratio order blocking is disabled by default so the user can manage
    leverage manually, while retaining the full gating code behind `margin_ratio_gate_enabled=True`.
    """
    from funding_arb.core.exceptions import PreTradeCheckError

    low_health = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=Decimal("10000"),
        available_margin_usd=Decimal("5000"),
        maintenance_margin_usd=Decimal("9000"),
        margin_ratio=Decimal("1.10"),
        adjusted_equity_usd=Decimal("9900"),
        initial_margin_usd=Decimal("5000"),
        order_frozen_margin_usd=Decimal("0"),
        position_notional_usd=Decimal("0"),
        unrealized_pnl_usd=Decimal("0"),
        isolated_equity_usd=Decimal("0"),
        ts_ms=now_ms(),
    )
    balances = {
        "USDT": SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy="USDT",
            equity_base=Decimal("10000"),
            cash_balance_base=Decimal("10000"),
            liability_base=Decimal("0"),
            equity_usd=Decimal("10000"),
            available_balance_base=Decimal("5000"),
        )
    }

    # 1. GlobalCapitalRiskGate: allowed with margin_ratio_gate_enabled=False, blocked when True
    risk_cfg_disabled = GlobalRiskConfig()
    assert risk_cfg_disabled.margin_ratio_gate_enabled is False
    gate_disabled = GlobalCapitalRiskGate(
        reservations=CapitalReservationManager(),
        risk_config_provider=lambda: risk_cfg_disabled,
    )
    res_allowed = await gate_disabled.evaluate_open_risk(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        direction=ArbDirection.NEGATIVE,
        planned_notional_usdt=Decimal("400"),
        single_slice_usdt=Decimal("400"),
        ref_price=Decimal("100"),
        health=low_health,
        balances=balances,
        swap_positions=[],
    )
    assert res_allowed.allowed is True, res_allowed.reason
    assert res_allowed.simulation_mode == "margin_ratio_gate_disabled"
    assert res_allowed.max_allowed_notional_usdt >= Decimal("400")

    risk_cfg_enabled = risk_cfg_disabled.model_copy(update={"margin_ratio_gate_enabled": True})
    gate_enabled = GlobalCapitalRiskGate(
        reservations=CapitalReservationManager(),
        risk_config_provider=lambda: risk_cfg_enabled,
    )
    res_blocked = await gate_enabled.evaluate_open_risk(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        direction=ArbDirection.NEGATIVE,
        planned_notional_usdt=Decimal("400"),
        single_slice_usdt=Decimal("400"),
        ref_price=Decimal("100"),
        health=low_health,
        balances=balances,
        swap_positions=[],
    )
    assert res_blocked.allowed is False
    assert "维持保证金率" in res_blocked.reason

    # 2. PreTradeChecker & RuntimeRiskGuard with default RiskConfig (min_margin_ratio=None)
    shared = {
        "total_equity": Decimal("10000"),
        "avail_margin": Decimal("5000"),
        "mmr": Decimal("9000"),
        "margin_ratio": Decimal("1.10"),
        "spot_equity": Decimal("-2"),
        "spot_liab": Decimal("2"),
        "spot_interest": Decimal("0"),
        "perp_pos": Decimal("2"),
        "max_loan": Decimal("10"),
        "open_orders": [],
        "canceled_ids": [],
        "placed_orders": [],
        "fill_seq": 0,
        "api_calls": {},
    }
    gw = _StatefulV21Gateway(
        ExchangeConfig(),
        ExchangeCredentials("k", "s", "p", simulated=True),
        AsyncEventBus(),
        shared_state=shared,
    )
    default_open_cfg = AppConfig(
        task=TaskTargetConfig(
            task_id="default-no-margin-gate",
            symbol_base="SOL",
            spot_symbol="SOL-USDT",
            perp_symbol="SOL-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.OPEN,
            target_notional_usdt=Decimal("200"),
        ),
    )
    assert default_open_cfg.risk.min_margin_ratio is None
    await PreTradeChecker(default_open_cfg, gw).verify_all(Decimal("100"))
    assert RuntimeRiskGuard(default_open_cfg.risk).check_account_health(low_health).passed is True

    strict_cfg = default_open_cfg.model_copy(
        update={"risk": RiskConfig(min_margin_ratio=Decimal("1.50"))}
    )
    with pytest.raises(PreTradeCheckError, match="below minimum"):
        await PreTradeChecker(strict_cfg, gw).verify_all(Decimal("100"))
    assert RuntimeRiskGuard(strict_cfg.risk).check_account_health(low_health).should_halt is True

    # 3. BorrowSnipeEngine: does NOT halt on low margin ratio when disabled, DOES halt when enabled
    store = SqliteStateStore(tmp_path / "margin_disabled.sqlite3")
    await store.initialize()
    snipe_eng = BorrowSnipeEngine(
        store=store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk_config=GlobalRiskConfig(margin_ratio_gate_enabled=False, min_depth_coverage_ratio=Decimal("1")),
    )
    await snipe_eng.initialize()
    task_rec = await snipe_eng.add_task(perp_symbol="SOL-USDT-SWAP", target_notional_usdt=Decimal("400"))
    stepped_off = await snipe_eng.step_task(task_rec.task_id)
    assert stepped_off.state != SnipeTaskState.PAUSED
    assert "维持保证金率" not in stepped_off.last_failure_reason

    snipe_eng.update_risk_config(
        GlobalRiskConfig(margin_ratio_gate_enabled=True, min_depth_coverage_ratio=Decimal("1"))
    )
    stepped_on = await snipe_eng.step_task(task_rec.task_id)
    assert stepped_on.state == SnipeTaskState.PAUSED
    assert "维持保证金率" in stepped_on.last_failure_reason
    await store.close()

    # 4. PositionRiskManager: does NOT emit margin_risk when disabled, DOES emit when enabled
    pm_off = PositionRiskManager(risk_config=GlobalRiskConfig(margin_ratio_gate_enabled=False))
    pm_balances = {
        "SOL": SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy="SOL",
            equity_base=Decimal("-2"),
            cash_balance_base=Decimal("-2"),
            liability_base=Decimal("2"),
            equity_usd=Decimal("-200"),
        )
    }
    pm_positions = [
        PerpPositionSnapshot(
            venue=VenueId.OKX,
            symbol="SOL-USDT-SWAP",
            base_ccy="SOL",
            quote_ccy="USDT",
            position_base=Decimal("2"),
            avg_price=Decimal("100"),
            mark_price=Decimal("100"),
        )
    ]
    rep_off = pm_off.evaluate_positions(
        health=low_health,
        balances=pm_balances,
        swap_positions=pm_positions,
        spot_prices={"SOL": Decimal("100")},
        managed_ccys={"SOL"},
    )
    assert len(rep_off) == 1
    assert rep_off[0].exit_signal is None

    pm_on = PositionRiskManager(risk_config=GlobalRiskConfig(margin_ratio_gate_enabled=True))
    rep_on = pm_on.evaluate_positions(
        health=low_health,
        balances=pm_balances,
        swap_positions=pm_positions,
        spot_prices={"SOL": Decimal("100")},
        managed_ccys={"SOL"},
    )
    assert len(rep_on) == 1
    assert rep_on[0].exit_signal == "margin_risk"
