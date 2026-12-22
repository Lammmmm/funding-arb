"""Regression tests for P0-2 (unknown order outcome), P0-3 (tail sweep), and P0-4 (in-flight exposure)."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from decimal import Decimal
import json
from pathlib import Path
import time
from typing import Any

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
    ArbAction,
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TakerOrderMode,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import (
    NetworkTransientError,
    OrderNotFoundError,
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
    PersistedOrderRecord,
    PriceLevel,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.reconciler import PositionReconciler
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.okx.ws_manager import OkxWsManager
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier
from funding_arb.storage.state_store import SqliteStateStore


class _RecordingNotifier(BaseNotifier):
    def __init__(self) -> None:
        self.alerts: list[tuple[str, str, AlertSeverity]] = []

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
    ) -> None:
        self.alerts.append((title, message, severity))


def _book(symbol: str, bid: str, ask: str) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol=symbol,
        bids=(PriceLevel(Decimal(bid), Decimal("10")),),
        asks=(PriceLevel(Decimal(ask), Decimal("10")),),
    )


def _cfg(
    *,
    task_id: str = "exec-safety-1",
    target_base_qty: str = "0.02",
    hedge_threshold_usdt: str = "500",
    hard_max_unhedged_usdt: str = "2500",
    single_slice_usdt: str = "2000",
    taker_mode: TakerOrderMode = TakerOrderMode.MARKET,
    max_hedge_retries: int = 3,
    db_path: str = "data/test.sqlite3",
) -> AppConfig:
    return AppConfig(
        system=SystemConfig(state_db_path=db_path, reconcile_interval_sec=10.0),
        exchange=ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3),
        task=TaskTargetConfig(
            task_id=task_id,
            symbol_base="BTC",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            target_base_qty=Decimal(target_base_qty),
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(
            single_slice_usdt=Decimal(single_slice_usdt),
            min_acceptable_basis_bps=Decimal("-10.0"),
        ),
        hedging=HedgingConfig(
            hedge_threshold_usdt=Decimal(hedge_threshold_usdt),
            taker_order_type=taker_mode,
            max_hedge_retries=max_hedge_retries,
            retry_backoff_ms=20,
            compensate_base_fee=False,
        ),
        risk=RiskConfig(
            hard_max_unhedged_usdt=Decimal(hard_max_unhedged_usdt),
            min_margin_ratio=Decimal("1.50"),
            auto_unwind_on_hedge_fail=True,
        ),
    )


class _SafetyMockGateway(BaseExchangeGateway):
    """Configurable offline gateway simulating accept+timeout, delayed get_order, IOC partials, and late WS."""

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        spot_meta: InstrumentMeta,
        perp_meta: InstrumentMeta,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self._meta_cache[(spot_meta.symbol, InstrumentType.SPOT)] = spot_meta
        self._meta_cache[(perp_meta.symbol, InstrumentType.PERP)] = perp_meta
        self.books: dict[str, OrderBookSnapshot] = {
            spot_meta.symbol: _book(spot_meta.symbol, "60000.0", "60002.0"),
            perp_meta.symbol: _book(perp_meta.symbol, "60010.0", "60012.0"),
        }
        self.placed_requests: list[OrderRequest] = []
        self.exchange_orders: dict[str, OrderState] = {}
        self.exchange_fills: dict[str, list[FillEvent]] = {}
        self.get_order_calls: list[str] = []
        self.canceled_ids: list[str] = []
        self.spot_pos = Decimal("0")
        self.perp_pos = Decimal("0")
        self._seq = 0

        # Behavior queues/hooks
        self.maker_place_behavior: list[str] = []  # "accept_timeout" | "post_only_reject" | "normal"
        self.taker_place_behavior: list[str] = []  # "accept_timeout" | "rate_limit" | "ioc_partial_cancel" | "no_auto_fill" | "normal"
        self.not_found_remaining: dict[str, int] = {}
        self.defer_cancel_completion: set[str] = set()
        self.ws: Any = None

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
        return self._meta_cache[(symbol, inst_type)]

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("5000"),
            margin_ratio=Decimal("5.0"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        return self.perp_pos if inst_type == InstrumentType.PERP else self.spot_pos

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        return self.books[symbol]

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=Decimal("0.0001"),
            predicted_rate=Decimal("0.0001"),
            next_funding_ts_ms=1700000000000,
        )

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=Decimal("0.000005"),
            max_borrowable=Decimal("100"),
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed_requests.append(req)
        self._seq += 1
        ex_id = f"ex_{self._seq}"

        if req.tag == "arbunwind":
            self.spot_pos += req.qty_base if req.side == OrderSide.BUY else -req.qty_base
            st = OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=req.venue,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=req.order_type,
                price=Decimal("60000"),
                qty_base=req.qty_base,
                filled_qty_base=req.qty_base,
                avg_fill_price=Decimal("60000"),
                status=OrderStatus.FILLED,
            )
            self.exchange_orders[req.client_order_id] = st
            return st

        if req.tag == "arbmaker":
            mode = self.maker_place_behavior.pop(0) if self.maker_place_behavior else "normal"
            if mode == "post_only_reject":
                raise PostOnlyRejectedError("PostOnly rejected", code="51019")
            st = OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=req.venue,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=req.order_type,
                price=req.price,
                qty_base=req.qty_base,
                status=OrderStatus.OPEN,
            )
            self.exchange_orders[req.client_order_id] = st
            if mode == "accept_timeout":
                # Exchange accepted order (and filled it), but HTTP timed out!
                self._fill_on_exchange_only(st, req.qty_base, Decimal("60000"), LegType.SPOT, LegRole.MAKER)
                raise NetworkTransientError("Simulated place_order timeout", outcome_unknown=True)
            return st

        # Taker
        mode = self.taker_place_behavior.pop(0) if self.taker_place_behavior else "normal"
        if mode == "rate_limit":
            raise RateLimitError("Too many requests", code="50011")

        st = OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=ex_id,
            venue=req.venue,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            qty_base=req.qty_base,
            status=OrderStatus.OPEN,
        )
        self.exchange_orders[req.client_order_id] = st

        if mode == "accept_timeout":
            self._fill_on_exchange_only(st, req.qty_base, Decimal("60010"), LegType.PERP, LegRole.TAKER)
            raise NetworkTransientError("Simulated taker timeout", outcome_unknown=True)

        if mode == "ioc_partial_cancel":
            part = (req.qty_base / Decimal("2")).quantize(Decimal("0.01"))
            if part <= Decimal("0"):
                part = Decimal("0.01")
            filled_st = self._fill_on_exchange_only(
                st, part, Decimal("60010"), LegType.PERP, LegRole.TAKER, final_status=OrderStatus.CANCELED
            )
            return filled_st

        if mode == "no_auto_fill":
            return st

        # Normal: immediate async WS fill
        async def _emit() -> None:
            await asyncio.sleep(0.005)
            await self.emit_ws_fill(
                req.client_order_id, req.qty_base, Decimal("60010"), LegType.PERP, LegRole.TAKER
            )

        asyncio.create_task(_emit())
        return st

    def _fill_on_exchange_only(
        self,
        st: OrderState,
        fill_qty: Decimal,
        fill_px: Decimal,
        leg_type: LegType,
        leg_role: LegRole,
        *,
        final_status: OrderStatus | None = None,
    ) -> OrderState:
        self._seq += 1
        fill = FillEvent(
            fill_id=f"ex_trd_{self._seq}",
            client_order_id=st.client_order_id,
            exchange_order_id=st.exchange_order_id,
            venue=st.venue,
            symbol=st.symbol,
            inst_type=st.inst_type,
            leg_type=leg_type,
            leg_role=leg_role,
            side=st.side,
            fill_price=fill_px,
            fill_qty_base=fill_qty,
            fee=Decimal("0"),
            fee_ccy="USDT",
            is_maker=(leg_role == LegRole.MAKER),
            ts_ms=now_ms(),
        )
        self.exchange_fills.setdefault(st.client_order_id, []).append(fill)
        signed = fill_qty if st.side == OrderSide.BUY else -fill_qty
        if st.inst_type == InstrumentType.PERP:
            self.perp_pos += signed
        else:
            self.spot_pos += signed
        new_filled = st.filled_qty_base + fill_qty
        new_status = final_status or (
            OrderStatus.FILLED if new_filled >= st.qty_base else OrderStatus.PARTIALLY_FILLED
        )
        updated = OrderState(
            client_order_id=st.client_order_id,
            exchange_order_id=st.exchange_order_id,
            venue=st.venue,
            symbol=st.symbol,
            inst_type=st.inst_type,
            side=st.side,
            order_type=st.order_type,
            price=st.price,
            qty_base=st.qty_base,
            filled_qty_base=new_filled,
            avg_fill_price=fill_px,
            status=new_status,
            created_ts_ms=st.created_ts_ms,
            updated_ts_ms=now_ms(),
        )
        self.exchange_orders[st.client_order_id] = updated
        return updated

    async def emit_ws_fill(
        self,
        cid: str,
        fill_qty: Decimal,
        fill_px: Decimal,
        leg_type: LegType,
        leg_role: LegRole,
        *,
        final_status: OrderStatus | None = None,
    ) -> None:
        st = self.exchange_orders[cid]
        updated = self._fill_on_exchange_only(
            st, fill_qty, fill_px, leg_type, leg_role, final_status=final_status
        )
        fill = self.exchange_fills[cid][-1]
        await self.event_bus.publish(fill)
        await self.event_bus.publish(updated)

    async def emit_ws_cancel(self, cid: str) -> None:
        st = self.exchange_orders[cid]
        canceled = OrderState(
            client_order_id=st.client_order_id,
            exchange_order_id=st.exchange_order_id,
            venue=st.venue,
            symbol=st.symbol,
            inst_type=st.inst_type,
            side=st.side,
            order_type=st.order_type,
            price=st.price,
            qty_base=st.qty_base,
            filled_qty_base=st.filled_qty_base,
            avg_fill_price=st.avg_fill_price,
            status=OrderStatus.CANCELED,
            created_ts_ms=st.created_ts_ms,
            updated_ts_ms=st.updated_ts_ms + 1,
        )
        self.exchange_orders[cid] = canceled
        await self.event_bus.publish(canceled)

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        assert req.client_order_id is not None
        return self.exchange_orders[req.client_order_id]

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        cid = client_order_id or ""
        if cid in self.exchange_orders:
            st = self.exchange_orders[cid]
            if not st.status.is_terminal:
                self.canceled_ids.append(cid)
                if cid in self.defer_cancel_completion:
                    return True
                self.exchange_orders[cid] = OrderState(
                    client_order_id=st.client_order_id,
                    exchange_order_id=st.exchange_order_id,
                    venue=st.venue,
                    symbol=st.symbol,
                    inst_type=st.inst_type,
                    side=st.side,
                    order_type=st.order_type,
                    price=st.price,
                    qty_base=st.qty_base,
                    filled_qty_base=st.filled_qty_base,
                    avg_fill_price=st.avg_fill_price,
                    status=OrderStatus.CANCELED,
                )
                return True
            raise OrderNotFoundError("Already terminal", code="51401")
        raise OrderNotFoundError("Order does not exist", code="51400")

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        raise AssertionError("Engine/Unwinder must not call cancel_all_orders!")

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        cid = client_order_id or ""
        self.get_order_calls.append(cid)
        rem_nf = self.not_found_remaining.get(cid, 0)
        if rem_nf > 0:
            self.not_found_remaining[cid] = rem_nf - 1
            raise OrderNotFoundError("Temporarily not found", code="51603")
        if cid not in self.exchange_orders:
            raise OrderNotFoundError("Not found", code="51603")
        return self.exchange_orders[cid]

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType) -> list[OrderState]:
        return [o for o in self.exchange_orders.values() if o.symbol == symbol and not o.status.is_terminal]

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
        if client_order_id and self.not_found_remaining.get(client_order_id, 0) > 0:
            return []
        return list(self.exchange_fills.get(client_order_id or "", []))

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None


# ============================================================================
# [P0-2] Order response loss -> no duplicate placement + restart recovery
# ============================================================================


def test_p0_2_maker_and_taker_accept_timeout_first_not_found_then_confirmed(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    # 1. Maker accepts+fills then times out; first get_order says 404, second probe finds FILLED;
    #    then Taker accepts+fills then times out; first get_order says 404, second probe finds FILLED.
    db_path = tmp_path / "p0_2_both.sqlite3"
    cfg = _cfg(task_id="p02-both", target_base_qty="0.02", db_path=str(db_path))
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta)
    gw.maker_place_behavior = ["accept_timeout"]
    gw.taker_place_behavior = ["accept_timeout"]

    orig_place = gw.place_order

    async def _place_with_delayed_visibility(req: OrderRequest) -> OrderState:
        # First 2 get_order calls (immediate check + 1st recovery check) return OrderNotFoundError, 3rd returns FILLED!
        gw.not_found_remaining[req.client_order_id] = 2
        return await orig_place(req)

    gw.place_order = _place_with_delayed_visibility  # type: ignore[method-assign]

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            state_store=store,
            tick_interval_sec=0.015,
            risk_recovery_backoff_sec=0.02,
            max_risk_recovery_attempts=5,
            max_unknown_order_verify_attempts=6,
        )
        await asyncio.wait_for(eng.start(), timeout=5.0)
        assert eng.fsm.state == TaskState.COMPLETED
        assert [r.tag for r in gw.placed_requests] == ["arbmaker", "arbtaker"]
        assert gw.spot_pos == Decimal("0.02")
        assert gw.perp_pos == Decimal("-0.02")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")

        # Verify SQLite persisted original orders with cleared submission_unknown and audit records
        orders = await store.load_task_orders("p02-both")
        assert len(orders) == 2
        assert all(not r.submission_unknown and r.order.status == OrderStatus.FILLED for r in orders)
        await store.close()

    asyncio.run(_run())


def test_p0_2_partial_fill_cancel_definite_retry_and_restart_after_response_loss(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    # Part A: Definite rejections are retryable (Maker PostOnlyRejected -> new quote; Taker RateLimitError -> retries with new clOrdId)
    # Part B: Taker IOC partial fill + cancel -> hedges only confirmed remaining qty
    db_a = tmp_path / "p0_2_a.sqlite3"
    cfg_a = _cfg(
        task_id="p02-retry-partial",
        target_base_qty="0.02",
        hedge_threshold_usdt="1000",
        taker_mode=TakerOrderMode.AGGRESSIVE_IOC,
        db_path=str(db_a),
    )
    bus_a = AsyncEventBus()
    gw_a = _SafetyMockGateway(cfg_a.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus_a, okx_btc_spot_meta, okx_btc_perp_meta)
    gw_a.maker_place_behavior = ["post_only_reject", "normal"]
    gw_a.taker_place_behavior = ["rate_limit", "ioc_partial_cancel", "normal"]

    async def _run_a() -> None:
        store = SqliteStateStore(db_a)
        eng = ArbitrageExecutionEngine(cfg_a, gw_a, bus_a, state_store=store, tick_interval_sec=0.015)

        async def _drive() -> None:
            for _ in range(50):
                if eng.fsm.state == TaskState.RUNNING and any(
                    not o.status.is_terminal and o.order_type == OrderType.POST_ONLY
                    for o in gw_a.exchange_orders.values()
                ):
                    break
                await asyncio.sleep(0.01)
            mkr_cid = next(
                o.client_order_id
                for o in gw_a.exchange_orders.values()
                if o.order_type == OrderType.POST_ONLY and not o.status.is_terminal
            )
            # Partial fill 0.01 then cancel remainder; engine should quote only remaining 0.01!
            await gw_a.emit_ws_fill(mkr_cid, Decimal("0.01"), Decimal("60000"), LegType.SPOT, LegRole.MAKER)
            await gw_a.emit_ws_cancel(mkr_cid)
            for _ in range(50):
                open_mkrs = [
                    o
                    for o in gw_a.exchange_orders.values()
                    if o.order_type == OrderType.POST_ONLY and not o.status.is_terminal
                ]
                if open_mkrs:
                    await gw_a.emit_ws_fill(
                        open_mkrs[0].client_order_id,
                        open_mkrs[0].qty_base,
                        Decimal("60000"),
                        LegType.SPOT,
                        LegRole.MAKER,
                    )
                    break
                await asyncio.sleep(0.01)

        await asyncio.wait_for(asyncio.gather(eng.start(), _drive()), timeout=5.0)
        assert eng.fsm.state == TaskState.COMPLETED
        maker_reqs = [r for r in gw_a.placed_requests if r.tag == "arbmaker"]
        assert [r.qty_base for r in maker_reqs] == [Decimal("0.02"), Decimal("0.02"), Decimal("0.01")]
        taker_reqs = [r for r in gw_a.placed_requests if r.tag == "arbtaker"]
        # Attempt 1 rate-limited (0.02), Attempt 2 IOC filled 0.01/0.02 (canceled), Attempt 3 filled remaining 0.01
        assert len(taker_reqs) == 3
        assert taker_reqs[0].client_order_id != taker_reqs[1].client_order_id
        assert taker_reqs[1].qty_base == Decimal("0.02")
        assert taker_reqs[2].qty_base == Decimal("0.01")
        assert gw_a.perp_pos == Decimal("-0.02")
        await store.close()

    asyncio.run(_run_a())

    # Part C: Process restart after response loss (persisted submission_unknown=True)
    db_c = tmp_path / "p0_2_restart.sqlite3"
    cfg_c = _cfg(task_id="p02-restart", target_base_qty="0.02", db_path=str(db_c))

    async def _run_c() -> None:
        store = SqliteStateStore(db_c)
        await store.initialize()
        await store.save_task_baseline(
            "p02-restart",
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
            baseline_spot_base=Decimal("0"),
            baseline_perp_base=Decimal("0"),
            captured_ts_ms=100,
        )
        await store.save_task_state("p02-restart", TaskState.PAUSED_RISK)
        # Maker filled 0.02, Taker sent with clOrdId="hdg_lost_1" whose response was lost (persisted unknown)
        await store.save_fill(
            "p02-restart",
            FillEvent(
                fill_id="m_f1",
                client_order_id="mkr_done_1",
                exchange_order_id="ex_mkr_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.SPOT,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                side=OrderSide.BUY,
                fill_price=Decimal("60000"),
                fill_qty_base=Decimal("0.02"),
                fee=Decimal("0"),
                fee_ccy="USDT",
                is_maker=True,
                ts_ms=200,
            ),
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="p02-restart",
                order=OrderState(
                    client_order_id="hdg_lost_1",
                    exchange_order_id="",
                    venue=VenueId.OKX,
                    symbol="BTC-USDT-SWAP",
                    inst_type=InstrumentType.PERP,
                    side=OrderSide.SELL,
                    order_type=OrderType.MARKET,
                    price=None,
                    qty_base=Decimal("0.02"),
                    status=OrderStatus.PENDING_NEW,
                    created_ts_ms=300,
                    updated_ts_ms=300,
                ),
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                purpose=OrderPurpose.TAKER,
                submission_unknown=True,
            )
        )

        bus = AsyncEventBus()
        gw = _SafetyMockGateway(cfg_c.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta)
        gw.spot_pos = Decimal("0.02")
        gw.perp_pos = Decimal("-0.02")
        # Exchange actually accepted and filled hdg_lost_1 before crash!
        gw.exchange_orders["hdg_lost_1"] = OrderState(
            client_order_id="hdg_lost_1",
            exchange_order_id="ex_hdg_lost_1",
            venue=VenueId.OKX,
            symbol="BTC-USDT-SWAP",
            inst_type=InstrumentType.PERP,
            side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            price=None,
            qty_base=Decimal("0.02"),
            filled_qty_base=Decimal("0.02"),
            avg_fill_price=Decimal("60010"),
            status=OrderStatus.FILLED,
            created_ts_ms=300,
            updated_ts_ms=350,
        )
        gw.exchange_fills["hdg_lost_1"] = [
            FillEvent(
                fill_id="trd_hdg_lost_1",
                client_order_id="hdg_lost_1",
                exchange_order_id="ex_hdg_lost_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                side=OrderSide.SELL,
                fill_price=Decimal("60010"),
                fill_qty_base=Decimal("0.02"),
                fee=Decimal("0"),
                fee_ccy="USDT",
                is_maker=False,
                ts_ms=350,
            )
        ]

        eng = ArbitrageExecutionEngine(cfg_c, gw, bus, state_store=store, tick_interval_sec=0.015)
        await asyncio.wait_for(eng.start(), timeout=5.0)
        assert eng.fsm.state == TaskState.COMPLETED
        assert len(gw.placed_requests) == 0  # Zero duplicate orders placed on restart!
        assert "hdg_lost_1" in gw.get_order_calls
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")
        await store.close()

    asyncio.run(_run_c())


# ============================================================================
# [P0-3] Do not mark COMPLETED before tail order confirmation (single WS coroutine)
# ============================================================================


def test_p0_3_single_private_ws_coroutine_consumes_maker_then_taker_before_completed(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    from test_okx_ws_parser import FakeWebSocket

    db_path = tmp_path / "p0_3_ws.sqlite3"
    cfg = _cfg(
        task_id="p03-single-ws",
        target_base_qty="0.02",
        hedge_threshold_usdt="5000",  # Force final hedge in TAIL_SWEEPING!
        hard_max_unhedged_usdt="6000",
        db_path=str(db_path),
    )
    bus = AsyncEventBus()
    notifier = _RecordingNotifier()
    gw = _SafetyMockGateway(cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta)
    gw.taker_place_behavior = ["no_auto_fill"]

    priv_ws_holder: list[FakeWebSocket] = []

    @asynccontextmanager
    async def fake_connect(url: str, **kwargs: Any) -> AsyncIterator[FakeWebSocket]:
        ws = FakeWebSocket([])
        if "private" in url:
            priv_ws_holder.append(ws)
        yield ws

    ws_mgr = OkxWsManager(
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        connect_fn=fake_connect,
        meta_registry={
            ("BTC-USDT", InstrumentType.SPOT): okx_btc_spot_meta,
            ("BTC-USDT-SWAP", InstrumentType.PERP): okx_btc_perp_meta,
        },
    )
    gw.ws = ws_mgr

    # Intercept _on_fill to verify first frame returns promptly before second frame is read
    fill_callback_returned: list[str] = []

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            state_store=store,
            notifier=notifier,
            tick_interval_sec=0.02,
            tail_sweep_wait_timeout_sec=1.0,
        )
        orig_on_fill = eng._on_fill

        async def _wrapped_on_fill(fill: FillEvent) -> None:
            await orig_on_fill(fill)
            fill_callback_returned.append(fill.fill_id)

        bus.unsubscribe(FillEvent, eng._on_fill)
        bus.subscribe(FillEvent, _wrapped_on_fill)

        await ws_mgr.subscribe_orders(
            [("BTC-USDT", InstrumentType.SPOT), ("BTC-USDT-SWAP", InstrumentType.PERP)]
        )
        priv_ws = priv_ws_holder[0]
        task = asyncio.create_task(eng.start())

        for _ in range(50):
            if eng.fsm.state == TaskState.RUNNING and any(r.tag == "arbmaker" for r in gw.placed_requests):
                break
            await asyncio.sleep(0.01)

        mkr_req = next(r for r in gw.placed_requests if r.tag == "arbmaker")
        # Push frame 1: Final Maker fill via single private WS coroutine!
        priv_ws.push(
            json.dumps(
                {
                    "arg": {"channel": "orders", "instType": "SPOT", "instId": "BTC-USDT"},
                    "data": [
                        {
                            "instType": "SPOT",
                            "instId": "BTC-USDT",
                            "ordId": "ex_mkr_ws_1",
                            "clOrdId": mkr_req.client_order_id,
                            "px": "60000.0",
                            "sz": "0.02",
                            "accFillSz": "0.02",
                            "avgPx": "60000.0",
                            "fillSz": "0.02",
                            "fillPx": "60000.0",
                            "tradeId": "ws_trd_mkr_1",
                            "fillFee": "0",
                            "fillFeeCcy": "USDT",
                            "execType": "M",
                            "side": "buy",
                            "ordType": "post_only",
                            "state": "filled",
                            "fillTime": "1700000001000",
                        }
                    ],
                }
            )
        )

        # Wait until Maker callback returned AND tail sweep Taker order is placed
        for _ in range(60):
            if "ws_trd_mkr_1" in fill_callback_returned and any(
                r.tag == "arbtaker" for r in gw.placed_requests
            ):
                break
            await asyncio.sleep(0.01)

        assert "ws_trd_mkr_1" in fill_callback_returned
        # Before frame 2 arrives: MUST NOT be COMPLETED and MUST NOT send completion alert!
        assert eng.fsm.state == TaskState.TAIL_SWEEPING
        saved = await store.load_task_state(cfg.task.task_id)
        assert saved is not None and saved[0] != TaskState.COMPLETED
        assert not any("Completed" in title for title, _, _ in notifier.alerts)

        # Push frame 2 onto the SAME private WS stream: Taker fill + FILLED terminal state!
        tkr_req = next(r for r in gw.placed_requests if r.tag == "arbtaker")
        priv_ws.push(
            json.dumps(
                {
                    "arg": {"channel": "orders", "instType": "SWAP", "instId": "BTC-USDT-SWAP"},
                    "data": [
                        {
                            "instType": "SWAP",
                            "instId": "BTC-USDT-SWAP",
                            "ordId": "ex_tkr_ws_1",
                            "clOrdId": tkr_req.client_order_id,
                            "px": "",
                            "sz": "2",
                            "accFillSz": "2",
                            "avgPx": "60010.0",
                            "fillSz": "2",
                            "fillPx": "60010.0",
                            "tradeId": "ws_trd_tkr_1",
                            "fillFee": "0",
                            "fillFeeCcy": "USDT",
                            "execType": "T",
                            "side": "sell",
                            "ordType": "market",
                            "state": "filled",
                            "fillTime": "1700000002000",
                        }
                    ],
                }
            )
        )

        await asyncio.wait_for(task, timeout=3.0)
        assert "ws_trd_tkr_1" in fill_callback_returned
        assert eng.fsm.state == TaskState.COMPLETED
        assert any("Completed" in title for title, _, _ in notifier.alerts)
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")
        await ws_mgr.stop()
        await store.close()

    asyncio.run(_run())


def test_p0_3_tail_sweep_timeout_unconfirmed_ioc_partial_and_sub_min_dust(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    # Case 1: Taker terminal state lost AND REST cannot confirm -> enters PAUSED_RISK, NEVER COMPLETED
    db1 = tmp_path / "p0_3_lost.sqlite3"
    cfg1 = _cfg(
        task_id="p03-lost-terminal",
        target_base_qty="0.02",
        hedge_threshold_usdt="5000",
        hard_max_unhedged_usdt="6000",
        db_path=str(db1),
    )
    bus1 = AsyncEventBus()
    notif1 = _RecordingNotifier()
    gw1 = _SafetyMockGateway(cfg1.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus1, okx_btc_spot_meta, okx_btc_perp_meta)
    gw1.taker_place_behavior = ["no_auto_fill"]

    async def _run_lost() -> None:
        store = SqliteStateStore(db1)
        eng = ArbitrageExecutionEngine(
            cfg1,
            gw1,
            bus1,
            state_store=store,
            notifier=notif1,
            tick_interval_sec=0.015,
            tail_sweep_wait_timeout_sec=0.08,
            in_flight_stale_sec=0.04,
            risk_recovery_backoff_sec=0.05,
        )
        task = asyncio.create_task(eng.start())
        for _ in range(50):
            if eng.fsm.state == TaskState.RUNNING and gw1.exchange_orders:
                break
            await asyncio.sleep(0.01)
        mkr_cid = next(iter(gw1.exchange_orders))
        await gw1.emit_ws_fill(mkr_cid, Decimal("0.02"), Decimal("60000"), LegType.SPOT, LegRole.MAKER)

        deadline = time.monotonic() + 2.0
        while eng.fsm.state != TaskState.PAUSED_RISK and time.monotonic() < deadline:
            await asyncio.sleep(0.02)

        assert eng.fsm.state == TaskState.PAUSED_RISK
        saved = await store.load_task_state(cfg1.task.task_id)
        assert saved is not None and saved[0] != TaskState.COMPLETED
        assert not any("Completed" in title for title, _, _ in notif1.alerts)
        await eng.stop_gracefully("test_end")
        await asyncio.wait_for(task, timeout=2.0)
        await store.close()

    asyncio.run(_run_lost())

    # Case 2: IOC partial fill + cancel in tail sweep hedges remainder, then sub-min dust (0.004 BTC < 0.01) completes
    db2 = tmp_path / "p0_3_ioc_dust.sqlite3"
    cfg2 = _cfg(
        task_id="p03-ioc-dust",
        target_base_qty="0.024",
        hedge_threshold_usdt="5000",
        hard_max_unhedged_usdt="6000",
        taker_mode=TakerOrderMode.AGGRESSIVE_IOC,
        db_path=str(db2),
    )
    bus2 = AsyncEventBus()
    gw2 = _SafetyMockGateway(cfg2.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus2, okx_btc_spot_meta, okx_btc_perp_meta)
    gw2.taker_place_behavior = ["ioc_partial_cancel", "normal"]

    async def _run_ioc_dust() -> None:
        store = SqliteStateStore(db2)
        eng = ArbitrageExecutionEngine(cfg2, gw2, bus2, state_store=store, tick_interval_sec=0.015)
        task = asyncio.create_task(eng.start())
        for _ in range(50):
            if eng.fsm.state == TaskState.RUNNING and gw2.exchange_orders:
                break
            await asyncio.sleep(0.01)
        mkr_cid = next(iter(gw2.exchange_orders))
        await gw2.emit_ws_fill(mkr_cid, Decimal("0.024"), Decimal("60000"), LegType.SPOT, LegRole.MAKER)
        await asyncio.wait_for(task, timeout=3.0)
        assert eng.fsm.state == TaskState.COMPLETED
        # 0.024 -> IOC #1 fills 0.01/0.02 -> IOC #2 fills 0.01 -> remaining 0.004 < 0.01 min_size!
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0.004")
        assert eng.accumulator.in_flight_hedge_qty_base == Decimal("0")
        await store.close()

    asyncio.run(_run_ioc_dust())


# ============================================================================
# [P0-4] In-flight orders cannot mask real exposure or cause double-reverse unwind
# ============================================================================


@pytest.mark.parametrize("late_outcome", ["full_fill", "partial_then_cancel", "full_cancel"])
def test_p0_4_confirmed_hard_cap_triggers_stops_maker_queries_taker_and_safe_unwinds(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
    late_outcome: str,
) -> None:
    db_path = tmp_path / f"p0_4_{late_outcome}.sqlite3"
    cfg = _cfg(
        task_id=f"p04-{late_outcome}",
        target_base_qty="0.10",
        hedge_threshold_usdt="1000",
        hard_max_unhedged_usdt="2500",
        single_slice_usdt="2000",
        db_path=str(db_path),
    )
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta)
    # Taker #1 (0.02 BTC) stays open with lost terminal state (no_auto_fill)
    gw.taker_place_behavior = ["no_auto_fill"]

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            state_store=store,
            tick_interval_sec=0.015,
            in_flight_stale_sec=0.5,
            emergency_wait_timeout_sec=1.0,
        )
        task = asyncio.create_task(eng.start())

        for _ in range(50):
            if eng.fsm.state == TaskState.RUNNING and gw.exchange_orders:
                break
            await asyncio.sleep(0.01)

        mkr_cid = next(iter(gw.exchange_orders))
        # Maker fill #1: +0.02 BTC -> triggers Taker #1 (0.02 BTC, stays OPEN/no terminal)
        await gw.emit_ws_fill(mkr_cid, Decimal("0.02"), Decimal("60000"), LegType.SPOT, LegRole.MAKER)
        for _ in range(40):
            if any(r.tag == "arbtaker" for r in gw.placed_requests):
                break
            await asyncio.sleep(0.01)
        tkr_cid = next(r.client_order_id for r in gw.placed_requests if r.tag == "arbtaker")
        assert eng.accumulator.in_flight_hedge_qty_base == Decimal("0.02")

        # Verify PositionReconciler does NOT skip stale in-flight orders!
        stale_report = await eng.reconciler.reconcile_once(now_ts_ms=eng._clock_ms() + 10_000)
        assert not stale_report.skipped_in_flight

        # Maker fill #2: complete slice 1 (0.03333 BTC, ~$2000 < $2500) so slice 2 rests open
        rem_slice1 = gw.exchange_orders[mkr_cid].remaining_qty_base
        await gw.emit_ws_fill(mkr_cid, rem_slice1, Decimal("60000"), LegType.SPOT, LegRole.MAKER)
        mkr2_cid = ""
        deadline_m2 = time.monotonic() + 2.0
        while time.monotonic() < deadline_m2:
            open_mkrs = [
                o
                for o in gw.exchange_orders.values()
                if o.order_type == OrderType.POST_ONLY and not o.status.is_terminal
            ]
            if open_mkrs:
                mkr2_cid = open_mkrs[0].client_order_id
                break
            await asyncio.sleep(0.02)
        assert mkr2_cid

        # Maker fill #3 on slice 2: total confirmed = +0.05 ($3000 > $2500 hard max!) while mkr2_cid remains open
        fill_needed = Decimal("0.05") - eng.accumulator.confirmed_net_exposure_base
        await gw.emit_ws_fill(mkr2_cid, fill_needed, Decimal("60000"), LegType.SPOT, LegRole.MAKER)

        deadline_emg = time.monotonic() + 2.0
        while eng.fsm.state != TaskState.EMERGENCY_UNWIND and time.monotonic() < deadline_emg:
            await asyncio.sleep(0.02)

        assert eng.fsm.state == TaskState.EMERGENCY_UNWIND
        assert tkr_cid in gw.get_order_calls  # Original Taker was actively queried!
        # No new Maker orders placed after emergency; open Maker slice 2 was canceled
        assert mkr2_cid in gw.canceled_ids
        assert len([r for r in gw.placed_requests if r.tag == "arbmaker"]) == 2

        # Wait briefly so initial safe unwind (0.05 - 0.02 = 0.03 SELL) executes while Taker is still open
        for _ in range(40):
            if any(r.tag == "arbunwind" for r in gw.placed_requests):
                break
            await asyncio.sleep(0.01)

        # Now deliver late Taker WS outcome!
        if late_outcome == "full_fill":
            await gw.emit_ws_fill(tkr_cid, Decimal("0.02"), Decimal("60010"), LegType.PERP, LegRole.TAKER)
        elif late_outcome == "partial_then_cancel":
            await gw.emit_ws_fill(
                tkr_cid,
                Decimal("0.01"),
                Decimal("60010"),
                LegType.PERP,
                LegRole.TAKER,
                final_status=OrderStatus.CANCELED,
            )
        else:
            await gw.emit_ws_cancel(tkr_cid)

        await asyncio.wait_for(task, timeout=3.0)
        assert eng.fsm.state == TaskState.HALTED

        unwind_qty = sum((r.qty_base for r in gw.placed_requests if r.tag == "arbunwind"), Decimal("0"))
        if late_outcome == "full_fill":
            assert unwind_qty == Decimal("0.03")
        elif late_outcome == "partial_then_cancel":
            assert unwind_qty == Decimal("0.04")
        else:
            assert unwind_qty == Decimal("0.05")

        # Net cross-leg position on exchange is completely neutral (zero reversed position)!
        assert gw.spot_pos + gw.perp_pos == Decimal("0")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")
        await store.close()

    asyncio.run(_run())


def test_cancel_ack_retains_tracking_and_remaining_qty_through_basis_recovery_late_partial_fill_and_final_cancel(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Scenario:
      cancel ACK received (exchange order still OPEN/PARTIALLY_FILLED pending final WS/REST terminal)
      -> basis recovers -> late partial fill (0.01) arrives -> final CANCELED arrives.
    Verify:
      1. Before final terminal confirmation, NO second Maker order is placed.
      2. Order tracking (`CANCELING`), remaining_qty_base, and SQLite record stay alive until CANCELED.
      3. Late partial fill is booked and hedged strictly ONCE, and Maker #2 only quotes remaining 0.01 after CANCELED.
    """
    db_path = tmp_path / "cancel_ack_race.sqlite3"
    cfg = _cfg(
        task_id="cancel-ack-race-1",
        target_base_qty="0.02",
        hedge_threshold_usdt="500",
        single_slice_usdt="2500",
        db_path=str(db_path),
    )
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        okx_btc_spot_meta,
        okx_btc_perp_meta,
    )

    orig_place = gw.place_order

    async def _place_defer_cancel(req: OrderRequest) -> OrderState:
        if req.tag == "arbmaker" and not gw.defer_cancel_completion:
            gw.defer_cancel_completion.add(req.client_order_id)
        return await orig_place(req)

    gw.place_order = _place_defer_cancel  # type: ignore[method-assign]

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store, tick_interval_sec=0.015)
        engine_task = asyncio.create_task(eng.start())

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng._active_maker_order is not None and eng._active_maker_order.status == OrderStatus.OPEN:
                break
            await asyncio.sleep(0.02)
        assert eng._active_maker_order is not None
        mkr1_cid = eng._active_maker_order.client_order_id

        # 1. Deteriorate basis -> PAUSED_BASIS & cancel ACK received, while exchange order remains non-terminal
        await bus.publish(_book("BTC-USDT-SWAP", "59900.0", "59902.0"))
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng.fsm.state == TaskState.PAUSED_BASIS and mkr1_cid in gw.canceled_ids:
                break
            await asyncio.sleep(0.02)
        assert eng.fsm.state == TaskState.PAUSED_BASIS
        assert mkr1_cid in gw.canceled_ids
        assert eng._owned_orders[mkr1_cid].order.status == OrderStatus.CANCELING
        assert eng._owned_orders[mkr1_cid].order.remaining_qty_base == Decimal("0.02")
        assert eng._reserved_maker_remaining_base() == Decimal("0.02")
        assert not eng.reconciler.is_order_settled(mkr1_cid)

        # 2. Basis recovers before terminal cancel confirmation -> multiple ticks run, NO second Maker placed!
        await bus.publish(_book("BTC-USDT-SWAP", "60010.0", "60012.0"))
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng.fsm.state == TaskState.RUNNING:
                break
            await asyncio.sleep(0.02)
        assert eng.fsm.state == TaskState.RUNNING
        await asyncio.sleep(0.08)
        assert [r.client_order_id for r in gw.placed_requests if r.tag == "arbmaker"] == [mkr1_cid]
        assert eng._owned_orders[mkr1_cid].order.status == OrderStatus.CANCELING

        # 3. Late partial fill (0.01) arrives before final cancel -> booked & hedged ONCE, still NO Maker #2!
        await gw.emit_ws_fill(
            mkr1_cid,
            Decimal("0.01"),
            Decimal("60000"),
            LegType.SPOT,
            LegRole.MAKER,
            final_status=OrderStatus.PARTIALLY_FILLED,
        )
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if (
                eng.accumulator.gross_maker_filled_base == Decimal("0.01")
                and eng.accumulator.confirmed_net_exposure_base == Decimal("0")
            ):
                break
            await asyncio.sleep(0.02)
        await asyncio.sleep(0.08)

        assert [r.client_order_id for r in gw.placed_requests if r.tag == "arbmaker"] == [mkr1_cid]
        assert [r.qty_base for r in gw.placed_requests if r.tag == "arbtaker"] == [Decimal("0.01")]
        assert eng.accumulator.gross_maker_filled_base == Decimal("0.01")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")
        assert eng._owned_orders[mkr1_cid].order.status == OrderStatus.CANCELING
        assert eng._owned_orders[mkr1_cid].order.remaining_qty_base == Decimal("0.01")
        assert eng._reserved_maker_remaining_base() == Decimal("0.01")

        # 4. Exchange emits final CANCELED -> NOW Maker #2 is placed for strictly remaining 0.01 -> COMPLETED
        await gw.emit_ws_cancel(mkr1_cid)
        deadline = time.monotonic() + 3.0
        mkr2_cid = ""
        while time.monotonic() < deadline:
            mkrs = [r for r in gw.placed_requests if r.tag == "arbmaker"]
            if len(mkrs) == 2 and eng._active_maker_order is not None and eng._active_maker_order.client_order_id == mkrs[1].client_order_id:
                mkr2_cid = mkrs[1].client_order_id
                break
            await asyncio.sleep(0.02)
        assert mkr2_cid
        assert gw.placed_requests[-1].qty_base == Decimal("0.01") or any(
            r.client_order_id == mkr2_cid and r.qty_base == Decimal("0.01") for r in gw.placed_requests
        )

        await gw.emit_ws_fill(
            mkr2_cid,
            Decimal("0.01"),
            Decimal("60000"),
            LegType.SPOT,
            LegRole.MAKER,
        )
        await asyncio.wait_for(engine_task, timeout=4.0)

        assert eng.fsm.state == TaskState.COMPLETED
        assert len([r for r in gw.placed_requests if r.tag == "arbmaker"]) == 2
        assert [r.qty_base for r in gw.placed_requests if r.tag == "arbtaker"] == [
            Decimal("0.01"),
            Decimal("0.01"),
        ]
        assert gw.spot_pos == Decimal("0.02")
        assert gw.perp_pos == Decimal("-0.02")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")
        assert eng.accumulator.gross_maker_filled_base == Decimal("0.02")

        fresh = ArbitrageExecutionEngine(cfg, gw, AsyncEventBus(), state_store=store).accumulator
        await store.replay_into_accumulator("cancel-ack-race-1", fresh)
        assert fresh.gross_maker_filled_base == Decimal("0.02")
        assert fresh.confirmed_net_exposure_base == Decimal("0")
        await store.close()

    asyncio.run(_run())


def test_p0_2_emergency_unwind_waits_for_canceling_maker_unwinds_late_partial_fill_before_halt(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Scenario (P0-2 regression):
      Maker #1 placed -> emergency halt triggered (margin breach) -> cancel ACK returned while
      Maker #1 stays OPEN on exchange -> late partial fill (0.01) arrives -> final CANCELED arrives.
    Verify:
      1. Engine stays in EMERGENCY_UNWIND while Maker #1 is CANCELING / non-terminal on exchange.
      2. Late partial fill during EMERGENCY_UNWIND is flattened via reverse unwind market order.
      3. Only after final CANCELED confirms Maker terminal state does engine transition to HALTED.
    """
    db_path = tmp_path / "p0_2_emg_maker_wait.sqlite3"
    base_cfg = _cfg(task_id="p02-emg-maker-wait", target_base_qty="0.02", db_path=str(db_path))
    cfg = base_cfg.model_copy(
        update={"system": base_cfg.system.model_copy(update={"reconcile_interval_sec": 0.02})}
    )
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        okx_btc_spot_meta,
        okx_btc_perp_meta,
    )

    orig_place = gw.place_order
    breach_health = False

    async def _place_defer(req: OrderRequest) -> OrderState:
        if req.tag == "arbmaker":
            gw.defer_cancel_completion.add(req.client_order_id)
        return await orig_place(req)

    async def _health() -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("5000"),
            margin_ratio=Decimal("1.10") if breach_health else Decimal("5.0"),
        )

    gw.place_order = _place_defer  # type: ignore[method-assign]
    gw.get_account_health = _health  # type: ignore[method-assign]

    async def _run() -> None:
        nonlocal breach_health
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            state_store=store,
            tick_interval_sec=0.015,
            emergency_wait_timeout_sec=1.5,
        )
        task = asyncio.create_task(eng.start())

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng._active_maker_order is not None and eng._active_maker_order.status == OrderStatus.OPEN:
                break
            await asyncio.sleep(0.02)
        assert eng._active_maker_order is not None
        mkr1_cid = eng._active_maker_order.client_order_id

        # Trigger EMERGENCY_UNWIND via periodic margin check
        breach_health = True
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng.fsm.state == TaskState.EMERGENCY_UNWIND:
                break
            await asyncio.sleep(0.02)
        assert eng.fsm.state == TaskState.EMERGENCY_UNWIND
        assert mkr1_cid in gw.canceled_ids
        assert gw.exchange_orders[mkr1_cid].status == OrderStatus.OPEN

        # Wait multiple ticks: must remain in EMERGENCY_UNWIND while Maker #1 is still CANCELING/OPEN
        await asyncio.sleep(0.08)
        assert eng.fsm.state == TaskState.EMERGENCY_UNWIND
        assert eng._owned_orders[mkr1_cid].order.status == OrderStatus.CANCELING

        # Deliver late partial fill (0.01 BTC) while Maker still non-terminal on exchange
        await gw.emit_ws_fill(
            mkr1_cid,
            Decimal("0.01"),
            Decimal("60000"),
            LegType.SPOT,
            LegRole.MAKER,
            final_status=OrderStatus.PARTIALLY_FILLED,
        )
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if (
                any(r.tag == "arbunwind" for r in gw.placed_requests)
                and eng.accumulator.confirmed_net_exposure_base == Decimal("0")
            ):
                break
            await asyncio.sleep(0.02)
        assert [r.qty_base for r in gw.placed_requests if r.tag == "arbunwind"] == [Decimal("0.01")]
        assert gw.spot_pos == Decimal("0")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")
        # Still waiting in EMERGENCY_UNWIND because Maker #1 is not terminal yet
        assert eng.fsm.state == TaskState.EMERGENCY_UNWIND

        # Now deliver final CANCELED -> engine completes emergency unwind and enters HALTED
        await gw.emit_ws_cancel(mkr1_cid)
        await asyncio.wait_for(task, timeout=3.0)
        assert eng.fsm.state == TaskState.HALTED
        assert gw.spot_pos == Decimal("0")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")
        orders = {r.order.client_order_id: r for r in await store.load_task_orders(cfg.task.task_id)}
        assert orders[mkr1_cid].order.status == OrderStatus.CANCELED
        await store.close()

    asyncio.run(_run())


def test_p0_2_emergency_halt_timeout_persists_and_alerts_unconfirmed_maker_remaining_and_recovery(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    When verification timeout expires while a Maker order remains CANCELING / unconfirmed terminal,
    HALTED metadata, persisted order row, and CRITICAL alert must all report the Maker ID,
    remaining quantity, and recovery entry.
    """
    db_path = tmp_path / "p0_2_emg_maker_timeout.sqlite3"
    base_cfg = _cfg(task_id="p02-emg-maker-timeout", target_base_qty="0.02", db_path=str(db_path))
    cfg = base_cfg.model_copy(
        update={"system": base_cfg.system.model_copy(update={"reconcile_interval_sec": 0.02})}
    )
    bus = AsyncEventBus()
    notifier = _RecordingNotifier()
    gw = _SafetyMockGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        okx_btc_spot_meta,
        okx_btc_perp_meta,
    )

    orig_place = gw.place_order
    breach_health = False

    async def _place_defer(req: OrderRequest) -> OrderState:
        if req.tag == "arbmaker":
            gw.defer_cancel_completion.add(req.client_order_id)
        return await orig_place(req)

    async def _health() -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("5000"),
            margin_ratio=Decimal("1.10") if breach_health else Decimal("5.0"),
        )

    gw.place_order = _place_defer  # type: ignore[method-assign]
    gw.get_account_health = _health  # type: ignore[method-assign]

    async def _run() -> None:
        nonlocal breach_health
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            notifier=notifier,
            state_store=store,
            tick_interval_sec=0.015,
            emergency_wait_timeout_sec=0.12,
        )
        task = asyncio.create_task(eng.start())

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng._active_maker_order is not None and eng._active_maker_order.status == OrderStatus.OPEN:
                break
            await asyncio.sleep(0.02)
        assert eng._active_maker_order is not None
        mkr1_cid = eng._active_maker_order.client_order_id

        breach_health = True
        await asyncio.wait_for(task, timeout=3.0)
        assert eng.fsm.state == TaskState.HALTED

        # 1. Verify persisted task metadata lists unconfirmed Maker ID, remaining qty, and recovery entry
        task_state = await store.load_task_state(cfg.task.task_id)
        assert task_state is not None
        state, meta_raw = task_state
        assert state == TaskState.HALTED
        meta = json.loads(meta_raw)
        assert meta["halt_reason"] == "margin_ratio 1.10 < min_margin_ratio 1.50"
        assert meta["halt_reason"] != "emergency_unwind"
        assert meta["recovery_entry"]
        assert "funding_arb.cli run" in meta["recovery_entry"]
        assert cfg.task.task_id in meta["recovery_entry"]
        assert str(db_path) in meta["recovery_entry"]
        unconfirmed_makers = meta["unconfirmed_makers"]
        assert len(unconfirmed_makers) == 1
        assert unconfirmed_makers[0]["client_order_id"] == mkr1_cid
        assert unconfirmed_makers[0]["exchange_order_id"] == "ex_1"
        assert unconfirmed_makers[0]["remaining_qty_base"] == "0.02"
        assert unconfirmed_makers[0]["status"] == "canceling"

        # 2. Verify persisted order record still retains CANCELING & full remaining qty
        orders = {r.order.client_order_id: r for r in await store.load_task_orders(cfg.task.task_id)}
        assert orders[mkr1_cid].order.status == OrderStatus.CANCELING
        assert orders[mkr1_cid].order.remaining_qty_base == Decimal("0.02")

        # 3. Verify CRITICAL EMERGENCY HALT alert includes halt_reason, Maker ID, remaining qty, and recovery entry
        crit_alerts = [
            msg
            for title, msg, sev in notifier.alerts
            if title == "EMERGENCY HALT" and sev == AlertSeverity.CRITICAL
        ]
        assert len(crit_alerts) == 1
        alert_msg = crit_alerts[0]
        assert "margin_ratio 1.10 < min_margin_ratio 1.50" in alert_msg
        assert mkr1_cid in alert_msg
        assert "remaining=0.02" in alert_msg
        assert "funding_arb.cli run" in alert_msg
        assert str(db_path) in alert_msg
        await store.close()

    asyncio.run(_run())


def test_emergency_halt_recovery_with_low_margin_queries_original_maker_handles_late_fill_and_cancel_without_new_maker(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Scenario:
      Run 1: 0.02 BTC Maker cancel times out -> exchange keeps OPEN, SQLite has CANCELING + HALTED.
      Run 2: Account margin ratio remains 1.10 (< 1.50) and user runs recovery (`eng2.start()`).
             Late partial fill (0.01) arrives -> final CANCELED arrives.
    Verify:
      1. Low margin does NOT block old-order recovery; engine queries original Maker clOrdId.
      2. Zero new Maker orders placed (`RUNNING` is never entered).
      3. Late partial fill is unwound cleanly, final CANCELED is tracked, and SQLite matches exchange.
      4. Persisted `halt_reason` preserves the original cause across polling ticks.
    """
    db_path = tmp_path / "emg_halt_low_margin_recovery.sqlite3"
    base_cfg = _cfg(task_id="emg-low-margin-rec", target_base_qty="0.02", db_path=str(db_path))
    cfg = base_cfg.model_copy(
        update={"system": base_cfg.system.model_copy(update={"reconcile_interval_sec": 0.02})}
    )
    bus1 = AsyncEventBus()
    notifier1 = _RecordingNotifier()
    gw = _SafetyMockGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus1,
        okx_btc_spot_meta,
        okx_btc_perp_meta,
    )

    orig_place = gw.place_order
    breach_health = False

    async def _place_defer(req: OrderRequest) -> OrderState:
        if req.tag == "arbmaker":
            gw.defer_cancel_completion.add(req.client_order_id)
        return await orig_place(req)

    async def _health() -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("5000"),
            margin_ratio=Decimal("1.10") if breach_health else Decimal("5.0"),
        )

    gw.place_order = _place_defer  # type: ignore[method-assign]
    gw.get_account_health = _health  # type: ignore[method-assign]

    async def _run() -> None:
        nonlocal breach_health
        # --- Run 1: Trigger emergency halt with timeout while Maker stays OPEN ---
        store1 = SqliteStateStore(db_path)
        eng1 = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus1,
            notifier=notifier1,
            state_store=store1,
            tick_interval_sec=0.015,
            emergency_wait_timeout_sec=0.12,
        )
        task1 = asyncio.create_task(eng1.start())

        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng1._active_maker_order is not None and eng1._active_maker_order.status == OrderStatus.OPEN:
                break
            await asyncio.sleep(0.02)
        assert eng1._active_maker_order is not None
        mkr1_cid = eng1._active_maker_order.client_order_id

        breach_health = True
        await asyncio.wait_for(task1, timeout=3.0)
        assert eng1.fsm.state == TaskState.HALTED
        state1 = await store1.load_task_state(cfg.task.task_id)
        assert state1 is not None
        assert json.loads(state1[1])["halt_reason"] == "margin_ratio 1.10 < min_margin_ratio 1.50"
        await store1.close()

        assert gw.exchange_orders[mkr1_cid].status == OrderStatus.OPEN

        # --- Run 2: Resume via standard start() flow while margin_ratio stays 1.10 (< 1.50) ---
        gw.get_order_calls.clear()
        placed_before_recovery = len(gw.placed_requests)
        bus2 = AsyncEventBus()
        gw.event_bus = bus2
        notifier2 = _RecordingNotifier()
        store2 = SqliteStateStore(db_path)
        eng2 = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus2,
            notifier=notifier2,
            state_store=store2,
            tick_interval_sec=0.015,
            emergency_wait_timeout_sec=2.0,
        )
        task2 = asyncio.create_task(eng2.start())

        # Must enter EMERGENCY_UNWIND (never RUNNING), query original Maker clOrdId, and place 0 Makers
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if eng2.fsm.state == TaskState.EMERGENCY_UNWIND and mkr1_cid in gw.get_order_calls:
                break
            await asyncio.sleep(0.02)
        assert eng2.fsm.state == TaskState.EMERGENCY_UNWIND
        assert TaskState.RUNNING not in [t.to_state for t in eng2.fsm.history]
        assert gw.get_order_calls.count(mkr1_cid) >= 1
        assert [
            r for r in gw.placed_requests[placed_before_recovery:] if r.tag == "arbmaker"
        ] == []

        # Inject late partial fill (0.01 BTC) during recovery -> must be unwound cleanly
        await gw.emit_ws_fill(
            mkr1_cid,
            Decimal("0.01"),
            Decimal("60000"),
            LegType.SPOT,
            LegRole.MAKER,
            final_status=OrderStatus.PARTIALLY_FILLED,
        )
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if (
                any(r.tag == "arbunwind" for r in gw.placed_requests[placed_before_recovery:])
                and eng2.accumulator.confirmed_net_exposure_base == Decimal("0")
            ):
                break
            await asyncio.sleep(0.02)
        unwind_reqs = [
            r for r in gw.placed_requests[placed_before_recovery:] if r.tag == "arbunwind"
        ]
        assert [r.qty_base for r in unwind_reqs] == [Decimal("0.01")]
        assert gw.spot_pos == Decimal("0")
        assert eng2.fsm.state == TaskState.EMERGENCY_UNWIND

        # Deliver final CANCELED -> transitions cleanly to HALTED
        await gw.emit_ws_cancel(mkr1_cid)
        await asyncio.wait_for(task2, timeout=3.0)
        assert eng2.fsm.state == TaskState.HALTED
        assert [r.client_order_id for r in gw.placed_requests if r.tag == "arbmaker"] == [mkr1_cid]

        # Persisted SQLite order status & HALTED metadata match exchange state and preserve halt_reason
        orders2 = {r.order.client_order_id: r for r in await store2.load_task_orders(cfg.task.task_id)}
        assert orders2[mkr1_cid].order.status == gw.exchange_orders[mkr1_cid].status == OrderStatus.CANCELED
        assert orders2[mkr1_cid].order.filled_qty_base == Decimal("0.01")
        state2 = await store2.load_task_state(cfg.task.task_id)
        assert state2 is not None
        meta2 = json.loads(state2[1])
        assert meta2["unconfirmed_makers"] == []
        assert "Account margin ratio 1.10 is below minimum 1.50" in meta2["halt_reason"]
        assert meta2["halt_reason"] != "emergency_unwind"
        await store2.close()

    asyncio.run(_run())


@pytest.mark.asyncio
@pytest.mark.parametrize("patrol_stop", [False, True])
async def test_busy_swap_hedge_rechecks_before_one_replacement(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta, patrol_stop
):
    cfg = _cfg(task_id="busy-swap", db_path=str(tmp_path / "busy.sqlite3"))
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True),
                            bus, okx_btc_spot_meta, okx_btc_perp_meta)
    gw.maker_place_behavior = ["accept_timeout"]
    store = SqliteStateStore(tmp_path / "busy.sqlite3")
    clock = [now_ms()]
    engine = ArbitrageExecutionEngine(
        cfg, gw, bus, state_store=store, tick_interval_sec=0.01, clock_ms=lambda: clock[0],
        risk_recovery_backoff_sec=0.01, max_unknown_order_verify_attempts=10,
    )
    place = gw.place_order
    attempts = []
    proofs = []

    async def submit(req):
        if req.tag == "arbtaker":
            attempts.append(req.client_order_id)
            if len(attempts) == 1:
                raise NetworkTransientError("Systems are busy", code="50013", outcome_unknown=True)
            assert len(proofs) == 2
        return await place(req)

    async def verify(order, **kwargs):
        proofs.append(order.client_order_id)
        assert kwargs["expected_spot"] == Decimal("0.02")
        assert kwargs["expected_perp"] == 0
        return len(proofs) == 2

    gw.place_order = submit
    gw.verify_absent_swap_hedge = verify

    async def advance():
        while not engine.fsm.is_terminal:
            await asyncio.sleep(0.02)
            if engine.fsm.state == TaskState.PAUSED_RISK:
                clock[0] += 2500
                if patrol_stop:
                    clock[0] += 8000
                    await engine.stop_gracefully(reason="emergency_exposure")
                    return

    timer = asyncio.create_task(advance())
    try:
        await asyncio.wait_for(engine.start(), timeout=12)
        assert engine.fsm.state == (TaskState.HALTED if patrol_stop else TaskState.COMPLETED)
        assert len(set(attempts)) == len(attempts) == 2
        assert proofs == [attempts[0], attempts[0]]
        assert gw.spot_pos + gw.perp_pos == 0
        records = await store.load_task_orders(cfg.task.task_id)
        old = next(r for r in records if r.order.client_order_id == attempts[0])
        assert old.order.status == OrderStatus.FAILED and not old.submission_unknown
    finally:
        timer.cancel()
        await store.close()
