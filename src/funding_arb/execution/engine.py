"""
Main Arbitrage Execution Engine Coordinator.

Orchestrates the closed-loop workflow:
1. Validate environment alignment & task checkpoint / pre-trade baseline (`SqliteStateStore`)
2. Pre-trade account & collateral check (`PreTradeChecker`)
3. Subscribe to Spot & Perp OrderBooks + Private Orders/Fills (`BaseExchangeGateway`)
4. Slice total target into `single_slice_usdt` passive Maker orders (`MakerQuoter`)
5. Non-blocking WS fill/order callbacks -> `ExposureAccumulator` + wake independent execution loop
6. Trigger Market / Aggressive-IOC Taker hedge (`TakerHedger`) with unknown-outcome verification
7. Enforce confirmed & projected exposure circuit breakers (`RuntimeRiskGuard`)
8. Perform strict gated tail sweep (`TAIL_SWEEPING` -> `COMPLETED`) & safe unwind (`EmergencyUnwinder`)
"""

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import replace
from decimal import ROUND_CEILING, Decimal
import json
import time
from typing import Any
import uuid

from loguru import logger

from funding_arb.config.schema import AppConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import (
    ConfigValidationError,
    GatewayError,
    InsufficientBorrowError,
    InsufficientFundsError,
    InsufficientMarginError,
    LeggingEmergencyError,
    LeverageSetupError,
    OrderNotFoundError,
    OrderOutcomeUnknownError,
    PermissionDeniedError,
    PostOnlyRejectedError,
    PreTradeCheckError,
    RiskAdmissionError,
)
from funding_arb.core.precision import (
    base_qty_to_exchange_size,
    clamp_market_order_qty_base,
    exchange_size_to_base_qty,
    truncate_to_step,
)
from funding_arb.core.types import (
    AmendOrderRequest,
    FillEvent,
    InstrumentMeta,
    LegSpec,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    OwnedOrderRef,
    PersistedOrderRecord,
    TaskRecord,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.hedge_metrics import DEFAULT_HEDGE_TIMEOUT_MS, HedgeLatencyTracker
from funding_arb.execution.hedger import TakerHedger
from funding_arb.execution.reconciler import PositionReconciler, TrackedOrderRef
from funding_arb.execution.state_machine import TaskStateMachine
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.settlement import terminal_reservation_settled
from funding_arb.risk.leverage_engine import (
    apply_portfolio_leverage_plan,
    plan_portfolio_leverage,
)
from funding_arb.risk.okx_v2 import read_frame
from funding_arb.risk.guards import RuntimeRiskGuard
from funding_arb.strategy.entry_basis import (
    compute_locked_entry_basis,
    format_locked_entry_basis_line,
)
from funding_arb.risk.pre_trade import PreTradeChecker
from funding_arb.risk.unwind import EmergencyUnwinder, compute_safe_unwind_delta
from funding_arb.storage.state_store import BaseStateStore
from funding_arb.strategy.leg_planner import ArbitrageLegPlan, build_leg_plan
from funding_arb.strategy.quoter import (
    BPS_DIVISOR,
    MakerQuoter,
    PREMIUM_BOOK_MAX_AGE_MS,
    close_premium_block_reason,
    compute_basis_limit_price,
    compute_close_premium_limit_price,
    compute_decayed_close_premium_pct,
    compute_effective_basis_bps,
    premium_book_ready,
)

# A hedge normally takes some milliseconds. After this long, entries of other coins wait.
HEDGE_LATE_SEC = 2.0


def classify_startup_error(exc: Exception) -> tuple[str, str]:
    """Classify startup/pre-check exceptions without masking bugs as pre_trade_failed."""
    if isinstance(exc, (InsufficientFundsError, InsufficientMarginError)):
        return "insufficient_funds", "Insufficient Funds / Margin"
    if isinstance(exc, InsufficientBorrowError):
        return "insufficient_borrow", "Insufficient Borrow Quota"
    if isinstance(exc, (RiskAdmissionError, AdmissionDenied)):
        return "risk_admission_failed", "Risk Admission Failed"
    if isinstance(exc, LeverageSetupError):
        return "leverage_setup_failed", "Leverage Setup Failed"
    if isinstance(exc, PermissionDeniedError):
        return "exchange_permission_denied", "Exchange Permission Denied"
    if isinstance(exc, GatewayError):
        return "exchange_rejected", "Exchange Request Rejected"
    if isinstance(exc, ConfigValidationError):
        return "config_invalid", "Configuration Validation Failed"
    if isinstance(exc, PreTradeCheckError):
        return "pre_trade_failed", "Pre-Trade Check Failed"
    return "program_error", "Internal Program Error"


class ArbitrageExecutionEngine:
    """Top-level coordinator driving a single funding rate arbitrage task."""

    def __init__(
        self,
        config: AppConfig,
        gateway: BaseExchangeGateway,
        event_bus: AsyncEventBus,
        *,
        state_store: BaseStateStore | None = None,
        notifier: BaseNotifier | None = None,
        tick_interval_sec: float = 0.2,
        clock_ms: Callable[[], int] | None = None,
        risk_recovery_backoff_sec: float = 2.0,
        max_risk_recovery_attempts: int = 3,
        max_consecutive_api_pause_cycles: int = 3,
        max_unknown_order_verify_attempts: int = 5,
        tail_sweep_wait_timeout_sec: float = 5.0,
        in_flight_stale_sec: float | None = None,
        emergency_wait_timeout_sec: float = 5.0,
        hedge_tracker: HedgeLatencyTracker | None = None,
        hedge_timeout_ms: int = DEFAULT_HEDGE_TIMEOUT_MS,
        pre_order_risk_gate: Callable[[OrderRequest], Awaitable[tuple[bool, str]]] | None = None,
        parent_snipe_task_id: str | None = None,
        force_market_mode: bool = False,
    ) -> None:
        self.config = config
        self.gateway = gateway
        self.event_bus = event_bus
        self.state_store = state_store
        self.notifier: BaseNotifier = notifier or NoopNotifier()
        self.tick_interval_sec = tick_interval_sec
        self._clock_ms = clock_ms or now_ms
        self.risk_recovery_backoff_sec = risk_recovery_backoff_sec
        self.max_risk_recovery_attempts = max_risk_recovery_attempts
        self._missing_hedge_retries = 0
        self.max_consecutive_api_pause_cycles = max(1, max_consecutive_api_pause_cycles)
        self.max_unknown_order_verify_attempts = max(
            max_risk_recovery_attempts, max_unknown_order_verify_attempts
        )
        self.tail_sweep_wait_timeout_sec = tail_sweep_wait_timeout_sec
        self.in_flight_stale_sec = (
            in_flight_stale_sec
            if in_flight_stale_sec is not None
            else min(float(config.hedging.max_unhedged_sec), 5.0)
        )
        self.emergency_wait_timeout_sec = emergency_wait_timeout_sec

        self.fsm = TaskStateMachine(initial=TaskState.IDLE)
        self.leg_plan: ArbitrageLegPlan = build_leg_plan(config)
        self.quoter = MakerQuoter(config.quoting)
        self.accumulator = ExposureAccumulator(
            base_ccy=config.task.symbol_base,
            taker_side=self.leg_plan.taker_leg.side,
            hedging_config=config.hedging,
        )
        self._v2_live = (gateway.capabilities.venue == VenueId.OKX and
                         config.system.env == Environment.LIVE and config.task.action.value == "open")
        self._approved_base = self._approved_step = self._approved_min = Decimal("0")
        self._risk_ledger = None
        self._parent_snipe_task_id = parent_snipe_task_id
        self._admission_job = None
        self._admission_next = 0
        self._admitted_until = 0
        self._admission_revision = -1
        self._admitted_batch_usdt: Decimal | None = None
        self._admitted_filled_baseline_usdt: Decimal = Decimal("0")
        self._admitted_filled_base_baseline: Decimal = Decimal("0")
        self._admission_renewing = False
        self._admission_completed_ms = 0
        self._admission_cancel_job: asyncio.Task[None] | None = None
        self._admission_baseline_usdt = Decimal("0")
        self._admission_baseline_base = Decimal("0")
        self._force_market_mode: bool = bool(force_market_mode)
        self.pre_trade_checker = PreTradeChecker(config, gateway)
        self.risk_guard = RuntimeRiskGuard(config.risk)
        self.unwinder = EmergencyUnwinder(gateway)
        self.reconciler = PositionReconciler(
            gateway=gateway,
            accumulator=self.accumulator,
            interval_sec=config.system.reconcile_interval_sec,
            spot_leg=self.leg_plan.spot_leg,
            perp_leg=self.leg_plan.perp_leg,
            notifier=self.notifier,
            state_store=state_store,
            task_id=config.task.task_id,
            event_bus=None,  # Reconciler updates accumulator/store directly; engine handles events
            in_flight_stale_sec=self.in_flight_stale_sec,
            on_order_recovered=self._on_reconciler_order_recovered,
            on_order_not_found=self._on_reconciler_order_not_found,
            ref_price_provider=self._get_taker_ref_price,
        )
        self.hedger: TakerHedger | None = None

        self._spot_meta: InstrumentMeta | None = None
        self._perp_meta: InstrumentMeta | None = None
        self._maker_meta: InstrumentMeta | None = None
        self._taker_meta: InstrumentMeta | None = None

        self._books: dict[str, OrderBookSnapshot] = {}
        self._books_by_leg: dict[tuple[str, InstrumentType], OrderBookSnapshot] = {}
        self._book_received_ts_ms: dict[tuple[str, InstrumentType], int] = {}
        self._book_verified_ts_ms: dict[tuple[str, InstrumentType], int] = {}
        self._book_arrived_stale: dict[tuple[str, InstrumentType], bool] = {}
        self._book_rest_verify_last_ts_ms: dict[tuple[str, InstrumentType], int] = {}
        self._book_rest_verify_cooldown_ms: int = 1500
        self._close_premium_decay_accum_ms: int = 0
        self._close_premium_decay_last_ts_ms: int | None = None
        self._close_premium_decay_last_effective: Decimal | None = None
        self._active_maker_order: OrderState | None = None
        self._terminal_order_ids: set[str] = set()
        self._owned_orders: dict[str, PersistedOrderRecord] = {}
        self._exchange_to_client_order_id: dict[str, str] = {}

        self._last_requote_ts_ms: int = 0
        self._quote_lock = asyncio.Lock()
        self._hedge_lock = asyncio.Lock()
        self._step_lock = asyncio.Lock()
        self._done_event = asyncio.Event()
        self._wake_event = asyncio.Event()

        self._tail_sweep_wait_start_ts_ms: int | None = None
        self._tail_sweep_wait_start_mono: float | None = None
        self._tail_sweep_zero_fill_attempts: int = 0
        self._hard_cap_breached: bool = False
        self._hard_cap_reason: str | None = None
        self._hard_cap_cancel_job: asyncio.Task[None] | None = None
        self._maker_cancel_pending: set[str] = set()
        self._post_only_rejections = 0
        self._post_only_retry_at = 0
        self._emergency_triggered = False
        self._emergency_reason: str | None = None
        self._emergency_wait_start_ts_ms: int | None = None
        self._emergency_wait_start_mono: float | None = None
        self._last_emergency_poll_mono: float = 0.0
        self._last_cancel_poll_mono: float = 0.0
        self._stopping: bool = False
        self._checking_stop_hedge = False
        self._shutdown_lock = asyncio.Lock()
        self._graceful_shutdown_done = False

        self._risk_recovery_attempts = 0
        self._consecutive_api_pause_cycles = 0
        self._unknown_verify_attempts = 0
        self._next_risk_recovery_ts_ms = 0
        self._last_periodic_check_ts_ms = 0
        self._account_read_job: asyncio.Task[tuple[Any, Any, Any, int]] | None = None
        self._last_stale_check_ts_ms = 0
        self._paused_for_unknown_orders = False
        self._paused_for_ws_disconnect = False
        self._ws_reconnected_needs_reconcile = False
        self._restoring = False  # Its orders from before a restart are not looked up yet.
        # What was unhedged at the last look of another coin's entry, and since when.
        self._unhedged_seen: tuple[tuple[bool, Decimal], float] | None = None
        self.hedge_tracker = hedge_tracker or HedgeLatencyTracker(timeout_ms=hedge_timeout_ms)
        self.hedge_timeout_ms = hedge_timeout_ms
        self._pre_order_risk_gate = pre_order_risk_gate
        self._last_fill_price: Decimal | None = None
        self._last_maker_fill_ts_ms: int | None = None
        self._taker_submit_meta: dict[str, tuple[int, int, Decimal, Decimal]] = {}

        # Runtime observability for dashboard / diagnostics
        self._confirmed_perp_leverage: Decimal | None = None
        self._confirmed_margin_leverage: Decimal | None = None
        self._last_error: str | None = None
        self._last_error_category: str | None = None
        self._last_state_reason: str = ""
        self._state_metadata: dict[str, Any] = {"force_market_mode": True} if self._force_market_mode else {}
        self._tail_exit_reason: str | None = None
        self.settled_below_minimum = False
        self._last_admission_reason: str | None = None
        self._last_quote_target_price: Decimal | None = None
        self._last_quote_allowed: bool | None = None
        self._last_quote_reason: str = ""
        self._recent_events: deque[dict[str, Any]] = deque(maxlen=30)

        # Subscribe internal event handlers (non-blocking for private WS streams)
        self.event_bus.subscribe(OrderBookSnapshot, self._on_orderbook)
        self.event_bus.subscribe(OrderState, self._on_order_state)
        self.event_bus.subscribe(FillEvent, self._on_fill)

    @property
    def _maker_filled_notional_usdt(self) -> Decimal:
        """Single source of truth from `ExposureAccumulator`."""
        return self.accumulator.maker_filled_notional_usdt

    @property
    def confirmed_perp_leverage(self) -> Decimal | None:
        return self._confirmed_perp_leverage

    @property
    def confirmed_margin_leverage(self) -> Decimal | None:
        return self._confirmed_margin_leverage

    @property
    def last_error(self) -> str | None:
        return self._last_error

    @property
    def last_error_category(self) -> str | None:
        return self._last_error_category

    @property
    def last_state_reason(self) -> str:
        return self._last_state_reason

    @property
    def last_quote_target_price(self) -> Decimal | None:
        return self._last_quote_target_price

    @property
    def last_quote_allowed(self) -> bool | None:
        return self._last_quote_allowed

    @property
    def last_quote_reason(self) -> str:
        return self._last_quote_reason

    @property
    def force_market_mode(self) -> bool:
        return self._force_market_mode

    async def update_close_premium(self, target: Decimal) -> None:
        """Serialize edits with Maker placement. Keep fills, reservations and audit identity."""
        async with self._quote_lock:
            if (self.config.quoting.close_premium_pct is None or self._stopping
                    or self.fsm.state not in {TaskState.RUNNING, TaskState.PAUSED_BASIS}):
                raise ValueError("当前任务暂不可修改溢价，请刷新后重试")
            if self.state_store is None:
                raise ValueError("无法保存平仓条件")
            data = self.config.model_dump()
            data["quoting"]["close_premium_pct"] = target
            updated = AppConfig.model_validate(data)
            await self._cancel_active_maker_order()
            if self._stopping or self.fsm.is_terminal:
                raise ValueError("任务正在结束")
            if (self._active_maker_order is not None
                    and self._active_maker_order.status != OrderStatus.CANCELING):
                raise ValueError("未能撤销原挂单，溢价条件未修改，请核对委托")
            await self.state_store.save_task_config(self.config.task.task_id, updated.model_dump_json())
            self.config.quoting.close_premium_pct = updated.quoting.close_premium_pct
            self._close_premium_decay_accum_ms = 0
            self._close_premium_decay_last_ts_ms = None
            self._close_premium_decay_last_effective = None
            self._last_quote_allowed = False
            self._last_quote_reason = "已更新平仓条件，等待重新报价"
            self._record_event("info", "close_premium", f"目标平仓溢价已更新为 {target}%")
            self._wake_event.set()

    async def enable_market_hedge_mode(self) -> None:
        """Switch a running task from passive Maker quoting to dual-Market immediate execution."""
        if self.fsm.is_terminal or self._done_event.is_set():
            raise ValueError(f"当前任务状态 {self.fsm.state.value.upper()} 不支持切换市价对冲")
        if self.fsm.state not in {TaskState.RUNNING, TaskState.PAUSED_BASIS, TaskState.HEDGING}:
            raise ValueError(f"当前任务状态 {self.fsm.state.value.upper()} 不支持切换市价对冲")
        if self._force_market_mode:
            self._wake_event.set()
            return
        async with self._quote_lock:
            was_premium = self.config.quoting.close_premium_pct is not None
            if (
                self._active_maker_order is not None
                and self._active_maker_order.order_type != OrderType.MARKET
            ):
                await self._cancel_active_maker_order()
            if was_premium:
                data = self.config.model_dump()
                data["quoting"]["close_premium_pct"] = None
                data["quoting"]["close_premium_decay_interval_sec"] = None
                data["quoting"]["close_premium_decay_step_pct"] = None
                data["quoting"]["close_premium_worst_pct"] = None
                updated = AppConfig.model_validate(data)
                if self.state_store is not None:
                    await self.state_store.save_task_config(
                        self.config.task.task_id, updated.model_dump_json()
                    )
                self.config.quoting.close_premium_pct = None
                self.config.quoting.close_premium_decay_interval_sec = None
                self.config.quoting.close_premium_decay_step_pct = None
                self.config.quoting.close_premium_worst_pct = None
                self._close_premium_decay_accum_ms = 0
                self._close_premium_decay_last_ts_ms = None
                self._close_premium_decay_last_effective = None
            self._force_market_mode = True
            self._admission_next = 0
            self._last_quote_target_price = None
            self._state_metadata["force_market_mode"] = True
            self._record_event(
                "info",
                "mode_switch",
                "已切换为双边市价对冲：撤消被动挂单，主腿改用市价成交并立即市价对冲另一侧"
                + ("（已解除溢价门控）" if was_premium else ""),
            )
        if self.fsm.state == TaskState.PAUSED_BASIS:
            await self._transition_to(
                TaskState.RUNNING,
                "force_market_mode",
                metadata={"force_market_mode": True},
            )
        elif self.state_store is not None:
            await self._transition_to(
                self.fsm.state,
                "force_market_mode",
                metadata={"force_market_mode": True},
            )
        self._wake_event.set()

    @property
    def recent_events(self) -> list[dict[str, Any]]:
        return list(self._recent_events)

    def _record_event(self, level: str, event_type: str, message: str) -> None:
        ts = self._clock_ms()
        if self._recent_events:
            last = self._recent_events[-1]
            if (
                last["event_type"] == event_type
                and last["message"] == message
                and ts - int(last["ts_ms"]) <= 5000
            ):
                last["ts_ms"] = ts
                last["count"] = int(last["count"]) + 1
                return
        self._recent_events.append(
            {
                "ts_ms": ts,
                "level": level,
                "event_type": event_type,
                "message": message,
                "count": 1,
            }
        )

    async def start(self) -> None:
        """
        Run the complete arbitrage execution loop until target notional/base is filled & hedged.
        """
        self._validate_gateway_environment()
        if self._v2_live:
            if self.state_store is None:
                raise PreTradeCheckError("Live OKX admission requires a durable task state store")
            self._risk_ledger = RiskLedger()

        task_record: TaskRecord | None = None
        historical_fills: list[FillEvent] = []
        historical_orders: list[PersistedOrderRecord] = []
        if self.state_store is not None:
            await self.state_store.initialize()
            load_rec_fn = getattr(self.state_store, "load_task_record", None)
            if callable(load_rec_fn):
                task_record = await load_rec_fn(self.config.task.task_id)
            else:
                load_state_fn = getattr(self.state_store, "load_task_state", None)
                if callable(load_state_fn):
                    saved_state = await load_state_fn(self.config.task.task_id)
                    if saved_state is not None:
                        task_record = TaskRecord(
                            task_id=self.config.task.task_id,
                            state=saved_state[0],
                            metadata_json=saved_state[1],
                            updated_ts_ms=0,
                        )

            historical_fills = await self.state_store.load_task_fills(self.config.task.task_id)
            load_orders_fn = getattr(self.state_store, "load_task_orders", None)
            if callable(load_orders_fn):
                historical_orders = await load_orders_fn(self.config.task.task_id)

            self._validate_persisted_task_for_start(
                task_record=task_record,
                historical_fills=historical_fills,
                historical_orders=historical_orders,
            )

        if task_record is not None and task_record.metadata_json:
            with suppress(ValueError, TypeError):
                metadata = json.loads(task_record.metadata_json)
                if isinstance(metadata, dict):
                    self._state_metadata = metadata

        has_baseline = (
            task_record is not None
            and task_record.baseline_spot_base is not None
            and task_record.baseline_perp_base is not None
        )
        traded_before = bool(historical_fills) or bool(historical_orders) or (
            task_record is not None
            and task_record.state not in {TaskState.IDLE, TaskState.PRE_CHECKING}
        )
        self._restoring = has_history = has_baseline or traded_before

        await self._transition_to(TaskState.PRE_CHECKING, "start_pre_check")
        pre_trade_block_reason: str | None = None
        try:
            await self.gateway.connect()

            spot_leg = self.leg_plan.spot_leg
            perp_leg = self.leg_plan.perp_leg
            self._spot_meta = await self.gateway.get_instrument_meta(
                spot_leg.symbol, spot_leg.inst_type
            )
            self._perp_meta = await self.gateway.get_instrument_meta(
                perp_leg.symbol, perp_leg.inst_type
            )
            task = self.config.task
            for leg, meta in ((spot_leg, self._spot_meta), (perp_leg, self._perp_meta)):
                if (meta.symbol, meta.inst_type, meta.base_ccy, meta.quote_ccy) != (
                    leg.symbol, leg.inst_type, task.symbol_base, task.symbol_quote
                ):
                    raise PreTradeCheckError(f"Instrument metadata mismatch for {leg.symbol}")

            if self.leg_plan.maker_leg.leg_type == LegType.SPOT:
                self._maker_meta = self._spot_meta
                self._taker_meta = self._perp_meta
            else:
                self._maker_meta = self._perp_meta
                self._taker_meta = self._spot_meta

            spot_book = await self.gateway.get_orderbook(
                spot_leg.symbol, spot_leg.inst_type, depth=5
            )
            perp_book = await self.gateway.get_orderbook(
                perp_leg.symbol, perp_leg.inst_type, depth=5
            )
            self._store_orderbook(
                spot_book, fallback_inst_type=spot_leg.inst_type, verified_by_rest=True
            )
            self._store_orderbook(
                perp_book, fallback_inst_type=perp_leg.inst_type, verified_by_rest=True
            )

            ref_price = self._get_ref_price()
            if ref_price is None:
                raise PreTradeCheckError(
                    "Initial order books are empty; cannot derive reference price"
                )

            assert self._taker_meta is not None
            self.hedger = TakerHedger(
                gateway=self.gateway,
                taker_leg=self.leg_plan.taker_leg,
                taker_meta=self._taker_meta,
                accumulator=self.accumulator,
                config=self.config.hedging,
                on_order_intent=self._on_taker_order_intent,
                on_order_update=self._on_taker_order_update,
                on_order_rejected=self._on_taker_order_rejected,
                on_order_unknown=self._on_taker_order_unknown,
                verify_order=self._verify_taker_order,
                clock_ms=self._clock_ms,
            )

            instruments = [
                (spot_leg.symbol, spot_leg.inst_type),
                (perp_leg.symbol, perp_leg.inst_type),
            ]

            if has_history:
                if (
                    task_record is not None
                    and task_record.baseline_spot_base is not None
                    and task_record.baseline_perp_base is not None
                ):
                    self.reconciler.set_baseline(
                        task_record.baseline_spot_base,
                        task_record.baseline_perp_base,
                    )
                else:
                    b_spot, b_perp = await self.reconciler.capture_baseline()
                    if self.state_store is not None:
                        save_baseline_fn = getattr(self.state_store, "save_task_baseline", None)
                        if callable(save_baseline_fn):
                            await save_baseline_fn(
                                self.config.task.task_id,
                                venue=self.config.exchange.venue,
                                spot_symbol=spot_leg.symbol,
                                perp_symbol=perp_leg.symbol,
                                direction=self.config.task.direction,
                                action=self.config.task.action,
                                maker_leg=self.config.task.maker_leg,
                                baseline_spot_base=b_spot,
                                baseline_perp_base=b_perp,
                                captured_ts_ms=self._clock_ms(),
                            )

                self._restore_persisted_state(
                    historical_fills=historical_fills,
                    historical_orders=historical_orders,
                )
                self._last_periodic_check_ts_ms = self._clock_ms()
                self._bind_ws_connection_callbacks()

                await self.gateway.subscribe_market_data(instruments)
                await self.gateway.subscribe_private_streams(instruments)
                await self._reconcile_on_resume()
                self._restoring = False

                remaining_base = self._remaining_maker_base_qty(ref_price)
                target_reached = self._is_maker_target_reached()
                has_unconfirmed = (
                    self._has_unknown_orders()
                    or self._has_stale_in_flight_orders(self._clock_ms())
                )

                try:
                    await self.gateway.configure_account_for_arb(
                        perp_symbol=perp_leg.symbol,
                        leverage=self.config.exchange.leverage,
                        margin_mode=self.config.exchange.margin_mode,
                    )
                    await self.pre_trade_checker.verify_all(
                        ref_price=ref_price,
                        queue_quota=self._v2_live,
                        allow_partial_borrow=self._v2_live,
                        required_base_override=(
                            Decimal("0") if target_reached else remaining_base
                        ),
                    )
                    if not target_reached and remaining_base > Decimal("0") and not has_unconfirmed:
                        await self._prepare_open_leverage(
                            perp_leg=perp_leg,
                            planned_add_base=remaining_base,
                            read_only=True,
                        )
                except (PreTradeCheckError, GatewayError, AdmissionDenied) as exc:
                    err_category, _ = classify_startup_error(exc)
                    self._last_error = str(exc)
                    self._last_error_category = err_category
                    pre_trade_block_reason = f"{err_category}: {exc}"
                    logger.warning(
                        f"Pre-trade check failed on resumed task {self.config.task.task_id} "
                        f"[{err_category}]; entering recovery-only emergency mode "
                        f"(new Maker quotes disabled): {exc}"
                    )
            else:
                await self.gateway.configure_account_for_arb(
                    perp_symbol=perp_leg.symbol,
                    leverage=self.config.exchange.leverage,
                    margin_mode=self.config.exchange.margin_mode,
                )
                await self.pre_trade_checker.verify_all(
                    ref_price=ref_price,
                    queue_quota=self._v2_live,
                    allow_partial_borrow=self._v2_live,
                )
                await self._prepare_open_leverage(
                    perp_leg=perp_leg,
                    planned_add_base=self.config.task.compute_required_base_qty(ref_price),
                )

                b_spot, b_perp = await self.reconciler.capture_baseline()
                if self.config.task.action == ArbAction.CLOSE:
                    if (
                        self.config.task.direction == ArbDirection.NEGATIVE
                        and (b_spot > Decimal("0") or b_perp < Decimal("0"))
                    ):
                        raise PreTradeCheckError(
                            f"反套平仓实仓方向冲突：spot={b_spot}, perp={b_perp}，已拒绝下单"
                        )
                    if (
                        self.config.task.direction == ArbDirection.POSITIVE
                        and (b_spot < Decimal("0") or b_perp > Decimal("0"))
                    ):
                        raise PreTradeCheckError(
                            f"正套平仓实仓方向冲突：spot={b_spot}, perp={b_perp}，已拒绝下单"
                        )
                if self.state_store is not None:
                    save_baseline_fn = getattr(self.state_store, "save_task_baseline", None)
                    if callable(save_baseline_fn):
                        await save_baseline_fn(
                            self.config.task.task_id,
                            venue=self.config.exchange.venue,
                            spot_symbol=spot_leg.symbol,
                            perp_symbol=perp_leg.symbol,
                            direction=self.config.task.direction,
                            action=self.config.task.action,
                            maker_leg=self.config.task.maker_leg,
                            baseline_spot_base=b_spot,
                            baseline_perp_base=b_perp,
                            captured_ts_ms=self._clock_ms(),
                        )

                self._restore_persisted_state(
                    historical_fills=historical_fills,
                    historical_orders=historical_orders,
                )
                self._last_periodic_check_ts_ms = self._clock_ms()
                self._bind_ws_connection_callbacks()
                await self.gateway.subscribe_market_data(instruments)
                await self.gateway.subscribe_private_streams(instruments)
        except asyncio.CancelledError:
            await self._run_shielded(self._shutdown_gracefully_core(reason="cancelled"))
            await self._run_shielded(self.gateway.close())
            raise
        except Exception as exc:
            err_category, alert_title = classify_startup_error(exc)
            logger.exception(
                f"Startup failed [{err_category}] for task {self.config.task.task_id}: {exc}"
            )
            self._last_error = str(exc)
            self._last_error_category = err_category
            self._record_event("error", err_category, str(exc))
            if not self.fsm.is_terminal:
                await self._transition_to(
                    TaskState.HALTED,
                    f"{err_category}: {exc}",
                    metadata={
                        "halt_reason": f"{err_category}: {exc}",
                        "last_error": str(exc),
                        "state_reason": err_category,
                        "error_category": err_category,
                        "error_type": type(exc).__name__,
                    },
                )
            await self._notify(
                alert_title,
                f"Task {self.config.task.task_id} halted during startup [{err_category}]: {exc}",
                AlertSeverity.CRITICAL,
            )
            await self.gateway.close()
            raise

        if pre_trade_block_reason is not None:
            await self._handle_emergency(
                f"recovery_blocked_by_pre_trade: {pre_trade_block_reason}"
            )
        elif self._has_unknown_orders() or self._has_stale_in_flight_orders(self._clock_ms()):
            await self._enter_paused_risk(
                "resumed_with_unknown_orders",
                notify_title="Arbitrage Paused (Unconfirmed Orders on Resume)",
            )
        elif self._is_maker_target_reached():
            await self._transition_to(TaskState.TAIL_SWEEPING, "resumed_at_target")
        else:
            if has_history and self._risk_ledger is not None:
                self._risk_ledger.clear_wait(self.config.task.task_id)
            run_meta = {"force_market_mode": True} if self._force_market_mode else None
            if self._force_market_mode:
                self._record_event("info", "mode_switch", "以双边市价全平模式启动")
            await self._transition_to(TaskState.RUNNING, "pre_check_passed", metadata=run_meta)
            await self._notify(
                "Arbitrage Task Started",
                f"Task {self.config.task.task_id} running ({self.config.task.direction.value}/{self.config.task.action.value})",
                AlertSeverity.INFO,
            )

        confirmation_task = asyncio.create_task(
            self._confirm_pending_takers_loop(),
            name=f"hedge-confirm-{self.config.task.task_id}",
        )
        try:
            self._wake_event.clear()
            if not self.fsm.is_terminal and not self._done_event.is_set():
                await self._step_execution_loop()
            while not self.fsm.is_terminal and not self._done_event.is_set():
                if not self._wake_event.is_set():
                    with suppress(TimeoutError):
                        async with asyncio.timeout(self.tick_interval_sec):
                            await self._wake_event.wait()
                else:
                    await asyncio.sleep(0)
                self._wake_event.clear()
                if self.fsm.is_terminal or self._done_event.is_set():
                    break
                await self._step_execution_loop()
        except asyncio.CancelledError:
            await self._run_shielded(self._shutdown_gracefully_core(reason="cancelled"))
            raise
        finally:
            for helper in (confirmation_task, self._account_read_job):
                if helper is not None:
                    helper.cancel()
                    with suppress(asyncio.CancelledError):
                        await helper
            for cancel_job in (self._hard_cap_cancel_job, self._admission_cancel_job):
                if cancel_job is not None:
                    with suppress(Exception):
                        await asyncio.shield(cancel_job)
            try:
                if self._risk_ledger:
                    await self._run_shielded(self._settle_admission())
            finally:
                if self._risk_ledger:
                    self._risk_ledger.unlock_executor(self.config.task.task_id)
                await self._run_shielded(self.gateway.close())

    def _bind_ws_connection_callbacks(self) -> None:
        ws_mgr = getattr(self.gateway, "ws", None)
        set_cb = getattr(ws_mgr, "set_connection_callbacks", None)
        if callable(set_cb):
            set_cb(
                on_disconnect=self._on_ws_disconnect,
                on_reconnect=self._on_ws_reconnect,
            )

    async def _prepare_open_leverage(
        self,
        *,
        perp_leg: LegSpec,
        planned_add_base: Decimal,
        read_only: bool = False,
    ) -> None:
        self._confirmed_perp_leverage = None
        self._confirmed_margin_leverage = None
        if not (
            self.config.task.action == ArbAction.OPEN
            and self.gateway.capabilities.venue == VenueId.OKX
            and not self.gateway.credentials.simulated
        ):
            return

        include_margin = self.config.task.direction == ArbDirection.NEGATIVE
        if (read_only or self.config.exchange.auto_apply_open_leverage) and callable(
            getattr(self.gateway, "ensure_open_cross_leverage", None)
        ):
            confirmed = await self.gateway.ensure_open_cross_leverage(
                base_ccy=self.config.task.symbol_base,
                perp_symbol=perp_leg.symbol,
                target_perp_leverage=self.config.exchange.leverage,
                target_margin_leverage=self.config.exchange.margin_leverage,
                include_margin=include_margin,
                planned_add_base_qty=planned_add_base,
                perp_contract_val=self._perp_meta.contract_val if self._perp_meta else None,
                read_only=read_only,
            )
            self._confirmed_perp_leverage = Decimal(str(confirmed["perp"]))
            self._confirmed_margin_leverage = (
                Decimal(str(confirmed["margin"])) if include_margin else None
            )
            return

        if callable(getattr(self.gateway, "get_confirmed_cross_leverage", None)):
            confirmed_ro = await self.gateway.get_confirmed_cross_leverage(
                base_ccy=self.config.task.symbol_base,
                perp_symbol=perp_leg.symbol,
                include_margin=include_margin,
            )
            self._confirmed_perp_leverage = confirmed_ro["perp"]
            self._confirmed_margin_leverage = (
                confirmed_ro.get("margin") if include_margin else None
            )

    def _validate_gateway_environment(self) -> None:
        if self.gateway.capabilities.venue == VenueId.MOCK:
            return
        expected_simulated = self.config.system.env == Environment.DEMO
        if self.gateway.credentials.simulated != expected_simulated:
            raise ConfigValidationError(
                f"Gateway simulated={self.gateway.credentials.simulated} conflicts with "
                f"config.system.env={self.config.system.env.value!r}."
            )

    def _validate_persisted_task_for_start(
        self,
        *,
        task_record: TaskRecord | None,
        historical_fills: list[FillEvent],
        historical_orders: list[PersistedOrderRecord],
    ) -> None:
        task_id = self.config.task.task_id
        if task_record is not None and task_record.state == TaskState.COMPLETED:
            raise PreTradeCheckError(
                f"Task {task_id!r} is already COMPLETED; refusing to re-run."
            )

        if task_record is not None:
            if task_record.venue is not None and task_record.venue != self.config.exchange.venue:
                raise PreTradeCheckError(
                    f"Task {task_id!r} persisted venue={task_record.venue.value} "
                    f"mismatches config venue={self.config.exchange.venue.value}."
                )
            if task_record.spot_symbol and task_record.spot_symbol != self.config.task.spot_symbol:
                raise PreTradeCheckError(
                    f"Task {task_id!r} persisted spot_symbol={task_record.spot_symbol} "
                    f"mismatches config spot_symbol={self.config.task.spot_symbol}."
                )
            if task_record.perp_symbol and task_record.perp_symbol != self.config.task.perp_symbol:
                raise PreTradeCheckError(
                    f"Task {task_id!r} persisted perp_symbol={task_record.perp_symbol} "
                    f"mismatches config perp_symbol={self.config.task.perp_symbol}."
                )
            if (
                task_record.direction is not None
                and task_record.direction != self.config.task.direction
            ):
                raise PreTradeCheckError(
                    f"Task {task_id!r} persisted direction={task_record.direction.value} "
                    f"mismatches config direction={self.config.task.direction.value}."
                )
            if task_record.action is not None and task_record.action != self.config.task.action:
                raise PreTradeCheckError(
                    f"Task {task_id!r} persisted action={task_record.action.value} "
                    f"mismatches config action={self.config.task.action.value}."
                )

        has_baseline = (
            task_record is not None
            and task_record.baseline_spot_base is not None
            and task_record.baseline_perp_base is not None
        )
        traded_before = bool(historical_fills) or bool(historical_orders) or (
            task_record is not None
            and task_record.state not in {TaskState.IDLE, TaskState.PRE_CHECKING}
        )
        if traded_before and not has_baseline:
            state_desc = task_record.state.value if task_record is not None else "unknown"
            raise PreTradeCheckError(
                f"Task {task_id!r} cannot auto-resume: missing persisted pre-trade baseline "
                f"(state={state_desc}, fills={len(historical_fills)}, orders={len(historical_orders)}). "
                "Refusing to synthesize a new baseline from live positions."
            )

    def _restore_persisted_state(
        self,
        *,
        historical_fills: list[FillEvent],
        historical_orders: list[PersistedOrderRecord],
    ) -> None:
        for rec in historical_orders:
            self._register_restored_order_record(rec)

        order_purpose_map = {
            (rec.order.client_order_id, rec.order.inst_type, rec.order.symbol): rec.purpose
            for rec in historical_orders
        }
        for fill in historical_fills:
            purpose = order_purpose_map.get(
                (fill.client_order_id, fill.inst_type, fill.symbol)
            )
            if purpose == OrderPurpose.UNWIND:
                recorded = self.accumulator.record_unwind_fill(fill)
            else:
                recorded = self.accumulator.record_fill(fill)
            if recorded:
                self.reconciler.record_known_fill(fill)

        for rec in historical_orders:
            if rec.order.filled_qty_base > Decimal("0"):
                self.accumulator.apply_order_snapshot(
                    rec.order,
                    leg_type=rec.leg_type,
                    leg_role=rec.leg_role,
                    purpose=rec.purpose,
                )
            if (
                rec.purpose == OrderPurpose.TAKER
                and (not rec.order.status.is_terminal or rec.submission_unknown)
            ):
                self.accumulator.lock_in_flight_hedge(
                    rec.order.client_order_id,
                    rec.order.qty_base,
                    ts_ms=rec.order.created_ts_ms,
                    unknown_outcome=rec.submission_unknown,
                )

        if historical_fills or historical_orders:
            logger.info(
                f"Restored task {self.config.task.task_id}: "
                f"fills={len(historical_fills)}, orders={len(historical_orders)}, "
                f"maker_filled={self.accumulator.gross_maker_filled_base}, "
                f"confirmed_delta={self.accumulator.confirmed_net_exposure_base}"
            )

    async def _reconcile_on_resume(self) -> None:
        """Query downtime orders/fills via REST and cancel any leftover owned Maker orders."""
        for rec in self._owned_orders.values():
            if rec.submission_unknown:
                await self._persist_order_record(rec)

        unresolved_cids = {
            cid
            for cid, rec in self._owned_orders.items()
            if not rec.order.status.is_terminal or rec.submission_unknown
        }
        if unresolved_cids:
            await self.reconciler.reconcile_tracked_orders(only_cids=unresolved_cids)

        canceled = await self._cancel_owned_orders(
            purpose=OrderPurpose.MAKER, include_canceling=True
        )
        if canceled > 0:
            # Re-query only confirmed canceling Maker orders to capture late/downtime fills prior to cancel
            canceling_maker_cids = {
                cid
                for cid, rec in self._owned_orders.items()
                if rec.purpose == OrderPurpose.MAKER
                and rec.order.status == OrderStatus.CANCELING
                and not rec.submission_unknown
            }
            if canceling_maker_cids:
                await self.reconciler.reconcile_tracked_orders(only_cids=canceling_maker_cids)

        with suppress(Exception):
            await self.reconciler.reconcile_once(
                now_ts_ms=self._clock_ms(),
                verify_in_flight=True,
                query_orders=False,
            )

    def _register_restored_order_record(self, rec: PersistedOrderRecord) -> None:
        cid = rec.order.client_order_id
        if not rec.submission_unknown and self._lacks_authoritative_acceptance(rec):
            rec.submission_unknown = True
            logger.warning(
                f"Promoted persisted PENDING_NEW order {cid} without exchange_order_id "
                "to submission_unknown=True on resume."
            )
        self._owned_orders[cid] = rec
        if rec.order.exchange_order_id:
            self._exchange_to_client_order_id[rec.order.exchange_order_id] = cid
        if rec.order.status.is_terminal:
            self._terminal_order_ids.add(cid)
        self.reconciler.track_order(
            client_order_id=cid,
            exchange_order_id=rec.order.exchange_order_id,
            symbol=rec.order.symbol,
            inst_type=rec.order.inst_type,
            leg_type=rec.leg_type,
            leg_role=rec.leg_role,
            purpose=rec.purpose,
            submission_unknown=rec.submission_unknown,
        )
        if rec.order.status.is_terminal and not rec.submission_unknown:
            self.reconciler.mark_order_settled(cid)
        self._register_ws_order_role(cid, rec.order.exchange_order_id, rec.leg_role)

    def _register_ws_order_role(
        self, client_order_id: str, exchange_order_id: str, leg_role: LegRole
    ) -> None:
        ws = getattr(self.gateway, "ws", None)
        if ws is None:
            return
        reg_cid = getattr(ws, "register_order_role", None)
        if callable(reg_cid) and client_order_id:
            reg_cid(client_order_id, leg_role)
        reg_ex = getattr(ws, "register_exchange_order_role", None)
        if callable(reg_ex) and exchange_order_id:
            reg_ex(exchange_order_id, leg_role)

    def _lookup_owned_order(
        self, client_order_id: str, exchange_order_id: str
    ) -> PersistedOrderRecord | None:
        if client_order_id and client_order_id in self._owned_orders:
            return self._owned_orders[client_order_id]
        if exchange_order_id:
            mapped_cid = self._exchange_to_client_order_id.get(exchange_order_id)
            if mapped_cid and mapped_cid in self._owned_orders:
                return self._owned_orders[mapped_cid]
        return None

    async def _persist_order_record(self, rec: PersistedOrderRecord) -> None:
        if self.state_store is None:
            return
        save_rec_fn = getattr(self.state_store, "save_order_record", None)
        if callable(save_rec_fn):
            await save_rec_fn(rec)
        else:
            await self.state_store.save_order(rec.task_id, rec.order)

    async def _register_order_intent(
        self,
        req: OrderRequest,
        *,
        leg_type: LegType,
        leg_role: LegRole,
        purpose: OrderPurpose,
    ) -> PersistedOrderRecord:
        ts = self._clock_ms()
        order = OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id="",
            venue=req.venue,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            qty_base=req.qty_base,
            status=OrderStatus.PENDING_NEW,
            created_ts_ms=ts,
            updated_ts_ms=ts,
        )
        rec = PersistedOrderRecord(
            task_id=self.config.task.task_id,
            order=order,
            leg_type=leg_type,
            leg_role=leg_role,
            purpose=purpose,
            submission_unknown=False,
        )
        self._owned_orders[req.client_order_id] = rec
        self.reconciler.track_order(
            client_order_id=req.client_order_id,
            exchange_order_id="",
            symbol=req.symbol,
            inst_type=req.inst_type,
            leg_type=leg_type,
            leg_role=leg_role,
            purpose=purpose,
            submission_unknown=False,
        )
        self._register_ws_order_role(req.client_order_id, "", leg_role)
        await self._persist_order_record(rec)
        return rec

    def _merge_order_state_into_owned(
        self,
        rec: PersistedOrderRecord,
        incoming: OrderState,
        *,
        submission_unknown: bool | None = None,
    ) -> OrderState:
        prev = rec.order
        ex_id = incoming.exchange_order_id or prev.exchange_order_id
        filled_qty = max(prev.filled_qty_base, incoming.filled_qty_base)
        if incoming.filled_qty_base >= prev.filled_qty_base:
            avg_px = incoming.avg_fill_price
            fee_paid = incoming.fee_paid
            fee_ccy = incoming.fee_ccy
        else:
            avg_px = prev.avg_fill_price
            fee_paid = prev.fee_paid
            fee_ccy = prev.fee_ccy

        if prev.status.is_terminal and not incoming.status.is_terminal:
            status = prev.status
        elif prev.status == OrderStatus.CANCELING and not incoming.status.is_terminal:
            status = OrderStatus.CANCELING
        else:
            status = incoming.status
        created_ts = min(prev.created_ts_ms, incoming.created_ts_ms)
        merged = OrderState(
            client_order_id=prev.client_order_id,
            exchange_order_id=ex_id,
            venue=incoming.venue,
            symbol=incoming.symbol,
            inst_type=prev.inst_type,
            side=incoming.side,
            order_type=incoming.order_type,
            price=incoming.price if incoming.price is not None else prev.price,
            qty_base=incoming.qty_base if incoming.qty_base > Decimal("0") else prev.qty_base,
            filled_qty_base=filled_qty,
            avg_fill_price=avg_px,
            fee_paid=fee_paid,
            fee_ccy=fee_ccy,
            status=status,
            created_ts_ms=created_ts,
            updated_ts_ms=max(prev.updated_ts_ms, incoming.updated_ts_ms),
        )
        rec.order = merged
        if submission_unknown is not None:
            rec.submission_unknown = submission_unknown
        if ex_id:
            self._exchange_to_client_order_id[ex_id] = prev.client_order_id
            self._register_ws_order_role(prev.client_order_id, ex_id, rec.leg_role)
        return merged

    async def _on_reconciler_order_recovered(
        self, ref: TrackedOrderRef, order: OrderState
    ) -> None:
        rec = self._owned_orders.get(ref.client_order_id)
        if rec is None:
            return
        prev = rec.order
        was_unknown = rec.submission_unknown
        merged = self._merge_order_state_into_owned(rec, order, submission_unknown=False)
        self._trip_hard_exposure_cap(merged.avg_fill_price or merged.price)
        await self._persist_order_record(rec)

        if merged.status.is_terminal:
            self._terminal_order_ids.add(merged.client_order_id)
            if rec.purpose == OrderPurpose.TAKER:
                self.accumulator.release_in_flight_hedge(merged.client_order_id)
                await self._record_taker_completion(merged)
            if (
                self._active_maker_order is not None
                and self._active_maker_order.client_order_id == merged.client_order_id
            ):
                self._active_maker_order = None
        elif (
            self._active_maker_order is not None
            and self._active_maker_order.client_order_id == merged.client_order_id
        ):
            self._active_maker_order = merged
        if merged.status != order.status or merged.filled_qty_base != order.filled_qty_base:
            await self._persist_order_record(rec)
        if merged.filled_qty_base > Decimal("0"):
            self._tail_sweep_zero_fill_attempts = 0
        changed = (
            was_unknown
            or merged.status != prev.status
            or merged.filled_qty_base > prev.filled_qty_base
            or (merged.exchange_order_id and merged.exchange_order_id != prev.exchange_order_id)
        )
        if changed:
            self._wake_event.set()

    async def _on_reconciler_order_not_found(self, ref: TrackedOrderRef) -> None:
        rec = self._owned_orders.get(ref.client_order_id)
        if rec is None:
            return
        rec.not_found_count = ref.not_found_count
        rec.last_query_ts_ms = self._clock_ms()
        if not rec.order.status.is_terminal:
            rec.submission_unknown = True
            if rec.purpose == OrderPurpose.TAKER:
                lock_qty = (
                    rec.order.remaining_qty_base
                    if rec.order.remaining_qty_base > Decimal("0")
                    else rec.order.qty_base
                )
                self.accumulator.lock_in_flight_hedge(
                    rec.order.client_order_id,
                    lock_qty,
                    ts_ms=rec.order.created_ts_ms,
                    unknown_outcome=True,
                )
            self._wake_event.set()
        await self._persist_order_record(rec)
        if rec.purpose == OrderPurpose.TAKER and ref.consecutive_missing >= 3:
            await self._verify_missing_swap_hedge(rec)

    async def _verify_missing_swap_hedge(self, rec: PersistedOrderRecord) -> None:
        """Called under the reconciler's query lock. Never submit an order in this callback."""
        order = rec.order
        cid = order.client_order_id
        verify = getattr(self.gateway, "verify_absent_swap_hedge", None)
        if (
            self.config.exchange.venue != VenueId.OKX or self.config.task.action != ArbAction.OPEN
            or not callable(verify) or not self.reconciler.has_baseline
            or order.inst_type != InstrumentType.PERP or order.order_type != OrderType.MARKET
            or not cid.startswith("hdg")
            or self._clock_ms() - max(order.created_ts_ms, order.updated_ts_ms) < 6500
            or self._missing_hedge_retries >= self.config.hedging.max_hedge_retries
        ):
            return

        def still_unknown() -> bool:
            return (
                self.fsm.state == TaskState.PAUSED_RISK and (not self._stopping or self._checking_stop_hedge)
                and not self._paused_for_ws_disconnect and not self._ws_reconnected_needs_reconcile
                and rec.order is order and rec.submission_unknown
                and self._lacks_authoritative_acceptance(rec) and not order.filled_qty_base
                and not self.accumulator.get_order_real_filled_qty(cid, order.inst_type, order.symbol)
                and self._unresolved_taker_cids() == {cid}
                and not self._unresolved_maker_cids() and not self._unresolved_unwind_cids()
            )

        if not still_unknown():
            return
        spot, perp = self.accumulator.net_leg_positions()
        try:
            absent = await verify(
                order, spot_symbol=self.config.task.spot_symbol,
                expected_spot=self.reconciler.baseline_spot_base + spot,
                expected_perp=self.reconciler.baseline_perp_base + perp,
            )
        except Exception as exc:
            logger.warning("Cannot verify missing hedge {}: {}", cid, exc)
            return
        if not absent or not still_unknown() or self.accumulator.net_leg_positions() != (spot, perp):
            return

        # Store failure before unlocking. A concurrent private fill/order update wins.
        failed = replace(order, status=OrderStatus.FAILED, updated_ts_ms=self._clock_ms())
        await self._persist_order_record(replace(rec, order=failed, submission_unknown=False))
        if not still_unknown() or self.accumulator.net_leg_positions() != (spot, perp):
            await self._persist_order_record(rec)
            return
        rec.order = failed
        rec.submission_unknown = False
        self._terminal_order_ids.add(cid)
        self.reconciler.mark_order_settled(cid)
        self.accumulator.release_in_flight_hedge(cid)
        self._missing_hedge_retries += 1
        self._record_event("warning", "hedge_not_accepted", f"已核实对冲单 {cid} 未被受理，按实际敞口重新对冲")
        logger.warning("Verified absent OKX swap hedge {}. Re-evaluating confirmed exposure.", cid)
        self._wake_event.set()

    def _assert_close_order_invariants(self, req: OrderRequest) -> None:
        """Hard-lock CLOSE order sides, reduce_only, and auto_borrow_repay flags."""
        if self.config.task.action != ArbAction.CLOSE:
            return
        is_spot_leg = req.inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN}
        if self.config.task.direction == ArbDirection.NEGATIVE:
            if is_spot_leg and req.side != OrderSide.BUY:
                raise PreTradeCheckError(
                    f"反套平仓现货/杠杆腿方向违规：要求 BUY，实际 {req.side.value.upper()} ({req.symbol})"
                )
            if req.inst_type == InstrumentType.PERP and (
                req.side != OrderSide.SELL or not req.reduce_only
            ):
                raise PreTradeCheckError(
                    f"反套平仓永续腿方向/reduceOnly违规：要求 SELL+reduceOnly，实际 "
                    f"{req.side.value.upper()} reduce_only={req.reduce_only} ({req.symbol})"
                )
        elif self.config.task.direction == ArbDirection.POSITIVE:
            if is_spot_leg and (req.side != OrderSide.SELL or req.auto_borrow_repay):
                raise PreTradeCheckError(
                    f"正套平仓现货腿方向/借币违规：要求 SELL+no_borrow，实际 "
                    f"{req.side.value.upper()} auto_borrow_repay={req.auto_borrow_repay} ({req.symbol})"
                )
            if req.inst_type == InstrumentType.PERP and (
                req.side != OrderSide.BUY or not req.reduce_only
            ):
                raise PreTradeCheckError(
                    f"正套平仓永续腿方向/reduceOnly违规：要求 BUY+reduceOnly，实际 "
                    f"{req.side.value.upper()} reduce_only={req.reduce_only} ({req.symbol})"
                )

    async def _on_taker_order_intent(self, req: OrderRequest) -> None:
        self._assert_close_order_invariants(req)
        taker_leg = self.leg_plan.taker_leg
        await self._register_order_intent(
            req,
            leg_type=taker_leg.leg_type,
            leg_role=LegRole.TAKER,
            purpose=OrderPurpose.TAKER,
        )

    async def _on_taker_order_update(self, order: OrderState) -> None:
        await self._on_order_state(order)

    async def _on_taker_order_rejected(self, req: OrderRequest, exc: Exception) -> None:
        rec = self._owned_orders.get(req.client_order_id)
        if rec is None:
            return
        rec.submission_unknown = False
        rec.order.status = (
            OrderStatus.REJECTED if isinstance(exc, PostOnlyRejectedError) else OrderStatus.FAILED
        )
        rec.order.updated_ts_ms = self._clock_ms()
        self._terminal_order_ids.add(req.client_order_id)
        self.reconciler.mark_order_settled(req.client_order_id)
        await self._persist_order_record(rec)

    async def _on_taker_order_unknown(self, req: OrderRequest, _exc: Exception) -> None:
        rec = self._owned_orders.get(req.client_order_id)
        if rec is None:
            return
        rec.submission_unknown = True
        rec.order.updated_ts_ms = self._clock_ms()
        self.reconciler.mark_order_unknown(req.client_order_id)
        await self._persist_order_record(rec)

    async def _verify_taker_order(self, req: OrderRequest) -> OrderState | None:
        _, updated_orders, _ = await self.reconciler.reconcile_tracked_orders(
            only_cids={req.client_order_id}
        )
        for ord_state in updated_orders:
            if ord_state.client_order_id == req.client_order_id:
                return ord_state
        return None

    async def _on_unwind_order_intent(self, req: OrderRequest) -> None:
        maker_leg = self.leg_plan.maker_leg
        await self._register_order_intent(
            req,
            leg_type=maker_leg.leg_type,
            leg_role=maker_leg.role,
            purpose=OrderPurpose.UNWIND,
        )

    def _owned_order_refs(
        self,
        *,
        purpose: OrderPurpose | None = None,
        non_terminal_only: bool = True,
        exclude_canceling: bool = False,
    ) -> list[OwnedOrderRef]:
        refs: list[OwnedOrderRef] = []
        for rec in self._owned_orders.values():
            if purpose is not None and rec.purpose != purpose:
                continue
            if non_terminal_only and rec.order.status.is_terminal and not rec.submission_unknown:
                continue
            if exclude_canceling and rec.order.status == OrderStatus.CANCELING:
                continue
            refs.append(
                OwnedOrderRef(
                    client_order_id=rec.order.client_order_id,
                    exchange_order_id=rec.order.exchange_order_id,
                    symbol=rec.order.symbol,
                    inst_type=rec.order.inst_type,
                )
            )
        return refs

    @staticmethod
    def _lacks_authoritative_acceptance(rec: PersistedOrderRecord) -> bool:
        return (
            rec.order.status == OrderStatus.PENDING_NEW
            and not rec.order.exchange_order_id.strip()
        )

    def _unknown_order_cids(self) -> set[str]:
        return {
            cid
            for cid, rec in self._owned_orders.items()
            if rec.submission_unknown and cid not in self._terminal_order_ids
        }

    def _canceling_order_cids(self) -> set[str]:
        return {
            cid
            for cid, rec in self._owned_orders.items()
            if rec.order.status == OrderStatus.CANCELING
            and cid not in self._terminal_order_ids
        }

    def _reserved_maker_remaining_base(self) -> Decimal:
        total = Decimal("0")
        for cid, rec in self._owned_orders.items():
            if rec.purpose != OrderPurpose.MAKER:
                continue
            if cid in self._terminal_order_ids or (
                rec.order.status.is_terminal and not rec.submission_unknown
            ):
                continue
            total += rec.order.remaining_qty_base
        return total

    def blocks_concurrent_entry(self) -> bool:
        """Whether entries of other coins must wait for this close.

        Quotes, fills, hedges and the final sweep are ordinary: they only reduce what the
        account owes and holds. An entry waits while it is unclear what this close has done,
        while too much is unhedged, and while a hedge is late.
        """
        late = self._hedge_is_late()  # Asked every time, because it counts from the first look.
        return (
            late
            or self.fsm.state == TaskState.PAUSED_RISK
            or self._restoring or self._ws_reconnected_needs_reconcile
            or self._has_unknown_orders()
            or self._is_hard_exposure_cap_touched(self._get_ref_price())  # Or it is unwinding.
        )

    def _hedge_is_late(self) -> bool:
        """Whether an amount due for a hedge has not become smaller for HEDGE_LATE_SEC."""
        ref = self._get_ref_price()
        unhedged = abs(self.accumulator.confirmed_net_exposure_base)
        # Less than one contract can never be hedged.
        if not unhedged or self._taker_meta is None or not base_qty_to_exchange_size(
            unhedged, self._taker_meta, strict_min_check=False, ref_price=ref,
        )[1]:
            self._unhedged_seen = None
            return False
        # A small amount may wait for more fills, as long as the hedge settings allow.
        due = (
            not ref or unhedged * ref >= self.config.hedging.hedge_threshold_usdt
            or self._force_market_mode
            or self.fsm.state not in (TaskState.RUNNING, TaskState.HEDGING, TaskState.PAUSED_BASIS)
        )
        stage, now = (due, self.accumulator.gross_taker_filled_base), time.monotonic()
        if self._unhedged_seen is None or self._unhedged_seen[0] != stage:
            self._unhedged_seen = stage, now
        allowed = HEDGE_LATE_SEC + (0 if due else self.config.hedging.max_unhedged_sec)
        return now - self._unhedged_seen[1] > allowed

    def resting_maker_usdt(self) -> Decimal:
        """Value of the open part of the passive order."""
        maker = self._active_maker_order
        if maker is None or maker.status.is_terminal or not maker.price:
            return Decimal("0")
        return maker.remaining_qty_base * maker.price

    def _has_unknown_orders(self) -> bool:
        return bool(self._unknown_order_cids()) or self.accumulator.has_unknown_in_flight()

    def _has_stale_in_flight_orders(self, now_ts: int) -> bool:
        return bool(
            self.accumulator.stale_in_flight_order_ids(
                now_ts, int(self.in_flight_stale_sec * 1000)
            )
        )

    def _unresolved_taker_cids(self) -> set[str]:
        cids = set(self.accumulator.in_flight_order_ids())
        for cid, rec in self._owned_orders.items():
            if rec.purpose == OrderPurpose.TAKER and (
                not rec.order.status.is_terminal or rec.submission_unknown
            ):
                cids.add(cid)
        return cids

    def _unresolved_maker_cids(self) -> set[str]:
        return {
            cid
            for cid, rec in self._owned_orders.items()
            if rec.purpose == OrderPurpose.MAKER
            and (not rec.order.status.is_terminal or rec.submission_unknown)
        }

    def _unresolved_unwind_cids(self) -> set[str]:
        return {
            cid
            for cid, rec in self._owned_orders.items()
            if rec.purpose == OrderPurpose.UNWIND
            and (not rec.order.status.is_terminal or rec.submission_unknown)
        }

    def _in_flight_unwind_signed_base(self) -> Decimal:
        """Signed remaining base quantity on non-terminal UNWIND orders not yet confirmed filled."""
        total = Decimal("0")
        for rec in self._owned_orders.values():
            if rec.purpose != OrderPurpose.UNWIND:
                continue
            if rec.order.status.is_terminal and not rec.submission_unknown:
                continue
            rem = max(Decimal("0"), rec.order.qty_base - rec.order.filled_qty_base)
            if rem <= Decimal("0"):
                continue
            total += rem if rec.order.side.value == "buy" else -rem
        return total

    def _unresolved_taker_signed_base(self) -> Decimal:
        """Signed remaining base quantity on Taker orders that may still fill on exchange."""
        unresolved_qty = Decimal("0")
        seen_cids: set[str] = set()
        for cid in self.accumulator.in_flight_order_ids():
            seen_cids.add(cid)
        unresolved_qty += self.accumulator.in_flight_hedge_qty_base

        for cid, rec in self._owned_orders.items():
            if cid in seen_cids:
                continue
            if rec.purpose == OrderPurpose.TAKER and (
                not rec.order.status.is_terminal or rec.submission_unknown
            ):
                rem = max(Decimal("0"), rec.order.qty_base - rec.order.filled_qty_base)
                unresolved_qty += rem

        if unresolved_qty <= Decimal("0"):
            return Decimal("0")
        return self.accumulator.in_flight_hedge_signed_base if (
            unresolved_qty == self.accumulator.in_flight_hedge_qty_base
        ) else (
            unresolved_qty
            if self.leg_plan.taker_leg.side.value == "buy"
            else -unresolved_qty
        )

    async def stop_gracefully(self, reason: str = "manual_stop") -> None:
        """Cancel owned Maker orders, hedge remaining orderable exposure, and close gateway."""
        if reason == "emergency_exposure" and self.fsm.state in {TaskState.IDLE, TaskState.PRE_CHECKING}:
            # A patrol can stop a resumed task before its baseline and order locks
            # are restored. Block all new quotes now, then sweep the restored book.
            self._stopping = True
            with suppress(TimeoutError):
                async with asyncio.timeout(15):
                    while self.fsm.state in {TaskState.IDLE, TaskState.PRE_CHECKING}:
                        await asyncio.sleep(0.05)
        await self._shutdown_gracefully_core(reason=reason)
        await self.gateway.close()

    async def _check_patrol_stop_hedge(self) -> None:
        """Finish verification while Maker entry stays disabled during a patrol stop."""
        if self.fsm.state != TaskState.PAUSED_RISK or self._hard_cap_breached:
            return
        cids = self._unknown_order_cids()
        if len(cids) != 1 or cids != self._unresolved_taker_cids():
            return
        order = self._owned_orders[next(iter(cids))].order
        if (self.config.exchange.venue != VenueId.OKX or self.config.task.action != ArbAction.OPEN
                or order.inst_type != InstrumentType.PERP or order.order_type != OrderType.MARKET
                or order.exchange_order_id or order.filled_qty_base):
            return
        try:
            async with asyncio.timeout(12):
                health = await self.gateway.get_account_health()
                if not self.risk_guard.check_account_health(health).passed:
                    return
                self._checking_stop_hedge = True
                for attempt in range(6):
                    if not self._unknown_order_cids() or self.fsm.is_terminal:
                        break
                    if attempt:
                        await asyncio.sleep(1.5)
                    await self.reconciler.reconcile_tracked_orders(only_cids=cids)
        except Exception as exc:
            logger.warning("Patrol stop could not verify the outstanding hedge: {}", exc)
        finally:
            self._checking_stop_hedge = False

    async def _shutdown_gracefully_core(self, reason: str) -> None:
        """Idempotent shutdown sequence: cancel owned Maker orders, sweep orderable exposure, mark HALTED."""
        self._stopping = True
        self._wake_event.set()
        async with self._shutdown_lock:
            if self._graceful_shutdown_done:
                return
            self._graceful_shutdown_done = True

            async with self._quote_lock:
                with suppress(Exception):
                    await self._cancel_active_maker_order()
                with suppress(Exception):
                    await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
                canceling_cids = self._canceling_order_cids()
                if canceling_cids:
                    with suppress(Exception):
                        await self.reconciler.reconcile_tracked_orders(only_cids=canceling_cids)

            if not self.fsm.is_terminal and self.hedger is not None:
                if reason == "emergency_exposure":
                    await self._check_patrol_stop_hedge()
                with suppress(Exception):
                    for _ in range(20):
                        await self._await_in_flight_hedges(timeout_sec=2.0)
                        dispatched = await self._evaluate_and_hedge(is_tail_sweep=True)
                        if not dispatched:
                            break
                        await self._await_in_flight_hedges(timeout_sec=2.0)

            # Final safety pass: cancel any owned Maker order that may have been
            # accepted right as `_stopping` was set before transitioning to HALTED.
            async with self._quote_lock:
                with suppress(Exception):
                    await self._cancel_active_maker_order()
                with suppress(Exception):
                    await self._cancel_owned_orders(purpose=OrderPurpose.MAKER, include_canceling=True)
                canceling_cids = self._canceling_order_cids()
                if canceling_cids:
                    with suppress(Exception):
                        await self.reconciler.reconcile_tracked_orders(only_cids=canceling_cids)

            if not self.fsm.is_terminal:
                halt_meta: dict[str, Any] = {"state_reason": reason}
                if self._last_error:
                    halt_meta["last_error"] = self._last_error
                await self._transition_to(TaskState.HALTED, reason=reason, metadata=halt_meta)
            self._done_event.set()
            self._wake_event.set()

    @staticmethod
    async def _run_shielded(coro: object) -> None:
        task = asyncio.ensure_future(coro)  # type: ignore[arg-type]
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
        task.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _on_orderbook(self, snapshot: OrderBookSnapshot) -> None:
        inferred_inst: InstrumentType | None = None
        if (
            snapshot.inst_type is None
            and self.leg_plan.spot_leg.symbol != self.leg_plan.perp_leg.symbol
        ):
            if snapshot.symbol == self.leg_plan.spot_leg.symbol:
                inferred_inst = self.leg_plan.spot_leg.inst_type
            elif snapshot.symbol == self.leg_plan.perp_leg.symbol:
                inferred_inst = self.leg_plan.perp_leg.inst_type
        self._store_orderbook(snapshot, fallback_inst_type=inferred_inst)
        self._trip_hard_exposure_cap(snapshot.mid_price)
        self._wake_event.set()
        if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
            return

        if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
            async with self._step_lock:
                if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                    return
                if self.fsm.state not in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
                    return
                await self._check_runtime_exposure_guard()
                if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                    return
                await self._evaluate_and_hedge(is_tail_sweep=self._force_market_mode)
                if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                    return
                if self._is_maker_target_reached():
                    await self._transition_to(TaskState.TAIL_SWEEPING, "maker_target_reached")
                    self._wake_event.set()
                    return
                await self._manage_maker_quote()

    async def _on_order_state(self, order: OrderState) -> None:
        """Non-blocking private WS OrderState handler: verify ownership, persist, release locks, wake loop."""
        rec = self._lookup_owned_order(order.client_order_id, order.exchange_order_id)
        if rec is None:
            return

        merged = self._merge_order_state_into_owned(rec, order, submission_unknown=False)
        self.reconciler.mark_order_known(merged.client_order_id, merged.exchange_order_id)
        if merged.filled_qty_base > Decimal("0"):
            taker_ref = self._get_taker_ref_price()
            self.accumulator.apply_order_snapshot(
                merged,
                leg_type=rec.leg_type,
                leg_role=rec.leg_role,
                purpose=rec.purpose,
                ref_price=taker_ref,
                ref_leg=(
                    LegRole.TAKER if taker_ref is not None and taker_ref > Decimal("0") else None
                ),
            )

        self._trip_hard_exposure_cap(merged.avg_fill_price or merged.price)
        await self._persist_order_record(rec)

        if merged.status.is_terminal:
            self._terminal_order_ids.add(merged.client_order_id)
            self.reconciler.mark_order_settled(merged.client_order_id)
            if rec.purpose == OrderPurpose.TAKER:
                self.accumulator.release_in_flight_hedge(merged.client_order_id)
                await self._record_taker_completion(merged)
            if self._active_maker_order is not None and (
                self._active_maker_order.client_order_id == merged.client_order_id
                or (
                    merged.exchange_order_id
                    and self._active_maker_order.exchange_order_id == merged.exchange_order_id
                )
            ):
                self._active_maker_order = None
        elif self._active_maker_order is not None and (
            self._active_maker_order.client_order_id == merged.client_order_id
        ):
            self._active_maker_order = merged

        self._trip_hard_exposure_cap(merged.avg_fill_price or merged.price)
        self._wake_event.set()

    async def _record_taker_completion(self, order: OrderState) -> None:
        submit_meta = self._taker_submit_meta.pop(order.client_order_id, None)
        if submit_meta is None:
            return
        m_fill_ts, t_sub_ts, exp_px, unhedged_usdt = submit_meta
        done_ts = self._clock_ms()
        slip_bps = Decimal("0")
        if exp_px > Decimal("0") and order.avg_fill_price > Decimal("0"):
            slip_bps = abs((order.avg_fill_price - exp_px) / exp_px) * Decimal("10000")
        sample = self.hedge_tracker.record_sample(
            task_id=self.config.task.task_id, symbol=order.symbol,
            maker_fill_ts_ms=m_fill_ts, taker_submit_ts_ms=t_sub_ts,
            taker_done_ts_ms=done_ts, slippage_bps=slip_bps,
            unhedged_usdt=unhedged_usdt, succeeded=order.filled_qty_base > Decimal("0"),
        )
        if self.state_store is not None and hasattr(self.state_store, "record_hedge_metric"):
            with suppress(Exception):
                await self.state_store.record_hedge_metric(sample)
        if sample.timed_out:
            self._record_event(
                "warning", "hedge_timeout",
                f"Taker 对冲确认耗时 {sample.total_latency_ms}ms > {self.hedge_timeout_ms}ms"
                f"；交易所订单更新时间={order.updated_ts_ms}，本地确认时间={done_ts}",
            )

    async def _confirm_pending_takers_loop(self) -> None:
        """Verify accepted hedges early without blocking WS consumers or the risk loop.

        WS remains the primary source; only orders still unconfirmed after 500ms
        use REST. Unknown submissions stay on the existing conservative recovery path.
        """
        poll_ms = min(500, max(1, self.hedge_timeout_ms // 3))
        while not self.fsm.is_terminal and not self._done_event.is_set():
            await asyncio.sleep(poll_ms / 1000)
            if self.fsm.is_terminal or self._done_event.is_set():
                return
            now = self._clock_ms()
            due = {
                cid for cid, rec in self._owned_orders.items()
                if (rec.purpose == OrderPurpose.TAKER or rec.order.order_type == OrderType.MARKET)
                and not rec.order.status.is_terminal
                and not rec.submission_unknown
                and rec.order.exchange_order_id
                and now - rec.order.created_ts_ms >= poll_ms
            }
            if not due:
                continue
            try:
                await self.reconciler.reconcile_tracked_orders(only_cids=due)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Early hedge confirmation failed for {}", self.config.task.task_id)

    async def _on_fill(self, fill: FillEvent) -> None:
        """
        Non-blocking private WS FillEvent handler:
        strictly verify task ownership, record idempotently, persist, and wake the execution loop.
        NEVER awaits REST calls, hedging, or tail sweep inside the WS consumer callback.
        """
        rec = self._lookup_owned_order(fill.client_order_id, fill.exchange_order_id)
        if rec is None:
            return

        normalized_cid = rec.order.client_order_id
        normalized_ex_id = fill.exchange_order_id or rec.order.exchange_order_id
        if normalized_ex_id:
            self._exchange_to_client_order_id[normalized_ex_id] = normalized_cid
            if not rec.order.exchange_order_id:
                rec.order.exchange_order_id = normalized_ex_id

        rec.submission_unknown = False
        self.reconciler.mark_order_known(normalized_cid, normalized_ex_id)

        owned_fill = (
            fill
            if (
                fill.client_order_id == normalized_cid
                and fill.inst_type == rec.order.inst_type
                and fill.leg_type == rec.leg_type
                and fill.leg_role == rec.leg_role
            )
            else FillEvent(
                fill_id=fill.fill_id,
                client_order_id=normalized_cid,
                exchange_order_id=normalized_ex_id,
                venue=fill.venue,
                symbol=fill.symbol,
                inst_type=rec.order.inst_type,
                leg_type=rec.leg_type,
                leg_role=rec.leg_role,
                side=fill.side,
                fill_price=fill.fill_price,
                fill_qty_base=fill.fill_qty_base,
                fee=fill.fee,
                fee_ccy=fill.fee_ccy,
                is_maker=fill.is_maker,
                ts_ms=fill.ts_ms,
            )
        )

        if rec.purpose == OrderPurpose.UNWIND:
            is_new = self.accumulator.record_unwind_fill(owned_fill)
        else:
            taker_ref = self._get_taker_ref_price()
            is_new = self.accumulator.record_fill(
                owned_fill,
                ref_price=taker_ref,
                ref_leg=(
                    LegRole.TAKER if taker_ref is not None and taker_ref > Decimal("0") else None
                ),
            )

        self._last_fill_price = owned_fill.fill_price
        self._trip_hard_exposure_cap(owned_fill.fill_price)
        if self.state_store is not None:
            await self.state_store.save_fill(self.config.task.task_id, owned_fill)

        if is_new:
            self.reconciler.record_known_fill(owned_fill)
            self._tail_sweep_zero_fill_attempts = 0
            if rec.purpose == OrderPurpose.MAKER:
                self._last_maker_fill_ts_ms = owned_fill.ts_ms or self._clock_ms()
            await self._persist_order_record(rec)

        self._wake_event.set()

    async def _step_execution_loop(self) -> None:
        """Single non-reentrant execution step driven by the independent loop."""
        async with self._step_lock:
            if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                return

            await self._check_runtime_exposure_guard()
            if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                return
            state = self.fsm.state
            if state in {TaskState.RUNNING, TaskState.PAUSED_BASIS, TaskState.HEDGING}:
                await self._handle_stale_or_unknown_orders_if_needed()
                if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                    return
                if self.fsm.state == TaskState.PAUSED_RISK:
                    return

                await self._poll_canceling_orders_if_needed()
                if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                    return
                if self.fsm.state == TaskState.PAUSED_RISK:
                    return

                await self._evaluate_and_hedge(is_tail_sweep=self._force_market_mode)
                if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                    return
                if self.fsm.state == TaskState.PAUSED_RISK:
                    return

                if self._is_maker_target_reached():
                    await self._transition_to(TaskState.TAIL_SWEEPING, "maker_target_reached")
                    await self._advance_tail_sweep()
                    return

                if await self._run_periodic_checks_if_due():
                    if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                        return
                    await self._check_runtime_exposure_guard()
                    if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                        return
                    if self.fsm.state == TaskState.PAUSED_RISK:
                        return
                    await self._evaluate_and_hedge(is_tail_sweep=self._force_market_mode)
                    if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                        return
                    if self.fsm.state == TaskState.PAUSED_RISK:
                        return
                    if self._is_maker_target_reached():
                        await self._transition_to(TaskState.TAIL_SWEEPING, "maker_target_reached")
                        await self._advance_tail_sweep()
                        return

                if self._stopping or self.fsm.is_terminal or self._done_event.is_set():
                    return
                if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
                    await self._manage_maker_quote()
            elif state == TaskState.TAIL_SWEEPING:
                await self._advance_tail_sweep()
            elif state == TaskState.PAUSED_RISK:
                await self._attempt_risk_recovery()
            elif state == TaskState.EMERGENCY_UNWIND:
                await self._advance_emergency_unwind()

    async def _on_ws_disconnect(self, is_private: bool) -> None:
        await self.on_ws_disconnected(is_private=is_private)

    async def _on_ws_reconnect(self, is_private: bool) -> None:
        await self.on_ws_reconnected(is_private=is_private)

    async def on_ws_disconnected(self, *, is_private: bool = True) -> None:
        """Pause new quoting immediately when Private WS disconnects."""
        if (not is_private and not self._risk_ledger) or self.fsm.is_terminal or self._done_event.is_set():
            return
        self._paused_for_ws_disconnect = True
        self._ws_reconnected_needs_reconcile = True
        self._record_event("warning", "ws_disconnected", "私有 WebSocket 断开，暂停新增挂单等待重连对账")
        if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS, TaskState.HEDGING}:
            await self._enter_paused_risk(
                "ws_disconnected",
                notify_title="Arbitrage Paused (WebSocket Disconnected)",
                detail="Private WS connection dropped; canceling Maker quotes pending REST sync.",
            )

    async def on_ws_reconnected(self, *, is_private: bool = True) -> None:
        """Trigger immediate REST reconciliation after Private WS reconnects."""
        if (not is_private and not self._risk_ledger) or self.fsm.is_terminal:
            return
        self._paused_for_ws_disconnect = False
        self._ws_reconnected_needs_reconcile = True
        self._record_event("info", "ws_reconnected", "私有 WebSocket 已重连，准备执行 REST 仓位/订单对账")
        self._wake_event.set()

    async def _handle_stale_or_unknown_orders_if_needed(self) -> None:
        now_ts = self._clock_ms()
        # Trigger emergency protection if any in-flight hedge exceeds hedge_timeout_ms (3000ms default)
        timed_out_cids = set(
            self.accumulator.stale_in_flight_order_ids(now_ts, self.hedge_timeout_ms)
        )
        if timed_out_cids:
            self._record_event(
                "warning",
                "hedge_timeout_3s",
                f"检测到在途对冲超时 (>{self.hedge_timeout_ms}ms): {sorted(timed_out_cids)}，暂停挂单并立即核验",
            )
            async with self._quote_lock:
                await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
            await self.reconciler.reconcile_tracked_orders(only_cids=timed_out_cids)
            still_timed_out = set(
                self.accumulator.stale_in_flight_order_ids(now_ts, self.hedge_timeout_ms)
            )
            if still_timed_out and self.fsm.state in {TaskState.RUNNING, TaskState.HEDGING, TaskState.PAUSED_BASIS}:
                await self._enter_paused_risk(
                    "hedge_timeout_exceeded",
                    notify_title="Hedge Timeout Alert (>3s)",
                    detail=f"In-flight hedge exceeded {self.hedge_timeout_ms}ms: {sorted(still_timed_out)}",
                )
                return

        stale_cids = set(
            self.accumulator.stale_in_flight_order_ids(
                now_ts, int(self.in_flight_stale_sec * 1000)
            )
        )
        unknown_cids = self._unknown_order_cids()
        if not stale_cids and not unknown_cids:
            return

        # Stop adding Maker risk immediately while Taker/submission state is unconfirmed
        async with self._quote_lock:
            await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)

        throttle_ms = max(100, int(self.tick_interval_sec * 1000))
        if now_ts - self._last_stale_check_ts_ms >= throttle_ms:
            self._last_stale_check_ts_ms = now_ts
            await self.reconciler.reconcile_tracked_orders(
                only_cids=stale_cids | unknown_cids
            )
            await self._check_runtime_exposure_guard()

    async def _poll_canceling_orders_if_needed(self) -> None:
        canceling_cids = self._canceling_order_cids()
        if not canceling_cids:
            return
        now_mono = asyncio.get_running_loop().time()
        if (
            self._last_cancel_poll_mono != 0.0
            and (now_mono - self._last_cancel_poll_mono) < self.tick_interval_sec
        ):
            return
        self._last_cancel_poll_mono = now_mono
        await self.reconciler.reconcile_tracked_orders(only_cids=canceling_cids)
        await self._check_runtime_exposure_guard()
        if (
            not self.fsm.is_terminal
            and self._has_unknown_orders()
            and self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS, TaskState.HEDGING}
        ):
            await self._enter_paused_risk(
                "canceling_order_status_unconfirmed",
                notify_title="Arbitrage Paused (Canceling Order Unconfirmed)",
            )

    async def _settle_admission(self):
        ledger = self._risk_ledger
        owner = self.config.task.task_id
        if self._admission_job:
            self._admission_job.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await self._admission_job
        if not ledger.has_owner(owner):
            ledger.clear_wait(owner)
            return
        try:
            ledger.lock_executor(owner)
        except AdmissionDenied:
            return
        unresolved = self._unresolved_maker_cids() | self._unresolved_taker_cids() | self._unresolved_unwind_cids()
        if unresolved or self.accumulator.in_flight_hedge_qty_base:
            return
        try:
            report = await self.reconciler.reconcile_once(verify_in_flight=True)
            if getattr(self, "state_store", None) is not None:
                # Live V2 always has a durable store. Apply the same two-leg
                # checks here and on recovery after a restart or transient error.
                if not await terminal_reservation_settled(self.gateway, self.state_store, owner):
                    return
            else:
                for leg in (self.leg_plan.spot_leg, self.leg_plan.perp_leg):
                    if await self.gateway.get_open_orders(leg.symbol, leg.inst_type):
                        return
                if not self._taker_meta:
                    return
                _, tradeable = base_qty_to_exchange_size(
                    abs(report.exchange_net_delta_base), self._taker_meta, strict_min_check=False
                )
                if tradeable or report.discrepancy_base:
                    return
            ledger.release(owner, self._clock_ms())
            ledger.clear_wait(owner)
        except Exception as exc:
            self._record_event("error", "risk_reservation", f"对账未完成，保留预占：{type(exc).__name__}")

    def _approved_remaining_base(self) -> Decimal:
        return max(Decimal("0"), self._approved_base - (
            self.accumulator.gross_maker_filled_base - self._admitted_filled_base_baseline
        ))

    def _batch_remaining_usdt(self) -> Decimal:
        return max(Decimal("0"), (self._admitted_batch_usdt or Decimal("0")) - max(
            Decimal("0"), self.accumulator.maker_filled_notional_usdt - self._admitted_filled_baseline_usdt,
        ))

    def _on_admission_completed(self, job: asyncio.Task) -> None:
        if job is not self._admission_job:
            return
        self._admission_completed_ms = self._clock_ms()
        if (self._admission_renewing and not job.cancelled()
                and (job.exception() is not None or self._clock_ms() >= self._admitted_until + 5000)):
            # A denial must cancel even if the main loop is awaiting slow reconciliation.
            self._admission_cancel_job = asyncio.create_task(self._best_effort_cancel_active_maker_unlocked())

    def _online_admission_valid(self, now: int) -> bool:
        ledger = self._risk_ledger
        if ledger is None:
            return True
        job = self._admission_job
        failed = job is not None and job.done() and (job.cancelled() or job.exception() is not None)
        return bool(
            not failed
            and self.gateway.ws.trading_streams_ready
            and ledger.has_owner(self.config.task.task_id)
            and ledger.snapshot()["revision"] == self._admission_revision
            and (now < self._admitted_until or (
                self._admission_renewing and self._admission_job is not None
                and not self._admission_job.done() and now < self._admitted_until + 5000
            ))
        )

    async def _v2_maker_allowed(self, price, now):
        ledger = self._risk_ledger
        cfg = self.config
        owner = cfg.task.task_id
        if self._is_hard_exposure_cap_touched(self._get_ref_price() or price):
            self._trip_hard_exposure_cap(price)
            return False
        if not self.gateway.ws.trading_streams_ready or any(
                not 0 <= now-book.ts_ms <= 10000 for book in self._books_by_leg.values()):
            self._last_quote_reason = "公共行情或私有订单流未同步"
            return False
        online = self._active_maker_order is not None
        ready_result = self._admission_job is not None and self._admission_job.done()
        if online and self._admission_renewing and now >= self._admitted_until + 5000:
            self._admitted_until = 0
            await self._cancel_active_maker_order()
            job, self._admission_job = self._admission_job, None
            self._admission_renewing = False
            if job is not None:
                job.cancel()
                with suppress(asyncio.CancelledError, Exception):
                    await job
            return False
        if online and not ready_result:
            if not self._online_admission_valid(now):
                return False
            if self._admitted_until - now >= 8000 or self._admission_job is not None:
                return True
            # Renew the current reservation while the existing order keeps its FIFO place.
        if not online and not ready_result:
            if self._unresolved_taker_cids() or self._unresolved_unwind_cids():
                return False
            if (now < self._admitted_until and ledger.has_owner(owner)
                    and ledger.snapshot()["revision"] == self._admission_revision
                    and self._approved_remaining_base() >= max(self._approved_min, self._approved_step)
                    and self._batch_remaining_usdt() >= self._approved_min * price
                    and self._batch_remaining_usdt() > Decimal("0")):
                return True
        if now < self._admission_next and not ready_result and not online:
            return False
        if self._admitted_batch_usdt is not None:
            batch_spent = max(
                Decimal("0"),
                self.accumulator.maker_filled_notional_usdt - self._admitted_filled_baseline_usdt,
            )
            if self._admitted_batch_usdt - batch_spent <= Decimal("0"):
                self._admitted_batch_usdt = None
        if self._admission_job is None:
            wait = ledger.waiting(owner)
            if wait and now >= wait["deadline"]:
                self._last_quote_reason = f"借币或风控等待超时（15分钟）：{wait['reason']}"
                await self._transition_to(TaskState.TAIL_SWEEPING, self._last_quote_reason)
                return False
            if wait and now < wait["next_check"]:
                self._admission_next = wait["next_check"]
                return False
            self._admission_renewing = online
            self._admission_baseline_usdt = self.accumulator.maker_filled_notional_usdt
            self._admission_baseline_base = self.accumulator.gross_maker_filled_base
            if not online:
                self._admitted_batch_usdt = None
            active = self._active_maker_order
            renewal_orders = ((active.client_order_id, active.exchange_order_id),) if online else ()
            request = Simulation(
                symbol=cfg.task.symbol_base,
                direction=cfg.task.direction,
                amount_usdt=self._remaining_maker_base_qty(price) * price,
            )
            self._admission_completed_ms = 0
            self._admission_job = asyncio.create_task(
                assess(
                    self.gateway,
                    ledger,
                    request,
                    cfg.hedging.max_slippage_bps,
                    owner=owner,
                    min_apr=cfg.risk.min_net_funding_apr_pct,
                    max_borrow_apr=cfg.risk.max_borrow_apr_pct,
                    remaining_base=self._remaining_maker_base_qty(price),
                    slice_base=(self._approved_remaining_base() if online else self._compute_next_slice_qty_base(price)),
                    allow_partial=True,
                    parent_snipe_task_id=self._parent_snipe_task_id,
                    renewal_orders=renewal_orders,
                    renewal_budget_usdt=(self._batch_remaining_usdt() if online else None),
                )
            )
            self._admission_job.add_done_callback(self._on_admission_completed)
            self._admission_job.add_done_callback(lambda _: self._wake_event.set())
            return online and self._online_admission_valid(now)
        if not self._admission_job.done():
            return online and self._online_admission_valid(now)
        job, self._admission_job = self._admission_job, None
        renewing, self._admission_renewing = self._admission_renewing, False
        try:
            r = job.result()
            state = ledger.snapshot()
            complete_now = self._admission_completed_ms or self._clock_ms()
            self._admission_revision = r["revision"]
            admitted_usdt = r.get("admitted_open_usdt", r["reserved_usdt"])
            if (
                not 0 <= self._clock_ms() - r["ts_ms"] <= 20000
                or complete_now + 25000 <= self._clock_ms()
                or state["revision"] != r["revision"]
                or admitted_usdt <= Decimal("0")
                or not ledger.has_owner(owner)
            ):
                self._admitted_until = 0
                return False
            self._admitted_until = complete_now + 25000
            self._approved_base = r["approved_base"]
            self._approved_step = r["step_base"]
            self._approved_min = r["minimum_base"]
            self._admitted_batch_usdt = admitted_usdt
            self._admitted_filled_baseline_usdt = self._admission_baseline_usdt
            self._admitted_filled_base_baseline = self._admission_baseline_base
            if (renewing and self._active_maker_order is not None
                    and (self._active_maker_order.remaining_qty_base > self._approved_remaining_base()
                         or self._active_maker_order.remaining_qty_base * price > self._batch_remaining_usdt())):
                self._admitted_until = 0
                await self._cancel_active_maker_order()
                return False
            ledger.clear_wait(owner)
            if self._last_admission_reason is not None:
                await self._transition_to(
                    self.fsm.state, "admission_recovered", metadata={"blocking_reason": None},
                )
                self._last_admission_reason = None
            return True
        except (AdmissionDenied, ValueError) as exc:
            self._admitted_until = 0
            if renewing:
                await self._cancel_active_maker_order()
            reason = str(exc)
            if (
                "杠杆阶梯受限" in reason
                and cfg.exchange.auto_apply_open_leverage
                and not self._unresolved_maker_cids()
                and not self._unresolved_taker_cids()
                and self.accumulator.in_flight_hedge_qty_base <= Decimal("0")
            ):
                try:
                    f, usd = await read_frame(
                        self.gateway,
                        cfg.task.symbol_base,
                        cfg.task.direction,
                        cfg.hedging.max_slippage_bps,
                    )
                    rem_base = self._remaining_maker_base_qty(price)
                    plan = plan_portfolio_leverage(
                        frame=f,
                        policy=ledger.snapshot()["policy"],
                        target_symbol=cfg.task.symbol_base,
                        target_direction=cfg.task.direction,
                        planned_remaining_base=rem_base,
                        planned_remaining_usd=rem_base * price * usd,
                    )
                    if (plan.step_up_actions or plan.step_down_actions) and not plan.target_exceeds_published_tiers and plan.admissible_after_plan:
                        res = await apply_portfolio_leverage_plan(
                            self.gateway,
                            plan,
                            allow_increase=callable(getattr(self.gateway, "set_cross_leverage", None)),
                            allow_decrease=True,
                            require_target_step_down=True,
                        )
                        if res["applied"]:
                            confirmed = await self.gateway.get_confirmed_cross_leverage(
                                base_ccy=cfg.task.symbol_base,
                                perp_symbol=cfg.task.perp_symbol,
                                include_margin=(cfg.task.direction == ArbDirection.NEGATIVE),
                            )
                            self._confirmed_perp_leverage = Decimal(str(confirmed["perp"]))
                            self._confirmed_margin_leverage = (
                                Decimal(str(confirmed["margin"]))
                                if cfg.task.direction == ArbDirection.NEGATIVE
                                else None
                            )
                            self._admission_next = 0
                            ledger.clear_wait(owner)
                            self._record_event(
                                "info",
                                "leverage_tier_fit",
                                f"盘中自动调整 {cfg.task.symbol_base} 杠杆以适配梯度: {res['applied']}",
                            )
                            return False
                except Exception as fit_exc:
                    reason = f"{reason}（自动适配杠杆未完成: {fit_exc}）"
            self._last_quote_reason = reason
            self._last_quote_allowed = False
            self._record_event("warning", "risk_admission", reason)
            await self._persist_admission_reason(reason)
            if ledger.event("admission-"+cfg.task.symbol_base, reason, now):
                await self._notify("V2 暂停新增 Maker", cfg.task.symbol_base+" "+reason, AlertSeverity.WARNING)
            if "不支持借币" in reason:
                await self._transition_to(TaskState.TAIL_SWEEPING, reason)
            else:
                self._admission_next = ledger.retry(owner, cfg.task.spot_symbol, reason, now)
            return False
        except GatewayError as exc:
            self._admitted_until = 0
            if renewing:
                await self._cancel_active_maker_order()
            err_cat, _ = classify_startup_error(exc)
            reason = str(exc)
            self._last_quote_reason = reason
            self._last_quote_allowed = False
            self._record_event("warning", err_cat, reason)
            await self._persist_admission_reason(reason)
            if ledger.event("admission-"+cfg.task.symbol_base, reason, now):
                await self._notify("V2 暂停新增 Maker", cfg.task.symbol_base+" "+reason, AlertSeverity.WARNING)
            self._admission_next = ledger.retry(owner, cfg.task.spot_symbol, reason, now)
            return False
        except Exception as exc:
            logger.exception(f"Unexpected program error during V2 admission for {cfg.task.task_id}: {exc}")
            reason = f"{type(exc).__name__}: {exc}"
            self._last_quote_reason = reason
            self._last_quote_allowed = False
            self._last_error = reason
            self._last_error_category = "program_error"
            self._record_event("error", "program_error", reason)
            await self._enter_paused_risk(
                "program_error",
                notify_title="Internal Program Error",
                detail=reason,
            )
            return False

    def _is_public_stream_healthy(self) -> bool:
        if self._paused_for_ws_disconnect:
            return False
        ws = getattr(self.gateway, "ws", None)
        if ws is None:
            return True
        if getattr(ws, "_public_sub_errors", None):
            return False
        if hasattr(ws, "_public_ws") and getattr(ws, "_running", False) and ws._public_ws is None:
            return False
        return True

    @staticmethod
    def _is_valid_two_sided_book(book: OrderBookSnapshot | None) -> bool:
        return (
            book is not None
            and book.best_bid is not None
            and book.best_ask is not None
            and Decimal("0") < book.best_bid.price < book.best_ask.price
        )

    def _is_premium_book_ready(
        self, leg: LegSpec, book: OrderBookSnapshot | None, now_ts: int
    ) -> bool:
        if not self._is_valid_two_sided_book(book):
            return False
        assert book is not None
        if premium_book_ready(book, now_ts):
            return True
        key = (leg.symbol, self._norm_book_inst_type(leg.inst_type))
        verified_ts = self._book_verified_ts_ms.get(key)
        return verified_ts is not None and 0 <= now_ts - verified_ts <= PREMIUM_BOOK_MAX_AGE_MS

    async def _refresh_stale_premium_books_if_needed(self, now_ts: int) -> None:
        if not self._is_public_stream_healthy():
            return
        for leg in (self.leg_plan.maker_leg, self.leg_plan.taker_leg):
            book = self.get_book_for_leg(leg)
            if self._is_premium_book_ready(leg, book, now_ts):
                continue
            key = (leg.symbol, self._norm_book_inst_type(leg.inst_type))
            # Directly injected stale snapshots (arrived stale) and empty/one-sided books
            # must NOT be masked by REST verification.
            if not self._is_valid_two_sided_book(book) or self._book_arrived_stale.get(key, False):
                continue
            last_probe = self._book_rest_verify_last_ts_ms.get(key, 0)
            if now_ts - last_probe < self._book_rest_verify_cooldown_ms:
                continue
            self._book_rest_verify_last_ts_ms[key] = now_ts
            try:
                fresh = await self.gateway.get_orderbook(leg.symbol, leg.inst_type, depth=5)
            except Exception as exc:
                logger.debug(f"REST orderbook freshness check failed for {leg.symbol}: {exc}")
                self._book_verified_ts_ms.pop(key, None)
                continue
            if self._is_valid_two_sided_book(fresh):
                cur = self.get_book_for_leg(leg)
                if cur is None or fresh.ts_ms >= cur.ts_ms:
                    self._store_orderbook(
                        fresh, fallback_inst_type=leg.inst_type, verified_by_rest=True
                    )
                else:
                    self._book_verified_ts_ms[key] = self._clock_ms()
                    self._book_arrived_stale[key] = False
            else:
                self._book_verified_ts_ms.pop(key, None)

    def _effective_close_premium_pct(self, now_ts: int) -> Decimal | None:
        base = self.config.quoting.close_premium_pct
        if base is None:
            return None
        if self.config.quoting.close_premium_decay_interval_sec is None:
            return base
        if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
            if self._close_premium_decay_last_ts_ms is None:
                self._close_premium_decay_last_ts_ms = now_ts
            else:
                dt = now_ts - self._close_premium_decay_last_ts_ms
                if dt > 0:
                    self._close_premium_decay_accum_ms += dt
                self._close_premium_decay_last_ts_ms = now_ts
        effective, steps = compute_decayed_close_premium_pct(
            base_target_pct=base,
            spot_side=self.leg_plan.spot_leg.side,
            elapsed_ms=self._close_premium_decay_accum_ms,
            interval_sec=self.config.quoting.close_premium_decay_interval_sec,
            step_pct=self.config.quoting.close_premium_decay_step_pct,
            worst_pct=self.config.quoting.close_premium_worst_pct,
        )
        if steps > 0 and effective != self._close_premium_decay_last_effective:
            self._close_premium_decay_last_effective = effective
            self._record_event(
                "info",
                "close_premium_decay",
                (
                    f"溢价平仓时间阶梯放宽生效（第 {steps} 阶，累计 "
                    f"{self._close_premium_decay_accum_ms // 1000}s）："
                    f"有效目标 {base}% -> {effective}%（底线 {self.config.quoting.close_premium_worst_pct}%）"
                ),
            )
        return effective

    def _hold_close_premium_pct(self, effective_target: Decimal) -> Decimal:
        hyst = self.config.quoting.close_premium_hysteresis_pct
        if hyst <= Decimal("0"):
            return effective_target
        if self.leg_plan.spot_leg.side == OrderSide.BUY:
            return max(Decimal("-99.999999"), effective_target - hyst)
        return effective_target + hyst

    def _premium_eval_qty_base(self, qty: Decimal, price: Decimal | None) -> Decimal:
        hedge_qty = (
            self.config.hedging.hedge_threshold_usdt / price
            if (price is not None and price > Decimal("0"))
            else qty
        )
        eval_qty = min(qty, hedge_qty) + abs(self.accumulator.projected_unhedged_signed_base)
        if self._taker_meta is not None:
            taker_min = exchange_size_to_base_qty(self._taker_meta.min_size, self._taker_meta)
            if taker_min > Decimal("0") and eval_qty < taker_min:
                eval_qty = taker_min
        return eval_qty

    @staticmethod
    def _clamp_distances_bps(
        clamped: Decimal,
        desired: Decimal,
        maker_book: OrderBookSnapshot,
        side: OrderSide,
    ) -> tuple[Decimal, Decimal]:
        if side == OrderSide.BUY:
            top = maker_book.best_bid.price if maker_book.best_bid is not None else clamped
            behind_top = (
                max(Decimal("0"), (top - clamped) / top * BPS_DIVISOR)
                if top > Decimal("0")
                else Decimal("0")
            )
            shift = (
                max(Decimal("0"), (desired - clamped) / desired * BPS_DIVISOR)
                if desired > Decimal("0")
                else Decimal("0")
            )
            return behind_top, shift
        top = maker_book.best_ask.price if maker_book.best_ask is not None else clamped
        behind_top = (
            max(Decimal("0"), (clamped - top) / top * BPS_DIVISOR)
            if top > Decimal("0")
            else Decimal("0")
        )
        shift = (
            max(Decimal("0"), (clamped - desired) / desired * BPS_DIVISOR)
            if desired > Decimal("0")
            else Decimal("0")
        )
        return behind_top, shift

    def _premium_block(
        self,
        price: Decimal | None,
        qty: Decimal,
        *,
        target_override: Decimal | None = None,
    ) -> str | None:
        now = self._clock_ms()
        target = (
            target_override
            if target_override is not None
            else self._effective_close_premium_pct(now)
        )
        if target is None:
            return None
        spot = self.get_book_for_leg(self.leg_plan.spot_leg)
        perp = self.get_book_for_leg(self.leg_plan.perp_leg)
        if (
            spot is None
            or perp is None
            or price is None
            or not self._is_premium_book_ready(self.leg_plan.spot_leg, spot, now)
            or not self._is_premium_book_ready(self.leg_plan.perp_leg, perp, now)
        ):
            return "等待双腿有效实时盘口"
        return close_premium_block_reason(
            spot_price=price,
            spot_side=self.leg_plan.spot_leg.side,
            perp_book=perp,
            qty_base=self._premium_eval_qty_base(qty, price),
            target_pct=target,
        )

    async def _pause_for_basis(self, reason: str) -> None:
        self._last_quote_allowed = False
        self._last_quote_reason = reason
        await self._cancel_active_maker_order()
        if self.fsm.state == TaskState.RUNNING:
            await self._transition_to(TaskState.PAUSED_BASIS, reason)

    async def _manage_maker_quote(self) -> None:
        if self._stopping or await self._block_maker_on_hard_cap(self._get_ref_price()):
            return
        async with self._quote_lock:
            if self._stopping or await self._block_maker_on_hard_cap(self._get_ref_price()):
                return
            if self.fsm.is_terminal or self._done_event.is_set():
                return
            if self.fsm.state not in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
                return
            if self._maker_meta is None:
                return

            now_ts = self._clock_ms()
            if self._risk_ledger and self._active_maker_order is None and self._admission_next:
                wait = self._risk_ledger.waiting(self.config.task.task_id)
                if wait and now_ts >= wait["deadline"]:
                    await self._transition_to(
                        TaskState.TAIL_SWEEPING,
                        f"开仓等待超时（15分钟）：{wait['reason']}",
                    )
                    return
            if (
                self._risk_ledger
                and self._active_maker_order
                and self._active_maker_order.order_type != OrderType.MARKET
            ):
                ref_price = self._get_ref_price() or self._active_maker_order.price
                if ref_price is None or not await self._v2_maker_allowed(ref_price, now_ts):
                    await self._cancel_active_maker_order()
                    return
            if self._has_unknown_orders() or self._has_stale_in_flight_orders(now_ts):
                await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
                return

            if self._is_maker_target_reached():
                await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
                return

            maker_leg = self.leg_plan.maker_leg
            taker_leg = self.leg_plan.taker_leg
            if self.config.quoting.close_premium_pct is not None and not self._force_market_mode:
                await self._refresh_stale_premium_books_if_needed(now_ts)
                now_ts = self._clock_ms()
            maker_book = self.get_book_for_leg(maker_leg)
            taker_book = self.get_book_for_leg(taker_leg)
            if (
                self.config.quoting.close_premium_pct is not None
                and not self._force_market_mode
                and any(
                    not self._is_premium_book_ready(leg, book, now_ts)
                    for leg, book in ((maker_leg, maker_book), (taker_leg, taker_book))
                )
            ):
                await self._pause_for_basis("等待双腿有效实时盘口")
                return
            if (maker_book is None or taker_book is None
                    or not maker_book.bids or not maker_book.asks
                    or not taker_book.bids or not taker_book.asks):
                return

            if self._force_market_mode:
                if self._active_maker_order is not None:
                    if self._active_maker_order.order_type != OrderType.MARKET:
                        await self._cancel_active_maker_order()
                    return
                if (
                    self._unresolved_maker_cids()
                    or self._unresolved_taker_cids()
                    or self._unresolved_unwind_cids()
                    or self.accumulator.in_flight_hedge_qty_base > Decimal("0")
                ):
                    return
                exec_price = (
                    maker_book.best_ask.price
                    if maker_leg.side == OrderSide.BUY
                    else maker_book.best_bid.price
                )
                if exec_price is None or exec_price <= Decimal("0"):
                    exec_price = maker_book.mid_price
                if exec_price is None or exec_price <= Decimal("0"):
                    return
                # In market-taker mode there is no passive resting target on the book.
                self._last_quote_target_price = None
                self._last_quote_allowed = True
                self._last_quote_reason = "force_market_mode"
                if self.fsm.state == TaskState.PAUSED_BASIS:
                    await self._transition_to(TaskState.RUNNING, "force_market_mode")
                if self._risk_ledger and not await self._v2_maker_allowed(exec_price, now_ts):
                    return
                slice_qty = self._compute_next_slice_qty_base(exec_price)
                if self._risk_ledger:
                    approved_rem = max(
                        Decimal("0"),
                        self._approved_base - (
                            self.accumulator.gross_maker_filled_base - self._admitted_filled_base_baseline
                        ),
                    )
                    slice_qty = min(slice_qty, approved_rem)
                    if self._approved_step:
                        slice_qty = truncate_to_step(slice_qty, self._approved_step)
                    if slice_qty < self._approved_min:
                        return
                if slice_qty <= Decimal("0"):
                    return
                await self._place_maker_order(exec_price, slice_qty, now_ts, force_market=True)
                return

            proposal = self.quoter.propose_quote(
                maker_book=maker_book,
                taker_book=taker_book,
                maker_side=maker_leg.side,
                maker_meta=self._maker_meta,
                active_order=self._active_maker_order,
            )
            desired_price = proposal.target_price
            force_amend_retreat = False
            max_clamp_bps = self.config.quoting.max_basis_clamp_distance_bps
            active = self._active_maker_order

            if self.config.quoting.close_premium_pct is not None and desired_price is not None:
                effective_target = self._effective_close_premium_pct(now_ts)
                assert effective_target is not None
                hold_target = self._hold_close_premium_pct(effective_target)
                qty = (
                    active.remaining_qty_base
                    if active is not None
                    else self._compute_next_slice_qty_base(desired_price)
                )
                desired_block = self._premium_block(
                    desired_price, qty, target_override=effective_target
                )
                active_hold_block = (
                    self._premium_block(active.price, qty, target_override=hold_target)
                    if (active is not None and active.price is not None)
                    else None
                )
                if desired_block is not None:
                    limit_px = compute_close_premium_limit_price(
                        perp_book=taker_book,
                        spot_side=maker_leg.side,
                        qty_base=self._premium_eval_qty_base(qty, desired_price),
                        target_pct=effective_target,
                        tick_size=self._maker_meta.tick_size,
                        maker_book=maker_book,
                        post_only=self.config.quoting.post_only,
                    )
                    clamped_px: Decimal | None = None
                    if limit_px is not None:
                        clamped_px = (
                            min(desired_price, limit_px)
                            if maker_leg.side == OrderSide.BUY
                            else max(desired_price, limit_px)
                        )
                        if (
                            self._premium_block(
                                clamped_px, qty, target_override=effective_target
                            )
                            is not None
                        ):
                            recomputed = compute_close_premium_limit_price(
                                perp_book=taker_book,
                                spot_side=maker_leg.side,
                                qty_base=self._premium_eval_qty_base(qty, clamped_px),
                                target_pct=effective_target,
                                tick_size=self._maker_meta.tick_size,
                                maker_book=maker_book,
                                post_only=self.config.quoting.post_only,
                            )
                            if recomputed is not None:
                                cand = (
                                    min(desired_price, recomputed)
                                    if maker_leg.side == OrderSide.BUY
                                    else max(desired_price, recomputed)
                                )
                                clamped_px = (
                                    cand
                                    if self._premium_block(
                                        cand, qty, target_override=effective_target
                                    )
                                    is None
                                    else None
                                )
                            else:
                                clamped_px = None

                    if active is None:
                        if clamped_px is not None:
                            behind_top, shift = self._clamp_distances_bps(
                                clamped_px, desired_price, maker_book, maker_leg.side
                            )
                            if max(behind_top, shift) <= max_clamp_bps:
                                desired_price = clamped_px
                            else:
                                await self._pause_for_basis(desired_block)
                                return
                        else:
                            await self._pause_for_basis(desired_block)
                            return
                    elif active_hold_block is None and active.price is not None:
                        # Active order is still valid within hysteresis band: hold FIFO or step
                        # up to clamped_px if it improves queue position without crossing gate.
                        if clamped_px is not None:
                            is_more_aggressive = (
                                clamped_px > active.price
                                if maker_leg.side == OrderSide.BUY
                                else clamped_px < active.price
                            )
                            if is_more_aggressive:
                                behind_top, _ = self._clamp_distances_bps(
                                    clamped_px, desired_price, maker_book, maker_leg.side
                                )
                                desired_price = (
                                    clamped_px if behind_top <= max_clamp_bps else active.price
                                )
                            else:
                                desired_price = active.price
                        else:
                            desired_price = active.price
                    else:
                        # Active order breached hysteresis band: retreat via amend if clamped limit
                        # is still meaningfully near top of book; otherwise cancel and pause.
                        if clamped_px is not None:
                            behind_top, _ = self._clamp_distances_bps(
                                clamped_px, desired_price, maker_book, maker_leg.side
                            )
                            if behind_top <= max_clamp_bps:
                                desired_price = clamped_px
                                force_amend_retreat = True
                            else:
                                await self._pause_for_basis(active_hold_block or desired_block)
                                return
                        else:
                            await self._pause_for_basis(active_hold_block or desired_block)
                            return
                elif (
                    active is not None
                    and active.price != desired_price
                    and active_hold_block is not None
                ):
                    force_amend_retreat = True
            elif not proposal.allowed_by_basis or desired_price is None:
                if desired_price is None:
                    await self._pause_for_basis(proposal.reason)
                    return
                limit_px = compute_basis_limit_price(
                    taker_book=taker_book,
                    maker_side=maker_leg.side,
                    min_acceptable_basis_bps=self.config.quoting.min_acceptable_basis_bps,
                    tick_size=self._maker_meta.tick_size,
                    maker_book=maker_book,
                    post_only=self.config.quoting.post_only,
                )
                clamped_px = (
                    (
                        min(desired_price, limit_px)
                        if maker_leg.side == OrderSide.BUY
                        else max(desired_price, limit_px)
                    )
                    if limit_px is not None
                    else None
                )
                active_valid = False
                if active is not None and active.price is not None and active.price > Decimal("0"):
                    if maker_leg.side == OrderSide.BUY and taker_book.best_bid is not None:
                        buy_p, sell_p = active.price, taker_book.best_bid.price
                        active_valid = (
                            compute_effective_basis_bps(
                                buy_leg_price=buy_p, sell_leg_price=sell_p
                            )
                            >= self.config.quoting.min_acceptable_basis_bps
                        )
                    elif maker_leg.side == OrderSide.SELL and taker_book.best_ask is not None:
                        buy_p, sell_p = taker_book.best_ask.price, active.price
                        active_valid = (
                            compute_effective_basis_bps(
                                buy_leg_price=buy_p, sell_leg_price=sell_p
                            )
                            >= self.config.quoting.min_acceptable_basis_bps
                        )

                if active is None:
                    if clamped_px is not None:
                        behind_top, shift = self._clamp_distances_bps(
                            clamped_px, desired_price, maker_book, maker_leg.side
                        )
                        if max(behind_top, shift) <= max_clamp_bps:
                            desired_price = clamped_px
                        else:
                            await self._pause_for_basis(proposal.reason)
                            return
                    else:
                        await self._pause_for_basis(proposal.reason)
                        return
                elif active_valid and active.price is not None:
                    if clamped_px is not None:
                        is_more_aggressive = (
                            clamped_px > active.price
                            if maker_leg.side == OrderSide.BUY
                            else clamped_px < active.price
                        )
                        if is_more_aggressive:
                            behind_top, _ = self._clamp_distances_bps(
                                clamped_px, desired_price, maker_book, maker_leg.side
                            )
                            desired_price = (
                                clamped_px if behind_top <= max_clamp_bps else active.price
                            )
                        else:
                            desired_price = active.price
                    else:
                        desired_price = active.price
                else:
                    if clamped_px is not None:
                        behind_top, _ = self._clamp_distances_bps(
                            clamped_px, desired_price, maker_book, maker_leg.side
                        )
                        if behind_top <= max_clamp_bps:
                            desired_price = clamped_px
                            force_amend_retreat = True
                        else:
                            await self._pause_for_basis(proposal.reason)
                            return
                    else:
                        await self._pause_for_basis(proposal.reason)
                        return

            self._last_quote_target_price = desired_price
            self._last_quote_allowed = True
            self._last_quote_reason = "ok"

            if self.fsm.state == TaskState.PAUSED_BASIS:
                await self._transition_to(TaskState.RUNNING, "basis_recovered")

            if self._risk_ledger and not await self._v2_maker_allowed(desired_price, now_ts):
                await self._cancel_active_maker_order()
                return
            if now_ts < self._post_only_retry_at:
                return
            if self._active_maker_order is None:
                # Extra guard: never place a second Maker order while another owned Maker is open/canceling/unknown
                if self._unresolved_maker_cids():
                    return
                slice_qty = self._compute_next_slice_qty_base(desired_price)
                if self._risk_ledger:
                    slice_qty = min(slice_qty, self._approved_remaining_base())
                    if self._approved_step:
                        slice_qty = truncate_to_step(slice_qty, self._approved_step)
                    if slice_qty < self._approved_min:
                        return
                if slice_qty <= Decimal("0"):
                    return
                await self._place_maker_order(desired_price, slice_qty, now_ts)
                return

            if (
                self._active_maker_order.status in {OrderStatus.CANCELING, OrderStatus.PENDING_NEW}
                or (self._unresolved_maker_cids() - {self._active_maker_order.client_order_id})
            ):
                return

            if (
                force_amend_retreat
                or (self._post_only_rejections and now_ts >= self._post_only_retry_at)
                or self.quoter.should_requote(
                    active_order=self._active_maker_order,
                    desired_price=desired_price,
                    now_ts_ms=now_ts,
                    last_requote_ts_ms=self._last_requote_ts_ms,
                    tick_size=self._maker_meta.tick_size,
                )
            ):
                await self._amend_or_replace_maker_order(desired_price, now_ts)

    async def _place_maker_order(
        self,
        price: Decimal,
        qty_base: Decimal,
        now_ts: int,
        *,
        force_market: bool = False,
    ) -> None:
        if self._stopping or await self._block_maker_on_hard_cap(self._get_ref_price() or price):
            return
        if now_ts < self._post_only_retry_at:
            return
        maker_leg = self.leg_plan.maker_leg
        cl_ord_id = f"{'mkm' if force_market else 'mkr'}{uuid.uuid4().hex[:20]}"
        if force_market:
            ord_type = OrderType.MARKET
            req_price: Decimal | None = None
        else:
            ord_type = OrderType.POST_ONLY if self.config.quoting.post_only else OrderType.LIMIT
            req_price = price
        req = OrderRequest(
            client_order_id=cl_ord_id,
            venue=self.gateway.capabilities.venue,
            symbol=maker_leg.symbol,
            inst_type=maker_leg.inst_type,
            side=maker_leg.side,
            order_type=ord_type,
            qty_base=qty_base,
            price=req_price,
            margin_mode=maker_leg.margin_mode,
            reduce_only=maker_leg.reduce_only,
            auto_borrow_repay=maker_leg.auto_borrow_repay,
            tag="arbmaker",
        )
        self._assert_close_order_invariants(req)
        if (
            self.config.task.action == ArbAction.OPEN
            and self._pre_order_risk_gate is not None
        ):
            gate_req = (
                req
                if req.price is not None
                else OrderRequest(
                    client_order_id=req.client_order_id,
                    venue=req.venue,
                    symbol=req.symbol,
                    inst_type=req.inst_type,
                    side=req.side,
                    order_type=req.order_type,
                    qty_base=req.qty_base,
                    price=price,
                    margin_mode=req.margin_mode,
                    reduce_only=req.reduce_only,
                    auto_borrow_repay=req.auto_borrow_repay,
                    tag=req.tag,
                )
            )
            allowed, gate_reason = await self._pre_order_risk_gate(gate_req)
            if not allowed:
                self._last_error = gate_reason
                self._record_event(
                    "warning",
                    "global_risk_blocked",
                    f"全局风控拦截新增挂单: {gate_reason}",
                )
                await self._enter_paused_risk(
                    f"global_risk_blocked: {gate_reason}",
                    notify_title="Arbitrage Paused (Global Risk Gate)",
                    detail=gate_reason,
                )
                return
        if self._risk_ledger:
            state = self._risk_ledger.snapshot()
            if (self._clock_ms() >= self._admitted_until
                    or state["revision"] != self._admission_revision
                    or not self._risk_ledger.has_owner(self.config.task.task_id)
                    or not self.gateway.ws.trading_streams_ready):
                return
        if self._stopping:
            return
        rec = await self._register_order_intent(
            req,
            leg_type=maker_leg.leg_type,
            leg_role=LegRole.MAKER,
            purpose=OrderPurpose.MAKER,
        )
        # Intent persistence may yield to a newer book. Never submit on a stale approval.
        premium_block = None if self._force_market_mode else self._premium_block(price, qty_base)
        if self._stopping or await self._block_maker_on_hard_cap(self._get_ref_price() or price) or premium_block:
            rec.submission_unknown = False
            rec.order.status = OrderStatus.REJECTED
            self._terminal_order_ids.add(req.client_order_id)
            self.reconciler.mark_order_settled(req.client_order_id)
            await self._persist_order_record(rec)
            if premium_block and not self._stopping:
                await self._pause_for_basis(premium_block)
            return
        try:
            order_state = await self.gateway.place_order(req)
            self._post_only_rejections = 0
            self._post_only_retry_at = 0
            self.risk_guard.record_api_success()
            self._consecutive_api_pause_cycles = 0
            self._last_error = None
            self._last_requote_ts_ms = now_ts
            merged = self._merge_order_state_into_owned(
                rec, order_state, submission_unknown=False
            )
            self.reconciler.mark_order_known(
                merged.client_order_id, merged.exchange_order_id
            )
            if merged.filled_qty_base > Decimal("0"):
                taker_ref = self._get_taker_ref_price()
                self.accumulator.apply_order_snapshot(
                    merged,
                    leg_type=maker_leg.leg_type,
                    leg_role=LegRole.MAKER,
                    purpose=OrderPurpose.MAKER,
                    ref_price=taker_ref,
                    ref_leg=(
                        LegRole.TAKER
                        if taker_ref is not None and taker_ref > Decimal("0")
                        else None
                    ),
                )
            if merged.status.is_terminal:
                self._terminal_order_ids.add(merged.client_order_id)
                self.reconciler.mark_order_settled(merged.client_order_id)
                self._active_maker_order = None
            elif req.client_order_id not in self._terminal_order_ids:
                self._active_maker_order = merged
            self._record_event(
                "info",
                "maker_place",
                (
                    f"市价对冲主腿 {maker_leg.side.value.upper()} {maker_leg.symbol} x {merged.qty_base} (参考价 {price})"
                    if force_market
                    else f"挂 Maker {maker_leg.side.value.upper()} {maker_leg.symbol} @ {merged.price} x {merged.qty_base}"
                ),
            )
            self._trip_hard_exposure_cap(price)
            if self._hard_cap_breached or (self._stopping and not merged.status.is_terminal):
                await self._best_effort_cancel_active_maker_unlocked()
            await self._persist_order_record(rec)
            if merged.filled_qty_base > Decimal("0") or merged.status.is_terminal:
                self._wake_event.set()
        except PostOnlyRejectedError as exc:
            logger.debug(f"Maker Post-Only rejected at {price}: {exc}")
            self._schedule_post_only_retry(now_ts)
            self._record_event(
                "warning",
                "post_only_reject",
                f"Post-Only 拒单 @ {price} (冷却等待重报)",
            )
            rec.submission_unknown = False
            rec.order.status = OrderStatus.REJECTED
            rec.order.updated_ts_ms = self._clock_ms()
            self._terminal_order_ids.add(req.client_order_id)
            self.reconciler.mark_order_settled(req.client_order_id)
            await self._persist_order_record(rec)
        except GatewayError as exc:
            if exc.outcome_unknown:
                await self._handle_maker_unknown_submission(rec, now_ts, exc)
                return
            self._last_error = str(exc)
            rec.submission_unknown = False
            rec.order.status = OrderStatus.FAILED
            rec.order.updated_ts_ms = self._clock_ms()
            self._terminal_order_ids.add(req.client_order_id)
            self.reconciler.mark_order_settled(req.client_order_id)
            await self._persist_order_record(rec)
            await self._handle_api_error(exc, holds_quote_lock=True)

    async def _handle_maker_unknown_submission(
        self, rec: PersistedOrderRecord, now_ts: int, exc: GatewayError
    ) -> None:
        cid = rec.order.client_order_id
        # If WS already confirmed the order while HTTP timed out, accept WS state!
        if rec.order.status != OrderStatus.PENDING_NEW or rec.order.exchange_order_id:
            rec.submission_unknown = False
            self.reconciler.mark_order_known(cid, rec.order.exchange_order_id)
            if not rec.order.status.is_terminal and cid not in self._terminal_order_ids:
                self._active_maker_order = rec.order
            await self._persist_order_record(rec)
            return

        rec.submission_unknown = True
        rec.order.updated_ts_ms = self._clock_ms()
        self.reconciler.mark_order_unknown(cid)
        await self._persist_order_record(rec)
        self._last_requote_ts_ms = now_ts

        # Immediately probe original clOrdId once before pausing
        _, updated, _ = await self.reconciler.reconcile_tracked_orders(only_cids={cid})
        if updated:
            found = rec.order
            if not found.status.is_terminal and cid not in self._terminal_order_ids:
                self._active_maker_order = found
            return

        logger.warning(
            f"Maker order {cid} submission outcome unknown ({exc}); pausing new quotes to verify."
        )
        await self._enter_paused_risk(
            "maker_submission_outcome_unknown",
            notify_title="Arbitrage Paused (Maker Outcome Unknown)",
            detail=str(exc),
        )

    async def _amend_or_replace_maker_order(
        self, desired_price: Decimal, now_ts: int
    ) -> None:
        if self._stopping or await self._block_maker_on_hard_cap(self._get_ref_price() or desired_price):
            return
        if now_ts < self._post_only_retry_at:
            return
        active = self._active_maker_order
        if active is None:
            return
        maker_leg = self.leg_plan.maker_leg
        rec = self._owned_orders.get(active.client_order_id)

        new_qty_base = None
        if self._risk_ledger:
            if not self._online_admission_valid(self._clock_ms()):
                await self._cancel_active_maker_order()
                return
            remaining = min(active.remaining_qty_base, self._approved_remaining_base())
            budget = self._batch_remaining_usdt()
            remaining = min(remaining, budget / desired_price)
            if self._approved_step:
                remaining = truncate_to_step(remaining, self._approved_step)
            minimum_base = (exchange_size_to_base_qty(self._maker_meta.min_size, self._maker_meta)
                            if self._maker_meta is not None else Decimal("0"))
            if remaining <= Decimal("0") or remaining < max(minimum_base, self._approved_min):
                self._admitted_until = 0
                await self._cancel_active_maker_order()
                return
            if remaining < active.remaining_qty_base:
                new_qty_base = active.filled_qty_base + remaining

        if desired_price == active.price and new_qty_base is None:
            self._post_only_rejections = 0
            self._post_only_retry_at = 0
            return

        reason = self._premium_block(desired_price, active.remaining_qty_base)
        if reason:
            await self._pause_for_basis(reason)
            return
        if self.gateway.capabilities.supports_native_amend:
            amend_req = AmendOrderRequest(
                venue=self.gateway.capabilities.venue,
                symbol=maker_leg.symbol,
                inst_type=maker_leg.inst_type,
                client_order_id=active.client_order_id,
                exchange_order_id=active.exchange_order_id or None,
                new_price=desired_price,
                new_qty_base=new_qty_base,
                side=active.side,
            )
            prev_price = active.price
            try:
                amended = await self.gateway.amend_order(amend_req)
                self._post_only_rejections = 0
                self._post_only_retry_at = 0
                self.risk_guard.record_api_success()
                self._consecutive_api_pause_cycles = 0
                self._last_error = None
                self._last_requote_ts_ms = now_ts
                current = self._active_maker_order
                if (
                    current is None
                    or amended.client_order_id in self._terminal_order_ids
                    or amended.status.is_terminal
                ):
                    self._active_maker_order = None
                else:
                    if rec is not None:
                        amended = self._merge_order_state_into_owned(
                            rec, amended, submission_unknown=False
                        )
                        if amended.filled_qty_base > Decimal("0"):
                            taker_ref = self._get_taker_ref_price()
                            self.accumulator.apply_order_snapshot(
                                amended,
                                leg_type=rec.leg_type,
                                leg_role=rec.leg_role,
                                purpose=rec.purpose,
                                ref_price=taker_ref,
                                ref_leg=(
                                    LegRole.TAKER
                                    if taker_ref is not None and taker_ref > Decimal("0")
                                    else None
                                ),
                            )
                        self._trip_hard_exposure_cap(desired_price)
                        await self._persist_order_record(rec)
                    else:
                        if current.filled_qty_base > amended.filled_qty_base:
                            amended.filled_qty_base = current.filled_qty_base
                            amended.avg_fill_price = current.avg_fill_price
                            amended.fee_paid = current.fee_paid
                            amended.fee_ccy = current.fee_ccy
                            amended.status = current.status
                        amended.created_ts_ms = min(active.created_ts_ms, current.created_ts_ms)
                    self._active_maker_order = amended
                self._trip_hard_exposure_cap(desired_price)
                if self._hard_cap_breached:
                    await self._best_effort_cancel_active_maker_unlocked()
                self._record_event(
                    "info",
                    "maker_amend",
                    f"改单追盘口 {prev_price} -> {desired_price}",
                )
                return
            except PostOnlyRejectedError as exc:
                logger.debug(f"Amend Post-Only rejected at {desired_price}: {exc}")
                self._schedule_post_only_retry(now_ts)
                self._record_event(
                    "warning",
                    "post_only_reject",
                    f"改单 Post-Only 拒单 @ {desired_price}",
                )
                return
            except OrderNotFoundError:
                if rec is None:
                    self._active_maker_order = None
                    return
                await self.reconciler.reconcile_tracked_orders(
                    only_cids={active.client_order_id}
                )
                if (
                    rec.submission_unknown
                    and not rec.order.status.is_terminal
                    and self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS, TaskState.HEDGING}
                ):
                    await self._enter_paused_risk(
                        "maker_order_not_found_on_amend",
                        notify_title="Arbitrage Paused (Maker Order Unconfirmed)",
                    )
                return
            except GatewayError as exc:
                self._last_error = str(exc)
                await self._handle_api_error(exc, holds_quote_lock=True)
                return

        # Non-native amend fallback: cancel and re-place on next cycle
        await self._cancel_active_maker_order()

    async def _mark_order_canceling(self, rec: PersistedOrderRecord) -> None:
        cid = rec.order.client_order_id
        if rec.order.status.is_terminal or cid in self._terminal_order_ids:
            return
        rec.order.status = OrderStatus.CANCELING
        rec.order.updated_ts_ms = self._clock_ms()
        if (
            self._active_maker_order is not None
            and self._active_maker_order.client_order_id == cid
        ):
            self._active_maker_order = rec.order
        await self._persist_order_record(rec)

    async def _cancel_active_maker_order(self) -> None:
        active = self._active_maker_order
        if (
            active is None
            or active.status == OrderStatus.CANCELING
            or active.client_order_id in self._maker_cancel_pending
            or active.order_type == OrderType.MARKET
        ):
            return
        maker_leg = self.leg_plan.maker_leg
        rec = self._owned_orders.get(active.client_order_id)
        self._maker_cancel_pending.add(active.client_order_id)
        try:
            ok = await self.gateway.cancel_order(
                maker_leg.symbol,
                maker_leg.inst_type,
                client_order_id=active.client_order_id,
                exchange_order_id=active.exchange_order_id or None,
            )
            self.risk_guard.record_api_success()
            self._consecutive_api_pause_cycles = 0
            if ok:
                self._record_event(
                    "info",
                    "maker_cancel",
                    f"撤销 Maker 单 @ {active.price}",
                )
                if rec is not None:
                    await self._mark_order_canceling(rec)
                else:
                    active.status = OrderStatus.CANCELING
            elif rec is not None:
                await self.reconciler.reconcile_tracked_orders(
                    only_cids={active.client_order_id}
                )
        except OrderNotFoundError:
            if rec is None:
                self._terminal_order_ids.add(active.client_order_id)
                self._active_maker_order = None
                return
            await self.reconciler.reconcile_tracked_orders(
                only_cids={active.client_order_id}
            )
            if (
                rec.submission_unknown
                and not rec.order.status.is_terminal
                and self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS, TaskState.HEDGING}
            ):
                await self._enter_paused_risk(
                    "maker_order_not_found_on_cancel",
                    notify_title="Arbitrage Paused (Maker Cancel Unconfirmed)",
                )
        except GatewayError as exc:
            await self._handle_api_error(exc, holds_quote_lock=True)
        finally:
            self._maker_cancel_pending.discard(active.client_order_id)

    async def _cancel_owned_orders(
        self,
        *,
        purpose: OrderPurpose | None = None,
        include_canceling: bool = False,
    ) -> int:
        """
        Cancel only open orders belonging to this task (`_owned_orders`), never calling `cancel_all_orders`.
        """
        candidates: dict[str, PersistedOrderRecord] = {}
        for cid, rec in self._owned_orders.items():
            if purpose is not None and rec.purpose != purpose:
                continue
            if not include_canceling and rec.order.status == OrderStatus.CANCELING:
                continue
            if not rec.order.status.is_terminal or rec.submission_unknown:
                candidates[cid] = rec

        # Also check REST open orders on the target leg, filtering strictly by owned IDs
        target_legs = (
            [self.leg_plan.maker_leg]
            if purpose == OrderPurpose.MAKER
            else (
                [self.leg_plan.taker_leg]
                if purpose == OrderPurpose.TAKER
                else [self.leg_plan.maker_leg, self.leg_plan.taker_leg]
            )
        )
        for leg in target_legs:
            try:
                open_orders = await self.gateway.get_open_orders(leg.symbol, leg.inst_type)
            except Exception:
                continue
            for open_ord in open_orders:
                rec = self._lookup_owned_order(
                    open_ord.client_order_id, open_ord.exchange_order_id
                )
                if rec is None:
                    continue
                if purpose is not None and rec.purpose != purpose:
                    continue
                if not include_canceling and rec.order.status == OrderStatus.CANCELING:
                    continue
                self._merge_order_state_into_owned(rec, open_ord, submission_unknown=False)
                candidates[rec.order.client_order_id] = rec

        canceled_count = 0
        for cid, rec in candidates.items():
            if cid in self._maker_cancel_pending:
                continue
            # Never cancel or fabricate terminal status while submission/existence is unconfirmed
            if rec.submission_unknown or self._lacks_authoritative_acceptance(rec):
                continue
            # Do not attempt to cancel MARKET orders; verify via get_order/WS instead
            if rec.order.order_type == OrderType.MARKET:
                continue

            self._maker_cancel_pending.add(cid)
            try:
                ok = await self.gateway.cancel_order(
                    rec.order.symbol,
                    rec.order.inst_type,
                    client_order_id=cid or None,
                    exchange_order_id=rec.order.exchange_order_id or None,
                )
                if not ok:
                    continue

                await self._mark_order_canceling(rec)
                canceled_count += 1
            except OrderNotFoundError:
                await self.reconciler.reconcile_tracked_orders(only_cids={cid})
            except GatewayError as exc:
                logger.warning(f"Failed canceling owned order {cid}: {exc}")
            finally:
                self._maker_cancel_pending.discard(cid)
        return canceled_count

    async def _evaluate_and_hedge(self, *, is_tail_sweep: bool) -> bool:
        async with self._hedge_lock:
            if self.fsm.is_terminal or self.hedger is None or self._taker_meta is None:
                return False
            if self._has_unknown_orders():
                return False

            taker_ref = self._get_taker_ref_price()
            maker_ref = self._get_maker_ref_price()
            if taker_ref is not None and taker_ref > Decimal("0"):
                eval_price = taker_ref
                eval_leg: LegRole | None = LegRole.TAKER
                fallback_same_leg = maker_ref
            elif maker_ref is not None and maker_ref > Decimal("0"):
                eval_price = maker_ref
                eval_leg = LegRole.MAKER
                fallback_same_leg = None
            else:
                ref_price = self._get_ref_price()
                if ref_price is None or ref_price <= Decimal("0"):
                    return False
                eval_price = ref_price
                eval_leg = None
                fallback_same_leg = None

            decision = self.accumulator.evaluate_hedge(
                taker_meta=self._taker_meta,
                mark_or_mid_price=eval_price,
                now_ts_ms=self._clock_ms(),
                is_tail_sweep=is_tail_sweep,
                price_leg=eval_leg,
                fallback_same_leg_price=fallback_same_leg,
            )
            if not decision.should_hedge or decision.hedge_qty_base <= Decimal("0"):
                return False

            taker_book = self.get_book_for_leg(self.leg_plan.taker_leg)
            entered_hedging = False
            if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
                await self._transition_to(TaskState.HEDGING, decision.reason.value)
                entered_hedging = True

            try:
                self._record_event(
                    "info",
                    "taker_hedge",
                    f"触发 Taker 对冲 ({decision.reason.value}): {self.leg_plan.taker_leg.side.value.upper()} {decision.hedge_qty_base}",
                )
                submit_ts = self._clock_ms()
                maker_fill_ts = self._last_maker_fill_ts_ms or submit_ts
                exp_taker_px = Decimal("0")
                if taker_book is not None:
                    if self.leg_plan.taker_leg.side.value == "buy" and taker_book.best_ask is not None:
                        exp_taker_px = taker_book.best_ask.price
                    elif self.leg_plan.taker_leg.side.value == "sell" and taker_book.best_bid is not None:
                        exp_taker_px = taker_book.best_bid.price
                self.hedge_tracker.observe_unhedged_usdt(decision.unhedged_notional_usdt)

                taker_order = await self.hedger.execute_hedge(
                    qty_base=decision.hedge_qty_base,
                    taker_book=taker_book,
                    force_market=self._force_market_mode,
                    ref_price=eval_price,
                )
                if taker_order.qty_base < decision.hedge_qty_base:
                    self._wake_event.set()
                self._taker_submit_meta[taker_order.client_order_id] = (
                    maker_fill_ts, submit_ts, exp_taker_px, decision.unhedged_notional_usdt,
                )
                # A terminal WS push can beat the HTTP acknowledgement. Use the
                # merged state so that race cannot strand metrics or revive a hedge.
                rec = self._lookup_owned_order(taker_order.client_order_id, taker_order.exchange_order_id)
                latest = rec.order if rec is not None else taker_order
                if latest.status.is_terminal:
                    await self._record_taker_completion(latest)
                self.risk_guard.record_api_success()
                self._consecutive_api_pause_cycles = 0
                self._last_error = None
            except OrderOutcomeUnknownError as exc:
                logger.warning(f"Taker hedge outcome unknown: {exc}")
                async with self._quote_lock:
                    await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
                await self._enter_paused_risk(
                    "taker_submission_outcome_unknown",
                    notify_title="Arbitrage Paused (Taker Outcome Unknown)",
                    detail=str(exc),
                )
                return False
            except LeggingEmergencyError as exc:
                await self._handle_emergency(str(exc))
                return False

            if entered_hedging and self.fsm.state == TaskState.HEDGING:
                await self._transition_to(TaskState.RUNNING, "hedge_dispatched")
            return True

    async def _advance_tail_sweep(self) -> None:
        """
        Advance `TAIL_SWEEPING` non-blockingly across main-loop iterations.
        Transitions to `COMPLETED` ONLY when:
        1. Maker target is reached AND all task-owned Maker orders are confirmed terminal.
        2. Zero task-owned orders have unknown submission outcome or remain open/in-flight.
        3. Confirmed net exposure is strictly below the Taker minimum orderable size.
        """
        if self.fsm.is_terminal or self._done_event.is_set() or self._taker_meta is None:
            return
        if self.fsm.state != TaskState.TAIL_SWEEPING:
            return

        now_ts = self._clock_ms()
        now_mono = asyncio.get_running_loop().time()
        if self._tail_sweep_wait_start_ts_ms is None:
            self._tail_sweep_wait_start_ts_ms = now_ts
        if self._tail_sweep_wait_start_mono is None:
            self._tail_sweep_wait_start_mono = now_mono

        elapsed_sec = max(
            (now_ts - self._tail_sweep_wait_start_ts_ms) / 1000.0,
            now_mono - self._tail_sweep_wait_start_mono,
        )

        # 1. Cancel any remaining task-owned Maker orders & verify Maker termination
        if self._active_maker_order is not None or self._unresolved_maker_cids():
            async with self._quote_lock:
                await self._cancel_active_maker_order()
                await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
            unresolved_makers = self._unresolved_maker_cids()
            if unresolved_makers:
                await self.reconciler.reconcile_tracked_orders(only_cids=unresolved_makers)
                if self._unresolved_maker_cids():
                    if elapsed_sec >= self.tail_sweep_wait_timeout_sec:
                        await self._enter_paused_risk(
                            "tail_sweep_unconfirmed_maker",
                            notify_title="Tail Sweep Paused (Unconfirmed Maker Order)",
                        )
                    return

        # 2. If Taker orders are still in-flight or unknown, wait non-blockingly / verify via REST
        unresolved_takers = self._unresolved_taker_cids()
        if unresolved_takers or self._has_unknown_orders():
            stale_cids = set(
                self.accumulator.stale_in_flight_order_ids(
                    now_ts, int(self.in_flight_stale_sec * 1000)
                )
            )
            if (
                elapsed_sec >= self.tail_sweep_wait_timeout_sec
                or stale_cids
                or self._has_unknown_orders()
            ):
                await self.reconciler.reconcile_tracked_orders(
                    only_cids=unresolved_takers | self._unknown_order_cids()
                )
                unresolved_takers = self._unresolved_taker_cids()

            if unresolved_takers or self._has_unknown_orders():
                if elapsed_sec >= self.tail_sweep_wait_timeout_sec:
                    logger.warning(
                        f"Tail sweep timed out waiting for unconfirmed/in-flight orders "
                        f"{sorted(unresolved_takers | self._unknown_order_cids())}; "
                        "entering PAUSED_RISK instead of COMPLETED."
                    )
                    await self._enter_paused_risk(
                        "tail_sweep_unconfirmed_orders",
                        notify_title="Tail Sweep Paused (Unconfirmed Taker Orders)",
                    )
                return

        # 3. Evaluate confirmed net exposure (no unknown/in-flight orders remain)
        ref_price = self._get_ref_price()
        if ref_price is None or ref_price <= Decimal("0"):
            return

        confirmed = self.accumulator.confirmed_net_exposure_base
        _, orderable_confirmed = base_qty_to_exchange_size(
            abs(confirmed),
            self._taker_meta,
            strict_min_check=False,
            ref_price=ref_price,
        )

        if orderable_confirmed > Decimal("0"):
            decision = self.accumulator.evaluate_hedge(
                taker_meta=self._taker_meta,
                mark_or_mid_price=ref_price,
                now_ts_ms=now_ts,
                is_tail_sweep=True,
            )
            if decision.should_hedge and decision.hedge_qty_base > Decimal("0"):
                prev_confirmed = confirmed
                dispatched = await self._evaluate_and_hedge(is_tail_sweep=True)
                if not dispatched:
                    return
                self._tail_sweep_wait_start_ts_ms = self._clock_ms()
                self._tail_sweep_wait_start_mono = asyncio.get_running_loop().time()
                if (
                    not self._unresolved_taker_cids()
                    and self.accumulator.confirmed_net_exposure_base == prev_confirmed
                ):
                    self._tail_sweep_zero_fill_attempts += 1
                    if self._tail_sweep_zero_fill_attempts >= 5:
                        await self._enter_paused_risk(
                            "tail_sweep_ioc_unfilled",
                            notify_title="Tail Sweep Paused (IOC Unfilled)",
                        )
                else:
                    self._tail_sweep_zero_fill_attempts = 0
                return

            # Opposite-direction over-hedge >= 1 min_size cannot be ignored as COMPLETED
            await self._handle_emergency(
                f"tail_sweep_opposite_exposure={confirmed} exceeds min_order_size"
            )
            return

        # 4. All completion gates passed!
        if (
            self.fsm.state == TaskState.TAIL_SWEEPING
            and not self._unresolved_maker_cids()
            and not self._unresolved_taker_cids()
            and not self._has_unknown_orders()
            and self.accumulator.in_flight_hedge_qty_base == Decimal("0")
        ):
            if not self.config.task.is_target_filled(
                self._maker_target_filled_base(),
                self.accumulator.maker_filled_notional_usdt,
            ):
                reason = self._tail_exit_reason or "收尾已结束，但目标尚未完成"
                await self._transition_to(TaskState.HALTED, reason)
                # Only this branch passed every settlement gate, including unknown orders.
                self.settled_below_minimum = self._state_metadata.get("remainder_below_minimum") is True
                await self._notify(
                    "Arbitrage Task Stopped Before Target",
                    f"任务 {self.config.task.task_id} 未完成目标：{reason}；"
                    f"Maker成交={self.accumulator.gross_maker_filled_base}，"
                    f"成交额={self.accumulator.maker_filled_notional_usdt} USDT",
                    AlertSeverity.WARNING,
                )
                self._done_event.set()
                return
            await self._transition_to(TaskState.COMPLETED, "tail_sweep_completed")
            msg = (
                f"Task {self.config.task.task_id} completed. "
                f"MakerFilled={self.accumulator.gross_maker_filled_base}, "
                f"NetDelta={self.accumulator.confirmed_net_exposure_base}"
            )
            if self.config.task.action == ArbAction.OPEN:
                locked = compute_locked_entry_basis(
                    direction=self.config.task.direction,
                    maker_leg=self.config.task.maker_leg,
                    symbol_base=self.config.task.symbol_base,
                    gross_maker_filled_base=self.accumulator.gross_maker_filled_base,
                    maker_filled_notional_usdt=self.accumulator.maker_filled_notional_usdt,
                    gross_taker_filled_base=self.accumulator.gross_taker_filled_base,
                    taker_filled_notional_usdt=self.accumulator.taker_filled_notional_usdt,
                    maker_net_base=abs(self.accumulator._maker_signed_base),
                    taker_net_base=abs(self.accumulator._taker_signed_base),
                    total_fees_by_ccy=self.accumulator.total_fees_by_ccy,
                )
                msg += f"\n{format_locked_entry_basis_line(locked)}"
            await self._notify(
                "Arbitrage Task Completed",
                msg,
                AlertSeverity.INFO,
            )
            self._done_event.set()

    async def _await_in_flight_hedges(self, *, timeout_sec: float) -> None:
        deadline = asyncio.get_running_loop().time() + timeout_sec
        while self.accumulator.in_flight_hedge_qty_base > Decimal("0"):
            if asyncio.get_running_loop().time() >= deadline:
                logger.warning(
                    "Timed out waiting for in-flight Taker hedges to settle: "
                    f"{self.accumulator.in_flight_hedge_qty_base}"
                )
                return
            await asyncio.sleep(0.01)

    def _is_hard_exposure_cap_touched(self, ref_price: Decimal | None) -> bool:
        if self._hard_cap_breached or self._emergency_triggered:
            return True
        if ref_price is None or ref_price <= Decimal("0"):
            return False
        cap = self.config.risk.hard_max_unhedged_usdt
        return (abs(self.accumulator.confirmed_net_exposure_base) * ref_price >= cap
                or abs(self.accumulator.projected_unhedged_signed_base) * ref_price >= cap)

    def _trip_hard_exposure_cap(self, fallback_price: Decimal | None = None) -> bool:
        price = self._get_ref_price() or fallback_price or self._last_fill_price
        if not self._is_hard_exposure_cap_touched(price):
            return False
        self._hard_cap_breached = True
        if self._hard_cap_reason is None:
            self._hard_cap_reason = (
                f"hard_exposure_cap_touched: confirmed={self.accumulator.confirmed_net_exposure_base}, "
                f"projected={self.accumulator.projected_unhedged_signed_base}, price={price}, "
                f"hard_max={self.config.risk.hard_max_unhedged_usdt} USDT"
            )
        self._wake_event.set()
        if self._hard_cap_cancel_job is None or self._hard_cap_cancel_job.done():
            self._hard_cap_cancel_job = asyncio.create_task(
                self._best_effort_cancel_active_maker_unlocked(), name="hard-cap-cancel-makers",
            )
        return True

    async def _block_maker_on_hard_cap(self, price: Decimal | None) -> bool:
        if not self._trip_hard_exposure_cap(price):
            return False
        await self._best_effort_cancel_active_maker_unlocked()
        return True

    def _schedule_post_only_retry(self, now: int) -> None:
        self._post_only_rejections += 1
        delay = 40 if self._post_only_rejections <= 2 else self.config.quoting.min_requote_interval_ms
        self._last_requote_ts_ms = now
        self._post_only_retry_at = now + delay
        self._wake_event.set()
        # The immediate wake may precede the short debounce; wake again at its edge.
        asyncio.get_running_loop().call_later(delay / 1000, self._wake_event.set)

    async def _check_runtime_exposure_guard(self) -> None:
        if self.fsm.is_terminal or self._emergency_triggered:
            return
        if self._hard_cap_breached:
            await self._handle_emergency(self._hard_cap_reason or "hard_exposure_cap_touched")
            return
        ref_price = self._get_ref_price()
        if ref_price is None or ref_price <= Decimal("0"):
            return
        snap = self.accumulator.snapshot()
        confirmed_notional = abs(snap.confirmed_net_exposure_base) * ref_price
        projected_notional = abs(snap.projected_unhedged_signed_base) * ref_price
        verdict = self.risk_guard.check_exposure(
            projected_notional,
            confirmed_abs_notional_usdt=confirmed_notional,
        )
        if not verdict.passed and verdict.should_halt:
            self._trip_hard_exposure_cap(ref_price)
            await self._handle_emergency(verdict.reason)

    async def _enter_paused_risk(
        self,
        reason: str,
        *,
        notify_title: str,
        detail: str | None = None,
    ) -> None:
        if self.fsm.is_terminal or self.fsm.state == TaskState.PAUSED_RISK:
            return
        if self.fsm.state in {
            TaskState.PRE_CHECKING,
            TaskState.RUNNING,
            TaskState.HEDGING,
            TaskState.PAUSED_BASIS,
            TaskState.TAIL_SWEEPING,
        }:
            effective_error = detail or self._last_error
            if effective_error:
                self._last_error = effective_error
            paused_meta: dict[str, Any] = {"state_reason": reason}
            if effective_error:
                paused_meta["last_error"] = effective_error
            await self._transition_to(TaskState.PAUSED_RISK, reason, metadata=paused_meta)
            self._risk_recovery_attempts = 0
            self._unknown_verify_attempts = 0
            self._paused_for_unknown_orders = self._has_unknown_orders() or bool(
                self._unresolved_taker_cids()
            )
            self._next_risk_recovery_ts_ms = self._clock_ms() + int(
                self.risk_recovery_backoff_sec * 1000
            )
            await self._best_effort_cancel_active_maker_unlocked()
            notify_msg = f"Task {self.config.task.task_id} paused: {reason}"
            if effective_error:
                notify_msg = f"{notify_msg} ({effective_error})"
            await self._notify(
                notify_title,
                notify_msg,
                AlertSeverity.WARNING,
            )

    async def _handle_api_error(
        self, exc: GatewayError, *, holds_quote_lock: bool = False
    ) -> None:
        logger.warning(f"Gateway API error in task {self.config.task.task_id}: {exc}")
        self._last_error = str(exc)
        self._record_event("error", "api_error", str(exc))
        if isinstance(exc, PermissionDeniedError):
            logger.error(
                f"Non-recoverable permission/auth error in task {self.config.task.task_id}: "
                f"{exc}; halting immediately."
            )
            await self._handle_emergency(
                f"permission_denied: {exc}",
                holds_quote_lock=holds_quote_lock,
            )
            return

        verdict = self.risk_guard.record_api_error()
        if not verdict.passed and verdict.should_pause and not self.fsm.is_terminal:
            if self.fsm.state in {TaskState.RUNNING, TaskState.HEDGING, TaskState.PAUSED_BASIS}:
                self._consecutive_api_pause_cycles += 1
                if self._consecutive_api_pause_cycles >= self.max_consecutive_api_pause_cycles:
                    await self._handle_emergency(
                        f"repeated_api_errors_exhausted ({self._consecutive_api_pause_cycles} cycles): {exc}",
                        holds_quote_lock=holds_quote_lock,
                    )
                    return
                await self._enter_paused_risk(
                    verdict.reason,
                    notify_title="Arbitrage Paused (API Errors)",
                    detail=str(exc),
                )

    async def _best_effort_cancel_active_maker_unlocked(self) -> None:
        """Bypass execution/quote locks and REST discovery; cancel every known Maker."""
        candidates = {
            cid: rec.order for cid, rec in self._owned_orders.items()
            if rec.purpose == OrderPurpose.MAKER and not rec.order.status.is_terminal
        }
        active = self._active_maker_order
        if active is not None and not active.status.is_terminal:
            candidates[active.client_order_id] = active

        async def cancel(order: OrderState) -> None:
            cid = order.client_order_id
            if (cid in self._maker_cancel_pending or order.status == OrderStatus.CANCELING
                    or order.order_type == OrderType.MARKET):
                return
            self._maker_cancel_pending.add(cid)
            try:
                ok = await self.gateway.cancel_order(
                    order.symbol, order.inst_type, client_order_id=cid,
                    exchange_order_id=order.exchange_order_id or None,
                )
                if ok:
                    rec = self._owned_orders.get(cid)
                    if rec is not None:
                        await self._mark_order_canceling(rec)
                    else:
                        order.status = OrderStatus.CANCELING
            except Exception as exc:
                logger.warning("Maker bypass cancel failed for {}: {}", cid, exc)
            finally:
                self._maker_cancel_pending.discard(cid)

        await asyncio.gather(*(cancel(order) for order in candidates.values()))

    async def _attempt_risk_recovery(self) -> None:
        """Probe gateway health & verify any unconfirmed/stale orders while in `PAUSED_RISK`."""
        if self.fsm.state != TaskState.PAUSED_RISK or self.fsm.is_terminal:
            return
        now_ts = self._clock_ms()
        if now_ts < self._next_risk_recovery_ts_ms:
            return

        self._risk_recovery_attempts += 1
        try:
            health = await self.gateway.get_account_health()
        except Exception as exc:
            self._last_error = str(exc)
            self._record_event("error", "risk_recovery", str(exc))
            if isinstance(exc, PermissionDeniedError):
                await self._handle_emergency(f"permission_denied: {exc}")
                return
            logger.warning(
                f"Risk recovery probe {self._risk_recovery_attempts}/"
                f"{self.max_risk_recovery_attempts} failed for {self.config.task.task_id}: {exc}"
            )
            if self._risk_recovery_attempts >= self.max_risk_recovery_attempts:
                await self._handle_emergency(f"risk_recovery_exhausted: {exc}")
            else:
                self._next_risk_recovery_ts_ms = self._clock_ms() + int(
                    self.risk_recovery_backoff_sec * 1000 * self._risk_recovery_attempts
                )
            return

        verdict = self.risk_guard.check_account_health(health)
        if not verdict.passed and verdict.should_halt:
            await self._handle_emergency(verdict.reason)
            return

        # Actively verify any unknown or stale orders via REST before resuming
        check_cids = (
            self._unknown_order_cids()
            | set(
                self.accumulator.stale_in_flight_order_ids(
                    now_ts, int(self.in_flight_stale_sec * 1000)
                )
            )
            | self._unresolved_maker_cids()
            | self._unresolved_taker_cids()
        )
        if check_cids:
            await self.reconciler.reconcile_tracked_orders(only_cids=check_cids)
            await self._check_runtime_exposure_guard()
            if self.fsm.is_terminal or self.fsm.state != TaskState.PAUSED_RISK:
                return

        if self._has_unknown_orders() or self._has_stale_in_flight_orders(self._clock_ms()):
            self._unknown_verify_attempts += 1
            if self._unknown_verify_attempts >= self.max_unknown_order_verify_attempts:
                await self._handle_emergency("unconfirmed_order_verification_exhausted")
            else:
                self._next_risk_recovery_ts_ms = self._clock_ms() + int(
                    self.risk_recovery_backoff_sec * 1000
                )
            return

        if self._paused_for_ws_disconnect:
            self._next_risk_recovery_ts_ms = self._clock_ms() + int(
                self.risk_recovery_backoff_sec * 1000
            )
            return

        if self._ws_reconnected_needs_reconcile:
            await self.reconciler.reconcile_once(now_ts_ms=now_ts)
            self._ws_reconnected_needs_reconcile = False

        # Cancel any Maker orders discovered open during verification if target is reached
        if self._is_maker_target_reached() and self._unresolved_maker_cids():
            async with self._quote_lock:
                await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)

        self.risk_guard.record_api_success()
        self._risk_recovery_attempts = 0
        self._unknown_verify_attempts = 0
        self._paused_for_unknown_orders = False

        if self._is_maker_target_reached():
            self._tail_sweep_wait_start_ts_ms = None
            self._tail_sweep_wait_start_mono = None
            await self._transition_to(TaskState.TAIL_SWEEPING, "risk_recovered_to_tail_sweep")
        else:
            await self._transition_to(TaskState.RUNNING, "risk_recovered")
            await self._notify(
                "Arbitrage Resumed",
                f"Task {self.config.task.task_id} recovered from PAUSED_RISK",
                AlertSeverity.INFO,
            )

    async def _run_periodic_checks_if_due(self) -> bool:
        """Periodically reconcile positions via REST and check unified account margin ratio.

        Both are read in the background, because a hedge must not wait for a slow reply. They
        are judged here, between two steps, when no order is on its way that a query may miss.
        """
        now_ts = self._clock_ms()
        interval_ms = int(self.config.system.reconcile_interval_sec * 1000)
        job = self._account_read_job
        if job is None:
            if now_ts - self._last_periodic_check_ts_ms >= interval_ms:
                self._last_periodic_check_ts_ms = now_ts
                self._account_read_job = asyncio.create_task(
                    self._read_account(), name=f"account-read-{self.config.task.task_id}")
                self._account_read_job.add_done_callback(lambda _: self._wake_event.set())
            return False
        if not job.done():
            return False
        self._account_read_job = None
        totals, positions, health, read_ts = job.result()
        if now_ts - read_ts > max(interval_ms, 2000):
            return False  # From before a pause, for example. The next one is due by now.

        try:
            if isinstance(positions, BaseException):
                raise positions
            if totals is not None and totals == self._fill_totals():
                await self.reconciler.reconcile_once(now_ts_ms=now_ts, positions=positions)
        except Exception as exc:
            logger.warning(f"Periodic reconcile_once error for {self.config.task.task_id}: {exc}")

        if isinstance(health, GatewayError):
            await self._handle_api_error(health)
            return True
        if isinstance(health, BaseException):
            raise health

        self.risk_guard.record_api_success()
        verdict = self.risk_guard.check_account_health(health)
        if not verdict.passed and verdict.should_halt:
            await self._handle_emergency(verdict.reason)
        return True

    def _fill_totals(self) -> tuple[Decimal, Decimal, Decimal]:
        acc = self.accumulator
        return (acc.gross_maker_filled_base, acc.gross_taker_filled_base,
                acc.confirmed_net_exposure_base)

    async def _read_account(self) -> tuple[Any, Any, Any, int]:
        """Positions with the fills recorded before, account health, and when they were read.

        Each may be the error instead. While a hedge is under way, positions prove nothing.
        """
        totals = None if self.accumulator.in_flight_hedge_qty_base > 0 else self._fill_totals()
        positions, health = await asyncio.gather(
            self.reconciler.read_positions() if totals is not None else asyncio.sleep(0),
            self.gateway.get_account_health(),
            return_exceptions=True,
        )
        return totals, positions, health, self._clock_ms()

    async def _handle_emergency(self, reason: str, *, holds_quote_lock: bool = False) -> None:
        if self._emergency_triggered or self.fsm.is_terminal:
            return
        self._emergency_triggered = True
        self._emergency_reason = reason
        if self._last_error is None:
            self._last_error = reason
        elif reason not in self._last_error and self._last_error not in reason:
            self._last_error = reason
        self._record_event("error", "emergency", f"触发紧急平仓: {reason}")
        self._emergency_wait_start_ts_ms = self._clock_ms()
        self._emergency_wait_start_mono = asyncio.get_running_loop().time()
        logger.error(f"EMERGENCY UNWIND triggered for {self.config.task.task_id}: {reason}")

        async def _cancel_makers_before_unwind() -> None:
            with suppress(Exception):
                await self._cancel_active_maker_order()
            with suppress(Exception):
                await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
            canceling_cids = self._canceling_order_cids()
            if canceling_cids:
                with suppress(Exception):
                    await self.reconciler.reconcile_tracked_orders(only_cids=canceling_cids)

        if holds_quote_lock:
            await _cancel_makers_before_unwind()
        else:
            async with self._quote_lock:
                await _cancel_makers_before_unwind()

        if self.fsm.state == TaskState.PAUSED_BASIS:
            await self._transition_to(TaskState.RUNNING, "prepare_emergency_unwind")
        if self.fsm.state in {
            TaskState.PRE_CHECKING,
            TaskState.RUNNING,
            TaskState.HEDGING,
            TaskState.PAUSED_RISK,
            TaskState.TAIL_SWEEPING,
        }:
            await self._transition_to(TaskState.EMERGENCY_UNWIND, reason)

        await self._advance_emergency_unwind(initial_reason=reason)

    async def _advance_emergency_unwind(self, *, initial_reason: str | None = None) -> None:
        if self.fsm.is_terminal or self.fsm.state != TaskState.EMERGENCY_UNWIND:
            return
        effective_reason = self._emergency_reason or initial_reason or "emergency_unwind"

        now_ts = self._clock_ms()
        now_mono = asyncio.get_running_loop().time()
        if self._emergency_wait_start_ts_ms is None:
            self._emergency_wait_start_ts_ms = now_ts
        if self._emergency_wait_start_mono is None:
            self._emergency_wait_start_mono = now_mono

        # 1. Verify and attempt to cancel any open/canceling/unknown Maker, Taker or Unwind orders
        unresolved_makers = self._unresolved_maker_cids()
        unresolved_takers = self._unresolved_taker_cids()
        unresolved_unwinds = self._unresolved_unwind_cids()
        if (unresolved_makers or unresolved_takers or unresolved_unwinds) and (
            self._last_emergency_poll_mono == 0.0
            or (now_mono - self._last_emergency_poll_mono) >= self.tick_interval_sec
        ):
            self._last_emergency_poll_mono = now_mono
            with suppress(Exception):
                await self.reconciler.reconcile_tracked_orders(
                    only_cids=unresolved_makers | unresolved_takers | unresolved_unwinds
                )
            with suppress(Exception):
                await self._cancel_owned_orders(purpose=OrderPurpose.MAKER)
            with suppress(Exception):
                await self._cancel_owned_orders(purpose=OrderPurpose.TAKER)
            unresolved_takers = self._unresolved_taker_cids()
            if unresolved_takers:
                with suppress(Exception):
                    await self.reconciler.reconcile_tracked_orders(only_cids=unresolved_takers)
                unresolved_takers = self._unresolved_taker_cids()

        # 2. Compute safe unwind delta excluding in-flight unwinds and unresolved Takers
        effective_confirmed_plus_unwind = (
            self.accumulator.confirmed_net_exposure_base + self._in_flight_unwind_signed_base()
        )
        safe_delta = compute_safe_unwind_delta(
            effective_confirmed_plus_unwind,
            self._unresolved_taker_signed_base(),
        )
        if safe_delta != Decimal("0") and self.config.risk.auto_unwind_on_hedge_fail:
            try:
                unwind_order = await self.unwinder.flatten_unhedged_delta(
                    maker_leg=self.leg_plan.maker_leg,
                    signed_unhedged_base=safe_delta,
                    auto_unwind=True,
                    ref_price=self._get_ref_price(),
                    owned_orders=self._owned_order_refs(
                        purpose=OrderPurpose.MAKER, exclude_canceling=True
                    ),
                    on_order_intent=self._on_unwind_order_intent,
                )
                if unwind_order is not None:
                    rec = self._owned_orders.get(unwind_order.client_order_id)
                    if rec is not None:
                        merged = self._merge_order_state_into_owned(
                            rec, unwind_order, submission_unknown=False
                        )
                        if merged.status.is_terminal:
                            self._terminal_order_ids.add(merged.client_order_id)
                            self.reconciler.mark_order_settled(merged.client_order_id)
                        await self._persist_order_record(rec)
                    if unwind_order.filled_qty_base > Decimal("0"):
                        self.accumulator.apply_order_snapshot(
                            unwind_order,
                            leg_type=self.leg_plan.maker_leg.leg_type,
                            leg_role=self.leg_plan.maker_leg.role,
                            purpose=OrderPurpose.UNWIND,
                        )
            except Exception as exc:
                logger.exception(
                    f"EmergencyUnwinder failed while flattening {self.config.task.task_id}: {exc}"
                )

        # 3. Wait for all unresolved Maker/Taker/Unwind orders up to emergency_wait_timeout_sec before HALTED
        unresolved_makers_after = self._unresolved_maker_cids()
        unresolved_takers_after = self._unresolved_taker_cids()
        unresolved_unwinds_after = self._unresolved_unwind_cids()
        unresolved_after = (
            unresolved_makers_after | unresolved_takers_after | unresolved_unwinds_after
        )
        elapsed_sec = max(
            (now_ts - self._emergency_wait_start_ts_ms) / 1000.0,
            now_mono - self._emergency_wait_start_mono,
        )
        if unresolved_after and elapsed_sec < self.emergency_wait_timeout_sec:
            return

        for cid in sorted(unresolved_after):
            rec = self._owned_orders.get(cid)
            if rec is not None:
                with suppress(Exception):
                    await self._persist_order_record(rec)

        makers_detail = self._summarize_unresolved_orders(unresolved_makers_after)
        takers_detail = self._summarize_unresolved_orders(unresolved_takers_after)
        unwinds_detail = self._summarize_unresolved_orders(unresolved_unwinds_after)
        recovery_entry = self._build_recovery_entry()
        makers_summary = self._format_unresolved_orders_summary(makers_detail)
        takers_summary = self._format_unresolved_orders_summary(takers_detail)
        unwinds_summary = self._format_unresolved_orders_summary(unwinds_detail)

        halt_metadata: dict[str, Any] = {
            "halt_reason": effective_reason,
            "last_error": self._last_error or effective_reason,
            "state_reason": effective_reason,
            "task_id": self.config.task.task_id,
            "state_db_path": self.config.system.state_db_path,
            "confirmed_net_exposure_base": str(self.accumulator.confirmed_net_exposure_base),
            "unconfirmed_makers": makers_detail,
            "unconfirmed_takers": takers_detail,
            "unconfirmed_unwinds": unwinds_detail,
            "recovery_entry": recovery_entry,
        }

        if unresolved_after:
            logger.error(
                f"Task {self.config.task.task_id} halting ({effective_reason}) with unconfirmed orders: "
                f"makers={makers_summary}, takers={takers_summary}, unwinds={unwinds_summary}; "
                f"records preserved in SQLite. Recovery: {recovery_entry}"
            )

        if not self.fsm.is_terminal:
            await self._transition_to(TaskState.HALTED, effective_reason, metadata=halt_metadata)

        await self._notify(
            "EMERGENCY HALT",
            (
                f"Task {self.config.task.task_id} halted: {effective_reason}; "
                f"confirmed_net={self.accumulator.confirmed_net_exposure_base}; "
                f"unconfirmed_makers={makers_summary}; "
                f"unconfirmed_takers={takers_summary}; "
                f"unconfirmed_unwinds={unwinds_summary}; "
                f"recovery={recovery_entry}"
            ),
            AlertSeverity.CRITICAL,
        )
        self._done_event.set()
        self._wake_event.set()

    def _summarize_unresolved_orders(self, cids: set[str]) -> list[dict[str, str]]:
        details: list[dict[str, str]] = []
        for cid in sorted(cids):
            rec = self._owned_orders.get(cid)
            if rec is None:
                details.append({"client_order_id": cid})
                continue
            details.append(
                {
                    "client_order_id": rec.order.client_order_id,
                    "exchange_order_id": rec.order.exchange_order_id,
                    "symbol": rec.order.symbol,
                    "purpose": rec.purpose.value,
                    "status": rec.order.status.value,
                    "remaining_qty_base": str(rec.order.remaining_qty_base),
                    "filled_qty_base": str(rec.order.filled_qty_base),
                }
            )
        return details

    @staticmethod
    def _format_unresolved_orders_summary(details: list[dict[str, str]]) -> str:
        if not details:
            return "[]"
        parts = [
            (
                f"{item.get('client_order_id', '')}"
                f"(ex={item.get('exchange_order_id', '')},"
                f"status={item.get('status', 'unknown')},"
                f"remaining={item.get('remaining_qty_base', 'unknown')})"
            )
            for item in details
        ]
        return "[" + ", ".join(parts) + "]"

    def _build_recovery_entry(self) -> str:
        return (
            f"Verify/cancel unconfirmed orders on {self.config.exchange.venue.value} "
            f"or run recovery via `python -m funding_arb.cli run -c <config.yaml>` "
            f"(task_id={self.config.task.task_id}, state_db={self.config.system.state_db_path})"
        )

    @staticmethod
    def _norm_book_inst_type(inst_type: InstrumentType) -> InstrumentType:
        return InstrumentType.SPOT if inst_type == InstrumentType.MARGIN else inst_type

    def _store_orderbook(
        self,
        snapshot: OrderBookSnapshot,
        *,
        fallback_inst_type: InstrumentType | None = None,
        verified_by_rest: bool = False,
    ) -> None:
        self._books[snapshot.symbol] = snapshot
        inst_type = snapshot.inst_type or fallback_inst_type
        if inst_type is not None:
            key = (snapshot.symbol, self._norm_book_inst_type(inst_type))
            self._books_by_leg[key] = snapshot
            recv_ts = self._clock_ms()
            self._book_received_ts_ms[key] = recv_ts
            valid_two_sided = self._is_valid_two_sided_book(snapshot)
            if verified_by_rest:
                if valid_two_sided:
                    self._book_arrived_stale[key] = False
                    self._book_verified_ts_ms[key] = recv_ts
                else:
                    self._book_verified_ts_ms.pop(key, None)
            elif premium_book_ready(snapshot, recv_ts):
                self._book_arrived_stale[key] = False
                self._book_verified_ts_ms[key] = snapshot.ts_ms
            else:
                self._book_arrived_stale[key] = True
                self._book_verified_ts_ms.pop(key, None)

    def get_book_for_leg(self, leg: LegSpec) -> OrderBookSnapshot | None:
        norm_inst = self._norm_book_inst_type(leg.inst_type)
        book = self._books_by_leg.get((leg.symbol, norm_inst))
        if book is not None:
            return book
        if self.leg_plan.spot_leg.symbol != self.leg_plan.perp_leg.symbol:
            return self._books.get(leg.symbol)
        return None

    @staticmethod
    def _book_ref_price(book: OrderBookSnapshot | None) -> Decimal | None:
        if book is None:
            return None
        if book.mid_price is not None:
            return book.mid_price
        if book.best_bid is not None:
            return book.best_bid.price
        if book.best_ask is not None:
            return book.best_ask.price
        return None

    def _get_taker_ref_price(self) -> Decimal | None:
        return self._book_ref_price(self.get_book_for_leg(self.leg_plan.taker_leg))

    def _get_maker_ref_price(self) -> Decimal | None:
        return self._book_ref_price(self.get_book_for_leg(self.leg_plan.maker_leg))

    def _get_ref_price(self) -> Decimal | None:
        taker_px = self._get_taker_ref_price()
        if taker_px is not None:
            return taker_px
        return self._get_maker_ref_price()

    def _maker_target_filled_base(self) -> Decimal:
        return self.config.task.effective_maker_filled_base(
            gross_maker_filled_base=self.accumulator.gross_maker_filled_base,
            net_maker_filled_base=self.accumulator.net_maker_filled_base,
        )

    def _gross_needed_for_net_remaining(self, rem_net_base: Decimal) -> Decimal:
        """Gross up remaining BUY qty on CLOSE tasks to offset observed base-currency fee deductions."""
        if rem_net_base <= Decimal("0"):
            return Decimal("0")
        if (
            self.config.task.action != ArbAction.CLOSE
            or self.leg_plan.maker_leg.side != OrderSide.BUY
            or not self.config.hedging.compensate_base_fee
        ):
            return rem_net_base
        fee_paid = self.accumulator.maker_base_fee_paid
        gross_filled = self.accumulator.gross_maker_filled_base
        if fee_paid <= Decimal("0") or gross_filled <= Decimal("0"):
            return rem_net_base
        obs_rate = fee_paid / gross_filled
        if not (Decimal("0") < obs_rate < Decimal("0.05")):
            return rem_net_base
        raw_gross = rem_net_base / (Decimal("1") - obs_rate)
        if self._maker_meta is not None:
            maker_step = exchange_size_to_base_qty(self._maker_meta.lot_size, self._maker_meta)
            if maker_step > Decimal("0"):
                ceil_gross = (raw_gross / maker_step).to_integral_value(rounding=ROUND_CEILING) * maker_step
                taker_step = (
                    exchange_size_to_base_qty(self._taker_meta.lot_size, self._taker_meta)
                    if self._taker_meta is not None
                    else Decimal("0")
                )
                expected_excess = ceil_gross * (Decimal("1") - obs_rate) - rem_net_base
                if taker_step <= Decimal("0") or expected_excess < taker_step:
                    return ceil_gross
                floored = truncate_to_step(raw_gross, maker_step)
                return floored if floored > Decimal("0") else rem_net_base
        return raw_gross

    def _remaining_maker_base_qty(self, ref_price: Decimal) -> Decimal:
        return self.config.task.compute_remaining_base_qty(
            filled_base=self._maker_target_filled_base(),
            filled_notional_usdt=self.accumulator.maker_filled_notional_usdt,
            ref_price=ref_price,
        )

    def _is_maker_target_reached(self) -> bool:
        if self._maker_meta is None:
            return False
        ref_price = self._get_ref_price()
        if ref_price is None or ref_price <= Decimal("0"):
            return False
        rem_base = self._remaining_maker_base_qty(ref_price)
        if rem_base <= Decimal("0"):
            return True
        if self._risk_ledger and self._approved_step:
            if self._last_quote_target_price and self._last_quote_target_price > 0:
                rem_base = self._remaining_maker_base_qty(self._last_quote_target_price)
            aligned = truncate_to_step(rem_base, self._approved_step)
            if aligned <= 0 or aligned < self._approved_min:
                return True
        order_rem = self._gross_needed_for_net_remaining(rem_base)
        _, orderable_rem = base_qty_to_exchange_size(
            order_rem, self._maker_meta, strict_min_check=False, ref_price=ref_price
        )
        return orderable_rem <= Decimal("0")

    def _compute_next_slice_qty_base(self, desired_price: Decimal) -> Decimal:
        if self._maker_meta is None or desired_price <= Decimal("0"):
            return Decimal("0")
        if self._is_hard_exposure_cap_touched(self._get_ref_price() or desired_price):
            self._trip_hard_exposure_cap(self._get_ref_price() or desired_price)
            return Decimal("0")
        rem_net = self._remaining_maker_base_qty(desired_price)
        rem_base = self._gross_needed_for_net_remaining(rem_net)
        rem_base = max(Decimal("0"), rem_base - self._reserved_maker_remaining_base())
        if rem_base <= Decimal("0"):
            return Decimal("0")
        max_slice_base = self.config.quoting.single_slice_usdt / desired_price
        raw_slice = min(rem_base, max_slice_base)
        if self._risk_ledger:
            if self._admitted_batch_usdt is not None:
                batch_spent = max(
                    Decimal("0"),
                    self.accumulator.maker_filled_notional_usdt - self._admitted_filled_baseline_usdt,
                )
                batch_rem_usdt = max(Decimal("0"), self._admitted_batch_usdt - batch_spent)
                raw_slice = min(raw_slice, batch_rem_usdt / desired_price)
            used = abs(self.accumulator.confirmed_net_exposure_base) + self.accumulator.in_flight_hedge_qty_base
            room = max(Decimal("0"), self.config.risk.hard_max_unhedged_usdt/desired_price-used)
            raw_slice = min(raw_slice, room)
        _, actual_base = base_qty_to_exchange_size(
            raw_slice, self._maker_meta, strict_min_check=False, ref_price=desired_price
        )
        if self._force_market_mode and actual_base > Decimal("0"):
            clamped = clamp_market_order_qty_base(actual_base, self._maker_meta, desired_price)
            if clamped > Decimal("0") and actual_base > clamped and rem_base - clamped > Decimal("0"):
                _, tail_check = base_qty_to_exchange_size(
                    rem_base - clamped, self._maker_meta, strict_min_check=False, ref_price=desired_price
                )
                if tail_check <= Decimal("0"):
                    half = clamp_market_order_qty_base(
                        rem_base / Decimal("2"), self._maker_meta, desired_price
                    )
                    if half > Decimal("0"):
                        _, other_half = base_qty_to_exchange_size(
                            rem_base - half,
                            self._maker_meta,
                            strict_min_check=False,
                            ref_price=desired_price,
                        )
                        if other_half > Decimal("0"):
                            return half
            return clamped
        return actual_base

    async def _transition_to(
        self,
        target: TaskState,
        reason: str,
        *,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        prev = self.fsm.state
        target_filled = self.config.task.is_target_filled(
            self._maker_target_filled_base(),
            self.accumulator.maker_filled_notional_usdt,
        )
        if target == TaskState.COMPLETED and not target_filled:
            raise ValueError("Cannot mark an unfilled target COMPLETED")
        if target == TaskState.TAIL_SWEEPING and not target_filled:
            self._tail_exit_reason = (
                "剩余目标低于交易所最小下单门槛，目标尚未完成"
                if reason in {"maker_target_reached", "resumed_at_target", "risk_recovered_to_tail_sweep"}
                else reason
            )
            self._state_metadata["stop_reason"] = self._tail_exit_reason
            self._state_metadata["remainder_below_minimum"] = reason in {
                "maker_target_reached", "resumed_at_target", "risk_recovered_to_tail_sweep"
            }
        if target == TaskState.PRE_CHECKING:
            self._state_metadata.pop("stop_reason", None)
            self._state_metadata.pop("remainder_below_minimum", None)
        if target == TaskState.HALTED:
            self._state_metadata["stop_reason"] = reason
        if target == TaskState.COMPLETED:
            self._state_metadata.pop("stop_reason", None)
        self.fsm.transition_to(target, reason=reason)
        if target not in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
            self._close_premium_decay_last_ts_ms = None
        self._last_state_reason = reason
        if prev != target:
            level = (
                "warning"
                if target in {TaskState.PAUSED_BASIS, TaskState.PAUSED_RISK}
                else ("error" if target in {TaskState.EMERGENCY_UNWIND, TaskState.HALTED} else "info")
            )
            self._record_event(
                level,
                "state",
                f"{prev.value.upper()} -> {target.value.upper()} ({reason})",
            )
        if self.state_store is not None:
            self._state_metadata.update({"state_reason": reason, "last_error": self._last_error})
            if metadata is not None:
                self._state_metadata.update(metadata)
            meta_json = json.dumps(self._state_metadata, ensure_ascii=False, sort_keys=True)
            with suppress(Exception):
                await self.state_store.save_task_state(
                    self.config.task.task_id, target, metadata_json=meta_json
                )

    async def _persist_admission_reason(self, reason: str) -> None:
        if reason == self._last_admission_reason:
            return
        self._last_admission_reason = reason
        await self._transition_to(self.fsm.state, reason, metadata={"blocking_reason": reason})

    async def _notify(self, title: str, message: str, severity: AlertSeverity) -> None:
        with suppress(Exception):
            await self.notifier.send_alert(title=title, message=message, severity=severity)
