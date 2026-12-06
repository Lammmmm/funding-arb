"""Persistent background ArbitrageExecutionEngine supervisor with same-symbol mutex & recovery."""

import asyncio
import json
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from decimal import Decimal

from loguru import logger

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
    LegType,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import ConfigValidationError
from funding_arb.core.types import (
    FillEvent,
    OrderState,
    TaskRecord,
    extract_base_ccy,
    format_perp_symbol,
    format_spot_symbol,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.gateways.registry import create_gateway
from funding_arb.monitor.notifier import BaseNotifier, NoopNotifier
from funding_arb.server.schemas import (
    CloseDraftResponse,
    FillItemResponse,
    LegBlueprintResponse,
    TaskCreateRequest,
    TaskPreviewResponse,
    TaskSnapshotResponse,
    dec_to_str,
    quantize_str,
)
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.leg_planner import build_leg_plan


class TaskNotFoundError(LookupError):
    """Raised when a requested task_id does not exist in active memory or SQLite."""


class TaskConflictError(RuntimeError):
    """Raised on duplicate task_id or invalid task lifecycle conflict."""


class SymbolConflictError(RuntimeError):
    """Raised when another active task already holds the mutex for (spot_symbol, perp_symbol)."""


def _symbol_pair_key(spot_symbol: str, perp_symbol: str) -> tuple[str, str]:
    return (spot_symbol.strip().upper(), perp_symbol.strip().upper())


def _fill_to_response(task_id: str, fill: FillEvent) -> FillItemResponse:
    notional = fill.fill_qty_base * fill.fill_price
    return FillItemResponse(
        fill_id=fill.fill_id,
        task_id=task_id,
        client_order_id=fill.client_order_id,
        exchange_order_id=fill.exchange_order_id,
        symbol=fill.symbol,
        inst_type=fill.inst_type.value,
        leg_type=fill.leg_type.value,
        leg_role=fill.leg_role.value,
        side=fill.side.value,
        fill_price=dec_to_str(fill.fill_price) or "0",
        fill_qty_base=dec_to_str(fill.fill_qty_base) or "0",
        notional_usdt=quantize_str(notional, 4) or "0.0000",
        fee=dec_to_str(fill.fee) or "0",
        fee_ccy=fill.fee_ccy,
        is_maker=fill.is_maker,
        ts_ms=fill.ts_ms,
    )


def _compute_avg_price(notional_usdt: Decimal, qty_base: Decimal) -> Decimal | None:
    if qty_base <= Decimal("0") or notional_usdt <= Decimal("0"):
        return None
    return notional_usdt / qty_base


def _compute_progress_pct(
    cfg: AppConfig, gross_maker_base: Decimal, maker_notional_usdt: Decimal
) -> Decimal:
    if cfg.task.target_base_qty is not None and cfg.task.target_base_qty > Decimal("0"):
        pct = (gross_maker_base / cfg.task.target_base_qty) * Decimal("100")
    elif cfg.task.target_notional_usdt is not None and cfg.task.target_notional_usdt > Decimal("0"):
        pct = (maker_notional_usdt / cfg.task.target_notional_usdt) * Decimal("100")
    else:
        pct = Decimal("0")
    if pct < Decimal("0"):
        return Decimal("0")
    if pct > Decimal("100"):
        return Decimal("100")
    return pct


def _build_preview_response(cfg: AppConfig, simulated: bool) -> TaskPreviewResponse:
    plan = build_leg_plan(cfg)
    maker_ord_type = OrderType.POST_ONLY if cfg.quoting.post_only else OrderType.LIMIT
    taker_ord_type = (
        OrderType.MARKET if cfg.hedging.taker_order_type.value == "market" else OrderType.IOC
    )
    return TaskPreviewResponse(
        task_id=cfg.task.task_id,
        env=cfg.system.env.value,
        simulated=simulated,
        direction=cfg.task.direction.value,
        action=cfg.task.action.value,
        symbol_base=cfg.task.symbol_base,
        symbol_quote=cfg.task.symbol_quote,
        spot_symbol=cfg.task.spot_symbol,
        perp_symbol=cfg.task.perp_symbol,
        target_display=cfg.task.format_target_display(),
        target_notional_usdt=dec_to_str(cfg.task.target_notional_usdt),
        target_base_qty=dec_to_str(cfg.task.target_base_qty),
        maker_leg=LegBlueprintResponse(
            leg_type=plan.maker_leg.leg_type.value,
            role=plan.maker_leg.role.value,
            inst_type=plan.maker_leg.inst_type.value,
            symbol=plan.maker_leg.symbol,
            side=plan.maker_leg.side.value,
            margin_mode=plan.maker_leg.margin_mode.value,
            auto_borrow_repay=plan.maker_leg.auto_borrow_repay,
            reduce_only=plan.maker_leg.reduce_only,
            order_type=maker_ord_type.value,
        ),
        taker_leg=LegBlueprintResponse(
            leg_type=plan.taker_leg.leg_type.value,
            role=plan.taker_leg.role.value,
            inst_type=plan.taker_leg.inst_type.value,
            symbol=plan.taker_leg.symbol,
            side=plan.taker_leg.side.value,
            margin_mode=plan.taker_leg.margin_mode.value,
            auto_borrow_repay=plan.taker_leg.auto_borrow_repay,
            reduce_only=plan.taker_leg.reduce_only,
            order_type=taker_ord_type.value,
        ),
        single_slice_usdt=dec_to_str(cfg.quoting.single_slice_usdt) or "0",
        hedge_threshold_usdt=dec_to_str(cfg.hedging.hedge_threshold_usdt) or "0",
        max_unhedged_sec=cfg.hedging.max_unhedged_sec,
        adverse_move_bps=dec_to_str(cfg.hedging.adverse_move_bps) or "0",
        min_acceptable_basis_bps=dec_to_str(cfg.quoting.min_acceptable_basis_bps) or "0",
        hard_max_unhedged_usdt=dec_to_str(cfg.risk.hard_max_unhedged_usdt) or "0",
        min_margin_ratio=dec_to_str(cfg.risk.min_margin_ratio) or "0",
        max_borrow_apr_pct=dec_to_str(cfg.risk.max_borrow_apr_pct) or "0",
        taker_order_type=cfg.hedging.taker_order_type.value,
        max_slippage_bps=dec_to_str(cfg.hedging.max_slippage_bps) or "0",
    )


class _ManagedTask:
    """In-memory runtime handle for a supervised background arbitrage engine task."""

    def __init__(
        self,
        *,
        task_id: str,
        config: AppConfig,
        engine: ArbitrageExecutionEngine,
        symbol_key: tuple[str, str],
        on_event: Callable[[], Awaitable[None] | None] | None = None,
    ) -> None:
        self.task_id = task_id
        self.config = config
        self.engine = engine
        self.symbol_key = symbol_key
        self._on_event = on_event
        self.recent_fills: list[FillEvent] = []
        self.updated_ts_ms: int = now_ms()
        self.last_error: str | None = None
        self.runner: asyncio.Task[None] | None = None
        self.done: bool = False

        engine.event_bus.subscribe(FillEvent, self._handle_fill_event)
        engine.event_bus.subscribe(OrderState, self._handle_order_event)

    async def _handle_fill_event(self, fill: FillEvent) -> None:
        # Filter strictly by owned orders to ignore external account fills
        if self.engine._lookup_owned_order(fill.client_order_id, fill.exchange_order_id) is None:
            return
        self.recent_fills.append(fill)
        if len(self.recent_fills) > 50:
            self.recent_fills = self.recent_fills[-50:]
        self.updated_ts_ms = now_ms()
        await self._emit_change()

    async def _handle_order_event(self, order: OrderState) -> None:
        if self.engine._lookup_owned_order(order.client_order_id, order.exchange_order_id) is None:
            return
        self.updated_ts_ms = now_ms()
        await self._emit_change()

    async def _emit_change(self) -> None:
        if self._on_event is None:
            return
        with suppress(Exception):
            res = self._on_event()
            if asyncio.iscoroutine(res):
                await res


class TaskSupervisor:
    """Persistent multi-task coordinator running single-venue execution engines in background."""

    def __init__(
        self,
        *,
        state_store: SqliteStateStore,
        server_env: Environment,
        simulated: bool,
        state_db_path: str,
        credentials_provider: Callable[[], ExchangeCredentials],
        venue: VenueId = VenueId.OKX,
        default_account_mode: AccountMode | None = None,
        notifier: BaseNotifier | None = None,
        gateway_factory: Callable[
            [ExchangeConfig, ExchangeCredentials, AsyncEventBus], BaseExchangeGateway
        ]
        | None = None,
        engine_factory: Callable[..., ArbitrageExecutionEngine] | None = None,
        on_event: Callable[[], Awaitable[None] | None] | None = None,
    ) -> None:
        self.venue = venue
        self.default_account_mode = default_account_mode
        self.state_store = state_store
        self.server_env = server_env
        self.simulated = simulated
        self.state_db_path = state_db_path
        self._credentials_provider = credentials_provider
        self.notifier: BaseNotifier = notifier or NoopNotifier()
        self._gateway_factory = gateway_factory or create_gateway
        self._engine_factory = engine_factory or ArbitrageExecutionEngine
        self._on_event = on_event

        self._lock = asyncio.Lock()
        self._active_tasks: dict[str, _ManagedTask] = {}
        self._symbol_locks: dict[tuple[str, str], str] = {}
        self._history_configs: dict[str, AppConfig] = {}
        self._last_errors: dict[str, str] = {}

    async def startup(self) -> None:
        """Initialize SQLite WAL store and load persisted task metadata/configs."""
        await self.state_store.initialize()
        records = await self.state_store.list_task_records(limit=500)
        for rec in records:
            if rec.config_json:
                with suppress(Exception):
                    self._history_configs[rec.task_id] = AppConfig.model_validate_json(
                        rec.config_json
                    )
            if rec.state == TaskState.HALTED and rec.metadata_json:
                with suppress(Exception):
                    meta = json.loads(rec.metadata_json)
                    if isinstance(meta, dict) and meta.get("halt_reason"):
                        self._last_errors[rec.task_id] = str(meta["halt_reason"])

    async def shutdown(self) -> None:
        """Gracefully stop all running engines (cancel Makers & sweep tail) before closing DB."""
        async with self._lock:
            active_list = list(self._active_tasks.values())

        if active_list:
            logger.info(
                f"TaskSupervisor shutting down {len(active_list)} active task(s) gracefully..."
            )
            await asyncio.gather(
                *(
                    managed.engine.stop_gracefully(reason="server_shutdown")
                    for managed in active_list
                ),
                return_exceptions=True,
            )
            runners = [
                m.runner for m in active_list if m.runner is not None and not m.runner.done()
            ]
            if runners:
                _, pending = await asyncio.wait(runners, timeout=15.0)
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)

        await self.state_store.close()

    def set_on_event(self, callback: Callable[[], Awaitable[None] | None] | None) -> None:
        self._on_event = callback
        for managed in self._active_tasks.values():
            managed._on_event = callback

    def active_task_count(self) -> int:
        return len(self._active_tasks)

    def _validate_request_env(self, req_env: Environment | None) -> None:
        if req_env is not None and req_env != self.server_env:
            env_key = "BINANCE_TESTNET" if self.venue == VenueId.BINANCE else "OKX_SIMULATED"
            raise ConfigValidationError(
                f"Requested env={req_env.value!r} conflicts with server {env_key} "
                f"environment ({self.server_env.value!r})."
            )

    def _generate_task_id(self, req: TaskCreateRequest) -> str:
        prefix = "bn" if self.venue == VenueId.BINANCE else "okx"
        base = req.resolved_symbol_base().lower()
        dir_short = "pos" if req.direction == ArbDirection.POSITIVE else "neg"
        act_short = "open" if req.action == ArbAction.OPEN else "close"
        suffix = uuid.uuid4().hex[:6]
        return f"{prefix}-{base}-{dir_short}-{act_short}-{suffix}"

    def preview_task(self, req: TaskCreateRequest) -> TaskPreviewResponse:
        """Validate task parameters and return the exact Maker/Taker two-leg blueprint."""
        self._validate_request_env(req.env)
        task_id = req.task_id.strip() if req.task_id else self._generate_task_id(req)
        cfg = req.to_app_config(
            resolved_env=self.server_env,
            state_db_path=self.state_db_path,
            resolved_task_id=task_id,
            venue=self.venue,
            default_account_mode=self.default_account_mode,
        )
        return _build_preview_response(cfg, self.simulated)

    async def _check_symbol_available(self, sym_key: tuple[str, str], task_id: str) -> None:
        holder = self._symbol_locks.get(sym_key) or await self.state_store.find_unsettled_task(
            *sym_key, excluding=task_id
        )
        if holder is not None:
            raise SymbolConflictError(
                f"Symbol pair {sym_key[0]} / {sym_key[1]} reserved by task {holder!r}. "
                "Reconcile the existing task before starting another."
            )

    async def start_task(self, req: TaskCreateRequest) -> TaskSnapshotResponse:
        """Validate, persist, and launch a new OKX arbitrage task in the background."""
        self._validate_request_env(req.env)
        async with self._lock:
            task_id = req.task_id.strip() if req.task_id else self._generate_task_id(req)
            cfg = req.to_app_config(
                resolved_env=self.server_env,
                state_db_path=self.state_db_path,
                resolved_task_id=task_id,
                venue=self.venue,
                default_account_mode=self.default_account_mode,
            )

            if task_id in self._active_tasks:
                raise TaskConflictError(f"Task {task_id!r} is already running.")
            existing = await self.state_store.load_task_record(task_id)
            if existing is not None:
                raise TaskConflictError(
                    f"Task ID {task_id!r} already exists in state store "
                    f"(state={existing.state.value}). Use resume or choose a new task_id."
                )

            sym_key = _symbol_pair_key(cfg.task.spot_symbol, cfg.task.perp_symbol)
            await self._check_symbol_available(sym_key, task_id)

            if req.source_open_task_id:
                source = await self.state_store.load_task_record(req.source_open_task_id)
                if (
                    source is None
                    or source.action != ArbAction.OPEN
                    or source.direction != cfg.task.direction
                    or (source.spot_symbol, source.perp_symbol) != sym_key
                ):
                    raise ValueError("Close request does not match its source OPEN task.")
                source_cfg = self._resolve_config_for_record(source)
                if source_cfg is not None and source_cfg.system.env != self.server_env:
                    raise ValueError("Close request belongs to another trading environment.")
                acc = await self._replay_accumulator(source.task_id, source_cfg, source)
                available = await self._remaining_close_qty(source.task_id, acc, cfg.task.direction)
                if cfg.task.target_base_qty is None or cfg.task.target_base_qty > available:
                    raise ValueError(f"Close target exceeds remaining paired quantity {available}.")

            creds = self._credentials_provider()
            expected_sim = self.server_env == Environment.DEMO
            if creds.simulated != expected_sim:
                raise ConfigValidationError(
                    f"Gateway simulated={creds.simulated} conflicts with "
                    f"server_env={self.server_env.value!r}."
                )

            await self.state_store.save_task_config(
                task_id,
                cfg.model_dump_json(),
                state=TaskState.IDLE,
                venue=self.venue,
                spot_symbol=cfg.task.spot_symbol,
                perp_symbol=cfg.task.perp_symbol,
                direction=cfg.task.direction,
                action=cfg.task.action,
                maker_leg=cfg.task.maker_leg,
                source_open_task_id=req.source_open_task_id,
            )
            self._history_configs[task_id] = cfg
            self._last_errors.pop(task_id, None)

            managed = self._launch_engine_locked(cfg, creds, sym_key)

        return await self._snapshot_from_managed(managed)

    async def resume_task(self, task_id: str) -> TaskSnapshotResponse:
        """Resume an interrupted non-completed historical task from its SQLite checkpoint."""
        async with self._lock:
            if task_id in self._active_tasks:
                raise TaskConflictError(f"Task {task_id!r} is already running.")

            rec = await self.state_store.load_task_record(task_id)
            if rec is None:
                raise TaskNotFoundError(f"Task {task_id!r} not found.")
            if rec.state == TaskState.COMPLETED:
                raise TaskConflictError(
                    f"Task {task_id!r} is already COMPLETED and cannot be resumed."
                )

            if await self.state_store.has_newer_linked_execution(task_id):
                raise TaskConflictError("A newer close task has order activity. Generate a fresh close draft.")
            cfg = self._history_configs.get(task_id)
            if cfg is None and rec.config_json:
                cfg = AppConfig.model_validate_json(rec.config_json)
                self._history_configs[task_id] = cfg
            if cfg is None:
                raise TaskConflictError(
                    f"Task {task_id!r} has no persisted configuration available for resume."
                )

            if cfg.system.env != self.server_env:
                raise ConfigValidationError(
                    f"Task {task_id!r} belongs to env={cfg.system.env.value!r}, "
                    f"cannot resume in server env={self.server_env.value!r}."
                )
            if cfg.exchange.venue != self.venue:
                raise ConfigValidationError(
                    f"Task {task_id!r} belongs to venue={cfg.exchange.venue.value!r}, "
                    f"cannot resume in {self.venue.value!r} server."
                )

            fills = await self.state_store.load_task_fills(task_id)
            orders = await self.state_store.load_task_orders(task_id)
            has_baseline = rec.baseline_spot_base is not None and rec.baseline_perp_base is not None
            traded_before = (
                bool(fills)
                or bool(orders)
                or (rec.state not in {TaskState.IDLE, TaskState.PRE_CHECKING})
            )
            if traded_before and not has_baseline:
                raise TaskConflictError(
                    f"Task {task_id!r} cannot auto-resume: missing persisted pre-trade baseline."
                )

            sym_key = _symbol_pair_key(cfg.task.spot_symbol, cfg.task.perp_symbol)
            await self._check_symbol_available(sym_key, task_id)

            creds = self._credentials_provider()
            if creds.simulated != (self.server_env == Environment.DEMO):
                raise ConfigValidationError(
                    f"Gateway simulated={creds.simulated} conflicts with "
                    f"server_env={self.server_env.value!r}."
                )

            self._last_errors.pop(task_id, None)
            managed = self._launch_engine_locked(cfg, creds, sym_key, preloaded_fills=fills)

        return await self._snapshot_from_managed(managed)

    def _launch_engine_locked(
        self,
        cfg: AppConfig,
        creds: ExchangeCredentials,
        sym_key: tuple[str, str],
        *,
        preloaded_fills: list[FillEvent] | None = None,
    ) -> _ManagedTask:
        bus = AsyncEventBus()
        gateway = self._gateway_factory(cfg.exchange, creds, bus)
        engine = self._engine_factory(
            cfg,
            gateway,
            bus,
            state_store=self.state_store,
            notifier=self.notifier,
        )
        managed = _ManagedTask(
            task_id=cfg.task.task_id,
            config=cfg,
            engine=engine,
            symbol_key=sym_key,
            on_event=self._on_event,
        )
        if preloaded_fills:
            managed.recent_fills = list(preloaded_fills[-50:])
        self._active_tasks[cfg.task.task_id] = managed
        self._symbol_locks[sym_key] = cfg.task.task_id
        managed.runner = asyncio.create_task(
            self._run_managed_task(managed),
            name=f"arb-task-{cfg.task.task_id}",
        )
        return managed

    async def _run_managed_task(self, managed: _ManagedTask) -> None:
        task_id = managed.task_id
        try:
            await managed.engine.start()
        except asyncio.CancelledError:
            logger.info(f"Supervised task {task_id} cancelled")
        except Exception as exc:
            logger.warning(f"Supervised task {task_id} exited with error: {exc}")
            managed.last_error = str(exc)
            self._last_errors[task_id] = str(exc)
        finally:
            async with self._lock:
                managed.done = True
                if self._active_tasks.get(task_id) is managed:
                    self._active_tasks.pop(task_id, None)
                if self._symbol_locks.get(managed.symbol_key) == task_id:
                    self._symbol_locks.pop(managed.symbol_key, None)
            await managed._emit_change()

    async def stop_task(self, task_id: str, *, reason: str = "manual_stop") -> TaskSnapshotResponse:
        """Gracefully cancel Makers, sweep orderable unhedged exposure, and stop a task."""
        async with self._lock:
            managed = self._active_tasks.get(task_id)

        if managed is None:
            rec = await self.state_store.load_task_record(task_id)
            if rec is None:
                raise TaskNotFoundError(f"Task {task_id!r} not found.")
            return await self._snapshot_from_record(rec)

        with suppress(Exception):
            await managed.engine.stop_gracefully(reason=reason)

        if managed.runner is not None and not managed.runner.done():
            try:
                await asyncio.wait_for(asyncio.shield(managed.runner), timeout=5.0)
            except TimeoutError:
                managed.runner.cancel()
                with suppress(Exception, asyncio.CancelledError):
                    await managed.runner

        return await self.get_task_snapshot(task_id)

    async def create_close_draft(self, task_id: str) -> CloseDraftResponse:
        """Generate a ready-to-confirm close task draft from an OPEN task's filled quantity."""
        async with self._lock:
            managed = self._active_tasks.get(task_id)

        rec = await self.state_store.load_task_record(task_id)
        if managed is None and rec is None:
            raise TaskNotFoundError(f"Task {task_id!r} not found.")

        cfg = managed.config if managed is not None else self._resolve_config_for_record(rec)
        assert rec is not None or managed is not None
        direction = cfg.task.direction if cfg is not None else (rec.direction if rec else None)
        action = cfg.task.action if cfg is not None else (rec.action if rec else None)

        if direction is None or action is None:
            raise ValueError(f"Task {task_id!r} lacks direction/action metadata.")
        if action != ArbAction.OPEN:
            raise ValueError(
                f"Task {task_id!r} has action={action.value!r}; "
                "only OPEN tasks can generate a close draft."
            )

        if managed is not None:
            acc = managed.engine.accumulator
        else:
            acc = await self._replay_accumulator(task_id, cfg, rec)

        close_qty = await self._remaining_close_qty(task_id, acc, direction)
        if close_qty <= 0:
            raise ValueError(f"Task {task_id!r} has no paired position to close.")

        qty_str = dec_to_str(close_qty) or "0"
        base_prefix = f"{task_id}-close"
        close_task_id = f"{base_prefix[:55]}-{uuid.uuid4().hex[:6]}"
        if cfg is not None:
            draft: dict[str, object] = {
                "task_id": close_task_id,
                "env": self.server_env.value,
                "symbol_base": cfg.task.symbol_base,
                "symbol_quote": cfg.task.symbol_quote,
                "spot_symbol": cfg.task.spot_symbol,
                "perp_symbol": cfg.task.perp_symbol,
                "direction": cfg.task.direction.value,
                "action": ArbAction.CLOSE.value,
                "maker_leg": cfg.task.maker_leg.value,
                "target_notional_usdt": None,
                "target_base_qty": qty_str,
                "reconcile_interval_sec": cfg.system.reconcile_interval_sec,
                "exchange": {
                    "account_mode": cfg.exchange.account_mode.value,
                    "margin_mode": cfg.exchange.margin_mode.value,
                    "leverage": cfg.exchange.leverage,
                    "pos_mode": cfg.exchange.pos_mode.value,
                    "recv_window_ms": cfg.exchange.recv_window_ms,
                },
                "quoting": {
                    "pricing_mode": cfg.quoting.pricing_mode.value,
                    "offset_bps": dec_to_str(cfg.quoting.offset_bps),
                    "post_only": cfg.quoting.post_only,
                    "single_slice_usdt": dec_to_str(cfg.quoting.single_slice_usdt),
                    "requote_tolerance_bps": dec_to_str(cfg.quoting.requote_tolerance_bps),
                    "min_requote_interval_ms": cfg.quoting.min_requote_interval_ms,
                    "max_order_age_sec": cfg.quoting.max_order_age_sec,
                    "min_acceptable_basis_bps": dec_to_str(cfg.quoting.min_acceptable_basis_bps),
                },
                "hedging": {
                    "hedge_threshold_usdt": dec_to_str(cfg.hedging.hedge_threshold_usdt),
                    "max_unhedged_sec": cfg.hedging.max_unhedged_sec,
                    "adverse_move_bps": dec_to_str(cfg.hedging.adverse_move_bps),
                    "taker_order_type": cfg.hedging.taker_order_type.value,
                    "max_slippage_bps": dec_to_str(cfg.hedging.max_slippage_bps),
                    "max_hedge_retries": cfg.hedging.max_hedge_retries,
                    "retry_backoff_ms": cfg.hedging.retry_backoff_ms,
                    "compensate_base_fee": cfg.hedging.compensate_base_fee,
                },
                "risk": {
                    "hard_max_unhedged_usdt": dec_to_str(cfg.risk.hard_max_unhedged_usdt),
                    "min_margin_ratio": dec_to_str(cfg.risk.min_margin_ratio),
                    "max_borrow_apr_pct": dec_to_str(cfg.risk.max_borrow_apr_pct),
                    "min_net_funding_apr_pct": dec_to_str(cfg.risk.min_net_funding_apr_pct),
                    "max_consecutive_api_errors": cfg.risk.max_consecutive_api_errors,
                    "auto_unwind_on_hedge_fail": cfg.risk.auto_unwind_on_hedge_fail,
                },
            }
        else:
            assert rec is not None
            base_ccy = extract_base_ccy(rec.spot_symbol) if rec.spot_symbol else "BTC"
            draft = {
                "task_id": close_task_id,
                "env": self.server_env.value,
                "symbol_base": base_ccy,
                "symbol_quote": "USDT",
                "spot_symbol": rec.spot_symbol or format_spot_symbol(self.venue, base_ccy),
                "perp_symbol": rec.perp_symbol or format_perp_symbol(self.venue, base_ccy),
                "direction": direction.value,
                "action": ArbAction.CLOSE.value,
                "maker_leg": (rec.maker_leg or LegType.SPOT).value,
                "target_notional_usdt": None,
                "target_base_qty": qty_str,
            }

        draft["source_open_task_id"] = task_id
        req = TaskCreateRequest.model_validate(draft)
        preview = self.preview_task(req)
        return CloseDraftResponse(
            source_task_id=task_id,
            source_direction=direction.value,
            source_gross_maker_filled_base=dec_to_str(acc.gross_maker_filled_base) or "0",
            draft=draft,
            preview=preview,
        )

    async def _remaining_close_qty(
        self, task_id: str, acc: ExposureAccumulator, direction: ArbDirection,
    ) -> Decimal:
        closed_spot = closed_perp = Decimal("0")
        for close_id in await self.state_store.linked_close_task_ids(task_id):
            close_rec = await self.state_store.load_task_record(close_id)
            close_acc = await self._replay_accumulator(
                close_id, self._resolve_config_for_record(close_rec), close_rec
            )
            spot, perp = close_acc.net_leg_positions()
            closed_spot += spot
            closed_perp += perp
        return acc.paired_close_qty_base(
            direction, closed_spot=closed_spot, closed_perp=closed_perp
        )

    async def get_task_snapshot(self, task_id: str) -> TaskSnapshotResponse:
        async with self._lock:
            managed = self._active_tasks.get(task_id)
        if managed is not None:
            return await self._snapshot_from_managed(managed)
        rec = await self.state_store.load_task_record(task_id)
        if rec is None:
            raise TaskNotFoundError(f"Task {task_id!r} not found.")
        return await self._snapshot_from_record(rec)

    async def list_tasks(self) -> list[TaskSnapshotResponse]:
        async with self._lock:
            active_copy = dict(self._active_tasks)

        records = await self.state_store.list_task_records(limit=200)
        snapshots: list[TaskSnapshotResponse] = []
        seen_ids: set[str] = set()

        for task_id, managed in active_copy.items():
            seen_ids.add(task_id)
            snapshots.append(await self._snapshot_from_managed(managed))

        for rec in records:
            if rec.task_id in seen_ids:
                continue
            seen_ids.add(rec.task_id)
            snapshots.append(await self._snapshot_from_record(rec))

        snapshots.sort(key=lambda item: (not item.is_active, -item.updated_ts_ms))
        return snapshots

    async def get_task_fills(self, task_id: str) -> list[FillItemResponse]:
        async with self._lock:
            managed = self._active_tasks.get(task_id)
        rec = await self.state_store.load_task_record(task_id)
        if managed is None and rec is None:
            raise TaskNotFoundError(f"Task {task_id!r} not found.")

        fills = await self.state_store.load_task_fills(task_id)
        if not fills and managed is not None:
            fills = list(managed.recent_fills)
        return [_fill_to_response(task_id, f) for f in fills]

    def _resolve_config_for_record(self, rec: TaskRecord | None) -> AppConfig | None:
        if rec is None:
            return None
        cached = self._history_configs.get(rec.task_id)
        if cached is not None:
            return cached
        if rec.config_json:
            with suppress(Exception):
                cfg = AppConfig.model_validate_json(rec.config_json)
                self._history_configs[rec.task_id] = cfg
                return cfg
        return None

    async def _replay_accumulator(
        self, task_id: str, cfg: AppConfig | None, rec: TaskRecord | None
    ) -> ExposureAccumulator:
        if cfg is not None:
            plan = build_leg_plan(cfg)
            acc = ExposureAccumulator(
                base_ccy=cfg.task.symbol_base,
                taker_side=plan.taker_leg.side,
                hedging_config=cfg.hedging,
            )
        else:
            base_ccy = (
                extract_base_ccy(rec.spot_symbol)
                if rec is not None and rec.spot_symbol
                else "BTC"
            )
            direction = (
                rec.direction if rec is not None and rec.direction else ArbDirection.POSITIVE
            )
            action = rec.action if rec is not None and rec.action else ArbAction.OPEN
            maker_leg = rec.maker_leg if rec is not None and rec.maker_leg else LegType.SPOT
            synth_cfg = AppConfig(
                system=SystemConfig(env=self.server_env, state_db_path=self.state_db_path),
                exchange=ExchangeConfig(venue=self.venue),
                task=TaskTargetConfig(
                    task_id=task_id,
                    symbol_base=base_ccy,
                    # Only the leg sides are used for read-only replay of legacy records.
                    spot_symbol=format_spot_symbol(self.venue, base_ccy),
                    perp_symbol=format_perp_symbol(self.venue, base_ccy),
                    direction=direction,
                    action=action,
                    target_base_qty=Decimal("1"),
                    maker_leg=maker_leg,
                ),
                quoting=QuotingConfig(),
                hedging=HedgingConfig(),
                risk=RiskConfig(),
            )
            plan = build_leg_plan(synth_cfg)
            acc = ExposureAccumulator(
                base_ccy=base_ccy,
                taker_side=plan.taker_leg.side,
                hedging_config=synth_cfg.hedging,
            )
        await self.state_store.replay_into_accumulator(task_id, acc)
        return acc

    @staticmethod
    def _compute_live_basis_bps(engine: ArbitrageExecutionEngine) -> Decimal | None:
        maker_meta = engine._maker_meta
        if maker_meta is None:
            return None
        maker_book = engine.get_book_for_leg(engine.leg_plan.maker_leg)
        taker_book = engine.get_book_for_leg(engine.leg_plan.taker_leg)
        if maker_book is None or taker_book is None:
            return None
        if (
            maker_book.best_bid is None
            or maker_book.best_ask is None
            or taker_book.best_bid is None
            or taker_book.best_ask is None
        ):
            return None
        with suppress(Exception):
            proposal = engine.quoter.propose_quote(
                maker_book=maker_book,
                taker_book=taker_book,
                maker_side=engine.leg_plan.maker_leg.side,
                maker_meta=maker_meta,
            )
            return proposal.basis_bps
        return None

    async def _snapshot_from_managed(self, managed: _ManagedTask) -> TaskSnapshotResponse:
        engine = managed.engine
        cfg = managed.config
        snap = engine.accumulator.snapshot()
        ref_price = engine._get_ref_price()
        basis_bps = self._compute_live_basis_bps(engine)

        gross_maker = snap.gross_maker_filled_base
        maker_notional = snap.maker_filled_notional_usdt
        gross_taker = engine.accumulator.gross_taker_filled_base
        taker_notional = engine.accumulator.taker_filled_notional_usdt
        maker_avg = _compute_avg_price(maker_notional, gross_maker)
        taker_avg = _compute_avg_price(taker_notional, gross_taker)

        unhedged_base = snap.confirmed_net_exposure_base
        unhedged_usdt = (
            abs(unhedged_base) * ref_price
            if ref_price is not None and ref_price > Decimal("0")
            else None
        )
        signed_unhedged_usdt = (
            unhedged_base * ref_price
            if ref_price is not None and ref_price > Decimal("0")
            else None
        )
        _ = unhedged_usdt

        progress_pct = _compute_progress_pct(cfg, gross_maker, maker_notional)
        active_order = engine._active_maker_order
        fees = {
            ccy: (dec_to_str(val) or "0")
            for ccy, val in sorted(engine.accumulator.total_fees_by_ccy.items())
        }

        fills = await self.state_store.load_task_fills(cfg.task.task_id)
        if not fills and managed.recent_fills:
            fills = list(managed.recent_fills)

        state = engine.fsm.state
        is_terminal = engine.fsm.is_terminal
        can_close = cfg.task.action == ArbAction.OPEN and await self._remaining_close_qty(
            cfg.task.task_id, engine.accumulator, cfg.task.direction
        ) > 0
        return TaskSnapshotResponse(
            task_id=cfg.task.task_id,
            venue=cfg.exchange.venue.value,
            env=cfg.system.env.value,
            spot_symbol=cfg.task.spot_symbol,
            perp_symbol=cfg.task.perp_symbol,
            symbol_base=cfg.task.symbol_base,
            symbol_quote=cfg.task.symbol_quote,
            direction=cfg.task.direction.value,
            action=cfg.task.action.value,
            maker_leg=cfg.task.maker_leg.value,
            state=state.value.upper(),
            is_active=not is_terminal and not managed.done,
            is_terminal=is_terminal,
            can_resume=False,
            can_create_close=can_close,
            target_notional_usdt=dec_to_str(cfg.task.target_notional_usdt),
            target_base_qty=dec_to_str(cfg.task.target_base_qty),
            target_display=cfg.task.format_target_display(),
            progress_pct=quantize_str(progress_pct, 2) or "0.00",
            gross_maker_filled_base=dec_to_str(gross_maker) or "0",
            maker_filled_notional_usdt=quantize_str(maker_notional, 2) or "0.00",
            maker_avg_price=quantize_str(maker_avg, 4) if maker_avg is not None else None,
            gross_taker_filled_base=dec_to_str(gross_taker) or "0",
            taker_filled_notional_usdt=quantize_str(taker_notional, 2) or "0.00",
            taker_avg_price=quantize_str(taker_avg, 4) if taker_avg is not None else None,
            active_maker_order_price=(
                dec_to_str(active_order.price) if active_order is not None else None
            ),
            active_maker_order_qty_base=(
                dec_to_str(active_order.remaining_qty_base) if active_order is not None else None
            ),
            current_basis_bps=quantize_str(basis_bps, 2) if basis_bps is not None else None,
            ref_price=dec_to_str(ref_price),
            unhedged_net_base=dec_to_str(unhedged_base) or "0",
            unhedged_net_usdt=(
                quantize_str(signed_unhedged_usdt, 2) if signed_unhedged_usdt is not None else None
            ),
            in_flight_hedge_base=dec_to_str(snap.in_flight_hedge_qty_base) or "0",
            projected_unhedged_base=dec_to_str(snap.projected_unhedged_signed_base) or "0",
            total_fees_by_ccy=fees,
            fill_count=len(fills),
            last_error=managed.last_error or self._last_errors.get(cfg.task.task_id),
            updated_ts_ms=managed.updated_ts_ms,
            recent_fills=[_fill_to_response(cfg.task.task_id, f) for f in fills[-15:]],
        )

    async def _snapshot_from_record(self, rec: TaskRecord) -> TaskSnapshotResponse:
        cfg = self._resolve_config_for_record(rec)
        fills = await self.state_store.load_task_fills(rec.task_id)
        acc = await self._replay_accumulator(rec.task_id, cfg, rec)

        gross_maker = acc.gross_maker_filled_base
        maker_notional = acc.maker_filled_notional_usdt
        gross_taker = acc.gross_taker_filled_base
        taker_notional = acc.taker_filled_notional_usdt
        maker_avg = _compute_avg_price(maker_notional, gross_maker)
        taker_avg = _compute_avg_price(taker_notional, gross_taker)
        unhedged_base = acc.confirmed_net_exposure_base

        last_price = fills[-1].fill_price if fills else None
        signed_unhedged_usdt = (
            unhedged_base * last_price
            if last_price is not None and last_price > Decimal("0")
            else None
        )

        if cfg is not None:
            progress_pct = _compute_progress_pct(cfg, gross_maker, maker_notional)
            target_display = cfg.task.format_target_display()
            target_notional = dec_to_str(cfg.task.target_notional_usdt)
            target_base = dec_to_str(cfg.task.target_base_qty)
            env_val = cfg.system.env.value
            base_ccy = cfg.task.symbol_base
            quote_ccy = cfg.task.symbol_quote
            spot_symbol = cfg.task.spot_symbol
            perp_symbol = cfg.task.perp_symbol
            direction_val = cfg.task.direction.value
            action_val = cfg.task.action.value
            maker_leg_val = cfg.task.maker_leg.value
        else:
            progress_pct = Decimal("100") if rec.state == TaskState.COMPLETED else Decimal("0")
            target_display = "-"
            target_notional = None
            target_base = None
            env_val = self.server_env.value
            spot_symbol = rec.spot_symbol or "-"
            perp_symbol = rec.perp_symbol or "-"
            base_ccy = extract_base_ccy(spot_symbol) if spot_symbol != "-" else "-"
            quote_ccy = "USDT"
            direction_val = rec.direction.value if rec.direction else "positive"
            action_val = rec.action.value if rec.action else "open"
            maker_leg_val = rec.maker_leg.value if rec.maker_leg else "spot"

        fees = {ccy: (dec_to_str(val) or "0") for ccy, val in sorted(acc.total_fees_by_ccy.items())}

        last_err = self._last_errors.get(rec.task_id)
        if not last_err and rec.state == TaskState.HALTED and rec.metadata_json:
            with suppress(Exception):
                meta = json.loads(rec.metadata_json)
                if isinstance(meta, dict) and meta.get("halt_reason"):
                    last_err = str(meta["halt_reason"])

        has_baseline = rec.baseline_spot_base is not None and rec.baseline_perp_base is not None
        traded_before = bool(fills) or rec.state not in {TaskState.IDLE, TaskState.PRE_CHECKING}
        can_resume = (
            cfg is not None
            and rec.state != TaskState.COMPLETED
            and cfg.system.env == self.server_env
            and (has_baseline or not traded_before)
        )

        if can_resume and await self.state_store.has_newer_linked_execution(rec.task_id):
            can_resume = False
        can_close = action_val == ArbAction.OPEN.value and await self._remaining_close_qty(
            rec.task_id, acc, ArbDirection(direction_val)
        ) > 0
        return TaskSnapshotResponse(
            task_id=rec.task_id,
            venue=(rec.venue.value if rec.venue else self.venue.value),
            env=env_val,
            spot_symbol=spot_symbol,
            perp_symbol=perp_symbol,
            symbol_base=base_ccy,
            symbol_quote=quote_ccy,
            direction=direction_val,
            action=action_val,
            maker_leg=maker_leg_val,
            state=rec.state.value.upper(),
            is_active=False,
            is_terminal=rec.state in {TaskState.COMPLETED, TaskState.HALTED},
            can_resume=can_resume,
            can_create_close=can_close,
            target_notional_usdt=target_notional,
            target_base_qty=target_base,
            target_display=target_display,
            progress_pct=quantize_str(progress_pct, 2) or "0.00",
            gross_maker_filled_base=dec_to_str(gross_maker) or "0",
            maker_filled_notional_usdt=quantize_str(maker_notional, 2) or "0.00",
            maker_avg_price=quantize_str(maker_avg, 4) if maker_avg is not None else None,
            gross_taker_filled_base=dec_to_str(gross_taker) or "0",
            taker_filled_notional_usdt=quantize_str(taker_notional, 2) or "0.00",
            taker_avg_price=quantize_str(taker_avg, 4) if taker_avg is not None else None,
            active_maker_order_price=None,
            active_maker_order_qty_base=None,
            current_basis_bps=None,
            ref_price=dec_to_str(last_price),
            unhedged_net_base=dec_to_str(unhedged_base) or "0",
            unhedged_net_usdt=(
                quantize_str(signed_unhedged_usdt, 2) if signed_unhedged_usdt is not None else None
            ),
            in_flight_hedge_base="0",
            projected_unhedged_base=dec_to_str(unhedged_base) or "0",
            total_fees_by_ccy=fees,
            fill_count=len(fills),
            last_error=last_err,
            updated_ts_ms=rec.updated_ts_ms,
            recent_fills=[_fill_to_response(rec.task_id, f) for f in fills[-15:]],
        )
