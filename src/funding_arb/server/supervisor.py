"""Persistent background ArbitrageExecutionEngine supervisor with same-symbol mutex & recovery."""

import asyncio
import inspect
import json
import uuid
from dataclasses import replace
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from decimal import Decimal
from typing import Any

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
    InstrumentType,
    LegType,
    OrderSide,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.precision import paired_order_increment, truncate_to_step
from funding_arb.core.exceptions import ConfigValidationError
from funding_arb.core.types import (
    ActiveExecutionAllowance,
    FillEvent,
    LegSpec,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    TaskRecord,
    extract_base_ccy,
    format_perp_symbol,
    format_spot_symbol,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.dust import sweep_after_close
from funding_arb.gateways.okx.dust import TailBalance, read_tail
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.hedge_metrics import HedgeLatencyTracker
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.gateways.registry import create_gateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.risk.exposure import is_ignored_single_leg
from funding_arb.risk.v2 import CloseActivity
from funding_arb.risk.global_risk import (
    CapitalReservationManager,
    GlobalCapitalRiskGate,
    GlobalRiskConfig,
)
from funding_arb.server.schemas import (
    CloseDraftResponse,
    FillItemResponse,
    HedgingCreateParams,
    LegBlueprintResponse,
    LegOrderBookResponse,
    OrderBookLevelResponse,
    PortfolioCloseNowRequest,
    QuotingCreateParams,
    RiskCreateParams,
    TaskCreateRequest,
    TaskEventItemResponse,
    TaskPreviewResponse,
    TaskSnapshotResponse,
    dec_to_str,
    quantize_str,
)
from funding_arb.strategy.entry_basis import (
    compute_locked_entry_basis,
    serialize_locked_entry_basis,
)
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.leg_planner import ArbitrageLegPlan, build_leg_plan


class TaskNotFoundError(LookupError):
    """Raised when a requested task_id does not exist in active memory or SQLite."""


class TaskConflictError(RuntimeError):
    """Raised on duplicate task_id or invalid task lifecycle conflict."""


class SymbolConflictError(RuntimeError):
    """Raised when another active task already holds the mutex for (spot_symbol, perp_symbol)."""


def _symbol_pair_key(spot_symbol: str, perp_symbol: str) -> tuple[str, str]:
    return (spot_symbol.strip().upper(), perp_symbol.strip().upper())


def compute_portfolio_close_sizing(
    notional_usdt: Decimal | None,
) -> tuple[Decimal, Decimal, Decimal]:
    """Return (hard_max_unhedged_usdt, single_slice_usdt, hedge_threshold_usdt)."""
    est_notional = (
        notional_usdt
        if notional_usdt is not None and notional_usdt > Decimal("0")
        else Decimal("1000")
    )
    hard_max = min(
        Decimal("1000"),
        max(Decimal("150"), (est_notional * Decimal("0.30")).quantize(Decimal("1"))),
    )
    single_slice = max(
        Decimal("50"),
        min(hard_max, (hard_max / Decimal("3")).quantize(Decimal("1"))),
    )
    hedge_threshold = max(
        Decimal("10"),
        min(
            (single_slice * Decimal("0.60")).quantize(Decimal("1")),
            (hard_max * Decimal("0.45")).quantize(Decimal("1")),
        ),
    )
    return hard_max, single_slice, hedge_threshold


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


def _extract_persisted_error_and_reason(rec: TaskRecord) -> tuple[str | None, str | None]:
    if not rec.metadata_json:
        return None, None
    with suppress(Exception):
        meta = json.loads(rec.metadata_json)
        if isinstance(meta, dict):
            last_err = (
                str(meta["last_error"])
                if meta.get("last_error")
                else (str(meta["halt_reason"]) if meta.get("halt_reason") else None)
            )
            reason = (
                str(meta["state_reason"])
                if meta.get("state_reason")
                else (str(meta["halt_reason"]) if meta.get("halt_reason") else None)
            )
            return last_err, reason
    return None, None


def _serialize_leg_orderbook(
    leg: LegSpec,
    book: OrderBookSnapshot | None,
    *,
    max_levels: int = 5,
) -> LegOrderBookResponse | None:
    if book is None:
        return None
    best_bid = book.best_bid.price if book.best_bid is not None else None
    best_ask = book.best_ask.price if book.best_ask is not None else None
    mid = book.mid_price
    spread_bps: Decimal | None = None
    if (
        best_bid is not None
        and best_ask is not None
        and mid is not None
        and mid > Decimal("0")
    ):
        spread_bps = ((best_ask - best_bid) / mid) * Decimal("10000")

    bids = [
        OrderBookLevelResponse(
            price=dec_to_str(lv.price) or "0",
            qty_base=dec_to_str(lv.qty_base) or "0",
            notional_usdt=quantize_str(lv.price * lv.qty_base, 2) or "0.00",
        )
        for lv in book.bids[:max_levels]
    ]
    asks = [
        OrderBookLevelResponse(
            price=dec_to_str(lv.price) or "0",
            qty_base=dec_to_str(lv.qty_base) or "0",
            notional_usdt=quantize_str(lv.price * lv.qty_base, 2) or "0.00",
        )
        for lv in book.asks[:max_levels]
    ]
    return LegOrderBookResponse(
        symbol=leg.symbol,
        inst_type=leg.inst_type.value,
        leg_type=leg.leg_type.value,
        leg_role=leg.role.value,
        side=leg.side.value,
        best_bid=dec_to_str(best_bid),
        best_ask=dec_to_str(best_ask),
        mid_price=dec_to_str(mid),
        spread_bps=quantize_str(spread_bps, 2) if spread_bps is not None else None,
        ts_ms=book.ts_ms,
        bids=bids,
        asks=asks,
    )


def _negative_interest_tolerance_base(
    before_spot: Decimal,
    *,
    elapsed_ms: int,
    ref_price: Decimal | None,
) -> Decimal:
    """Compute bounded negative-direction borrow interest drift tolerance in base coins."""
    if before_spot >= Decimal("0"):
        return Decimal("0")
    elapsed_hours = max(Decimal("1"), Decimal(max(0, elapsed_ms)) / Decimal("3600000"))
    # High upper-bound hourly rate (~525% APR) + 1 billing boundary.
    rate_based = abs(before_spot) * Decimal("0.0006") * (elapsed_hours + Decimal("1"))
    if ref_price is not None and ref_price > Decimal("0"):
        min_buffer = Decimal("0.5") / ref_price
        hard_cap = Decimal("5") / ref_price
    else:
        min_buffer = Decimal("0")
        hard_cap = abs(before_spot) * Decimal("0.005")
    return min(hard_cap, max(rate_based, min_buffer))


def _spot_within_close_tolerance(
    direction: ArbDirection,
    before_spot: Decimal,
    actual_spot: Decimal,
    expected_spot: Decimal,
    *,
    elapsed_ms: int,
    ref_price: Decimal | None,
) -> bool:
    """Allow tiny rounding variance, plus bounded negative-side interest drift on NEGATIVE closes."""
    base_tol = min(abs(before_spot) * Decimal("1e-14"), Decimal("0.00000001"))
    diff = actual_spot - expected_spot
    if abs(diff) <= base_tol:
        return True
    if direction == ArbDirection.NEGATIVE and before_spot < Decimal("0") and diff < Decimal("0"):
        interest_tol = _negative_interest_tolerance_base(
            before_spot, elapsed_ms=elapsed_ms, ref_price=ref_price
        )
        return (-diff) <= max(base_tol, interest_tol)
    return False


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
    # Two-decimal formatting must not round an unfilled target up to 100.00%.
    if pct > Decimal("99.99") and not cfg.task.is_target_filled(gross_maker_base, maker_notional_usdt):
        return Decimal("99.99")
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
        close_premium_pct=dec_to_str(cfg.quoting.close_premium_pct),
        hard_max_unhedged_usdt=dec_to_str(cfg.risk.hard_max_unhedged_usdt) or "0",
        min_margin_ratio=dec_to_str(cfg.risk.min_margin_ratio),
        max_borrow_apr_pct=dec_to_str(cfg.risk.max_borrow_apr_pct),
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
        source_open_task_id: str | None = None,
        parent_snipe_task_id: str | None = None,
        on_event: Callable[[], Awaitable[None] | None] | None = None,
    ) -> None:
        self.task_id = task_id
        self.config = config
        self.engine = engine
        self.symbol_key = symbol_key
        self.source_open_task_id = source_open_task_id
        self.parent_snipe_task_id = parent_snipe_task_id
        self._on_event = on_event
        self.recent_fills: list[FillEvent] = []
        self.updated_ts_ms: int = now_ms()
        self.last_error: str | None = None
        self.runner: asyncio.Task[None] | None = None
        self.done: bool = False
        self.cleanup_baseline: tuple[Decimal, Decimal] | None = None
        self.auto_cleanup_authorized: bool = False
        self.stop_requested = False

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
        gateway_factory: Callable[..., BaseExchangeGateway] | None = None,
        engine_factory: Callable[..., ArbitrageExecutionEngine] | None = None,
        on_event: Callable[[], Awaitable[None] | None] | None = None,
        rate_limiter: OkxRateLimiter | None = None,
        hedge_tracker: HedgeLatencyTracker | None = None,
        risk_config_provider: Callable[[], GlobalRiskConfig] | None = None,
        reservation_manager: CapitalReservationManager | None = None,
        capital_risk_gate: GlobalCapitalRiskGate | None = None,
        account_gateway_provider: Callable[[], BaseExchangeGateway | None] | None = None,
        reconcile_blocked_provider: Callable[[], bool] | None = None,
        emergency_closing_provider: Callable[[], bool] | None = None,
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
        self.rate_limiter = rate_limiter
        self.hedge_tracker = hedge_tracker
        self._risk_config_provider = risk_config_provider or GlobalRiskConfig
        self.reservations = reservation_manager or CapitalReservationManager()
        self._account_gateway_provider = account_gateway_provider
        self._reconcile_blocked_provider = reconcile_blocked_provider
        self._emergency_closing_provider = emergency_closing_provider
        self.capital_risk_gate = capital_risk_gate or GlobalCapitalRiskGate(
            reservations=self.reservations,
            risk_config_provider=self._risk_config_provider,
            reconcile_blocked_provider=reconcile_blocked_provider,
            emergency_closing_provider=emergency_closing_provider,
            venue=venue.value,
            account_mode=default_account_mode or AccountMode.UNIFIED_MULTI_CCY,
        )

        self._lock = asyncio.Lock()
        self._close_request_lock = asyncio.Lock()
        self._active_tasks: dict[str, _ManagedTask] = {}
        self._symbol_locks: dict[tuple[str, str], str] = {}
        self._history_configs: dict[str, AppConfig] = {}
        self._source_open_task_ids: dict[str, str] = {}
        self._parent_snipe_task_ids: dict[str, str] = {}
        self._self_reserved_open_tasks: set[str] = set()
        self._last_errors: dict[str, str] = {}
        self._record_snapshot_cache: dict[str, tuple[Any, Any, TaskSnapshotResponse]] = {}
        self._external_open_sources = None
        self._external_stop_open = None
        self._external_close_guard = None
        self._close_generation = 0
        self._cleanup_guard = None

    def configure_cleanup_guard(self, guard):
        self._cleanup_guard = guard

    def configure_external_open_positions(self, *, sources, stop_open, close_guard=None):
        """Let the market-entry module share existing close ownership accounting."""
        self._external_open_sources = sources
        self._external_stop_open = stop_open
        self._external_close_guard = close_guard

    def market_close_activity(self) -> CloseActivity:
        symbols, progress = set(), []
        blocked = False
        for m in self._active_tasks.values():
            if m.config.task.action != ArbAction.CLOSE or m.done:
                continue
            symbols.add(m.config.task.symbol_base.upper())
            engine = m.engine
            blocked = blocked or m.stop_requested or engine.blocks_concurrent_entry()
            acc = engine.accumulator
            maker = engine._active_maker_order
            progress.append((m.task_id, acc.gross_maker_filled_base, acc.gross_taker_filled_base,
                             acc.confirmed_net_exposure_base,
                             (maker.client_order_id, maker.qty_base, maker.price) if maker else None))
        return CloseActivity(self._close_generation, frozenset(symbols), tuple(progress), blocked)

    def active_execution_allowances(self) -> dict[str, ActiveExecutionAllowance]:
        """Expose hard-max exposure allowances for healthy active Maker+Taker tasks."""
        allowed_states = {
            TaskState.RUNNING,
            TaskState.HEDGING,
            TaskState.PAUSED_BASIS,
            TaskState.TAIL_SWEEPING,
        }
        out: dict[str, ActiveExecutionAllowance] = {}
        for m in self._active_tasks.values():
            if m.done:
                continue
            engine = m.engine
            if engine.fsm.state not in allowed_states:
                continue
            if getattr(engine, "_hard_cap_breached", False) or getattr(
                engine, "_emergency_triggered", False
            ):
                continue
            if engine.accumulator.has_unknown_in_flight():
                continue
            ccy = m.config.task.symbol_base.upper()
            allowance = ActiveExecutionAllowance(
                task_id=m.task_id,
                action=m.config.task.action,
                hard_max_unhedged_usdt=m.config.risk.hard_max_unhedged_usdt,
            )
            prev = out.get(ccy)
            if prev is None or allowance.hard_max_unhedged_usdt > prev.hard_max_unhedged_usdt:
                out[ccy] = allowance
        return out

    async def startup(self) -> None:
        """Initialize SQLite WAL store and load persisted task metadata/configs."""
        await self.state_store.initialize()
        records = await self.state_store.list_task_records(limit=-1)
        for rec in records:
            rec = await self._correct_legacy_completion(rec)
            if rec.config_json:
                with suppress(Exception):
                    self._history_configs[rec.task_id] = AppConfig.model_validate_json(
                        rec.config_json
                    )
            if rec.source_open_task_id:
                self._source_open_task_ids[rec.task_id] = rec.source_open_task_id
            if rec.parent_snipe_task_id:
                self._parent_snipe_task_ids[rec.task_id] = rec.parent_snipe_task_id
            persisted_err, _ = _extract_persisted_error_and_reason(rec)
            if persisted_err:
                self._last_errors[rec.task_id] = persisted_err

        # An interrupted post-close check must never remain silently pending after restart.
        for task_id in await self.state_store.pending_close_audit_ids():
            rec = await self.state_store.load_task_record(task_id)
            cfg = self._resolve_config_for_record(rec)
            if cfg is not None and cfg.system.env == self.server_env:
                await self._verify_close_result(cfg, rec.state)

    async def _correct_legacy_completion(self, rec: TaskRecord) -> TaskRecord:
        if rec.state != TaskState.COMPLETED:
            return rec
        cfg = self._resolve_config_for_record(rec)
        if cfg is None or cfg.exchange.venue != self.venue or cfg.system.env != self.server_env:
            return rec
        acc = await self._replay_accumulator(rec.task_id, cfg, rec)
        eff_filled = cfg.task.effective_maker_filled_base(
            gross_maker_filled_base=acc.gross_maker_filled_base,
            net_maker_filled_base=acc.net_maker_filled_base,
        )
        if cfg.task.is_target_filled(eff_filled, acc.maker_filled_notional_usdt):
            return rec
        meta: dict[str, Any] = {}
        with suppress(ValueError, TypeError):
            old = json.loads(rec.metadata_json)
            if isinstance(old, dict):
                meta = old
        if not meta.get("stop_reason"):
            last_recorded = meta.get("blocking_reason") or meta.get("last_error") or meta.get("state_reason")
            reason = "历史完成状态已纠正：成交未达到目标，原最终停止原因未完整保存"
            if last_recorded:
                reason += f"；最后已记录异常：{last_recorded}"
            meta["stop_reason"] = reason
        meta.update(
            state_reason=meta["stop_reason"], legacy_state="completed",
            legacy_completion_corrected=True,
        )
        raw = json.dumps(meta, ensure_ascii=False)
        if not await self.state_store.correct_incomplete_completion(rec.task_id, raw):
            return await self.state_store.load_task_record(rec.task_id) or rec
        logger.warning(f"Corrected incomplete COMPLETED task {rec.task_id}; target remains unfilled")
        return replace(rec, state=TaskState.HALTED, metadata_json=raw)

    async def _resume_block_reason(self, rec: TaskRecord, cfg: AppConfig) -> str | None:
        if cfg.system.env != self.server_env or cfg.exchange.venue != self.venue:
            return "任务所属交易环境与当前环境不一致，不能继续执行。"
        if (rec.state not in {TaskState.IDLE, TaskState.PRE_CHECKING}
                and (rec.baseline_spot_base is None or rec.baseline_perp_base is None)):
            return "缺少原始持仓基线，无法安全恢复此任务，请先核对账户。"
        with suppress(ValueError, TypeError):
            meta = json.loads(rec.metadata_json)
            if (isinstance(meta, dict) and cfg.quoting.close_premium_pct is not None
                    and meta.get("state_reason") == "replace_premium_close"):
                return "该溢价平仓任务已被一键平仓接替，请刷新持仓后重新建单。"
            if isinstance(meta, dict) and meta.get("state_reason") == "replace_close_with_market":
                return "该限价平仓任务已被市价全平接替，请刷新持仓后重新建单。"
            if isinstance(meta, dict) and meta.get("remainder_below_minimum"):
                return "剩余目标低于交易所最小下单门槛，无法按原目标继续。"
        if await self.state_store.has_newer_linked_execution(rec.task_id):
            return "后续平仓任务已有订单活动，旧平仓目标已过期，请重新生成平仓任务。"
        if cfg.task.action == ArbAction.OPEN:
            close_ids = set(await self.state_store.linked_close_task_ids(rec.task_id))
            close_ids.update(tid for tid, _ in await self.state_store.portfolio_close_allocations(rec.task_id))
            for close_id in close_ids:
                audit = await self.state_store.load_close_audit(close_id)
                if audit and audit.get("auto_cleanup"):
                    return "此开仓任务已进入一键平仓复核，请核对账户后新建任务。"
                orders = await self.state_store.load_task_orders(close_id)
                if (any(o.order.filled_qty_base > 0 or not o.order.status.is_terminal
                        or o.submission_unknown for o in orders)
                        or await self.state_store.load_task_fills(close_id)):
                    return "此开仓任务已有平仓成交或待确认平仓单，不能沿用旧持仓基线继续；请新建任务。"
        return None

    @staticmethod
    def _target_snapshot_fields(
        cfg: AppConfig | None, acc: ExposureAccumulator, state: TaskState,
        ref_price: Decimal | None, metadata: dict[str, Any],
    ) -> dict[str, Any]:
        if cfg is None:
            return {"stop_reason": metadata.get("stop_reason")}
        eff_filled = cfg.task.effective_maker_filled_base(
            gross_maker_filled_base=acc.gross_maker_filled_base,
            net_maker_filled_base=acc.net_maker_filled_base,
        )
        reached = cfg.task.is_target_filled(eff_filled, acc.maker_filled_notional_usdt)
        remaining_base: Decimal | None = None
        if cfg.task.target_notional_usdt is not None:
            remaining_u = max(Decimal("0"), cfg.task.target_notional_usdt - acc.maker_filled_notional_usdt)
        else:
            remaining_base = max(Decimal("0"), cfg.task.target_base_qty - eff_filled)
            remaining_u = remaining_base * ref_price if ref_price is not None and ref_price > 0 else None
        label = state.value.upper()
        if state == TaskState.HALTED:
            label = "部分成交已停止" if acc.gross_maker_filled_base > 0 and not reached else "已停止"
        elif state == TaskState.COMPLETED:
            label = "目标已完成"
        stop_reason = metadata.get("stop_reason")
        if state == TaskState.HALTED and not stop_reason:
            stop_reason = metadata.get("halt_reason") or metadata.get("state_reason")
        stop_reason = {
            "manual_stop": "用户手动停止任务",
            "replace_premium_close": "已停止溢价平仓，准备一键平仓",
            "replace_close_with_market": "已停止限价平仓，准备市价全平",
            "server_shutdown": "服务重启时停止任务，可继续执行剩余目标",
            "cancelled": "执行已取消，可在核验后继续剩余目标",
        }.get(stop_reason, stop_reason)
        return {
            "target_reached": reached,
            "remaining_notional_usdt": dec_to_str(remaining_u),
            "remaining_base_qty": dec_to_str(remaining_base),
            "state_label": label,
            "stop_reason": stop_reason,
        }

    async def shutdown(self) -> None:
        """Gracefully stop all running engines (cancel Makers & sweep tail) before closing DB."""
        async with self._lock:
            active_list = list(self._active_tasks.values())
            for managed in active_list:
                managed.stop_requested = True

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

    @asynccontextmanager
    async def reserve_cleanup(self, ccy: str):
        pair = (f"{ccy}-USDT", f"{ccy}-USDT-SWAP")
        async with self._lock:
            await self._check_symbol_available(pair, "")
            self._symbol_locks[pair] = "manual-cleanup"
        try:
            yield
        finally:
            self._symbol_locks.pop(pair, None)

    async def start_task(
        self, req: TaskCreateRequest, *,
        portfolio_allocations: dict[str, str] | None = None,
        auto_cleanup: bool = False,
    ) -> TaskSnapshotResponse:
        """Validate, persist, and launch a new OKX arbitrage task in the background."""
        self._validate_request_env(req.env)
        if req.action == ArbAction.CLOSE and self._external_stop_open:
            await self._external_stop_open(ccy=extract_base_ccy(req.spot_symbol), settle=True)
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

            owned = None
            cleanup_baseline = None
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
                owned = await self._remaining_legs(source.task_id, acc, cfg.task.direction)
                available = self._paired_capacity(cfg.task.direction, *owned)
                if cfg.task.target_base_qty is None or cfg.task.target_base_qty > available:
                    raise ValueError(f"Close target exceeds remaining paired quantity {available}.")

            creds = self._credentials_provider()
            expected_sim = self.server_env == Environment.DEMO
            if creds.simulated != expected_sim:
                raise ConfigValidationError(
                    f"Gateway simulated={creds.simulated} conflicts with "
                    f"server_env={self.server_env.value!r}."
                )

            created_bus: AsyncEventBus | None = None
            created_gw: BaseExchangeGateway | None = None
            if cfg.task.action == ArbAction.CLOSE:
                created_bus = AsyncEventBus()
                created_gw = self._create_gateway(cfg.exchange, creds, created_bus)
                try:
                    await created_gw.connect()
                    spot, debt, perp = await self._live_close_positions_with_debt(cfg, created_gw)
                    positions = (spot, perp)
                    self._validate_close_direction_and_positions(
                        cfg.task.direction,
                        spot,
                        perp,
                        debt=debt,
                        leg_plan=build_leg_plan(cfg),
                    )
                    capacity = self._paired_capacity(cfg.task.direction, *positions)
                    # Account-wide currency operations cannot be scoped to a partial close.
                    if (auto_cleanup and self.venue == VenueId.OKX
                            and cfg.task.target_base_qty == capacity
                            and (portfolio_allocations is not None or owned == positions)):
                        cleanup_baseline = positions
                    if cfg.task.target_base_qty is None:
                        book = await created_gw.get_orderbook(cfg.task.spot_symbol, InstrumentType.SPOT)
                        price = book.mid_price
                        if price is None or price <= 0:
                            raise ValueError("无法确认平仓参考价格，请刷新后重试。")
                        spot_inst = (InstrumentType.SPOT if cfg.task.direction == ArbDirection.POSITIVE
                                     else InstrumentType.MARGIN)
                        spot_meta, perp_meta = await asyncio.gather(
                            created_gw.get_instrument_meta(cfg.task.spot_symbol, spot_inst),
                            created_gw.get_instrument_meta(cfg.task.perp_symbol, InstrumentType.PERP),
                        )
                        qty = truncate_to_step(
                            cfg.task.compute_required_base_qty(price),
                            paired_order_increment(spot_meta, perp_meta),
                        )
                        cfg = cfg.model_copy(update={"task": cfg.task.model_copy(update={
                            "target_base_qty": qty, "target_notional_usdt": None,
                        })})
                    if cfg.task.target_base_qty <= 0 or cfg.task.target_base_qty > capacity:
                        raise ValueError(
                            f"平仓目标超过交易所当前可配对仓位 {capacity}；"
                            "请刷新持仓。单腿余仓请使用减仓拉平清理，禁止盲目继续双腿平仓。"
                        )
                except Exception:
                    await created_gw.close()
                    raise
            if cfg.task.action == ArbAction.OPEN:
                created_bus = AsyncEventBus()
                created_gw = self._create_gateway(cfg.exchange, creds, created_bus)
                try:
                    await created_gw.connect()
                    cfg, planned_notional = await self._enforce_open_risk_gate_locked(
                        cfg,
                        creds,
                        task_id=task_id,
                        parent_snipe_task_id=req.parent_snipe_task_id,
                        gateway=created_gw,
                    )
                except Exception:
                    with suppress(Exception):
                        await created_gw.close()
                    raise
                if not req.parent_snipe_task_id:
                    await self.reservations.restore_reservation(
                        task_id, cfg.task.symbol_base, planned_notional
                    )
                    self._self_reserved_open_tasks.add(task_id)

            try:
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
                    parent_snipe_task_id=req.parent_snipe_task_id,
                )
                self._history_configs[task_id] = cfg
                if req.source_open_task_id:
                    self._source_open_task_ids[task_id] = req.source_open_task_id
                if req.parent_snipe_task_id:
                    self._parent_snipe_task_ids[task_id] = req.parent_snipe_task_id
                self._last_errors.pop(task_id, None)

                if cfg.task.action == ArbAction.CLOSE:
                    await self.state_store.save_close_audit(
                        task_id,
                        scope="portfolio" if portfolio_allocations is not None else "task",
                        allocations=portfolio_allocations or {},
                        result={"status": "pending", "auto_cleanup": True} if cleanup_baseline else None,
                    )

                managed = self._launch_engine_locked(
                    cfg,
                    creds,
                    sym_key,
                    source_open_task_id=req.source_open_task_id,
                    parent_snipe_task_id=req.parent_snipe_task_id,
                    bus=created_bus,
                    gateway=created_gw,
                    force_market_mode=req.force_market_mode,
                )
                # Only the original live runner (or explicit user resume_task of an
                # authorized close) carries permission to write. Restart audits stay read-only.
                managed.cleanup_baseline = cleanup_baseline
                managed.auto_cleanup_authorized = cleanup_baseline is not None
            except Exception:
                if created_gw is not None:
                    with suppress(Exception):
                        await created_gw.close()
                if task_id in self._self_reserved_open_tasks:
                    self._self_reserved_open_tasks.discard(task_id)
                    await self.reservations.release(task_id, cfg.task.symbol_base)
                raise

        return await self._snapshot_from_managed(managed)

    async def resume_task(self, task_id: str) -> TaskSnapshotResponse:
        """Resume an interrupted non-completed historical task from its SQLite checkpoint."""
        async with self._lock:
            if task_id in self._active_tasks:
                raise TaskConflictError(f"Task {task_id!r} is already running.")

            rec = await self.state_store.load_task_record(task_id)
            if rec is None:
                raise TaskNotFoundError(f"Task {task_id!r} not found.")
            rec = await self._correct_legacy_completion(rec)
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
            resume_block = await self._resume_block_reason(rec, cfg)
            if resume_block:
                raise TaskConflictError(resume_block)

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

            if cfg.task.action == ArbAction.CLOSE and self._external_stop_open:
                await self._external_stop_open(ccy=cfg.task.symbol_base, settle=True)
            self._last_errors.pop(task_id, None)
            src_open = rec.source_open_task_id or self._source_open_task_ids.get(task_id)
            if src_open:
                self._source_open_task_ids[task_id] = src_open
            parent_snipe = rec.parent_snipe_task_id or self._parent_snipe_task_ids.get(task_id)
            if parent_snipe:
                self._parent_snipe_task_ids[task_id] = parent_snipe

            created_bus: AsyncEventBus | None = None
            created_gw: BaseExchangeGateway | None = None
            if cfg.task.action == ArbAction.OPEN:
                acc_hist = await self._replay_accumulator(task_id, cfg, rec)
                rem_notional: Decimal | None = None
                if cfg.task.target_notional_usdt is not None:
                    rem_notional = max(
                        Decimal("0"),
                        cfg.task.target_notional_usdt - acc_hist.maker_filled_notional_usdt,
                    )
                elif cfg.task.target_base_qty is not None:
                    rem_base = max(
                        Decimal("0"),
                        cfg.task.target_base_qty - acc_hist.gross_maker_filled_base,
                    )
                    if rem_base <= Decimal("0"):
                        rem_notional = Decimal("0")
                if rem_notional is None or rem_notional > Decimal("0"):
                    has_open_exposure = (
                        acc_hist.confirmed_net_exposure_base != Decimal("0")
                        or acc_hist.in_flight_hedge_qty_base > Decimal("0")
                        or any((not o.order.status.is_terminal) or o.submission_unknown for o in orders)
                    )
                    created_bus = AsyncEventBus()
                    created_gw = self._create_gateway(cfg.exchange, creds, created_bus)
                    try:
                        await created_gw.connect()
                        cfg, planned_notional = await self._enforce_open_risk_gate_locked(
                            cfg,
                            creds,
                            task_id=task_id,
                            parent_snipe_task_id=parent_snipe,
                            planned_notional_override=rem_notional,
                            gateway=created_gw,
                        )
                        if not parent_snipe:
                            await self.reservations.restore_reservation(
                                task_id, cfg.task.symbol_base, planned_notional
                            )
                            self._self_reserved_open_tasks.add(task_id)
                    except ConfigValidationError as exc:
                        if has_open_exposure:
                            logger.warning(
                                f"Resumed task {task_id} blocked by open risk gate ({exc}); "
                                "launching in recovery/unwind mode (new Maker orders remain gated)."
                            )
                        else:
                            with suppress(Exception):
                                await created_gw.close()
                            raise
                    except Exception:
                        with suppress(Exception):
                            await created_gw.close()
                        raise

            persisted_force_market = False
            if rec.metadata_json:
                with suppress(ValueError, TypeError):
                    parsed_meta = json.loads(rec.metadata_json)
                    if isinstance(parsed_meta, dict):
                        persisted_force_market = bool(parsed_meta.get("force_market_mode", False))

            resume_cleanup_baseline: tuple[Decimal, Decimal] | None = None
            resume_auto_cleanup = False
            if cfg.task.action == ArbAction.CLOSE:
                existing_audit = await self.state_store.load_close_audit(task_id)
                acc_hist = await self._replay_accumulator(task_id, cfg, rec)
                eff_filled = cfg.task.effective_maker_filled_base(
                    gross_maker_filled_base=acc_hist.gross_maker_filled_base,
                    net_maker_filled_base=acc_hist.net_maker_filled_base,
                )
                rem_target = (
                    max(Decimal("0"), cfg.task.target_base_qty - eff_filled)
                    if cfg.task.target_base_qty is not None
                    else None
                )
                created_bus = AsyncEventBus()
                created_gw = self._create_gateway(cfg.exchange, creds, created_bus)
                try:
                    await created_gw.connect()
                    live_spot, live_debt, live_perp = await self._live_close_positions_with_debt(
                        cfg, created_gw
                    )
                    if rem_target is None or rem_target > Decimal("0"):
                        self._validate_close_direction_and_positions(
                            cfg.task.direction,
                            live_spot,
                            live_perp,
                            debt=live_debt,
                            leg_plan=build_leg_plan(cfg),
                        )
                    live_capacity = self._paired_capacity(cfg.task.direction, live_spot, live_perp)
                    if (
                        existing_audit is not None
                        and bool(existing_audit.get("auto_cleanup"))
                        and self.venue == VenueId.OKX
                        and rec.baseline_spot_base is not None
                        and rec.baseline_perp_base is not None
                        and rem_target is not None
                        and live_capacity <= rem_target + abs(acc_hist.confirmed_net_exposure_base)
                        and abs(live_perp) <= abs(rec.baseline_perp_base)
                    ):
                        resume_auto_cleanup = True
                        resume_cleanup_baseline = (rec.baseline_spot_base, rec.baseline_perp_base)
                except Exception:
                    with suppress(Exception):
                        await created_gw.close()
                    raise
                if existing_audit is not None:
                    await self.state_store.save_close_audit(
                        task_id,
                        scope=str(existing_audit.get("scope") or "task"),
                        allocations=dict(existing_audit.get("allocations") or {}),
                        result={"status": "pending", "auto_cleanup": resume_auto_cleanup},
                    )

            try:
                managed = self._launch_engine_locked(
                    cfg,
                    creds,
                    sym_key,
                    preloaded_fills=fills,
                    source_open_task_id=src_open,
                    parent_snipe_task_id=parent_snipe,
                    bus=created_bus,
                    gateway=created_gw,
                    force_market_mode=persisted_force_market,
                )
                if resume_auto_cleanup:
                    managed.cleanup_baseline = resume_cleanup_baseline
                    managed.auto_cleanup_authorized = True
            except Exception:
                if created_gw is not None:
                    with suppress(Exception):
                        await created_gw.close()
                if task_id in self._self_reserved_open_tasks:
                    self._self_reserved_open_tasks.discard(task_id)
                    await self.reservations.release(task_id, cfg.task.symbol_base)
                raise

        return await self._snapshot_from_managed(managed)

    def _create_gateway(
        self, ex_cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus
    ) -> BaseExchangeGateway:
        if self.rate_limiter is not None:
            try:
                sig = inspect.signature(self._gateway_factory)
                if "rate_limiter" in sig.parameters or any(
                    p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
                ):
                    return self._gateway_factory(ex_cfg, creds, bus, rate_limiter=self.rate_limiter)
            except (TypeError, ValueError):
                pass
        return self._gateway_factory(ex_cfg, creds, bus)

    def _build_pre_order_risk_gate(
        self,
        cfg: AppConfig,
        parent_snipe_task_id: str | None,
        gateway: BaseExchangeGateway,
        engine_ref: list[ArbitrageExecutionEngine] | None = None,
    ) -> Callable[[OrderRequest], Awaitable[tuple[bool, str]]]:
        async def _gate(req: OrderRequest) -> tuple[bool, str]:
            ref_price = req.price if req.price is not None and req.price > Decimal("0") else None
            planned_slice = (
                (req.qty_base * ref_price)
                if ref_price is not None and req.qty_base > Decimal("0")
                else cfg.quoting.single_slice_usdt
            )
            also_exclude = {parent_snipe_task_id} if parent_snipe_task_id else None
            ext_open = await self._compute_external_active_open_usdt(
                excluding_task_id=cfg.task.task_id,
                also_exclude_task_ids=also_exclude,
            )
            global_cfg = self._risk_config_provider()
            is_live_okx = (
                cfg.exchange.venue == VenueId.OKX
                and not getattr(getattr(gateway, "credentials", None), "simulated", True)
                and callable(getattr(gateway, "get_confirmed_cross_leverage", None))
            )
            eng = engine_ref[0] if engine_ref else None
            confirmed_perp = eng.confirmed_perp_leverage if eng is not None else None
            confirmed_margin = eng.confirmed_margin_leverage if eng is not None else None
            res = await self.capital_risk_gate.evaluate_open_risk(
                ccy=cfg.task.symbol_base,
                spot_symbol=cfg.task.spot_symbol,
                perp_symbol=cfg.task.perp_symbol,
                direction=cfg.task.direction,
                planned_notional_usdt=planned_slice,
                single_slice_usdt=cfg.quoting.single_slice_usdt,
                ref_price=ref_price,
                gateway=gateway,
                excluding_task_id=cfg.task.task_id,
                also_exclude_task_ids=also_exclude,
                external_active_open_usdt=ext_open,
                task_min_margin_ratio=(
                    cfg.risk.min_margin_ratio if global_cfg.margin_ratio_gate_enabled else None
                ),
                perp_leverage=None if is_live_okx else Decimal(str(cfg.exchange.leverage)),
                margin_leverage=None if is_live_okx else Decimal(str(cfg.exchange.margin_leverage)),
                confirmed_perp_leverage=confirmed_perp,
                confirmed_margin_leverage=confirmed_margin,
                prefer_official_simulation=False,
            )
            return res.allowed, res.reason

        return _gate

    async def _compute_external_active_open_usdt(
        self,
        *,
        excluding_task_id: str | None = None,
        also_exclude_task_ids: set[str] | None = None,
    ) -> Decimal:
        total = Decimal("0")
        excluded = set(also_exclude_task_ids or set())
        if excluding_task_id:
            excluded.add(excluding_task_id)
        for m in list(self._active_tasks.values()):
            if m.task_id in excluded or (m.parent_snipe_task_id and m.parent_snipe_task_id in excluded):
                continue
            if m.config.task.action != ArbAction.OPEN:
                continue
            held = await self.reservations.reserved_for_task(m.task_id)
            parent_held = (
                await self.reservations.reserved_for_task(m.parent_snipe_task_id)
                if m.parent_snipe_task_id
                else Decimal("0")
            )
            if held <= Decimal("0") and parent_held <= Decimal("0"):
                rem = m.config.task.target_notional_usdt or Decimal("0")
                filled = m.engine.accumulator.maker_filled_notional_usdt
                if rem > filled:
                    total += rem - filled
        return total

    async def _enforce_open_risk_gate_locked(
        self,
        cfg: AppConfig,
        creds: ExchangeCredentials,
        *,
        task_id: str,
        parent_snipe_task_id: str | None = None,
        planned_notional_override: Decimal | None = None,
        gateway: BaseExchangeGateway | None = None,
    ) -> tuple[AppConfig, Decimal]:
        global_cfg = self._risk_config_provider()
        if global_cfg.margin_ratio_gate_enabled:
            eff_min_mr: Decimal | None = max(
                cfg.risk.min_margin_ratio or Decimal("0"),
                global_cfg.min_margin_ratio,
            )
            if eff_min_mr != cfg.risk.min_margin_ratio:
                cfg = cfg.model_copy(
                    update={"risk": cfg.risk.model_copy(update={"min_margin_ratio": eff_min_mr})}
                )
        else:
            eff_min_mr = None
            if cfg.risk.min_margin_ratio is not None:
                cfg = cfg.model_copy(
                    update={"risk": cfg.risk.model_copy(update={"min_margin_ratio": None})}
                )

        gw = gateway or (
            self._account_gateway_provider() if self._account_gateway_provider is not None else None
        )
        ephemeral_gw: BaseExchangeGateway | None = None
        if gw is None:
            ephemeral_gw = self._create_gateway(cfg.exchange, creds, AsyncEventBus())
            await ephemeral_gw.connect()
            gw = ephemeral_gw

        try:
            ref_price: Decimal | None = None
            with suppress(Exception):
                ob = await gw.get_orderbook(cfg.task.spot_symbol, InstrumentType.SPOT, depth=5)
                if ob is not None:
                    ref_price = ob.mid_price

            planned_notional = planned_notional_override or cfg.task.target_notional_usdt
            if planned_notional is None or planned_notional <= Decimal("0"):
                if (
                    cfg.task.target_base_qty is not None
                    and ref_price is not None
                    and ref_price > Decimal("0")
                ):
                    planned_notional = cfg.task.target_base_qty * ref_price
                else:
                    raise ConfigValidationError(
                        f"无法确定 {cfg.task.spot_symbol} 计划开仓名义价值 (缺少参考价或 target_notional_usdt)，风控拒绝开仓"
                    )

            also_exclude = {parent_snipe_task_id} if parent_snipe_task_id else None
            ext_open = await self._compute_external_active_open_usdt(
                excluding_task_id=task_id,
                also_exclude_task_ids=also_exclude,
            )
            is_live_okx = (
                cfg.exchange.venue == VenueId.OKX
                and not creds.simulated
                and callable(getattr(gw, "get_confirmed_cross_leverage", None))
            )
            confirmed_perp: Decimal | None = None
            confirmed_margin: Decimal | None = None
            no_global_block = (
                not global_cfg.pause_new_tasks
                and not global_cfg.reduce_only_mode
                and not (callable(self._emergency_closing_provider) and self._emergency_closing_provider())
                and not (callable(self._reconcile_blocked_provider) and self._reconcile_blocked_provider())
            )
            if (
                is_live_okx
                and no_global_block
                and cfg.task.action == ArbAction.OPEN
                and cfg.exchange.auto_apply_open_leverage
                and callable(getattr(gw, "ensure_open_cross_leverage", None))
            ):
                await gw.configure_account_for_arb(
                    perp_symbol=cfg.task.perp_symbol,
                    leverage=cfg.exchange.leverage,
                    margin_mode=cfg.exchange.margin_mode,
                )
                planned_base_qty = (
                    cfg.task.target_base_qty
                    if cfg.task.target_base_qty is not None
                    else (
                        planned_notional / ref_price
                        if ref_price is not None and ref_price > Decimal("0")
                        else Decimal("0")
                    )
                )
                confirmed = await gw.ensure_open_cross_leverage(
                    base_ccy=cfg.task.symbol_base,
                    perp_symbol=cfg.task.perp_symbol,
                    target_perp_leverage=cfg.exchange.leverage,
                    target_margin_leverage=cfg.exchange.margin_leverage,
                    include_margin=(cfg.task.direction == ArbDirection.NEGATIVE),
                    planned_add_base_qty=planned_base_qty,
                )
                confirmed_perp = Decimal(str(confirmed["perp"]))
                confirmed_margin = (
                    Decimal(str(confirmed["margin"]))
                    if cfg.task.direction == ArbDirection.NEGATIVE
                    else None
                )

            res = await self.capital_risk_gate.evaluate_open_risk(
                ccy=cfg.task.symbol_base,
                spot_symbol=cfg.task.spot_symbol,
                perp_symbol=cfg.task.perp_symbol,
                direction=cfg.task.direction,
                planned_notional_usdt=planned_notional,
                single_slice_usdt=cfg.quoting.single_slice_usdt,
                ref_price=ref_price,
                gateway=gw,
                excluding_task_id=task_id,
                also_exclude_task_ids=also_exclude,
                external_active_open_usdt=ext_open,
                task_min_margin_ratio=eff_min_mr,
                perp_leverage=None if is_live_okx else Decimal(str(cfg.exchange.leverage)),
                margin_leverage=None if is_live_okx else Decimal(str(cfg.exchange.margin_leverage)),
                confirmed_perp_leverage=confirmed_perp,
                confirmed_margin_leverage=confirmed_margin,
                prefer_official_simulation=True,
            )
            if not res.allowed:
                if (
                    is_live_okx
                    and cfg.task.action == ArbAction.OPEN
                    and res.simulation_mode not in {"blocked", "unavailable", "unconfirmed_leverage"}
                    and Decimal("0") < res.max_allowed_notional_usdt < planned_notional
                ):
                    clamped_notional = res.max_allowed_notional_usdt
                    retry_res = await self.capital_risk_gate.evaluate_open_risk(
                        ccy=cfg.task.symbol_base,
                        spot_symbol=cfg.task.spot_symbol,
                        perp_symbol=cfg.task.perp_symbol,
                        direction=cfg.task.direction,
                        planned_notional_usdt=clamped_notional,
                        single_slice_usdt=min(cfg.quoting.single_slice_usdt, clamped_notional),
                        ref_price=ref_price,
                        gateway=gw,
                        excluding_task_id=task_id,
                        also_exclude_task_ids=also_exclude,
                        external_active_open_usdt=ext_open,
                        task_min_margin_ratio=eff_min_mr,
                        perp_leverage=None,
                        margin_leverage=None,
                        confirmed_perp_leverage=confirmed_perp,
                        confirmed_margin_leverage=confirmed_margin,
                        prefer_official_simulation=True,
                    )
                    if retry_res.allowed:
                        logger.info(
                            f"Open risk gate clamped initial reservation for {task_id} from "
                            f"{planned_notional:.2f} to {clamped_notional:.2f} USDT "
                            f"(confirmed perp={confirmed_perp}, margin={confirmed_margin})"
                        )
                        return cfg, clamped_notional
                raise ConfigValidationError(f"全局资金与保证金风控拒绝开仓: {res.reason}")
            return cfg, planned_notional
        finally:
            if ephemeral_gw is not None:
                with suppress(Exception):
                    await ephemeral_gw.close()

    def _launch_engine_locked(
        self,
        cfg: AppConfig,
        creds: ExchangeCredentials,
        sym_key: tuple[str, str],
        *,
        preloaded_fills: list[FillEvent] | None = None,
        source_open_task_id: str | None = None,
        parent_snipe_task_id: str | None = None,
        bus: AsyncEventBus | None = None,
        gateway: BaseExchangeGateway | None = None,
        force_market_mode: bool = False,
    ) -> _ManagedTask:
        # No await between the last mutual-exclusion check and publication.
        if cfg.task.action == ArbAction.CLOSE and self._external_close_guard:
            self._external_close_guard(cfg.task.symbol_base)
        if (
            not self._risk_config_provider().margin_ratio_gate_enabled
            and cfg.risk.min_margin_ratio is not None
        ):
            cfg = cfg.model_copy(
                update={"risk": cfg.risk.model_copy(update={"min_margin_ratio": None})}
            )
        bus = bus or AsyncEventBus()
        gateway = gateway or self._create_gateway(cfg.exchange, creds, bus)
        engine_ref: list[ArbitrageExecutionEngine] = []
        engine_kwargs: dict[str, Any] = {
            "state_store": self.state_store,
            "notifier": self.notifier,
        }
        try:
            sig = inspect.signature(self._engine_factory)
            has_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values())
            if self.hedge_tracker is not None and (has_kw or "hedge_tracker" in sig.parameters):
                engine_kwargs["hedge_tracker"] = self.hedge_tracker
            if has_kw or "pre_order_risk_gate" in sig.parameters:
                gate_sig = inspect.signature(self._build_pre_order_risk_gate)
                if "engine_ref" in gate_sig.parameters:
                    engine_kwargs["pre_order_risk_gate"] = self._build_pre_order_risk_gate(
                        cfg, parent_snipe_task_id, gateway, engine_ref=engine_ref
                    )
                else:
                    engine_kwargs["pre_order_risk_gate"] = self._build_pre_order_risk_gate(
                        cfg, parent_snipe_task_id, gateway
                    )
            if parent_snipe_task_id and (has_kw or "parent_snipe_task_id" in sig.parameters):
                engine_kwargs["parent_snipe_task_id"] = parent_snipe_task_id
            if force_market_mode and (has_kw or "force_market_mode" in sig.parameters):
                engine_kwargs["force_market_mode"] = force_market_mode
        except (TypeError, ValueError):
            pass
        engine = self._engine_factory(
            cfg,
            gateway,
            bus,
            **engine_kwargs,
        )
        if force_market_mode and not getattr(engine, "force_market_mode", False):
            engine._force_market_mode = True
        engine_ref.append(engine)
        managed = _ManagedTask(
            task_id=cfg.task.task_id,
            config=cfg,
            engine=engine,
            symbol_key=sym_key,
            source_open_task_id=source_open_task_id,
            parent_snipe_task_id=parent_snipe_task_id,
            on_event=self._on_event,
        )
        if preloaded_fills:
            managed.recent_fills = list(preloaded_fills[-50:])
        if cfg.task.action == ArbAction.CLOSE:
            self._close_generation += 1
        self._active_tasks[cfg.task.task_id] = managed
        self._symbol_locks[sym_key] = cfg.task.task_id
        managed.runner = asyncio.create_task(
            self._run_managed_task(managed),
            name=f"arb-task-{cfg.task.task_id}",
        )
        return managed

    async def _run_managed_task(self, managed: _ManagedTask) -> None:
        task_id = managed.task_id
        settled = False
        try:
            await managed.engine.start()
            settled = (managed.engine.fsm.state == TaskState.COMPLETED
                       or getattr(managed.engine, "settled_below_minimum", False) is True)
        except asyncio.CancelledError:
            logger.info(f"Supervised task {task_id} cancelled")
        except Exception as exc:
            logger.warning(f"Supervised task {task_id} exited with error: {exc}")
            managed.last_error = str(exc)
            self._last_errors[task_id] = str(exc)
        finally:
            if managed.config.task.action == ArbAction.CLOSE:
                # Keep the pair reserved through reconciliation and any authorized sweep.
                try:
                    await self._verify_close_result(
                        managed.config, managed.engine.fsm.state,
                        cleanup=(
                            managed
                            if settled
                            and (managed.auto_cleanup_authorized or managed.cleanup_baseline)
                            and not managed.stop_requested
                            else None
                        ),
                    )
                except asyncio.CancelledError:
                    # Do not leave the symbol permanently reserved after stop/shutdown.
                    logger.warning("平仓复核被取消 {}，请核对交易所记录", task_id)
                except Exception:
                    logger.exception("平仓复核失败 {}", task_id)
            async with self._lock:
                if managed.engine.fsm.state == TaskState.COMPLETED:
                    self._last_errors.pop(task_id, None)
                elif managed.engine.last_error:
                    managed.last_error = managed.engine.last_error
                    self._last_errors[task_id] = managed.engine.last_error
                managed.done = True
                if self._active_tasks.get(task_id) is managed:
                    self._active_tasks.pop(task_id, None)
                if self._symbol_locks.get(managed.symbol_key) == task_id:
                    self._symbol_locks.pop(managed.symbol_key, None)
                self_reserved = task_id in self._self_reserved_open_tasks
                if self_reserved:
                    self._self_reserved_open_tasks.discard(task_id)
            if self_reserved:
                with suppress(Exception):
                    await self.reservations.release(task_id, managed.config.task.symbol_base)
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
            managed.stop_requested = True
            await managed.engine.stop_gracefully(reason=reason)

        if managed.runner is not None and not managed.runner.done():
            try:
                await asyncio.wait_for(asyncio.shield(managed.runner), timeout=5.0)
            except TimeoutError:
                managed.runner.cancel()
                with suppress(Exception, asyncio.CancelledError):
                    await managed.runner

        return await self.get_task_snapshot(task_id)

    async def update_close_premium(self, task_id: str, target: Decimal) -> TaskSnapshotResponse:
        async with self._close_request_lock:
            async with self._lock:
                managed = self._active_tasks.get(task_id)
            if managed is None or managed.stop_requested:
                raise TaskConflictError("溢价平仓任务已停止，请刷新持仓")
            await managed.engine.update_close_premium(target)
            await managed._emit_change()
            return await self.get_task_snapshot(task_id)

    async def switch_task_to_market_hedge(self, task_id: str) -> TaskSnapshotResponse:
        """Switch an active running task from passive Maker quoting to dual-Market execution."""
        async with self._lock:
            managed = self._active_tasks.get(task_id)

        if managed is None:
            rec = await self.state_store.load_task_record(task_id)
            if rec is None:
                raise TaskNotFoundError(f"Task {task_id!r} not found.")
            raise TaskConflictError(f"Task {task_id!r} is not currently active.")

        await managed.engine.enable_market_hedge_mode()
        await managed._emit_change()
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

    async def close_task_now(
        self,
        task_id: str,
        *,
        auto_cleanup: bool = False,
        force_market_mode: bool = False,
    ) -> TaskSnapshotResponse:
        """One-click close: stop active open task if needed and immediately start its close task."""
        async with self._lock:
            managed = self._active_tasks.get(task_id)
            active_linked = [
                m.task_id
                for m in self._active_tasks.values()
                if m.source_open_task_id == task_id
            ]

        if active_linked:
            raise TaskConflictError(
                f"Task {task_id!r} already has an active close task running ({active_linked[0]})."
            )

        rec = await self.state_store.load_task_record(task_id)
        if managed is None and rec is None:
            raise TaskNotFoundError(f"Task {task_id!r} not found.")

        if managed is not None:
            await self.stop_task(task_id, reason="one_click_close")

        draft_resp = await self.create_close_draft(task_id)
        draft = dict(draft_resp.draft)
        quoting = dict(draft.get("quoting") or {})
        raw_basis = quoting.get("min_acceptable_basis_bps")
        try:
            cur_basis = Decimal(str(raw_basis)) if raw_basis not in (None, "") else Decimal("-5.0")
        except Exception:
            cur_basis = Decimal("-5.0")
        quoting["min_acceptable_basis_bps"] = dec_to_str(min(cur_basis, Decimal("-50.0"))) or "-50"
        draft["quoting"] = quoting
        draft["force_market_mode"] = bool(force_market_mode)

        req = TaskCreateRequest.model_validate(draft)
        return await self.start_task(req, auto_cleanup=auto_cleanup)

    async def close_portfolio_position_now(
        self, payload: PortfolioCloseNowRequest, *, auto_cleanup: bool = False
    ) -> TaskSnapshotResponse:
        """Close the requested account-level paired quantity across all source tasks."""
        async with self._close_request_lock:
            return await self._close_portfolio_position_now(payload, auto_cleanup=auto_cleanup)

    async def _close_portfolio_position_now(
        self, payload: PortfolioCloseNowRequest, *, auto_cleanup: bool = False
    ) -> TaskSnapshotResponse:
        spot_sym = payload.spot_symbol.strip().upper()
        perp_sym = payload.perp_symbol.strip().upper()
        sym_key = _symbol_pair_key(spot_sym, perp_sym)
        if self._external_stop_open:
            await self._external_stop_open(ccy=extract_base_ccy(spot_sym), settle=True)
        async with self._lock:
            matching = [m for m in self._active_tasks.values() if m.symbol_key == sym_key]
        if payload.replace_premium_task_id:
            if (len(matching) != 1 or matching[0].task_id != payload.replace_premium_task_id
                    or matching[0].config.quoting.close_premium_pct is None
                    or matching[0].config.task.direction != payload.direction
                    or matching[0].stop_requested or matching[0].engine.fsm.is_terminal):
                raise TaskConflictError("溢价平仓任务已变化，请刷新持仓后重试")
            previous = matching.pop()
            await self.stop_task(previous.task_id, reason="replace_premium_close")
            settled = await self.get_execution_settlement_status(previous.task_id)
            if (not settled["is_terminal"] or settled["has_unknown_orders"]
                    or settled["open_order_count"] or settled["in_flight_hedge_base"]):
                raise TaskConflictError("原平仓订单尚未确认结束，请核对后重试")
        if payload.replace_close_task_id:
            if (len(matching) != 1 or matching[0].task_id != payload.replace_close_task_id
                    or matching[0].config.task.action != ArbAction.CLOSE
                    or matching[0].config.task.direction != payload.direction
                    or matching[0].stop_requested or matching[0].engine.fsm.is_terminal):
                raise TaskConflictError("限价平仓任务已变化，请刷新持仓后重试")
            previous = matching.pop()
            await self.stop_task(previous.task_id, reason="replace_close_with_market")
            settled = await self.get_execution_settlement_status(previous.task_id)
            if (not settled["is_terminal"] or settled["has_unknown_orders"]
                    or settled["open_order_count"] or settled["in_flight_hedge_base"]):
                raise TaskConflictError("原平仓订单尚未确认结束，请核对后重试")
        if any(m.config.task.action != ArbAction.OPEN
               or m.config.task.direction != payload.direction for m in matching):
            raise TaskConflictError("该币种已有执行任务，请等待其结束后再平仓。")
        for managed in matching:
            await self.stop_task(managed.task_id, reason="portfolio_one_click_close")

        hard_max, single_slice, hedge_threshold = compute_portfolio_close_sizing(
            payload.notional_usdt
        )
        req = TaskCreateRequest(
            env=self.server_env,
            spot_symbol=spot_sym,
            perp_symbol=perp_sym,
            direction=payload.direction,
            action=ArbAction.CLOSE,
            maker_leg=LegType.SPOT,
            force_market_mode=payload.force_market_mode,
            target_base_qty=payload.target_base_qty,
            quoting=QuotingCreateParams(
                single_slice_usdt=single_slice,
                min_acceptable_basis_bps=Decimal("-50.0"),
                close_premium_pct=payload.close_premium_pct,
            ),
            hedging=HedgingCreateParams(hedge_threshold_usdt=hedge_threshold),
            risk=RiskCreateParams(hard_max_unhedged_usdt=hard_max),
        )
        cfg = req.to_app_config(
            resolved_env=self.server_env, state_db_path=self.state_db_path,
            resolved_task_id="portfolio-close-preview", venue=self.venue,
            default_account_mode=self.default_account_mode,
        )
        gw = self._create_gateway(cfg.exchange, self._credentials_provider(), AsyncEventBus())
        try:
            await gw.connect()
            spot, debt, perp = await self._live_close_positions_with_debt(cfg, gw)
            self._validate_close_direction_and_positions(
                payload.direction,
                spot,
                perp,
                debt=debt,
                leg_plan=build_leg_plan(cfg),
            )
            capacity = self._paired_capacity(cfg.task.direction, spot, perp)
            with suppress(Exception):
                spot_inst = (
                    InstrumentType.SPOT
                    if payload.direction == ArbDirection.POSITIVE
                    else InstrumentType.MARGIN
                )
                perp_book, spot_meta, perp_meta = await asyncio.gather(
                    gw.get_orderbook(perp_sym, InstrumentType.PERP, depth=5),
                    gw.get_instrument_meta(spot_sym, spot_inst),
                    gw.get_instrument_meta(perp_sym, InstrumentType.PERP),
                )
                levels = (
                    perp_book.bids[:5]
                    if payload.direction == ArbDirection.NEGATIVE
                    else perp_book.asks[:5]
                )
                perp_depth_usdt = sum(
                    (lv.price * lv.qty_base for lv in levels if lv.price > 0 and lv.qty_base > 0),
                    Decimal("0"),
                )
                ref_px = perp_book.mid_price or Decimal("0")
                min_leg_notional = max(
                    Decimal("50"),
                    spot_meta.min_notional,
                    perp_meta.min_notional,
                    spot_meta.min_size * spot_meta.contract_val * ref_px,
                    perp_meta.min_size * perp_meta.contract_val * ref_px,
                )
                if perp_depth_usdt > Decimal("0"):
                    depth_cap = (perp_depth_usdt * Decimal("0.50")).quantize(Decimal("1"))
                    adjusted_slice = min(
                        single_slice,
                        max(min_leg_notional.quantize(Decimal("1")), depth_cap),
                    )
                    if Decimal("50") <= adjusted_slice < single_slice:
                        single_slice = adjusted_slice
                        hedge_threshold = max(
                            Decimal("10"),
                            min(
                                hedge_threshold,
                                (single_slice * Decimal("0.60")).quantize(Decimal("1")),
                                hard_max - Decimal("1"),
                            ),
                        )
        finally:
            await gw.close()
        if capacity <= 0:
            raise ValueError("当前没有可配对平仓的双腿仓位；单腿余仓请使用减仓拉平清理。")
        min_anchor = min(
            Decimal("25"),
            max(Decimal("0"), (single_slice * Decimal("0.10")).quantize(Decimal("1"))),
        )
        req.quoting.single_slice_usdt = single_slice
        req.quoting.min_anchor_notional_usdt = min_anchor
        req.quoting.close_premium_hysteresis_pct = (
            Decimal("0.03") if payload.close_premium_pct is not None else Decimal("0")
        )
        if payload.close_premium_pct is not None:
            req.quoting.max_basis_clamp_distance_bps = Decimal("10.0")
        req.hedging.hedge_threshold_usdt = hedge_threshold
        req.target_base_qty = min(payload.target_base_qty, capacity)
        allocations: dict[str, str] = {}
        remaining = req.target_base_qty
        # No history pagination cutoff: account-level close must cover old tasks as well.
        for rec in reversed(await self.state_store.list_task_records(limit=-1)):
            if (rec.action != ArbAction.OPEN or rec.direction != payload.direction
                    or _symbol_pair_key(rec.spot_symbol, rec.perp_symbol) != sym_key):
                continue
            source_cfg = self._resolve_config_for_record(rec)
            if source_cfg is not None and source_cfg.system.env != self.server_env:
                continue
            acc = await self._replay_accumulator(rec.task_id, source_cfg, rec)
            qty = min(remaining, await self._remaining_close_qty(rec.task_id, acc, payload.direction))
            if qty > 0:
                allocations[rec.task_id] = str(qty)
                remaining -= qty
            if remaining <= 0:
                break
        if remaining > 0 and payload.direction == ArbDirection.NEGATIVE and self._external_open_sources:
            sources = await self._external_open_sources(extract_base_ccy(spot_sym))
            for source_id, available in sources.items():
                qty = min(remaining, available)
                if qty > 0:
                    allocations[source_id] = str(qty)
                    remaining -= qty
                if remaining <= 0:
                    break
        return await self.start_task(
            req, portfolio_allocations=allocations, auto_cleanup=auto_cleanup,
        )

    async def _remaining_close_qty(
        self, task_id: str, acc: ExposureAccumulator, direction: ArbDirection,
    ) -> Decimal:
        legs = await self._remaining_legs(task_id, acc, direction)
        return self._paired_capacity(direction, *legs)

    async def _remaining_legs(
        self, task_id: str, acc: ExposureAccumulator, direction: ArbDirection,
    ) -> tuple[Decimal, Decimal]:
        closed_spot = closed_perp = Decimal("0")
        for close_id in await self.state_store.linked_close_task_ids(task_id):
            audit = await self.state_store.load_close_audit(close_id)
            if audit and audit.get("auto_cleanup") and audit.get("status") == "flat":
                return Decimal("0"), Decimal("0")
            close_rec = await self.state_store.load_task_record(close_id)
            close_acc = await self._replay_accumulator(
                close_id, self._resolve_config_for_record(close_rec), close_rec
            )
            spot, perp = close_acc.net_leg_positions()
            closed_spot += spot
            closed_perp += perp
        for close_id, allocation in await self.state_store.portfolio_close_allocations(task_id):
            rec = await self.state_store.load_task_record(close_id)
            cfg = self._resolve_config_for_record(rec)
            if cfg is None or not cfg.task.target_base_qty:
                continue
            close_acc = await self._replay_accumulator(close_id, cfg, rec)
            spot, perp = close_acc.net_leg_positions()
            # Allocate only confirmed paired fills; pending/failed orders consume nothing.
            sign = Decimal("1") if direction == ArbDirection.POSITIVE else Decimal("-1")
            paired = max(Decimal("0"), min(-sign * spot, sign * perp))
            audit = await self.state_store.load_close_audit(close_id)
            cleared = audit and audit.get("auto_cleanup") and audit.get("status") == "flat"
            used = allocation if cleared or paired >= cfg.task.target_base_qty else (
                allocation * paired / cfg.task.target_base_qty
            )
            closed_spot -= sign * used
            closed_perp += sign * used
        opened_spot, opened_perp = acc.net_leg_positions()
        return opened_spot + closed_spot, opened_perp + closed_perp

    def running_close(
        self, spot_symbol: str, perp_symbol: str,
    ) -> tuple[str, Decimal | None] | None:
        """The close at work on this pair and the premium it waits for, if any."""
        sym_key = _symbol_pair_key(spot_symbol, perp_symbol)
        for m in self._active_tasks.values():
            if m.symbol_key == sym_key and m.config.task.action == ArbAction.CLOSE:
                return m.task_id, m.config.quoting.close_premium_pct
        return None

    def has_active_close_task(self, spot_symbol: str, perp_symbol: str) -> bool:
        return self.running_close(spot_symbol, perp_symbol) is not None

    async def get_live_close_capacity(
        self, spot_symbol: str, perp_symbol: str, direction: ArbDirection,
    ) -> Decimal:
        spot_sym = spot_symbol.strip().upper()
        perp_sym = perp_symbol.strip().upper()
        req = TaskCreateRequest(
            env=self.server_env,
            spot_symbol=spot_sym,
            perp_symbol=perp_sym,
            direction=direction,
            action=ArbAction.CLOSE,
            maker_leg=LegType.SPOT,
            target_base_qty=Decimal("1"),
        )
        cfg = req.to_app_config(
            resolved_env=self.server_env,
            state_db_path=self.state_db_path,
            resolved_task_id="portfolio-capacity-check",
            venue=self.venue,
            default_account_mode=self.default_account_mode,
        )
        gw = self._create_gateway(cfg.exchange, self._credentials_provider(), AsyncEventBus())
        try:
            await gw.connect()
            return await self._live_close_capacity(cfg, gw)
        finally:
            await gw.close()

    async def _live_close_positions_with_debt(
        self, cfg: AppConfig, gw: BaseExchangeGateway,
    ) -> tuple[Decimal, Decimal, Decimal]:
        inst = InstrumentType.SPOT if cfg.task.direction == ArbDirection.POSITIVE else InstrumentType.MARGIN
        get_eq_liab = getattr(gw, "get_spot_equity_and_liability", None)
        if callable(get_eq_liab):
            (spot, debt), perp = await asyncio.gather(
                get_eq_liab(cfg.task.spot_symbol, inst),
                gw.get_net_position_base(cfg.task.perp_symbol, InstrumentType.PERP),
            )
            return spot, abs(debt), perp
        spot, perp = await self._live_close_positions(cfg, gw)
        return spot, max(Decimal("0"), -spot), perp

    @staticmethod
    def _validate_close_direction_and_positions(
        direction: ArbDirection,
        spot: Decimal,
        perp: Decimal,
        *,
        debt: Decimal | None = None,
        leg_plan: ArbitrageLegPlan | None = None,
    ) -> None:
        eff_debt = abs(debt) if debt is not None else max(Decimal("0"), -spot)
        if direction == ArbDirection.NEGATIVE:
            if spot > Decimal("0") and eff_debt == Decimal("0") and perp < Decimal("0"):
                raise ValueError(
                    "平仓方向与交易所实时持仓方向冲突（实时为正套），已拒绝下单，请刷新持仓后重试。"
                )
            if not ((spot < Decimal("0") or eff_debt > Decimal("0")) and perp > Decimal("0")):
                raise ValueError(
                    "当前没有可配对平仓的反套双腿仓位（需存在借币负债且永续为多仓），请刷新持仓后重试。"
                )
            if leg_plan is not None:
                if leg_plan.spot_leg.side != OrderSide.BUY:
                    raise ValueError("反套平仓现货/杠杆腿委托方向必须为 BUY，已拒绝下单。")
                if leg_plan.perp_leg.side != OrderSide.SELL or not leg_plan.perp_leg.reduce_only:
                    raise ValueError("反套平仓永续腿委托必须为 SELL 且 reduce_only=True，已拒绝下单。")
        else:
            if (spot < Decimal("0") or eff_debt > Decimal("0")) and perp > Decimal("0"):
                raise ValueError(
                    "平仓方向与交易所实时持仓方向冲突（实时为反套），已拒绝下单，请刷新持仓后重试。"
                )
            if not (spot > Decimal("0") and eff_debt == Decimal("0") and perp < Decimal("0")):
                raise ValueError(
                    "当前没有可配对平仓的正套双腿仓位（需存在正现货无负债且永续为空仓），请刷新持仓后重试。"
                )
            if leg_plan is not None:
                if leg_plan.spot_leg.side != OrderSide.SELL or leg_plan.spot_leg.auto_borrow_repay:
                    raise ValueError("正套平仓现货腿委托必须为 SELL 且禁止自动借币，已拒绝下单。")
                if leg_plan.perp_leg.side != OrderSide.BUY or not leg_plan.perp_leg.reduce_only:
                    raise ValueError("正套平仓永续腿委托必须为 BUY 且 reduce_only=True，已拒绝下单。")

    async def _live_close_positions(
        self, cfg: AppConfig, gw: BaseExchangeGateway,
    ) -> tuple[Decimal, Decimal]:
        inst = InstrumentType.SPOT if cfg.task.direction == ArbDirection.POSITIVE else InstrumentType.MARGIN
        spot, perp = await asyncio.gather(
            gw.get_net_position_base(cfg.task.spot_symbol, inst),
            gw.get_net_position_base(cfg.task.perp_symbol, InstrumentType.PERP),
        )
        return spot, perp

    async def _live_close_capacity(self, cfg: AppConfig, gw: BaseExchangeGateway) -> Decimal:
        spot, perp = await self._live_close_positions(cfg, gw)
        return self._paired_capacity(cfg.task.direction, spot, perp)

    @staticmethod
    def _paired_capacity(direction: ArbDirection, spot: Decimal, perp: Decimal) -> Decimal:
        sign = Decimal("1") if direction == ArbDirection.POSITIVE else Decimal("-1")
        return max(Decimal("0"), min(sign * spot, -sign * perp))

    async def _resolve_cleanup_ref_price(self, gw, ccy: str) -> Decimal | None:
        spot_sym = f"{ccy}-USDT"
        get_ticker = getattr(gw, "get_ticker", None)
        if callable(get_ticker):
            with suppress(Exception):
                ticker = await get_ticker(spot_sym)
                if ticker is not None:
                    px = ticker.ask or ticker.bid or ticker.last
                    if px is not None and px > Decimal("0"):
                        return px
        with suppress(Exception):
            book = await gw.get_orderbook(spot_sym, InstrumentType.SPOT, depth=1)
            if book is not None and book.mid_price is not None and book.mid_price > Decimal("0"):
                return book.mid_price
        return None

    async def _cleanup_after_close(self, managed: _ManagedTask, gw, steps: list[str]) -> TailBalance:
        cfg = managed.config
        ccy = cfg.task.symbol_base
        if (self.venue != VenueId.OKX or self._cleanup_guard is None
                or managed.symbol_key != (f"{ccy}-USDT", f"{ccy}-USDT-SWAP")
                or self._symbol_locks.get(managed.symbol_key) != managed.task_id):
            raise ValueError("无法确认清理范围")
        async with self._cleanup_guard(ccy, after_close=True):
            rec = await self.state_store.load_task_record(managed.task_id)
            if (
                not rec
                or rec.baseline_spot_base is None
                or rec.baseline_perp_base is None
                or not (managed.auto_cleanup_authorized or managed.cleanup_baseline)
            ):
                raise ValueError("交易前仓位基线发生变化")
            before_spot, before_perp = rec.baseline_spot_base, rec.baseline_perp_base
            elapsed_ms = max(0, now_ms() - (rec.baseline_captured_ts_ms or now_ms()))
            ref_price_cache: list[Decimal | None] = []

            async def _get_ref_price_lazy() -> Decimal | None:
                if not ref_price_cache:
                    ref_price_cache.append(await self._resolve_cleanup_ref_price(gw, ccy))
                return ref_price_cache[0]

            if managed.cleanup_baseline is not None:
                pre_spot, pre_perp = managed.cleanup_baseline
                if before_perp != pre_perp:
                    raise ValueError("交易前仓位基线发生变化")
                base_tol = min(abs(pre_spot) * Decimal("1e-14"), Decimal("0.00000001"))
                if abs(before_spot - pre_spot) > base_tol:
                    ref_px = await _get_ref_price_lazy()
                    if not _spot_within_close_tolerance(
                        cfg.task.direction,
                        pre_spot,
                        before_spot,
                        pre_spot,
                        elapsed_ms=elapsed_ms,
                        ref_price=ref_px,
                    ):
                        raise ValueError("交易前仓位基线发生变化")
            if (managed.engine.accumulator.in_flight_hedge_qty_base
                    or await self.state_store.find_unsettled_task(*managed.symbol_key, excluding="")):
                raise ValueError("仍有订单或对冲待确认")
            ds, dp = managed.engine.accumulator.net_leg_positions()
            expected = before_spot + ds
            base_tol = min(abs(before_spot) * Decimal("1e-14"), Decimal("0.00000001"))
            for delay in (0, 0.4, 1):
                await asyncio.sleep(delay)
                actual = await read_tail(gw, ccy)
                if actual.perp == before_perp + dp:
                    if abs(actual.spot - expected) <= base_tol:
                        break
                    ref_px = await _get_ref_price_lazy()
                    if _spot_within_close_tolerance(
                        cfg.task.direction,
                        before_spot,
                        actual.spot,
                        expected,
                        elapsed_ms=elapsed_ms,
                        ref_price=ref_px,
                    ):
                        break
            else:
                raise ValueError("账户余仓与本次平仓成交不一致，请手动核对")
            if managed.stop_requested:
                raise ValueError("收到停止请求")
            return await sweep_after_close(
                gw,
                ccy,
                cfg.task.direction,
                actual,
                steps=steps,
                baseline=(before_spot, before_perp),
            )

    async def _verify_close_result(
        self, cfg: AppConfig, state: TaskState, *, cleanup: _ManagedTask | None = None,
    ) -> None:
        audit = await self.state_store.load_close_audit(cfg.task.task_id)
        if audit is None:
            return
        result: dict[str, object] = {"status": "unknown", "checked_ts_ms": now_ms()}
        steps: list[str] = []
        if cleanup:
            result.update(auto_cleanup=True, cleanup_steps=steps)
        elif audit.get("auto_cleanup"):
            result["auto_cleanup"] = True
        gw = self._create_gateway(cfg.exchange, self._credentials_provider(), AsyncEventBus())
        try:
            async with asyncio.timeout(40 if cleanup else 12):
                await gw.connect()
                debt = Decimal("0")
                if cleanup:
                    tail = await self._cleanup_after_close(cleanup, gw, steps)
                    debt = tail.debt
                    spot, perp = tail.spot, tail.perp
                    result["debt_base"] = str(tail.debt)
                else:
                    spot, perp = await self._live_close_positions(cfg, gw)
                price = None
                if not cleanup or spot or perp:
                    book = await gw.get_orderbook(cfg.task.spot_symbol, InstrumentType.SPOT, depth=1)
                    price = book.mid_price
                net = spot + perp
                residual = spot != 0 or perp != 0 or debt != 0
                result.update(
                    status="residual" if residual else "flat",
                    spot_base=str(spot), perp_base=str(perp), net_delta_base=str(net),
                    net_delta_usdt="0" if not net else str(net * price) if price and price > 0 else None,
                )
                message = (
                    f"{cfg.task.symbol_base} 平仓复核：现货 {spot}，永续 {perp}，"
                    f"净敞口 {net} 币（{result['net_delta_usdt'] or '价格未知'} U）。"
                )
                if cleanup:
                    if steps:
                        message += "已执行" + "、".join(steps) + "。"
                    message += "仍有余仓，请核对成交记录。" if residual else "已确认现货、负债和永续全部清零。"
                elif audit.get("auto_cleanup") and residual:
                    result["status"] = "interrupted"
                    message += "自动清理未完成，当前仅复核账户，请手动核对。"
                elif state != TaskState.COMPLETED:
                    result["status"] = "interrupted"
                    message += "平仓任务中断，尚未确认完成。"
                elif residual:
                    if is_ignored_single_leg(spot, perp, price):
                        result["status"] = "ignored_tail"
                        message += "剩余单腿不足 10 U，按设置忽略。"
                    else:
                        message += ("账户仍有余仓，未全部清空。" if audit["scope"] == "portfolio"
                                    else "本次仅平指定任务，账户仍有其他仓位或尾差。")
                result["message"] = message
        except Exception as exc:
            cause = str(exc) or type(exc).__name__
            result["message"] = f"{cfg.task.symbol_base} 平仓后账户复核失败，不能确认已清仓：{cause}"
            if cleanup:
                result["message"] = (
                    f"{cfg.task.symbol_base} 自动清理中止，{cause}。请核对余额与成交，勿重复提交。"
                )
                # A previous step may already have settled. Only read after an uncertain write.
                with suppress(Exception):
                    async with asyncio.timeout(5):
                        latest = await read_tail(gw, cfg.task.symbol_base)
                        result.update(spot_base=str(latest.spot), perp_base=str(latest.perp),
                                      debt_base=str(latest.debt), net_delta_base=str(latest.spot + latest.perp))
                        result["message"] += f" 现货 {latest.spot}，负债 {latest.debt}，永续 {latest.perp}。"
        finally:
            with suppress(Exception):
                await gw.close()
        result["checked_ts_ms"] = now_ms()
        await self.state_store.save_close_audit(
            cfg.task.task_id, scope=str(audit["scope"]),
            allocations=audit.get("allocations", {}), result=result,
        )
        if result["status"] not in {"flat", "ignored_tail"}:
            logger.warning(str(result["message"]))
            await self.notifier.send_alert(
                title=f"{self.venue.value.upper()} 平仓未清空 / 待核验",
                message=f"任务 {cfg.task.task_id}\n{result['message']}",
                severity=AlertSeverity.WARNING,
            )

    async def get_execution_settlement_status(self, task_id: str) -> dict[str, Any]:
        """Inspect real active/persisted child execution progress, double-leg hedged qty, and unknown orders."""
        async with self._lock:
            managed = self._active_tasks.get(task_id)
        if managed is not None:
            acc = managed.engine.accumulator
            cfg = managed.config
            state = managed.engine.fsm.state
            is_terminal = managed.engine.fsm.is_terminal
            is_active = not is_terminal and not managed.done
            direction = cfg.task.direction
            last_error = (
                managed.engine.last_error
                or managed.last_error
                or self._last_errors.get(task_id)
            )
            orders = await self.state_store.load_task_orders(task_id)
        else:
            rec = await self.state_store.load_task_record(task_id)
            if rec is None:
                return {
                    "exists": False,
                    "task_id": task_id,
                    "is_active": False,
                    "is_terminal": True,
                    "state": "MISSING",
                    "hedged_base_qty": Decimal("0"),
                    "hedged_notional_usdt": Decimal("0"),
                    "gross_maker_filled_base": Decimal("0"),
                    "maker_filled_notional_usdt": Decimal("0"),
                    "gross_taker_filled_base": Decimal("0"),
                    "taker_filled_notional_usdt": Decimal("0"),
                    "unhedged_base_qty": Decimal("0"),
                    "in_flight_hedge_base": Decimal("0"),
                    "has_unknown_in_flight": False,
                    "has_unknown_orders": False,
                    "open_order_count": 0,
                    "last_error": "execution task record not found",
                }
            cfg = self._resolve_config_for_record(rec)
            acc = await self._replay_accumulator(task_id, cfg, rec)
            state = rec.state
            is_terminal = state in {TaskState.COMPLETED, TaskState.HALTED}
            is_active = False
            direction = (
                (cfg.task.direction if cfg is not None else rec.direction)
                or ArbDirection.NEGATIVE
            )
            persisted_err, _ = _extract_persisted_error_and_reason(rec)
            last_error = self._last_errors.get(task_id) or persisted_err
            orders = await self.state_store.load_task_orders(task_id)

        hedged_base = acc.paired_close_qty_base(direction)
        maker_avg = _compute_avg_price(
            acc.maker_filled_notional_usdt, acc.gross_maker_filled_base
        )
        taker_avg = _compute_avg_price(
            acc.taker_filled_notional_usdt, acc.gross_taker_filled_base
        )
        ref_px = taker_avg or maker_avg
        hedged_notional = (
            (hedged_base * ref_px).quantize(Decimal("0.0001"))
            if hedged_base > Decimal("0") and ref_px is not None and ref_px > Decimal("0")
            else Decimal("0")
        )
        open_orders = [o for o in orders if not o.order.status.is_terminal]
        unknown_orders = [o for o in orders if o.submission_unknown]
        return {
            "exists": True,
            "task_id": task_id,
            "is_active": is_active,
            "is_terminal": is_terminal,
            "state": state.value,
            "hedged_base_qty": hedged_base,
            "hedged_notional_usdt": hedged_notional,
            "gross_maker_filled_base": acc.gross_maker_filled_base,
            "maker_filled_notional_usdt": acc.maker_filled_notional_usdt,
            "gross_taker_filled_base": acc.gross_taker_filled_base,
            "taker_filled_notional_usdt": acc.taker_filled_notional_usdt,
            "unhedged_base_qty": acc.confirmed_net_exposure_base,
            "in_flight_hedge_base": acc.in_flight_hedge_qty_base,
            "has_unknown_in_flight": acc.has_unknown_in_flight(),
            "has_unknown_orders": bool(unknown_orders) or acc.has_unknown_in_flight(),
            "open_order_count": len(open_orders),
            "last_error": last_error or "",
        }

    async def stop_open_tasks_for_ccy(
        self, ccy: str, *, reason: str = "risk_halt"
    ) -> list[str]:
        """Immediately stop any active OPEN tasks on `ccy` (used by position risk patrol & unwind)."""
        target = ccy.strip().upper()
        async with self._lock:
            to_stop = [
                m.task_id
                for m in self._active_tasks.values()
                if m.config.task.action == ArbAction.OPEN
                and m.config.task.symbol_base.upper() == target
            ]
        stopped: list[str] = []
        for tid in to_stop:
            with suppress(Exception):
                await self.stop_task(tid, reason=reason)
                stopped.append(tid)
        return stopped

    async def list_managed_ccys(self) -> list[str]:
        """Return base currencies with active or remaining strategy-owned OPEN positions."""
        ccys: set[str] = set()
        async with self._lock:
            for m in self._active_tasks.values():
                if m.config.task.action == ArbAction.OPEN:
                    ccys.add(m.config.task.symbol_base.upper())
        records = await self.state_store.list_task_records(limit=500)
        for rec in records:
            if rec.venue and rec.venue != self.venue:
                continue
            cfg = self._resolve_config_for_record(rec)
            action = cfg.task.action if cfg is not None else rec.action
            direction = cfg.task.direction if cfg is not None else rec.direction
            spot_sym = cfg.task.spot_symbol if cfg is not None else rec.spot_symbol
            if action != ArbAction.OPEN or not spot_sym:
                continue
            ccy = cfg.task.symbol_base.upper() if cfg is not None else extract_base_ccy(spot_sym)
            if ccy in ccys:
                continue
            acc = await self._replay_accumulator(rec.task_id, cfg, rec)
            rem = await self._remaining_close_qty(
                rec.task_id, acc, direction or ArbDirection.NEGATIVE
            )
            if rem > Decimal("0") or abs(acc.confirmed_net_exposure_base) > Decimal("0"):
                ccys.add(ccy)
        return sorted(ccys)

    async def compute_managed_position_cap(self, ccy: str) -> Decimal:
        """Compute total strategy-owned open base quantity for `ccy` (never includes manual positions)."""
        target = ccy.strip().upper()
        total = Decimal("0")
        seen_ids: set[str] = set()
        async with self._lock:
            active_copy = list(self._active_tasks.values())
        for m in active_copy:
            if (
                m.config.task.action == ArbAction.OPEN
                and m.config.task.symbol_base.upper() == target
            ):
                seen_ids.add(m.task_id)
                total += await self._remaining_close_qty(
                    m.task_id, m.engine.accumulator, m.config.task.direction
                )
        records = await self.state_store.list_task_records(limit=500)
        for rec in records:
            if rec.task_id in seen_ids:
                continue
            if rec.venue and rec.venue != self.venue:
                continue
            cfg = self._resolve_config_for_record(rec)
            action = cfg.task.action if cfg is not None else rec.action
            direction = cfg.task.direction if cfg is not None else rec.direction
            spot_sym = cfg.task.spot_symbol if cfg is not None else rec.spot_symbol
            if action != ArbAction.OPEN or not spot_sym:
                continue
            rec_ccy = (
                cfg.task.symbol_base.upper()
                if cfg is not None
                else extract_base_ccy(spot_sym)
            )
            if rec_ccy != target:
                continue
            acc = await self._replay_accumulator(rec.task_id, cfg, rec)
            total += await self._remaining_close_qty(
                rec.task_id, acc, direction or ArbDirection.NEGATIVE
            )
        return max(Decimal("0"), total)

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

        # Display-only reuse: trading, close ownership and direct task lookups
        # still read/replay their authoritative state. No time-based staleness.
        revision_fn = getattr(self.state_store, "snapshot_revision", None)
        revision = await revision_fn() if callable(revision_fn) else None
        visible = {rec.task_id for rec in records} - active_copy.keys()
        self._record_snapshot_cache = {
            tid: item for tid, item in self._record_snapshot_cache.items() if tid in visible
        }

        for task_id, managed in active_copy.items():
            seen_ids.add(task_id)
            snapshots.append(await self._snapshot_from_managed(managed))

        for rec in records:
            if rec.task_id in seen_ids:
                continue
            seen_ids.add(rec.task_id)
            reusable = revision is not None and rec.state in {TaskState.COMPLETED, TaskState.HALTED}
            cfg = self._resolve_config_for_record(rec) if reusable else None
            context = (
                rec, cfg.model_dump_json() if cfg is not None else None,
                self._last_errors.get(rec.task_id),
                self._source_open_task_ids.get(rec.task_id),
                self._parent_snipe_task_ids.get(rec.task_id), self.server_env, self.venue,
            )
            cached = self._record_snapshot_cache.get(rec.task_id) if reusable else None
            if cached is not None and cached[:2] == (revision, context):
                snapshots.append(cached[2].model_copy(deep=True))
            else:
                snapshot = await self._snapshot_from_record(rec)
                snapshots.append(snapshot)
                if reusable:
                    # Keep the revision from before the reads; a concurrent
                    # commit/correction must invalidate this result next time.
                    self._record_snapshot_cache[rec.task_id] = (
                        revision, context, snapshot.model_copy(deep=True),
                    )
                else:
                    self._record_snapshot_cache.pop(rec.task_id, None)

        snapshots.sort(key=lambda item: (not item.is_active, -item.updated_ts_ms))
        return snapshots

    async def get_task_fills(
        self, task_id: str, *, include_linked: bool = False
    ) -> list[FillItemResponse]:
        async with self._lock:
            managed = self._active_tasks.get(task_id)
        rec = await self.state_store.load_task_record(task_id)
        if managed is None and rec is None:
            raise TaskNotFoundError(f"Task {task_id!r} not found.")

        fills = await self.state_store.load_task_fills(task_id)
        if not fills and managed is not None:
            fills = list(managed.recent_fills)
        items = [_fill_to_response(task_id, f) for f in fills]

        if include_linked:
            linked_ids = await self.state_store.linked_close_task_ids(task_id)
            async with self._lock:
                for tid, m in self._active_tasks.items():
                    if m.source_open_task_id == task_id and tid not in linked_ids:
                        linked_ids.append(tid)
            for close_id in linked_ids:
                c_fills = await self.state_store.load_task_fills(close_id)
                if not c_fills:
                    async with self._lock:
                        c_managed = self._active_tasks.get(close_id)
                    if c_managed is not None:
                        c_fills = list(c_managed.recent_fills)
                items.extend(_fill_to_response(close_id, f) for f in c_fills)
            items.sort(key=lambda item: (item.ts_ms, item.fill_id))

        return items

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
    def _locked_entry_basis_fields(
        action: ArbAction,
        direction: ArbDirection,
        maker_leg: LegType,
        symbol_base: str,
        acc: ExposureAccumulator,
    ) -> dict[str, Any]:
        if action != ArbAction.OPEN:
            return {}
        summary = compute_locked_entry_basis(
            direction=direction,
            maker_leg=maker_leg,
            symbol_base=symbol_base,
            gross_maker_filled_base=acc.gross_maker_filled_base,
            maker_filled_notional_usdt=acc.maker_filled_notional_usdt,
            gross_taker_filled_base=acc.gross_taker_filled_base,
            taker_filled_notional_usdt=acc.taker_filled_notional_usdt,
            maker_net_base=abs(acc._maker_signed_base),
            taker_net_base=abs(acc._taker_signed_base),
            total_fees_by_ccy=acc.total_fees_by_ccy,
        )
        return serialize_locked_entry_basis(summary)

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

        eff_maker = cfg.task.effective_maker_filled_base(
            gross_maker_filled_base=gross_maker,
            net_maker_filled_base=snap.net_maker_filled_base,
        )
        progress_pct = _compute_progress_pct(cfg, eff_maker, maker_notional)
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
        rem_close_qty = (
            await self._remaining_close_qty(
                cfg.task.task_id, engine.accumulator, cfg.task.direction
            )
            if cfg.task.action == ArbAction.OPEN
            else Decimal("0")
        )
        can_close = cfg.task.action == ArbAction.OPEN and rem_close_qty > Decimal("0")
        src_open_id = managed.source_open_task_id or self._source_open_task_ids.get(
            cfg.task.task_id
        )
        parent_snipe_id = managed.parent_snipe_task_id or self._parent_snipe_task_ids.get(
            cfg.task.task_id
        )
        rem_close_str = (
            (dec_to_str(rem_close_qty) or "0")
            if cfg.task.action == ArbAction.OPEN
            else None
        )
        spot_book = engine.get_book_for_leg(engine.leg_plan.spot_leg)
        perp_book = engine.get_book_for_leg(engine.leg_plan.perp_leg)
        events = engine.recent_events
        ts_candidates = [managed.updated_ts_ms]
        for book in (spot_book, perp_book):
            if book is not None and book.ts_ms:
                ts_candidates.append(book.ts_ms)
        if events:
            ts_candidates.append(int(events[-1]["ts_ms"]))
        effective_updated_ts = max(ts_candidates)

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
            state_reason=engine.last_state_reason or None,
            **self._target_snapshot_fields(
                cfg, engine.accumulator, state, ref_price,
                getattr(engine, "_state_metadata", {}),
            ),
            is_active=not is_terminal and not managed.done,
            is_terminal=is_terminal,
            can_resume=False,
            can_create_close=can_close,
            force_market_mode=engine.force_market_mode,
            close_premium_pct=dec_to_str(cfg.quoting.close_premium_pct),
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
            active_maker_order_side=(
                active_order.side.value if active_order is not None else None
            ),
            active_maker_order_status=(
                active_order.status.value if active_order is not None else None
            ),
            target_quote_price=dec_to_str(engine.last_quote_target_price),
            quote_basis_allowed=engine.last_quote_allowed,
            quote_basis_reason=engine.last_quote_reason or None,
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
            last_error=(
                engine.last_error or managed.last_error or self._last_errors.get(cfg.task.task_id)
            ),
            updated_ts_ms=effective_updated_ts,
            spot_orderbook=_serialize_leg_orderbook(engine.leg_plan.spot_leg, spot_book),
            perp_orderbook=_serialize_leg_orderbook(engine.leg_plan.perp_leg, perp_book),
            recent_events=[TaskEventItemResponse(**ev) for ev in events[-20:]],
            recent_fills=[_fill_to_response(cfg.task.task_id, f) for f in fills[-15:]],
            source_open_task_id=src_open_id,
            parent_snipe_task_id=parent_snipe_id,
            remaining_close_qty_base=rem_close_str,
            close_verification=await self.state_store.load_close_audit(cfg.task.task_id),
            **self._locked_entry_basis_fields(
                cfg.task.action,
                cfg.task.direction,
                cfg.task.maker_leg,
                cfg.task.symbol_base,
                engine.accumulator,
            ),
        )

    async def _snapshot_from_record(self, rec: TaskRecord) -> TaskSnapshotResponse:
        rec = await self._correct_legacy_completion(rec)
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
            eff_maker = cfg.task.effective_maker_filled_base(
                gross_maker_filled_base=gross_maker,
                net_maker_filled_base=acc.net_maker_filled_base,
            )
            progress_pct = _compute_progress_pct(cfg, eff_maker, maker_notional)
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

        persisted_err, persisted_reason = _extract_persisted_error_and_reason(rec)
        if rec.state == TaskState.COMPLETED:
            last_err = None
        else:
            last_err = self._last_errors.get(rec.task_id) or persisted_err

        has_baseline = rec.baseline_spot_base is not None and rec.baseline_perp_base is not None
        traded_before = bool(fills) or rec.state not in {TaskState.IDLE, TaskState.PRE_CHECKING}
        can_resume = (
            cfg is not None
            and rec.state != TaskState.COMPLETED
            and cfg.system.env == self.server_env
            and (has_baseline or not traded_before)
        )

        resume_block = (
            await self._resume_block_reason(rec, cfg)
            if cfg is not None and rec.state != TaskState.COMPLETED else None
        )
        can_resume = can_resume and resume_block is None
        metadata: dict[str, Any] = {}
        with suppress(ValueError, TypeError):
            parsed_meta = json.loads(rec.metadata_json)
            if isinstance(parsed_meta, dict):
                metadata = parsed_meta
        rem_close_qty = (
            await self._remaining_close_qty(
                rec.task_id, acc, ArbDirection(direction_val)
            )
            if action_val == ArbAction.OPEN.value
            else Decimal("0")
        )
        can_close = action_val == ArbAction.OPEN.value and rem_close_qty > Decimal("0")
        src_open_id = rec.source_open_task_id or self._source_open_task_ids.get(rec.task_id)
        parent_snipe_id = rec.parent_snipe_task_id or self._parent_snipe_task_ids.get(rec.task_id)
        rem_close_str = (
            (dec_to_str(rem_close_qty) or "0")
            if action_val == ArbAction.OPEN.value
            else None
        )
        return TaskSnapshotResponse(
            task_id=rec.task_id,
            close_premium_pct=dec_to_str(cfg.quoting.close_premium_pct) if cfg else None,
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
            state_reason=persisted_reason,
            **self._target_snapshot_fields(cfg, acc, rec.state, last_price, metadata),
            resume_block_reason=resume_block,
            is_active=False,
            is_terminal=rec.state in {TaskState.COMPLETED, TaskState.HALTED},
            can_resume=can_resume,
            can_create_close=can_close,
            force_market_mode=bool(metadata.get("force_market_mode", False)),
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
            source_open_task_id=src_open_id,
            parent_snipe_task_id=parent_snipe_id,
            remaining_close_qty_base=rem_close_str,
            close_verification=await self.state_store.load_close_audit(rec.task_id),
            **self._locked_entry_basis_fields(
                ArbAction(action_val),
                ArbDirection(direction_val),
                LegType(maker_leg_val),
                base_ccy,
                acc,
            ),
        )
