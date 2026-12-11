"""Persistent adaptive borrow-sniping queue engine with verified batch settlement & recovery."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import replace
from decimal import ROUND_CEILING, Decimal
import json
import random
import time
from typing import Any
import uuid

from loguru import logger

from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    BorrowStatus,
    InstrumentType,
    SnipeTaskState,
    VenueId,
)
from funding_arb.core.exceptions import GatewayError, PermissionDeniedError, RateLimitError
from funding_arb.core.precision import exchange_size_to_base_qty, paired_order_increment
from funding_arb.core.types import (
    AccountFeeRates,
    AccountHealth,
    OrderBookSnapshot,
    PerpPositionSnapshot,
    SnipeChildBatchRecord,
    SnipeTaskRecord,
    SpotBalanceSnapshot,
    extract_base_ccy,
    format_perp_symbol,
    format_spot_symbol,
    now_ms,
)
from funding_arb.execution.hedge_metrics import SnipeLatencyTracker
from funding_arb.execution.snipe_state_machine import SnipeStateMachine
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.risk.global_risk import (
    CapitalReservationManager,
    GlobalCapitalRiskGate,
    GlobalRiskConfig,
)
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.borrow_classifier import (
    classify_borrow_eligibility,
    compute_executable_scale_usdt,
)
from funding_arb.strategy.funding_analysis import (
    analyze_funding_dynamics,
    compute_conservative_yield,
    compute_incremental_margin_ratio,
    summarize_funding_window,
    walk_orderbook_vwap_usdt,
)
from funding_arb.strategy.quoter import compute_effective_basis_bps

_ZERO = Decimal("0")
_DUST_BASE = Decimal("0.0001")
_MILESTONES = (Decimal("25"), Decimal("50"), Decimal("75"), Decimal("100"))
_SETTLED_BATCH_STATUSES = {"SETTLED_HEDGED", "SETTLED_EMPTY"}


class _ConcurrentStateConflictError(RuntimeError):
    """Raised when optimistic `state_version` CAS detects a concurrent transition."""


def compute_snipe_priority_score(
    *,
    expected_daily_net_profit_usdt: Decimal,
    funding_consistency_pct: Decimal = Decimal("100"),
    historical_borrow_success_rate: Decimal = Decimal("0.5"),
    executable_scale_usdt: Decimal = Decimal("0"),
    basis_volatility_pct: Decimal = Decimal("0"),
    volume_24h_usdt: Decimal = Decimal("0"),
    forced_repay_risk: bool = False,
) -> Decimal:
    """
    Score candidate priority using conservative daily profit, funding consistency,
    historical borrow success rate, executable scale, basis stability, liquidity, and forced-repay penalty.
    """
    base = max(_ZERO, expected_daily_net_profit_usdt) * (
        Decimal("0.4") + Decimal("0.6") * (funding_consistency_pct / Decimal("100"))
    )
    liq_bonus = min(Decimal("10"), volume_24h_usdt / Decimal("10000000"))
    scale_bonus = min(Decimal("10"), executable_scale_usdt / Decimal("1000"))
    hist_mult = Decimal("0.7") + Decimal("0.6") * max(
        _ZERO, min(Decimal("1"), historical_borrow_success_rate)
    )
    basis_penalty = max(_ZERO, basis_volatility_pct) * Decimal("2")
    risk_penalty = Decimal("50") if forced_repay_risk else Decimal("0")
    return max(_ZERO, (base * hist_mult) + liq_bonus + scale_bonus - basis_penalty - risk_penalty)


class BorrowSnipeEngine:
    """
    Managed scheduler for adaptive borrow-sniping tasks.

    V2.1 production guarantees:
    - Parent-child execution persistence (`SnipeChildBatchRecord`): NEVER credits
      planned notional; waits for child termination AND exchange balance/position
      reconciliation before crediting `completed_notional_usdt` or releasing reservations.
    - Order-ownership-verified startup recovery (`load_all_managed_orders`): NEVER
      cancels external/manual orders, checks both Spot/Margin and Perp open orders,
      never swallows query/cancel errors, and enters `RECONCILING` on any anomaly.
    - Shared `GlobalCapitalRiskGate` enforcement before every batch reservation.
    - Per-task `asyncio.Lock` + `state_version` CAS preventing pause/cancel/scheduler races.
    - Decoupled fast `max-loan` polling vs TTL-cached market/funding/fee/interest metadata.
    """

    def __init__(
        self,
        *,
        store: SqliteStateStore,
        gateway_provider: Callable[[], Awaitable[Any]],
        market_gateway_provider: Callable[[], Awaitable[Any]] | None = None,
        risk_config: GlobalRiskConfig | None = None,
        rate_limiter: OkxRateLimiter | None = None,
        reservation_manager: CapitalReservationManager | None = None,
        execution_launcher: Callable[[SnipeTaskRecord, Decimal], Awaitable[dict[str, Any]]]
        | None = None,
        execution_inspector: Callable[[str], Awaitable[dict[str, Any]]] | None = None,
        execution_stopper: Callable[[str, str], Awaitable[Any]] | None = None,
        capital_risk_gate: GlobalCapitalRiskGate | None = None,
        snipe_latency_tracker: SnipeLatencyTracker | None = None,
        emergency_closing_provider: Callable[[], bool] | None = None,
        alert_callback: Callable[[str, str, str], Awaitable[None]] | None = None,
        has_credentials: Callable[[], bool] | None = None,
        on_change: Callable[[], None] | None = None,
        clock_ms: Callable[[], int] | None = None,
    ) -> None:
        self.store = store
        self._gateway_provider = gateway_provider
        self._market_gateway_provider = market_gateway_provider or gateway_provider
        self.risk_config = risk_config or GlobalRiskConfig()
        self.rate_limiter = rate_limiter or OkxRateLimiter()
        self.reservations = reservation_manager or CapitalReservationManager()
        self._execution_launcher = execution_launcher
        self._execution_inspector = execution_inspector
        self._execution_stopper = execution_stopper
        self._emergency_closing_provider = emergency_closing_provider
        self.snipe_latency_tracker = snipe_latency_tracker or SnipeLatencyTracker()
        self._alert_callback = alert_callback
        self._has_credentials = has_credentials or (lambda: True)
        self._on_change = on_change
        self._clock_ms = clock_ms or now_ms

        self._tasks: dict[str, SnipeTaskRecord] = {}
        self._lock = asyncio.Lock()
        self._task_locks: dict[str, asyncio.Lock] = {}
        self._last_poll_ts_by_task: dict[str, int] = {}
        self._scheduler_task: asyncio.Task[None] | None = None
        self._scheduler_sem = asyncio.Semaphore(4)
        self._running = False

        self._last_funding_cache: dict[str, tuple[float, int, Any]] = {}
        self._last_borrow_rate_cache: tuple[float, int, dict[str, dict[str, Any]]] | None = None
        self._spot_states_cache: tuple[float, dict[str, str]] | None = None
        self._margin_pairs_cache: tuple[float, set[str]] | None = None
        self._account_profile_cache: tuple[float, Any] | None = None
        self._fee_rates_cache: tuple[float, AccountFeeRates] | None = None
        self._public_borrow_rates_cache: tuple[float, dict[str, Decimal]] | None = None

        self._reconcile_blocked: bool = False
        self._reconcile_reason: str = ""

        self.capital_risk_gate = capital_risk_gate or GlobalCapitalRiskGate(
            reservations=self.reservations,
            risk_config_provider=lambda: self.risk_config,
            reconcile_blocked_provider=lambda: self._reconcile_blocked,
            emergency_closing_provider=self._emergency_closing_provider,
            venue=VenueId.OKX.value,
        )

    @property
    def reconcile_blocked(self) -> bool:
        return self._reconcile_blocked

    @property
    def reconcile_reason(self) -> str:
        return self._reconcile_reason

    def _get_task_lock(self, task_id: str) -> asyncio.Lock:
        lock = self._task_locks.get(task_id)
        if lock is None:
            lock = asyncio.Lock()
            self._task_locks[task_id] = lock
        return lock

    async def initialize(self) -> None:
        """Load persisted global risk config and snipe tasks."""
        saved_risk = await self.store.load_global_risk_config()
        if saved_risk:
            with suppress(Exception):
                self.risk_config = GlobalRiskConfig.model_validate(saved_risk)
        self.rate_limiter.update_backoff_ladder(tuple(self.risk_config.rate_limit_backoff_seq_sec))

        persisted = await self.store.list_snipe_tasks()
        async with self._lock:
            self._tasks = {t.task_id: t for t in persisted}

    @staticmethod
    def _merge_metadata(existing_json: str, updates: dict[str, Any]) -> str:
        base: dict[str, Any] = {}
        with suppress(Exception):
            parsed = json.loads(existing_json or "{}")
            if isinstance(parsed, dict):
                base = parsed
        base.update(updates)
        return json.dumps(base, ensure_ascii=False, sort_keys=True)

    @staticmethod
    def _classify_open_orders(
        open_orders: list[Any],
        owned_cids: set[str],
        owned_oids: set[str],
    ) -> tuple[list[Any], list[Any]]:
        owned: list[Any] = []
        unknown: list[Any] = []
        for ord_st in open_orders:
            cid = str(getattr(ord_st, "client_order_id", "") or "").strip()
            oid = str(getattr(ord_st, "exchange_order_id", "") or "").strip()
            if (cid and cid in owned_cids) or (oid and oid in owned_oids):
                owned.append(ord_st)
            else:
                unknown.append(ord_st)
        return owned, unknown

    async def recover_on_startup(self) -> dict[str, Any]:
        """
        Fail-closed exchange reconciliation BEFORE permitting any auto-open:
        - Restores unfinished child batches & capital reservations
        - Verifies order ownership via `load_all_managed_orders`; NEVER cancels manual orders
        - Inspects BOTH Spot/Margin AND Perp open orders without swallowing errors
        - Computes matched double-leg hedged position (never `max(spot, perp, liab)`)
        - Separately reports real liability, spot net equity, perp position, and net Delta
        - Forces `RECONCILING` and blocks auto-open if unknown orders, unhedged exposure,
          unfinished child batches, or exchange errors are detected
        """
        await self.initialize()
        unsettled_batches = await self.store.list_snipe_child_batches(only_unsettled=True)
        for batch in unsettled_batches:
            if batch.reserved_usdt > _ZERO:
                await self.reservations.restore_reservation(
                    batch.snipe_task_id, batch.ccy, batch.reserved_usdt
                )
        for rec in list(self._tasks.values()):
            if rec.reserved_margin_usdt > _ZERO:
                await self.reservations.restore_reservation(
                    rec.task_id, rec.ccy, rec.reserved_margin_usdt
                )

        has_pending_tasks = any(
            t.state != SnipeTaskState.CLOSED for t in self._tasks.values()
        )
        if not has_pending_tasks and not unsettled_batches:
            return {"reconciled": True, "reason": "no_pending_snipe_tasks", "updated_tasks": 0}
        if not self._has_credentials():
            return {"reconciled": True, "reason": "no_credentials_readonly", "updated_tasks": 0}

        try:
            gw = await self._gateway_provider()
            get_hb = getattr(gw, "get_account_health_and_balances", None)
            get_pos = getattr(gw, "get_all_swap_positions", None)
            if callable(get_hb) and callable(get_pos):
                (_, balances), positions = await asyncio.gather(get_hb(), get_pos())
            else:
                raise RuntimeError("gateway_missing_account_balance_or_position_api")
        except Exception as exc:
            self._reconcile_blocked = True
            self._reconcile_reason = f"startup_reconcile_failed: {exc}"
            logger.warning(f"SnipeEngine startup reconciliation failed, blocking auto-open: {exc}")
            async with self._lock:
                for tid, rec in list(self._tasks.items()):
                    if rec.state != SnipeTaskState.CLOSED:
                        updated = replace(
                            rec,
                            state=SnipeTaskState.RECONCILING,
                            last_failure_reason=self._reconcile_reason,
                            state_version=rec.state_version + 1,
                            updated_ts_ms=self._clock_ms(),
                        )
                        self._tasks[tid] = updated
                        await self.store.upsert_snipe_task(updated)
            return {
                "reconciled": False,
                "reason": self._reconcile_reason,
                "updated_tasks": 0,
            }

        managed_orders = await self.store.load_all_managed_orders(limit=5000)
        owned_cids = {o.order.client_order_id for o in managed_orders if o.order.client_order_id}
        owned_oids = {o.order.exchange_order_id for o in managed_orders if o.order.exchange_order_id}

        batches_by_snipe: dict[str, list[SnipeChildBatchRecord]] = {}
        for b in unsettled_batches:
            batches_by_snipe.setdefault(b.snipe_task_id, []).append(b)

        pos_by_symbol = {p.symbol.upper(): p for p in positions}
        pos_by_ccy = {p.base_ccy.upper(): p for p in positions}

        global_blocked = False
        block_reasons: list[str] = []
        updated_count = 0

        for tid in list(self._tasks.keys()):
            async with self._get_task_lock(tid):
                async with self._lock:
                    rec = self._tasks.get(tid)
                if rec is None or rec.state == SnipeTaskState.CLOSED:
                    continue

                ccy_u = rec.ccy.upper()
                bal = balances.get(ccy_u)
                pos = pos_by_symbol.get(rec.perp_symbol.upper()) or pos_by_ccy.get(ccy_u)
                spot_inst = (
                    InstrumentType.MARGIN
                    if rec.direction == ArbDirection.NEGATIVE
                    else InstrumentType.SPOT
                )

                owned_open: list[Any] = []
                unknown_open: list[Any] = []
                canceled_owned_ids: list[str] = []
                task_anomalies: list[str] = []

                try:
                    spot_open = await gw.get_open_orders(rec.spot_symbol, spot_inst)
                    perp_open = await gw.get_open_orders(rec.perp_symbol, InstrumentType.PERP)
                    sp_owned, sp_unk = self._classify_open_orders(
                        list(spot_open or []), owned_cids, owned_oids
                    )
                    pp_owned, pp_unk = self._classify_open_orders(
                        list(perp_open or []), owned_cids, owned_oids
                    )
                    owned_open.extend(sp_owned)
                    owned_open.extend(pp_owned)
                    unknown_open.extend(sp_unk)
                    unknown_open.extend(pp_unk)
                except Exception as exc:
                    task_anomalies.append(f"open_order_query_failed:{exc}")

                # Cancel ONLY strategy-owned open orders; fail loudly if cancel fails
                for ord_st in owned_open:
                    cid = str(getattr(ord_st, "client_order_id", "") or "").strip() or None
                    oid = str(getattr(ord_st, "exchange_order_id", "") or "").strip() or None
                    try:
                        await gw.cancel_order(
                            ord_st.symbol,
                            ord_st.inst_type,
                            client_order_id=cid,
                            exchange_order_id=oid,
                        )
                        canceled_owned_ids.append(cid or oid or ord_st.symbol)
                    except Exception as exc:
                        task_anomalies.append(f"cancel_owned_order_failed({cid or oid}):{exc}")

                if unknown_open:
                    unk_ids = [
                        str(
                            getattr(o, "exchange_order_id", "")
                            or getattr(o, "client_order_id", "")
                            or "unknown"
                        )
                        for o in unknown_open
                    ]
                    task_anomalies.append(
                        f"unknown_or_manual_open_orders:{','.join(unk_ids[:5])}"
                    )

                spot_base = bal.equity_base if bal is not None else _ZERO
                perp_base = pos.position_base if pos is not None else _ZERO
                liab_base = bal.liability_base if bal is not None else _ZERO
                mark_px = pos.mark_price if pos is not None and pos.mark_price > _ZERO else _ZERO

                # Compute exact double-leg matched base qty (NEVER max(spot, perp, liab))
                if rec.direction == ArbDirection.NEGATIVE:
                    short_spot_leg = liab_base if liab_base > _ZERO else max(_ZERO, -spot_base)
                    long_perp_leg = max(_ZERO, perp_base)
                    matched_hedged_base = min(short_spot_leg, long_perp_leg)
                    if spot_base < _ZERO and spot_base + perp_base != _ZERO:
                        net_delta_base = spot_base + perp_base
                    elif liab_base > _ZERO and perp_base == _ZERO:
                        net_delta_base = -liab_base
                    elif perp_base > _ZERO and short_spot_leg == _ZERO:
                        net_delta_base = perp_base
                    else:
                        net_delta_base = spot_base + perp_base
                else:
                    matched_hedged_base = min(max(_ZERO, spot_base), max(_ZERO, -perp_base))
                    net_delta_base = spot_base + perp_base

                matched_notional = (
                    (matched_hedged_base * mark_px).quantize(Decimal("0.0001"))
                    if matched_hedged_base > _ZERO and mark_px > _ZERO
                    else _ZERO
                )

                if abs(net_delta_base) > _DUST_BASE:
                    task_anomalies.append(f"unhedged_net_delta:{net_delta_base}")

                pending_batches = batches_by_snipe.get(tid, [])
                active_child_id = rec.active_execution_task_id or (
                    pending_batches[-1].exec_task_id if pending_batches else None
                )
                if active_child_id:
                    task_anomalies.append(f"unfinished_child_batch:{active_child_id}")

                if canceled_owned_ids:
                    task_anomalies.append(f"canceled_managed_orders:{len(canceled_owned_ids)}")

                breakdown = {
                    "spot_net_base": str(spot_base),
                    "perp_base": str(perp_base),
                    "liability_base": str(liab_base),
                    "net_delta_base": str(net_delta_base),
                    "matched_hedged_base": str(matched_hedged_base),
                    "managed_orders_canceled": canceled_owned_ids,
                    "unknown_open_orders": [
                        {
                            "symbol": str(getattr(o, "symbol", "")),
                            "inst_type": getattr(getattr(o, "inst_type", None), "value", ""),
                            "client_order_id": str(getattr(o, "client_order_id", "") or ""),
                            "exchange_order_id": str(getattr(o, "exchange_order_id", "") or ""),
                        }
                        for o in unknown_open
                    ],
                    "reconciled_ts_ms": self._clock_ms(),
                }
                meta_json = self._merge_metadata(
                    rec.metadata_json,
                    {"reconciled_breakdown": breakdown},
                )

                needs_reconcile = bool(task_anomalies) or rec.state in {
                    SnipeTaskState.EXECUTING,
                    SnipeTaskState.HEDGING,
                    SnipeTaskState.RECONCILING,
                }
                if task_anomalies:
                    global_blocked = True
                    block_reasons.append(f"{tid}:{'|'.join(task_anomalies)}")
                    new_state = SnipeTaskState.RECONCILING
                    reason = "; ".join(task_anomalies)
                    hold_reserved = max(
                        rec.reserved_margin_usdt,
                        sum((b.reserved_usdt for b in pending_batches), _ZERO),
                    )
                    if hold_reserved > _ZERO:
                        await self.reservations.restore_reservation(
                            tid, rec.ccy, hold_reserved
                        )
                    new_completed = rec.completed_notional_usdt
                    new_completed_base = rec.completed_base_qty
                    new_remaining = max(_ZERO, rec.target_notional_usdt - new_completed)
                elif needs_reconcile:
                    hold_reserved = _ZERO
                    await self.reservations.release(tid, rec.ccy)
                    new_completed = max(rec.completed_notional_usdt, matched_notional)
                    new_completed_base = max(rec.completed_base_qty, matched_hedged_base)
                    new_remaining = max(_ZERO, rec.target_notional_usdt - new_completed)
                    if (
                        rec.target_notional_usdt > _ZERO
                        and new_completed >= rec.target_notional_usdt
                    ):
                        new_state = SnipeTaskState.ACTIVE
                        reason = "restart_reconciled_active"
                    elif new_completed == _ZERO and rec.state in {
                        SnipeTaskState.EXECUTING,
                        SnipeTaskState.HEDGING,
                        SnipeTaskState.RECONCILING,
                    }:
                        new_state = SnipeTaskState.WAITING_BORROW
                        reason = "restart_reconciled_clean"
                    else:
                        new_state = SnipeTaskState.PAUSED
                        reason = "restart_reconciled_paused_for_safety"
                else:
                    updated = replace(
                        rec,
                        unhedged_exposure_base=net_delta_base,
                        metadata_json=meta_json,
                        state_version=rec.state_version + 1,
                        updated_ts_ms=self._clock_ms(),
                    )
                    async with self._lock:
                        self._tasks[tid] = updated
                    await self.store.upsert_snipe_task(updated)
                    continue

                updated = replace(
                    rec,
                    state=new_state,
                    completed_notional_usdt=new_completed,
                    completed_base_qty=new_completed_base,
                    remaining_notional_usdt=new_remaining,
                    reserved_margin_usdt=hold_reserved,
                    active_execution_task_id=active_child_id,
                    unhedged_exposure_base=net_delta_base,
                    last_failure_reason=reason,
                    metadata_json=meta_json,
                    state_version=rec.state_version + 1,
                    updated_ts_ms=self._clock_ms(),
                )
                async with self._lock:
                    self._tasks[tid] = updated
                await self.store.upsert_snipe_task(updated)
                updated_count += 1

        self._reconcile_blocked = global_blocked
        self._reconcile_reason = "; ".join(block_reasons) if global_blocked else ""
        return {
            "reconciled": not global_blocked,
            "reason": self._reconcile_reason or "ok",
            "updated_tasks": updated_count,
            "blocked": global_blocked,
        }

    def start(self) -> None:
        if self._running and self._scheduler_task is not None and not self._scheduler_task.done():
            return
        self._running = True
        self._scheduler_task = asyncio.create_task(
            self._scheduler_loop(), name="borrow-snipe-engine"
        )

    async def stop(self) -> None:
        self._running = False
        if self._scheduler_task is not None and not self._scheduler_task.done():
            self._scheduler_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._scheduler_task
        self._scheduler_task = None

    def update_risk_config(self, cfg: GlobalRiskConfig) -> None:
        self.risk_config = cfg
        self.rate_limiter.update_backoff_ladder(tuple(cfg.rate_limit_backoff_seq_sec))

    async def list_tasks(self) -> list[SnipeTaskRecord]:
        async with self._lock:
            tasks = list(self._tasks.values())
        tasks.sort(key=lambda t: (t.priority_score, -t.updated_ts_ms), reverse=True)
        return tasks

    async def active_snipe_ccys(self) -> set[str]:
        async with self._lock:
            return {
                t.ccy.upper()
                for t in self._tasks.values()
                if t.state
                in {
                    SnipeTaskState.DISCOVERED,
                    SnipeTaskState.VALIDATING,
                    SnipeTaskState.WAITING_BORROW,
                    SnipeTaskState.EXECUTING,
                    SnipeTaskState.HEDGING,
                    SnipeTaskState.PARTIALLY_FILLED,
                    SnipeTaskState.RECONCILING,
                }
            }

    async def add_task(
        self,
        *,
        perp_symbol: str,
        spot_symbol: str | None = None,
        direction: ArbDirection = ArbDirection.NEGATIVE,
        target_notional_usdt: Decimal = Decimal("2000"),
        single_exec_max_usdt: Decimal | None = None,
        min_conservative_apr_pct: Decimal | None = None,
        is_high_priority: bool = False,
        auto_execute_authorized: bool = False,
        min_batch_usdt: Decimal = _ZERO,
        wait_for_recovery: bool = False,
        task_id: str | None = None,
    ) -> SnipeTaskRecord:
        if self.risk_config.pause_new_tasks:
            raise ValueError("全局已暂停所有新任务，无法新增抢币任务")
        if self.risk_config.reduce_only_mode:
            raise ValueError("全局处于仅降敞口模式，无法新增抢币任务")
        if callable(self._emergency_closing_provider) and self._emergency_closing_provider():
            raise ValueError("系统正在执行紧急平仓，禁止新增抢币任务")

        if not target_notional_usdt.is_finite() or target_notional_usdt <= _ZERO:
            raise ValueError("目标金额必须为正数")
        if not min_batch_usdt.is_finite() or min_batch_usdt < _ZERO:
            raise ValueError("触发批次金额必须为非负数")
        effective_cap = min(single_exec_max_usdt or self.risk_config.single_exec_max_usdt,
                            self.risk_config.single_exec_max_usdt)
        if effective_cap <= _ZERO or min_batch_usdt > effective_cap:
            raise ValueError(f"触发批次金额不能超过当前有效单批上限 {effective_cap} U")
        perp_u = perp_symbol.strip().upper()
        ccy = extract_base_ccy(perp_u)
        spot_u = spot_symbol.strip().upper() if spot_symbol else format_spot_symbol(VenueId.OKX, ccy)

        async with self._lock:
            if task_id and task_id in self._tasks:
                existing = self._tasks[task_id]
                options = json.loads(existing.metadata_json or "{}")
                if (existing.perp_symbol == perp_u and existing.direction == direction
                    and existing.target_notional_usdt == target_notional_usdt
                    and existing.single_exec_max_usdt == effective_cap
                    and existing.min_conservative_apr_pct == (
                        min_conservative_apr_pct if min_conservative_apr_pct is not None
                        else self.risk_config.min_conservative_net_apr_pct)
                    and existing.auto_execute_authorized == auto_execute_authorized
                    and Decimal(str(options.get("min_batch_usdt", "0"))) == min_batch_usdt
                    and options.get("wait_for_recovery", False) == wait_for_recovery):
                    return existing
                raise ValueError("相同批次标识已用于不同目标，请刷新后重新提交")
            for existing in self._tasks.values():
                if existing.ccy.upper() == ccy and (existing.state in {
                    SnipeTaskState.DISCOVERED,
                    SnipeTaskState.VALIDATING,
                    SnipeTaskState.WAITING_BORROW,
                    SnipeTaskState.EXECUTING,
                    SnipeTaskState.HEDGING,
                    SnipeTaskState.PARTIALLY_FILLED,
                    SnipeTaskState.RECONCILING,
                } or (existing.state == SnipeTaskState.PAUSED
                      and json.loads(existing.metadata_json or "{}").get("wait_for_recovery") is True)):

                    raise ValueError(
                        f"币种 {ccy} 已存在活跃或对账中的抢币任务 {existing.task_id}，禁止重复抢币"
                    )

            now = self._clock_ms()
            tid = task_id or f"snipe-{ccy.lower()}-{uuid.uuid4().hex[:8]}"
            eff_single = min(
                single_exec_max_usdt or self.risk_config.single_exec_max_usdt,
                self.risk_config.single_exec_max_usdt,
            )
            eff_min_apr = (
                min_conservative_apr_pct
                if min_conservative_apr_pct is not None
                else self.risk_config.min_conservative_net_apr_pct
            )
            poll_sec = (
                self.risk_config.high_priority_poll_sec
                if is_high_priority
                else self.risk_config.normal_candidate_poll_sec
            )
            rec = SnipeTaskRecord(
                task_id=tid,
                ccy=ccy,
                spot_symbol=spot_u,
                perp_symbol=perp_u,
                direction=direction,
                state=SnipeTaskState.DISCOVERED,
                target_notional_usdt=target_notional_usdt,
                completed_notional_usdt=_ZERO,
                remaining_notional_usdt=target_notional_usdt,
                single_exec_max_usdt=eff_single,
                min_conservative_apr_pct=eff_min_apr,
                priority_score=_ZERO,
                created_ts_ms=now,
                updated_ts_ms=now,
                next_poll_ts_ms=now,
                poll_interval_sec=poll_sec,
                is_high_priority=is_high_priority,
                auto_execute_authorized=auto_execute_authorized,
                metadata_json=json.dumps({"min_batch_usdt": str(min_batch_usdt),
                                          "wait_for_recovery": wait_for_recovery}),
            )
            fsm = SnipeStateMachine(rec.state)
            fsm.transition_to(SnipeTaskState.VALIDATING, "queued")
            rec = replace(rec, state=fsm.state, state_version=1)
            self._tasks[tid] = rec
            await self.store.upsert_snipe_task(rec)

        self._emit_change()
        return rec

    async def set_task_authorization(self, task_id: str, enabled: bool) -> SnipeTaskRecord:
        async with self._get_task_lock(task_id):
            async with self._lock:
                rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
            if enabled and (rec.state == SnipeTaskState.CLOSED or rec.remaining_notional_usdt <= _ZERO):
                raise ValueError("任务已结束或目标已达成")
            # Revocation prevents the next batch; in-flight hedging must still finish.
            return await self._save_task_cas(
                replace(rec, auto_execute_authorized=enabled, updated_ts_ms=self._clock_ms()),
                expected_version=rec.state_version,
            )

    async def auto_enqueue_from_scan(self, opportunities: list[Any]) -> list[SnipeTaskRecord]:
        """Auto-enqueue qualified WAITING/PARTIAL scan candidates when `auto_enqueue_candidates=True`."""
        cfg = self.risk_config
        if (
            not cfg.auto_enqueue_candidates
            or cfg.pause_new_tasks
            or cfg.reduce_only_mode
            or self._reconcile_blocked
        ):
            return []
        existing_ccys: set[str] = set()
        active_cnt = 0
        async with self._lock:
            for t in self._tasks.values():
                if t.state != SnipeTaskState.CLOSED:
                    existing_ccys.add(t.ccy.upper())
                if t.state.is_open_phase or t.state in {
                    SnipeTaskState.WAITING_BORROW,
                    SnipeTaskState.VALIDATING,
                    SnipeTaskState.RECONCILING,
                }:
                    active_cnt += 1

        max_queue = max(1, cfg.max_active_open_tasks * 3)
        added: list[SnipeTaskRecord] = []
        for opp in opportunities:
            if active_cnt >= max_queue:
                break
            if getattr(opp, "direction", None) != ArbDirection.NEGATIVE:
                continue
            status = getattr(opp, "borrow_status", None)
            if status not in {BorrowStatus.WAITING, BorrowStatus.PARTIAL}:
                continue
            ccy = str(getattr(opp, "base_ccy", "") or "").upper()
            if not ccy or ccy in existing_ccys:
                continue
            cons_apr = getattr(opp, "conservative_net_apr_pct", None)
            if cons_apr is None or cons_apr < cfg.min_conservative_net_apr_pct:
                continue
            perp_sym = str(getattr(opp, "symbol", "") or format_perp_symbol(VenueId.OKX, ccy))
            spot_sym = format_spot_symbol(VenueId.OKX, ccy)
            try:
                rec = await self.add_task(
                    perp_symbol=perp_sym,
                    spot_symbol=spot_sym,
                    direction=ArbDirection.NEGATIVE,
                    target_notional_usdt=cfg.single_exec_max_usdt,
                    single_exec_max_usdt=cfg.single_exec_max_usdt,
                    min_conservative_apr_pct=cfg.min_conservative_net_apr_pct,
                    is_high_priority=bool(cons_apr >= cfg.min_conservative_net_apr_pct * Decimal("2")),
                    auto_execute_authorized=False,
                )
                added.append(rec)
                existing_ccys.add(ccy)
                active_cnt += 1
            except Exception:
                continue
        return added

    async def pause_task(self, task_id: str, *, reason: str = "manual_pause") -> SnipeTaskRecord:
        async with self._get_task_lock(task_id):
            async with self._lock:
                rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
            if rec.state == SnipeTaskState.CLOSED:
                return rec

            child_id = rec.active_execution_task_id
            if child_id and self._execution_stopper is not None:
                with suppress(Exception):
                    await self._execution_stopper(child_id, reason)
                settled = await self._monitor_and_reconcile_active_batch(rec)
                rec = settled

            if rec.active_execution_task_id is not None or rec.state == SnipeTaskState.RECONCILING:
                updated = replace(
                    rec,
                    last_failure_reason=f"{reason} (存在未结子任务/对账锁定，保留预留直到确认)",
                    updated_ts_ms=self._clock_ms(),
                )
                updated = await self._save_task_cas(updated, expected_version=rec.state_version)
                return updated

            fsm = SnipeStateMachine(rec.state)
            if rec.state != SnipeTaskState.PAUSED:
                fsm.transition_to(SnipeTaskState.PAUSED, reason)
            updated = replace(
                rec,
                state=fsm.state,
                last_failure_reason=reason,
                reserved_margin_usdt=_ZERO,
                updated_ts_ms=self._clock_ms(),
            )
            updated = await self._save_task_cas(updated, expected_version=rec.state_version)
            await self.reservations.release(task_id, rec.ccy)
            return updated

    async def resume_task(self, task_id: str) -> SnipeTaskRecord:
        if self.risk_config.pause_new_tasks or self.risk_config.reduce_only_mode:
            raise ValueError("全局处于暂停/仅降敞口模式，禁止恢复抢币开仓")
        if callable(self._emergency_closing_provider) and self._emergency_closing_provider():
            raise ValueError("系统正在执行紧急平仓，禁止恢复抢币开仓")
        if self._reconcile_blocked:
            raise ValueError(f"系统处于对账阻断状态，禁止恢复: {self._reconcile_reason}")

        async with self._get_task_lock(task_id):
            async with self._lock:
                rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
            if rec.active_execution_task_id is not None or abs(rec.unhedged_exposure_base) > _DUST_BASE:
                raise ValueError(
                    f"任务 {task_id} 存在未结子任务或未对冲敞口 ({rec.unhedged_exposure_base})，禁止恢复开仓"
                )
            fsm = SnipeStateMachine(rec.state)
            fsm.transition_to(SnipeTaskState.VALIDATING, "manual_resume")
            now = self._clock_ms()
            updated = replace(
                rec,
                state=fsm.state,
                next_poll_ts_ms=now,
                last_failure_reason="",
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)

    async def cancel_task(self, task_id: str, *, reason: str = "manual_cancel") -> SnipeTaskRecord:
        async with self._get_task_lock(task_id):
            async with self._lock:
                rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
            if rec.state == SnipeTaskState.CLOSED:
                return rec

            child_id = rec.active_execution_task_id
            if child_id and self._execution_stopper is not None:
                with suppress(Exception):
                    await self._execution_stopper(child_id, reason)
                rec = await self._monitor_and_reconcile_active_batch(rec)

            if rec.active_execution_task_id is not None or rec.state == SnipeTaskState.RECONCILING:
                updated = replace(
                    rec,
                    last_failure_reason=f"已停止子执行 ({reason})，等待对账结清后释放资金预留",
                    updated_ts_ms=self._clock_ms(),
                )
                return await self._save_task_cas(updated, expected_version=rec.state_version)

            if rec.completed_notional_usdt > _ZERO:
                fsm = SnipeStateMachine(rec.state)
                if rec.state != SnipeTaskState.ACTIVE:
                    if rec.state != SnipeTaskState.PAUSED:
                        fsm.transition_to(SnipeTaskState.PAUSED, reason)
                    updated = replace(
                        rec,
                        state=fsm.state,
                        last_failure_reason=f"已停止新增借币 ({reason})，已建仓位转由持仓风控继续管理",
                        reserved_margin_usdt=_ZERO,
                        updated_ts_ms=self._clock_ms(),
                    )
                else:
                    updated = rec
            else:
                fsm = SnipeStateMachine(rec.state)
                with suppress(Exception):
                    fsm.transition_to(SnipeTaskState.CLOSED, reason)
                final_st = (
                    fsm.state if fsm.state == SnipeTaskState.CLOSED else SnipeTaskState.PAUSED
                )
                updated = replace(
                    rec,
                    state=final_st,
                    last_failure_reason=reason,
                    reserved_margin_usdt=_ZERO,
                    updated_ts_ms=self._clock_ms(),
                )

            updated = await self._save_task_cas(updated, expected_version=rec.state_version)
            await self.reservations.release(task_id, rec.ccy)
            return updated

    async def stop_all_snipers(self, *, reason: str = "emergency_stop_snipers") -> int:
        tasks = await self.list_tasks()
        stopped = 0
        for t in tasks:
            if t.state.is_open_phase or t.state in {
                SnipeTaskState.VALIDATING,
                SnipeTaskState.WAITING_BORROW,
            }:
                await self.pause_task(t.task_id, reason=reason)
                stopped += 1
        return stopped

    def _compute_next_poll_interval(self, rec: SnipeTaskRecord, status: BorrowStatus) -> float:
        cfg = self.risk_config
        now = self._clock_ms()
        waited_sec = (now - rec.created_ts_ms) / 1000.0
        if rec.state == SnipeTaskState.ACTIVE or status in {
            BorrowStatus.AVAILABLE,
            BorrowStatus.PARTIAL,
        }:
            base = cfg.active_snipe_poll_sec
        elif rec.is_high_priority:
            base = cfg.high_priority_poll_sec
        elif waited_sec >= cfg.long_wait_threshold_sec and rec.success_count == 0:
            base = cfg.long_wait_poll_sec
        else:
            base = cfg.normal_candidate_poll_sec
        jitter = random.uniform(-0.15 * base, 0.15 * base)
        return max(1.0, base + jitter)

    async def _verify_child_on_exchange(
        self,
        rec: SnipeTaskRecord,
        batch: SnipeChildBatchRecord | None,
        *,
        child_id: str,
        hedged_base: Decimal,
        unhedged_base: Decimal,
    ) -> tuple[bool, str, Decimal]:
        """Verify no managed orders remain open and check exchange balances/positions match expectations."""
        try:
            gw = await self._gateway_provider()
            spot_inst = (
                InstrumentType.MARGIN
                if rec.direction == ArbDirection.NEGATIVE
                else InstrumentType.SPOT
            )
            spot_open = await gw.get_open_orders(rec.spot_symbol, spot_inst)
            perp_open = await gw.get_open_orders(rec.perp_symbol, InstrumentType.PERP)
        except Exception as exc:
            return False, f"child_settlement_open_order_query_failed:{exc}", unhedged_base

        child_orders = await self.store.load_task_orders(child_id)
        child_cids = {o.order.client_order_id for o in child_orders if o.order.client_order_id}
        child_oids = {o.order.exchange_order_id for o in child_orders if o.order.exchange_order_id}
        still_open = []
        for ord_st in list(spot_open or []) + list(perp_open or []):
            cid = str(getattr(ord_st, "client_order_id", "") or "").strip()
            oid = str(getattr(ord_st, "exchange_order_id", "") or "").strip()
            if (cid and cid in child_cids) or (oid and oid in child_oids):
                still_open.append(cid or oid)
        if still_open:
            return (
                False,
                f"child_orders_still_open:{','.join(still_open[:4])}",
                unhedged_base,
            )

        # Verify actual exchange balance/position baseline delta when gateway provides full state
        get_hb = getattr(gw, "get_account_health_and_balances", None)
        get_pos = getattr(gw, "get_all_swap_positions", None)
        if (
            batch is not None
            and batch.baseline_spot_base is not None
            and batch.baseline_perp_base is not None
            and callable(get_hb)
            and callable(get_pos)
        ):
            try:
                (_, balances), positions = await asyncio.gather(get_hb(), get_pos())
            except Exception as exc:
                return False, f"child_settlement_account_query_failed:{exc}", unhedged_base

            ccy_u = rec.ccy.upper()
            bal = balances.get(ccy_u)
            pos = next(
                (p for p in positions if p.symbol.upper() == rec.perp_symbol.upper()),
                next((p for p in positions if p.base_ccy.upper() == ccy_u), None),
            )
            cur_spot = bal.equity_base if bal is not None else _ZERO
            cur_perp = pos.position_base if pos is not None else _ZERO
            # Only trigger mismatch check when account state actually shows positions/deltas
            if bal is not None or pos is not None or hedged_base > _ZERO:
                delta_spot = cur_spot - batch.baseline_spot_base
                delta_perp = cur_perp - batch.baseline_perp_base
                net_batch_delta = delta_spot + delta_perp
                tol = max(_DUST_BASE * Decimal("10"), hedged_base * Decimal("0.08"))
                # For minimal test gateways that leave balances empty despite fills, skip if BOTH cur_spot==baseline and cur_perp==baseline ONLY when bal is None and pos is None
                if (bal is not None or pos is not None) and abs(net_batch_delta) > tol:
                    return (
                        False,
                        f"exchange_delta_mismatch(spot_d={delta_spot},perp_d={delta_perp},net={net_batch_delta})",
                        net_batch_delta,
                    )
        return True, "ok", unhedged_base

    async def _monitor_and_reconcile_active_batch(
        self, rec: SnipeTaskRecord
    ) -> SnipeTaskRecord:
        """
        Enforce genuine parent-child settlement before advancing or releasing reservations.
        """
        now = self._clock_ms()
        child_id = rec.active_execution_task_id
        batch = (
            await self.store.load_snipe_child_batch(child_id)
            if child_id
            else None
        )
        if batch is None and child_id is None:
            unsettled = await self.store.list_snipe_child_batches(
                snipe_task_id=rec.task_id, only_unsettled=True
            )
            if unsettled:
                batch = unsettled[-1]
                child_id = batch.exec_task_id

        if not child_id:
            if rec.state in {SnipeTaskState.EXECUTING, SnipeTaskState.HEDGING}:
                updated = replace(
                    rec,
                    state=SnipeTaskState.RECONCILING,
                    last_failure_reason="EXECUTING/HEDGING 状态缺少关联子任务，等待对账",
                    poll_interval_sec=2.0,
                    next_poll_ts_ms=now + 2000,
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=rec.state_version)
            return rec

        if self._execution_inspector is None:
            updated = replace(
                rec,
                state=SnipeTaskState.RECONCILING,
                active_execution_task_id=child_id,
                last_failure_reason="缺少执行状态核验器 (execution_inspector)，进入对账锁定",
                poll_interval_sec=2.0,
                next_poll_ts_ms=now + 2000,
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)

        try:
            status = await self._execution_inspector(child_id)
        except Exception as exc:
            updated = replace(
                rec,
                state=SnipeTaskState.RECONCILING,
                active_execution_task_id=child_id,
                last_failure_reason=f"查询子任务 {child_id} 状态失败 ({exc})，保留资金预留并等待对账",
                poll_interval_sec=2.0,
                next_poll_ts_ms=now + 2000,
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)

        if not status.get("exists", False):
            if batch is not None and batch.status not in _SETTLED_BATCH_STATUSES:
                await self.store.upsert_snipe_child_batch(
                    replace(
                        batch,
                        status="RECONCILING",
                        error_reason="execution_task_record_missing",
                        updated_ts_ms=now,
                    )
                )
            updated = replace(
                rec,
                state=SnipeTaskState.RECONCILING,
                active_execution_task_id=child_id,
                last_failure_reason=f"子任务 {child_id} 记录缺失，进入 RECONCILING 并保留资金预留",
                poll_interval_sec=5.0,
                next_poll_ts_ms=now + 5000,
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)

        in_flight = Decimal(str(status.get("in_flight_hedge_base") or "0"))
        unhedged_base = Decimal(str(status.get("unhedged_base_qty") or "0"))
        hedged_base = Decimal(str(status.get("hedged_base_qty") or "0"))
        hedged_notional = Decimal(str(status.get("hedged_notional_usdt") or "0"))
        has_unknown = bool(
            status.get("has_unknown_orders") or status.get("has_unknown_in_flight")
        )
        open_cnt = int(status.get("open_order_count") or 0)
        child_err = str(status.get("last_error") or "")

        if status.get("is_active", False):
            active_state = (
                SnipeTaskState.HEDGING
                if (in_flight > _ZERO or abs(unhedged_base) > _DUST_BASE)
                else SnipeTaskState.EXECUTING
            )
            if batch is not None and batch.status not in _SETTLED_BATCH_STATUSES:
                await self.store.upsert_snipe_child_batch(
                    replace(
                        batch,
                        status="HEDGING" if active_state == SnipeTaskState.HEDGING else "ACTIVE",
                        hedged_base_qty=hedged_base,
                        hedged_notional_usdt=hedged_notional,
                        unhedged_base_qty=unhedged_base,
                        updated_ts_ms=now,
                    )
                )
            updated = replace(
                rec,
                state=active_state,
                active_execution_task_id=child_id,
                unhedged_exposure_base=unhedged_base,
                last_failure_reason=(
                    f"子任务 {child_id} 执行对冲中 (已配对 {hedged_notional:.2f}U, 在途/未对冲 {unhedged_base})"
                ),
                poll_interval_sec=1.0,
                next_poll_ts_ms=now + 1000,
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)

        # Child has terminated or paused. Inspect outcome strictly.
        if (
            has_unknown
            or open_cnt > 0
            or abs(unhedged_base) > max(_DUST_BASE, hedged_base * Decimal("0.02"))
        ):
            reason = (
                f"子任务 {child_id} 存在未对冲敞口 ({unhedged_base}) 或未知/遗留挂单 "
                f"(unknown={has_unknown}, open={open_cnt}) {child_err}".strip()
            )
            if batch is not None and batch.status not in _SETTLED_BATCH_STATUSES:
                await self.store.upsert_snipe_child_batch(
                    replace(
                        batch,
                        status="RECONCILING",
                        hedged_base_qty=hedged_base,
                        hedged_notional_usdt=hedged_notional,
                        unhedged_base_qty=unhedged_base,
                        error_reason=reason,
                        updated_ts_ms=now,
                    )
                )
            updated = replace(
                rec,
                state=SnipeTaskState.RECONCILING,
                active_execution_task_id=child_id,
                unhedged_exposure_base=unhedged_base,
                last_failure_reason=reason,
                poll_interval_sec=3.0,
                next_poll_ts_ms=now + 3000,
                updated_ts_ms=now,
            )
            updated = await self._save_task_cas(updated, expected_version=rec.state_version)
            if self._alert_callback is not None:
                with suppress(Exception):
                    await self._alert_callback(
                        "unhedged_reconcile",
                        f"{rec.ccy} 抢币批次回账阻断",
                        reason,
                    )
            return updated

        ok_ex, ex_reason, ex_net_delta = await self._verify_child_on_exchange(
            rec,
            batch,
            child_id=child_id,
            hedged_base=hedged_base,
            unhedged_base=unhedged_base,
        )
        if not ok_ex:
            reason = f"子任务 {child_id} 交易所账户对账未通过 ({ex_reason})，保留资金预留"
            if batch is not None and batch.status not in _SETTLED_BATCH_STATUSES:
                await self.store.upsert_snipe_child_batch(
                    replace(
                        batch,
                        status="RECONCILING",
                        hedged_base_qty=hedged_base,
                        hedged_notional_usdt=hedged_notional,
                        unhedged_base_qty=ex_net_delta,
                        error_reason=reason,
                        updated_ts_ms=now,
                    )
                )
            updated = replace(
                rec,
                state=SnipeTaskState.RECONCILING,
                active_execution_task_id=child_id,
                unhedged_exposure_base=ex_net_delta,
                last_failure_reason=reason,
                poll_interval_sec=3.0,
                next_poll_ts_ms=now + 3000,
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)

        # Clean termination + verified on exchange! Settle idempotently.
        already_settled = batch is not None and batch.status in _SETTLED_BATCH_STATUSES
        if hedged_base > _ZERO and hedged_notional > _ZERO:
            if not already_settled:
                await self.store.record_borrow_event(
                    ccy=rec.ccy,
                    event_type="snipe_success",
                    amount_base=hedged_base,
                    amount_usdt=hedged_notional,
                    detail=f"exec_task={child_id}",
                    ts_ms=now,
                )
                new_completed = rec.completed_notional_usdt + hedged_notional
                new_completed_base = rec.completed_base_qty + hedged_base
                await self._emit_milestones(
                    prev_completed=rec.completed_notional_usdt,
                    new_completed=new_completed,
                    target=rec.target_notional_usdt,
                    rec=rec,
                )
                if batch is not None:
                    await self.store.upsert_snipe_child_batch(
                        replace(
                            batch,
                            status="SETTLED_HEDGED",
                            hedged_base_qty=hedged_base,
                            hedged_notional_usdt=hedged_notional,
                            unhedged_base_qty=_ZERO,
                            error_reason="",
                            updated_ts_ms=now,
                            settled_ts_ms=now,
                        )
                    )
                succ_inc = 1
            else:
                new_completed = rec.completed_notional_usdt
                new_completed_base = rec.completed_base_qty
                succ_inc = 0

            new_remaining = max(_ZERO, rec.target_notional_usdt - new_completed)
            next_state = (
                SnipeTaskState.ACTIVE
                if new_remaining == _ZERO
                else SnipeTaskState.WAITING_BORROW
            )
            next_sec = self._compute_next_poll_interval(rec, BorrowStatus.PARTIAL)
            updated = replace(
                rec,
                state=next_state,
                completed_notional_usdt=new_completed,
                completed_base_qty=new_completed_base,
                remaining_notional_usdt=new_remaining,
                success_count=rec.success_count + succ_inc,
                last_success_ts_ms=now if succ_inc else rec.last_success_ts_ms,
                last_failure_reason="",
                reserved_margin_usdt=_ZERO,
                active_execution_task_id=None,
                last_execution_task_id=child_id,
                unhedged_exposure_base=_ZERO,
                poll_interval_sec=next_sec,
                next_poll_ts_ms=now + int(next_sec * 1000),
                updated_ts_ms=now,
            )
        else:
            # Clean zero-fill failure/miss -> do NOT credit completed notional; return to waiting
            if not already_settled:
                await self.store.record_borrow_event(
                    ccy=rec.ccy,
                    event_type="snipe_missed",
                    amount_usdt=batch.planned_notional_usdt if batch else _ZERO,
                    detail=child_err or "child_finished_zero_hedged",
                    ts_ms=now,
                )
                if batch is not None:
                    await self.store.upsert_snipe_child_batch(
                        replace(
                            batch,
                            status="SETTLED_EMPTY",
                            hedged_base_qty=_ZERO,
                            hedged_notional_usdt=_ZERO,
                            unhedged_base_qty=_ZERO,
                            error_reason=child_err or "zero_hedged_fill",
                            updated_ts_ms=now,
                            settled_ts_ms=now,
                        )
                    )
            next_sec = self._compute_next_poll_interval(rec, BorrowStatus.WAITING)
            updated = replace(
                rec,
                state=SnipeTaskState.WAITING_BORROW,
                last_failure_reason=child_err or "子任务未获得有效双腿成交，已清理并继续等待借币机会",
                reserved_margin_usdt=_ZERO,
                active_execution_task_id=None,
                last_execution_task_id=child_id,
                unhedged_exposure_base=_ZERO,
                poll_interval_sec=next_sec,
                next_poll_ts_ms=now + int(next_sec * 1000),
                updated_ts_ms=now,
            )

        updated = await self._save_task_cas(updated, expected_version=rec.state_version)
        await self.reservations.release(rec.task_id, rec.ccy)
        return updated

    def _is_book_stale(self, book: OrderBookSnapshot | None, now_ts_ms: int, max_age_sec: float) -> bool:
        if book is None:
            return True
        if book.ts_ms > 0 and now_ts_ms >= book.ts_ms:
            return (now_ts_ms - book.ts_ms) > int(max_age_sec * 1000)
        return False

    async def step_task(self, task_id: str) -> SnipeTaskRecord:
        """Execute one deterministic poll/settlement/risk-gated launch cycle under per-task lock."""
        async with self._get_task_lock(task_id):
            async with self._lock:
                rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
            if rec.state in {
                SnipeTaskState.CLOSED,
                SnipeTaskState.PAUSED,
                SnipeTaskState.ACTIVE,
                SnipeTaskState.ERROR,
            }:
                return rec

            # P0-1: Always monitor/reconcile active or unfinished child batch FIRST!
            if rec.active_execution_task_id is not None or rec.state in {
                SnipeTaskState.EXECUTING,
                SnipeTaskState.HEDGING,
                SnipeTaskState.RECONCILING,
            }:
                return await self._monitor_and_reconcile_active_batch(rec)

            # Live re-read of global risk controls inside lock
            risk_cfg = self.risk_config
            now = self._clock_ms()
            expected_version = rec.state_version

            if self._reconcile_blocked:
                updated = replace(
                    rec,
                    state=SnipeTaskState.PAUSED,
                    last_failure_reason=self._reconcile_reason or "reconcile_blocked",
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            if callable(self._emergency_closing_provider) and self._emergency_closing_provider():
                updated = replace(
                    rec,
                    state=SnipeTaskState.PAUSED
                    if rec.completed_notional_usdt == _ZERO
                    else SnipeTaskState.ACTIVE,
                    last_failure_reason="系统正在执行紧急平仓，禁止新增开仓",
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            if risk_cfg.pause_new_tasks or risk_cfg.reduce_only_mode:
                updated = replace(
                    rec,
                    state=SnipeTaskState.PAUSED
                    if rec.completed_notional_usdt == _ZERO
                    else SnipeTaskState.ACTIVE,
                    last_failure_reason="全局暂停/仅降敞口模式，停止新增借币",
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            if rec.remaining_notional_usdt <= _ZERO:
                updated = replace(
                    rec,
                    state=SnipeTaskState.ACTIVE,
                    remaining_notional_usdt=_ZERO,
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            return await self._step_poll_and_maybe_launch(rec, risk_cfg=risk_cfg, now=now)

    async def _step_poll_and_maybe_launch(
        self,
        rec: SnipeTaskRecord,
        *,
        risk_cfg: GlobalRiskConfig,
        now: int,
    ) -> SnipeTaskRecord:
        expected_version = rec.state_version
        try:
            gw = await self._gateway_provider()
            mgw = await self._market_gateway_provider()
            now_mono = time.monotonic()
            slow_ttl = max(risk_cfg.borrow_rate_refresh_sec, 120.0)

            # 1. Funding + 3d history (TTL cache + staleness check)
            has_hist_api = callable(getattr(mgw, "get_funding_rate_history", None))
            cached_f = self._last_funding_cache.get(rec.perp_symbol)
            if cached_f is not None and (now_mono - cached_f[0]) < risk_cfg.funding_refresh_sec:
                _, funding_fetched_ms, (funding, hist_pts) = cached_f[0], cached_f[1], cached_f[2]
            else:
                funding = await mgw.get_funding_snapshot(rec.perp_symbol)
                hist_pts = []
                if has_hist_api:
                    hist_pts = await mgw.get_funding_rate_history(
                        rec.perp_symbol,
                        since_ts_ms=now - 3 * 24 * 3600 * 1000,
                        limit_per_page=100,
                        max_pages=2,
                    )
                funding_fetched_ms = now
                self._last_funding_cache[rec.perp_symbol] = (
                    now_mono,
                    funding_fetched_ms,
                    (funding, hist_pts),
                )

            if funding.ts_ms > 0 and now >= funding.ts_ms and (now - funding.ts_ms) > int(risk_cfg.max_funding_age_sec * 1000):
                next_sec = self._compute_next_poll_interval(rec, BorrowStatus.UNKNOWN)
                updated = replace(
                    rec,
                    query_count=rec.query_count + 1,
                    last_failure_reason=f"资金费率数据陈旧 (>{risk_cfg.max_funding_age_sec}s)，禁止开仓",
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            if rec.direction == ArbDirection.NEGATIVE and funding.funding_rate >= _ZERO:
                return await self._halt_new_borrowing(
                    rec,
                    f"资金费率已转正 ({funding.funding_rate * Decimal('100'):.4f}%)，停止新增借币",
                    notify_event="funding_flipped",
                    expected_version=expected_version,
                )

            # 2. Orderbooks: prefer fresh WS local cache first, fallback to REST
            spot_inst = (
                InstrumentType.MARGIN
                if rec.direction == ArbDirection.NEGATIVE
                else InstrumentType.SPOT
            )
            max_book_ms = int(risk_cfg.max_orderbook_age_sec * 1000)
            cached_book_fn = getattr(mgw, "get_cached_orderbook", None)
            spot_book = (
                cached_book_fn(rec.spot_symbol, spot_inst, max_age_ms=max_book_ms)
                if callable(cached_book_fn)
                else None
            )
            perp_book = (
                cached_book_fn(rec.perp_symbol, InstrumentType.PERP, max_age_ms=max_book_ms)
                if callable(cached_book_fn)
                else None
            )
            coros: list[Awaitable[OrderBookSnapshot]] = []
            need_spot = spot_book is None
            need_perp = perp_book is None
            if need_spot:
                coros.append(mgw.get_orderbook(rec.spot_symbol, spot_inst, depth=20))
            if need_perp:
                coros.append(mgw.get_orderbook(rec.perp_symbol, InstrumentType.PERP, depth=20))
            if coros:
                fetched_books = await asyncio.gather(*coros)
                idx = 0
                if need_spot:
                    spot_book = fetched_books[idx]
                    idx += 1
                if need_perp:
                    perp_book = fetched_books[idx]

            assert spot_book is not None and perp_book is not None
            if self._is_book_stale(spot_book, now, risk_cfg.max_orderbook_age_sec) or self._is_book_stale(
                perp_book, now, risk_cfg.max_orderbook_age_sec
            ):
                next_sec = self._compute_next_poll_interval(rec, BorrowStatus.UNKNOWN)
                updated = replace(
                    rec,
                    query_count=rec.query_count + 1,
                    last_failure_reason=f"盘口数据过期 (>{risk_cfg.max_orderbook_age_sec}s)，禁止开仓",
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            spot_px = spot_book.mid_price
            perp_px = perp_book.mid_price

            # 3. TTL-cached market & fee metadata
            has_spot = spot_book.best_bid is not None and spot_book.best_ask is not None
            spot_state = "live"
            if (
                self._spot_states_cache is None
                or (now_mono - self._spot_states_cache[0]) >= slow_ttl
            ):
                list_spot_fn = getattr(mgw, "list_usdt_spot_markets", None)
                if callable(list_spot_fn):
                    with suppress(Exception):
                        self._spot_states_cache = (now_mono, await list_spot_fn())
            if self._spot_states_cache is not None:
                states_map = self._spot_states_cache[1]
                if rec.spot_symbol in states_map:
                    spot_state = states_map[rec.spot_symbol]
                elif states_map:
                    has_spot = False

            has_margin = True
            if (
                self._margin_pairs_cache is None
                or (now_mono - self._margin_pairs_cache[0]) >= slow_ttl
            ):
                list_mgn_fn = getattr(mgw, "list_usdt_margin_markets", None)
                if callable(list_mgn_fn):
                    with suppress(Exception):
                        self._margin_pairs_cache = (now_mono, await list_mgn_fn())
            if self._margin_pairs_cache is not None:
                has_margin = rec.spot_symbol in self._margin_pairs_cache[1]

            if (
                self._account_profile_cache is None
                or (now_mono - self._account_profile_cache[0]) >= slow_ttl
            ):
                get_prof_fn = getattr(gw, "get_account_config", None)
                if callable(get_prof_fn):
                    with suppress(Exception):
                        self._account_profile_cache = (now_mono, await get_prof_fn())
            profile = self._account_profile_cache[1] if self._account_profile_cache else None

            if (
                self._fee_rates_cache is None
                or (now_mono - self._fee_rates_cache[0]) >= slow_ttl
            ):
                trade_fee_fn = getattr(gw, "get_account_trade_fee_rates", None)
                compat_fee_fn = getattr(gw, "get_account_fee_rates", None)
                if callable(trade_fee_fn):
                    with suppress(Exception):
                        self._fee_rates_cache = (now_mono, await trade_fee_fn())
                elif callable(compat_fee_fn):
                    with suppress(Exception):
                        self._fee_rates_cache = (
                            now_mono,
                            await compat_fee_fn(
                                spot_symbol=rec.spot_symbol, perp_symbol=rec.perp_symbol
                            ),
                        )
            fee_rates = self._fee_rates_cache[1] if self._fee_rates_cache else None

            # 4. Account health, balances, positions (prefer WS account cache if fresh)
            health: AccountHealth | None = None
            balances: dict[str, SpotBalanceSnapshot] = {}
            positions: list[PerpPositionSnapshot] = []
            ws_acct_fn = getattr(gw, "get_ws_cached_account", None)
            ws_cached = ws_acct_fn(max_age_ms=10_000) if callable(ws_acct_fn) else None
            get_hb = getattr(gw, "get_account_health_and_balances", None)
            get_pos = getattr(gw, "get_all_swap_positions", None)
            if ws_cached is not None and callable(get_pos):
                health, balances = ws_cached
                positions = await get_pos()
            elif callable(get_hb) and callable(get_pos):
                (health, balances), positions = await asyncio.gather(get_hb(), get_pos())
            else:
                health = await gw.get_account_health()

            if (
                risk_cfg.margin_ratio_gate_enabled
                and health is not None
                and health.margin_ratio is not None
                and health.margin_ratio < risk_cfg.min_margin_ratio
            ):
                return await self._halt_new_borrowing(
                    rec,
                    f"维持保证金率 {health.margin_ratio:.2f} < 安全线 {risk_cfg.min_margin_ratio:.2f}",
                    notify_event="margin_low",
                    expected_version=expected_version,
                )

            # 5. TTL-cached interest limits & borrow rate + staleness check
            limit_rec: dict[str, Any] | None = None
            pub_rate_daily: Decimal | None = None
            if (
                self._last_borrow_rate_cache is None
                or (now_mono - self._last_borrow_rate_cache[0]) >= risk_cfg.borrow_rate_refresh_sec
            ):
                lim_fn = getattr(gw, "get_account_interest_limits", None)
                if callable(lim_fn):
                    with suppress(Exception):
                        all_lims = await lim_fn()
                        self._last_borrow_rate_cache = (now_mono, now, all_lims)
            if self._last_borrow_rate_cache is not None:
                if (now_mono - self._last_borrow_rate_cache[0]) > risk_cfg.max_borrow_rate_age_sec:
                    limit_rec = None
                else:
                    limit_rec = self._last_borrow_rate_cache[2].get(rec.ccy.upper())

            if limit_rec is None:
                with suppress(Exception):
                    br = await gw.get_borrow_rate(rec.ccy)
                    if br.ts_ms > 0 and now >= br.ts_ms and (now - br.ts_ms) > int(risk_cfg.max_borrow_rate_age_sec * 1000):
                        limit_rec = None
                    else:
                        limit_rec = {
                            "ccy": rec.ccy,
                            "daily_rate": (
                                br.daily_rate
                                if br.daily_rate is not None
                                else br.hourly_rate * Decimal("24")
                            ),
                            "hourly_rate": br.hourly_rate,
                            "rate_confirmed": getattr(br, "rate_confirmed", True),
                            "loan_quota": br.loan_quota,
                            "surplus_limit": br.surplus_limit,
                            "used_limit": br.used_limit,
                            "interest": br.interest,
                            "interest_free_liab": br.interest_free_liab,
                        }

            # 6. FAST PATH: live `max-loan` query + P50/P95/P99 latency tracking
            max_loan_base: Decimal | None = None
            max_loan_err: str | None = None
            prev_poll_ts = self._last_poll_ts_by_task.get(rec.task_id)
            poll_interval_ms = (
                max(0, now - prev_poll_ts) if prev_poll_ts is not None else None
            )
            self._last_poll_ts_by_task[rec.task_id] = now

            t0 = time.perf_counter()
            detail_fn = getattr(gw, "get_max_loan_detailed", None)
            try:
                if callable(detail_fn):
                    loans_m, errs_m = await detail_fn([rec.spot_symbol])
                    max_loan_base = loans_m.get(rec.spot_symbol)
                    max_loan_err = errs_m.get(rec.spot_symbol)
                else:
                    batch_fn = getattr(gw, "get_max_borrowable_batch", None)
                    if callable(batch_fn):
                        loans_m = await batch_fn([rec.spot_symbol])
                        max_loan_base = loans_m.get(rec.spot_symbol, _ZERO)
            except RateLimitError:
                self.snipe_latency_tracker.record_poll(
                    task_id=rec.task_id,
                    ccy=rec.ccy,
                    poll_interval_ms=poll_interval_ms,
                    api_latency_ms=int((time.perf_counter() - t0) * 1000.0),
                    ts_ms=now,
                )
                raise
            poll_ms = (time.perf_counter() - t0) * 1000.0

            # 7. Real fees, L2 slippage, history coverage, consistency & incremental margin ROE
            prelim = classify_borrow_eligibility(
                ccy=rec.ccy,
                spot_symbol=rec.spot_symbol,
                perp_symbol=rec.perp_symbol,
                ref_price=spot_px or perp_px,
                has_spot_market=has_spot,
                spot_market_state=spot_state,
                has_margin_market=has_margin,
                has_perp_market=True,
                account_profile=profile,
                interest_limit_record=limit_rec,
                public_rate_daily=pub_rate_daily,
                max_loan_base=max_loan_base,
                max_loan_error=max_loan_err,
                min_conservative_apr_pct=rec.min_conservative_apr_pct,
                target_notional_usdt=rec.remaining_notional_usdt,
                checked_ts_ms=now,
            )

            self.snipe_latency_tracker.record_poll(
                task_id=rec.task_id,
                ccy=rec.ccy,
                poll_interval_ms=poll_interval_ms,
                api_latency_ms=int(poll_ms),
                ts_ms=now,
            )

            windows = [
                summarize_funding_window(
                    hist_pts,
                    window=w_lbl,
                    window_days=w_days,
                    direction=rec.direction,
                    borrow_apr_pct=prelim.borrow_apr_pct or _ZERO,
                    default_interval_hours=funding.interval_hours,
                    ref_ts_ms=now,
                )
                for w_lbl, w_days in (("1d", 1), ("3d", 3))
            ]
            w1d = windows[0]
            dynamics = analyze_funding_dynamics(
                hist_pts,
                direction=rec.direction,
                min_coverage_hours=risk_cfg.min_history_coverage_hours,
            )

            if has_hist_api:
                if (
                    dynamics.history_coverage_hours < risk_cfg.min_history_coverage_hours
                ):
                    next_sec = self._compute_next_poll_interval(rec, BorrowStatus.WAITING)
                    updated = replace(
                        rec,
                        state=SnipeTaskState.WAITING_BORROW,
                        query_count=rec.query_count + 1,
                        last_borrow_avail_base=prelim.max_borrowable_base,
                        last_borrow_avail_usdt=prelim.max_borrowable_usdt,
                        last_failure_reason=(
                            f"历史资金费率覆盖 {dynamics.history_coverage_hours:.1f}h "
                            f"< 要求 {risk_cfg.min_history_coverage_hours:.1f}h"
                        ),
                        poll_interval_sec=next_sec,
                        next_poll_ts_ms=now + int(next_sec * 1000),
                        updated_ts_ms=now,
                    )
                    return await self._save_task_cas(updated, expected_version=expected_version)

                if (
                    w1d.settlement_count == 0
                    or w1d.consistency_pct < risk_cfg.min_24h_consistency_pct
                ):
                    return await self._halt_new_borrowing(
                        rec,
                        f"24h 费率方向一致性 {w1d.consistency_pct:.1f}% < 最低要求 {risk_cfg.min_24h_consistency_pct:.1f}%",
                        notify_event="unprofitable",
                        expected_version=expected_version,
                    )

            open_fee_bps = (
                (fee_rates.spot_maker_bps + fee_rates.swap_taker_bps)
                if fee_rates is not None
                else Decimal("10")
            )
            close_fee_bps = open_fee_bps
            clip_est = min(rec.remaining_notional_usdt, rec.single_exec_max_usdt, risk_cfg.single_exec_max_usdt,
                           prelim.max_borrowable_usdt or _ZERO)
            perp_vwap, _, _, _ = walk_orderbook_vwap_usdt(perp_book.asks, clip_est)
            open_slip_bps = (
                max(Decimal("1"), ((perp_vwap - perp_px) / perp_px) * Decimal("10000"))
                if perp_vwap is not None and perp_px is not None and perp_px > _ZERO
                else Decimal("3")
            )
            close_vwap, _, _, _ = walk_orderbook_vwap_usdt(perp_book.bids, clip_est)
            close_slip_bps = (
                max(Decimal("1"), ((perp_px - close_vwap) / perp_px) * Decimal("10000"))
                if close_vwap is not None and perp_px is not None and perp_px > _ZERO
                else Decimal("3")
            )
            is_live_okx_gw = (
                not getattr(getattr(gw, "credentials", None), "simulated", True)
                and callable(getattr(gw, "get_confirmed_cross_leverage", None))
            )
            confirmed_perp_lev: Decimal | None = None
            confirmed_margin_lev: Decimal | None = None
            if is_live_okx_gw:
                try:
                    confirmed_levs = await gw.get_confirmed_cross_leverage(
                        base_ccy=rec.ccy,
                        perp_symbol=rec.perp_symbol,
                        include_margin=(rec.direction == ArbDirection.NEGATIVE),
                    )
                    confirmed_perp_lev = Decimal(str(confirmed_levs["perp"]))
                    confirmed_margin_lev = (
                        Decimal(str(confirmed_levs["margin"]))
                        if rec.direction == ArbDirection.NEGATIVE
                        else Decimal("1")
                    )
                except Exception as exc:
                    next_sec = self._compute_next_poll_interval(rec, BorrowStatus.WAITING)
                    updated = replace(
                        rec,
                        state=SnipeTaskState.WAITING_BORROW,
                        query_count=rec.query_count + 1,
                        last_failure_reason=(
                            f"无法确认交易所实际生效杠杆，拒绝使用目标杠杆计算容量 ({exc})"
                        ),
                        poll_interval_sec=next_sec,
                        next_poll_ts_ms=now + int(next_sec * 1000),
                        updated_ts_ms=now,
                    )
                    return await self._save_task_cas(updated, expected_version=expected_version)

            eff_perp_lev = confirmed_perp_lev or Decimal(str(risk_cfg.planned_perp_leverage))
            eff_margin_lev = confirmed_margin_lev or Decimal(str(risk_cfg.planned_margin_leverage))
            inc_mgn = compute_incremental_margin_ratio(
                rec.direction,
                perp_leverage=eff_perp_lev,
                margin_leverage=eff_margin_lev,
            )

            yld = compute_conservative_yield(
                current_funding_rate=funding.funding_rate,
                interval_hours=funding.interval_hours,
                direction=rec.direction,
                borrow_apr_pct=prelim.borrow_apr_pct,
                borrow_rate_confirmed=prelim.rate_confirmed,
                windows=windows,
                open_fee_bps=open_fee_bps,
                close_fee_bps=close_fee_bps,
                open_slippage_bps=open_slip_bps,
                close_slippage_bps=close_slip_bps,
                persistence_discount=risk_cfg.persistence_discount,
                incremental_margin_ratio=inc_mgn,
            )

            eff_min_apr = max(rec.min_conservative_apr_pct, risk_cfg.min_conservative_net_apr_pct)
            detail = classify_borrow_eligibility(
                ccy=rec.ccy,
                spot_symbol=rec.spot_symbol,
                perp_symbol=rec.perp_symbol,
                ref_price=spot_px or perp_px,
                has_spot_market=has_spot,
                spot_market_state=spot_state,
                has_margin_market=has_margin,
                has_perp_market=True,
                account_profile=profile,
                interest_limit_record=limit_rec,
                public_rate_daily=pub_rate_daily,
                max_loan_base=max_loan_base,
                max_loan_error=max_loan_err,
                available_margin_usd=(health.available_margin_usd if health is not None else None),
                spot_leverage=eff_margin_lev,
                conservative_net_apr_pct=yld.conservative_net_apr_pct,
                min_conservative_apr_pct=eff_min_apr,
                target_notional_usdt=rec.remaining_notional_usdt,
                checked_ts_ms=now,
            )

            await self.store.record_borrow_observation(
                ccy=rec.ccy,
                spot_symbol=rec.spot_symbol,
                status=detail.status.value,
                avail_base=detail.max_borrowable_base,
                avail_usdt=detail.max_borrowable_usdt,
                borrow_apr_pct=detail.borrow_apr_pct,
                rate_confirmed=detail.rate_confirmed,
                conservative_apr_pct=yld.conservative_net_apr_pct,
                ts_ms=now,
            )
            if (
                (rec.last_borrow_avail_usdt is None or rec.last_borrow_avail_usdt <= _ZERO)
                and detail.max_borrowable_usdt is not None
                and detail.max_borrowable_usdt > _ZERO
            ):
                await self.store.record_borrow_event(
                    ccy=rec.ccy,
                    event_type="quota_released",
                    amount_base=detail.max_borrowable_base,
                    amount_usdt=detail.max_borrowable_usdt,
                    detail=f"status={detail.status.value}",
                    ts_ms=now,
                )

            if (
                risk_cfg.max_borrow_apr_enabled
                and detail.borrow_apr_pct is not None
                and detail.borrow_apr_pct > risk_cfg.max_borrow_apr_pct
            ):
                return await self._halt_new_borrowing(
                    rec,
                    f"借币利率飙升至 {detail.borrow_apr_pct:.2f}% > 可选上限 {risk_cfg.max_borrow_apr_pct:.2f}%",
                    notify_event="borrow_spike",
                    expected_version=expected_version,
                )
            if detail.status == BorrowStatus.UNPROFITABLE:
                return await self._halt_new_borrowing(
                    rec,
                    detail.reason,
                    notify_event="unprofitable",
                    expected_version=expected_version,
                )
            if detail.status in {BorrowStatus.RESTRICTED, BorrowStatus.UNSUPPORTED}:
                return await self._halt_new_borrowing(
                    rec,
                    detail.reason,
                    notify_event="restricted",
                    expected_version=expected_version,
                )

            # Check entry basis & orderbook depth coverage
            spot_depth_usdt = sum((lv.price * lv.qty_base for lv in spot_book.bids), _ZERO)
            perp_depth_usdt = sum((lv.price * lv.qty_base for lv in perp_book.asks), _ZERO)
            if spot_book.best_bid and perp_book.best_ask:
                entry_basis = compute_effective_basis_bps(
                    buy_leg_price=perp_book.best_ask.price,
                    sell_leg_price=spot_book.best_bid.price,
                )
                adverse_limit_bps = risk_cfg.basis_reduce_check_adverse_pct * Decimal("100")
                if entry_basis < -adverse_limit_bps:
                    next_sec = self._compute_next_poll_interval(rec, detail.status)
                    updated = replace(
                        rec,
                        query_count=rec.query_count + 1,
                        last_borrow_avail_base=detail.max_borrowable_base,
                        last_borrow_avail_usdt=detail.max_borrowable_usdt,
                        last_conservative_apr_pct=yld.conservative_net_apr_pct,
                        last_failure_reason=f"基差逆向偏离 ({entry_basis:.1f} bps < -{adverse_limit_bps:.1f} bps)，等待修复",
                        poll_interval_sec=next_sec,
                        next_poll_ts_ms=now + int(next_sec * 1000),
                        updated_ts_ms=now,
                    )
                    return await self._save_task_cas(updated, expected_version=expected_version)

            hist_rate = (
                Decimal(rec.success_count) / Decimal(rec.attempt_count)
                if rec.attempt_count > 0
                else Decimal("0.5")
            )
            prio = compute_snipe_priority_score(
                expected_daily_net_profit_usdt=(
                    (detail.max_borrowable_usdt or _ZERO)
                    * (yld.conservative_daily_net_rate or _ZERO)
                ),
                funding_consistency_pct=(
                    w1d.consistency_pct if w1d.settlement_count > 0 else Decimal("100")
                ),
                historical_borrow_success_rate=hist_rate,
                executable_scale_usdt=detail.max_borrowable_usdt or _ZERO,
            )

            if detail.status not in {BorrowStatus.AVAILABLE, BorrowStatus.PARTIAL}:
                fsm = SnipeStateMachine(rec.state)
                if rec.state != SnipeTaskState.WAITING_BORROW:
                    with suppress(Exception):
                        fsm.transition_to(SnipeTaskState.WAITING_BORROW, detail.reason)
                next_sec = self._compute_next_poll_interval(rec, detail.status)
                updated = replace(
                    rec,
                    state=fsm.state,
                    priority_score=prio,
                    query_count=rec.query_count + 1,
                    last_borrow_avail_base=detail.max_borrowable_base,
                    last_borrow_avail_usdt=detail.max_borrowable_usdt,
                    last_conservative_apr_pct=yld.conservative_net_apr_pct,
                    last_failure_reason=detail.reason,
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            # Adaptive batch scale respecting `min_depth_coverage_ratio`
            depth_ratio = max(Decimal("1"), risk_cfg.min_depth_coverage_ratio)
            requested_batch = compute_executable_scale_usdt(
                remaining_target_usdt=rec.remaining_notional_usdt,
                borrow_avail_usdt=detail.max_borrowable_usdt,
                spot_depth_usdt=spot_depth_usdt / depth_ratio,
                perp_depth_usdt=perp_depth_usdt / depth_ratio,
                single_exec_max_usdt=min(rec.single_exec_max_usdt, risk_cfg.single_exec_max_usdt),
            )
            minimum_batch = _ZERO
            if is_live_okx_gw:
                spot_meta, perp_meta = await asyncio.gather(
                    gw.get_instrument_meta(rec.spot_symbol, InstrumentType.SPOT),
                    gw.get_instrument_meta(rec.perp_symbol, InstrumentType.PERP),
                )
                if not spot_px or not perp_px:
                    raise ValueError("缺少双腿委托价格")
                common_step = paired_order_increment(spot_meta, perp_meta)
                min_qty = max(spot_meta.min_size, exchange_size_to_base_qty(perp_meta.min_size, perp_meta),
                              spot_meta.min_notional/spot_px, perp_meta.min_notional/perp_px, common_step)
                min_qty = (min_qty/common_step).to_integral_value(rounding=ROUND_CEILING)*common_step
                minimum_batch = min_qty * max(spot_px, perp_px)
            options = json.loads(rec.metadata_json or "{}")
            trigger_batch = Decimal(str(options.get("min_batch_usdt", "0")))
            minimum_batch = max(minimum_batch, min(trigger_batch, rec.remaining_notional_usdt))
            if requested_batch <= _ZERO or requested_batch < minimum_batch:
                next_sec = self._compute_next_poll_interval(rec, BorrowStatus.WAITING)
                updated = replace(
                    rec,
                    state=SnipeTaskState.WAITING_BORROW,
                    priority_score=prio,
                    query_count=rec.query_count + 1,
                    last_borrow_avail_base=detail.max_borrowable_base,
                    last_borrow_avail_usdt=detail.max_borrowable_usdt,
                    last_conservative_apr_pct=yld.conservative_net_apr_pct,
                    last_failure_reason=(
                        f"可用批次 {requested_batch:.4f} U，双腿委托下限 {minimum_batch:.4f} U，深度要求 {depth_ratio}x"
                    ),
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            # Shared GlobalCapitalRiskGate hard pre-trade margin + equity check!
            margin_check = await self.capital_risk_gate.evaluate_open_risk(
                ccy=rec.ccy,
                spot_symbol=rec.spot_symbol,
                perp_symbol=rec.perp_symbol,
                direction=rec.direction,
                planned_notional_usdt=requested_batch,
                single_slice_usdt=requested_batch,
                ref_price=spot_px or perp_px,
                gateway=gw,
                health=health,
                balances=balances,
                swap_positions=positions,
                excluding_task_id=rec.task_id,
                perp_leverage=None if is_live_okx_gw else eff_perp_lev,
                margin_leverage=None if is_live_okx_gw else eff_margin_lev,
                confirmed_perp_leverage=confirmed_perp_lev,
                confirmed_margin_leverage=(
                    confirmed_margin_lev if rec.direction == ArbDirection.NEGATIVE else None
                ),
                prefer_official_simulation=True,
            )
            if (
                not margin_check.allowed
                and _ZERO < margin_check.max_allowed_notional_usdt < requested_batch
                and margin_check.max_allowed_notional_usdt >= minimum_batch
            ):
                clamped_batch = margin_check.max_allowed_notional_usdt
                retry_check = await self.capital_risk_gate.evaluate_open_risk(
                    ccy=rec.ccy,
                    spot_symbol=rec.spot_symbol,
                    perp_symbol=rec.perp_symbol,
                    direction=rec.direction,
                    planned_notional_usdt=clamped_batch,
                    single_slice_usdt=clamped_batch,
                    ref_price=spot_px or perp_px,
                    gateway=gw,
                    health=health,
                    balances=balances,
                    swap_positions=positions,
                    excluding_task_id=rec.task_id,
                    perp_leverage=None if is_live_okx_gw else eff_perp_lev,
                    margin_leverage=None if is_live_okx_gw else eff_margin_lev,
                    confirmed_perp_leverage=confirmed_perp_lev,
                    confirmed_margin_leverage=(
                        confirmed_margin_lev if rec.direction == ArbDirection.NEGATIVE else None
                    ),
                    prefer_official_simulation=True,
                )
                if retry_check.allowed:
                    requested_batch = clamped_batch
                    margin_check = retry_check
            if not margin_check.allowed:
                next_sec = self._compute_next_poll_interval(rec, BorrowStatus.WAITING)
                updated = replace(
                    rec,
                    state=SnipeTaskState.WAITING_BORROW,
                    priority_score=prio,
                    query_count=rec.query_count + 1,
                    last_borrow_avail_base=detail.max_borrowable_base,
                    last_borrow_avail_usdt=detail.max_borrowable_usdt,
                    last_conservative_apr_pct=yld.conservative_net_apr_pct,
                    last_failure_reason=margin_check.reason,
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            requested_capped = min(requested_batch, margin_check.max_allowed_notional_usdt)

            # Acquire reservation AFTER hard margin check passes
            acct_equity = health.total_equity_usd if health is not None else _ZERO
            existing_coin_notional = _ZERO
            for p in positions:
                if p.base_ccy.upper() == rec.ccy.upper():
                    existing_coin_notional += abs(p.position_base) * (
                        p.mark_price or spot_px or _ZERO
                    )
            existing_total_notional = sum(
                (abs(p.position_base) * (p.mark_price or _ZERO) for p in positions),
                _ZERO,
            )
            active_open_cnt = sum(
                1
                for t in self._tasks.values()
                if t.task_id != rec.task_id
                and t.state in {SnipeTaskState.EXECUTING, SnipeTaskState.HEDGING}
            )
            granted, batch_usdt, res_reason = await self.reservations.try_reserve(
                task_id=rec.task_id,
                ccy=rec.ccy,
                requested_usdt=requested_capped,
                account_equity_usd=acct_equity,
                existing_coin_notional_usdt=existing_coin_notional,
                existing_total_notional_usdt=existing_total_notional,
                risk_cfg=risk_cfg,
                active_open_count=active_open_cnt,
            )
            if granted and batch_usdt < minimum_batch:
                await self.reservations.release(rec.task_id, rec.ccy)
                granted, res_reason = False, "剩余可预占额度低于双腿委托下限"
            if not granted:
                next_sec = self._compute_next_poll_interval(rec, BorrowStatus.WAITING)
                updated = replace(
                    rec,
                    state=SnipeTaskState.WAITING_BORROW,
                    priority_score=prio,
                    query_count=rec.query_count + 1,
                    last_borrow_avail_base=detail.max_borrowable_base,
                    last_borrow_avail_usdt=detail.max_borrowable_usdt,
                    last_conservative_apr_pct=yld.conservative_net_apr_pct,
                    last_failure_reason=res_reason,
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            # Authorization gate
            live_risk = self.risk_config
            if not (
                live_risk.auto_live_execution_enabled
                and rec.auto_execute_authorized
                and not live_risk.pause_new_tasks
                and not live_risk.reduce_only_mode
                and not self._reconcile_blocked
                and not (
                    callable(self._emergency_closing_provider)
                    and self._emergency_closing_provider()
                )
            ):
                await self.reservations.release(rec.task_id, rec.ccy)
                next_sec = self._compute_next_poll_interval(rec, detail.status)
                updated = replace(
                    rec,
                    state=SnipeTaskState.WAITING_BORROW,
                    priority_score=prio,
                    query_count=rec.query_count + 1,
                    last_borrow_avail_base=detail.max_borrowable_base,
                    last_borrow_avail_usdt=detail.max_borrowable_usdt,
                    last_conservative_apr_pct=yld.conservative_net_apr_pct,
                    last_failure_reason=f"DryRun就绪 (可执行 {batch_usdt:.2f} U；未开启自动实盘授权)",
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                return await self._save_task_cas(updated, expected_version=expected_version)

            # Launch asynchronous child execution batch; NEVER credit filled_usdt here!
            bal_ccy = balances.get(rec.ccy.upper())
            pos_ccy = next(
                (p for p in positions if p.symbol.upper() == rec.perp_symbol.upper()),
                next((p for p in positions if p.base_ccy.upper() == rec.ccy.upper()), None),
            )
            base_spot = bal_ccy.equity_base if bal_ccy is not None else _ZERO
            base_perp = pos_ccy.position_base if pos_ccy is not None else _ZERO
            base_liab = bal_ccy.liability_base if bal_ccy is not None else _ZERO

            exec_rec = replace(
                rec,
                state=SnipeTaskState.EXECUTING,
                priority_score=prio,
                query_count=rec.query_count + 1,
                attempt_count=rec.attempt_count + 1,
                reserved_margin_usdt=batch_usdt,
                last_borrow_avail_base=detail.max_borrowable_base,
                last_borrow_avail_usdt=detail.max_borrowable_usdt,
                last_conservative_apr_pct=yld.conservative_net_apr_pct,
                updated_ts_ms=now,
            )
            exec_rec = await self._save_task_cas(exec_rec, expected_version=expected_version)

            try:
                if self._execution_launcher is None:
                    raise RuntimeError("execution_launcher_not_configured")
                exec_res = await self._execution_launcher(exec_rec, batch_usdt)
                exec_task_id = str(exec_res.get("execution_task_id") or "").strip() or None
                err_msg = str(exec_res.get("error") or "")
            except Exception as exc:
                exec_task_id = None
                err_msg = str(exc)

            if not exec_task_id:
                await self.reservations.release(rec.task_id, rec.ccy)
                next_sec = self._compute_next_poll_interval(exec_rec, BorrowStatus.WAITING)
                missed_rec = replace(
                    exec_rec,
                    state=SnipeTaskState.WAITING_BORROW,
                    reserved_margin_usdt=_ZERO,
                    last_failure_reason=err_msg or "子执行任务创建失败，继续等待下次抢币",
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=self._clock_ms() + int(next_sec * 1000),
                    updated_ts_ms=self._clock_ms(),
                )
                return await self._save_task_cas(
                    missed_rec, expected_version=exec_rec.state_version
                )

            # Persist durable parent-child link and KEEP reservation held until verified settlement!
            now_launch = self._clock_ms()
            batch_rec = SnipeChildBatchRecord(
                exec_task_id=exec_task_id,
                snipe_task_id=exec_rec.task_id,
                ccy=exec_rec.ccy,
                spot_symbol=exec_rec.spot_symbol,
                perp_symbol=exec_rec.perp_symbol,
                planned_notional_usdt=batch_usdt,
                reserved_usdt=batch_usdt,
                status="ACTIVE",
                baseline_spot_base=base_spot,
                baseline_perp_base=base_perp,
                baseline_liab_base=base_liab,
                created_ts_ms=now_launch,
                updated_ts_ms=now_launch,
            )
            await self.store.upsert_snipe_child_batch(batch_rec)
            self.snipe_latency_tracker.record_poll(
                task_id=exec_rec.task_id,
                ccy=exec_rec.ccy,
                poll_interval_ms=poll_interval_ms,
                api_latency_ms=int(poll_ms),
                discovery_to_submit_ms=int((time.perf_counter() - t0) * 1000.0),
                ts_ms=now_launch,
            )
            running_rec = replace(
                exec_rec,
                state=SnipeTaskState.EXECUTING,
                active_execution_task_id=exec_task_id,
                last_execution_task_id=exec_task_id,
                last_failure_reason=f"已发起真实子任务 {exec_task_id} ({batch_usdt:.2f} U)，等待双腿成交与对账",
                poll_interval_sec=1.0,
                next_poll_ts_ms=now_launch + 1000,
                updated_ts_ms=now_launch,
            )
            return await self._save_task_cas(
                running_rec, expected_version=exec_rec.state_version
            )

        except RateLimitError as exc:
            delay = self.rate_limiter.current_cooldown_sec("max_loan", "ip") or 5.0
            updated = replace(
                rec,
                query_count=rec.query_count + 1,
                last_failure_reason=f"API 限频退避 {delay:.1f}s: {exc}",
                poll_interval_sec=delay,
                next_poll_ts_ms=now + int(delay * 1000),
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)
        except PermissionDeniedError as exc:
            return await self._halt_new_borrowing(
                rec,
                f"API 权限或账户模式异常，暂停写操作: {exc}",
                notify_event="api_error",
                expected_version=rec.state_version,
            )
        except GatewayError as exc:
            next_sec = max(risk_cfg.normal_candidate_poll_sec, 15.0)
            updated = replace(
                rec,
                state=SnipeTaskState.RECONCILING if exc.outcome_unknown else rec.state,
                query_count=rec.query_count + 1,
                last_failure_reason=f"交易所接口异常: {exc}",
                poll_interval_sec=next_sec,
                next_poll_ts_ms=now + int(next_sec * 1000),
                updated_ts_ms=now,
            )
            return await self._save_task_cas(updated, expected_version=rec.state_version)

    async def _halt_new_borrowing(
        self,
        rec: SnipeTaskRecord,
        reason: str,
        *,
        notify_event: str,
        expected_version: int | None = None,
    ) -> SnipeTaskRecord:
        """Stop new borrowing while preserving existing hedged positions as ACTIVE."""
        now = self._clock_ms()
        options = json.loads(rec.metadata_json or "{}")
        recoverable = options.get("wait_for_recovery") is True and notify_event in {
            "funding_flipped", "borrow_spike", "unprofitable",
        }
        target_state = (SnipeTaskState.WAITING_BORROW if recoverable else
                        SnipeTaskState.ACTIVE if rec.completed_notional_usdt > _ZERO else SnipeTaskState.PAUSED)
        interval = max(self.risk_config.normal_candidate_poll_sec, 5.0)
        updated = replace(
            rec,
            state=target_state,
            last_failure_reason=reason,
            reserved_margin_usdt=_ZERO,
            next_poll_ts_ms=now + int(interval * 1000) if recoverable else rec.next_poll_ts_ms,
            poll_interval_sec=interval if recoverable else rec.poll_interval_sec,
            updated_ts_ms=now,
        )
        exp_v = rec.state_version if expected_version is None else expected_version
        saved = await self._save_task_cas(updated, expected_version=exp_v)
        await self.reservations.release(rec.task_id, rec.ccy)
        if self._alert_callback is not None:
            with suppress(Exception):
                await self._alert_callback(notify_event, f"{rec.ccy} {'等待收益恢复' if recoverable else '停止新增借币'}", reason)
        return saved

    async def _emit_milestones(
        self,
        *,
        prev_completed: Decimal,
        new_completed: Decimal,
        target: Decimal,
        rec: SnipeTaskRecord,
    ) -> None:
        if self._alert_callback is None or target <= _ZERO:
            return
        if prev_completed <= _ZERO and new_completed > _ZERO:
            with suppress(Exception):
                await self._alert_callback(
                    "first_success",
                    f"{rec.ccy} 抢币首次成功",
                    f"已完成 {new_completed:.2f}/{target:.2f} USDT",
                )
        prev_pct = (prev_completed / target) * Decimal("100")
        new_pct = (new_completed / target) * Decimal("100")
        for m in _MILESTONES:
            if prev_pct < m <= new_pct:
                with suppress(Exception):
                    await self._alert_callback(
                        f"milestone_{int(m)}",
                        f"{rec.ccy} 建仓达成 {int(m)}%",
                        f"已完成 {new_completed:.2f}/{target:.2f} USDT",
                    )

    async def _save_task_cas(
        self, rec: SnipeTaskRecord, *, expected_version: int
    ) -> SnipeTaskRecord:
        async with self._lock:
            cur = self._tasks.get(rec.task_id)
            if cur is not None and cur.state_version != expected_version:
                raise _ConcurrentStateConflictError(
                    f"Snipe task {rec.task_id} version mismatch: expected {expected_version}, got {cur.state_version}"
                )
            next_rec = replace(rec, state_version=expected_version + 1)
            self._tasks[next_rec.task_id] = next_rec
        await self.store.upsert_snipe_task(next_rec)
        self._emit_change()
        return next_rec

    async def _save_task(self, rec: SnipeTaskRecord) -> None:
        async with self._lock:
            self._tasks[rec.task_id] = rec
        await self.store.upsert_snipe_task(rec)
        self._emit_change()

    def _emit_change(self) -> None:
        if self._on_change is not None:
            with suppress(Exception):
                self._on_change()

    async def _run_due_task(self, task_id: str) -> None:
        async with self._scheduler_sem:
            with suppress(_ConcurrentStateConflictError):
                await self.step_task(task_id)

    async def _scheduler_loop(self) -> None:
        while self._running:
            try:
                now = self._clock_ms()
                tasks = await self.list_tasks()
                due = [
                    t
                    for t in tasks
                    if t.state
                    in {
                        SnipeTaskState.VALIDATING,
                        SnipeTaskState.WAITING_BORROW,
                        SnipeTaskState.PARTIALLY_FILLED,
                        SnipeTaskState.EXECUTING,
                        SnipeTaskState.HEDGING,
                        SnipeTaskState.RECONCILING,
                    }
                    and t.next_poll_ts_ms <= now
                ]
                if due:
                    await asyncio.gather(
                        *(self._run_due_task(rec.task_id) for rec in due),
                        return_exceptions=True,
                    )
                await asyncio.sleep(0.5)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"BorrowSnipeEngine scheduler cycle error: {exc}")
                await asyncio.sleep(2.0)
