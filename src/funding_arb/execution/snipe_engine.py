"""Persistent adaptive borrow-sniping queue engine with multi-task capital reservation."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import replace
from decimal import Decimal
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
from funding_arb.core.types import (
    AccountHealth,
    BorrowQuotaDetail,
    InstrumentMeta,
    OrderBookSnapshot,
    PerpPositionSnapshot,
    SnipeTaskRecord,
    SpotBalanceSnapshot,
    extract_base_ccy,
    format_perp_symbol,
    format_spot_symbol,
    now_ms,
)
from funding_arb.execution.snipe_state_machine import SnipeStateMachine
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.risk.global_risk import CapitalReservationManager, GlobalRiskConfig
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.borrow_classifier import (
    classify_borrow_eligibility,
    compute_executable_scale_usdt,
)
from funding_arb.strategy.funding_analysis import (
    compute_conservative_yield,
    summarize_funding_window,
)
from funding_arb.strategy.quoter import compute_effective_basis_bps

_ZERO = Decimal("0")
_MILESTONES = (Decimal("25"), Decimal("50"), Decimal("75"), Decimal("100"))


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
    hist_mult = Decimal("0.7") + Decimal("0.6") * max(_ZERO, min(Decimal("1"), historical_borrow_success_rate))
    basis_penalty = max(_ZERO, basis_volatility_pct) * Decimal("2")
    risk_penalty = Decimal("50") if forced_repay_risk else Decimal("0")
    return max(_ZERO, (base * hist_mult) + liq_bonus + scale_bonus - basis_penalty - risk_penalty)


class BorrowSnipeEngine:
    """
    Managed scheduler for adaptive borrow-sniping tasks.

    Key guarantees:
    - Never runs an unmanaged bare `while True` loop; cleanly cancellable via `stop()`.
    - Shares a single `OkxRateLimiter` across all tasks and adds random jitter.
    - Never places perpetual long orders when spot borrow availability == 0.
    - Enforces `CapitalReservationManager` per-coin exclusivity and equity caps.
    - Defaults to dry-run ready signals unless `GlobalRiskConfig.auto_live_execution_enabled`
      AND task `auto_execute_authorized` are both explicitly enabled.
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
        execution_launcher: Callable[[SnipeTaskRecord, Decimal], Awaitable[dict[str, Any]]] | None = None,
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
        self._alert_callback = alert_callback
        self._has_credentials = has_credentials or (lambda: True)
        self._on_change = on_change
        self._clock_ms = clock_ms or now_ms

        self._tasks: dict[str, SnipeTaskRecord] = {}
        self._lock = asyncio.Lock()
        self._scheduler_task: asyncio.Task[None] | None = None
        self._running = False
        self._last_funding_cache: dict[str, tuple[float, Any]] = {}
        self._last_borrow_rate_cache: tuple[float, dict[str, dict]] | None = None
        self._reconcile_blocked: bool = False
        self._reconcile_reason: str = ""

    @property
    def reconcile_blocked(self) -> bool:
        return self._reconcile_blocked

    @property
    def reconcile_reason(self) -> str:
        return self._reconcile_reason

    async def initialize(self) -> None:
        """Load persisted global risk config and snipe tasks, then reconcile exchange state first."""
        saved_risk = await self.store.load_global_risk_config()
        if saved_risk:
            with suppress(Exception):
                self.risk_config = GlobalRiskConfig.model_validate(saved_risk)
        self.rate_limiter.update_backoff_ladder(tuple(self.risk_config.rate_limit_backoff_seq_sec))

        persisted = await self.store.list_snipe_tasks()
        async with self._lock:
            self._tasks = {t.task_id: t for t in persisted}

    async def recover_on_startup(self) -> dict[str, Any]:
        """
        Query actual exchange balances, positions, open orders, and liabilities BEFORE resuming.
        Exchange truth overrides local DB; refuses auto-opening if reconciliation fails.
        """
        await self.initialize()
        has_pending_tasks = any(
            t.state != SnipeTaskState.CLOSED for t in self._tasks.values()
        )
        if not has_pending_tasks:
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
                balances = {}
                positions = []
        except Exception as exc:
            self._reconcile_blocked = True
            self._reconcile_reason = f"startup_reconcile_failed: {exc}"
            logger.warning(f"SnipeEngine startup reconciliation failed, blocking auto-open: {exc}")
            async with self._lock:
                for tid, rec in list(self._tasks.items()):
                    if rec.state in {
                        SnipeTaskState.EXECUTING,
                        SnipeTaskState.HEDGING,
                        SnipeTaskState.WAITING_BORROW,
                    }:
                        updated = replace(
                            rec,
                            state=SnipeTaskState.RECONCILING,
                            last_failure_reason=self._reconcile_reason,
                            updated_ts_ms=self._clock_ms(),
                        )
                        self._tasks[tid] = updated
                        await self.store.upsert_snipe_task(updated)
            return {"reconciled": False, "reason": self._reconcile_reason, "updated_tasks": 0}

        self._reconcile_blocked = False
        self._reconcile_reason = ""
        pos_by_ccy = {p.base_ccy.upper(): p for p in positions}
        updated_count = 0

        async with self._lock:
            for tid, rec in list(self._tasks.items()):
                if rec.state == SnipeTaskState.CLOSED:
                    continue
                bal = balances.get(rec.ccy.upper())
                pos = pos_by_ccy.get(rec.ccy.upper())
                open_orders = []
                with suppress(Exception):
                    open_orders = await gw.get_open_orders(
                        rec.spot_symbol,
                        InstrumentType.MARGIN if rec.direction == ArbDirection.NEGATIVE else InstrumentType.SPOT,
                    )
                if open_orders:
                    for ord_st in open_orders:
                        with suppress(Exception):
                            await gw.cancel_order(
                                ord_st.symbol,
                                ord_st.inst_type,
                                client_order_id=ord_st.client_order_id or None,
                                exchange_order_id=ord_st.exchange_order_id or None,
                            )

                spot_base = bal.equity_base if bal is not None else _ZERO
                perp_base = pos.position_base if pos is not None else _ZERO
                liab_base = bal.liability_base if bal is not None else _ZERO
                mark_px = pos.mark_price if pos is not None and pos.mark_price > _ZERO else _ZERO
                actual_notional = max(abs(spot_base), abs(perp_base), liab_base) * mark_px

                # Reconcile ambiguous states cleanly
                if rec.state in {SnipeTaskState.EXECUTING, SnipeTaskState.HEDGING, SnipeTaskState.RECONCILING}:
                    new_state = SnipeTaskState.PAUSED
                    reason = "restart_reconciled_paused_for_safety"
                    if actual_notional >= rec.target_notional_usdt and rec.target_notional_usdt > _ZERO:
                        new_state = SnipeTaskState.ACTIVE
                        reason = "restart_reconciled_active"
                    elif rec.state == SnipeTaskState.RECONCILING and actual_notional == _ZERO and rec.completed_notional_usdt == _ZERO:
                        new_state = SnipeTaskState.WAITING_BORROW
                        reason = "restart_reconciled_clean"
                    new_completed = max(rec.completed_notional_usdt, actual_notional)
                    new_remaining = max(_ZERO, rec.target_notional_usdt - new_completed)
                    updated = replace(
                        rec,
                        state=new_state,
                        completed_notional_usdt=new_completed,
                        remaining_notional_usdt=new_remaining,
                        reserved_margin_usdt=_ZERO,
                        last_failure_reason=reason,
                        updated_ts_ms=self._clock_ms(),
                    )
                    self._tasks[tid] = updated
                    await self.store.upsert_snipe_task(updated)
                    updated_count += 1

        return {"reconciled": True, "reason": "ok", "updated_tasks": updated_count}

    def start(self) -> None:
        if self._running and self._scheduler_task is not None and not self._scheduler_task.done():
            return
        self._running = True
        self._scheduler_task = asyncio.create_task(self._scheduler_loop(), name="borrow-snipe-engine")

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
                if t.state in {
                    SnipeTaskState.DISCOVERED,
                    SnipeTaskState.VALIDATING,
                    SnipeTaskState.WAITING_BORROW,
                    SnipeTaskState.EXECUTING,
                    SnipeTaskState.HEDGING,
                    SnipeTaskState.PARTIALLY_FILLED,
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
        task_id: str | None = None,
    ) -> SnipeTaskRecord:
        if self.risk_config.pause_new_tasks:
            raise ValueError("全局已暂停所有新任务，无法新增抢币任务")
        if self.risk_config.reduce_only_mode:
            raise ValueError("全局处于仅降敞口模式，无法新增抢币任务")

        perp_u = perp_symbol.strip().upper()
        ccy = extract_base_ccy(perp_u)
        spot_u = spot_symbol.strip().upper() if spot_symbol else format_spot_symbol(VenueId.OKX, ccy)

        async with self._lock:
            for existing in self._tasks.values():
                if existing.ccy.upper() == ccy and existing.state in {
                    SnipeTaskState.DISCOVERED,
                    SnipeTaskState.VALIDATING,
                    SnipeTaskState.WAITING_BORROW,
                    SnipeTaskState.EXECUTING,
                    SnipeTaskState.HEDGING,
                    SnipeTaskState.PARTIALLY_FILLED,
                }:
                    raise ValueError(f"币种 {ccy} 已存在活跃抢币任务 {existing.task_id}，禁止重复抢币")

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
            )
            fsm = SnipeStateMachine(rec.state)
            fsm.transition_to(SnipeTaskState.VALIDATING, "queued")
            rec = replace(rec, state=fsm.state)
            self._tasks[tid] = rec
            await self.store.upsert_snipe_task(rec)

        self._emit_change()
        return rec

    async def pause_task(self, task_id: str, *, reason: str = "manual_pause") -> SnipeTaskRecord:
        async with self._lock:
            rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
            if rec.state == SnipeTaskState.CLOSED:
                return rec
            fsm = SnipeStateMachine(rec.state)
            fsm.transition_to(SnipeTaskState.PAUSED, reason)
            updated = replace(
                rec,
                state=fsm.state,
                last_failure_reason=reason,
                reserved_margin_usdt=_ZERO,
                updated_ts_ms=self._clock_ms(),
            )
            self._tasks[task_id] = updated
            await self.store.upsert_snipe_task(updated)
        await self.reservations.release(task_id, rec.ccy)
        self._emit_change()
        return updated

    async def resume_task(self, task_id: str) -> SnipeTaskRecord:
        if self.risk_config.pause_new_tasks or self.risk_config.reduce_only_mode:
            raise ValueError("全局处于暂停/仅降敞口模式，禁止恢复抢币开仓")
        async with self._lock:
            rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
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
            self._tasks[task_id] = updated
            await self.store.upsert_snipe_task(updated)
        self._emit_change()
        return updated

    async def cancel_task(self, task_id: str, *, reason: str = "manual_cancel") -> SnipeTaskRecord:
        async with self._lock:
            rec = self._tasks.get(task_id)
            if rec is None:
                raise KeyError(f"Snipe task not found: {task_id}")
            if rec.state == SnipeTaskState.CLOSED:
                return rec
            if rec.completed_notional_usdt > _ZERO:
                # Preserve position under independent risk manager; stop only new borrowing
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
                if SnipeTaskState.CLOSED in {
                    SnipeTaskState.CLOSED
                }:
                    with suppress(Exception):
                        fsm.transition_to(SnipeTaskState.CLOSED, reason)
                    final_st = fsm.state if fsm.state == SnipeTaskState.CLOSED else SnipeTaskState.PAUSED
                updated = replace(
                    rec,
                    state=final_st,
                    last_failure_reason=reason,
                    reserved_margin_usdt=_ZERO,
                    updated_ts_ms=self._clock_ms(),
                )
            self._tasks[task_id] = updated
            await self.store.upsert_snipe_task(updated)
        await self.reservations.release(task_id, rec.ccy)
        self._emit_change()
        return updated

    async def stop_all_snipers(self, *, reason: str = "emergency_stop_snipers") -> int:
        tasks = await self.list_tasks()
        stopped = 0
        for t in tasks:
            if t.state.is_open_phase:
                await self.pause_task(t.task_id, reason=reason)
                stopped += 1
        return stopped

    def _compute_next_poll_interval(self, rec: SnipeTaskRecord, status: BorrowStatus) -> float:
        cfg = self.risk_config
        now = self._clock_ms()
        waited_sec = (now - rec.created_ts_ms) / 1000.0
        if rec.state == SnipeTaskState.ACTIVE or status in {BorrowStatus.AVAILABLE, BorrowStatus.PARTIAL}:
            base = cfg.active_snipe_poll_sec
        elif rec.is_high_priority:
            base = cfg.high_priority_poll_sec
        elif waited_sec >= cfg.long_wait_threshold_sec and rec.success_count == 0:
            base = cfg.long_wait_poll_sec
        else:
            base = cfg.normal_candidate_poll_sec
        jitter = random.uniform(-0.15 * base, 0.15 * base)
        return max(1.0, base + jitter)

    async def step_task(self, task_id: str) -> SnipeTaskRecord:
        """Execute one deterministic validation/poll/adaptive-batch cycle for `task_id`."""
        async with self._lock:
            rec = self._tasks.get(task_id)
        if rec is None:
            raise KeyError(f"Snipe task not found: {task_id}")
        if rec.state in {SnipeTaskState.CLOSED, SnipeTaskState.PAUSED, SnipeTaskState.ACTIVE, SnipeTaskState.ERROR}:
            return rec

        now = self._clock_ms()
        if self._reconcile_blocked:
            updated = replace(
                rec,
                state=SnipeTaskState.PAUSED,
                last_failure_reason=self._reconcile_reason or "reconcile_blocked",
                updated_ts_ms=now,
            )
            await self._save_task(updated)
            return updated

        if self.risk_config.pause_new_tasks or self.risk_config.reduce_only_mode:
            reason = "全局暂停/仅降敞口模式，停止新增借币"
            updated = replace(
                rec,
                state=SnipeTaskState.PAUSED if rec.completed_notional_usdt == _ZERO else SnipeTaskState.ACTIVE,
                last_failure_reason=reason,
                updated_ts_ms=now,
            )
            await self._save_task(updated)
            return updated

        if rec.remaining_notional_usdt <= _ZERO:
            updated = replace(
                rec,
                state=SnipeTaskState.ACTIVE,
                remaining_notional_usdt=_ZERO,
                updated_ts_ms=now,
            )
            await self._save_task(updated)
            return updated

        try:
            gw = await self._gateway_provider()
            mgw = await self._market_gateway_provider()

            # 1. Fetch funding & 3d history (respecting funding_refresh_sec cache)
            now_mono = time.monotonic()
            cached_f = self._last_funding_cache.get(rec.perp_symbol)
            if cached_f is not None and (now_mono - cached_f[0]) < self.risk_config.funding_refresh_sec:
                funding, hist_pts = cached_f[1]
            else:
                funding = await mgw.get_funding_snapshot(rec.perp_symbol)
                hist_pts = []
                hist_fn = getattr(mgw, "get_funding_rate_history", None)
                if callable(hist_fn):
                    with suppress(Exception):
                        hist_pts = await hist_fn(
                            rec.perp_symbol,
                            since_ts_ms=now - 3 * 24 * 3600 * 1000,
                            limit_per_page=100,
                            max_pages=2,
                        )
                self._last_funding_cache[rec.perp_symbol] = (now_mono, (funding, hist_pts))

            # Stop condition: funding rate flipped positive for negative arb
            if rec.direction == ArbDirection.NEGATIVE and funding.funding_rate >= _ZERO:
                return await self._halt_new_borrowing(
                    rec,
                    f"资金费率已转正 ({funding.funding_rate * Decimal('100'):.4f}%)，停止新增借币",
                    notify_event="funding_flipped",
                )

            # 2. Fetch spot/perp books & instrument markets
            spot_book, perp_book = await asyncio.gather(
                mgw.get_orderbook(
                    rec.spot_symbol,
                    InstrumentType.MARGIN if rec.direction == ArbDirection.NEGATIVE else InstrumentType.SPOT,
                    depth=20,
                ),
                mgw.get_orderbook(rec.perp_symbol, InstrumentType.PERP, depth=20),
            )
            spot_px = spot_book.mid_price
            perp_px = perp_book.mid_price

            # Check spot/margin market status & borrow rates
            has_spot = spot_book.best_bid is not None and spot_book.best_ask is not None
            spot_state = "live"
            list_spot_fn = getattr(mgw, "list_usdt_spot_markets", None)
            if callable(list_spot_fn):
                with suppress(Exception):
                    states_map = await list_spot_fn()
                    if rec.spot_symbol in states_map:
                        spot_state = states_map[rec.spot_symbol]
                    elif states_map:
                        has_spot = False

            has_margin = True
            list_mgn_fn = getattr(mgw, "list_usdt_margin_markets", None)
            if callable(list_mgn_fn):
                with suppress(Exception):
                    mgn_set = await list_mgn_fn()
                    has_margin = rec.spot_symbol in mgn_set

            # Fetch account profile, health, balances, positions, interest limits, max-loan
            profile = None
            get_prof_fn = getattr(gw, "get_account_config", None)
            if callable(get_prof_fn):
                with suppress(Exception):
                    profile = await get_prof_fn()

            health: AccountHealth | None = None
            balances: dict[str, SpotBalanceSnapshot] = {}
            positions: list[PerpPositionSnapshot] = []
            get_hb = getattr(gw, "get_account_health_and_balances", None)
            get_pos = getattr(gw, "get_all_swap_positions", None)
            if callable(get_hb) and callable(get_pos):
                (health, balances), positions = await asyncio.gather(get_hb(), get_pos())
            else:
                health = await gw.get_account_health()

            # Check margin ratio stop condition
            if (
                health is not None
                and health.margin_ratio is not None
                and health.margin_ratio < self.risk_config.min_margin_ratio
            ):
                return await self._halt_new_borrowing(
                    rec,
                    f"维持保证金率 {health.margin_ratio:.2f} < 安全线 {self.risk_config.min_margin_ratio:.2f}",
                    notify_event="margin_low",
                )

            limit_rec = None
            pub_rate_daily = None
            if (
                self._last_borrow_rate_cache is None
                or (now_mono - self._last_borrow_rate_cache[0]) >= self.risk_config.borrow_rate_refresh_sec
            ):
                lim_fn = getattr(gw, "get_account_interest_limits", None)
                if callable(lim_fn):
                    with suppress(Exception):
                        all_lims = await lim_fn()
                        self._last_borrow_rate_cache = (now_mono, all_lims)
            if self._last_borrow_rate_cache is not None:
                limit_rec = self._last_borrow_rate_cache[1].get(rec.ccy.upper())
            if limit_rec is None:
                with suppress(Exception):
                    br = await gw.get_borrow_rate(rec.ccy)
                    limit_rec = {
                        "ccy": rec.ccy,
                        "daily_rate": br.daily_rate if br.daily_rate is not None else br.hourly_rate * Decimal("24"),
                        "hourly_rate": br.hourly_rate,
                        "rate_confirmed": getattr(br, "rate_confirmed", True),
                        "loan_quota": br.loan_quota,
                        "surplus_limit": br.surplus_limit,
                        "used_limit": br.used_limit,
                        "interest": br.interest,
                        "interest_free_liab": br.interest_free_liab,
                    }

            max_loan_base: Decimal | None = None
            max_loan_err: str | None = None
            detail_fn = getattr(gw, "get_max_loan_detailed", None)
            if callable(detail_fn):
                loans_m, errs_m = await detail_fn([rec.spot_symbol])
                max_loan_base = loans_m.get(rec.spot_symbol)
                max_loan_err = errs_m.get(rec.spot_symbol)
            else:
                batch_fn = getattr(gw, "get_max_borrowable_batch", None)
                if callable(batch_fn):
                    loans_m = await batch_fn([rec.spot_symbol])
                    max_loan_base = loans_m.get(rec.spot_symbol, _ZERO)

            # Evaluate conservative yield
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
            yld = compute_conservative_yield(
                current_funding_rate=funding.funding_rate,
                interval_hours=funding.interval_hours,
                direction=rec.direction,
                borrow_apr_pct=prelim.borrow_apr_pct,
                borrow_rate_confirmed=prelim.rate_confirmed,
                windows=windows,
                persistence_discount=self.risk_config.persistence_discount,
            )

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
                conservative_net_apr_pct=yld.conservative_net_apr_pct,
                min_conservative_apr_pct=rec.min_conservative_apr_pct,
                target_notional_usdt=rec.remaining_notional_usdt,
                checked_ts_ms=now,
            )

            # Record observation sample for Borrow Statistics Center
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
            # Detect quota release event (0/None -> >0)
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

            # Stop conditions: borrow APR spike or unprofitable
            if detail.borrow_apr_pct is not None and detail.borrow_apr_pct > self.risk_config.max_borrow_apr_pct:
                return await self._halt_new_borrowing(
                    rec,
                    f"借币利率飙升至 {detail.borrow_apr_pct:.2f}% > 上限 {self.risk_config.max_borrow_apr_pct:.2f}%",
                    notify_event="borrow_spike",
                )
            if detail.status == BorrowStatus.UNPROFITABLE:
                return await self._halt_new_borrowing(
                    rec,
                    detail.reason,
                    notify_event="unprofitable",
                )
            if detail.status in {BorrowStatus.RESTRICTED, BorrowStatus.UNSUPPORTED}:
                return await self._halt_new_borrowing(
                    rec,
                    detail.reason,
                    notify_event="restricted",
                )

            # Check basis & orderbook depth
            spot_depth_usdt = sum((lv.price * lv.qty_base for lv in spot_book.bids), _ZERO)
            perp_depth_usdt = sum((lv.price * lv.qty_base for lv in perp_book.asks), _ZERO)
            if spot_book.best_bid and perp_book.best_ask:
                entry_basis = compute_effective_basis_bps(
                    buy_leg_price=perp_book.best_ask.price,
                    sell_leg_price=spot_book.best_bid.price,
                )
                if entry_basis < -(self.risk_config.basis_reduce_check_adverse_pct * Decimal("100")):
                    next_sec = self._compute_next_poll_interval(rec, detail.status)
                    updated = replace(
                        rec,
                        query_count=rec.query_count + 1,
                        last_borrow_avail_base=detail.max_borrowable_base,
                        last_borrow_avail_usdt=detail.max_borrowable_usdt,
                        last_conservative_apr_pct=yld.conservative_net_apr_pct,
                        last_failure_reason=f"基差恶化 ({entry_basis:.1f} bps)，等待基差修复",
                        poll_interval_sec=next_sec,
                        next_poll_ts_ms=now + int(next_sec * 1000),
                        updated_ts_ms=now,
                    )
                    await self._save_task(updated)
                    return updated

            # Update priority score
            w1d = windows[0]
            hist_rate = Decimal(rec.success_count) / Decimal(rec.attempt_count) if rec.attempt_count > 0 else Decimal("0.5")
            prio = compute_snipe_priority_score(
                expected_daily_net_profit_usdt=(
                    (detail.max_borrowable_usdt or _ZERO) * (yld.conservative_daily_net_rate or _ZERO)
                ),
                funding_consistency_pct=w1d.consistency_pct if w1d.settlement_count > 0 else Decimal("100"),
                historical_borrow_success_rate=hist_rate,
                executable_scale_usdt=detail.max_borrowable_usdt or _ZERO,
            )

            # Waiting states (0 borrowable quota / unknown / account limit): DO NOT place perp orders!
            if detail.status not in {BorrowStatus.AVAILABLE, BorrowStatus.PARTIAL}:
                fsm = SnipeStateMachine(rec.state)
                if rec.state != SnipeTaskState.WAITING_BORROW and SnipeTaskState.WAITING_BORROW in {
                    SnipeTaskState.WAITING_BORROW
                }:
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
                await self._save_task(updated)
                return updated

            # Quota is available! Compute adaptive batch size
            acct_equity = health.total_equity_usd if health is not None else _ZERO
            existing_coin_notional = _ZERO
            for p in positions:
                if p.base_ccy.upper() == rec.ccy.upper():
                    existing_coin_notional += abs(p.position_base) * (p.mark_price or spot_px or _ZERO)
            existing_total_notional = sum(
                (abs(p.position_base) * (p.mark_price or _ZERO) for p in positions),
                _ZERO,
            )
            active_open_cnt = sum(
                1 for t in self._tasks.values()
                if t.task_id != rec.task_id and t.state in {SnipeTaskState.EXECUTING, SnipeTaskState.HEDGING}
            )
            requested_batch = compute_executable_scale_usdt(
                remaining_target_usdt=rec.remaining_notional_usdt,
                borrow_avail_usdt=detail.max_borrowable_usdt,
                spot_depth_usdt=spot_depth_usdt,
                perp_depth_usdt=perp_depth_usdt,
                single_exec_max_usdt=rec.single_exec_max_usdt,
            )

            # Check exchange minimum order notional/size
            if requested_batch < Decimal("10"):
                next_sec = self._compute_next_poll_interval(rec, BorrowStatus.WAITING)
                updated = replace(
                    rec,
                    state=SnipeTaskState.WAITING_BORROW,
                    priority_score=prio,
                    query_count=rec.query_count + 1,
                    last_borrow_avail_base=detail.max_borrowable_base,
                    last_borrow_avail_usdt=detail.max_borrowable_usdt,
                    last_conservative_apr_pct=yld.conservative_net_apr_pct,
                    last_failure_reason=f"可用规模 {requested_batch:.2f} U 低于最小交易粒度",
                    poll_interval_sec=next_sec,
                    next_poll_ts_ms=now + int(next_sec * 1000),
                    updated_ts_ms=now,
                )
                await self._save_task(updated)
                return updated

            granted, batch_usdt, res_reason = await self.reservations.try_reserve(
                task_id=rec.task_id,
                ccy=rec.ccy,
                requested_usdt=requested_batch,
                account_equity_usd=acct_equity,
                existing_coin_notional_usdt=existing_coin_notional,
                existing_total_notional_usdt=existing_total_notional,
                risk_cfg=self.risk_config,
                active_open_count=active_open_cnt,
            )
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
                await self._save_task(updated)
                return updated

            # Safety gate: NEVER place real orders unless BOTH global and task-level authorizations are True
            if not (self.risk_config.auto_live_execution_enabled and rec.auto_execute_authorized):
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
                await self._save_task(updated)
                return updated

            # Execute authorized batch slice
            try:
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
                await self._save_task(exec_rec)

                if self._execution_launcher is None:
                    raise RuntimeError("execution_launcher_not_configured")

                exec_res = await self._execution_launcher(exec_rec, batch_usdt)
                filled_usdt = Decimal(str(exec_res.get("filled_usdt") or "0"))
                exec_task_id = exec_res.get("execution_task_id")
                succeeded = filled_usdt > _ZERO
                err_msg = str(exec_res.get("error") or "")

                if succeeded:
                    new_completed = exec_rec.completed_notional_usdt + filled_usdt
                    new_remaining = max(_ZERO, exec_rec.target_notional_usdt - new_completed)
                    next_state = (
                        SnipeTaskState.ACTIVE
                        if new_remaining <= Decimal("5")
                        else SnipeTaskState.PARTIALLY_FILLED
                    )
                    if next_state == SnipeTaskState.PARTIALLY_FILLED:
                        # Ready to wait for next batch
                        next_state = SnipeTaskState.WAITING_BORROW
                    await self.store.record_borrow_event(
                        ccy=exec_rec.ccy,
                        event_type="snipe_success",
                        amount_base=detail.max_borrowable_base,
                        amount_usdt=filled_usdt,
                        detail=f"exec_task={exec_task_id}",
                        ts_ms=self._clock_ms(),
                    )
                    await self._emit_milestones(
                        prev_completed=exec_rec.completed_notional_usdt,
                        new_completed=new_completed,
                        target=exec_rec.target_notional_usdt,
                        rec=exec_rec,
                    )
                    next_sec = self._compute_next_poll_interval(exec_rec, BorrowStatus.PARTIAL)
                    done_rec = replace(
                        exec_rec,
                        state=next_state,
                        completed_notional_usdt=new_completed,
                        remaining_notional_usdt=new_remaining,
                        success_count=exec_rec.success_count + 1,
                        last_success_ts_ms=self._clock_ms(),
                        last_failure_reason="",
                        reserved_margin_usdt=_ZERO,
                        last_execution_task_id=exec_task_id,
                        poll_interval_sec=next_sec,
                        next_poll_ts_ms=self._clock_ms() + int(next_sec * 1000),
                        updated_ts_ms=self._clock_ms(),
                    )
                else:
                    # Quota grabbed by others or order rejected; stay in WAITING_BORROW (do not spam notifications!)
                    await self.store.record_borrow_event(
                        ccy=exec_rec.ccy,
                        event_type="snipe_missed",
                        amount_usdt=batch_usdt,
                        detail=err_msg or "filled_usdt=0",
                        ts_ms=self._clock_ms(),
                    )
                    next_sec = self._compute_next_poll_interval(exec_rec, BorrowStatus.WAITING)
                    done_rec = replace(
                        exec_rec,
                        state=SnipeTaskState.WAITING_BORROW,
                        last_failure_reason=err_msg or "额度被抢走或未成交，继续等待下次机会",
                        reserved_margin_usdt=_ZERO,
                        last_execution_task_id=exec_task_id,
                        poll_interval_sec=next_sec,
                        next_poll_ts_ms=self._clock_ms() + int(next_sec * 1000),
                        updated_ts_ms=self._clock_ms(),
                    )
                await self._save_task(done_rec)
                return done_rec
            finally:
                await self.reservations.release(rec.task_id, rec.ccy)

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
            await self._save_task(updated)
            return updated
        except PermissionDeniedError as exc:
            return await self._halt_new_borrowing(
                rec,
                f"API 权限或账户模式异常，暂停写操作: {exc}",
                notify_event="api_error",
            )
        except GatewayError as exc:
            next_sec = max(self.risk_config.normal_candidate_poll_sec, 15.0)
            updated = replace(
                rec,
                state=SnipeTaskState.PAUSED if exc.outcome_unknown else rec.state,
                query_count=rec.query_count + 1,
                last_failure_reason=f"交易所接口异常: {exc}",
                poll_interval_sec=next_sec,
                next_poll_ts_ms=now + int(next_sec * 1000),
                updated_ts_ms=now,
            )
            await self._save_task(updated)
            return updated

    async def _halt_new_borrowing(
        self,
        rec: SnipeTaskRecord,
        reason: str,
        *,
        notify_event: str,
    ) -> SnipeTaskRecord:
        """Stop new borrowing while preserving existing hedged positions as ACTIVE."""
        now = self._clock_ms()
        target_state = (
            SnipeTaskState.ACTIVE if rec.completed_notional_usdt > _ZERO else SnipeTaskState.PAUSED
        )
        updated = replace(
            rec,
            state=target_state,
            last_failure_reason=reason,
            reserved_margin_usdt=_ZERO,
            updated_ts_ms=now,
        )
        await self.reservations.release(rec.task_id, rec.ccy)
        await self._save_task(updated)
        if self._alert_callback is not None:
            with suppress(Exception):
                await self._alert_callback(notify_event, f"{rec.ccy} 停止新增借币", reason)
        return updated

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

    async def _save_task(self, rec: SnipeTaskRecord) -> None:
        async with self._lock:
            self._tasks[rec.task_id] = rec
        await self.store.upsert_snipe_task(rec)
        self._emit_change()

    def _emit_change(self) -> None:
        if self._on_change is not None:
            with suppress(Exception):
                self._on_change()

    async def _scheduler_loop(self) -> None:
        while self._running:
            try:
                now = self._clock_ms()
                tasks = await self.list_tasks()
                due = [
                    t
                    for t in tasks
                    if t.state in {
                        SnipeTaskState.VALIDATING,
                        SnipeTaskState.WAITING_BORROW,
                        SnipeTaskState.PARTIALLY_FILLED,
                    }
                    and t.next_poll_ts_ms <= now
                ]
                for rec in due:
                    if not self._running:
                        break
                    await self.step_task(rec.task_id)
                await asyncio.sleep(0.5)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"BorrowSnipeEngine scheduler cycle error: {exc}")
                await asyncio.sleep(2.0)
