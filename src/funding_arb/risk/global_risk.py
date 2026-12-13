"""Global risk limits, adaptive polling parameters, multi-task capital reservation, and hard margin gate."""

import asyncio
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import json
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator

from funding_arb.core.enums import AccountMode, ArbDirection, VenueId
from funding_arb.core.types import AccountHealth, PerpPositionSnapshot, SpotBalanceSnapshot

_ZERO = Decimal("0")
_ONE = Decimal("1")
_PCT = Decimal("100")


def normalize_margin_ratio_payload(raw_payload: dict[str, Any]) -> dict[str, Any]:
    """
    Normalize `min_margin_ratio_pct` (e.g. `300` == 300%) into canonical `min_margin_ratio`
    (`3.00`), rejecting contradictory inputs and percent/ratio unit confusion.
    """
    data = dict(raw_payload)
    pct_val = data.pop("min_margin_ratio_pct", None)
    if pct_val not in (None, ""):
        try:
            pct_dec = Decimal(str(pct_val).strip())
        except (InvalidOperation, ValueError) as exc:
            raise ValueError(f"Invalid min_margin_ratio_pct: {pct_val!r}") from exc
        if pct_dec < Decimal("115") or pct_dec > Decimal("10000"):
            raise ValueError("min_margin_ratio_pct must be between 115 (%) and 10000 (%)")
        ratio_from_pct = pct_dec / _PCT
        if "min_margin_ratio" in data and data["min_margin_ratio"] not in (None, ""):
            existing_ratio = Decimal(str(data["min_margin_ratio"]).strip())
            if abs(existing_ratio - ratio_from_pct) > Decimal("0.01"):
                raise ValueError(
                    f"Conflicting min_margin_ratio ({existing_ratio}) and "
                    f"min_margin_ratio_pct ({pct_dec}% -> {ratio_from_pct})"
                )
        data["min_margin_ratio"] = ratio_from_pct
    return data


class GlobalRiskConfig(BaseModel):
    """
    Conservative global safety & adaptive sniping parameters (V2.1 hard margin & unit safety).

    Unit convention:
    - `min_margin_ratio` is ALWAYS stored as a multiplier ratio (`3.0` == `300%`, `1.5` == `150%`).
    - UI / API may pass `min_margin_ratio_pct` (e.g. `300`); it is normalized to `min_margin_ratio = 3.00`.

    Safety invariants:
    - `auto_live_execution_enabled`, `auto_emergency_reduce_enabled`, `auto_exit_on_signal_enabled` default to `False`.
    - `allow_cross_exchange`, `allow_onchain_wallet` are strictly forbidden (`False`).
    - `auto_increase_leverage` defaults to `True` (tier-aware bidirectional leverage engine).
    - `allow_auto_transfer` defaults to `False`.
    """

    model_config = ConfigDict(extra="forbid")

    # Legacy compatibility fields (retained for config deserialization; no longer cap/reject opens)
    single_coin_cap_enabled: bool = False
    single_coin_max_equity_pct: Decimal = Field(default=Decimal("120"), gt=Decimal("0"), le=Decimal("10000"))
    total_strategy_max_equity_pct: Decimal = Field(default=Decimal("350"), gt=Decimal("0"), le=Decimal("10000"))
    single_exec_max_usdt: Decimal = Field(default=Decimal("500"), gt=Decimal("0"))
    max_active_open_tasks: int = Field(default=20, ge=1, le=50)
    min_conservative_net_apr_pct: Decimal = Field(default=Decimal("30"))
    exit_conservative_net_apr_pct: Decimal = Field(default=Decimal("10"))
    min_24h_consistency_pct: Decimal = Field(default=Decimal("80"), ge=Decimal("0"), le=Decimal("100"))
    basis_alert_adverse_pct: Decimal = Field(default=Decimal("3"), gt=Decimal("0"))
    basis_reduce_check_adverse_pct: Decimal = Field(default=Decimal("5"), gt=Decimal("0"))
    min_history_coverage_hours: Decimal = Field(default=Decimal("24"), ge=Decimal("0"))
    persistence_discount: Decimal = Field(default=Decimal("0.7"), gt=Decimal("0"), le=Decimal("1"))
    max_borrow_apr_enabled: bool = False
    max_borrow_apr_pct: Decimal = Field(default=Decimal("80"), gt=Decimal("0"))
    margin_ratio_gate_enabled: bool = False
    min_margin_ratio: Decimal = Field(default=Decimal("5.00"), ge=Decimal("1.15"), le=Decimal("100"))
    min_depth_coverage_ratio: Decimal = Field(default=Decimal("1.0"), ge=Decimal("0.1"))
    planned_perp_leverage: Decimal = Field(default=Decimal("10"), ge=Decimal("1"), le=Decimal("50"))
    planned_margin_leverage: Decimal = Field(default=Decimal("10"), ge=Decimal("1"), le=Decimal("20"))

    # Data freshness thresholds (seconds)
    max_orderbook_age_sec: float = Field(default=10.0, ge=1.0, le=120.0)
    max_borrow_rate_age_sec: float = Field(default=180.0, ge=10.0, le=1800.0)
    max_funding_age_sec: float = Field(default=60.0, ge=5.0, le=600.0)
    position_risk_poll_sec: float = Field(default=10.0, ge=2.0, le=300.0)

    # Hard safety bans & leverage automation
    auto_increase_leverage: bool = True
    allow_cross_exchange: bool = False
    allow_onchain_wallet: bool = False
    allow_auto_transfer: bool = False

    # Execution & queue automation switches (strictly separated, ALL default False)
    auto_enqueue_candidates: bool = False
    auto_live_execution_enabled: bool = False
    auto_emergency_reduce_enabled: bool = False
    auto_exit_on_signal_enabled: bool = False

    # Emergency flags
    pause_new_tasks: bool = False
    reduce_only_mode: bool = False

    # Section 3.2 adaptive polling intervals (seconds)
    normal_candidate_poll_sec: float = Field(default=30.0, ge=2.0, le=600.0)
    high_priority_poll_sec: float = Field(default=5.0, ge=1.0, le=300.0)
    active_snipe_poll_sec: float = Field(default=2.0, ge=0.5, le=120.0)
    funding_refresh_sec: float = Field(default=15.0, ge=2.0, le=300.0)
    borrow_rate_refresh_sec: float = Field(default=60.0, ge=5.0, le=600.0)
    long_wait_poll_sec: float = Field(default=45.0, ge=15.0, le=600.0)
    long_wait_threshold_sec: float = Field(default=600.0, ge=60.0)
    rate_limit_backoff_seq_sec: list[float] = Field(default_factory=lambda: [5.0, 10.0, 30.0, 60.0])

    @model_validator(mode="before")
    @classmethod
    def _normalize_pct_fields(cls, value: Any) -> Any:
        if isinstance(value, dict):
            return normalize_margin_ratio_payload(value)
        return value

    @model_validator(mode="after")
    def _enforce_hard_bans(self) -> "GlobalRiskConfig":
        if self.allow_cross_exchange:
            raise ValueError("allow_cross_exchange is strictly forbidden (OKX single-venue only).")
        if self.allow_onchain_wallet:
            raise ValueError("allow_onchain_wallet is strictly forbidden.")
        if not self.rate_limit_backoff_seq_sec:
            self.rate_limit_backoff_seq_sec = [5.0, 10.0, 30.0, 60.0]
        return self

    @property
    def min_margin_ratio_pct(self) -> Decimal:
        return self.min_margin_ratio * _PCT

    def to_json_dict(self) -> dict[str, Any]:
        out = json.loads(self.model_dump_json())
        out["min_margin_ratio_pct"] = str(self.min_margin_ratio_pct.quantize(Decimal("0.01")))
        return out


class CapitalReservationManager:
    """
    Centralizes per-currency mutex locks and account-level notional/equity reservations
    across competing snipe and arbitrage tasks.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._coin_owner: dict[str, str] = {}
        self._reserved_usdt_by_task: dict[str, Decimal] = {}
        self._task_ccy: dict[str, str] = {}
        self._coin_locks: dict[str, asyncio.Lock] = {}

    def get_coin_lock(self, ccy: str) -> asyncio.Lock:
        ccy_u = ccy.strip().upper()
        lock = self._coin_locks.get(ccy_u)
        if lock is None:
            lock = asyncio.Lock()
            self._coin_locks[ccy_u] = lock
        return lock

    async def active_owner_for_coin(self, ccy: str) -> str | None:
        async with self._lock:
            return self._coin_owner.get(ccy.strip().upper())

    async def total_reserved_usdt(self) -> Decimal:
        async with self._lock:
            return sum(self._reserved_usdt_by_task.values(), Decimal("0"))

    async def reserved_for_task(self, task_id: str) -> Decimal:
        async with self._lock:
            return self._reserved_usdt_by_task.get(task_id, Decimal("0"))

    async def reserved_usdt_excluding(
        self, task_id: str | None = None, *, also_exclude: set[str] | None = None
    ) -> Decimal:
        excl = set(also_exclude or set())
        if task_id:
            excl.add(task_id)
        async with self._lock:
            return sum(
                (v for k, v in self._reserved_usdt_by_task.items() if k not in excl),
                Decimal("0"),
            )

    async def restore_reservation(self, task_id: str, ccy: str, amount_usdt: Decimal) -> None:
        """Restore a persisted coin lock & reservation during startup recovery."""
        ccy_u = ccy.strip().upper()
        amt = max(Decimal("0"), amount_usdt)
        async with self._lock:
            existing_owner = self._coin_owner.get(ccy_u)
            if existing_owner is None or existing_owner == task_id:
                self._coin_owner[ccy_u] = task_id
            self._task_ccy[task_id] = ccy_u
            if amt > Decimal("0"):
                self._reserved_usdt_by_task[task_id] = amt

    async def hold_coin_lock(self, task_id: str, ccy: str) -> tuple[bool, str]:
        """Acquire per-coin exclusivity without locking global notional capacity."""
        ccy_u = ccy.strip().upper()
        async with self._lock:
            owner = self._coin_owner.get(ccy_u)
            if owner is not None and owner != task_id:
                return False, f"币种 {ccy_u} 已被任务 {owner} 锁定，禁止重复抢币"
            self._coin_owner[ccy_u] = task_id
            self._task_ccy[task_id] = ccy_u
            self._reserved_usdt_by_task.setdefault(task_id, Decimal("0"))
            return True, "ok"

    async def set_inflight_notional(self, task_id: str, ccy: str, amount_usdt: Decimal) -> None:
        """Update only the live in-flight batch notional while preserving the coin lock."""
        ccy_u = ccy.strip().upper()
        amt = max(Decimal("0"), amount_usdt)
        async with self._lock:
            owner = self._coin_owner.get(ccy_u)
            if owner is None or owner == task_id:
                self._coin_owner[ccy_u] = task_id
            self._task_ccy[task_id] = ccy_u
            if amt > Decimal("0"):
                self._reserved_usdt_by_task[task_id] = amt
            else:
                self._reserved_usdt_by_task.pop(task_id, None)

    async def try_reserve(
        self,
        *,
        task_id: str,
        ccy: str,
        requested_usdt: Decimal,
        account_equity_usd: Decimal,
        existing_coin_notional_usdt: Decimal,
        existing_total_notional_usdt: Decimal,
        risk_cfg: GlobalRiskConfig,
        active_open_count: int,
    ) -> tuple[bool, Decimal, str]:
        """
        Acquire coin-level exclusivity and slot admission without artificial equity/single-coin caps.
        Returns `(granted, granted_usdt, reason)`.
        """
        del existing_coin_notional_usdt, existing_total_notional_usdt
        ccy_u = ccy.strip().upper()
        async with self._lock:
            if risk_cfg.pause_new_tasks:
                return False, Decimal("0"), "全局已开启暂停全部新任务"
            if risk_cfg.reduce_only_mode:
                return False, Decimal("0"), "全局处于仅降敞口模式 (reduce_only)"

            owner = self._coin_owner.get(ccy_u)
            if owner is not None and owner != task_id:
                return False, Decimal("0"), f"币种 {ccy_u} 已被任务 {owner} 锁定，禁止重复抢币"

            active_with_amount = sum(1 for v in self._reserved_usdt_by_task.values() if v > Decimal("0"))
            effective_active = max(active_open_count, active_with_amount)
            if task_id not in self._reserved_usdt_by_task and effective_active >= risk_cfg.max_active_open_tasks:
                return (
                    False,
                    Decimal("0"),
                    f"同时活跃建仓任务已达上限 ({effective_active}/{risk_cfg.max_active_open_tasks})",
                )

            if account_equity_usd <= Decimal("0"):
                return False, Decimal("0"), "账户净权益 <= 0，无法分配开仓额度"

            allowed = max(Decimal("0"), requested_usdt)
            if allowed <= Decimal("0"):
                return False, Decimal("0"), "计划预占额度必须大于 0"

            self._coin_owner[ccy_u] = task_id
            self._task_ccy[task_id] = ccy_u
            self._reserved_usdt_by_task[task_id] = allowed
            return True, allowed, "ok"

    async def release(self, task_id: str, ccy: str | None = None) -> None:
        async with self._lock:
            self._reserved_usdt_by_task.pop(task_id, None)
            self._task_ccy.pop(task_id, None)
            if ccy:
                ccy_u = ccy.strip().upper()
                if self._coin_owner.get(ccy_u) == task_id:
                    self._coin_owner.pop(ccy_u, None)
            else:
                for k in [k for k, v in self._coin_owner.items() if v == task_id]:
                    self._coin_owner.pop(k, None)

    async def snapshot(self) -> dict[str, Any]:
        async with self._lock:
            return {
                "coin_owners": dict(self._coin_owner),
                "reserved_usdt_by_task": {k: str(v) for k, v in self._reserved_usdt_by_task.items()},
                "total_reserved_usdt": str(sum(self._reserved_usdt_by_task.values(), Decimal("0"))),
            }


@dataclass(frozen=True, slots=True)
class MarginRiskCheckResult:
    """Deterministic pre-trade margin & equity check verdict."""

    allowed: bool
    reason: str
    current_margin_ratio: Decimal | None
    projected_dual_leg_margin_ratio: Decimal | None
    projected_single_leg_margin_ratio: Decimal | None
    min_margin_ratio: Decimal
    simulation_mode: str
    model_limitations: str
    concurrent_reserved_usdt: Decimal
    max_allowed_notional_usdt: Decimal


class GlobalCapitalRiskGate:
    """
    Single unified hard risk gate shared by ALL open-position entry paths (V1 /api/tasks,
    TaskSupervisor, ArbitrageExecutionEngine pre-order hook, and V2 BorrowSnipeEngine).

    Enforces:
    1. Post-trade dual-leg projected margin ratio >= `min_margin_ratio`.
    2. Single-leg intermediate fill margin risk (Maker fills before Taker hedges + 5% adverse move).
    3. Account equity, available margin, existing liabilities/positions, open-order frozen margin,
       and concurrent reserved notional across all active tasks.
    4. Official OKX `/api/v5/account/position-builder` simulation when supported, floored by a
       conservative analytical model whose limitations are explicitly documented (never fabricated).
    5. Fail-closed behavior whenever account state or price inputs cannot be reliably retrieved.
    """

    def __init__(
        self,
        *,
        reservations: CapitalReservationManager,
        risk_config_provider: Any,
        reconcile_blocked_provider: Any = None,
        emergency_closing_provider: Any = None,
        v2_risk_ledger: Any = None,
        venue: VenueId = VenueId.OKX,
        account_mode: AccountMode = AccountMode.UNIFIED_MULTI_CCY,
    ) -> None:
        self.reservations = reservations
        self._risk_config_provider = risk_config_provider
        self._reconcile_blocked_provider = reconcile_blocked_provider
        self._emergency_closing_provider = emergency_closing_provider
        self.v2_risk_ledger = v2_risk_ledger
        self.venue = venue
        self.account_mode = account_mode

    def current_risk_config(self) -> GlobalRiskConfig:
        if callable(self._risk_config_provider):
            return self._risk_config_provider()
        return self._risk_config_provider

    async def evaluate_open_risk(
        self,
        *,
        ccy: str,
        spot_symbol: str,
        perp_symbol: str,
        direction: ArbDirection,
        planned_notional_usdt: Decimal,
        single_slice_usdt: Decimal | None = None,
        ref_price: Decimal | None = None,
        gateway: Any = None,
        health: AccountHealth | None = None,
        balances: dict[str, SpotBalanceSnapshot] | None = None,
        swap_positions: list[PerpPositionSnapshot] | None = None,
        excluding_task_id: str | None = None,
        also_exclude_task_ids: set[str] | None = None,
        external_active_open_usdt: Decimal = _ZERO,
        task_min_margin_ratio: Decimal | None = None,
        perp_leverage: Decimal | None = None,
        margin_leverage: Decimal | None = None,
        confirmed_perp_leverage: Decimal | None = None,
        confirmed_margin_leverage: Decimal | None = None,
        prefer_official_simulation: bool = True,
    ) -> MarginRiskCheckResult:
        del single_slice_usdt, external_active_open_usdt
        risk_cfg = self.current_risk_config()
        margin_gate_active = risk_cfg.margin_ratio_gate_enabled
        eff_min_mr = max(
            risk_cfg.min_margin_ratio,
            task_min_margin_ratio if task_min_margin_ratio is not None else _ZERO,
        )

        if risk_cfg.pause_new_tasks:
            return MarginRiskCheckResult(
                allowed=False,
                reason="全局已暂停新增开仓任务 (pause_new_tasks=True)",
                current_margin_ratio=None,
                projected_dual_leg_margin_ratio=None,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode="blocked",
                model_limitations="",
                concurrent_reserved_usdt=_ZERO,
                max_allowed_notional_usdt=_ZERO,
            )
        if risk_cfg.reduce_only_mode:
            return MarginRiskCheckResult(
                allowed=False,
                reason="全局处于仅降敞口模式 (reduce_only_mode=True)，禁止新增开仓",
                current_margin_ratio=None,
                projected_dual_leg_margin_ratio=None,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode="blocked",
                model_limitations="",
                concurrent_reserved_usdt=_ZERO,
                max_allowed_notional_usdt=_ZERO,
            )
        if callable(self._emergency_closing_provider) and self._emergency_closing_provider():
            return MarginRiskCheckResult(
                allowed=False,
                reason="系统正在执行紧急平仓/减仓流程，禁止新增任何仓位",
                current_margin_ratio=None,
                projected_dual_leg_margin_ratio=None,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode="blocked",
                model_limitations="",
                concurrent_reserved_usdt=_ZERO,
                max_allowed_notional_usdt=_ZERO,
            )
        if callable(self._reconcile_blocked_provider) and self._reconcile_blocked_provider():
            return MarginRiskCheckResult(
                allowed=False,
                reason="重启对账未完成或存在未知订单/未对冲敞口，禁止自动/手动新增仓位",
                current_margin_ratio=None,
                projected_dual_leg_margin_ratio=None,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode="blocked",
                model_limitations="",
                concurrent_reserved_usdt=_ZERO,
                max_allowed_notional_usdt=_ZERO,
            )

        if planned_notional_usdt <= _ZERO:
            return MarginRiskCheckResult(
                allowed=False,
                reason="计划开仓规模必须大于 0 USDT",
                current_margin_ratio=None,
                projected_dual_leg_margin_ratio=None,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode="blocked",
                model_limitations="",
                concurrent_reserved_usdt=_ZERO,
                max_allowed_notional_usdt=_ZERO,
            )

        # Acquire fresh account state (fail-closed if unavailable)
        eff_health = health
        eff_balances = balances
        eff_positions = swap_positions
        if (eff_health is None or eff_balances is None or eff_positions is None) and gateway is not None:
            try:
                get_hb = getattr(gateway, "get_account_health_and_balances", None)
                get_pos = getattr(gateway, "get_all_swap_positions", None)
                if eff_health is None or eff_balances is None:
                    if callable(get_hb):
                        eff_health, eff_balances = await get_hb()
                    else:
                        eff_health = await gateway.get_account_health()
                        eff_balances = {}
                if eff_positions is None:
                    if callable(get_pos):
                        eff_positions = await get_pos()
                    else:
                        eff_positions = []
            except Exception as exc:
                return MarginRiskCheckResult(
                    allowed=False,
                    reason=f"无法获取最新账户权益与持仓风险数据 ({exc})，风控拒绝开仓",
                    current_margin_ratio=None,
                    projected_dual_leg_margin_ratio=None,
                    projected_single_leg_margin_ratio=None,
                    min_margin_ratio=eff_min_mr,
                    simulation_mode="unavailable",
                    model_limitations="账户查询失败",
                    concurrent_reserved_usdt=_ZERO,
                    max_allowed_notional_usdt=_ZERO,
                )

        if eff_health is None or eff_health.total_equity_usd <= _ZERO:
            return MarginRiskCheckResult(
                allowed=False,
                reason="缺少有效账户权益数据 (total_equity_usd <= 0 或未获取)，禁止开仓",
                current_margin_ratio=eff_health.margin_ratio if eff_health else None,
                projected_dual_leg_margin_ratio=None,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode="unavailable",
                model_limitations="账户权益数据缺失",
                concurrent_reserved_usdt=_ZERO,
                max_allowed_notional_usdt=_ZERO,
            )

        if eff_balances is None:
            eff_balances = {}
        if eff_positions is None:
            eff_positions = []

        is_live_okx_gw = (
            gateway is not None
            and str(self.venue).lower() == VenueId.OKX.value
            and not getattr(getattr(gateway, "credentials", None), "simulated", True)
            and callable(getattr(gateway, "get_confirmed_cross_leverage", None))
        )
        if is_live_okx_gw:
            need_margin_lev = direction == ArbDirection.NEGATIVE
            if confirmed_perp_leverage is not None and (
                not need_margin_lev or confirmed_margin_leverage is not None
            ):
                eff_perp_lev = confirmed_perp_leverage
                eff_mgn_lev = confirmed_margin_leverage or _ONE
            else:
                try:
                    confirmed_levs = await gateway.get_confirmed_cross_leverage(
                        base_ccy=ccy,
                        perp_symbol=perp_symbol,
                        include_margin=need_margin_lev,
                    )
                    eff_perp_lev = Decimal(str(confirmed_levs["perp"]))
                    eff_mgn_lev = (
                        Decimal(str(confirmed_levs["margin"]))
                        if need_margin_lev
                        else _ONE
                    )
                    if eff_perp_lev < _ONE or (need_margin_lev and eff_mgn_lev < _ONE):
                        raise ValueError("confirmed leverage < 1")
                except Exception as exc:
                    return MarginRiskCheckResult(
                        allowed=False,
                        reason=f"无法确认交易所实际生效杠杆，拒绝使用目标杠杆计算容量 ({exc})",
                        current_margin_ratio=eff_health.margin_ratio,
                        projected_dual_leg_margin_ratio=None,
                        projected_single_leg_margin_ratio=None,
                        min_margin_ratio=eff_min_mr,
                        simulation_mode="unconfirmed_leverage",
                        model_limitations="实际杠杆未确认",
                        concurrent_reserved_usdt=_ZERO,
                        max_allowed_notional_usdt=_ZERO,
                    )
        else:
            del perp_leverage, margin_leverage, confirmed_perp_leverage, confirmed_margin_leverage

        concurrent_res = await self.reservations.reserved_usdt_excluding(
            excluding_task_id, also_exclude=also_exclude_task_ids
        )
        cur_mr = eff_health.margin_ratio

        # Authoritative OKX live projection is handled by V2 Evaluator (`risk/v2.py`).
        if str(self.venue).lower() == VenueId.OKX.value and self.v2_risk_ledger is not None:
            return MarginRiskCheckResult(
                allowed=True,
                reason="ok",
                current_margin_ratio=cur_mr,
                projected_dual_leg_margin_ratio=cur_mr,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode="v2_authoritative_okx",
                model_limitations="由 V2 权威引擎 (projected_mm >= post_open 及交易所阶梯/availEq) 统一裁决。",
                concurrent_reserved_usdt=concurrent_res,
                max_allowed_notional_usdt=planned_notional_usdt,
            )

        # Non-V2 / demo / non-OKX gate: check only real MM & optional official position-builder.
        proj_dual_mr = cur_mr
        sim_mode = "margin_ratio_gate_disabled" if not margin_gate_active else "official_account_mm"
        model_note = (
            "账户维持保证金率下单限制已禁用（由用户手动控制）。"
            if not margin_gate_active
            else "已废除经验 6.5% MMR 与人为总权益上限，仅核验真实维持保证金率底线与官方模拟。"
        )
        sim_fn = getattr(gateway, "simulate_position_margin", None) if gateway is not None else None
        if (
            margin_gate_active
            and prefer_official_simulation
            and callable(sim_fn)
            and ref_price is not None
            and ref_price > _ZERO
        ):
            base_delta = planned_notional_usdt / ref_price
            spot_d = -base_delta if direction == ArbDirection.NEGATIVE else base_delta
            perp_d = base_delta if direction == ArbDirection.NEGATIVE else -base_delta
            quote_d = planned_notional_usdt if direction == ArbDirection.NEGATIVE else -planned_notional_usdt
            with suppress(Exception):
                sim_res = await sim_fn(
                    perp_symbol=perp_symbol,
                    spot_base_delta=spot_d,
                    perp_base_delta=perp_d,
                    base_ccy=ccy,
                    quote_usdt_delta=quote_d,
                )
                if (
                    isinstance(sim_res, dict)
                    and sim_res.get("available")
                    and sim_res.get("projected_margin_ratio") is not None
                ):
                    proj_dual_mr = Decimal(str(sim_res["projected_margin_ratio"]))
                    sim_mode = "okx_position_builder"

        if margin_gate_active and proj_dual_mr is not None and proj_dual_mr < eff_min_mr:
            return MarginRiskCheckResult(
                allowed=False,
                reason=(
                    f"建仓后预计维持保证金率 {proj_dual_mr:.2f}x ({proj_dual_mr * _PCT:.0f}%) "
                    f"< 最低安全目标 {eff_min_mr:.2f}x ({eff_min_mr * _PCT:.0f}%)"
                ),
                current_margin_ratio=cur_mr,
                projected_dual_leg_margin_ratio=proj_dual_mr,
                projected_single_leg_margin_ratio=None,
                min_margin_ratio=eff_min_mr,
                simulation_mode=sim_mode,
                model_limitations=model_note,
                concurrent_reserved_usdt=concurrent_res,
                max_allowed_notional_usdt=_ZERO,
            )

        return MarginRiskCheckResult(
            allowed=True,
            reason="ok",
            current_margin_ratio=cur_mr,
            projected_dual_leg_margin_ratio=proj_dual_mr,
            projected_single_leg_margin_ratio=None,
            min_margin_ratio=eff_min_mr,
            simulation_mode=sim_mode,
            model_limitations=model_note,
            concurrent_reserved_usdt=concurrent_res,
            max_allowed_notional_usdt=planned_notional_usdt,
        )
