"""Global risk limits, adaptive polling parameters, and multi-task capital reservation."""

import asyncio
from decimal import Decimal
import json
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, model_validator


class GlobalRiskConfig(BaseModel):
    """
    Conservative global safety & adaptive sniping parameters (Sections III.2 & IX).

    Safety invariants:
    - `auto_live_execution_enabled` defaults to `False` (never trades automatically without explicit user activation).
    - `auto_increase_leverage`, `allow_cross_exchange`, `allow_onchain_wallet` are strictly forbidden (`False`).
    - `allow_auto_transfer` defaults to `False`.
    """

    model_config = ConfigDict(extra="forbid")

    # Section IX global risk limits
    single_coin_max_equity_pct: Decimal = Field(default=Decimal("5"), gt=Decimal("0"), le=Decimal("100"))
    total_strategy_max_equity_pct: Decimal = Field(default=Decimal("50"), gt=Decimal("0"), le=Decimal("100"))
    single_exec_max_usdt: Decimal = Field(default=Decimal("500"), gt=Decimal("0"))
    max_active_open_tasks: int = Field(default=3, ge=1, le=20)
    min_conservative_net_apr_pct: Decimal = Field(default=Decimal("30"))
    exit_conservative_net_apr_pct: Decimal = Field(default=Decimal("10"))
    min_24h_consistency_pct: Decimal = Field(default=Decimal("80"), ge=Decimal("0"), le=Decimal("100"))
    basis_alert_adverse_pct: Decimal = Field(default=Decimal("3"), gt=Decimal("0"))
    basis_reduce_check_adverse_pct: Decimal = Field(default=Decimal("5"), gt=Decimal("0"))
    min_history_coverage_hours: Decimal = Field(default=Decimal("24"), ge=Decimal("0"))
    persistence_discount: Decimal = Field(default=Decimal("0.7"), gt=Decimal("0"), le=Decimal("1"))
    max_borrow_apr_pct: Decimal = Field(default=Decimal("80"), gt=Decimal("0"))
    min_margin_ratio: Decimal = Field(default=Decimal("1.50"), gt=Decimal("1.05"))
    min_depth_coverage_ratio: Decimal = Field(default=Decimal("1.0"), ge=Decimal("0.1"))

    # Hard safety bans
    auto_increase_leverage: bool = False
    allow_cross_exchange: bool = False
    allow_onchain_wallet: bool = False
    allow_auto_transfer: bool = False

    # Execution & queue automation switches (strictly separated!)
    auto_enqueue_candidates: bool = False
    auto_live_execution_enabled: bool = False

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

    @model_validator(mode="after")
    def _enforce_hard_bans(self) -> "GlobalRiskConfig":
        if self.auto_increase_leverage:
            raise ValueError("auto_increase_leverage is strictly forbidden.")
        if self.allow_cross_exchange:
            raise ValueError("allow_cross_exchange is strictly forbidden (OKX single-venue only).")
        if self.allow_onchain_wallet:
            raise ValueError("allow_onchain_wallet is strictly forbidden.")
        if self.total_strategy_max_equity_pct < self.single_coin_max_equity_pct:
            raise ValueError(
                "total_strategy_max_equity_pct must be >= single_coin_max_equity_pct."
            )
        if not self.rate_limit_backoff_seq_sec:
            self.rate_limit_backoff_seq_sec = [5.0, 10.0, 30.0, 60.0]
        return self

    def to_json_dict(self) -> dict[str, Any]:
        return json.loads(self.model_dump_json())


class CapitalReservationManager:
    """
    Centralizes per-currency mutex locks and account-level notional/equity reservations
    across competing snipe and arbitrage tasks.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._coin_owner: dict[str, str] = {}
        self._reserved_usdt_by_task: dict[str, Decimal] = {}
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
        Attempt to acquire coin-level exclusivity and reserve account-level notional capacity.
        Returns `(granted, granted_usdt, reason)`.
        """
        ccy_u = ccy.strip().upper()
        async with self._lock:
            if risk_cfg.pause_new_tasks:
                return False, Decimal("0"), "全局已开启暂停全部新任务"
            if risk_cfg.reduce_only_mode:
                return False, Decimal("0"), "全局处于仅降敞口模式 (reduce_only)"

            owner = self._coin_owner.get(ccy_u)
            if owner is not None and owner != task_id:
                return False, Decimal("0"), f"币种 {ccy_u} 已被任务 {owner} 锁定，禁止重复抢币"

            if task_id not in self._reserved_usdt_by_task and active_open_count >= risk_cfg.max_active_open_tasks:
                return (
                    False,
                    Decimal("0"),
                    f"同时活跃建仓任务已达上限 ({active_open_count}/{risk_cfg.max_active_open_tasks})",
                )

            if account_equity_usd <= Decimal("0"):
                return False, Decimal("0"), "账户净权益 <= 0，无法分配开仓额度"

            single_coin_cap = account_equity_usd * (
                risk_cfg.single_coin_max_equity_pct / Decimal("100")
            )
            total_cap = account_equity_usd * (
                risk_cfg.total_strategy_max_equity_pct / Decimal("100")
            )
            already_reserved_other = sum(
                (v for k, v in self._reserved_usdt_by_task.items() if k != task_id),
                Decimal("0"),
            )

            coin_room = single_coin_cap - existing_coin_notional_usdt
            total_room = total_cap - existing_total_notional_usdt - already_reserved_other
            allowed = min(
                requested_usdt,
                risk_cfg.single_exec_max_usdt,
                coin_room,
                total_room,
            )
            if allowed <= Decimal("0"):
                return (
                    False,
                    Decimal("0"),
                    f"受全局权益上限限制 (coin_room={coin_room:.2f}, total_room={total_room:.2f})",
                )

            self._coin_owner[ccy_u] = task_id
            self._reserved_usdt_by_task[task_id] = allowed
            return True, allowed, "ok"

    async def release(self, task_id: str, ccy: str | None = None) -> None:
        async with self._lock:
            self._reserved_usdt_by_task.pop(task_id, None)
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
