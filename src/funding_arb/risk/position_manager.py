"""Independent Arbitrage Position Risk Manager: background patrol, forced-repay/ADL detection, emergency reduction, and close/repay verification."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Any
import uuid

from loguru import logger

from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    InstrumentType,
    MarginMode,
    OrderSide,
    OrderType,
    VenueId,
)
from funding_arb.core.types import (
    AccountHealth,
    ActiveExecutionAllowance,
    OrderRequest,
    PendingMarketHedge,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    now_ms,
)
from funding_arb.risk.global_risk import GlobalRiskConfig
from funding_arb.risk.unwind import repay_unused_borrowed_asset
from funding_arb.strategy.premium import compute_basis_pnl_usdt

_ZERO = Decimal("0")
_PCT = Decimal("100")
_DUST_BASE = Decimal("0.0001")
_ABNORMAL_DELTA_USDT = Decimal("50")
# One hour of interest, which may be charged between a task's last account sample and its sale,
# or once more after a close. Up to this value a leg may also stay or change on its own: on
# 2027-01-01 a debt of 16 NOT, half a cent, raised 74 alarms.
_INTEREST_USDT = Decimal("5")
_PRICE_AGE_SEC = 600  # Good enough to tell a trifle from a position.


@dataclass(frozen=True, slots=True)
class ManagedPositionReport:
    """Comprehensive live health, nullable PnL, exit signal, and patrol action snapshot."""

    base_ccy: str
    spot_symbol: str
    perp_symbol: str
    direction: ArbDirection
    spot_net_base: Decimal
    spot_cash_base: Decimal
    spot_liability_base: Decimal
    spot_accrued_interest_base: Decimal
    perp_base: Decimal
    perp_unrealized_pnl_usd: Decimal
    net_delta_base: Decimal
    net_delta_usdt: Decimal
    mark_price: Decimal
    realized_funding_usd: Decimal | None
    realized_borrow_interest_usd: Decimal | None
    basis_floating_pnl_usd: Decimal | None
    estimated_exit_cost_usd: Decimal
    estimated_net_exit_pnl_usd: Decimal | None
    margin_ratio: Decimal | None
    forced_repay_risk: bool
    adl_level: int | None
    passive_reduction_detected: bool
    passive_reduction_detail: str
    exit_signal: str | None
    exit_reason: str
    ts_ms: int
    realized_trading_fee_usd: Decimal | None = None
    adverse_basis_pct: Decimal | None = None
    data_completeness_note: str = ""
    action_taken: str = ""


class PositionRiskManager:
    """
    Independently monitors established arbitrage positions in a persistent background loop
    even when the browser UI is closed or snipe tasks have stopped.

    V2.1 production guarantees:
    - Persistent background patrol loop (`start()` / `stop()` / `run_patrol_once()`).
    - Immediately halts new opening on affected coins upon forced-repay, ADL, abnormal delta,
      margin breach, or exit signal.
    - Re-verifies latest REST state before any reduction, strictly caps emergency orders to
      strategy-owned quantities (`managed_cap_provider`), re-verifies post-action net Delta,
      and blocks new opening (`has_unresolved_exposures()`) if exposure persists.
    - Distinguishes missing PnL/basis metrics (`None` -> `"未获取"`) from genuine `0`.
    - Fails closed in `verify_position_closed_and_repaid` when interest or order queries fail.
    """

    def __init__(self, *, risk_config: GlobalRiskConfig | None = None) -> None:
        self.risk_config = risk_config or GlobalRiskConfig()
        self._last_leg_snapshot: dict[str, tuple[Decimal, Decimal]] = {}
        self._own_change_until: dict[str, float] = {}
        self._seen_prices: dict[str, tuple[Decimal, float]] = {}
        self._entry_basis_by_ccy: dict[str, tuple[Decimal, Decimal]] = {}
        self._action_taken_by_ccy: dict[str, str] = {}
        self._unresolved_blocks: dict[str, str] = {}
        self._latest_reports: list[ManagedPositionReport] = []
        self._last_patrol_ts_ms: int | None = None
        self._last_patrol_error: str | None = None
        self._patrol_count: int = 0

        self._gateway_provider: Callable[[], Awaitable[Any]] | None = None
        self._managed_ccys_provider: Callable[[], Awaitable[set[str] | list[str]]] | None = None
        self._managed_cap_provider: Callable[[str], Awaitable[Decimal]] | None = None
        self._stop_open_tasks_fn: Callable[[str, str], Awaitable[Any]] | None = None
        self._realized_pnl_provider: Callable[[set[str] | None], Awaitable[dict[str, Any]]] | None = (
            None
        )
        self._funding_rates_provider: Callable[[], Awaitable[dict[str, Decimal]]] | None = None
        self._borrow_rates_provider: Callable[[], Awaitable[dict[str, Decimal]]] | None = None
        self._spot_prices_provider: Callable[[set[str]], Awaitable[dict[str, Decimal]]] | None = None
        self._alert_callback: Callable[[str, str, str], Awaitable[None]] | None = None
        self._emergency_closing_checker: Callable[[], bool] | None = None
        self._emergency_reduce_executor: (
            Callable[[ManagedPositionReport, Decimal, Any], Awaitable[str]] | None
        ) = None
        self._on_patrol_change: Callable[[], None] | None = None

        self._patrol_task: asyncio.Task[None] | None = None
        self._patrol_lock = asyncio.Lock()
        self._pending_hedges: Callable[[], dict[str, PendingMarketHedge]] = dict
        self._active_tasks_provider: Callable[[], dict[str, ActiveExecutionAllowance]] = dict
        self._running = False

    def update_risk_config(self, risk_config: GlobalRiskConfig) -> None:
        self.risk_config = risk_config

    def record_entry_basis(
        self, ccy: str, open_spot_price: Decimal, open_perp_price: Decimal
    ) -> None:
        if open_spot_price > _ZERO and open_perp_price > _ZERO:
            self._entry_basis_by_ccy[ccy.strip().upper()] = (open_spot_price, open_perp_price)

    def has_unresolved_exposures(self) -> bool:
        return bool(self._unresolved_blocks)

    def unresolved_blocks(self) -> dict[str, str]:
        return dict(self._unresolved_blocks)

    def status_snapshot(self) -> dict[str, Any]:
        return {
            "running": self._running and self._patrol_task is not None and not self._patrol_task.done(),
            "poll_interval_sec": self.risk_config.position_risk_poll_sec,
            "patrol_count": self._patrol_count,
            "last_patrol_ts_ms": self._last_patrol_ts_ms,
            "last_patrol_error": self._last_patrol_error,
            "unresolved_blocks": dict(self._unresolved_blocks),
            "action_taken_by_ccy": dict(self._action_taken_by_ccy),
            "auto_emergency_reduce_enabled": self.risk_config.auto_emergency_reduce_enabled,
            "auto_exit_on_signal_enabled": self.risk_config.auto_exit_on_signal_enabled,
        }

    def configure_runtime(
        self,
        *,
        gateway_provider: Callable[[], Awaitable[Any]] | None = None,
        managed_ccys_provider: Callable[[], Awaitable[set[str] | list[str]]] | None = None,
        managed_cap_provider: Callable[[str], Awaitable[Decimal]] | None = None,
        stop_open_tasks_fn: Callable[[str, str], Awaitable[Any]] | None = None,
        realized_pnl_provider: Callable[[set[str] | None], Awaitable[dict[str, Any]]] | None = None,
        funding_rates_provider: Callable[[], Awaitable[dict[str, Decimal]]] | None = None,
        borrow_rates_provider: Callable[[], Awaitable[dict[str, Decimal]]] | None = None,
        spot_prices_provider: Callable[[set[str]], Awaitable[dict[str, Decimal]]] | None = None,
        alert_callback: Callable[[str, str, str], Awaitable[None]] | None = None,
        emergency_closing_checker: Callable[[], bool] | None = None,
        emergency_reduce_executor: Callable[[ManagedPositionReport, Decimal, Any], Awaitable[str]]
        | None = None,
        on_patrol_change: Callable[[], None] | None = None,
        pending_hedges_provider: Callable[[], dict[str, PendingMarketHedge]] | None = None,
        active_tasks_provider: Callable[[], dict[str, ActiveExecutionAllowance]] | None = None,
    ) -> None:
        if gateway_provider is not None:
            self._gateway_provider = gateway_provider
        if managed_ccys_provider is not None:
            self._managed_ccys_provider = managed_ccys_provider
        if managed_cap_provider is not None:
            self._managed_cap_provider = managed_cap_provider
        if stop_open_tasks_fn is not None:
            self._stop_open_tasks_fn = stop_open_tasks_fn
        if realized_pnl_provider is not None:
            self._realized_pnl_provider = realized_pnl_provider
        if funding_rates_provider is not None:
            self._funding_rates_provider = funding_rates_provider
        if borrow_rates_provider is not None:
            self._borrow_rates_provider = borrow_rates_provider
        if spot_prices_provider is not None:
            self._spot_prices_provider = spot_prices_provider
        if alert_callback is not None:
            self._alert_callback = alert_callback
        if emergency_closing_checker is not None:
            self._emergency_closing_checker = emergency_closing_checker
        if emergency_reduce_executor is not None:
            self._emergency_reduce_executor = emergency_reduce_executor
        if pending_hedges_provider is not None:
            self._pending_hedges = pending_hedges_provider
        if active_tasks_provider is not None:
            self._active_tasks_provider = active_tasks_provider
        if on_patrol_change is not None:
            self._on_patrol_change = on_patrol_change

    def start(self) -> None:
        if self._running and self._patrol_task is not None and not self._patrol_task.done():
            return
        self._running = True
        self._patrol_task = asyncio.create_task(
            self._patrol_loop(), name="position-risk-patrol"
        )

    async def stop(self) -> None:
        self._running = False
        if self._patrol_task is not None and not self._patrol_task.done():
            self._patrol_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._patrol_task
        self._patrol_task = None

    async def _patrol_loop(self) -> None:
        while self._running:
            try:
                await self.run_patrol_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._last_patrol_error = str(exc)
                logger.warning(f"PositionRiskManager background patrol error: {exc}")
            interval = max(1.0, float(self.risk_config.position_risk_poll_sec or 10.0))
            await asyncio.sleep(interval)

    @staticmethod
    def _exposed_ccys(
        balances: dict[str, SpotBalanceSnapshot],
        swap_positions: list[PerpPositionSnapshot],
        managed_ccys: set[str] | None,
    ) -> set[str]:
        """Coins with a perpetual position or debt: the ones a patrol reports."""
        ccys = {p.base_ccy.upper() for p in swap_positions if p.position_base != _ZERO}
        for ccy, bal in balances.items():
            u = ccy.upper()
            if u in {"USDT", "USDC", "USD", "FDUSD", "TUSD", "DAI"}:
                continue
            if bal.liability_base > _ZERO or bal.interest_base > _ZERO:
                ccys.add(u)
        if managed_ccys is not None:
            ccys &= {c.upper() for c in managed_ccys}
        return ccys

    def evaluate_positions(
        self,
        *,
        health: AccountHealth | None,
        balances: dict[str, SpotBalanceSnapshot],
        swap_positions: list[PerpPositionSnapshot],
        funding_rates_apr: dict[str, Decimal] | None = None,
        borrow_rates_apr: dict[str, Decimal] | None = None,
        realized_funding_by_ccy: dict[str, Decimal | None] | None = None,
        realized_interest_by_ccy: dict[str, Decimal | None] | None = None,
        realized_fees_by_ccy: dict[str, Decimal | None] | None = None,
        entry_basis_by_ccy: dict[str, tuple[Decimal, Decimal]] | None = None,
        risk_state: dict[str, Any] | None = None,
        spot_prices: dict[str, Decimal] | None = None,
        managed_ccys: set[str] | None = None,
        est_exit_fee_bps: Decimal = Decimal("12"),
        action_taken_by_ccy: dict[str, str] | None = None,
        active_tasks_by_ccy: dict[str, ActiveExecutionAllowance] | None = None,
    ) -> list[ManagedPositionReport]:
        ts = now_ms()
        if entry_basis_by_ccy:
            for k, v in entry_basis_by_ccy.items():
                self.record_entry_basis(k, v[0], v[1])

        pos_by_ccy = {p.base_ccy.upper(): p for p in swap_positions if p.position_base != _ZERO}
        all_ccys = self._exposed_ccys(balances, swap_positions, managed_ccys)

        forced_repay_global = bool(
            risk_state and str(risk_state.get("atRisk") or "").lower() in {"true", "1"}
        )

        reports: list[ManagedPositionReport] = []
        for ccy in sorted(all_ccys):
            pos = pos_by_ccy.get(ccy)
            bal = balances.get(ccy)
            spot_net = bal.equity_base if bal is not None else _ZERO
            spot_cash = bal.cash_balance_base if bal is not None else _ZERO
            spot_liab = bal.liability_base if bal is not None else _ZERO
            spot_int = bal.interest_base if bal is not None else _ZERO
            perp_base = pos.position_base if pos is not None else _ZERO
            perp_upl = pos.unrealized_pnl_usd if pos is not None else _ZERO
            mark_px = (
                pos.mark_price
                if (pos is not None and pos.mark_price > _ZERO)
                else ((spot_prices or {}).get(ccy) or _ZERO)
            )
            direction = (
                ArbDirection.POSITIVE
                if (perp_base < _ZERO or (perp_base == _ZERO and spot_net >= _ZERO))
                else ArbDirection.NEGATIVE
            )
            net_delta_base = spot_net + perp_base
            net_delta_usdt = net_delta_base * mark_px
            active = (active_tasks_by_ccy or {}).get(ccy)
            delta_limit = (
                max(_ABNORMAL_DELTA_USDT, active.hard_max_unhedged_usdt)
                if active is not None
                else _ABNORMAL_DELTA_USDT
            )

            def matters(qty: Decimal, px: Decimal = mark_px) -> bool:
                # Without a price nobody knows, so then it does.
                return qty > _DUST_BASE and not _ZERO < qty * px <= _INTEREST_USDT

            # Detect passive leg reduction (forced repay / liquidation / ADL)
            passive_reduced = False
            passive_detail = ""
            prev = self._last_leg_snapshot.get(ccy)
            if prev is not None and time.monotonic() >= self._own_change_until.get(ccy, 0.0):
                prev_spot, prev_perp = prev
                spot_drop = abs(prev_spot) - abs(spot_net)
                perp_drop = abs(prev_perp) - abs(perp_base)
                is_expected_close_slice = (
                    active is not None
                    and active.action == ArbAction.CLOSE
                    and abs(net_delta_usdt) <= delta_limit
                )
                if not is_expected_close_slice:
                    if matters(spot_drop) and abs(perp_drop) < spot_drop * Decimal("0.2"):
                        passive_reduced = True
                        passive_detail = (
                            f"现货/借币负债被动减少 {spot_drop} {ccy}（疑似强制还币），永续未同步减仓"
                        )
                    elif matters(perp_drop) and abs(spot_drop) < perp_drop * Decimal("0.2"):
                        passive_reduced = True
                        passive_detail = (
                            f"永续仓位被动减少 {perp_drop} {ccy}（疑似 ADL/强平），现货腿未同步减仓"
                        )
            self._last_leg_snapshot[ccy] = (spot_net, perp_base)

            adl_level = pos.adl_level if pos is not None else None
            if adl_level is not None and adl_level >= 4 and not passive_detail:
                passive_detail = f"永续 ADL 风险等级偏高 (adl={adl_level}/5)"

            notional_usdt = max(abs(spot_net), abs(perp_base)) * mark_px
            exit_cost = notional_usdt * (est_exit_fee_bps / Decimal("10000"))

            missing_notes: list[str] = []
            basis_pnl: Decimal | None = None
            adverse_basis_pct: Decimal | None = None
            if ccy in self._entry_basis_by_ccy and mark_px > _ZERO:
                open_sp, open_pp = self._entry_basis_by_ccy[ccy]
                spot_px_now = (spot_prices or {}).get(ccy) or mark_px
                basis_pnl = compute_basis_pnl_usdt(
                    qty_base=min(abs(spot_net), abs(perp_base)),
                    open_spot_price=open_sp,
                    open_perp_price=open_pp,
                    close_spot_price=spot_px_now,
                    close_perp_price=mark_px,
                    direction=direction,
                )
                if open_sp > _ZERO and spot_px_now > _ZERO:
                    entry_basis_pct = ((open_pp - open_sp) / open_sp) * _PCT
                    cur_basis_pct = ((mark_px - spot_px_now) / spot_px_now) * _PCT
                    # Adverse move for NEGATIVE arb = perp discount deepens (cur < entry)
                    # Adverse move for POSITIVE arb = perp premium narrows/inverts (cur < entry)
                    adverse_basis_pct = max(_ZERO, entry_basis_pct - cur_basis_pct)
            else:
                missing_notes.append("开仓基差未获取")

            real_funding: Decimal | None = (
                realized_funding_by_ccy.get(ccy)
                if realized_funding_by_ccy is not None
                else None
            )
            if real_funding is None:
                missing_notes.append("资金费账单未获取")

            real_interest: Decimal | None = (
                realized_interest_by_ccy.get(ccy)
                if realized_interest_by_ccy is not None
                else None
            )
            if real_interest is None:
                missing_notes.append("借币利息未获取")

            real_fee: Decimal | None = (
                realized_fees_by_ccy.get(ccy)
                if realized_fees_by_ccy is not None
                else None
            )

            if real_funding is not None and real_interest is not None:
                est_net_exit: Decimal | None = (
                    real_funding
                    - real_interest
                    - (real_fee or _ZERO)
                    + (basis_pnl or _ZERO)
                    - exit_cost
                )
            else:
                est_net_exit = None

            f_apr = (funding_rates_apr or {}).get(ccy)
            b_apr = (borrow_rates_apr or {}).get(ccy, _ZERO)
            exit_sig: str | None = None
            exit_reason = ""
            mgn_ratio = health.margin_ratio if health is not None else None
            if passive_reduced:
                exit_sig = "emergency_exposure"
                exit_reason = passive_detail
            elif forced_repay_global:
                exit_sig = "forced_repay_risk"
                exit_reason = "账户处于风险预警状态 (atRisk=true)"
            elif abs(net_delta_usdt) > delta_limit or (
                matters(abs(net_delta_base))
                and (
                    (active is None and spot_liab > _DUST_BASE and perp_base == _ZERO)
                    or mark_px <= _ZERO
                )
            ):
                exit_sig = "emergency_exposure"
                exit_reason = (
                    f"净敞口异常 Delta={net_delta_base} {ccy} (${net_delta_usdt:.2f} USDT)"
                )
            elif (
                self.risk_config.margin_ratio_gate_enabled
                and mgn_ratio is not None
                and mgn_ratio < self.risk_config.min_margin_ratio
            ):
                exit_sig = "margin_risk"
                exit_reason = (
                    f"维持保证金率 {mgn_ratio:.2f} < 安全线 {self.risk_config.min_margin_ratio:.2f}"
                )
            elif (
                adverse_basis_pct is not None
                and adverse_basis_pct >= self.risk_config.basis_reduce_check_adverse_pct
            ):
                exit_sig = "adverse_basis_exit"
                exit_reason = (
                    f"基差逆向波动 {adverse_basis_pct:.2f}% >= 退出复核阈值 "
                    f"{self.risk_config.basis_reduce_check_adverse_pct:.2f}%"
                )
            elif f_apr is not None:
                net_apr = f_apr - (b_apr if direction == ArbDirection.NEGATIVE else _ZERO)
                if net_apr < _ZERO:
                    exit_sig = "negative_net_yield"
                    exit_reason = f"预计净年化已转负 ({net_apr:.2f}%)"
                elif net_apr < self.risk_config.exit_conservative_net_apr_pct:
                    exit_sig = "funding_decay_exit"
                    exit_reason = (
                        f"净年化 {net_apr:.2f}% 低于滞回退出阈值 "
                        f"{self.risk_config.exit_conservative_net_apr_pct:.2f}%"
                    )

            act_taken = (
                (action_taken_by_ccy or {}).get(ccy)
                or self._action_taken_by_ccy.get(ccy, "")
            )
            reports.append(
                ManagedPositionReport(
                    base_ccy=ccy,
                    spot_symbol=f"{ccy}-USDT",
                    perp_symbol=pos.symbol if pos is not None else f"{ccy}-USDT-SWAP",
                    direction=direction,
                    spot_net_base=spot_net,
                    spot_cash_base=spot_cash,
                    spot_liability_base=spot_liab,
                    spot_accrued_interest_base=spot_int,
                    perp_base=perp_base,
                    perp_unrealized_pnl_usd=perp_upl,
                    net_delta_base=net_delta_base,
                    net_delta_usdt=net_delta_usdt,
                    mark_price=mark_px,
                    realized_funding_usd=real_funding,
                    realized_borrow_interest_usd=real_interest,
                    realized_trading_fee_usd=real_fee,
                    basis_floating_pnl_usd=basis_pnl,
                    estimated_exit_cost_usd=exit_cost,
                    estimated_net_exit_pnl_usd=est_net_exit,
                    margin_ratio=mgn_ratio,
                    forced_repay_risk=forced_repay_global
                    or (adl_level is not None and adl_level >= 4),
                    adl_level=adl_level,
                    passive_reduction_detected=passive_reduced,
                    passive_reduction_detail=passive_detail,
                    exit_signal=exit_sig,
                    exit_reason=exit_reason,
                    ts_ms=ts,
                    adverse_basis_pct=adverse_basis_pct,
                    data_completeness_note="；".join(missing_notes),
                    action_taken=act_taken,
                )
            )
        return reports

    async def _default_emergency_reduce(
        self, report: ManagedPositionReport, cap_qty: Decimal, gw: Any
    ) -> str:
        """
        Execute an authorized emergency hedge/reduction order strictly capped by `cap_qty`
        (the strategy-owned open quantity). NEVER sends an order larger than `cap_qty`.
        """
        abs_delta = abs(report.net_delta_base)
        qty = min(abs_delta, cap_qty).quantize(Decimal("0.0001"))
        if qty <= _ZERO:
            return "skip_zero_qty_after_cap"

        cid = f"risk{uuid.uuid4().hex[:12]}"
        venue_id = getattr(getattr(gw, "config", None), "venue", VenueId.OKX)
        if report.net_delta_base > _ZERO:
            # Excess positive delta: close long perp first if perp > 0, else sell spot
            if report.perp_base > _ZERO:
                order_qty = min(qty, report.perp_base)
                req = OrderRequest(
                    client_order_id=cid,
                    venue=venue_id,
                    symbol=report.perp_symbol,
                    inst_type=InstrumentType.PERP,
                    side=OrderSide.SELL,
                    order_type=OrderType.MARKET,
                    qty_base=order_qty,
                    reduce_only=True,
                    margin_mode=MarginMode.CROSS,
                    tag="riskunwind",
                )
            else:
                req = OrderRequest(
                    client_order_id=cid,
                    venue=venue_id,
                    symbol=report.spot_symbol,
                    inst_type=InstrumentType.SPOT,
                    side=OrderSide.SELL,
                    order_type=OrderType.MARKET,
                    qty_base=qty,
                    margin_mode=MarginMode.CROSS,
                    tag="riskunwind",
                )
        else:
            # Excess negative delta: close short perp first if perp < 0, else buy margin spot to repay liability
            if report.perp_base < _ZERO:
                order_qty = min(qty, abs(report.perp_base))
                req = OrderRequest(
                    client_order_id=cid,
                    venue=venue_id,
                    symbol=report.perp_symbol,
                    inst_type=InstrumentType.PERP,
                    side=OrderSide.BUY,
                    order_type=OrderType.MARKET,
                    qty_base=order_qty,
                    reduce_only=True,
                    margin_mode=MarginMode.CROSS,
                    tag="riskunwind",
                )
            else:
                req = OrderRequest(
                    client_order_id=cid,
                    venue=venue_id,
                    symbol=report.spot_symbol,
                    inst_type=InstrumentType.MARGIN,
                    side=OrderSide.BUY,
                    order_type=OrderType.MARKET,
                    qty_base=qty,
                    margin_mode=MarginMode.CROSS,
                    auto_borrow_repay=True,
                    tag="riskunwind",
                )

        res = await gw.place_order(req)
        return (
            f"emergency_order_sent:{req.symbol}:{req.side.value}:{req.qty_base}:"
            f"status={getattr(getattr(res, 'status', None), 'value', 'submitted')}"
        )

    def expect_leg_change(self, ccy: str, seconds: float = 60.0) -> None:
        """Our own one-legged flatten must not be reported as a forced repayment or ADL."""
        self._own_change_until[ccy.upper()] = time.monotonic() + seconds

    def _hedge_snapshot(self) -> dict[str, PendingMarketHedge]:
        try:
            return self._pending_hedges()
        except Exception as exc:
            logger.warning("Market hedge evidence unavailable: {}", type(exc).__name__)
            return {}

    def _active_tasks_snapshot(self) -> dict[str, ActiveExecutionAllowance]:
        try:
            return dict(self._active_tasks_provider() or {})
        except Exception as exc:
            logger.warning("Active task allowances unavailable: {}", type(exc).__name__)
            return {}

    def _matches_market_hedge(self, rep: ManagedPositionReport, hedge: PendingMarketHedge) -> bool:
        # Never defer external exposure, a shrinking leg, forced repayment or a margin breach.
        return (
            rep.exit_signal == "emergency_exposure" and rep.net_delta_base != _ZERO
            and not rep.passive_reduction_detected and not rep.forced_repay_risk
            and rep.margin_ratio is not None and rep.margin_ratio >= self.risk_config.min_margin_ratio
            and rep.mark_price > _ZERO
            and abs(hedge.baseline_delta * rep.mark_price) <= _ABNORMAL_DELTA_USDT
            # The two REST endpoints are independent. Both legs must have
            # actually existed in this task's short, fill-backed history.
            and any(abs(rep.spot_net_base - s) * rep.mark_price <= _INTEREST_USDT
                    for s in (hedge.spot_base, *(s for s, _ in hedge.previous_legs)))
            and (rep.perp_base == hedge.perp_base
                 or any(rep.perp_base == p for _, p in hedge.previous_legs))
            and rep.base_ccy not in self._unresolved_blocks
        )

    @staticmethod
    def _known_risk_state(state) -> bool:
        return isinstance(state, dict) and str(state.get("atRisk")).lower() in {"true", "false", "1", "0"}

    async def _recheck_market_hedges(
        self, gw, candidates: dict[str, PendingMarketHedge], **inputs,
    ) -> tuple[dict[str, ManagedPositionReport], dict[str, Any]]:
        """Wait only in the patrol. Share a fresh account read across all affected coins."""
        deadline = min(h.deadline_ns for h in candidates.values())
        try:
            # A new batch can fill *during* verification. Re-read only for
            # newly proven progress, never extending the first hedge deadline.
            observed = candidates.copy()
            while True:
                quiet_since = None
                while True:
                    live = self._pending_hedges()
                    now = time.monotonic_ns()
                    if any(c in live and live[c].active and live[c].task_id == h.task_id
                           for c, h in candidates.items()):
                        quiet_since = None
                    else:
                        # Consecutive hedges can briefly be flat between two fills.
                        quiet_since = quiet_since or now
                        if now - quiet_since >= 60_000_000:
                            break
                    if now >= deadline:
                        # A stalled sibling must not pause coins that have already settled.
                        # Recheck the account once, retaining every unresolved signal.
                        break
                    await asyncio.sleep(min(0.02, (deadline - now) / 1_000_000_000))
                # A stale first sample may outlive the hedge while auxiliary PnL is fetched.
                # Missing or failed reads must keep the original emergency signal.
                async with asyncio.timeout(1):
                    (health, balances), positions = await asyncio.gather(
                        gw.get_account_health_and_balances(), gw.get_all_swap_positions()
                    )
                    risk_fn = getattr(gw, "get_account_risk_state", None)
                    risk = await risk_fn() if callable(risk_fn) else {}
                if (not self._known_risk_state(risk) or health.margin_ratio is None
                        or health.margin_ratio < self.risk_config.min_margin_ratio):
                    return {}, {}
                fresh = self.evaluate_positions(
                    health=health, balances=balances, swap_positions=positions, risk_state=risk,
                    managed_ccys=set(candidates), **inputs,
                )
                signals = [r for r in fresh if r.exit_signal]
                if not signals or {r.base_ccy for r in fresh} != set(candidates):
                    break
                latest = self._pending_hedges()
                progressed = {}
                for report in signals:
                    ccy = report.base_ccy
                    prev, current = observed[ccy], latest.get(ccy)
                    if (current is not None and current.task_id == prev.task_id
                            and current.spot_base < prev.spot_base
                            and self._matches_market_hedge(report, current)):
                        progressed[ccy] = current
                if len(progressed) != len(signals) or time.monotonic_ns() >= deadline:
                    # Limit orders can go on selling for longer than this. What is open now is a
                    # newer sale, whose hedge has its own deadline: when that has passed the task
                    # gives no evidence, and the next patrol raises the alarm.
                    fresh = [replace(r, exit_signal=None, exit_reason="")
                             if r.base_ccy in progressed else r for r in fresh]
                    break
                observed.update(progressed)
            return {r.base_ccy: r for r in fresh
                    if r.exit_signal or (not r.forced_repay_risk and r.mark_price > _ZERO
                                         and r.base_ccy in balances)}, risk
        except Exception as exc:
            logger.warning("Market hedge patrol recheck failed: {}", type(exc).__name__)
            return {}, {}

    async def run_patrol_once(self) -> list[ManagedPositionReport]:
        """Execute one full independent risk patrol cycle with verification & authorized reduction."""
        if self._gateway_provider is None:
            return []
        async with self._patrol_lock:
            managed_ccys: set[str] | None = None
            if self._managed_ccys_provider is not None:
                raw_ccys = await self._managed_ccys_provider()
                managed_ccys = {c.strip().upper() for c in raw_ccys}
            if managed_ccys is not None and not managed_ccys:
                self._latest_reports = []
                self._last_patrol_ts_ms = now_ms()
                self._patrol_count += 1
                return []

            gw = await self._gateway_provider()
            if gw is None:
                return []

            # Account reads and PnL collection can straddle a complete hedge.
            before = self._hedge_snapshot()
            active_before = self._active_tasks_snapshot()
            (health, balances), swap_positions = await asyncio.gather(
                gw.get_account_health_and_balances(),
                gw.get_all_swap_positions(),
            )
            after = self._hedge_snapshot()
            active_after = self._active_tasks_snapshot()
            active_tasks = {**active_before, **active_after}
            risk_state: dict[str, Any] = {}
            risk_fn = getattr(gw, "get_account_risk_state", None)
            if callable(risk_fn):
                try:
                    risk_state = await risk_fn()
                except Exception:
                    risk_state = {}
            if not self._known_risk_state(risk_state):
                # Keep normal patrol behavior without allowing a hedge exception.
                before = after = {}

            pnl_data: dict[str, Any] = {}
            if self._realized_pnl_provider is not None:
                with suppress(Exception):
                    pnl_data = await self._realized_pnl_provider(managed_ccys)

            f_aprs: dict[str, Decimal] | None = None
            if self._funding_rates_provider is not None:
                with suppress(Exception):
                    f_aprs = await self._funding_rates_provider()

            b_aprs: dict[str, Decimal] | None = None
            if self._borrow_rates_provider is not None:
                with suppress(Exception):
                    b_aprs = await self._borrow_rates_provider()

            sp_prices: dict[str, Decimal] = {}
            if self._spot_prices_provider is not None:
                query_ccys = managed_ccys or {
                    p.base_ccy.upper() for p in swap_positions if p.position_base != _ZERO
                }
                with suppress(Exception):
                    sp_prices = dict(await self._spot_prices_provider(query_ccys) or {})
            for p in swap_positions:
                if p.mark_price > _ZERO:
                    sp_prices.setdefault(p.base_ccy.upper(), p.mark_price)
            # Closed coins stay managed for good. Pricing them each round filled the
            # order-book quota, so read only coins this patrol will report.
            priced = self._exposed_ccys(balances, swap_positions, managed_ccys) if managed_ccys else set()
            for c_u in sorted(priced):
                if c_u not in sp_prices:
                    with suppress(Exception):
                        bk = await gw.get_orderbook(f"{c_u}-USDT-SWAP", InstrumentType.PERP, depth=1)
                        if bk is not None and bk.mid_price is not None and bk.mid_price > _ZERO:
                            sp_prices[c_u] = bk.mid_price
            # One failed read would make the smallest debt a position of unknown worth.
            now = time.monotonic()
            self._seen_prices.update({c: (px, now) for c, px in sp_prices.items()})
            for c_u in priced - sp_prices.keys():
                px, seen = self._seen_prices.get(c_u, (_ZERO, now))
                if px > _ZERO and now - seen < _PRICE_AGE_SEC:
                    sp_prices[c_u] = px

            reports = self.evaluate_positions(
                health=health,
                balances=balances,
                swap_positions=swap_positions,
                funding_rates_apr=f_aprs,
                borrow_rates_apr=b_aprs,
                realized_funding_by_ccy=pnl_data.get("realized_funding_by_ccy"),
                realized_interest_by_ccy=pnl_data.get("realized_interest_by_ccy"),
                realized_fees_by_ccy=pnl_data.get("realized_fees_by_ccy"),
                entry_basis_by_ccy=pnl_data.get("entry_basis_by_ccy"),
                risk_state=risk_state,
                spot_prices=sp_prices,
                managed_ccys=managed_ccys,
                active_tasks_by_ccy=active_tasks,
            )

            # A fill may reach the local WS after both REST calls, while
            # auxiliary data is loading. Never use it to waive a fresh read.
            latest = self._hedge_snapshot() if self._known_risk_state(risk_state) else {}
            candidates = {}
            for rep in reports:
                for snapshot in (before, after, latest):
                    hedge = snapshot.get(rep.base_ccy)
                    if hedge and self._matches_market_hedge(rep, hedge):
                        candidates[rep.base_ccy] = hedge
                        break

            # Handle every other risk immediately, before waiting on temporary deltas.
            checked = None
            updated_reports: list[ManagedPositionReport] = []
            for rep in sorted(reports, key=lambda r: r.base_ccy in candidates):
                ccy = rep.base_ccy.upper()
                if ccy in candidates:
                    if checked is None:
                        checked, latest_risk = await self._recheck_market_hedges(
                            gw, candidates, spot_prices=sp_prices,
                            funding_rates_apr=f_aprs, borrow_rates_apr=b_aprs,
                            realized_funding_by_ccy=pnl_data.get("realized_funding_by_ccy"),
                            realized_interest_by_ccy=pnl_data.get("realized_interest_by_ccy"),
                            realized_fees_by_ccy=pnl_data.get("realized_fees_by_ccy"),
                        )
                        if latest_risk:
                            # Keep newly observed forced-repayment alerts through verification.
                            risk_state = latest_risk
                    if ccy in checked and checked[ccy].exit_signal is None:
                        logger.info(
                            "Market hedge patrol: {} only hedges its own sales, {:.0f} USDT open",
                            ccy, checked[ccy].net_delta_usdt)
                    rep = checked.get(ccy, rep)
                action_taken = self._action_taken_by_ccy.get(ccy, "")

                if rep.exit_signal is None:
                    if abs(rep.net_delta_usdt) <= _ABNORMAL_DELTA_USDT:
                        self._unresolved_blocks.pop(ccy, None)
                    updated_reports.append(replace(rep, action_taken=action_taken))
                    continue

                # 1. Immediately halt new opening for this coin
                if ccy not in self._unresolved_blocks:  # Once, not at every patrol.
                    hedge = self._hedge_snapshot().get(ccy)
                    logger.warning(
                        "Position risk patrol alarm: {} {} {} (coins {}, perpetuals {}; task {})",
                        ccy, rep.exit_signal, rep.exit_reason, rep.spot_net_base, rep.perp_base,
                        hedge and f"has {hedge.spot_base} and {hedge.perp_base} now, "
                        f"{hedge.baseline_delta} before, {len(hedge.previous_legs)} changes in 2 s")
                if self._stop_open_tasks_fn is not None:
                    with suppress(Exception):
                        await self._stop_open_tasks_fn(ccy, rep.exit_signal)

                # 2. Re-verify fresh REST account state before taking action
                re_active_before = self._active_tasks_snapshot()
                (fresh_health, fresh_bals), fresh_pos = await asyncio.gather(
                    gw.get_account_health_and_balances(),
                    gw.get_all_swap_positions(),
                )
                re_active_after = self._active_tasks_snapshot()
                re_eval = self.evaluate_positions(
                    health=fresh_health,
                    balances=fresh_bals,
                    swap_positions=fresh_pos,
                    funding_rates_apr=f_aprs,
                    borrow_rates_apr=b_aprs,
                    realized_funding_by_ccy=pnl_data.get("realized_funding_by_ccy"),
                    realized_interest_by_ccy=pnl_data.get("realized_interest_by_ccy"),
                    realized_fees_by_ccy=pnl_data.get("realized_fees_by_ccy"),
                    risk_state=risk_state,
                    spot_prices=sp_prices,
                    managed_ccys={ccy},
                    active_tasks_by_ccy={**re_active_before, **re_active_after},
                )
                fresh_rep = re_eval[0] if re_eval else rep

                if ccy in candidates and fresh_rep.exit_signal is None:
                    # A late hedge settled during stop_entries. Do not execute a stale exit
                    # or undo the stop (which may also have been requested manually).
                    self._action_taken_by_ccy[ccy] = "halted_new_open;signal_cleared"
                    updated_reports.append(replace(fresh_rep, action_taken=self._action_taken_by_ccy[ccy]))
                    continue

                # 3. Query strict strategy-owned position cap (NEVER touch manual positions)
                cap_qty = abs(fresh_rep.net_delta_base)
                if self._managed_cap_provider is not None:
                    try:
                        cap_qty = await self._managed_cap_provider(ccy)
                    except Exception as exc:
                        cap_qty = _ZERO
                        self._unresolved_blocks[ccy] = f"cap_query_failed:{exc}"

                is_emergency = fresh_rep.exit_signal in {
                    "emergency_exposure",
                    "forced_repay_risk",
                    "margin_risk",
                }
                is_closing = (
                    callable(self._emergency_closing_checker)
                    and self._emergency_closing_checker()
                )
                authorized = (
                    self.risk_config.auto_emergency_reduce_enabled
                    if is_emergency
                    else self.risk_config.auto_exit_on_signal_enabled
                )

                if cap_qty <= _ZERO:
                    action_taken = "halted_new_open;zero_strategy_cap(manual_protected)"
                    if is_emergency and abs(fresh_rep.net_delta_usdt) > _ABNORMAL_DELTA_USDT:
                        self._unresolved_blocks[ccy] = fresh_rep.exit_reason
                elif is_closing:
                    action_taken = "halted_new_open;emergency_closing_in_progress"
                elif not authorized:
                    action_taken = (
                        f"halted_new_open;alert_only("
                        f"{'auto_emergency_reduce_enabled' if is_emergency else 'auto_exit_on_signal_enabled'}=False)"
                    )
                    if is_emergency and abs(fresh_rep.net_delta_usdt) > _ABNORMAL_DELTA_USDT:
                        self._unresolved_blocks[ccy] = f"{fresh_rep.exit_reason} (未授权自动减仓)"
                    if self._alert_callback is not None:
                        if fresh_rep.forced_repay_risk:
                            with suppress(Exception):
                                await self._alert_callback(
                                    "forced_repay_risk",
                                    "OKX 提示账户有强制还币风险",
                                    "请尽快打开 OKX 查看，必要时还币或减仓。",
                                )
                        with suppress(Exception):
                            await self._alert_callback(
                                "forced_repay_or_adl" if is_emergency else "exit_signal",
                                f"{ccy} 持仓风险巡检预警 ({fresh_rep.exit_signal})",
                                f"{fresh_rep.exit_reason} | {action_taken}",
                            )
                else:
                    # Authorized emergency reduction/exit strictly capped to `cap_qty`
                    try:
                        exec_fn = self._emergency_reduce_executor or self._default_emergency_reduce
                        order_note = await exec_fn(fresh_rep, cap_qty, gw)
                        # 4. Re-verify post-action net delta
                        (_, post_bals), post_pos = await asyncio.gather(
                            gw.get_account_health_and_balances(),
                            gw.get_all_swap_positions(),
                        )
                        post_bal = post_bals.get(ccy)
                        post_p = next(
                            (p for p in post_pos if p.base_ccy.upper() == ccy), None
                        )
                        post_spot = post_bal.equity_base if post_bal is not None else _ZERO
                        post_perp = post_p.position_base if post_p is not None else _ZERO
                        post_px = (
                            post_p.mark_price
                            if post_p is not None and post_p.mark_price > _ZERO
                            else fresh_rep.mark_price
                        )
                        post_delta = post_spot + post_perp
                        post_delta_usdt = abs(post_delta) * post_px
                        if post_delta_usdt <= Decimal("25"):
                            self._unresolved_blocks.pop(ccy, None)
                            action_taken = f"{order_note}|post_delta_ok({post_delta})"
                        else:
                            self._unresolved_blocks[ccy] = (
                                f"post_action_unresolved_delta:{post_delta}({post_delta_usdt:.2f}U)"
                            )
                            action_taken = f"{order_note}|post_delta_unresolved({post_delta})"
                            if self._alert_callback is not None:
                                with suppress(Exception):
                                    await self._alert_callback(
                                        "forced_repay_or_adl",
                                        f"{ccy} 紧急减仓后仍存在残余敞口",
                                        f"{action_taken}，已阻断新增开仓",
                                    )
                    except Exception as exc:
                        self._unresolved_blocks[ccy] = f"emergency_reduce_failed:{exc}"
                        action_taken = f"emergency_reduce_failed:{exc}"
                        if self._alert_callback is not None:
                            with suppress(Exception):
                                await self._alert_callback(
                                    "forced_repay_or_adl",
                                    f"{ccy} 紧急减仓执行失败",
                                    f"{fresh_rep.exit_reason} | error={exc}",
                                )

                self._action_taken_by_ccy[ccy] = action_taken
                updated_reports.append(replace(fresh_rep, action_taken=action_taken))

            updated_reports.sort(key=lambda report: report.base_ccy)
            self._latest_reports = updated_reports
            self._last_patrol_ts_ms = now_ms()
            self._last_patrol_error = None
            self._patrol_count += 1
            if self._on_patrol_change is not None:
                with suppress(Exception):
                    self._on_patrol_change()
            return updated_reports

    async def verify_position_closed_and_repaid(
        self,
        gateway: Any,
        *,
        base_ccy: str,
        spot_symbol: str,
        perp_symbol: str,
        dust_tolerance_usdt: Decimal = Decimal("5"),
        auto_repay_authorized: bool = False,
        managed_order_ids: set[str] | None = None,
    ) -> dict[str, Any]:
        """
        Verify all 6 Section VIII.1 exit completion checks before allowing `CLOSED`.
        Never swallows interest-accrued or open-order query errors (fail closed).
        """
        ccy_u = base_ccy.strip().upper()
        (_, balances), perp_pos = await self._fetch_balances_and_perp(gateway, perp_symbol)
        bal = balances.get(ccy_u)
        spot_net = bal.equity_base if bal is not None else _ZERO
        liab = bal.liability_base if bal is not None else _ZERO
        interest = bal.interest_base if bal is not None else _ZERO

        # Check interest-accrued endpoint WITHOUT swallowing errors
        interest_query_ok = True
        accrued_fn = getattr(gateway, "get_interest_accrued", None)
        if callable(accrued_fn):
            try:
                rows = await accrued_fn(ccy_u, limit=5)
                for r in rows or []:
                    raw_i = r.get("interest")
                    if raw_i not in (None, ""):
                        interest = max(interest, abs(Decimal(str(raw_i))))
            except Exception as exc:
                interest_query_ok = False
                logger.warning(f"verify_position_closed_and_repaid interest query failed: {exc}")

        if (liab > _ZERO or interest > _ZERO) and bal is not None and bal.cash_balance_base > _ZERO:
            await repay_unused_borrowed_asset(
                gateway, ccy_u, balance=bal, authorized=auto_repay_authorized
            )
            (_, balances), perp_pos = await self._fetch_balances_and_perp(gateway, perp_symbol)
            bal = balances.get(ccy_u)
            spot_net = bal.equity_base if bal is not None else _ZERO
            liab = bal.liability_base if bal is not None else _ZERO
            interest = bal.interest_base if bal is not None else _ZERO

        # Check open orders on Spot/Margin/Perp WITHOUT swallowing errors
        orders_query_ok = True
        open_orders_count = 0
        external_open_orders_count = 0
        for sym, it in (
            (spot_symbol, InstrumentType.SPOT),
            (spot_symbol, InstrumentType.MARGIN),
            (perp_symbol, InstrumentType.PERP),
        ):
            try:
                orders = await gateway.get_open_orders(sym, it)
                for o in orders or []:
                    if managed_order_ids is None:
                        open_orders_count += 1
                    else:
                        cid = str(getattr(o, "client_order_id", "") or "").strip()
                        oid = str(getattr(o, "exchange_order_id", "") or "").strip()
                        if (cid and cid in managed_order_ids) or (oid and oid in managed_order_ids):
                            open_orders_count += 1
                        else:
                            external_open_orders_count += 1
            except Exception as exc:
                orders_query_ok = False
                logger.warning(
                    f"verify_position_closed_and_repaid open orders failed ({sym}/{it.value}): {exc}"
                )

        mark_px = Decimal("0")
        with suppress(Exception):
            bk = await gateway.get_orderbook(perp_symbol, InstrumentType.PERP, depth=1)
            if bk.mid_price is not None:
                mark_px = bk.mid_price

        net_delta_base = spot_net + perp_pos
        net_delta_usdt = abs(net_delta_base) * mark_px if mark_px > _ZERO else _ZERO
        perp_usdt = abs(perp_pos) * mark_px if mark_px > _ZERO else abs(perp_pos)

        checks = {
            "perp_closed": perp_pos == _ZERO or perp_usdt <= dust_tolerance_usdt,
            "principal_repaid": liab <= Decimal("0.000001"),
            "interest_repaid": interest_query_ok and interest <= Decimal("0.000001"),
            "no_residual_debt": interest_query_ok and (liab + interest) <= Decimal("0.000001"),
            "delta_within_tolerance": net_delta_usdt <= dust_tolerance_usdt,
            "no_open_orders": orders_query_ok and open_orders_count == 0,
        }
        can_close = all(checks.values())
        return {
            "ccy": ccy_u,
            "can_close": can_close,
            "checks": checks,
            "interest_query_ok": interest_query_ok,
            "orders_query_ok": orders_query_ok,
            "perp_base": str(perp_pos),
            "spot_net_base": str(spot_net),
            "liability_base": str(liab),
            "interest_base": str(interest),
            "net_delta_usdt": str(net_delta_usdt),
            "open_orders_count": open_orders_count,
            "external_open_orders_count": external_open_orders_count,
        }

    @staticmethod
    async def _fetch_balances_and_perp(
        gateway: Any, perp_symbol: str
    ) -> tuple[tuple[Any, dict[str, SpotBalanceSnapshot]], Decimal]:
        get_hb = getattr(gateway, "get_account_health_and_balances", None)
        if callable(get_hb):
            hb = await get_hb()
        else:
            hb = (None, {})
        perp_pos = await gateway.get_net_position_base(perp_symbol, InstrumentType.PERP)
        return hb, perp_pos
