"""Tests for V2 13-state Snipe FSM, adaptive batch sniping, contention locks, and crash recovery."""

from decimal import Decimal
from pathlib import Path

import pytest

from funding_arb.core.enums import (
    ArbDirection,
    InstrumentType,
    SnipeTaskState,
    VenueId,
)
from funding_arb.core.exceptions import InvalidStateTransitionError, RateLimitError
from funding_arb.core.types import (
    AccountHealth,
    BorrowRateSnapshot,
    FundingSnapshot,
    OrderBookSnapshot,
    PriceLevel,
    SpotBalanceSnapshot,
)
from funding_arb.execution.snipe_engine import BorrowSnipeEngine
from funding_arb.execution.snipe_state_machine import SNIPE_STATE_SPECS, SnipeStateMachine
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.risk.global_risk import CapitalReservationManager, GlobalRiskConfig
from funding_arb.storage.state_store import SqliteStateStore


class _FakeSnipeGateway:
    def __init__(self) -> None:
        self.funding_rate = Decimal("-0.002")
        self.borrow_daily = Decimal("0.0001")
        self.max_loan = Decimal("0")
        self.raise_rate_limit = False
        self.fail_reconcile = False
        self.orders_opened: list[Decimal] = []

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=self.funding_rate,
            predicted_rate=self.funding_rate,
            next_funding_ts_ms=1_800_000_000_000,
            interval_hours=Decimal("8"),
        )

    async def get_orderbook(self, symbol: str, inst_type: InstrumentType, depth: int = 20) -> OrderBookSnapshot:
        return OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol=symbol,
            bids=(PriceLevel(Decimal("100"), Decimal("100")),),
            asks=(PriceLevel(Decimal("100.1"), Decimal("100")),),
            inst_type=inst_type,
        )

    async def list_usdt_spot_markets(self) -> dict[str, str]:
        return {"SOL-USDT": "live", "ETH-USDT": "live"}

    async def list_usdt_margin_markets(self) -> set[str]:
        return {"SOL-USDT", "ETH-USDT"}

    async def get_account_health_and_balances(self):
        if self.fail_reconcile:
            raise RuntimeError("exchange_unavailable")
        h = AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("100"),
            margin_ratio=Decimal("50"),
        )
        b = {
            "USDT": SpotBalanceSnapshot(VenueId.OKX, "USDT", Decimal("100000"), Decimal("100000"), Decimal("0"), equity_usd=Decimal("100000"))
        }
        return h, b

    async def get_all_swap_positions(self):
        return []

    async def get_account_interest_limits(self):
        hourly = self.borrow_daily / Decimal("24")
        return {
            "SOL": {
                "ccy": "SOL",
                "daily_rate": self.borrow_daily,
                "hourly_rate": hourly,
                "rate_confirmed": True,
                "loan_quota": Decimal("1000"),
                "surplus_limit": Decimal("1000"),
                "used_limit": Decimal("0"),
            },
            "ETH": {
                "ccy": "ETH",
                "daily_rate": self.borrow_daily,
                "hourly_rate": hourly,
                "rate_confirmed": True,
                "loan_quota": Decimal("1000"),
                "surplus_limit": Decimal("1000"),
                "used_limit": Decimal("0"),
            },
        }

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=self.borrow_daily / Decimal("24"),
            max_borrowable=self.max_loan,
            daily_rate=self.borrow_daily,
        )

    async def get_max_loan_detailed(self, spot_symbols: list[str]):
        if self.raise_rate_limit:
            raise RateLimitError("50011 Too Many Requests", code="50011")
        return ({s: self.max_loan for s in spot_symbols}, {})

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType):
        return []


def test_snipe_fsm_all_13_states_documented_and_guarded() -> None:
    assert len(SNIPE_STATE_SPECS) == 13
    fsm = SnipeStateMachine(SnipeTaskState.DISCOVERED)
    fsm.transition_to(SnipeTaskState.VALIDATING, "check")
    fsm.transition_to(SnipeTaskState.WAITING_BORROW, "zero_quota")
    fsm.transition_to(SnipeTaskState.EXECUTING, "quota_released")
    fsm.transition_to(SnipeTaskState.HEDGING, "spot_filled")
    fsm.transition_to(SnipeTaskState.PARTIALLY_FILLED, "batch_done")
    fsm.transition_to(SnipeTaskState.ACTIVE, "target_done")
    fsm.transition_to(SnipeTaskState.EXITING, "exit")
    fsm.transition_to(SnipeTaskState.REPAYING, "closed_legs")
    fsm.transition_to(SnipeTaskState.RECONCILING, "verify")
    fsm.transition_to(SnipeTaskState.CLOSED, "all_clear")
    with pytest.raises(InvalidStateTransitionError):
        fsm.transition_to(SnipeTaskState.WAITING_BORROW, "illegal")


@pytest.mark.asyncio
async def test_snipe_engine_wait_recover_partial_deplete_and_stop_conditions(tmp_path: Path) -> None:
    store = SqliteStateStore(tmp_path / "snipe.sqlite3")
    await store.initialize()
    gw = _FakeSnipeGateway()
    alerts: list[tuple[str, str]] = []

    child_status: dict[str, dict] = {}

    async def _launcher(rec, batch_usdt):
        gw.orders_opened.append(batch_usdt)
        cid = f"exec-{len(gw.orders_opened)}"
        child_status[cid] = {
            "exists": True,
            "task_id": cid,
            "is_active": False,
            "is_terminal": True,
            "state": "completed",
            "hedged_base_qty": (batch_usdt / Decimal("100.05")).quantize(Decimal("0.0001")),
            "hedged_notional_usdt": batch_usdt,
            "unhedged_base_qty": Decimal("0"),
            "in_flight_hedge_base": Decimal("0"),
            "has_unknown_orders": False,
            "open_order_count": 0,
            "last_error": "",
        }
        return {"execution_task_id": cid, "planned_notional_usdt": str(batch_usdt)}

    async def _inspector(cid: str):
        return child_status[cid]

    async def _alert(ev, title, msg):
        alerts.append((ev, title))

    # Default safe mode: auto_live_execution_enabled=False
    cfg_safe = GlobalRiskConfig(auto_live_execution_enabled=False, min_depth_coverage_ratio=Decimal("1"))
    engine = BorrowSnipeEngine(
        store=store,
        gateway_provider=lambda_gw(gw),
        risk_config=cfg_safe,
        execution_launcher=_launcher,
        execution_inspector=_inspector,
        alert_callback=_alert,
    )
    await engine.initialize()
    t = await engine.add_task(
        perp_symbol="SOL-USDT-SWAP",
        target_notional_usdt=Decimal("1000"),
        single_exec_max_usdt=Decimal("400"),
        auto_execute_authorized=True,
    )

    # 1. Quota = 0 -> stays WAITING_BORROW, zero orders placed
    s1 = await engine.step_task(t.task_id)
    assert s1.state == SnipeTaskState.WAITING_BORROW
    assert gw.orders_opened == []

    # 2. Quota restores while auto_live_execution_enabled=False -> DryRun only!
    gw.max_loan = Decimal("10")  # 1000U
    s2 = await engine.step_task(t.task_id)
    assert gw.orders_opened == []
    assert "DryRun" in s2.last_failure_reason

    # 3. Enable auto_live_execution_enabled=True -> launches async child, MUST NOT credit before settlement!
    engine.update_risk_config(
        GlobalRiskConfig(
            auto_live_execution_enabled=True,
            max_borrow_apr_enabled=True,
            max_borrow_apr_pct=Decimal("80"),
            min_depth_coverage_ratio=Decimal("1"),
        )
    )
    gw.max_loan = Decimal("3")  # 300.15U partial < 400U single_max
    s3_launch = await engine.step_task(t.task_id)
    assert gw.orders_opened == [Decimal("300.15")]
    assert s3_launch.state == SnipeTaskState.EXECUTING
    assert s3_launch.completed_notional_usdt == Decimal("0")
    assert s3_launch.active_execution_task_id == "exec-1"

    # Second step settles the terminated child after verifying 0 open orders & 0 unhedged exposure
    s3 = await engine.step_task(t.task_id)
    assert s3.completed_notional_usdt == Decimal("300.15")
    assert s3.remaining_notional_usdt == Decimal("699.85")
    assert s3.active_execution_task_id is None
    assert s3.state == SnipeTaskState.WAITING_BORROW  # returns to queue for remaining 699.85U

    # 4. Quota exhausted again -> returns cleanly to waiting without error
    gw.max_loan = Decimal("0")
    s4 = await engine.step_task(t.task_id)
    assert s4.state == SnipeTaskState.WAITING_BORROW
    assert len(gw.orders_opened) == 1

    # 5. Rate limit -> applies backoff without crashing
    gw.raise_rate_limit = True
    await engine.rate_limiter.record_rate_limit("max_loan", "ip")
    s5 = await engine.step_task(t.task_id)
    assert "限频退避" in s5.last_failure_reason
    gw.raise_rate_limit = False

    # 6. Borrow APR spike (after borrow_rate_refresh_sec elapses) -> stops new borrowing while preserving completed position as ACTIVE
    engine._last_borrow_rate_cache = None
    gw.borrow_daily = Decimal("0.01")  # 365% APR > 80% max_borrow_apr_pct
    s6 = await engine.step_task(t.task_id)
    assert s6.state == SnipeTaskState.ACTIVE

    # 7. New task where funding flips positive -> stops new borrowing
    t2 = await engine.add_task(perp_symbol="ETH-USDT-SWAP", target_notional_usdt=Decimal("800"))
    engine._last_borrow_rate_cache = None
    engine._last_funding_cache.clear()
    gw.borrow_daily = Decimal("0.0001")
    gw.funding_rate = Decimal("0.0002")  # flipped positive!
    s_flip = await engine.step_task(t2.task_id)
    assert s_flip.state == SnipeTaskState.PAUSED
    assert "转正" in s_flip.last_failure_reason

    await store.close()


@pytest.mark.asyncio
async def test_coin_contention_mutex_and_startup_reconcile_block(tmp_path: Path) -> None:
    mgr = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    ok1, amt1, _ = await mgr.try_reserve(
        task_id="t1", ccy="SOL", requested_usdt=Decimal("400"),
        account_equity_usd=Decimal("10000"), existing_coin_notional_usdt=Decimal("0"),
        existing_total_notional_usdt=Decimal("0"), risk_cfg=cfg, active_open_count=0,
    )
    assert ok1 is True and amt1 == Decimal("400")
    # Second task competing for SOL must be blocked
    ok2, amt2, reason2 = await mgr.try_reserve(
        task_id="t2", ccy="SOL", requested_usdt=Decimal("400"),
        account_equity_usd=Decimal("10000"), existing_coin_notional_usdt=Decimal("0"),
        existing_total_notional_usdt=Decimal("0"), risk_cfg=cfg, active_open_count=1,
    )
    assert ok2 is False and amt2 == Decimal("0")
    assert "锁定" in reason2
    await mgr.release("t1", "SOL")

    # Startup reconciliation failure blocks auto-opening
    store = SqliteStateStore(tmp_path / "rec.sqlite3")
    await store.initialize()
    gw = _FakeSnipeGateway()
    eng1 = BorrowSnipeEngine(store=store, gateway_provider=lambda_gw(gw))
    await eng1.initialize()
    t = await eng1.add_task(perp_symbol="SOL-USDT-SWAP", target_notional_usdt=Decimal("500"))

    gw.fail_reconcile = True
    eng2 = BorrowSnipeEngine(store=store, gateway_provider=lambda_gw(gw))
    rec_res = await eng2.recover_on_startup()
    assert rec_res["reconciled"] is False
    assert eng2.reconcile_blocked is True
    stepped = await eng2.step_task(t.task_id)
    assert stepped.state == SnipeTaskState.RECONCILING
    await store.close()


def lambda_gw(gw):
    async def _get():
        return gw
    return _get
