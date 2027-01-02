"""Tests ensuring PositionRiskManager respects active Maker+Taker task exposure allowances."""

import time
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.config.schema import (
    AppConfig,
    HedgingConfig,
    QuotingConfig,
    RiskConfig,
    TaskTargetConfig,
)
from funding_arb.core.enums import ArbAction, ArbDirection, TaskState, VenueId
from funding_arb.core.types import (
    AccountHealth,
    ActiveExecutionAllowance,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
)
from funding_arb.risk.global_risk import GlobalRiskConfig
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.server.supervisor import TaskSupervisor


def _health(margin_ratio: str = "5.0") -> AccountHealth:
    return AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=Decimal("50000"),
        available_margin_usd=Decimal("40000"),
        initial_margin_usd=Decimal("10000"),
        maintenance_margin_usd=Decimal("2000"),
        margin_ratio=Decimal(margin_ratio),
    )


def _bal(ccy: str, equity_base: str, liability_base: str = "0") -> dict[str, SpotBalanceSnapshot]:
    eq = Decimal(equity_base)
    liab = Decimal(liability_base)
    return {
        ccy: SpotBalanceSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            cash_balance_base=eq,
            equity_base=eq,
            liability_base=liab,
        )
    }


def _perp(ccy: str, qty_base: str, mark_px: str = "1.0") -> list[PerpPositionSnapshot]:
    q = Decimal(qty_base)
    if q == Decimal("0"):
        return []
    return [
        PerpPositionSnapshot(
            venue=VenueId.OKX,
            symbol=f"{ccy}-USDT-SWAP",
            base_ccy=ccy,
            quote_ccy="USDT",
            position_base=q,
            mark_price=Decimal(mark_px),
        )
    ]


@pytest.mark.asyncio
async def test_healthy_active_open_task_allows_transient_slice_delta() -> None:
    """Mid-task 324U delta and Slice #1 (perp=0) must NOT trigger emergency_exposure within 800U."""
    stopped: list[tuple[str, str]] = []
    pm = PositionRiskManager(risk_config=GlobalRiskConfig(auto_emergency_reduce_enabled=False))

    allowance = {
        "STRK": ActiveExecutionAllowance(
            task_id="okx-strk-neg-open-b507cc",
            action=ArbAction.OPEN,
            hard_max_unhedged_usdt=Decimal("800"),
        )
    }
    gw_mid = SimpleNamespace(
        get_account_health_and_balances=AsyncMock(return_value=(_health(), _bal("STRK", "-24054", "24054"))),
        get_all_swap_positions=AsyncMock(return_value=_perp("STRK", "18024", "0.05375")),
        get_account_risk_state=AsyncMock(return_value={"atRisk": False}),
    )

    async def _stop(ccy: str, reason: str) -> None:
        stopped.append((ccy, reason))

    pm.configure_runtime(
        gateway_provider=AsyncMock(return_value=gw_mid),
        managed_ccys_provider=AsyncMock(return_value=["STRK"]),
        stop_open_tasks_fn=_stop,
        active_tasks_provider=lambda: allowance,
    )

    reps = await pm.run_patrol_once()
    assert len(reps) == 1
    assert reps[0].exit_signal is None
    assert stopped == []

    # Slice #1: spot short filled (-6004 STRK ≈ 324U), perp not filled yet (0)
    gw_slice1 = SimpleNamespace(
        get_account_health_and_balances=AsyncMock(return_value=(_health(), _bal("STRK", "-6004", "6004"))),
        get_all_swap_positions=AsyncMock(return_value=[]),
        get_account_risk_state=AsyncMock(return_value={"atRisk": False}),
    )
    pm2 = PositionRiskManager(risk_config=GlobalRiskConfig(auto_emergency_reduce_enabled=False))
    pm2.configure_runtime(
        gateway_provider=AsyncMock(return_value=gw_slice1),
        managed_ccys_provider=AsyncMock(return_value=["STRK"]),
        spot_prices_provider=AsyncMock(return_value={"STRK": Decimal("0.054")}),
        stop_open_tasks_fn=_stop,
        active_tasks_provider=lambda: allowance,
    )
    reps1 = await pm2.run_patrol_once()
    assert len(reps1) == 1
    assert reps1[0].exit_signal is None
    assert stopped == []


def test_active_open_task_breaching_hard_max_triggers_emergency_exposure() -> None:
    pm = PositionRiskManager()
    allowance = {
        "STRK": ActiveExecutionAllowance(
            task_id="t1",
            action=ArbAction.OPEN,
            hard_max_unhedged_usdt=Decimal("800"),
        )
    }
    reps = pm.evaluate_positions(
        health=_health(),
        balances=_bal("STRK", "-1850", "1850"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": False},
        managed_ccys={"STRK"},
        active_tasks_by_ccy=allowance,
    )
    assert reps[0].exit_signal == "emergency_exposure"
    assert abs(reps[0].net_delta_usdt) == Decimal("850")


def test_forced_repay_and_margin_risk_still_fire_during_active_task() -> None:
    allowance = {
        "STRK": ActiveExecutionAllowance(
            task_id="t1",
            action=ArbAction.OPEN,
            hard_max_unhedged_usdt=Decimal("800"),
        )
    }
    pm = PositionRiskManager(
        risk_config=GlobalRiskConfig(margin_ratio_gate_enabled=True, min_margin_ratio=Decimal("2.0"))
    )
    rep_forced = pm.evaluate_positions(
        health=_health("5.0"),
        balances=_bal("STRK", "-1300", "1300"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": True},
        managed_ccys={"STRK"},
        active_tasks_by_ccy=allowance,
    )
    assert rep_forced[0].exit_signal == "forced_repay_risk"

    rep_margin = pm.evaluate_positions(
        health=_health("1.5"),
        balances=_bal("STRK", "-1300", "1300"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": False},
        managed_ccys={"STRK"},
        active_tasks_by_ccy=allowance,
    )
    assert rep_margin[0].exit_signal == "margin_risk"


def test_close_task_allows_leg_reduction_but_open_task_flags_passive_reduction() -> None:
    # Seed baseline paired position: -1000 spot / +1000 perp
    pm_close = PositionRiskManager()
    pm_close.evaluate_positions(
        health=_health(),
        balances=_bal("STRK", "-1000", "1000"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": False},
        managed_ccys={"STRK"},
    )
    close_allowance = {
        "STRK": ActiveExecutionAllowance(
            task_id="close-1",
            action=ArbAction.CLOSE,
            hard_max_unhedged_usdt=Decimal("500"),
        )
    }
    # Spot bought back 200 STRK first -> -800 / +1000 (200U delta <= 500U)
    rep_close = pm_close.evaluate_positions(
        health=_health(),
        balances=_bal("STRK", "-800", "800"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": False},
        managed_ccys={"STRK"},
        active_tasks_by_ccy=close_allowance,
    )
    assert rep_close[0].exit_signal is None
    assert not rep_close[0].passive_reduction_detected

    # Same shrinkage during an OPEN task MUST still flag passive_reduction_detected
    pm_open = PositionRiskManager()
    pm_open.evaluate_positions(
        health=_health(),
        balances=_bal("STRK", "-1000", "1000"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": False},
        managed_ccys={"STRK"},
    )
    open_allowance = {
        "STRK": ActiveExecutionAllowance(
            task_id="open-1",
            action=ArbAction.OPEN,
            hard_max_unhedged_usdt=Decimal("500"),
        )
    }
    rep_open = pm_open.evaluate_positions(
        health=_health(),
        balances=_bal("STRK", "-800", "800"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": False},
        managed_ccys={"STRK"},
        active_tasks_by_ccy=open_allowance,
    )
    assert rep_open[0].passive_reduction_detected is True
    assert rep_open[0].exit_signal == "emergency_exposure"


def test_idle_position_still_enforces_50u_threshold() -> None:
    pm = PositionRiskManager()
    reps = pm.evaluate_positions(
        health=_health(),
        balances=_bal("STRK", "-1060", "1060"),
        swap_positions=_perp("STRK", "1000", "1.0"),
        risk_state={"atRisk": False},
        managed_ccys={"STRK"},
    )
    assert reps[0].exit_signal == "emergency_exposure"


@pytest.mark.parametrize("debt, px, alarm", [
    ("16", "0.00033", False),  # NOT, 2027-01-01: half a cent of interest after a close, 74 alarms.
    ("4.99", "1", False), ("5.01", "1", True), ("300", "0.02", True),
    ("16", None, True),  # Nobody knows what it is worth.
    ("0.00009", None, False),
])
def test_debt_without_contracts_counts_by_its_worth(debt, px, alarm) -> None:
    reps = PositionRiskManager().evaluate_positions(
        health=_health(),
        balances=_bal("NOT", "-" + debt, debt),
        swap_positions=[],
        risk_state={"atRisk": False},
        spot_prices={"NOT": Decimal(px)} if px else {},
        managed_ccys={"NOT"},
    )
    assert reps[0].exit_signal == ("emergency_exposure" if alarm else None)


@pytest.mark.parametrize("spot, perp, px, alarm", [
    ("-996", "1000", "1", None), ("-994", "1000", "1", "强制还币"),
    ("-1000", "996", "1", None), ("-1000", "994", "1", "ADL"),
    ("-999", "1000", "100", "强制还币"), ("-1000", "999", "100", "ADL"),
    ("-700", "1000", "0.01", None),  # 3 USDT.
])
def test_a_leg_that_shrinks_alone_counts_by_its_worth(spot, perp, px, alarm) -> None:
    pm = PositionRiskManager()
    for spot_now, perp_now in (("-1000", "1000"), (spot, perp)):
        rep = pm.evaluate_positions(
            health=_health(),
            balances=_bal("STRK", spot_now, spot_now[1:]),
            swap_positions=_perp("STRK", perp_now, px),
            risk_state={"atRisk": False},
            managed_ccys={"STRK"},
        )[0]
    assert rep.passive_reduction_detected is (alarm is not None)
    assert alarm is None or rep.exit_signal == "emergency_exposure" and alarm in rep.exit_reason


@pytest.mark.asyncio
async def test_one_failed_price_makes_no_accident_of_a_trifle() -> None:
    """A task that looks for quota of this coin may run for days, with a look every 10 seconds."""
    stopped, px = [], SimpleNamespace(mid_price=Decimal("0.00033"))
    pm = PositionRiskManager(risk_config=GlobalRiskConfig(auto_emergency_reduce_enabled=False))

    async def stop(ccy, reason):
        stopped.append(reason)

    pm.configure_runtime(
        gateway_provider=AsyncMock(return_value=SimpleNamespace(
            get_account_health_and_balances=AsyncMock(
                return_value=(_health(), _bal("NOT", "-16", "16"))),
            get_all_swap_positions=AsyncMock(return_value=[]),
            get_account_risk_state=AsyncMock(return_value={"atRisk": False}),
            get_orderbook=AsyncMock(side_effect=[TimeoutError, px, TimeoutError, TimeoutError]),
        )),
        managed_ccys_provider=AsyncMock(return_value=["NOT"]),
        stop_open_tasks_fn=stop,
    )
    await pm.run_patrol_once()
    assert stopped == ["emergency_exposure"]  # No price was ever seen.
    for _ in range(2):
        await pm.run_patrol_once()
    assert len(stopped) == 1
    pm._seen_prices["NOT"] = px.mid_price, time.monotonic() - 601
    await pm.run_patrol_once()
    assert len(stopped) == 2


def test_supervisor_active_execution_allowances_filters_unhealthy_tasks() -> None:
    sup = object.__new__(TaskSupervisor)

    def _cfg(task_id: str, ccy: str, hm: str) -> AppConfig:
        return AppConfig(
            task=TaskTargetConfig(
                task_id=task_id,
                symbol_base=ccy,
                spot_symbol=f"{ccy}-USDT",
                perp_symbol=f"{ccy}-USDT-SWAP",
                direction=ArbDirection.NEGATIVE,
                action=ArbAction.OPEN,
                target_notional_usdt=Decimal("5000"),
            ),
            quoting=QuotingConfig(single_slice_usdt=Decimal("325")),
            hedging=HedgingConfig(hedge_threshold_usdt=Decimal("150")),
            risk=RiskConfig(hard_max_unhedged_usdt=Decimal(hm)),
        )

    def _managed(
        task_id: str,
        ccy: str,
        hm: str,
        *,
        state: TaskState = TaskState.RUNNING,
        done: bool = False,
        hard_cap_breached: bool = False,
        emergency: bool = False,
        unknown_in_flight: bool = False,
    ):
        acc = SimpleNamespace(has_unknown_in_flight=lambda: unknown_in_flight)
        engine = SimpleNamespace(
            fsm=SimpleNamespace(state=state),
            _hard_cap_breached=hard_cap_breached,
            _emergency_triggered=emergency,
            accumulator=acc,
        )
        return SimpleNamespace(task_id=task_id, config=_cfg(task_id, ccy, hm), engine=engine, done=done)

    sup._active_tasks = {
        "ok-task": _managed("ok-task", "STRK", "800", state=TaskState.HEDGING),
        "paused_risk": _managed("paused_risk", "AAA", "800", state=TaskState.PAUSED_RISK),
        "done-task": _managed("done-task", "BBB", "800", done=True),
        "cap-task": _managed("cap-task", "CCC", "800", hard_cap_breached=True),
        "emg-task": _managed("emg-task", "DDD", "800", emergency=True),
        "unk-task": _managed("unk-task", "EEE", "800", unknown_in_flight=True),
    }

    allowances = sup.active_execution_allowances()
    assert list(allowances.keys()) == ["STRK"]
    assert allowances["STRK"].task_id == "ok-task"
    assert allowances["STRK"].hard_max_unhedged_usdt == Decimal("800")
