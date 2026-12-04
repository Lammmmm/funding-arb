"""Tests for YAML configuration validation, safety invariants, FSM, and opportunity scanner."""

from decimal import Decimal
from pathlib import Path
import pytest

from funding_arb.config.loader import load_app_config
from funding_arb.config.schema import AppConfig, HedgingConfig, RiskConfig, TaskTargetConfig
from funding_arb.core.enums import ArbAction, ArbDirection, TaskState, VenueId
from funding_arb.core.exceptions import InvalidStateTransitionError
from funding_arb.core.types import BorrowRateSnapshot, FundingSnapshot
from funding_arb.execution.state_machine import TaskStateMachine
from funding_arb.strategy.scanner import evaluate_funding_opportunity


def test_example_yaml_configs_load_cleanly() -> None:
    root = Path(__file__).resolve().parents[1]
    okx_cfg = load_app_config(root / "configs" / "okx_arb.example.yaml")
    bn_cfg = load_app_config(root / "configs" / "binance_arb.example.yaml")

    assert okx_cfg.exchange.venue == VenueId.OKX
    assert okx_cfg.task.direction == ArbDirection.POSITIVE
    assert bn_cfg.exchange.venue == VenueId.BINANCE
    assert bn_cfg.task.direction == ArbDirection.NEGATIVE


@pytest.mark.parametrize("venue,wrong_perp", [("okx", "ETH-USDT-SWAP"), ("binance", "BTCUSDT")])
def test_config_rejects_cross_asset_legs(venue: str, wrong_perp: str) -> None:
    path = Path(__file__).resolve().parents[1] / "configs" / f"{venue}_arb.example.yaml"
    raw = load_app_config(path).model_dump()
    raw["task"]["perp_symbol"] = wrong_perp
    with pytest.raises(ValueError, match="Expected"):
        AppConfig.model_validate(raw)


def test_config_rejects_unsafe_exposure_hierarchy() -> None:
    with pytest.raises(ValueError, match="strictly greater"):
        AppConfig(
            task=TaskTargetConfig(
                task_id="bad-cfg",
                symbol_base="BTC",
                spot_symbol="BTC-USDT",
                perp_symbol="BTC-USDT-SWAP",
                direction=ArbDirection.POSITIVE,
                action=ArbAction.OPEN,
                target_notional_usdt=Decimal("5000"),
            ),
            hedging=HedgingConfig(hedge_threshold_usdt=Decimal("1000")),
            risk=RiskConfig(hard_max_unhedged_usdt=Decimal("800")),
        )


def test_task_state_machine_transitions() -> None:
    fsm = TaskStateMachine()
    fsm.transition_to(TaskState.PRE_CHECKING, "init")
    fsm.transition_to(TaskState.RUNNING, "checks_ok")
    fsm.transition_to(TaskState.HEDGING, "threshold_hit")
    fsm.transition_to(TaskState.TAIL_SWEEPING, "target_done")
    fsm.transition_to(TaskState.COMPLETED, "all_hedged")
    assert fsm.is_terminal
    assert len(fsm.history) == 5

    with pytest.raises(InvalidStateTransitionError):
        fsm.transition_to(TaskState.RUNNING, "cannot_revive_completed")


def test_negative_funding_opportunity_subtracts_borrow_apr() -> None:
    funding = FundingSnapshot(
        venue=VenueId.OKX,
        symbol="SOL-USDT-SWAP",
        funding_rate=Decimal("-0.0005"),  # -0.05% per 8h -> 54.75% gross APR
        predicted_rate=Decimal("-0.0004"),
        next_funding_ts_ms=1700000000000,
        interval_hours=Decimal("8"),
    )
    borrow = BorrowRateSnapshot(
        venue=VenueId.OKX,
        ccy="SOL",
        hourly_rate=Decimal("0.00001"),   # 8.76% annualized borrow cost
        max_borrowable=Decimal("500"),
    )
    score = evaluate_funding_opportunity(funding, borrow, round_trip_fee_bps=Decimal("14"))
    assert score.recommended_direction == ArbDirection.NEGATIVE
    assert score.gross_funding_apr_pct == Decimal("54.75")
    assert score.borrow_cost_apr_pct == Decimal("8.76")
    assert score.net_apr_pct > Decimal("35")
