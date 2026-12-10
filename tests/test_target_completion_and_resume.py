"""Strict completion, durable stop causes, and cumulative remaining-target recovery."""

import asyncio
import json
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    ArbAction, ArbDirection, Environment, InstrumentType, LegRole, LegType,
    OrderPurpose, OrderSide, OrderStatus, OrderType, TaskState, VenueId,
)
from funding_arb.core.exceptions import ConfigValidationError
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import FillEvent, OrderState, PersistedOrderRecord
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.server.supervisor import TaskConflictError, TaskSupervisor, _compute_progress_pct
from funding_arb.storage.state_store import SqliteStateStore
from test_engine_simulation import SimulatedExchangeGateway, _book, _make_config
from test_p0_execution_safety import _RecordingNotifier

CREDS = ExchangeCredentials("test", "test", "test", simulated=True)


def config(task_id="partial-target", target="5000"):
    cfg = _make_config(direction=ArbDirection.POSITIVE, target_notional_usdt=D(target))
    return cfg.model_copy(update={"task": cfg.task.model_copy(update={"task_id": task_id})})


def fill(task_id, kind, qty="0.02"):
    perp = kind == InstrumentType.PERP
    return FillEvent(
        fill_id=f"{task_id}-{kind.value}", client_order_id=f"{task_id}-{kind.value}",
        exchange_order_id=f"ex-{task_id}-{kind.value}", venue=VenueId.OKX,
        symbol="BTC-USDT-SWAP" if perp else "BTC-USDT", inst_type=kind,
        leg_type=LegType.PERP if perp else LegType.SPOT,
        leg_role=LegRole.TAKER if perp else LegRole.MAKER,
        side=OrderSide.SELL if perp else OrderSide.BUY,
        fill_price=D("60000"), fill_qty_base=D(qty), fee=D(0), fee_ccy="USDT", is_maker=not perp,
    )


def gateway(cfg, bus, spot_meta, perp_meta):
    return SimulatedExchangeGateway(
        cfg.exchange, CREDS, bus, spot_meta=spot_meta, perp_meta=perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000", "60002"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60020", "60022"),
        spot_buy_base_fee_rate=D(0), taker_fill_delay_sec=0.001,
    )


async def ready_engine(tmp_path, spot_meta, perp_meta, cfg):
    store = SqliteStateStore(tmp_path / "target.sqlite3")
    await store.initialize()
    bus = AsyncEventBus()
    gw = gateway(cfg, bus, spot_meta, perp_meta)
    spy = _RecordingNotifier()
    engine = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store, notifier=spy, clock_ms=lambda: 1000)
    engine._spot_meta = engine._maker_meta = spot_meta
    engine._perp_meta = engine._taker_meta = perp_meta
    engine._store_orderbook(gw.books["BTC-USDT"], fallback_inst_type=InstrumentType.SPOT)
    engine._store_orderbook(gw.books["BTC-USDT-SWAP"], fallback_inst_type=InstrumentType.PERP)
    await engine._transition_to(TaskState.PRE_CHECKING, "test")
    await engine._transition_to(TaskState.RUNNING, "test")
    for kind in (InstrumentType.SPOT, InstrumentType.PERP):
        engine.accumulator.record_fill(fill(cfg.task.task_id, kind))
    return engine, store, spy


@pytest.mark.asyncio
async def test_admission_timeout_stays_partial_and_keeps_latest_block_reason(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta,
):
    cfg = config()
    eng, store, spy = await ready_engine(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta, cfg)
    eng._last_error = "old websocket disconnect"
    cause = "exchange 约束下可新增规模为零"
    await eng._persist_admission_reason(cause)
    eng._risk_ledger = SimpleNamespace(waiting=lambda _: {"deadline": 900, "reason": cause})
    eng._admission_next = 1
    await eng._manage_maker_quote()
    assert eng.fsm.state == TaskState.TAIL_SWEEPING
    await eng._advance_tail_sweep()
    assert eng.fsm.state == TaskState.HALTED
    assert eng.accumulator.confirmed_net_exposure_base == 0
    meta = json.loads((await store.load_task_record(cfg.task.task_id)).metadata_json)
    assert cause in meta["stop_reason"] and "15分钟" in meta["stop_reason"]
    assert meta["blocking_reason"] == cause
    assert not any("Completed" in title for title, _, _ in spy.alerts)
    assert any("Stopped Before Target" in title for title, _, _ in spy.alerts)
    assert not eng.gateway.placed_orders
    await store.close()


@pytest.mark.asyncio
async def test_only_fully_filled_target_gets_completed(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta):
    cfg = config(target="1200")
    eng, store, spy = await ready_engine(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta, cfg)
    await eng._transition_to(TaskState.TAIL_SWEEPING, "maker_target_reached")
    await eng._advance_tail_sweep()
    assert eng.fsm.state == TaskState.COMPLETED
    assert any("Completed" in title for title, _, _ in spy.alerts)
    meta = json.loads((await store.load_task_record(cfg.task.task_id)).metadata_json)
    assert meta["state_reason"] == "tail_sweep_completed" and "stop_reason" not in meta
    await store.close()


@pytest.mark.asyncio
async def test_sub_minimum_target_is_incomplete_instead_of_rounding_to_complete(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta,
):
    cfg = config(target="1200.00001")
    eng, store, _ = await ready_engine(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta, cfg)
    assert eng._is_maker_target_reached()  # No further order fits, but the target is unfilled.
    await eng._transition_to(TaskState.TAIL_SWEEPING, "maker_target_reached")
    await eng._advance_tail_sweep()
    assert eng.fsm.state == TaskState.HALTED
    assert _compute_progress_pct(cfg, D("0.02"), D("1200")) == D("99.99")
    meta = json.loads((await store.load_task_record(cfg.task.task_id)).metadata_json)
    assert meta["remainder_below_minimum"] and "最小下单" in meta["stop_reason"]
    await store.close()


async def seed_legacy(store, cfg):
    tid = cfg.task.task_id
    await store.save_task_config(
        tid, cfg.model_dump_json(), state=TaskState.COMPLETED, venue=VenueId.OKX,
        spot_symbol=cfg.task.spot_symbol, perp_symbol=cfg.task.perp_symbol,
        direction=cfg.task.direction, action=cfg.task.action, maker_leg=cfg.task.maker_leg,
    )
    await store.save_task_baseline(
        tid, venue=VenueId.OKX, spot_symbol=cfg.task.spot_symbol, perp_symbol=cfg.task.perp_symbol,
        direction=cfg.task.direction, action=cfg.task.action, maker_leg=cfg.task.maker_leg,
        baseline_spot_base=D(0), baseline_perp_base=D(0), captured_ts_ms=1,
    )
    # Mirrors the WLFI incident: Maker fills absent, authoritative cumulative order present.
    order = OrderState(
        client_order_id=f"{tid}-spot", exchange_order_id=f"ex-{tid}-spot",
        venue=VenueId.OKX, symbol="BTC-USDT", inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY, order_type=OrderType.POST_ONLY, price=D("60000"),
        qty_base=D("0.02"), filled_qty_base=D("0.02"), avg_fill_price=D("60000"),
        status=OrderStatus.FILLED,
    )
    await store.save_order_record(PersistedOrderRecord(
        task_id=tid, order=order, leg_type=LegType.SPOT, leg_role=LegRole.MAKER, purpose=OrderPurpose.MAKER,
    ))
    await store.save_fill(tid, fill(tid, InstrumentType.PERP))
    await store.save_task_state(tid, TaskState.COMPLETED, json.dumps({"last_error": "old WS disconnect"}))


@pytest.mark.asyncio
async def test_legacy_partial_replays_orders_and_resumes_only_remaining_amount(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta,
):
    db = tmp_path / "legacy.sqlite3"
    store = SqliteStateStore(db)
    await store.initialize()
    cfg = config()
    await seed_legacy(store, cfg)
    await seed_legacy(store, config("really-complete", "1200"))
    original_ts = (await store.load_task_record(cfg.task.task_id)).updated_ts_ms
    gateways = []
    def factory(ex_cfg, creds, bus):
        gw = gateway(cfg, bus, okx_btc_spot_meta, okx_btc_perp_meta)
        async def held(symbol, kind):
            return D("-0.02") if kind == InstrumentType.PERP else D("0.02")
        gw.get_net_position_base = held
        gateways.append(gw)
        return gw
    sup = TaskSupervisor(state_store=store, state_db_path=str(db), server_env=Environment.DEMO,
                         simulated=True, credentials_provider=lambda: CREDS, gateway_factory=factory)
    await sup.startup()
    snapshot = await sup.get_task_snapshot(cfg.task.task_id)
    assert snapshot.state == "HALTED" and snapshot.state_label == "部分成交已停止"
    assert snapshot.remaining_notional_usdt == "3800" and snapshot.can_resume
    assert "未完整保存" in snapshot.stop_reason
    assert snapshot.updated_ts_ms == original_ts
    assert (await sup.get_task_snapshot("really-complete")).state == "COMPLETED"
    with pytest.raises(TaskConflictError, match="already COMPLETED"):
        await sup.resume_task("really-complete")
    sup._enforce_open_risk_gate_locked = AsyncMock(side_effect=ConfigValidationError("exchange capacity is zero"))
    with pytest.raises(ConfigValidationError, match="capacity is zero"):
        await sup.resume_task(cfg.task.task_id)
    blocked = await sup.get_task_snapshot(cfg.task.task_id)
    assert blocked.remaining_notional_usdt == "3800" and blocked.can_resume
    assert not gateways[-1].placed_orders and not sup._active_tasks
    gate = AsyncMock(return_value=(cfg, D("3800")))
    sup._enforce_open_risk_gate_locked = gate
    await sup.resume_task(cfg.task.task_id)
    managed = sup._active_tasks[cfg.task.task_id]
    for _ in range(100):
        if gateways[-1].open_orders:
            break
        await asyncio.sleep(.01)
    assert gateways[-1].open_orders
    assert gate.call_args.kwargs["planned_notional_override"] == D("3800")
    assert managed.engine.accumulator.maker_filled_notional_usdt == D("1200")
    executed_price = next(iter(gateways[-1].open_orders.values())).price
    expected_remaining = D("3800") - D("0.01") * executed_price
    await gateways[-1].fill_open_maker_order(D("0.01"), ts_ms=2000)
    for _ in range(100):
        if managed.engine.accumulator.gross_taker_filled_base == D("0.03"):
            break
        await asyncio.sleep(.01)
    await sup.stop_task(cfg.task.task_id)
    stopped = await sup.get_task_snapshot(cfg.task.task_id)
    assert D(stopped.remaining_notional_usdt) == expected_remaining
    assert stopped.gross_maker_filled_base == "0.03" and stopped.gross_taker_filled_base == "0.03"
    assert stopped.stop_reason == "用户手动停止任务"
    assert stopped.can_resume
    await sup.shutdown()
    # A new server instance preserves exact remaining amount and the actual latest stop cause.
    again = SqliteStateStore(db)
    sup2 = TaskSupervisor(state_store=again, state_db_path=str(db), server_env=Environment.DEMO,
                          simulated=True, credentials_provider=lambda: CREDS)
    await sup2.startup()
    saved = await sup2.get_task_snapshot(cfg.task.task_id)
    assert D(saved.remaining_notional_usdt) == expected_remaining and saved.stop_reason == "用户手动停止任务"
    await sup2.shutdown()


@pytest.mark.asyncio
async def test_completion_transition_rejects_an_unfilled_target(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta):
    cfg = config()
    eng, store, _ = await ready_engine(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta, cfg)
    with pytest.raises(ValueError, match="unfilled target"):
        await eng._transition_to(TaskState.COMPLETED, "incorrect_completion")
    assert eng.fsm.state == TaskState.RUNNING
    assert (await store.load_task_record(cfg.task.task_id)).state == TaskState.RUNNING
    await store.close()


@pytest.mark.asyncio
async def test_remaining_target_cannot_resume_after_linked_close_activity(tmp_path):
    store = SqliteStateStore(tmp_path / "closed.sqlite3")
    await store.initialize()
    cfg = config()
    await seed_legacy(store, cfg)
    close_cfg = cfg.model_copy(update={"task": cfg.task.model_copy(update={
        "task_id": "linked-close", "action": ArbAction.CLOSE,
        "target_notional_usdt": None, "target_base_qty": D("0.01"),
    })})
    await store.save_task_config(
        "linked-close", close_cfg.model_dump_json(), state=TaskState.HALTED,
        venue=VenueId.OKX, spot_symbol=cfg.task.spot_symbol, perp_symbol=cfg.task.perp_symbol,
        direction=cfg.task.direction, action=ArbAction.CLOSE, maker_leg=cfg.task.maker_leg,
        source_open_task_id=cfg.task.task_id,
    )
    sold = fill("linked-close", InstrumentType.SPOT, "0.01")
    await store.save_fill("linked-close", replace(sold, side=OrderSide.SELL))
    sup = TaskSupervisor(state_store=store, state_db_path=str(store.db_path), server_env=Environment.DEMO,
                         simulated=True, credentials_provider=lambda: CREDS)
    await sup.startup()
    snap = await sup.get_task_snapshot(cfg.task.task_id)
    assert snap.remaining_notional_usdt == "3800" and not snap.can_resume
    assert "已有平仓成交" in snap.resume_block_reason
    with pytest.raises(TaskConflictError, match="已有平仓成交"):
        await sup.resume_task(cfg.task.task_id)
    await sup.shutdown()
