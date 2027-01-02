"""Terminal reservations require matched exchange positions and complete interest evidence."""
import asyncio
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.core.enums import (
    ArbAction, ArbDirection, InstrumentType, OrderSide, OrderStatus, OrderType, TaskState, VenueId,
)
from funding_arb.core.types import InstrumentMeta, OrderState, TaskRecord, now_ms
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.risk.ledger import RiskLedger
from funding_arb.server.risk_monitor import AccountRiskMonitor


def setup_case(tmp_path):
    ts = now_ms()
    ledger = RiskLedger(tmp_path / "risk.sqlite3")
    revision = ledger.snapshot()["revision"]
    ledger.claim("old-zk", D("48.29"), revision, ts, ts, symbol="ZK")
    ledger.claim("other-eth", D("10"), revision, ts, ts, symbol="ETH")
    ledger.lock_executor("other-eth")
    rec = TaskRecord(
        "old-zk", TaskState.COMPLETED, "{}", ts - 10000, venue=VenueId.OKX,
        spot_symbol="ZK-USDT", perp_symbol="ZK-USDT-SWAP", direction=ArbDirection.NEGATIVE,
        action=ArbAction.OPEN, baseline_spot_base=D(0), baseline_perp_base=D(0),
        baseline_captured_ts_ms=ts - 2 * 86400000,
    )
    orders = [SimpleNamespace(submission_unknown=False, order=OrderState(
        client_order_id=symbol, exchange_order_id=symbol, venue=VenueId.OKX,
        symbol=symbol, inst_type=kind, side=side, order_type=OrderType.MARKET,
        price=None, qty_base=qty, filled_qty_base=qty, fee_paid=D("1"), fee_ccy="USDT",
        status=OrderStatus.FILLED, updated_ts_ms=ts - 10000,
    )) for symbol, kind, side, qty in [
        ("ZK-USDT", InstrumentType.MARGIN, OrderSide.SELL, D("278207.73")),
        ("ZK-USDT-SWAP", InstrumentType.PERP, OrderSide.BUY, D("278200")),
    ]]
    perp = InstrumentMeta(
        venue=VenueId.OKX, symbol=rec.perp_symbol, inst_type=InstrumentType.PERP,
        base_ccy="ZK", quote_ccy="USDT", tick_size=D(".000001"), lot_size=D(1),
        min_size=D(1), contract_val=D(10), is_contract=True,
    )
    spot = replace(perp, symbol=rec.spot_symbol, inst_type=InstrumentType.SPOT,
                   lot_size=D(".01"), min_size=D(".01"), contract_val=D(1), is_contract=False)
    interest = D("527.3233582346666622")
    balances = {rec.spot_symbol: -D("278207.73") - interest, rec.perp_symbol: D("278200")}
    rows = [dict(ccy="ZK", mgnMode="cross", instId="", type="2",
                 ts=str(ts - 3600000), interest=str(interest))]
    gateway = SimpleNamespace(
        get_open_orders=AsyncMock(return_value=[]),
        get_net_position_base=AsyncMock(side_effect=lambda symbol, kind: balances[symbol]),
        get_instrument_meta=AsyncMock(side_effect=lambda symbol, kind: perp if symbol.endswith("SWAP") else spot),
        get_interest_accrued=AsyncMock(return_value=rows),
        get_account_health=AsyncMock(return_value=SimpleNamespace(ts_ms=ts)),
    )
    store = SimpleNamespace(load_task_record=AsyncMock(return_value=rec),
                            load_task_orders=AsyncMock(return_value=orders))
    monitor = AccountRiskMonitor(SimpleNamespace(store=store))
    monitor.ledger = ledger
    return SimpleNamespace(monitor=monitor, ledger=ledger, gateway=gateway, store=store,
                           rec=rec, orders=orders, rows=rows, balances=balances, perp=perp)


def test_charged_interest_does_not_permanently_reserve_completed_short(tmp_path):
    case = setup_case(tmp_path)
    try:
        asyncio.run(case.monitor.reconcile_terminal_owner(case.gateway, "old-zk"))
        assert not case.ledger.has_owner("old-zk")
        assert case.ledger.has_owner("other-eth")
        # Settling one owner must not drop another task's process lock.
        assert "other-eth" in case.ledger._execution_connections
        assert case.balances[case.rec.spot_symbol] < -D("278700")
        assert case.gateway.get_account_health.await_count >= 1
    finally:
        case.ledger.unlock_executor()


def test_rounded_balance_of_a_cheap_coin_does_not_keep_the_reservation(tmp_path):
    """OKX reports 16 digits, so the error of ten million coins is ten times as large."""
    case = setup_case(tmp_path)
    case.store.load_task_record.return_value = replace(
        case.rec, baseline_spot_base=D("-9482406.294828315"), baseline_perp_base=D("9479800"))
    case.rows[0]["interest"] = "2261.9246941137116646"
    case.balances[case.rec.spot_symbol] = D("-9762875.949522428")
    case.balances[case.rec.perp_symbol] = D("9758000")
    try:
        asyncio.run(case.monitor.reconcile_terminal_owner(case.gateway, "old-zk"))
        assert not case.ledger.has_owner("old-zk")
    finally:
        case.ledger.unlock_executor()


def test_stopped_partial_task_releases_only_after_exact_position_and_interest_proof(tmp_path):
    case = setup_case(tmp_path)
    case.store.load_task_record.return_value = replace(case.rec, state=TaskState.HALTED)
    try:
        asyncio.run(case.monitor.reconcile_terminal_owner(case.gateway, "old-zk"))
        assert not case.ledger.has_owner('old-zk')
        assert case.ledger.has_owner('other-eth')
    finally:
        case.ledger.unlock_executor()


@pytest.mark.parametrize("problem", [
    "unknown_order", "live_order", "exchange_order", "spot_drift", "perp_drift",
    "full_page", "missing_history", "wrong_currency", "duplicate_history", "invalid_interest",
    "stale_snapshot", "future_snapshot", "position_changed", "running_task", "missing_baseline",
    "tradeable_residual", "balanced_drift",
])
def test_unverified_terminal_reservation_is_retained(tmp_path, problem):
    case = setup_case(tmp_path)
    if problem == "unknown_order":
        case.orders[0].submission_unknown = True
    elif problem == "live_order":
        case.orders[0].order.status = OrderStatus.OPEN
    elif problem == "exchange_order":
        case.gateway.get_open_orders.return_value = [object()]
    elif problem == "spot_drift":
        case.balances[case.rec.spot_symbol] -= D(100)
    elif problem == "perp_drift":
        case.balances[case.rec.perp_symbol] += D(10)
    elif problem == "balanced_drift":
        case.balances[case.rec.spot_symbol] += D('1000')
        case.balances[case.rec.perp_symbol] -= D('1000')
    elif problem == "full_page":
        case.gateway.get_interest_accrued.return_value = case.rows * 100
    elif problem == "missing_history":
        case.gateway.get_interest_accrued.return_value = []
    elif problem == "wrong_currency":
        case.rows[0]["ccy"] = "ETH"
    elif problem == "duplicate_history":
        case.gateway.get_interest_accrued.return_value = case.rows * 2
    elif problem == "invalid_interest":
        case.rows[0]["interest"] = "NaN"
    elif problem in {"stale_snapshot", "future_snapshot"}:
        offset = -30000 if problem == "stale_snapshot" else 100000
        case.gateway.get_account_health.return_value.ts_ms = now_ms() + offset
    elif problem == "position_changed":
        values = iter([case.balances[case.rec.spot_symbol], case.balances[case.rec.perp_symbol], D(0)])
        case.gateway.get_net_position_base.side_effect = lambda *args: next(values)
    elif problem == "running_task":
        case.store.load_task_record.return_value = replace(case.rec, state=TaskState.RUNNING)
    elif problem == "missing_baseline":
        case.store.load_task_record.return_value = replace(case.rec, baseline_captured_ts_ms=None)
    elif problem == "tradeable_residual":
        case.orders[0].order.filled_qty_base += D(10)
        case.balances[case.rec.spot_symbol] -= D(10)
    try:
        asyncio.run(case.monitor.reconcile_terminal_owner(case.gateway, "old-zk"))
        assert case.ledger.has_owner("old-zk")
        assert "other-eth" in case.ledger._execution_connections
    finally:
        case.ledger.unlock_executor()


def test_nonprimary_engine_owner_settles_its_own_reservation(tmp_path):
    case = setup_case(tmp_path)
    engine = SimpleNamespace(
        _risk_ledger=case.ledger, config=SimpleNamespace(task=SimpleNamespace(task_id="other-eth")),
        _admission_job=None, _unresolved_maker_cids=lambda: set(), _unresolved_taker_cids=lambda: set(),
        _unresolved_unwind_cids=lambda: set(), accumulator=SimpleNamespace(in_flight_hedge_qty_base=D(0)),
        reconciler=SimpleNamespace(reconcile_once=AsyncMock(return_value=SimpleNamespace(
            exchange_net_delta_base=D(0), discrepancy_base=D(0)))),
        leg_plan=SimpleNamespace(spot_leg=SimpleNamespace(symbol="ETH-USDT", inst_type=InstrumentType.SPOT),
                                 perp_leg=SimpleNamespace(symbol="ETH-USDT-SWAP", inst_type=InstrumentType.PERP)),
        gateway=SimpleNamespace(get_open_orders=AsyncMock(return_value=[])),
        _taker_meta=case.perp, _clock_ms=now_ms,
    )
    try:
        asyncio.run(ArbitrageExecutionEngine._settle_admission(engine))
        assert not case.ledger.has_owner("other-eth")
        assert case.ledger.has_owner("old-zk")
    finally:
        case.ledger.unlock_executor()


def posted_bill(stamp, amount, key="101"):
    return dict(billId=key, ccy="ZK", type="7", subType="9", mgnMode="cross", instType="MARGIN",
                instId="", ts=str(stamp), interest=str(amount), balChg=str(-amount))


@pytest.mark.parametrize("mode", ["engine", "recovery"])
def test_debit_posted_after_baseline_settles_even_if_accrual_predates_it(tmp_path, mode):
    case = setup_case(tmp_path)
    rec = replace(case.rec, state=TaskState.HALTED, baseline_spot_base=D("-6904.797587544398"),
                  baseline_perp_base=D("6904.5"))
    case.store.load_task_record.return_value = rec
    case.orders[0].order.filled_qty_base = D("4133.6529")
    case.orders[1].order.filled_qty_base = D("4133.6")
    case.balances[rec.spot_symbol] = D("-11042.218694030114")
    case.balances[rec.perp_symbol] = D("11038.1")
    step = replace(case.perp, contract_val=D(".1"))
    case.gateway.get_instrument_meta.side_effect = lambda symbol, kind: (
        step if kind == InstrumentType.PERP else replace(step, is_contract=False, lot_size=D(".0001"))
    )
    since = rec.baseline_captured_ts_ms
    case.rows[0].update(ts=str(since - 23622), interest="0.2830276531134463")
    case.gateway.get_account_bills = AsyncMock(return_value=[
        posted_bill(since + 3600000, D("3.4851788326025631"), "102"),
        posted_bill(since + 66851, D("0.2830276531134463")),
    ])
    try:
        if mode == "engine":
            engine = SimpleNamespace(
                _risk_ledger=case.ledger, config=SimpleNamespace(task=SimpleNamespace(task_id="old-zk")),
                state_store=case.store, gateway=case.gateway, _clock_ms=now_ms, _admission_job=None,
                _unresolved_maker_cids=set, _unresolved_taker_cids=set, _unresolved_unwind_cids=set,
                accumulator=SimpleNamespace(in_flight_hedge_qty_base=D(0)),
                reconciler=SimpleNamespace(reconcile_once=AsyncMock()),
            )
            asyncio.run(ArbitrageExecutionEngine._settle_admission(engine))
        else:
            asyncio.run(case.monitor.reconcile_terminal_owner(case.gateway, "old-zk"))
        assert not case.ledger.has_owner("old-zk") and case.ledger.has_owner("other-eth")
        assert case.gateway.get_account_bills.await_args.kwargs["begin"] == since + 1
        case.gateway.get_interest_accrued.assert_not_called()
        assert case.gateway.get_open_orders.await_count == 4
    finally:
        case.ledger.unlock_executor()


@pytest.mark.parametrize("problem", [
    "wrong_debit", "before", "duplicate", "credit", "wrong_symbol", "empty", "bad_kind", "late_order",
])
def test_invalid_postings_never_fall_back_to_accrual_or_release(tmp_path, problem):
    case = setup_case(tmp_path)
    row = posted_bill(now_ms() - 1000, D(case.rows[0]["interest"]))
    rows = [row]
    if problem == "wrong_debit":
        row["balChg"] = "-0.1"
    elif problem == "before":
        row["ts"] = str(case.rec.baseline_captured_ts_ms - 1)
    elif problem == "duplicate":
        rows.append(row)
    elif problem == "credit":
        row.update(interest="-1", balChg="1")
    elif problem == "wrong_symbol":
        row["ccy"] = "ETH"
    elif problem == "empty":
        rows.clear()
    elif problem == "bad_kind":
        row["type"] = "2"
    elif problem == "late_order":
        case.gateway.get_open_orders.side_effect = [[], [], [], [object()]]
    case.gateway.get_account_bills = AsyncMock(return_value=rows)
    try:
        asyncio.run(case.monitor.reconcile_terminal_owner(case.gateway, "old-zk"))
        assert case.ledger.has_owner("old-zk")
        case.gateway.get_interest_accrued.assert_not_called()
    finally:
        case.ledger.unlock_executor()


def test_paginate_official_debits_by_bill_id():
    from funding_arb.gateways.okx.interest import cross_interest_since

    stamp = now_ms()
    rows = [posted_bill(stamp - i * 3600000, D(".01"), str(200 - i)) for i in range(101)]
    bills = AsyncMock(side_effect=[rows[:100], rows[100:]])
    result = asyncio.run(cross_interest_since(
        SimpleNamespace(get_account_bills=bills), "ZK", stamp - 101 * 3600000, stamp
    ))
    assert result == D("1.01") and bills.await_args.kwargs["after"] == "101"
