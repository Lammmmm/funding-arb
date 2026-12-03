"""Regression tests for P0-5 (idempotent REST/WS fill accounting), P0-6 (task order isolation),
P0-7 (crash recovery & legacy SQLite migration), and combined end-to-end delivery scenarios.
"""

import asyncio
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
import time
from typing import Any

import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import HedgingConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import PreTradeCheckError
from funding_arb.core.types import (
    FillEvent,
    InstrumentMeta,
    LegSpec,
    OrderRequest,
    OrderState,
    PersistedOrderRecord,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.reconciler import PositionReconciler
from funding_arb.gateways.okx.ws_manager import OkxWsManager
from funding_arb.storage.state_store import SqliteStateStore

from test_p0_execution_safety import _RecordingNotifier, _SafetyMockGateway, _book, _cfg

_SPOT_LEG = LegSpec(
    symbol="BTC-USDT",
    inst_type=InstrumentType.SPOT,
    side=OrderSide.BUY,
    leg_type=LegType.SPOT,
    role=LegRole.MAKER,
    margin_mode=MarginMode.CROSS,
)
_PERP_LEG = LegSpec(
    symbol="BTC-USDT-SWAP",
    inst_type=InstrumentType.PERP,
    side=OrderSide.SELL,
    leg_type=LegType.PERP,
    role=LegRole.TAKER,
    margin_mode=MarginMode.CROSS,
)


async def _wait_until(predicate: Any, timeout: float = 4.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("Timed out waiting for condition")


# ============================================================================
# [P0-5] Unified idempotent REST + WS fill accounting
# ============================================================================


def test_p0_5_rest_get_order_fills_then_late_ws_idempotent(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    db_path = tmp_path / "p0_5_fills_then_ws.sqlite3"
    cfg = _cfg(
        task_id="p05-rest-ws",
        target_base_qty="0.04",
        hedge_threshold_usdt="5000",
        hard_max_unhedged_usdt="10000",
        db_path=str(db_path),
    )
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(
        cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta
    )
    # Net spot after 0.00002 BTC base fee on 0.02 buy is 0.01998 BTC
    gw.spot_pos = Decimal("0.01998")

    st = OrderState(
        client_order_id="mkr_p05_1",
        exchange_order_id="ex_mkr_p05_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.POST_ONLY,
        price=Decimal("60000"),
        qty_base=Decimal("0.02"),
        filled_qty_base=Decimal("0.02"),
        avg_fill_price=Decimal("60000"),
        status=OrderStatus.FILLED,
    )
    real_fill = FillEvent(
        fill_id="trd_9001",
        client_order_id="mkr_p05_1",
        exchange_order_id="ex_mkr_p05_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        leg_type=LegType.SPOT,
        leg_role=LegRole.MAKER,
        side=OrderSide.BUY,
        fill_price=Decimal("60000"),
        fill_qty_base=Decimal("0.02"),
        fee=Decimal("0.00002"),
        fee_ccy="BTC",
        is_maker=True,
        ts_ms=now_ms(),
    )
    gw.exchange_orders["mkr_p05_1"] = st
    gw.exchange_fills["mkr_p05_1"] = [real_fill]

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        await store.initialize()
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="p05-rest-ws",
                purpose=OrderPurpose.MAKER,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                order=st,
                submission_unknown=False,
            )
        )
        acc = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=HedgingConfig(compensate_base_fee=True),
        )
        reconciler = PositionReconciler(
            gateway=gw,
            accumulator=acc,
            spot_leg=_SPOT_LEG,
            perp_leg=_PERP_LEG,
            state_store=store,
            task_id="p05-rest-ws",
        )
        reconciler.set_baseline(Decimal("0"), Decimal("0"))
        reconciler.track_order(
            client_order_id="mkr_p05_1",
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            purpose=OrderPurpose.MAKER,
        )

        # 1. REST reconciliation recovers the fill once
        await reconciler.reconcile_tracked_orders()
        report = await reconciler.reconcile_once()
        assert report.discrepancy_base == Decimal("0")
        assert acc.gross_maker_filled_base == Decimal("0.02")
        assert acc.confirmed_net_exposure_base == Decimal("0.01998")
        assert acc.maker_filled_notional_usdt == Decimal("1200.00")
        assert acc.total_fees_by_ccy == {"BTC": Decimal("0.00002")}

        # 2. Late WS replay of exact same tradeId must not double count
        assert acc.record_fill(real_fill) is False
        assert acc.gross_maker_filled_base == Decimal("0.02")
        assert acc.confirmed_net_exposure_base == Decimal("0.01998")
        assert acc.maker_filled_notional_usdt == Decimal("1200.00")
        assert acc.total_fees_by_ccy == {"BTC": Decimal("0.00002")}

        # 3. SQLite replay also matches exactly
        fresh = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=HedgingConfig(compensate_base_fee=True),
        )
        await store.replay_into_accumulator("p05-rest-ws", fresh)
        assert fresh.gross_maker_filled_base == Decimal("0.02")
        assert fresh.confirmed_net_exposure_base == Decimal("0.01998")
        assert fresh.maker_filled_notional_usdt == Decimal("1200.00")
        await store.close()

    asyncio.run(_run())


def test_p0_5_cumulative_order_snapshot_then_late_ws_and_multi_partial_notional(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    # Scenario A: REST cumulative order fallback recovers 0.02 BTC when trade-fills endpoint is unavailable,
    # then late real WS FillEvent arrives -> must NOT double exposure (0.04) or trigger a second hedge.
    # Scenario B: WS saw partial 0.01 @ 60000, missed 0.01 @ 60200, REST cumulative avgPx=60100 ->
    # missing notional must be 0.02*60100 - 0.01*60000 = 602 (NOT 0.01*60100 = 601).
    db_path = tmp_path / "p0_5_snapshot.sqlite3"
    cfg = _cfg(task_id="p05-snap", target_base_qty="0.02", db_path=str(db_path))
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(
        cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta
    )

    async def _no_fills_endpoint(*args: Any, **kwargs: Any) -> list[FillEvent] | None:
        return None

    gw.get_order_fills = _no_fills_endpoint  # type: ignore[method-assign]

    order_a = OrderState(
        client_order_id="mkr_snap_a",
        exchange_order_id="ex_snap_a",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.POST_ONLY,
        price=Decimal("60000"),
        qty_base=Decimal("0.02"),
        filled_qty_base=Decimal("0.02"),
        avg_fill_price=Decimal("60000"),
        fee_paid=Decimal("0.00002"),
        fee_ccy="BTC",
        status=OrderStatus.FILLED,
    )
    gw.exchange_orders["mkr_snap_a"] = order_a

    order_b = OrderState(
        client_order_id="mkr_snap_b",
        exchange_order_id="ex_snap_b",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.POST_ONLY,
        price=Decimal("60200"),
        qty_base=Decimal("0.02"),
        filled_qty_base=Decimal("0.02"),
        avg_fill_price=Decimal("60100"),
        fee_paid=Decimal("1.202"),
        fee_ccy="USDT",
        status=OrderStatus.FILLED,
    )
    gw.exchange_orders["mkr_snap_b"] = order_b

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        await store.initialize()

        # --- Scenario A ---
        acc_a = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=HedgingConfig(compensate_base_fee=True),
        )
        rec_a = PositionReconciler(
            gateway=gw,
            accumulator=acc_a,
            spot_leg=_SPOT_LEG,
            perp_leg=_PERP_LEG,
            state_store=store,
            task_id="p05-snap-a",
        )
        rec_a.set_baseline(Decimal("0"), Decimal("0"))
        rec_a.track_order(
            client_order_id="mkr_snap_a",
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            purpose=OrderPurpose.MAKER,
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="p05-snap-a",
                purpose=OrderPurpose.MAKER,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                order=order_a,
            )
        )
        await rec_a.reconcile_tracked_orders()
        assert acc_a.gross_maker_filled_base == Decimal("0.02")
        assert acc_a.confirmed_net_exposure_base == Decimal("0.01998")
        assert acc_a.maker_filled_notional_usdt == Decimal("1200")
        assert acc_a.total_fees_by_ccy == {"BTC": Decimal("0.00002")}

        late_fill_a = FillEvent(
            fill_id="trd_real_a1",
            client_order_id="mkr_snap_a",
            exchange_order_id="ex_snap_a",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=OrderSide.BUY,
            fill_price=Decimal("60000"),
            fill_qty_base=Decimal("0.02"),
            fee=Decimal("0.00002"),
            fee_ccy="BTC",
            is_maker=True,
            ts_ms=now_ms(),
        )
        acc_restarted = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=HedgingConfig(compensate_base_fee=True),
        )
        await store.replay_into_accumulator("p05-snap-a", acc_restarted)
        assert acc_restarted.gross_maker_filled_base == Decimal("0.02")
        assert acc_restarted.confirmed_net_exposure_base == Decimal("0.01998")

        acc_restarted.record_fill(late_fill_a)
        await store.save_fill("p05-snap-a", late_fill_a)
        assert acc_restarted.gross_maker_filled_base == Decimal("0.02")
        assert acc_restarted.confirmed_net_exposure_base == Decimal("0.01998")
        assert acc_restarted.maker_filled_notional_usdt == Decimal("1200")
        assert acc_restarted.total_fees_by_ccy == {"BTC": Decimal("0.00002")}

        # --- Scenario B ---
        acc_b = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=HedgingConfig(compensate_base_fee=False),
        )
        first_partial = FillEvent(
            fill_id="trd_part_1",
            client_order_id="mkr_snap_b",
            exchange_order_id="ex_snap_b",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=OrderSide.BUY,
            fill_price=Decimal("60000"),
            fill_qty_base=Decimal("0.01"),
            fee=Decimal("0.60"),
            fee_ccy="USDT",
            is_maker=True,
            ts_ms=now_ms(),
        )
        assert acc_b.record_fill(first_partial) is True
        assert acc_b.record_fill(first_partial) is False

        delta = acc_b.apply_order_snapshot(
            order_b,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            purpose=OrderPurpose.MAKER,
        )
        assert delta == Decimal("0.01")
        assert acc_b.gross_maker_filled_base == Decimal("0.02")
        assert acc_b.confirmed_net_exposure_base == Decimal("0.02")
        assert acc_b.maker_filled_notional_usdt == Decimal("1202")
        assert acc_b.total_fees_by_ccy == {"USDT": Decimal("1.202")}

        second_partial = FillEvent(
            fill_id="trd_part_2",
            client_order_id="mkr_snap_b",
            exchange_order_id="ex_snap_b",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=OrderSide.BUY,
            fill_price=Decimal("60200"),
            fill_qty_base=Decimal("0.01"),
            fee=Decimal("0.602"),
            fee_ccy="USDT",
            is_maker=True,
            ts_ms=now_ms(),
        )
        acc_b.record_fill(second_partial)
        assert acc_b.gross_maker_filled_base == Decimal("0.02")
        assert acc_b.confirmed_net_exposure_base == Decimal("0.02")
        assert acc_b.maker_filled_notional_usdt == Decimal("1202")
        assert acc_b.total_fees_by_ccy == {"USDT": Decimal("1.202")}

        await store.close()

    asyncio.run(_run())


def test_p0_5_same_trade_id_across_different_symbols_not_colliding(tmp_path: Path) -> None:
    db_path = tmp_path / "p0_5_cross_symbol.sqlite3"
    spot_fill = FillEvent(
        fill_id="shared-trade-id-77",
        client_order_id="mkr-1",
        exchange_order_id="ex-1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        leg_type=LegType.SPOT,
        leg_role=LegRole.MAKER,
        side=OrderSide.BUY,
        fill_price=Decimal("60000"),
        fill_qty_base=Decimal("0.01"),
        fee=Decimal("0.6"),
        fee_ccy="USDT",
        is_maker=True,
        ts_ms=1000,
    )
    perp_fill = FillEvent(
        fill_id="shared-trade-id-77",
        client_order_id="tkr-1",
        exchange_order_id="ex-2",
        venue=VenueId.OKX,
        symbol="BTC-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        leg_type=LegType.PERP,
        leg_role=LegRole.TAKER,
        side=OrderSide.SELL,
        fill_price=Decimal("60010"),
        fill_qty_base=Decimal("0.01"),
        fee=Decimal("0.3"),
        fee_ccy="USDT",
        is_maker=False,
        ts_ms=1001,
    )

    acc = ExposureAccumulator(
        base_ccy="BTC",
        taker_side=OrderSide.SELL,
        hedging_config=HedgingConfig(compensate_base_fee=False),
    )
    assert acc.record_fill(spot_fill) is True
    assert acc.record_fill(perp_fill) is True
    assert acc.confirmed_net_exposure_base == Decimal("0")
    assert acc.gross_maker_filled_base == Decimal("0.01")
    assert acc.total_fees_by_ccy == {"USDT": Decimal("0.9")}

    async def _db() -> None:
        store = SqliteStateStore(db_path)
        await store.initialize()
        await store.save_fill("t-cross", spot_fill)
        await store.save_fill("t-cross", perp_fill)
        fills = await store.load_task_fills("t-cross")
        assert len(fills) == 2
        replayed = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=HedgingConfig(compensate_base_fee=False),
        )
        await store.replay_into_accumulator("t-cross", replayed)
        assert replayed.confirmed_net_exposure_base == Decimal("0")
        assert replayed.gross_maker_filled_base == Decimal("0.01")
        await store.close()

    asyncio.run(_db())


# ============================================================================
# [P0-6] Strict order isolation across tasks & manual orders + WS/REST race
# ============================================================================


def test_p0_6_task_isolation_ignores_sibling_and_manual_orders_on_all_paths(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    db_path = tmp_path / "p0_6_isolation.sqlite3"
    cfg = _cfg(task_id="task-A", target_base_qty="0.02", db_path=str(db_path))
    bus = AsyncEventBus()
    notifier = _RecordingNotifier()
    gw = _SafetyMockGateway(
        cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta
    )

    task_b_order = OrderState(
        client_order_id="taskBmkr001",
        exchange_order_id="ex_B_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.POST_ONLY,
        price=Decimal("59900"),
        qty_base=Decimal("0.05"),
        status=OrderStatus.OPEN,
    )
    manual_order = OrderState(
        client_order_id="manualSpot99",
        exchange_order_id="ex_man_99",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.LIMIT,
        price=Decimal("59800"),
        qty_base=Decimal("0.03"),
        status=OrderStatus.OPEN,
    )
    gw.exchange_orders[task_b_order.client_order_id] = task_b_order
    gw.exchange_orders[manual_order.client_order_id] = manual_order

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            notifier=notifier,
            state_store=store,
            tick_interval_sec=0.015,
        )

        orig_place = gw.place_order
        a_maker_cid: list[str] = []

        async def _raced_place(req: OrderRequest) -> OrderState:
            if req.tag == "arbmaker" and not a_maker_cid:
                a_maker_cid.append(req.client_order_id)
                await orig_place(req)
                await gw.emit_ws_fill(
                    req.client_order_id,
                    Decimal("0.01"),
                    Decimal("60000"),
                    LegType.SPOT,
                    LegRole.MAKER,
                    final_status=OrderStatus.PARTIALLY_FILLED,
                )
                return gw.exchange_orders[req.client_order_id]
            return await orig_place(req)

        gw.place_order = _raced_place  # type: ignore[method-assign]

        async def _drive() -> None:
            # Wait for Task A's first Maker (WS arrived before place_order return) and Taker hedge (0.01)
            await _wait_until(lambda: any(r.tag == "arbtaker" for r in gw.placed_requests))
            await _wait_until(lambda: eng.accumulator.confirmed_net_exposure_base == Decimal("0"))

            # Emit fills from sibling Task B and manual order -> Task A must ignore them completely!
            await gw.emit_ws_fill(
                "taskBmkr001", Decimal("0.01"), Decimal("59900"), LegType.SPOT, LegRole.MAKER, final_status=OrderStatus.OPEN
            )
            await gw.emit_ws_fill(
                "manualSpot99", Decimal("0.01"), Decimal("59800"), LegType.SPOT, LegRole.MAKER, final_status=OrderStatus.OPEN
            )
            await asyncio.sleep(0.03)
            assert eng.accumulator.gross_maker_filled_base == Decimal("0.01")
            assert len([r for r in gw.placed_requests if r.tag == "arbtaker"]) == 1

            # Trigger PAUSED_BASIS -> Task A cancels ONLY its own active Maker, NOT B or manual
            bad_perp_book = _book("BTC-USDT-SWAP", "59900.0", "59902.0")
            gw.books["BTC-USDT-SWAP"] = bad_perp_book
            await bus.publish(bad_perp_book)
            await _wait_until(lambda: eng.fsm.state == TaskState.PAUSED_BASIS)
            assert "taskBmkr001" not in gw.canceled_ids
            assert "manualSpot99" not in gw.canceled_ids
            assert gw.exchange_orders["taskBmkr001"].status == OrderStatus.OPEN
            assert gw.exchange_orders["manualSpot99"].status == OrderStatus.OPEN

            # Restore favorable basis -> Task A resumes and fills remaining 0.01 -> COMPLETED
            good_perp_book = _book("BTC-USDT-SWAP", "60010.0", "60012.0")
            gw.books["BTC-USDT-SWAP"] = good_perp_book
            await bus.publish(good_perp_book)
            await _wait_until(
                lambda: len([r for r in gw.placed_requests if r.tag == "arbmaker"]) >= 2
                and eng._active_maker_order is not None
                and eng._active_maker_order.client_order_id != a_maker_cid[0]
            )
            second_cid = eng._active_maker_order.client_order_id
            await gw.emit_ws_fill(second_cid, Decimal("0.01"), Decimal("60000"), LegType.SPOT, LegRole.MAKER)

        driver = asyncio.create_task(_drive())
        await asyncio.wait_for(eng.start(), timeout=6.0)
        await driver

        assert eng.fsm.state == TaskState.COMPLETED
        assert eng.accumulator.gross_maker_filled_base == Decimal("0.02")
        assert "taskBmkr001" not in gw.canceled_ids
        assert "manualSpot99" not in gw.canceled_ids
        assert gw.exchange_orders["taskBmkr001"].status == OrderStatus.OPEN
        assert gw.exchange_orders["manualSpot99"].status == OrderStatus.OPEN

        # External position changes (+0.02 from B/manual above + 0.05 here = +0.07) trigger unresolved drift
        # without being fabricated into Task A's accumulator.
        gw.spot_pos += Decimal("0.05")
        report = await eng.reconciler.reconcile_once()
        assert report.has_unresolved_drift is True
        assert report.discrepancy_base == Decimal("0.07")
        assert eng.accumulator.gross_maker_filled_base == Decimal("0.02")
        await store.close()

    asyncio.run(_run())


def test_p0_6_emergency_unwind_and_restart_do_not_cancel_external_orders(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    db_path = tmp_path / "p0_6_unwind.sqlite3"
    cfg = _cfg(task_id="task-A-unw", target_base_qty="0.02", max_hedge_retries=1, db_path=str(db_path))
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(
        cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus, okx_btc_spot_meta, okx_btc_perp_meta
    )
    gw.taker_place_behavior = ["rate_limit", "rate_limit"]

    for cid, sym, itype in [
        ("taskB_spot_open", "BTC-USDT", InstrumentType.SPOT),
        ("manual_spot_open", "BTC-USDT", InstrumentType.SPOT),
        ("manual_perp_open", "BTC-USDT-SWAP", InstrumentType.PERP),
    ]:
        gw.exchange_orders[cid] = OrderState(
            client_order_id=cid,
            exchange_order_id=f"ex_{cid}",
            venue=VenueId.OKX,
            symbol=sym,
            inst_type=itype,
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            price=Decimal("59000"),
            qty_base=Decimal("0.02"),
            status=OrderStatus.OPEN,
        )

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store, tick_interval_sec=0.015)

        async def _drive() -> None:
            await _wait_until(lambda: eng._active_maker_order is not None)
            await gw.emit_ws_fill(
                eng._active_maker_order.client_order_id,
                Decimal("0.01"),
                Decimal("60000"),
                LegType.SPOT,
                LegRole.MAKER,
                final_status=OrderStatus.PARTIALLY_FILLED,
            )

        driver = asyncio.create_task(_drive())
        await asyncio.wait_for(eng.start(), timeout=5.0)
        await driver

        assert eng.fsm.state == TaskState.HALTED
        assert any(r.tag == "arbunwind" for r in gw.placed_requests)
        assert gw.spot_pos == Decimal("0")
        for ext_cid in ("taskB_spot_open", "manual_spot_open", "manual_perp_open"):
            assert ext_cid not in gw.canceled_ids
            assert gw.exchange_orders[ext_cid].status == OrderStatus.OPEN

        # Also test restart recovery on a paused/running task cancels only its own open order,
        # leaving taskB_spot_open and manual open orders untouched.
        ext_maker_open = OrderState(
            client_order_id="a_own_open_1",
            exchange_order_id="ex_a_own_1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("59950"),
            qty_base=Decimal("0.01"),
            status=OrderStatus.OPEN,
        )
        gw.exchange_orders["a_own_open_1"] = ext_maker_open
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="task-A-unw",
                purpose=OrderPurpose.MAKER,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                order=ext_maker_open,
            )
        )
        await store.save_task_state("task-A-unw", TaskState.RUNNING)
        gw.taker_place_behavior = ["normal", "normal"]

        gw2_bus = AsyncEventBus()
        gw.event_bus = gw2_bus
        eng_restart = ArbitrageExecutionEngine(cfg, gw, gw2_bus, state_store=store, tick_interval_sec=0.015)

        async def _drive_restart() -> None:
            await _wait_until(
                lambda: eng_restart._active_maker_order is not None
                and eng_restart._active_maker_order.client_order_id != "a_own_open_1"
            )
            # First close the remaining task quickly by changing taker behavior back to normal
            gw.taker_place_behavior = ["normal", "normal"]
            rem = eng_restart._active_maker_order
            assert rem is not None
            await gw.emit_ws_fill(rem.client_order_id, rem.qty_base, Decimal("60000"), LegType.SPOT, LegRole.MAKER)

        driver_r = asyncio.create_task(_drive_restart())
        await asyncio.wait_for(eng_restart.start(), timeout=5.0)
        await driver_r

        assert "a_own_open_1" in gw.canceled_ids
        for ext_cid in ("taskB_spot_open", "manual_spot_open", "manual_perp_open"):
            assert ext_cid not in gw.canceled_ids
            assert gw.exchange_orders[ext_cid].status == OrderStatus.OPEN

        # Verify OkxWsManager explicit exchange_order_id role registration
        ws_mgr = OkxWsManager(ExchangeCredentials("k", "s", "p", simulated=True), bus)
        ws_mgr.register_exchange_order_role("ex_A_only", LegRole.TAKER)
        assert (
            ws_mgr._resolve_leg_role(
                {"ordId": "ex_A_only", "clOrdId": ""}, "", okx_btc_spot_meta, OrderType.LIMIT
            )
            == LegRole.TAKER
        )
        await store.close()

    asyncio.run(_run())


# ============================================================================
# [P0-7] Crash recovery preserves downtime fills + legacy SQLite migration
# ============================================================================


@pytest.mark.parametrize("downtime_scenario", ["maker_only", "taker_only", "both_legs", "unknown_submission"])
def test_p0_7_crash_recovery_preserves_downtime_fills_and_is_idempotent(
    downtime_scenario: str,
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    db_path = tmp_path / f"p0_7_{downtime_scenario}.sqlite3"
    task_id = f"p07-{downtime_scenario}"
    cfg = _cfg(task_id=task_id, target_base_qty="0.02", db_path=str(db_path))

    base_spot = Decimal("0.50")
    base_perp = Decimal("-0.50")

    async def _run() -> None:
        bus1 = AsyncEventBus()
        gw = _SafetyMockGateway(
            cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus1, okx_btc_spot_meta, okx_btc_perp_meta
        )
        gw.spot_pos = base_spot
        gw.perp_pos = base_perp

        store1 = SqliteStateStore(db_path)
        await store1.initialize()
        await store1.save_task_state(task_id, TaskState.RUNNING, json.dumps({"phase": "before_crash"}))
        await store1.save_task_baseline(
            task_id,
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
            baseline_spot_base=base_spot,
            baseline_perp_base=base_perp,
            captured_ts_ms=1000,
        )

        mkr_st = OrderState(
            client_order_id="mkr_crash_1",
            exchange_order_id="" if downtime_scenario == "unknown_submission" else "ex_mkr_1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("60000"),
            qty_base=Decimal("0.02"),
            status=OrderStatus.PENDING_NEW if downtime_scenario == "unknown_submission" else OrderStatus.OPEN,
        )
        await store1.save_order_record(
            PersistedOrderRecord(
                task_id=task_id,
                purpose=OrderPurpose.MAKER,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                order=mkr_st,
                submission_unknown=(downtime_scenario == "unknown_submission"),
            )
        )

        gw.exchange_orders["mkr_crash_1"] = OrderState(
            client_order_id="mkr_crash_1",
            exchange_order_id="ex_mkr_1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("60000"),
            qty_base=Decimal("0.02"),
            filled_qty_base=Decimal("0"),
            status=OrderStatus.OPEN,
        )

        if downtime_scenario == "maker_only":
            gw._fill_on_exchange_only(
                gw.exchange_orders["mkr_crash_1"],
                Decimal("0.01"),
                Decimal("60000"),
                LegType.SPOT,
                LegRole.MAKER,
                final_status=OrderStatus.PARTIALLY_FILLED,
            )
        elif downtime_scenario == "taker_only":
            gw._fill_on_exchange_only(
                gw.exchange_orders["mkr_crash_1"],
                Decimal("0.01"),
                Decimal("60000"),
                LegType.SPOT,
                LegRole.MAKER,
                final_status=OrderStatus.CANCELED,
            )
            await store1.save_fill(task_id, gw.exchange_fills["mkr_crash_1"][0])
            await store1.save_order_record(
                PersistedOrderRecord(
                    task_id=task_id,
                    purpose=OrderPurpose.MAKER,
                    leg_type=LegType.SPOT,
                    leg_role=LegRole.MAKER,
                    order=gw.exchange_orders["mkr_crash_1"],
                )
            )
            tkr_pre = OrderState(
                client_order_id="tkr_crash_1",
                exchange_order_id="ex_tkr_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                price=None,
                qty_base=Decimal("0.01"),
                status=OrderStatus.OPEN,
            )
            await store1.save_order_record(
                PersistedOrderRecord(
                    task_id=task_id,
                    purpose=OrderPurpose.TAKER,
                    leg_type=LegType.PERP,
                    leg_role=LegRole.TAKER,
                    order=tkr_pre,
                )
            )
            gw.exchange_orders["tkr_crash_1"] = tkr_pre
            gw._fill_on_exchange_only(
                tkr_pre, Decimal("0.01"), Decimal("60010"), LegType.PERP, LegRole.TAKER, final_status=OrderStatus.FILLED
            )
        elif downtime_scenario == "both_legs":
            gw._fill_on_exchange_only(
                gw.exchange_orders["mkr_crash_1"],
                Decimal("0.01"),
                Decimal("60000"),
                LegType.SPOT,
                LegRole.MAKER,
                final_status=OrderStatus.CANCELED,
            )
            tkr_pre = OrderState(
                client_order_id="tkr_crash_both",
                exchange_order_id="ex_tkr_both",
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                price=None,
                qty_base=Decimal("0.01"),
                status=OrderStatus.PENDING_NEW,
            )
            await store1.save_order_record(
                PersistedOrderRecord(
                    task_id=task_id,
                    purpose=OrderPurpose.TAKER,
                    leg_type=LegType.PERP,
                    leg_role=LegRole.TAKER,
                    order=tkr_pre,
                    submission_unknown=True,
                )
            )
            gw.exchange_orders["tkr_crash_both"] = tkr_pre
            gw._fill_on_exchange_only(
                tkr_pre, Decimal("0.01"), Decimal("60010"), LegType.PERP, LegRole.TAKER, final_status=OrderStatus.FILLED
            )
        elif downtime_scenario == "unknown_submission":
            gw._fill_on_exchange_only(
                gw.exchange_orders["mkr_crash_1"],
                Decimal("0.01"),
                Decimal("60000"),
                LegType.SPOT,
                LegRole.MAKER,
                final_status=OrderStatus.CANCELED,
            )

        await store1.close()

        bus2 = AsyncEventBus()
        gw.event_bus = bus2
        store2 = SqliteStateStore(db_path)
        eng2 = ArbitrageExecutionEngine(cfg, gw, bus2, state_store=store2, tick_interval_sec=0.015)

        async def _drive_remaining() -> None:
            await _wait_until(
                lambda: eng2._active_maker_order is not None
                and eng2._active_maker_order.client_order_id != "mkr_crash_1"
                and not eng2._active_maker_order.status.is_terminal
            )
            rem_order = eng2._active_maker_order
            assert rem_order is not None
            assert rem_order.qty_base == Decimal("0.01")
            await gw.emit_ws_fill(
                rem_order.client_order_id, Decimal("0.01"), Decimal("60000"), LegType.SPOT, LegRole.MAKER
            )

        driver = asyncio.create_task(_drive_remaining())
        await asyncio.wait_for(eng2.start(), timeout=6.0)
        await driver

        assert eng2.fsm.state == TaskState.COMPLETED
        assert eng2.accumulator.gross_maker_filled_base == Decimal("0.02")
        assert eng2.accumulator.maker_filled_notional_usdt == Decimal("1200")
        assert eng2.accumulator.confirmed_net_exposure_base == Decimal("0")
        assert gw.spot_pos == base_spot + Decimal("0.02")
        assert gw.perp_pos == base_perp - Decimal("0.02")
        taker_reqs = [r for r in gw.placed_requests if r.tag == "arbtaker"]
        if downtime_scenario in ("taker_only", "both_legs"):
            assert len(taker_reqs) == 1
            assert taker_reqs[0].qty_base == Decimal("0.01")

        # COMPLETED task must remain blocked from duplicate run
        placed_before_retry = len(gw.placed_requests)
        eng3 = ArbitrageExecutionEngine(cfg, gw, AsyncEventBus(), state_store=store2, tick_interval_sec=0.015)
        with pytest.raises(PreTradeCheckError, match="already COMPLETED"):
            await eng3.start()
        assert len(gw.placed_requests) == placed_before_retry

        # Second recovery on an interrupted incomplete task is also idempotent (0 duplicate fills/orders)
        await store2.save_task_state(task_id, TaskState.RUNNING)
        await store2.close()
        acc_idempotent = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=cfg.hedging,
        )
        store3 = SqliteStateStore(db_path)
        await store3.initialize()
        await store3.replay_into_accumulator(task_id, acc_idempotent)
        rec_idempotent = PositionReconciler(
            gateway=gw,
            accumulator=acc_idempotent,
            spot_leg=_SPOT_LEG,
            perp_leg=_PERP_LEG,
            state_store=store3,
            task_id=task_id,
        )
        rec_idempotent.set_baseline(base_spot, base_perp)
        for rec in await store3.load_task_orders(task_id):
            rec_idempotent.track_order(
                client_order_id=rec.order.client_order_id,
                symbol=rec.order.symbol,
                inst_type=rec.order.inst_type,
                leg_type=LegType.PERP if rec.order.inst_type == InstrumentType.PERP else LegType.SPOT,
                leg_role=LegRole.TAKER if rec.purpose == OrderPurpose.TAKER else LegRole.MAKER,
                purpose=rec.purpose,
                submission_unknown=rec.submission_unknown,
            )
        r_second = await rec_idempotent.reconcile_once()
        assert acc_idempotent.gross_maker_filled_base == Decimal("0.02")
        assert acc_idempotent.confirmed_net_exposure_base == Decimal("0")
        assert len(r_second.recovered_fills) == 0
        await store3.close()

    asyncio.run(_run())


def test_p0_7_legacy_sqlite_migration_preserves_audit_and_blocks_missing_baseline_resume(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    db_path = tmp_path / "legacy_9b2f587.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.executescript(
        """
        CREATE TABLE tasks (
            task_id TEXT PRIMARY KEY,
            state TEXT NOT NULL,
            metadata_json TEXT NOT NULL DEFAULT '{}',
            updated_ts_ms INTEGER NOT NULL
        );
        CREATE TABLE orders (
            task_id TEXT NOT NULL,
            client_order_id TEXT NOT NULL,
            exchange_order_id TEXT NOT NULL,
            venue TEXT NOT NULL,
            symbol TEXT NOT NULL,
            inst_type TEXT NOT NULL,
            side TEXT NOT NULL,
            order_type TEXT NOT NULL,
            price TEXT,
            qty_base TEXT NOT NULL,
            filled_qty_base TEXT NOT NULL,
            avg_fill_price TEXT NOT NULL,
            fee_paid TEXT NOT NULL,
            fee_ccy TEXT NOT NULL,
            status TEXT NOT NULL,
            created_ts_ms INTEGER NOT NULL,
            updated_ts_ms INTEGER NOT NULL,
            PRIMARY KEY (task_id, client_order_id)
        );
        CREATE TABLE fills (
            venue TEXT NOT NULL,
            fill_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            client_order_id TEXT NOT NULL,
            exchange_order_id TEXT NOT NULL,
            symbol TEXT NOT NULL,
            inst_type TEXT NOT NULL,
            leg_type TEXT NOT NULL,
            leg_role TEXT NOT NULL,
            side TEXT NOT NULL,
            fill_price TEXT NOT NULL,
            fill_qty_base TEXT NOT NULL,
            fee TEXT NOT NULL,
            fee_ccy TEXT NOT NULL,
            is_maker INTEGER NOT NULL,
            ts_ms INTEGER NOT NULL,
            PRIMARY KEY (venue, fill_id)
        );
        """
    )
    conn.execute(
        "INSERT INTO tasks VALUES (?, ?, ?, ?)",
        ("legacy-run-task", "running", '{"note":"legacy"}', 1700000000000),
    )
    conn.execute(
        "INSERT INTO tasks VALUES (?, ?, ?, ?)",
        ("legacy-done-task", "completed", '{"note":"done"}', 1700000000100),
    )
    conn.execute(
        "INSERT INTO orders VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "legacy-run-task",
            "old_mkr_1",
            "ex_old_1",
            "okx",
            "BTC-USDT",
            "spot",
            "buy",
            "post_only",
            "60000",
            "0.02",
            "0.01",
            "60000",
            "0.6",
            "USDT",
            "partially_filled",
            1700000000000,
            1700000000050,
        ),
    )
    conn.execute(
        "INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            "okx",
            "shared_legacy_trd_1",
            "legacy-run-task",
            "old_mkr_1",
            "ex_old_1",
            "BTC-USDT",
            "spot",
            "spot",
            "maker",
            "buy",
            "60000",
            "0.01",
            "0.6",
            "USDT",
            1,
            1700000000050,
        ),
    )
    conn.commit()
    conn.close()

    async def _run() -> None:
        store = SqliteStateStore(db_path)
        await store.initialize()

        # 1. Original audit rows preserved cleanly
        rec = await store.load_task_record("legacy-run-task")
        assert rec is not None
        assert rec.state == TaskState.RUNNING
        assert rec.baseline_spot_base is None
        assert rec.baseline_perp_base is None
        fills = await store.load_task_fills("legacy-run-task")
        assert len(fills) == 1
        assert fills[0].fill_id == "shared_legacy_trd_1"
        orders = await store.load_task_orders("legacy-run-task")
        assert len(orders) == 1
        assert orders[0].order.client_order_id == "old_mkr_1"

        # 2. Upgraded fills PK(venue, inst_type, symbol, fill_id) now allows same tradeId on PERP!
        await store.save_fill(
            "legacy-run-task",
            FillEvent(
                fill_id="shared_legacy_trd_1",
                client_order_id="old_tkr_1",
                exchange_order_id="ex_old_2",
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                side=OrderSide.SELL,
                fill_price=Decimal("60010"),
                fill_qty_base=Decimal("0.01"),
                fee=Decimal("0.3"),
                fee_ccy="USDT",
                is_maker=False,
                ts_ms=1700000000060,
            ),
        )
        assert len(await store.load_task_fills("legacy-run-task")) == 2

        # 3. Attempting to auto-resume legacy RUNNING task without baseline MUST fail explicitly & place ZERO orders!
        cfg_legacy = _cfg(task_id="legacy-run-task", target_base_qty="0.02", db_path=str(db_path))
        gw = _SafetyMockGateway(
            cfg_legacy.exchange,
            ExchangeCredentials("k", "s", "p", simulated=True),
            AsyncEventBus(),
            okx_btc_spot_meta,
            okx_btc_perp_meta,
        )
        gw.spot_pos = Decimal("0.02")
        eng_run = ArbitrageExecutionEngine(cfg_legacy, gw, AsyncEventBus(), state_store=store, tick_interval_sec=0.015)
        with pytest.raises(PreTradeCheckError, match="missing persisted pre-trade baseline"):
            await eng_run.start()
        assert len(gw.placed_requests) == 0

        # 4. Legacy COMPLETED task remains blocked too
        cfg_done = _cfg(task_id="legacy-done-task", target_base_qty="0.02", db_path=str(db_path))
        eng_done = ArbitrageExecutionEngine(cfg_done, gw, AsyncEventBus(), state_store=store, tick_interval_sec=0.015)
        with pytest.raises(PreTradeCheckError, match="already COMPLETED"):
            await eng_done.start()
        await store.close()

    asyncio.run(_run())


# ============================================================================
# Combined End-to-End Complex Scenario:
# Partial Maker fill -> Taker response lost -> Crash/Restart -> REST recover ->
# Late WS arrives -> Remainder Maker+Taker -> Tail sweep -> COMPLETED
# ============================================================================


def test_combined_end_to_end_partial_maker_taker_timeout_restart_rest_recover_late_ws_completed(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    db_path = tmp_path / "e2e_combined.sqlite3"
    cfg = _cfg(
        task_id="e2e-combo-1",
        target_base_qty="0.03",
        hedge_threshold_usdt="500",
        single_slice_usdt="2500",
        db_path=str(db_path),
    )

    async def _run() -> None:
        bus1 = AsyncEventBus()
        gw = _SafetyMockGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=True),
            bus1,
            okx_btc_spot_meta,
            okx_btc_perp_meta,
        )
        gw.taker_place_behavior = ["accept_timeout", "normal"]

        orig_place = gw.place_order
        lost_taker_cid: list[str] = []

        async def _capture_and_timeout_taker(req: OrderRequest) -> OrderState:
            if req.tag == "arbtaker" and not lost_taker_cid:
                lost_taker_cid.append(req.client_order_id)
                gw.not_found_remaining[req.client_order_id] = 5
            return await orig_place(req)

        gw.place_order = _capture_and_timeout_taker  # type: ignore[method-assign]

        store1 = SqliteStateStore(db_path)
        notifier1 = _RecordingNotifier()
        eng1 = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus1,
            notifier=notifier1,
            state_store=store1,
            tick_interval_sec=0.015,
            risk_recovery_backoff_sec=0.05,
        )
        run1_task = asyncio.create_task(eng1.start())

        await _wait_until(lambda: eng1._active_maker_order is not None)
        first_mkr_cid = eng1._active_maker_order.client_order_id
        await gw.emit_ws_fill(
            first_mkr_cid,
            Decimal("0.01"),
            Decimal("60000"),
            LegType.SPOT,
            LegRole.MAKER,
            final_status=OrderStatus.CANCELED,
        )
        await _wait_until(lambda: len(lost_taker_cid) == 1 and eng1.fsm.state == TaskState.PAUSED_RISK)

        # Simulate sudden process crash while unknown Taker intent is persisted
        run1_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run1_task
        await store1.close()

        store_check = SqliteStateStore(db_path)
        await store_check.initialize()
        pre_orders = {r.order.client_order_id: r for r in await store_check.load_task_orders("e2e-combo-1")}
        assert lost_taker_cid[0] in pre_orders
        assert pre_orders[lost_taker_cid[0]].submission_unknown is True
        await store_check.close()

        # Run 2: Process restarts -> exchange responds to REST get_order / get_order_fills
        gw.not_found_remaining.clear()
        bus2 = AsyncEventBus()
        gw.event_bus = bus2
        store2 = SqliteStateStore(db_path)
        notifier2 = _RecordingNotifier()
        eng2 = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus2,
            notifier=notifier2,
            state_store=store2,
            tick_interval_sec=0.015,
        )

        late_ws_taker_fill = gw.exchange_fills[lost_taker_cid[0]][0]
        late_ws_taker_order = gw.exchange_orders[lost_taker_cid[0]]

        async def _drive_run2() -> None:
            await _wait_until(
                lambda: eng2._active_maker_order is not None
                and eng2._active_maker_order.client_order_id != first_mkr_cid
                and not eng2._active_maker_order.status.is_terminal
            )
            assert eng2._active_maker_order.qty_base == Decimal("0.02")

            # Inject the LATE WS push for the already-REST-recovered Taker order
            await bus2.publish(late_ws_taker_fill)
            await bus2.publish(late_ws_taker_order)
            await asyncio.sleep(0.03)
            assert eng2.accumulator.confirmed_net_exposure_base == Decimal("0")

            # Fill the remaining 0.02 Maker -> final 0.02 Taker hedge -> tail sweep -> COMPLETED
            await gw.emit_ws_fill(
                eng2._active_maker_order.client_order_id,
                Decimal("0.02"),
                Decimal("60000"),
                LegType.SPOT,
                LegRole.MAKER,
            )

        driver2 = asyncio.create_task(_drive_run2())
        await asyncio.wait_for(eng2.start(), timeout=6.0)
        await driver2

        assert eng2.fsm.state == TaskState.COMPLETED
        assert gw.spot_pos == Decimal("0.03")
        assert gw.perp_pos == Decimal("-0.03")
        assert eng2.accumulator.confirmed_net_exposure_base == Decimal("0")
        assert eng2.accumulator.gross_maker_filled_base == Decimal("0.03")
        assert eng2.accumulator.maker_filled_notional_usdt == Decimal("1800")

        mkr_reqs = [r for r in gw.placed_requests if r.tag == "arbmaker"]
        tkr_reqs = [r for r in gw.placed_requests if r.tag == "arbtaker"]
        assert len(mkr_reqs) == 2
        assert len(tkr_reqs) == 2
        assert [r.qty_base for r in tkr_reqs] == [Decimal("0.01"), Decimal("0.02")]

        fresh_acc = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=cfg.hedging,
        )
        await store2.replay_into_accumulator("e2e-combo-1", fresh_acc)
        assert fresh_acc.confirmed_net_exposure_base == Decimal("0")
        assert fresh_acc.gross_maker_filled_base == Decimal("0.03")
        assert fresh_acc.maker_filled_notional_usdt == Decimal("1800")
        task_rec = await store2.load_task_record("e2e-combo-1")
        assert task_rec is not None and task_rec.state == TaskState.COMPLETED
        fills = await store2.load_task_fills("e2e-combo-1")
        assert len(fills) == 4
        await store2.close()

    asyncio.run(_run())


def test_restart_treats_unconfirmed_pending_new_as_unknown_first_not_found_then_recovers_fill(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Scenario:
      intent persisted (`PENDING_NEW`, empty exchange_order_id, submission_unknown=False)
      -> exchange accepts & fills 0.02 BTC -> abrupt process exit BEFORE place_order returns
      -> restart: first get_order returns OrderNotFoundError -> later get_order sees FILLED (0.02 BTC).
    Verify:
      1. Restart promotes PENDING_NEW without exchange_order_id to submission_unknown=True & pauses (PAUSED_RISK).
      2. First lookup miss never spawns a second Maker order; strictly ONE Maker clOrdId exists end-to-end.
      3. Subsequent verification recovers the 0.02 BTC fill cleanly, hedges 0.02 BTC, and completes.
    """
    db_path = tmp_path / "pending_new_restart.sqlite3"
    cfg = _cfg(task_id="pending-new-restart-1", target_base_qty="0.02", db_path=str(db_path))

    class _AbruptProcessExit(BaseException):
        pass

    async def _run() -> None:
        # Run 1: Persist PENDING_NEW intent, fill on exchange, crash before response returns
        bus1 = AsyncEventBus()
        gw = _SafetyMockGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=True),
            bus1,
            okx_btc_spot_meta,
            okx_btc_perp_meta,
        )
        store1 = SqliteStateStore(db_path)
        eng1 = ArbitrageExecutionEngine(cfg, gw, bus1, state_store=store1, tick_interval_sec=0.015)

        orig_place = gw.place_order
        captured_cids: list[str] = []

        async def _fill_then_abrupt_exit(req: OrderRequest) -> OrderState:
            if req.tag == "arbmaker" and not captured_cids:
                captured_cids.append(req.client_order_id)
                pre_orders = {r.order.client_order_id: r for r in await store1.load_task_orders(cfg.task.task_id)}
                assert req.client_order_id in pre_orders
                assert pre_orders[req.client_order_id].order.status == OrderStatus.PENDING_NEW
                assert pre_orders[req.client_order_id].order.exchange_order_id == ""
                assert pre_orders[req.client_order_id].submission_unknown is False

                st = await orig_place(req)
                gw._fill_on_exchange_only(st, req.qty_base, Decimal("60000"), LegType.SPOT, LegRole.MAKER)
                raise _AbruptProcessExit("Simulated abrupt exit before place_order return")
            return await orig_place(req)

        gw.place_order = _fill_then_abrupt_exit  # type: ignore[method-assign]
        with pytest.raises(_AbruptProcessExit):
            await eng1.start()
        await store1.close()

        assert len(captured_cids) == 1
        first_maker_cid = captured_cids[0]

        # Confirm SQLite persisted PENDING_NEW without exchange_order_id and 0 fills before crash
        store_mid = SqliteStateStore(db_path)
        await store_mid.initialize()
        mid_orders = await store_mid.load_task_orders(cfg.task.task_id)
        assert len(mid_orders) == 1
        assert mid_orders[0].order.client_order_id == first_maker_cid
        assert mid_orders[0].order.status == OrderStatus.PENDING_NEW
        assert mid_orders[0].order.exchange_order_id == ""
        assert await store_mid.load_task_fills(cfg.task.task_id) == []
        await store_mid.close()

        # Run 2: Restart with restore of original place_order + transient first get_order 404
        gw.place_order = orig_place  # type: ignore[method-assign]
        gw.not_found_remaining[first_maker_cid] = 1
        bus2 = AsyncEventBus()
        gw.event_bus = bus2
        store2 = SqliteStateStore(db_path)
        eng2 = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus2,
            state_store=store2,
            tick_interval_sec=0.015,
            risk_recovery_backoff_sec=0.03,
            max_unknown_order_verify_attempts=5,
        )
        await asyncio.wait_for(eng2.start(), timeout=5.0)

        assert eng2.fsm.state == TaskState.COMPLETED
        assert TaskState.PAUSED_RISK in [t.to_state for t in eng2.fsm.history]
        assert gw.get_order_calls.count(first_maker_cid) >= 2

        maker_reqs = [r for r in gw.placed_requests if r.tag == "arbmaker"]
        assert [r.client_order_id for r in maker_reqs] == [first_maker_cid]
        assert eng2.accumulator.gross_maker_filled_base == Decimal("0.02")
        assert gw.spot_pos == Decimal("0.02")
        assert gw.perp_pos == Decimal("-0.02")
        assert eng2.accumulator.confirmed_net_exposure_base == Decimal("0")

        persisted_makers = [
            r for r in await store2.load_task_orders(cfg.task.task_id) if r.purpose == OrderPurpose.MAKER
        ]
        assert [r.order.client_order_id for r in persisted_makers] == [first_maker_cid]
        assert persisted_makers[0].submission_unknown is False
        assert persisted_makers[0].order.status == OrderStatus.FILLED

        fresh = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=cfg.hedging,
        )
        await store2.replay_into_accumulator(cfg.task.task_id, fresh)
        assert fresh.gross_maker_filled_base == Decimal("0.02")
        assert fresh.confirmed_net_exposure_base == Decimal("0")
        await store2.close()

    asyncio.run(_run())


def test_p0_1_canceling_restart_downtime_fill_first_not_found_then_filled_recovers_single_maker(
    tmp_path: Path,
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Scenario (P0-1 regression):
      SQLite has persisted `CANCELING` for accepted Maker `mkr_canceling_1`
      -> downtime fills 0.02 BTC on exchange (`FILLED`)
      -> restart: first REST `get_order` returns `OrderNotFoundError`, subsequent probe sees `FILLED`.
    Verify:
      1. First `OrderNotFoundError` NEVER marks `mkr_canceling_1` as `CANCELED` or settled; blocks new Maker.
      2. Engine enters `PAUSED_RISK`, probes original `clOrdId`, recovers 0.02 BTC fill, hedges 0.02 BTC Perp.
      3. Strictly one Maker `clOrdId` exists end-to-end; final positions & SQLite audit match 0.02 / -0.02.
    """
    db_path = tmp_path / "p0_1_canceling_not_found.sqlite3"
    cfg = _cfg(task_id="p01-canceling-nf", target_base_qty="0.02", db_path=str(db_path))

    async def _run() -> None:
        store1 = SqliteStateStore(db_path)
        await store1.initialize()
        await store1.save_task_state(cfg.task.task_id, TaskState.RUNNING)
        await store1.save_task_baseline(
            cfg.task.task_id,
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
            baseline_spot_base=Decimal("0"),
            baseline_perp_base=Decimal("0"),
            captured_ts_ms=1000,
        )
        canceling_order = OrderState(
            client_order_id="mkr_canceling_1",
            exchange_order_id="ex_mkr_c1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("60000"),
            qty_base=Decimal("0.02"),
            filled_qty_base=Decimal("0"),
            status=OrderStatus.CANCELING,
            created_ts_ms=1000,
            updated_ts_ms=1050,
        )
        await store1.save_order_record(
            PersistedOrderRecord(
                task_id=cfg.task.task_id,
                purpose=OrderPurpose.MAKER,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                order=canceling_order,
                submission_unknown=False,
            )
        )
        await store1.close()

        bus = AsyncEventBus()
        gw = _SafetyMockGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=True),
            bus,
            okx_btc_spot_meta,
            okx_btc_perp_meta,
        )
        gw.exchange_orders["mkr_canceling_1"] = OrderState(
            client_order_id="mkr_canceling_1",
            exchange_order_id="ex_mkr_c1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("60000"),
            qty_base=Decimal("0.02"),
            filled_qty_base=Decimal("0"),
            status=OrderStatus.OPEN,
        )
        gw._fill_on_exchange_only(
            gw.exchange_orders["mkr_canceling_1"],
            Decimal("0.02"),
            Decimal("60000"),
            LegType.SPOT,
            LegRole.MAKER,
        )
        # Simulate transient REST lookup miss on first query right after restart
        gw.not_found_remaining["mkr_canceling_1"] = 1

        store2 = SqliteStateStore(db_path)
        eng = ArbitrageExecutionEngine(
            cfg,
            gw,
            bus,
            state_store=store2,
            tick_interval_sec=0.015,
            risk_recovery_backoff_sec=0.03,
            max_unknown_order_verify_attempts=5,
        )
        await asyncio.wait_for(eng.start(), timeout=5.0)

        assert eng.fsm.state == TaskState.COMPLETED
        assert TaskState.PAUSED_RISK in [t.to_state for t in eng.fsm.history]
        assert gw.get_order_calls.count("mkr_canceling_1") >= 2
        assert [r for r in gw.placed_requests if r.tag == "arbmaker"] == []
        assert [r.qty_base for r in gw.placed_requests if r.tag == "arbtaker"] == [Decimal("0.02")]
        assert gw.spot_pos == Decimal("0.02")
        assert gw.perp_pos == Decimal("-0.02")
        assert eng.accumulator.gross_maker_filled_base == Decimal("0.02")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("0")

        persisted_makers = [
            r for r in await store2.load_task_orders(cfg.task.task_id) if r.purpose == OrderPurpose.MAKER
        ]
        assert [r.order.client_order_id for r in persisted_makers] == ["mkr_canceling_1"]
        assert persisted_makers[0].order.status == OrderStatus.FILLED
        assert persisted_makers[0].order.filled_qty_base == Decimal("0.02")
        assert persisted_makers[0].submission_unknown is False

        fresh = ExposureAccumulator(
            base_ccy="BTC",
            taker_side=OrderSide.SELL,
            hedging_config=cfg.hedging,
        )
        await store2.replay_into_accumulator(cfg.task.task_id, fresh)
        assert fresh.gross_maker_filled_base == Decimal("0.02")
        assert fresh.confirmed_net_exposure_base == Decimal("0")
        await store2.close()

    asyncio.run(_run())
