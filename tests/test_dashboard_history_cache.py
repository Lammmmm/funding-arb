"""Real SQLite histories must not be replayed for every dashboard notification."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_target_completion_and_resume import CREDS, config, fill

from funding_arb.core.enums import (
    ArbAction,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.types import OrderState, PersistedOrderRecord
from funding_arb.server.app import _DashboardWsHub
from funding_arb.server.supervisor import TaskSupervisor
from funding_arb.storage.state_store import SqliteStateStore


async def history(tmp_path, state=TaskState.HALTED):
    store = SqliteStateStore(tmp_path / "history.sqlite3")
    await store.initialize()
    cfg = config("history-open", "5000")
    await store.save_task_config(
        cfg.task.task_id,
        cfg.model_dump_json(),
        state=state,
        venue=VenueId.OKX,
        spot_symbol=cfg.task.spot_symbol,
        perp_symbol=cfg.task.perp_symbol,
        direction=cfg.task.direction,
        action=cfg.task.action,
        maker_leg=cfg.task.maker_leg,
    )
    await store.save_task_baseline(
        cfg.task.task_id,
        venue=VenueId.OKX,
        spot_symbol=cfg.task.spot_symbol,
        perp_symbol=cfg.task.perp_symbol,
        direction=cfg.task.direction,
        action=cfg.task.action,
        maker_leg=cfg.task.maker_leg,
        baseline_spot_base=D(0),
        baseline_perp_base=D(0),
    )
    supervisor = TaskSupervisor(
        state_store=store,
        state_db_path=str(store.db_path),
        server_env=Environment.DEMO,
        simulated=True,
        credentials_provider=lambda: CREDS,
        gateway_factory=lambda *args: pytest.fail("Display must not access an exchange"),
    )
    return store, supervisor, cfg


@pytest.mark.asyncio
async def test_unchanged_history_reuses_value_but_never_returns_shared_mutable_model(
    tmp_path, monkeypatch
):
    store, supervisor, cfg = await history(tmp_path)
    reads = AsyncMock(wraps=store.load_task_fills)
    monkeypatch.setattr(store, "load_task_fills", reads)
    try:
        first = (await supervisor.list_tasks())[0]
        count = reads.await_count
        second = (await supervisor.list_tasks())[0]
        assert second.model_dump() == first.model_dump() and reads.await_count == count
        second.total_fees_by_ccy["BTC"] = "99"
        second.last_error = "caller mutation"
        third = (await supervisor.list_tasks())[0]
        assert third.model_dump() == first.model_dump()
        # Direct queries retain the existing authoritative path.
        await supervisor.get_task_snapshot(cfg.task.task_id)
        assert reads.await_count > count
    finally:
        await store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("external", [False, True])
async def test_fill_commit_invalidates_even_without_task_checkpoint_change(tmp_path, external):
    store, supervisor, cfg = await history(tmp_path)
    writer = SqliteStateStore(store.db_path) if external else store
    if external:
        await writer.initialize()
    try:
        first = (await supervisor.list_tasks())[0]
        before = await store.snapshot_revision()
        await writer.save_fill(cfg.task.task_id, fill(cfg.task.task_id, InstrumentType.SPOT))
        second = (await supervisor.list_tasks())[0]
        assert second.updated_ts_ms == first.updated_ts_ms
        assert second.gross_maker_filled_base == "0.02" and second.fill_count == 1
        assert await store.snapshot_revision() != before
        if external:
            # In-place edits with unchanged row count/IDs must invalidate too.
            async with writer._lock:
                writer._require_conn().execute("UPDATE fills SET fee=?", ("0.25",))
                writer._require_conn().commit()
            third = (await supervisor.list_tasks())[0]
            assert third.total_fees_by_ccy["USDT"] == "0.25"
    finally:
        if external:
            await writer.close()
        await store.close()


@pytest.mark.asyncio
async def test_provisional_order_commit_invalidates_without_fill_or_task_update(tmp_path):
    store, supervisor, cfg = await history(tmp_path)
    try:
        first = (await supervisor.list_tasks())[0]
        state = OrderState(
            "provisional",
            "exchange-provisional",
            VenueId.OKX,
            cfg.task.spot_symbol,
            InstrumentType.SPOT,
            OrderSide.BUY,
            OrderType.LIMIT,
            D("60000"),
            D("0.02"),
            filled_qty_base=D("0.02"),
            avg_fill_price=D("60000"),
            status=OrderStatus.FILLED,
        )
        await store.save_order_record(
            PersistedOrderRecord(
                cfg.task.task_id,
                state,
                LegType.SPOT,
                LegRole.MAKER,
                OrderPurpose.MAKER,
            )
        )
        second = (await supervisor.list_tasks())[0]
        assert second.updated_ts_ms == first.updated_ts_ms and second.fill_count == 0
        assert second.gross_maker_filled_base == "0.02"
        assert second.maker_filled_notional_usdt == "1200.00"
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_linked_close_fill_invalidates_parent_remaining_quantity(tmp_path):
    store, supervisor, cfg = await history(tmp_path)
    try:
        for kind in (InstrumentType.SPOT, InstrumentType.PERP):
            await store.save_fill(cfg.task.task_id, fill(cfg.task.task_id, kind))
        first = (await supervisor.list_tasks())[0]
        assert first.remaining_close_qty_base == "0.02"
        close_cfg = cfg.model_copy(
            update={
                "task": cfg.task.model_copy(
                    update={
                        "task_id": "linked-close",
                        "action": ArbAction.CLOSE,
                        "target_notional_usdt": None,
                        "target_base_qty": D("0.02"),
                    }
                )
            }
        )
        await store.save_task_config(
            "linked-close",
            close_cfg.model_dump_json(),
            state=TaskState.HALTED,
            source_open_task_id=cfg.task.task_id,
            action=ArbAction.CLOSE,
        )
        # Warm the parent after linking but before any close execution.
        await supervisor.list_tasks()
        for kind in (InstrumentType.SPOT, InstrumentType.PERP):
            f = fill("linked-close", kind, "0.005")
            f = replace(f, side=OrderSide.SELL if kind == InstrumentType.SPOT else OrderSide.BUY)
            await store.save_fill("linked-close", f)
        parent = next(x for x in await supervisor.list_tasks() if x.task_id == cfg.task.task_id)
        assert parent.updated_ts_ms == first.updated_ts_ms
        assert parent.remaining_close_qty_base == "0.015" and not parent.can_resume
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_error_context_active_runtime_and_unsupported_store_bypass_cache(
    tmp_path, monkeypatch
):
    store, supervisor, cfg = await history(tmp_path)
    try:
        first = (await supervisor.list_tasks())[0]
        supervisor._last_errors[cfg.task.task_id] = "new runtime failure"
        assert (await supervisor.list_tasks())[0].last_error == "new runtime failure"
        active = first.model_copy(update={"is_active": True, "state": "RUNNING"})
        live = AsyncMock(return_value=active)
        monkeypatch.setattr(supervisor, "_snapshot_from_managed", live)
        supervisor._active_tasks[cfg.task.task_id] = SimpleNamespace()
        await supervisor.list_tasks()
        await supervisor.list_tasks()
        assert live.await_count == 2 and not supervisor._record_snapshot_cache
        supervisor._active_tasks.clear()
        monkeypatch.setattr(store, "snapshot_revision", None)
        reads = AsyncMock(wraps=store.load_task_fills)
        monkeypatch.setattr(store, "load_task_fills", reads)
        await supervisor.list_tasks()
        count = reads.await_count
        await supervisor.list_tasks()
        assert reads.await_count > count
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_legacy_correction_during_cold_build_does_not_cache_completed_state(tmp_path):
    store, supervisor, cfg = await history(tmp_path, TaskState.COMPLETED)
    try:
        await store.save_fill(cfg.task.task_id, fill(cfg.task.task_id, InstrumentType.SPOT))
        for _ in range(3):
            item = (await supervisor.list_tasks())[0]
            assert item.state == "HALTED" and item.remaining_notional_usdt == "3800"
            assert "历史完成状态已纠正" in item.stop_reason
        assert (await store.load_task_record(cfg.task.task_id)).state == TaskState.HALTED
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_commit_during_read_is_not_retagged_as_a_fresh_snapshot(tmp_path, monkeypatch):
    store, supervisor, cfg = await history(tmp_path)
    original = supervisor._snapshot_from_record
    committed = False

    async def read_and_commit(rec):
        nonlocal committed
        result = await original(rec)
        if not committed:
            committed = True
            await store.save_fill(cfg.task.task_id, fill(cfg.task.task_id, InstrumentType.SPOT))
        return result

    monkeypatch.setattr(supervisor, "_snapshot_from_record", read_and_commit)
    try:
        assert (await supervisor.list_tasks())[0].fill_count == 0
        assert (await supervisor.list_tasks())[0].fill_count == 1
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_dashboard_notifications_coalesce_and_deliver_latest_state():
    class Supervisor:
        version = 0
        calls = 0

        def active_task_count(self):
            return 0

        async def list_tasks(self):
            self.calls += 1
            version = self.version
            return [SimpleNamespace(model_dump=lambda: {"version": version})]

    class Socket:
        frames = None

        def __init__(self):
            self.frames = []

        async def send_json(self, payload):
            self.frames.append((asyncio.get_running_loop().time(), payload))

        async def close(self, **kwargs):
            pass

    supervisor, socket = Supervisor(), Socket()
    hub = _DashboardWsHub(
        supervisor,
        server_env=Environment.DEMO,
        simulated=True,
        push_interval_sec=0.04,
    )
    await hub.add_client(socket)
    hub.start()
    try:
        for n in range(100):
            supervisor.version = n
            hub.notify_change()
            await asyncio.sleep(0.001)
        await asyncio.sleep(0.06)
        assert socket.frames[-1][1]["tasks"][0]["version"] == 99
        # Exclude the separately sent add-client snapshot.
        frames = socket.frames[1:]
        assert len(frames) >= 2
        assert all(b[0] - a[0] >= 0.035 for a, b in zip(frames, frames[1:]))
        assert supervisor.calls == len(socket.frames)
    finally:
        await hub.stop()


@pytest.mark.asyncio
async def test_connection_reopen_cannot_reuse_an_old_revision_after_external_fill(tmp_path):
    store, supervisor, cfg = await history(tmp_path)
    writer = SqliteStateStore(store.db_path)
    await writer.initialize()
    try:
        # Start each read connection with zero local writes; data_version also
        # restarts on reconnect, so neither number alone identifies its epoch.
        await store.close()
        first = (await supervisor.list_tasks())[0]
        assert first.fill_count == 0
        await store.close()
        await writer.save_fill(cfg.task.task_id, fill(cfg.task.task_id, InstrumentType.SPOT))
        second = (await supervisor.list_tasks())[0]
        assert second.fill_count == 1 and second.gross_maker_filled_base == "0.02"
    finally:
        await writer.close()
        await store.close()
