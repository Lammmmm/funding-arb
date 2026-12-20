"""Funding rollover must fence only new entries, preserving the original task."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D

import pytest
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.core.enums import OrderSide
from funding_arb.core.types import now_ms


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.005)


@pytest.mark.asyncio
@pytest.mark.parametrize("symbol,field,action", [
    ("SOL", "fundingTime", "retry"),
    ("BTC", "fundingTime", "retry"),
    ("BTC", "ts", "retry"),
    ("SOL", "ts", "pause"),
    ("BTC", "fundingTime", "stop"),
])
async def test_stale_funding_waits_for_fresh_account(tmp_path, monkeypatch, symbol, field, action):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    original = gw.http.get
    stale = True

    async def get(path, params=None, **kwargs):
        rows = await original(path, params=params, **kwargs)
        if stale and path.endswith("/funding-rate") and params["instId"] == symbol + "-USDT-SWAP":
            rows[0][field] = str(now_ms() - (180001 if field == "ts" else 1))
        return rows

    gw.http.get = get
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_funding")
        assert task.control == "run" and symbol in task.error
        assert not gw.requests and task.attempts == 0 and not task.pending
        assert engine.risk._sampling_owner is None and not engine.risk._sample_lock.locked()
        assert engine.risk.ledger.other_reserved_usd() == 0
        assert task.next_retry_ts_ms is not None
        if action == "retry":
            stale = False
        else:
            await engine.control(task.task_id, action)
        await asyncio.wait_for(task.runner, 6)
        if action == "retry":
            assert task.status == "completed", task.snapshot()
            assert task.successes == task.attempts == 1
            assert [r.side for r in gw.requests] == [OrderSide.SELL, OrderSide.BUY]
            assert sum(p == "account/balance" for p, _ in state["calls"]) >= 3
        else:
            assert task.status == ("paused" if action == "pause" else "stopped")
            assert not gw.requests
        assert task.next_retry_ts_ms is None
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_expiry_at_last_check_preserves_burst_and_hedge(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, target="1500", thin=False)
    original = gw.place_order
    expired = False

    async def place(req, **kwargs):
        nonlocal expired
        if req.market_quote_notional_usdt == D(1000) and not expired:
            expired = True
            f, *rest = engine.risk._frames[task.task_id]
            assert f.funding_valid_until_ms > now_ms()
            engine.risk._frames[task.task_id] = (replace(f, funding_valid_until_ms=now_ms()), *rest)
            assert not engine.risk._is_hot_frame_valid(task)[0]
        return await original(req, **kwargs)

    gw.place_order = place
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_funding")
        assert task.attempts == 1 and task.next_batch == D(1000)
        assert gw.spot + gw.perp == 0 and not task.pending
        assert engine.risk.ledger.other_reserved_usd() == 0
        await asyncio.wait_for(task.runner, 6)
        assert task.status == "completed", task.snapshot()
        assert task.successes == task.attempts == 2
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == [500, 1000]
        (unsent,) = [o for o in task.orders.values() if o.error_code == "LOCAL_FUNDING_WAIT"]
        assert unsent.rejected and not unsent.unknown and "wire_send_ts_ms" not in unsent.timings
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_invalid_funding_not_retried(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    original = gw.http.get

    async def get(path, params=None, **kwargs):
        rows = await original(path, params=params, **kwargs)
        if path.endswith("/funding-rate"):
            rows[0]["ts"] = str(now_ms() + 60000)
        return rows

    gw.http.get = get
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 4)
        assert task.status == "paused" and "时间异常" in task.error
        assert not gw.requests
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_close_fence_precedes_initial_sampling(tmp_path, monkeypatch):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    blocked = True
    engine.risk.blocked_provider = lambda _: blocked
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_reconcile")
        assert not gw.requests and not any(p == "account/balance" for p, _ in state["calls"])
        blocked = False
        await asyncio.wait_for(task.runner, 5)
        assert task.status == "completed" and task.attempts == 1
    finally:
        await engine.shutdown()
