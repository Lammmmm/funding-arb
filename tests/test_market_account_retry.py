"""An interrupted V2 snapshot may be read again, but writes must not be replayed."""

import asyncio

import pytest
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.core.enums import OrderSide
from funding_arb.core.exceptions import GatewayError, NetworkTransientError, RateLimitError
from funding_arb.core.types import now_ms


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.005)


@pytest.mark.asyncio
async def test_inventory_refresh_deadline_resamples_before_new_attempt(tmp_path, monkeypatch):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    gw.fail_spot_at = {1: GatewayError("platform's loan quota is insufficient", code="51008")}
    risk = engine.risk
    original = risk._collect_frame
    reads = 0

    async def collect(t):
        nonlocal reads
        reads += 1
        if reads == 2:
            await asyncio.Event().wait()  # cancelled by the actual preparation deadline
        return await original(t)

    async def periodic(t, remaining_ms):
        if reads == 1:
            await risk._frame(t, force=True, periodic=True)

    monkeypatch.setattr("funding_arb.execution.market_snipe.PREPARE_TIMEOUT_SEC", 1)
    monkeypatch.setattr(risk, "_collect_frame", collect)
    monkeypatch.setattr(risk, "prepare_retry", periodic)
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_account")
        assert task.control == "run" and "超时" in task.error
        assert task.attempts == len(gw.requests) == 1 and not task.pending
        assert task.next_retry_ts_ms > now_ms()
        assert task.task_id not in risk._frames and risk.ledger.other_reserved_usd() == 0
        assert not risk._sample_lock.locked() and risk._sampling_owner is None
        before = state["balance_reads"]
        await asyncio.wait_for(task.runner, 5)
        assert task.status == "completed", task.snapshot()
        assert state["balance_reads"] > before
        assert task.attempts == 2 and task.successes == 1 and task.data_retries == 0
        assert [r.side for r in gw.requests] == [OrderSide.SELL, OrderSide.SELL, OrderSide.BUY]
        assert task.next_retry_ts_ms is None and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["pause", "stop", "recover"])
async def test_account_read_wait_is_interruptible_and_backs_off(tmp_path, monkeypatch, action):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    original = engine.risk._collect_frame
    failures = [TimeoutError(), NetworkTransientError("GET"), RateLimitError("429")]
    delays = []
    wait = engine._wait

    async def collect(t):
        if failures:
            raise failures.pop(0)
        return await original(t)

    async def observe(t, ms):
        if t.status == "waiting_account":
            assert not gw.requests and not t.pending and t.attempts == 0
            assert engine.risk._sampling_owner is None and not engine.risk._sample_lock.locked()
            delays.append(ms)
            if action == "recover":
                return
        await wait(t, ms)

    monkeypatch.setattr(engine.risk, "_collect_frame", collect)
    monkeypatch.setattr(engine, "_wait", observe)
    try:
        await engine.control(task.task_id, "start")
        if action != "recover":
            await until(lambda: bool(delays))
            await engine.control(task.task_id, action)
        await asyncio.wait_for(task.runner, 5)
        assert task.next_retry_ts_ms is None
        if action == "recover":
            assert delays == [1000, 2000, 4000]
            assert task.status == "completed" and task.attempts == task.successes == 1
        else:
            assert task.status == ("paused" if action == "pause" else "stopped")
            assert not gw.requests and delays == [1000]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_leverage_timeout_still_pauses(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, thin=False)
    task.request = task.request.model_copy(update={"auto_fit_leverage": True})
    calls = 0

    async def write(*args, **kwargs):
        nonlocal calls
        calls += 1
        raise TimeoutError

    monkeypatch.setattr(engine.risk, "_fit_leverage", write)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 5)
        assert task.status == "paused" and calls == 1 and not gw.requests
    finally:
        await engine.shutdown()
