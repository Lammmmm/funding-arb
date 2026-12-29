"""Lifecycle notices are durable, deduplicated and independent of trade execution."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from funding_arb.execution.market_snipe import MarketSnipeEngine, MarketSnipeRequest
from funding_arb.monitor.alerts_v2 import ArbitrageAlertDispatcher
from funding_arb.risk.market_snipe import OwnerDenied
from test_market_snipe import FakeRisk, finish_task, setup


@pytest.mark.asyncio
async def test_start_stop_notice_with_pending_order_and_repeated_stop(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1800")
    engine.alert = AsyncMock()
    gw.hold_spot.clear()
    try:
        await engine.control(t.task_id, "start")
        for _ in range(100):
            if gw.requests:
                break
            await asyncio.sleep(0.005)
        assert gw.requests
        await engine.control(t.task_id, "stop")
        await engine.control(t.task_id, "stop")
        await asyncio.wait_for(engine._progress_idle.wait(), 2)
        calls = [c.args for c in engine.alert.await_args_list]
        started = [c for c in calls if c[0].startswith("market_snipe_start:")]
        stopped = [c for c in calls if c[0].startswith("market_snipe_stop:")]
        assert len(started) == len(stopped) == 1
        assert "启动请求已接受" in started[0][1] and "不代表借币或成交成功" in started[0][2]
        assert "停止请求已接受" in stopped[0][1] and "仍会继续确认" in stopped[0][2]
        assert t.task_id in stopped[0][2] and "北京时间" in stopped[0][2]
        assert t.pending and t.control == "stop" and not t.runner.done()
        gw.hold_spot.set()
        assert (await finish_task(engine, t))["status"] == "stopped"
        assert not await engine.store.pending_control_alerts()
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_slow_start_notice_never_blocks_fills_doubling_or_hedge(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    sending, release = asyncio.Event(), asyncio.Event()

    async def alert(event, *_):
        if event.startswith("market_snipe_start:"):
            sending.set()
            await release.wait()

    engine.alert = alert
    try:
        await engine.control(t.task_id, "start")
        await asyncio.wait_for(sending.wait(), 2)
        assert (await finish_task(engine, t))["status"] == "completed"
        assert gw.spot + gw.perp == 0
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side.value == "sell"] == [
            500,
            1000,
        ]
        assert await engine.store.pending_control_alerts()
        release.set()
        await asyncio.wait_for(engine._progress_idle.wait(), 2)
        assert not await engine.store.pending_control_alerts()
    finally:
        release.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_delivery_failure_retries_without_dispatcher_cooldown_losing_stop(tmp_path):
    engine, _, t, _ = await setup(tmp_path)
    notifier = AsyncMock()
    notifier.send_alert.side_effect = [ConnectionError("temporary"), None, None]
    dispatcher = ArbitrageAlertDispatcher(notifier)
    engine.alert = dispatcher.notify_event
    try:
        await engine.control(t.task_id, "stop")
        other = await engine.create(
            MarketSnipeRequest(task_id="msothernotice", ccy="ETH", target_notional_usdt="500")
        )
        await engine.control(other["task_id"], "stop")
        await asyncio.wait_for(engine._progress_idle.wait(), 3)
        assert notifier.send_alert.await_count == 3
        titles = [c.kwargs["title"] for c in notifier.send_alert.await_args_list]
        assert "SOL" in titles[0] and "SOL" in titles[1] and "ETH" in titles[2]
        assert not await engine.store.pending_control_alerts()
        assert t.status == "stopped" and not t.error
        await engine.control(t.task_id, "stop")
        assert notifier.send_alert.await_count == 3
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_restart_recovers_unsent_notice_once_without_replaying_sent_history(tmp_path):
    engine, gw, t, _ = await setup(tmp_path)
    t.control, t.status = "stop", "stopped"
    payload = dict(event="market_snipe_stop:test", title="停止请求已接受", detail=t.task_id)
    await engine.store.save_control_alert(t.task_id, t.payload(), "event-one", payload)
    await engine.shutdown()
    for expected in [1, 0]:
        alert = AsyncMock()
        restored = MarketSnipeEngine(
            store=engine.store,
            gateway_provider=lambda: asyncio.sleep(0, result=gw),
            risk=FakeRisk(),
            alert=alert,
        )
        await restored.initialize()
        try:
            await asyncio.wait_for(restored._progress_idle.wait(), 2)
            assert alert.await_count == expected
            assert not await restored.store.pending_control_alerts()
            assert restored.tasks[t.task_id].runner is None
        finally:
            await restored.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal, stops", [
    (OwnerDenied("额度已用满，未下单"), True),
    (ValueError("保证金暂时不足，未下单"), False),  # Tried again later, so there is no pause to report.
])
async def test_repeated_real_start_and_automatic_pause_each_notify_within_cooldown(
    tmp_path, refusal, stops
):
    engine, gw, t, risk = await setup(tmp_path)
    risk.authorize = AsyncMock(side_effect=refusal)
    notifier = AsyncMock()
    engine.alert = ArbitrageAlertDispatcher(notifier).notify_event
    try:
        for _ in range(2):
            await engine.control(t.task_id, "start")
            assert (await finish_task(engine, t))["status"] == "paused"
            await asyncio.wait_for(engine._progress_idle.wait(), 2)
        titles = [c.kwargs["title"] for c in notifier.send_alert.await_args_list]
        assert sum("启动请求已接受" in title for title in titles) == 2
        assert sum("任务异常暂停" in title for title in titles) == (2 if stops else 0)
        assert not gw.requests
    finally:
        await engine.shutdown()
