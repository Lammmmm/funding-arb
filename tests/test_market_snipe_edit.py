"""Parameter edits never execute orders or bypass settlement and resume admission."""

import asyncio
from decimal import Decimal as D
from unittest.mock import AsyncMock

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment
from funding_arb.core.exceptions import GatewayError
from funding_arb.execution.market_snipe import MarketSnipeEngine, MarketSnipeUpdate
from funding_arb.server.app import create_app
from test_market_snipe import finish_task, setup


def parameters(target="2000", retry=2000, slip="40"):
    return MarketSnipeUpdate(
        target_notional_usdt=D(target), retry_interval_ms=retry, max_slippage_bps=D(slip),
    )


async def rejected_task_after_restart(tmp_path):
    engine, gw, t, risk = await setup(tmp_path)
    gw.fail_spot_at = {i: GatewayError("platform's loan quota is insufficient", code="51008")
                       for i in range(1, 100)}
    await engine.control(t.task_id, "start")
    async with asyncio.timeout(2):
        while t.status != "waiting_inventory":
            await asyncio.sleep(.005)
    await engine.control(t.task_id, "pause")
    await finish_task(engine, t)
    assert t.spot_notional == 0 and all(o.rejected for o in t.orders.values())
    await engine.shutdown()
    restored = MarketSnipeEngine(
        store=engine.store, gateway_provider=lambda: asyncio.sleep(0, result=gw), risk=risk,
    )
    await restored.initialize()
    return restored, gw, restored.tasks[t.task_id], risk


@pytest.mark.asyncio
async def test_restarted_rejected_only_task_can_reconcile_then_edit_without_execution(tmp_path):
    engine, gw, t, risk = await rejected_task_after_restart(tmp_path)
    try:
        assert t.status == "reconciling" and not t.can_edit_parameters
        previous_orders = {key: o.payload() for key, o in t.orders.items()}
        request_count = len(gw.requests)
        finish = risk.finish
        risk.finish = AsyncMock(wraps=finish)
        result = await engine.reconcile_task(t.task_id)
        assert result["status"] == "paused" and result["can_edit_parameters"]
        risk.finish.assert_awaited_once_with(t)
        result = await engine.update_parameters(t.task_id, parameters("4500", retry=1000, slip="150"))
        assert result["target_notional_usdt"] == "4500" and result["control"] == "pause"
        assert len(gw.requests) == request_count and t.runner is None
        assert {key: o.payload() for key, o in t.orders.items()} == previous_orders
        saved = (await engine.store.load())["tasks"][0]
        assert saved["request"]["target_notional_usdt"] == "4500"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_restarted_rejected_only_task_keeps_block_when_account_check_fails(tmp_path):
    engine, _, t, risk = await rejected_task_after_restart(tmp_path)
    original = t.request
    try:
        risk.finish = AsyncMock(side_effect=ValueError("账户仓位不一致"))
        with pytest.raises(ValueError, match="账户仓位不一致"):
            await engine.reconcile_task(t.task_id)
        assert t.status == "reconciling" and not t.can_edit_parameters
        with pytest.raises(ValueError):
            await engine.update_parameters(t.task_id, parameters())
        assert t.request is original
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_unknown_submission_is_never_cleared_by_rejected_only_recovery(tmp_path, monkeypatch):
    engine, _, t, risk = await rejected_task_after_restart(tmp_path)
    try:
        order = next(iter(t.orders.values()))
        order.rejected, order.unknown = False, True
        risk.finish = AsyncMock()
        monkeypatch.setattr("funding_arb.execution.market_snipe.verify_empty_entry", AsyncMock(return_value=None))
        result = await engine.reconcile_task(t.task_id)
        assert result["status"] == "reconciling" and result["has_unknown_orders"]
        assert not result["can_edit_parameters"] and order.unknown and not order.rejected
        risk.finish.assert_not_awaited()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_edit_draft_persists_without_starting_and_survives_restart(tmp_path):
    engine, gw, t, risk = await setup(tmp_path)
    try:
        # An older queued snapshot must not overwrite the edited request.
        engine._queue("tasks", t, t.payload())
        snap = await engine.update_parameters(t.task_id, parameters("2000.00000001"))
        assert snap["can_edit_parameters"] is True
        assert snap["status"] == "draft" and snap["control"] == "pause"
        assert snap["target_notional_usdt"] == "2000.00000001"
        assert snap["retry_interval_ms"] == 2000 and snap["max_slippage_bps"] == "40"
        assert not gw.requests and not risk.budgets and t.runner is None
        assert t.request.max_unhedged_usdt == D("100000")
        restored = MarketSnipeEngine(
            store=engine.store, gateway_provider=engine.gateway_provider, risk=risk,
        )
        await engine.shutdown()
        try:
            await restored.initialize()
            saved = restored.tasks[t.task_id]
            assert saved.request == t.request and saved.runner is None
            assert saved.snapshot()["can_edit_parameters"] is True
        finally:
            await restored.shutdown()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_edit_waits_for_pause_preserves_fills_and_resume_uses_remaining_target(tmp_path):
    engine, gw, t, risk = await setup(tmp_path)
    gw.hold_spot.clear()
    original = t.request
    try:
        await engine.control(t.task_id, "start")
        async with asyncio.timeout(2):
            while not gw.requests:
                await asyncio.sleep(.005)
        with pytest.raises(ValueError, match="先暂停"):
            await engine.update_parameters(t.task_id, parameters())
        assert t.request is original and t.control == "run"
        await engine.control(t.task_id, "pause")
        with pytest.raises(ValueError, match="先暂停"):
            await engine.update_parameters(t.task_id, parameters())
        gw.hold_spot.set()
        await finish_task(engine, t)
        assert t.snapshot()["can_edit_parameters"] is True
        assert t.spot_notional == D("500")
        before = t.snapshot()
        order_ids = set(t.orders)
        requests_before = len(gw.requests)
        with pytest.raises(ValueError, match="不能低于已成交"):
            await engine.update_parameters(t.task_id, parameters("499.999999999999"))
        await engine.update_parameters(t.task_id, parameters("750", retry=100))
        after = t.snapshot()
        for field in ("spot_notional_usdt", "spot_filled_base", "perp_filled_base", "attempts", "successes", "fees_by_ccy"):
            assert after[field] == before[field]
        assert set(t.orders) == order_ids and len(gw.requests) == requests_before
        assert t.status == "paused" and t.control == "pause"
        await engine.control(t.task_id, "resume")
        assert (await finish_task(engine, t))["status"] == "completed"
        assert risk.budgets == [D("500"), D("250")]
        assert t.spot_notional == t.hedged_notional == D("750")
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["completed", "stopped", "reconciling", "error"])
async def test_edit_rejects_ended_or_unsettled_states(tmp_path, status):
    engine, gw, t, _ = await setup(tmp_path)
    original = t.request
    try:
        t.status = status
        assert t.snapshot()["can_edit_parameters"] is False
        with pytest.raises(ValueError):
            await engine.update_parameters(t.task_id, parameters())
        assert t.request is original and not gw.requests
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_failed_hedge_cannot_be_bypassed_by_edit(tmp_path):
    engine, gw, t, _ = await setup(tmp_path)
    gw.fail_hedge = True
    original = t.request
    try:
        await engine.control(t.task_id, "start")
        await finish_task(engine, t)
        assert t.hedge_failed and not t.snapshot()["can_edit_parameters"]
        with pytest.raises(ValueError):
            await engine.update_parameters(t.task_id, parameters())
        assert t.request is original and engine.reconcile_blocked
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_edit_rejects_concurrent_reconciliation_and_failed_write_keeps_old_parameters(tmp_path, monkeypatch):
    engine, _, t, _ = await setup(tmp_path)
    original = t.request
    try:
        lock = engine._reconciliation_locks.setdefault(t.task_id, asyncio.Lock())
        async with lock:
            with pytest.raises(ValueError, match="正在核对"):
                await engine.update_parameters(t.task_id, parameters())
        monkeypatch.setattr(engine.store, "put", AsyncMock(side_effect=OSError("disk full")))
        with pytest.raises(OSError, match="disk full"):
            await engine.update_parameters(t.task_id, parameters())
        assert t.request is original
        stored = (await engine.store.load())["tasks"][0]
        assert stored["request"]["target_notional_usdt"] == "3500"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_edit_api_auth_validation_not_found_and_whitelisted_fields(tmp_path):
    app = create_app(
        db_path=tmp_path / "api.sqlite", dashboard_token="test", server_env=Environment.LIVE,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
    )
    engine = app.state.runtimes[next(iter(app.state.runtimes))].market_snipe
    body = dict(target_notional_usdt="3000", retry_interval_ms=1500, max_slippage_bps="50")
    path = "/api/v2/market-snipe/tasks/mstestedit123"
    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.patch(path, json=body)).status_code == 401
            client.headers["X-Dashboard-Token"] = "test"
            assert (await client.patch(path, json=body)).status_code == 404
            created = await client.post("/api/v2/market-snipe/tasks", json=dict(
                task_id="mstestedit123", ccy="SOL", target_notional_usdt="1000",
            ))
            assert created.status_code == 201
            for override in [dict(target_notional_usdt="NaN"), dict(target_notional_usdt="0"),
                             dict(target_notional_usdt="Infinity"), dict(target_notional_usdt="100000001"),
                             dict(retry_interval_ms=99), dict(retry_interval_ms=60001),
                             dict(max_slippage_bps="0"), dict(max_slippage_bps="201"),
                             dict(max_slippage_bps="1.5"), dict(ccy="BTC"), dict(task_id="msother123"),
                             dict(max_unhedged_usdt="1")]:
                assert (await client.patch(path, json={**body, **override})).status_code == 422
            response = await client.patch(path, json=body)
            assert response.status_code == 200
            assert response.json()["target_notional_usdt"] == "3000"
            assert response.json()["ccy"] == "SOL" and response.json()["status"] == "draft"
            assert engine.tasks["mstestedit123"].runner is None
    finally:
        await engine.shutdown()
