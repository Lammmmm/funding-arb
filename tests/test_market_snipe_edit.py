"""New parameters take effect at once. They never send, cancel, settle or resume anything."""

import asyncio
import re
from decimal import Decimal as D
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment
from funding_arb.core.exceptions import GatewayError
from funding_arb.execution import market_snipe
from funding_arb.execution.market_snipe import MarketSnipeEngine, MarketSnipeUpdate
from funding_arb.server.app import create_app
from test_market_snipe import finish_task, setup


def parameters(target="2000", **more):
    return MarketSnipeUpdate(target_notional_usdt=D(target), **more)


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
async def test_editing_after_a_restart_settles_and_starts_nothing(tmp_path):
    engine, gw, t, risk = await rejected_task_after_restart(tmp_path)
    try:
        assert t.status == "reconciling"
        previous_orders = {key: o.payload() for key, o in t.orders.items()}
        request_count = len(gw.requests)
        finish = risk.finish
        risk.finish = AsyncMock(wraps=finish)
        result = await engine.update_parameters(t.task_id, parameters("4500"))
        assert result["target_notional_usdt"] == "4500" and result["status"] == "reconciling"
        risk.finish.assert_not_awaited()
        result = await engine.reconcile_task(t.task_id)
        assert result["status"] == "paused" and result["control"] == "pause"
        risk.finish.assert_awaited_once_with(t)
        assert len(gw.requests) == request_count and t.runner is None
        assert {key: o.payload() for key, o in t.orders.items()} == previous_orders
        saved = (await engine.store.load())["tasks"][0]
        assert saved["request"]["target_notional_usdt"] == "4500"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_restarted_rejected_only_task_keeps_block_when_account_check_fails(tmp_path):
    engine, _, t, risk = await rejected_task_after_restart(tmp_path)
    try:
        risk.finish = AsyncMock(side_effect=ValueError("账户仓位不一致"))
        with pytest.raises(ValueError, match="账户仓位不一致"):
            await engine.reconcile_task(t.task_id)
        await engine.update_parameters(t.task_id, parameters())
        assert t.status == "reconciling" and t.control == "pause" and t.runner is None
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_unknown_submission_is_never_cleared_and_counts_for_the_target(tmp_path, monkeypatch):
    monkeypatch.setattr("funding_arb.execution.market_snipe.EDIT_WAIT_SEC", .05)
    engine, _, t, risk = await rejected_task_after_restart(tmp_path)
    try:
        order = next(iter(t.orders.values()))
        order.rejected, order.unknown = False, True
        risk.finish = AsyncMock()
        monkeypatch.setattr("funding_arb.execution.market_snipe.verify_empty_entry", AsyncMock(return_value=None))
        result = await engine.reconcile_task(t.task_id)
        assert result["status"] == "reconciling" and result["has_unknown_orders"]
        with pytest.raises(ValueError, match="不能低于 500.00 USDT"):
            await engine.update_parameters(t.task_id, parameters("499"))
        await engine.update_parameters(t.task_id, parameters("500"))
        assert t.status == "reconciling" and order.unknown and not order.rejected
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
async def test_a_running_task_goes_on_with_the_new_target(tmp_path):
    engine, gw, t, risk = await setup(tmp_path)
    gw.hold_spot.clear()
    try:
        await engine.control(t.task_id, "start")
        async with asyncio.timeout(2):
            while not gw.requests:
                await asyncio.sleep(.005)
        runner = t.runner
        # 500 are on their way: wait for the answer, then say why it cannot be less.
        saving = asyncio.create_task(engine.update_parameters(t.task_id, parameters("499")))
        await asyncio.sleep(.05)
        assert not saving.done()
        shown = await engine.update_parameters(t.task_id, parameters("750"))
        assert shown["target_notional_usdt"] == "750" and shown["control"] == "run"
        gw.hold_spot.set()
        with pytest.raises(ValueError, match="累计目标不能低于"):
            await saving
        assert (await finish_task(engine, t))["status"] == "completed"
        assert t.runner is runner and not t.interruptions
        assert risk.budgets == [D("500"), D("250")]
        assert t.spot_notional == t.hedged_notional == D("750")
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_paused_task_keeps_its_fills_and_stays_paused(tmp_path):
    engine, gw, t, risk = await setup(tmp_path)
    gw.hold_spot.clear()
    try:
        await engine.control(t.task_id, "start")
        async with asyncio.timeout(2):
            while not gw.requests:
                await asyncio.sleep(.005)
        await engine.control(t.task_id, "pause")
        gw.hold_spot.set()
        await finish_task(engine, t)
        assert t.spot_notional == D("500")
        before, order_ids, sent = t.snapshot(), set(t.orders), len(gw.requests)
        with pytest.raises(ValueError, match="不能低于 500.00 USDT（已成交 500.00）$"):
            await engine.update_parameters(t.task_id, parameters("499.999999999999"))
        after = await engine.update_parameters(t.task_id, parameters("750"))
        for field in ("spot_notional_usdt", "spot_filled_base", "perp_filled_base", "attempts",
                      "successes", "fees_by_ccy", "status", "control"):
            assert after[field] == before[field]
        assert set(t.orders) == order_ids and len(gw.requests) == sent and t.status == "paused"
        await engine.control(t.task_id, "resume")
        assert (await finish_task(engine, t))["status"] == "completed"
        assert risk.budgets == [D("500"), D("250")]
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("status, control", [
    ("completed", "run"), ("stopped", "stop"), ("stopping", "stop")])
async def test_an_ended_task_keeps_its_parameters(tmp_path, status, control):
    engine, gw, t, _ = await setup(tmp_path)
    original = t.request
    try:
        t.status, t.control = status, control
        assert t.snapshot()["can_edit_parameters"] is False
        with pytest.raises(ValueError, match="已结束或正在停止"):
            await engine.update_parameters(t.task_id, parameters())
        assert t.request is original and not gw.requests
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_failed_hedge_cannot_be_bypassed_by_edit(tmp_path):
    engine, gw, t, _ = await setup(tmp_path)
    gw.fail_hedge = True
    try:
        await engine.control(t.task_id, "start")
        await finish_task(engine, t)
        assert t.hedge_failed and engine.reconcile_blocked
        before, sent = (t.status, t.control, t.error), len(gw.requests)
        await engine.update_parameters(t.task_id, parameters())
        assert t.hedge_failed and engine.reconcile_blocked and t.runner.done()
        assert (t.status, t.control, t.error) == before and len(gw.requests) == sent
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_failed_write_keeps_the_old_parameters(tmp_path, monkeypatch):
    engine, _, t, _ = await setup(tmp_path)
    original = t.request
    try:
        monkeypatch.setattr(engine.store, "set_request", AsyncMock(side_effect=OSError("disk full")))
        with pytest.raises(OSError, match="disk full"):
            await engine.update_parameters(t.task_id, parameters(min_net_apr_pct=D(20)))
        assert t.request == original
        stored = (await engine.store.load())["tasks"][0]
        assert stored["request"] == original.model_dump(mode="json")
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_only_the_parameters_are_written_over_a_newer_row(tmp_path):
    engine, _, t, _ = await setup(tmp_path)
    try:
        newer = {**t.payload(), "sequence": 7}
        await engine.store.put("tasks", t.task_id, newer)
        await engine.store.set_request(t.task_id, {**newer["request"], "target_notional_usdt": "9"})
        saved = (await engine.store.load())["tasks"][0]
        assert saved == {**newer, "request": {**newer["request"], "target_notional_usdt": "9"}}
        with pytest.raises(LookupError):
            await engine.store.set_request("msunknown1", newer["request"])
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_edit_api_auth_validation_not_found_and_whitelisted_fields(tmp_path):
    app = create_app(
        db_path=tmp_path / "api.sqlite", dashboard_token="test", server_env=Environment.LIVE,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
    )
    engine = app.state.runtimes[next(iter(app.state.runtimes))].market_snipe
    body = dict(target_notional_usdt="3000", min_acceptable_basis_bps="-25", min_net_apr_pct="20")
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
            assert created.json()["min_acceptable_basis_bps"] == "10"
            for override in [dict(target_notional_usdt="NaN"), dict(target_notional_usdt="0"),
                             dict(target_notional_usdt="Infinity"), dict(target_notional_usdt="100000001"),
                             dict(min_acceptable_basis_bps="-501"), dict(min_net_apr_pct="NaN"),
                             dict(ccy="BTC"), dict(task_id="msother123"),
                             dict(auto_fit_leverage=False)]:
                assert (await client.patch(path, json={**body, **override})).status_code == 422
            response = await client.patch(path, json=body)
            assert response.status_code == 200
            assert response.json()["target_notional_usdt"] == "3000"
            assert response.json()["ccy"] == "SOL" and response.json()["status"] == "draft"
            task = engine.tasks["mstestedit123"]
            assert task.runner is None and task.request.limit_follow
            assert (task.entry_slippage_bps, task.hedge_slippage_bps) == (50, 200)
            assert (task.request.min_acceptable_basis_bps, task.request.min_net_apr_pct) == (-25, 20)
            # A page opened before the release still sends the fields that are gone.
            old = dict(retry_interval_ms=5000, max_slippage_bps="20", limit_follow=False)
            assert (await client.patch(path, json={**body, **old})).status_code == 200
            assert task.request.limit_follow and task.request.retry_interval_ms == 1000
            created = await client.post("/api/v2/market-snipe/tasks", json=dict(
                ccy="ETH", target_notional_usdt="1000", max_unhedged_usdt=None, **old))
            assert created.status_code == 201 and created.json()["limit_follow"]
            assert (await client.post("/api/v2/market-snipe/tasks", json=dict(
                ccy="BTC", target_notional_usdt="1000", auto_fit_leverage=False))).status_code == 422
    finally:
        await engine.shutdown()


def test_the_page_offers_the_default_of_the_api():
    page = (Path(market_snipe.__file__).parents[1] / "server/static/index.html").read_text("utf-8")
    fields = re.findall(r'<input name="min_acceptable_basis_bps"[^>]*>', page)
    assert len(fields) == 2  # Create and edit.
    assert all(f'value="{market_snipe.DEFAULT_MIN_BASIS_BPS}"' in field for field in fields)
