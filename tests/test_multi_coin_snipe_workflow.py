"""Multi-currency candidate targets, threshold batches, recovery and request replay."""
import asyncio
import json
from decimal import Decimal

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, SnipeTaskState, VenueId
from funding_arb.execution.snipe_engine import BorrowSnipeEngine
from funding_arb.risk.global_risk import GlobalRiskConfig
from funding_arb.server.app import create_app
from funding_arb.storage.state_store import SqliteStateStore
from test_v2_snipe_engine_and_fsm import _FakeSnipeGateway, lambda_gw


async def scenario(tmp_path, *, live=True):
    store = SqliteStateStore(tmp_path / 'snipe.sqlite3')
    await store.initialize()
    gw = _FakeSnipeGateway()
    child_status, alerts = {}, []
    async def launch(rec, amount):
        gw.orders_opened.append(amount)
        cid = f'child-{len(gw.orders_opened)}'
        child_status[cid] = dict(exists=True, task_id=cid, is_active=False, is_terminal=True,
            state='completed', hedged_base_qty=amount / Decimal('100.05'),
            hedged_notional_usdt=amount, unhedged_base_qty=Decimal('0'),
            in_flight_hedge_base=Decimal('0'), has_unknown_orders=False,
            open_order_count=0, last_error='')
        return {'execution_task_id': cid, 'planned_notional_usdt': str(amount)}
    async def inspect(cid): return child_status[cid]
    async def alert(event, title, detail): alerts.append((event, title))
    engine = BorrowSnipeEngine(store=store, gateway_provider=lambda_gw(gw),
        risk_config=GlobalRiskConfig(auto_live_execution_enabled=live),
        execution_launcher=launch, execution_inspector=inspect, alert_callback=alert)
    await engine.initialize()
    return store, gw, engine, alerts


@pytest.mark.asyncio
async def test_threshold_batches_continue_to_exact_target_and_only_credit_hedged(tmp_path):
    store, gw, engine, alerts = await scenario(tmp_path)
    task = await engine.add_task(perp_symbol='SOL-USDT-SWAP', target_notional_usdt=Decimal('650'),
        single_exec_max_usdt=Decimal('500'), min_batch_usdt=Decimal('500'),
        wait_for_recovery=True, auto_execute_authorized=True)
    gw.max_loan = Decimal('3')
    row = await engine.step_task(task.task_id)
    assert row.state == SnipeTaskState.WAITING_BORROW and not gw.orders_opened
    gw.max_loan = Decimal('10')
    row = await engine.step_task(task.task_id)
    assert gw.orders_opened == [Decimal('500')] and row.completed_notional_usdt == 0
    row = await engine.step_task(task.task_id)
    assert row.completed_notional_usdt == 500 and row.remaining_notional_usdt == 150
    row = await engine.step_task(task.task_id)
    assert gw.orders_opened == [Decimal('500'), Decimal('150')]
    assert row.completed_notional_usdt == 500
    row = await engine.step_task(task.task_id)
    assert row.state == SnipeTaskState.ACTIVE and row.completed_notional_usdt == 650
    assert row.remaining_notional_usdt == 0 and ('milestone_100', 'SOL 建仓达成 100%') in alerts
    await engine.step_task(task.task_id)
    assert len(gw.orders_opened) == 2
    assert json.loads((await store.load_snipe_task(task.task_id)).metadata_json)['wait_for_recovery'] is True
    await store.close()


@pytest.mark.asyncio
async def test_two_coins_wait_and_launch_independently_without_manual_resume(tmp_path):
    store, gw, engine, _ = await scenario(tmp_path)
    first = await engine.add_task(perp_symbol='SOL-USDT-SWAP', wait_for_recovery=True,
        auto_execute_authorized=True, target_notional_usdt=Decimal('500'))
    second = await engine.add_task(perp_symbol='ETH-USDT-SWAP', wait_for_recovery=True,
        auto_execute_authorized=True, target_notional_usdt=Decimal('500'))
    gw.funding_rate = Decimal('0.0002')
    rows = await asyncio.gather(engine.step_task(first.task_id), engine.step_task(second.task_id))
    assert all(row.state == SnipeTaskState.WAITING_BORROW for row in rows)
    assert not gw.orders_opened
    gw.funding_rate = Decimal('-0.002')
    gw.max_loan = Decimal('10')
    engine._last_funding_cache.clear()
    rows = await asyncio.gather(engine.step_task(first.task_id), engine.step_task(second.task_id))
    assert all(row.state == SnipeTaskState.EXECUTING for row in rows)
    assert len(gw.orders_opened) == 2
    assert all(row.completed_notional_usdt == 0 for row in rows)
    await store.close()


@pytest.mark.asyncio
async def test_observation_and_manual_pause_never_bypass_execution_controls(tmp_path):
    store, gw, engine, _ = await scenario(tmp_path, live=False)
    task = await engine.add_task(perp_symbol='SOL-USDT-SWAP', wait_for_recovery=True,
        auto_execute_authorized=True)
    gw.max_loan = Decimal('10')
    row = await engine.step_task(task.task_id)
    assert 'DryRun' in row.last_failure_reason and not gw.orders_opened
    await engine.pause_task(task.task_id)
    engine.update_risk_config(GlobalRiskConfig(auto_live_execution_enabled=True))
    row = await engine.step_task(task.task_id)
    assert row.state == SnipeTaskState.PAUSED and not gw.orders_opened
    with pytest.raises(ValueError, match='已存在'):
        await engine.add_task(perp_symbol='SOL-USDT-SWAP')
    await store.close()


@pytest.mark.asyncio
async def test_bulk_api_replay_deduplicates_and_reports_per_coin_errors(tmp_path):
    app = create_app(db_path=tmp_path / 'api.sqlite3', server_env=Environment.LIVE,
        dashboard_token='mock-token', credentials_provider=lambda: ExchangeCredentials('mock', 'mock', 'mock', simulated=False))
    rt = app.state.runtimes[VenueId.OKX]
    await rt.store.initialize()
    await rt.snipe_engine.initialize()
    body = {'batch_id': 'test-round-123', 'items': [
        {'perp_symbol': symbol, 'target_notional_usdt': '1000', 'single_exec_max_usdt': '500',
         'min_batch_usdt': '250', 'wait_for_recovery': True, 'auto_execute_authorized': True}
        for symbol in ['SOL-USDT-SWAP', 'ETH-USDT-SWAP']]}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
        headers={'X-Dashboard-Token': 'mock-token'}) as client:
        first = await client.post('/api/v2/snipe/tasks/batch', json=body)
        assert first.status_code == 200, first.text
        assert len(first.json()['created']) == 2 and not first.json()['errors']
        assert first.json()['global_execution_enabled'] is False
        assert first.json()['created'][0]['min_batch_usdt'] == '250'
        again = await client.post('/api/v2/snipe/tasks/batch', json=body)
        assert [r['task_id'] for r in again.json()['created']] == [r['task_id'] for r in first.json()['created']]
        assert len(await rt.snipe_engine.list_tasks()) == 2
        body['batch_id'] = 'another-round-123'
        result = await client.post('/api/v2/snipe/tasks/batch', json=body)
        assert len(result.json()['errors']) == 2 and not result.json()['created']
        body['items'][0]['min_batch_usdt'] = '600'
        assert (await client.post('/api/v2/snipe/tasks/batch', json=body)).status_code == 422
        bad = await client.get('/api/v2/scan?target_notional_usdt=NaN')
        assert bad.status_code == 400
    await rt.store.close()


@pytest.mark.asyncio
async def test_parallel_coin_reservations_cannot_exceed_global_task_slots():
    from funding_arb.risk.global_risk import CapitalReservationManager
    mgr = CapitalReservationManager()
    cfg = GlobalRiskConfig(max_active_open_tasks=3)
    results = await asyncio.gather(*[
        mgr.try_reserve(task_id=f'coin-{i}', ccy=f'COIN{i}', requested_usdt=Decimal('100'),
            account_equity_usd=Decimal('10000'), existing_coin_notional_usdt=Decimal('0'),
            existing_total_notional_usdt=Decimal('0'), risk_cfg=cfg, active_open_count=0)
        for i in range(8)])
    assert sum(granted for granted, _, _ in results) == 3
    assert (await mgr.snapshot())['total_reserved_usdt'] == '300'


@pytest.mark.asyncio
async def test_revoking_authorization_keeps_current_hedge_then_stops_next_batch(tmp_path):
    store, gw, engine, _ = await scenario(tmp_path)
    task = await engine.add_task(perp_symbol='SOL-USDT-SWAP', target_notional_usdt=Decimal('1000'),
        auto_execute_authorized=True, wait_for_recovery=True)
    gw.max_loan = Decimal('10')
    row = await engine.step_task(task.task_id)
    assert row.state == SnipeTaskState.EXECUTING
    row = await engine.set_task_authorization(task.task_id, False)
    assert row.active_execution_task_id is not None
    row = await engine.step_task(task.task_id)
    assert row.completed_notional_usdt == 500
    row = await engine.step_task(task.task_id)
    assert row.state == SnipeTaskState.WAITING_BORROW and 'DryRun' in row.last_failure_reason
    assert len(gw.orders_opened) == 1
    await store.close()
