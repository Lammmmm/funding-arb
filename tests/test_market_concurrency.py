"""Parallel loop execution and strict, non-trading recovery of empty intents."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe import FakeGateway, FakeRisk
from test_risk_v2 import coin, frame

from funding_arb.core.enums import InstrumentType, OrderSide, OrderType, VenueId
from funding_arb.core.exceptions import GatewayError, OrderNotFoundError, StaleMarketDataError
from funding_arb.core.types import AccountHealth, OrderRequest, SpotBalanceSnapshot, now_ms
from funding_arb.execution.market_snipe import MarketOrder, MarketSnipeEngine, MarketSnipeRequest
from funding_arb.gateways.okx.order_evidence import verify_empty_entry
from funding_arb.risk.global_risk import CapitalReservationManager, GlobalCapitalRiskGate, GlobalRiskConfig
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.market_snipe import MarketSnipeRisk
from funding_arb.risk.v2 import RiskPolicy
from funding_arb.storage.market_snipe import MarketSnipeStore


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(.01)


def flat_gateway():
    gw = FakeGateway()
    gw.get_order = AsyncMock(side_effect=OrderNotFoundError('missing', code='51603'))
    gw.http = SimpleNamespace(get=AsyncMock(return_value=[]))
    health = AccountHealth(VenueId.OKX, D(10000), D(9000), D(100), D(100))
    gw.get_account_health_and_balances = AsyncMock(return_value=(health, {}))
    gw.get_net_position_base = AsyncMock(return_value=D(0))
    return gw


@pytest.mark.asyncio
async def test_three_loops_run_together_fourth_waits_and_slot_is_reused(tmp_path):
    gw = FakeGateway()
    coins = ('SOL', 'ETH', 'BTC', 'DOGE')
    gw.list_usdt_margin_markets = AsyncMock(return_value={c+'-USDT' for c in coins})
    original_meta = gw.get_instrument_meta

    async def metadata(symbol, kind):
        return replace(await original_meta(symbol, kind), base_ccy=symbol.split('-')[0])
    gw.get_instrument_meta = metadata
    miss = GatewayError("platform's loan quota is insufficient", code='51008')
    gw.fail_spot_at = {i: miss for i in range(1, 1000)}
    cfg = GlobalRiskConfig(max_active_open_tasks=3)
    risk = FakeRisk()
    risk._cfg = lambda: cfg
    engine = MarketSnipeEngine(store=MarketSnipeStore(tmp_path/'loops.sqlite'),
        gateway_provider=AsyncMock(return_value=gw), risk=risk)
    await engine.initialize()
    try:
        tasks = []
        for c in coins:
            snapshot = await engine.create(MarketSnipeRequest(ccy=c, target_notional_usdt=D(500), retry_interval_ms=100))
            tasks.append(engine.tasks[snapshot['task_id']])
        await asyncio.gather(*(engine.control(t.task_id, 'start') for t in tasks[:3]))
        await until(lambda: all(t.status == 'waiting_inventory' for t in tasks[:3]))
        assert len([t for t in tasks if t.runner and not t.runner.done()]) == 3
        assert {r.symbol for r in gw.requests} == {c+'-USDT' for c in coins[:3]}
        with pytest.raises(ValueError, match='最多同时运行 3'):
            await engine.control(tasks[3].task_id, 'start')
        assert tasks[3].status == 'draft' and tasks[3].control == 'pause'
        await engine.control(tasks[0].task_id, 'pause')
        await tasks[0].runner
        await engine.control(tasks[3].task_id, 'start')
        await until(lambda: tasks[3].status == 'waiting_inventory')
        assert len([t for t in tasks if t.runner and not t.runner.done()]) == 3
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_three_risk_owners_share_budget_and_do_not_share_symbol_caps(tmp_path):
    ledger = RiskLedger(tmp_path/'risk.sqlite')
    ledger.save(RiskPolicy(concentration_pct=100))
    cfg = GlobalRiskConfig()
    reservations = CapitalReservationManager()
    gate = GlobalCapitalRiskGate(reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger)
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)
    gw = FakeGateway()
    gw.list_usdt_margin_markets = AsyncMock(return_value={'SOL-USDT','ETH-USDT','BTC-USDT'})
    engine = MarketSnipeEngine(store=MarketSnipeStore(tmp_path/'tasks.sqlite'), gateway_provider=AsyncMock(return_value=gw), risk=risk)
    await engine.initialize()
    tasks=[]
    try:
        for c in ('SOL','ETH','BTC'):
            snap=await engine.create(MarketSnipeRequest(ccy=c,target_notional_usdt=D(1800)))
            t=engine.tasks[snap['task_id']];t.gw=gw;tasks.append(t)
        f=replace(frame(),equity=D(100000),available=D(95000),imr=D(5000),mmr=D(1000),mm=D(100),
            coins=tuple(replace(coin(c,'0'),funding_apr=D(-300),borrow_apr=D(5)) for c in ('SOL','ETH','BTC')),
            borrow_cap=D(1000000),book_cap=D(1000),exchange_cap=D(1000),free_cash=D(95000),
            minimum_usd=D(3),step_usd=D(3),swap_max_size_usd=D(1000000),order_size_cap_usd=D(1000))
        for t in tasks:risk._frames[t.task_id]=(f,D(1),D(0))
        await asyncio.gather(*(risk.usual_borrow.ready(gw,t.ccy) for t in tasks),
                             *(risk.past_market.ready(gw,t.perp_symbol) for t in tasks))
        await asyncio.gather(*(risk.authorize(t,D(500),D(520),D(100),D(100)) for t in tasks))
        # Per-batch dynamic in-flight reservation: only active 500U batches are reserved (3 * 500 = 1500),
        # not the full 1800U targets.
        assert ledger.other_reserved_usd() == 1500
        assert await reservations.total_reserved_usdt() == 1500
        assert len(ledger.snapshot()['reservations']) == 3
        for t in tasks:
            assert await reservations.reserved_for_task(t.task_id) == 500
        cfg.pause_new_tasks=True
        for t in tasks:
            with pytest.raises(AdmissionDenied,match='暂停'):
                await risk.authorize(t,D(500),D(520),D(100),D(100))
    finally:
        ledger.unlock_executor()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_startup_sampling_fences_entries_but_allows_pending_hedge_to_settle(tmp_path):
    ledger=RiskLedger(tmp_path/'sampling.sqlite')
    risk=MarketSnipeRisk(gate=SimpleNamespace(v2_risk_ledger=ledger),reservations=None,risk_config_provider=lambda:None)
    entry=SimpleNamespace(task_id='first',control='run',hedge_failed=False)
    other=SimpleNamespace(task_id='second',control='run',hedge_failed=False,pending=[object()],acc=SimpleNamespace(in_flight_hedge_qty_base=D(1)))
    risk._tasks={'first':entry,'second':other}
    collected=asyncio.Event()

    async def collect(t):
        assert not other.pending and not other.acc.in_flight_hedge_qty_base
        collected.set()
        return frame(),D(1),D(0)
    risk._collect_frame=collect
    job=asyncio.create_task(risk._frame(entry))
    await until(lambda:risk._sampling_owner=='first')
    waiter=asyncio.create_task(risk.wait_entry(other))
    with pytest.raises(StaleMarketDataError,match='启动采样'):
        risk.validate_entry(other,None,None)
    assert not collected.is_set() and not waiter.done()
    other.pending.clear();other.acc.in_flight_hedge_qty_base=D(0)
    await asyncio.gather(job,waiter)
    assert collected.is_set() and risk._sampling_owner is None


@pytest.mark.asyncio
async def test_complete_empty_evidence_uses_both_spot_and_margin_and_double_checks():
    gw=flat_gateway()
    evidence=await verify_empty_entry(gw,'SOL-USDT','old-client',now_ms()-120000)
    assert evidence['kind']=='verified_empty_entry'
    assert len(evidence['empty_queries'])==6
    assert gw.get_order.await_count==2
    assert gw.get_account_health_and_balances.await_count==2
    assert gw.http.get.await_count==6
    assert {c.kwargs['params']['instType'] for c in gw.http.get.call_args_list} == {'SPOT','MARGIN'}
    assert not gw.requests


@pytest.mark.asyncio
@pytest.mark.parametrize('failure',['recent','old','order_found','fill','open','history','balance','debt','perp','late_balance','api_error'])
async def test_missing_order_alone_never_clears_uncertain_execution(failure):
    gw=flat_gateway();stamp=now_ms()-120000
    if failure=='recent':stamp=now_ms()-1000
    if failure=='old':stamp=now_ms()-3*86400000
    if failure=='order_found':gw.get_order.side_effect=None;gw.get_order.return_value=object()
    if failure in {'fill','open','history'}:
        endpoint={'fill':'fills-history','open':'orders-pending','history':'orders-history'}[failure]
        async def get(path,**kwargs):return [{'any':'event'}] if path.endswith(endpoint) and kwargs['params']['instType']=='SPOT' else []
        gw.http.get.side_effect=get
    if failure in {'balance','debt','late_balance'}:
        health=AccountHealth(VenueId.OKX,D(10000),D(9000),D(100),D(100))
        row=SpotBalanceSnapshot(VenueId.OKX,'SOL',D(0) if failure=='debt' else D(1),D(0),D(1) if failure=='debt' else D(0))
        value=(health,{'SOL':row})
        if failure=='late_balance':gw.get_account_health_and_balances.side_effect=[(health,{}),value]
        else:gw.get_account_health_and_balances.return_value=value
    if failure=='perp':gw.get_net_position_base.return_value=D(1)
    if failure=='api_error':gw.http.get.side_effect=GatewayError('unavailable')
    if failure=='api_error':
        with pytest.raises(GatewayError):await verify_empty_entry(gw,'SOL-USDT','old-client',stamp)
    else:assert await verify_empty_entry(gw,'SOL-USDT','old-client',stamp) is None
    assert not gw.requests


async def idle_unknown_task(tmp_path):
    gw=flat_gateway();risk=FakeRisk();risk.finish=AsyncMock()
    engine=MarketSnipeEngine(store=MarketSnipeStore(tmp_path/'recover.sqlite'),gateway_provider=AsyncMock(return_value=gw),risk=risk)
    await engine.initialize()
    snap=await engine.create(MarketSnipeRequest(ccy='SOL',target_notional_usdt=D(2000)))
    t=engine.tasks[snap['task_id']];t.status='reconciling';t.baseline_spot=t.baseline_perp=D(0)
    req=OrderRequest('old-client',VenueId.OKX,'SOL-USDT',InstrumentType.MARGIN,OrderSide.SELL,OrderType.MARKET,D(5))
    o=MarketOrder(t.task_id,req,D(500),sent_ts_ms=now_ms()-120000)
    t.orders[req.client_order_id]=o
    await engine.store.put('tasks',t.task_id,t.payload())
    await engine.store.put('orders',t.task_id,o.payload(),req.client_order_id)
    return engine,gw,risk,t,o


@pytest.mark.asyncio
async def test_readonly_reconcile_releases_only_proven_empty_intent_and_keeps_pause(tmp_path):
    engine,gw,risk,t,o=await idle_unknown_task(tmp_path)
    try:
        result=await engine.control(t.task_id,'reconcile')
        assert result['status']=='paused' and result['control']=='pause'
        assert not o.pending and o.rejected and o.reconciliation['kind']=='verified_empty_entry'
        assert t.spot_notional==0 and t.sequence==0 and not gw.requests
        assert not engine.reconcile_blocked
        risk.finish.assert_awaited_once()
        saved=await engine.store.load()
        assert saved['orders'][0]['reconciliation']['kind']=='verified_empty_entry'
    finally:await engine.shutdown()


@pytest.mark.asyncio
async def test_failed_proof_write_keeps_unknown_and_reservation(tmp_path):
    engine,gw,risk,t,o=await idle_unknown_task(tmp_path)
    original=engine.store.put
    async def fail(table,*args,**kwargs):
        if table=='orders':raise OSError('disk full')
        return await original(table,*args,**kwargs)
    engine.store.put=fail
    try:
        with pytest.raises(OSError):await engine.reconcile_task(t.task_id)
        assert o.pending and not o.rejected and not o.reconciliation
        risk.finish.assert_not_awaited()
        assert engine.reconcile_blocked and not gw.requests
    finally:engine.store.put=original;await engine.shutdown()


@pytest.mark.asyncio
async def test_failed_release_recovers_durable_evidence_without_resubmission(tmp_path):
    engine,gw,risk,t,o=await idle_unknown_task(tmp_path)
    risk.finish.side_effect=[ValueError('release temporarily failed'),None]
    try:
        with pytest.raises(ValueError):await engine.reconcile_task(t.task_id)
        assert t.status=='reconciling' and o.reconciliation and not o.pending
        result=await engine.reconcile_task(t.task_id)
        assert result['status']=='paused' and risk.finish.await_count==2 and not gw.requests
    finally:await engine.shutdown()


@pytest.mark.asyncio
async def test_three_symbols_fill_and_hedge_independently_on_shared_gateway(tmp_path):
    gw=FakeGateway()
    symbols=('SOL','ETH','BTC')
    gw.list_usdt_margin_markets=AsyncMock(return_value={c+'-USDT' for c in symbols})
    meta=gw.get_instrument_meta
    async def metadata(symbol,kind):
        return replace(await meta(symbol,kind),base_ccy=symbol.split('-')[0])
    gw.get_instrument_meta=metadata
    async def position(symbol,kind):
        return sum((state.filled_qty_base * (1 if state.side==OrderSide.BUY else -1)
                    for state in gw.states.values() if state.symbol==symbol),D(0))
    gw.get_net_position_base=position
    gw.hold_spot.clear()
    engine=MarketSnipeEngine(store=MarketSnipeStore(tmp_path/'shared.sqlite'),
        gateway_provider=AsyncMock(return_value=gw),risk=FakeRisk())
    await engine.initialize()
    tasks=[]
    try:
        for c in symbols:
            snap=await engine.create(MarketSnipeRequest(ccy=c,target_notional_usdt=D(3500)))
            tasks.append(engine.tasks[snap['task_id']])
        await asyncio.gather(*(engine.control(t.task_id,'start') for t in tasks))
        await until(lambda:len(gw.requests)==3)
        assert all(r.side==OrderSide.SELL for r in gw.requests)
        gw.hold_spot.set()
        await asyncio.wait_for(asyncio.gather(*(t.runner for t in tasks)),10)
        for t in tasks:
            assert t.status=='completed',t.snapshot()
            assert t.spot_notional==t.hedged_notional==3500
            assert t.acc.confirmed_net_exposure_base==0
            assert t.acc.in_flight_hedge_qty_base==0
            assert await position(t.spot_symbol,InstrumentType.MARGIN)==-35
            assert await position(t.perp_symbol,InstrumentType.PERP)==35
        assert len({r.client_order_id for r in gw.requests})==len(gw.requests)
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('payload',[{'code':'0'},{'code':'0','data':None},{'code':'0','data':[]}])
async def test_reconciliation_requires_explicit_empty_data_list(payload):
    import httpx
    from funding_arb.config.loader import ExchangeCredentials
    from funding_arb.gateways.okx.http_client import OkxHttpClient
    client=OkxHttpClient(ExchangeCredentials('test','secret','pass',simulated=False),
        transport=httpx.MockTransport(lambda req:httpx.Response(200,json=payload)),
        timestamp_provider=lambda:'2026-12-12T10:00:00.000Z')
    try:
        if payload.get('data')==[]:
            assert await client.get('/api/v5/trade/fills-history',auth=True,require_data_list=True)==[]
        else:
            with pytest.raises(GatewayError,match='explicit data list'):
                await client.get('/api/v5/trade/fills-history',auth=True,require_data_list=True)
    finally:await client.close()


@pytest.mark.asyncio
async def test_empty_restarted_task_does_not_starve_later_unknown_recovery(tmp_path):
    engine,gw,risk,t,o=await idle_unknown_task(tmp_path)
    try:
        snap=await engine.create(MarketSnipeRequest(ccy='ETH',target_notional_usdt=D(3000)))
        empty=engine.tasks[snap['task_id']]
        empty.status='reconciling';empty.baseline_spot=empty.baseline_perp=D(0)
        engine.tasks={empty.task_id:empty,t.task_id:t}
        await engine.reconcile_inactive()
        assert t.status=='paused' and not o.pending
        assert risk.finish.await_count==1 and not gw.requests
    finally:await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("conflict", ["", "debt", "perp", "swap_fill", "missing_interest", "other_currency"])
async def test_unknown_add_requires_unchanged_prior_hedge_and_official_interest(tmp_path, conflict):
    engine, gw, risk, t, order = await idle_unknown_task(tmp_path)
    try:
        t.baseline_spot, t.baseline_perp = D("-100"), D("100")
        t.baseline_ts_ms = order.sent_ts_ms - 3600000
        debt = D("101") if conflict == "debt" else D("100.1")
        balance = SpotBalanceSnapshot(VenueId.OKX, "SOL", -debt, -debt, debt)
        health = AccountHealth(VenueId.OKX, D(10000), D(9000), D(100), D(100))
        gw.get_account_health_and_balances.return_value = health, {"SOL": balance}
        gw.get_net_position_base.return_value = D("99" if conflict == "perp" else "100")
        bill = dict(ccy="ETH" if conflict == "other_currency" else "SOL", type="2",
                    mgnMode="cross", ts=str(order.sent_ts_ms + 1), interest="0.1")
        gw.get_interest_accrued = AsyncMock(return_value=[] if conflict == "missing_interest" else [bill])
        if conflict == "swap_fill":
            async def get(path, **kwargs):
                return [{}] if path.endswith("fills-history") and kwargs["params"]["instType"] == "SWAP" else []
            gw.http.get.side_effect = get
        result = await engine.reconcile_task(t.task_id)
        assert not gw.requests and t.control == "pause"
        if conflict:
            assert result["status"] == "reconciling" and order.pending
            risk.finish.assert_not_awaited()
        else:
            assert result["status"] == "paused" and order.rejected
            assert not order.reconciliation["flat_before_and_after"]
            assert len(order.reconciliation["empty_queries"]) == 9
            risk.finish.assert_awaited_once_with(t)
    finally:
        await engine.shutdown()
