"""Quantity-tier admission is distinct from cash; automatic fitting is verified."""

from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from test_risk_v2 import frame

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import ArbDirection
from funding_arb.core.exceptions import LeverageSetupError
from funding_arb.core.types import now_ms
from funding_arb.execution.market_snipe import MarketTask, MarketSnipeRequest
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.http_client import OkxHttpClient
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.global_risk import CapitalReservationManager, GlobalRiskConfig
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.market_snipe import MarketSnipeRisk
from funding_arb.risk.v2 import Coin, Evaluator, RiskPolicy, Tier


def bera_frame(leverage='5'):
    c=Coin('BERA',D('-37360.356969836816'),D('37360.356969836816'),D('37311.8'),D('.066'),D('.066'),
        ((D('Infinity'),D('.9')),),
        (Tier(D(61600),D('.13'),D('.2'),D(5)),Tier(D(92600),D('.18'),D('.25'),D(4)),Tier(D(105000),D('.2'),D('.27'),D('3.7')),Tier(D(142200),D('.26'),D('.3333333333333333333333333333'),D(3)),Tier(D(10000000),D('.4'),D('.5'),D(2))),
        (Tier(D(1000000),D('.0125'),D('.05'),D(20)),),D(3),D(leverage),D('.001'),
        borrow_apr=D(56),funding_apr=D(-180),market_borrow_lever=D(10))
    return replace(frame(),equity=D(30000),available=D(18000),imr=D(12000),mmr=D(1950),mm=D(15),
        coins=(c,),borrow_cap=D(1000000),book_cap=D(1000000),exchange_cap=D(1000000),free_cash=D(18000),
        order_size_cap_usd=D(100000),swap_max_size_usd=D(1000000),step_usd=D('.0066'),minimum_usd=D('.1'))


def policy():return RiskPolicy(concentration_pct=100,stress_hard_gate=False,extreme_stress_floor=D('1.75'))


def test_bera_high_cash_still_hits_borrow_tier_and_gets_correct_downward_remedy():
    f=bera_frame();ev=Evaluator(f,'BERA',ArbDirection.NEGATIVE,policy())
    r=ev.report(D(4000),now_ms(),symbol_reserved_usd=D(0),paired_hedge_buffer=True)
    assert r['bottleneck']=='exchange' and r['max_open']<2000 and f.available>10000
    d=r['exchange_tier_limits'][0]
    assert d['leg']=='borrow' and d['current_leverage']==5 and d['max_qty_base']==61600
    assert d['recommended_leverage']==3 and 328<d['additional_existing_initial_usd']<330
    assert '借币杠杆阶梯受限' in r['actionable_remediation'][0]
    assert '降至 3x' in r['actionable_remediation'][0]
    assert all('上调' not in h for h in r['actionable_remediation'])
    assert ev.target.spot_lever==5


def test_four_times_is_insufficient_and_above_last_tier_cannot_be_fixed_by_leverage():
    f=bera_frame('4');ev=Evaluator(f,'BERA',ArbDirection.NEGATIVE,policy())
    d=ev.leverage_tier_diagnostics(D(4000))[0]
    assert 3600<d['remaining_usd']<3700 and d['recommended_leverage']==3
    d=ev.leverage_tier_diagnostics(D(1000000))[0]
    assert d['recommended_leverage'] is None and '最高仓位档位' in d['message']


@pytest.mark.asyncio
async def test_paused_admission_reason_names_the_coin_and_tier_without_claiming(tmp_path):
    ledger=RiskLedger(tmp_path/'admission.sqlite');ledger.save(policy())
    gw=SimpleNamespace(list_usdt_margin_markets=AsyncMock(return_value={'BERA-USDT'}))
    with pytest.raises(AdmissionDenied,match='BERA 借币杠杆阶梯受限'):
        await assess(gw,ledger,Simulation(symbol='BERA',direction=ArbDirection.NEGATIVE,amount_usdt=D(4000)),D(150),
            owner='bera-task',frame_snapshot=(bera_frame(),D(1)),market_snipe=True,slice_base=D(4100)/D('.066'))
    assert ledger.other_reserved_usd()==0


def fitting(tmp_path, *, enabled=True, low_margin=False):
    ledger=RiskLedger(tmp_path/'fitting.sqlite');ledger.save(policy())
    cfg=GlobalRiskConfig()
    risk=MarketSnipeRisk(gate=SimpleNamespace(v2_risk_ledger=ledger),reservations=CapitalReservationManager(),risk_config_provider=lambda:cfg)
    t=MarketTask(MarketSnipeRequest(ccy='BERA',target_notional_usdt=D(4000),max_slippage_bps=D(150),auto_fit_leverage=enabled))
    t.control='run';t.gw=SimpleNamespace(list_usdt_margin_markets=AsyncMock(return_value={'BERA-USDT'}),reduce_cross_leverage=AsyncMock(return_value=D(3)))
    f=bera_frame()
    if low_margin:f=replace(f,available=D(100),imr=D(19940))
    c=f.coins[0];changed=replace(c,spot_lever=D(3))
    delta=changed.margins(c.debt,c.perp,c.px,c.mark)[1]-c.margins(c.debt,c.perp,c.px,c.mark)[1]
    after=replace(f,coins=(changed,),imr=f.imr+delta,available=f.available-delta)
    risk._frame=AsyncMock(side_effect=[(f,D(1),D(0)),(after,D(1),D(0))])
    return risk,t,cfg


@pytest.mark.asyncio
async def test_fit_verifies_target_and_rereads_actual_account_before_any_approval(tmp_path):
    risk,t,cfg=fitting(tmp_path)
    state=risk.ledger.snapshot();stamp=now_ms()
    risk.ledger.claim('bard-task',D(4000),state['revision'],stamp,stamp,symbol='BARD',expected_other_reserved=D(0))
    await risk.prepare(t)
    t.gw.reduce_cross_leverage.assert_awaited_once_with(base_ccy='BERA',perp_symbol='BERA-USDT-SWAP',leg='borrow',leverage=D(3),expected_current=D(5))
    assert risk._frame.await_count==2
    assert t.task_id not in risk._approvals
    assert risk.ledger.other_reserved_usd()==4000
    assert t.rates['leverage_adjustment']['changes'] == [
        {
            'symbol': 'BERA',
            'leg': 'borrow',
            'direction': 'down',
            'previous': '5',
            'confirmed': '3',
            'imr_delta_usd': '328.77',
        }
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize('why',['disabled','low_margin','paused','global_pause','unknown'])
async def test_fit_never_writes_when_not_authorized_or_risk_invalid(tmp_path,why):
    risk,t,cfg=fitting(tmp_path,enabled=why!='disabled',low_margin=why=='low_margin')
    if why=='paused':t.control='pause'
    if why=='global_pause':cfg.pause_new_tasks=True
    if why=='unknown':risk.blocked_provider=lambda tid:True
    if why=='disabled':await risk.prepare(t)
    else:
        with pytest.raises(AdmissionDenied):await risk.prepare(t)
    t.gw.reduce_cross_leverage.assert_not_awaited()
    assert not risk._approvals


@pytest.mark.asyncio
async def test_unconfirmed_setting_never_authorizes_orders(tmp_path):
    risk,t,_=fitting(tmp_path)
    t.gw.reduce_cross_leverage.side_effect=LeverageSetupError('设置未确认')
    with pytest.raises(LeverageSetupError):await risk.prepare(t)
    assert not risk._approvals and risk.ledger.other_reserved_usd()==0


@pytest.mark.asyncio
@pytest.mark.parametrize('current,target,verify,success,posts',[
    ('5','3','3',True,1),('5','3','5',False,1),('4','3','3',False,0),('5','6','6',False,0),('3','3','3',True,0),
])
async def test_gateway_changes_only_borrow_leg_and_verifies_readback(current,target,verify,success,posts):
    requests=[];gets=[]
    def handler(req):
        requests.append(req)
        if req.method=='GET':
            gets.append(req)
            assert req.url.params['ccy']=='BERA' and 'instId' not in req.url.params
            return httpx.Response(200,json={'code':'0','data':[{'lever':current if len(gets)==1 else verify}]})
        assert req.url.path=='/api/v5/account/set-leverage'
        return httpx.Response(200,json={'code':'0','data':[{'lever':target}]})
    gw=object.__new__(OkxExchangeGateway)
    gw.http=OkxHttpClient(ExchangeCredentials('test','secret','pass',simulated=False),transport=httpx.MockTransport(handler),timestamp_provider=lambda:'2026-12-13T00:00:00.000Z')
    try:
        call=gw.reduce_cross_leverage(base_ccy='BERA',perp_symbol='BERA-USDT-SWAP',leg='borrow',leverage=D(target),expected_current=D(5))
        if success:assert await call==D(target)
        else:
            with pytest.raises(LeverageSetupError):await call
        assert sum(r.method=='POST' for r in requests)==posts
        assert not any('/trade/' in r.url.path for r in requests)
    finally:await gw.http.close()
