import asyncio, json, os, sys, tempfile, time, statistics, gc
from pathlib import Path
from decimal import Decimal as D
sys.path.insert(0, os.environ['SNIPE_TESTS_DIR'])
from test_market_snipe_latency import real_pipeline, add_rejected_history
from funding_arb.execution.market_snipe import MarketTask, MarketSnipeRequest
from funding_arb.core.enums import OrderSide, OrderStatus
from funding_arb.core.exceptions import GatewayError

def p50(xs): return round(statistics.median(xs),3) if xs else None
def p95(xs): return round(sorted(xs)[min(len(xs)-1,int(len(xs)*.95))],3) if xs else None

async def once(size, target, misses=0, interval=1000):
 with tempfile.TemporaryDirectory(prefix='snipe-offline-') as folder:
  os.environ['FUNDING_ARB_OKX_RISK_DB']=folder+'/risk.sqlite'
  engine, gw, task, calls=await real_pipeline(Path(folder),None,target)
  task.request=task.request.model_copy(update={'retry_interval_ms':interval})
  old=MarketTask(MarketSnipeRequest(ccy='ETH',target_notional_usdt=D(500)))
  old.status='stopped'
  add_rejected_history(old,size//2);add_rejected_history(task,size-size//2)
  engine.tasks[old.task_id]=old
  gw.fail_spot_at={n:GatewayError("platform's loan quota is insufficient",code='51008') for n in range(1,misses+1)}
  wire=[];confirmed={};auth=[];first_reads=None;first_wire=None;hedge_ready=[];hedge_dispatch=[]
  original_place=gw.place_order;original_auth=engine.risk.authorize;original_account=engine._account_order
  def account(t,o,state):
   if state.status==OrderStatus.FILLED and o.request.side==OrderSide.SELL and o.request.client_order_id not in confirmed:
    confirmed[o.request.client_order_id]=time.monotonic_ns()
   return original_account(t,o,state)
  engine._account_order=account
  orig_fill=gw._fill
  async def fill(req,state,qty,terminal):
   if req.side==OrderSide.SELL: hedge_ready.append(time.monotonic_ns())
   return await orig_fill(req,state,qty,terminal)
  gw._fill=fill
  async def place(req,**kwargs):
   nonlocal first_reads,first_wire
   stamp=time.monotonic_ns()
   if req.side==OrderSide.SELL:
    wire.append((req.client_order_id,stamp))
    if first_reads is None:first_reads=len(calls);first_wire=stamp
   elif hedge_ready:hedge_dispatch.append((stamp-hedge_ready.pop(0))/1e6)
   try:
    result=await original_place(req,**kwargs)
   except GatewayError:
    await asyncio.sleep(.026)
    raise
   # Controlled exchange latency: WS terminal at 150ms, HTTP ACK at 250ms.
   await asyncio.sleep(.25)
   return result
  gw.place_order=place
  # Schedule fills 150ms from acceptance, independent of the HTTP ACK.
  orig_fill2=gw._fill
  async def delayed_fill(req,state,qty,terminal):
   await asyncio.sleep(.15)
   return await orig_fill2(req,state,qty,terminal)
  gw._fill=delayed_fill
  async def authorize(*args,**kwargs):
   start=time.monotonic_ns()
   try:return await original_auth(*args,**kwargs)
   finally:auth.append((time.monotonic_ns()-start)/1e6)
  engine.risk.authorize=authorize
  try:
   await engine.control(task.task_id,'start')
   await asyncio.wait_for(task.runner,30+misses*interval/1000)
   assert task.status=='completed',task.snapshot()
   entries=[(cid,stamp) for cid,stamp in wire if cid in confirmed]
   gaps=[(stamp-confirmed[prev])/1e6 for (prev,_),(cid,stamp) in zip(entries,entries[1:])]
   probes=[(b[1]-a[1])/1e6 for a,b in zip(wire,wire[1:])][:misses]
   total=(confirmed[entries[2][0]]-entries[0][1])/1e6 if len(entries)>=3 else None
   result={'history':size,'target':target,'misses':misses,'status':task.status,
    'probe_p50_ms':p50(probes),'probe_p95_ms':p95(probes),
    'attempts_per_minute':round(60000/statistics.mean(probes),3) if probes else None,
    'gaps_ms':[round(g,3) for g in gaps], 'gap_p50_ms':p50(gaps),'gap_p95_ms':p95(gaps),
    'three_fills_ms':round(total,3) if total else None,'risk_p50_ms':p50(auth),'risk_p95_ms':p95(auth),'risk_samples_ms':auth,
    'hedge_dispatch_p50_ms':p50(hedge_dispatch),'hedge_samples_ms':hedge_dispatch,'probe_samples_ms':probes,'extra_fixture_reads_after_first_send':len(calls)-first_reads,
    'spot_budgets':[str(r.market_quote_notional_usdt) for r in gw.requests if r.side==OrderSide.SELL],
    'native_fills':len((await engine.store.load())['fills'])}
   print(json.dumps(result),flush=True)
  finally: await engine.shutdown()
 gc.collect()

async def main():
 for size in (0,150000):
  for _ in range(3): await once(size,'7500')
 await once(0,'500',misses=8)
 await once(150000,'500',misses=8)

asyncio.run(main())
