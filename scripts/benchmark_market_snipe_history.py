import gc, json, time
from decimal import Decimal as D
from dataclasses import replace
from funding_arb.execution.market_snipe import MarketTask, MarketOrder, MarketSnipeRequest, MarketSnipeEngine
from funding_arb.core.types import OrderRequest
from funding_arb.core.enums import VenueId, InstrumentType, OrderSide, OrderType
from funding_arb.storage.market_snipe import MarketSnipeStore
out=[]
for size in (0,150000,500000):
 t=MarketTask(MarketSnipeRequest(ccy='SOL',target_notional_usdt=D('7500')))
 t.status='stopped'
 req=OrderRequest('h',VenueId.OKX,'SOL-USDT',InstrumentType.MARGIN,OrderSide.SELL,OrderType.MARKET,D('5'))
 for n in range(size):
  o=MarketOrder(t.task_id,replace(req,client_order_id=f'h{n}'),D('500'),unknown=False,rejected=True)
  t.orders[o.request.client_order_id]=o
 if hasattr(t,'rebuild_order_indexes'): t.rebuild_order_indexes()
 e=MarketSnipeEngine(store=MarketSnipeStore('/nonexistent/unused'),gateway_provider=None,risk=None)
 e.tasks[t.task_id]=t
 def bench(fn):
  samples=[]
  for _ in range(12):
   start=time.perf_counter_ns();fn();samples.append((time.perf_counter_ns()-start)/1e6)
  return round(sorted(samples)[len(samples)//2],4)
 row={'orders':size,'pending_p50_ms':bench(lambda task=t:task.pending),'blocked_p50_ms':bench(lambda engine=e:engine.reconcile_blocked),'snapshot_p50_ms':bench(t.snapshot)}
 print(json.dumps(row),flush=True);out.append(row)
 del t,e;gc.collect()
