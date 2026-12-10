"""Delayed OKX execution confirmations must not cause false timeouts or duplicate hedges."""

import asyncio
from contextlib import suppress
from decimal import Decimal

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    InstrumentType, LegRole, LegType, OrderPurpose, OrderSide, OrderStatus, OrderType,
    TaskState, VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import OrderRequest, OrderState
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.hedger import TakerHedger
from funding_arb.gateways.okx.rate_limiter import (
    OkxRateLimiter, RateLimitRule, classify_okx_endpoint_bucket,
)
from funding_arb.storage.state_store import SqliteStateStore
from test_okx_gateway_http import _make_gateway, _swap_instrument_raw
from test_p0_execution_safety import _cfg, _SafetyMockGateway


async def _engine(tmp_path, spot_meta, perp_meta):
    cfg = _cfg(task_id="confirmation", target_base_qty="1", hedge_threshold_usdt="60")
    bus = AsyncEventBus()
    gw = _SafetyMockGateway(
        cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True),
        bus, spot_meta, perp_meta,
    )
    store = SqliteStateStore(tmp_path / "state.sqlite3")
    await store.initialize()
    eng = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store)
    eng._spot_meta = eng._maker_meta = spot_meta
    eng._perp_meta = eng._taker_meta = perp_meta
    for symbol, inst in [(spot_meta.symbol, InstrumentType.SPOT), (perp_meta.symbol, InstrumentType.PERP)]:
        eng._store_orderbook(gw.books[symbol], fallback_inst_type=inst)
    eng.hedger = TakerHedger(
        gw, eng.leg_plan.taker_leg, perp_meta, eng.accumulator, cfg.hedging,
        on_order_intent=eng._on_taker_order_intent,
        on_order_update=eng._on_taker_order_update,
    )
    await eng._transition_to(TaskState.PRE_CHECKING, "test")
    await eng._transition_to(TaskState.RUNNING, "test")
    req = OrderRequest(
        client_order_id="maker", venue=VenueId.OKX, symbol=spot_meta.symbol,
        inst_type=InstrumentType.SPOT, side=OrderSide.BUY,
        order_type=OrderType.POST_ONLY, price=Decimal("60000"), qty_base=Decimal("0.02"),
        tag="arbmaker",
    )
    await eng._register_order_intent(
        req, leg_type=LegType.SPOT, leg_role=LegRole.MAKER, purpose=OrderPurpose.MAKER,
    )
    await gw.place_order(req)
    await gw.emit_ws_fill("maker", req.qty_base, req.price, LegType.SPOT, LegRole.MAKER)
    return eng, gw, store


@pytest.mark.asyncio
async def test_lost_ws_confirmed_before_slow_fill_audit_and_late_ws_is_idempotent(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta,
):
    eng, gw, store = await _engine(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta)
    gw.taker_place_behavior = ["no_auto_fill"]
    await eng._evaluate_and_hedge(is_tail_sweep=False)
    req = next(r for r in gw.placed_requests if r.tag == "arbtaker")
    terminal = gw._fill_on_exchange_only(
        gw.exchange_orders[req.client_order_id], req.qty_base, Decimal("60010"),
        LegType.PERP, LegRole.TAKER,
    )
    audit_started, finish_audit = asyncio.Event(), asyncio.Event()
    get_fills = gw.get_order_fills

    async def slow_fills(*args, **kwargs):
        audit_started.set()
        await finish_audit.wait()
        return await get_fills(*args, **kwargs)

    gw.get_order_fills = slow_fills
    worker = asyncio.create_task(eng._confirm_pending_takers_loop())
    try:
        await asyncio.wait_for(audit_started.wait(), timeout=1.5)
        # REST order status is authoritative even when the trade audit endpoint is slow.
        assert eng.accumulator.confirmed_net_exposure_base == 0
        assert eng.accumulator.in_flight_hedge_qty_base == 0
        assert eng._owned_orders[req.client_order_id].order.status == OrderStatus.FILLED
        persisted = await store.load_task_orders(eng.config.task.task_id)
        assert next(r for r in persisted if r.order.client_order_id == req.client_order_id).order.status == OrderStatus.FILLED
        assert not worker.done()
        await asyncio.wait_for(eng._handle_stale_or_unknown_orders_if_needed(), timeout=0.1)
        assert not await eng._evaluate_and_hedge(is_tail_sweep=False)
        assert eng.hedge_tracker.summary().sample_count == 1
        assert eng.hedge_tracker.summary().timeout_breach_count == 0

        finish_audit.set()
        for _ in range(100):
            if eng.reconciler.is_order_settled(req.client_order_id):
                break
            await asyncio.sleep(0.005)
        assert eng.reconciler.is_order_settled(req.client_order_id)
        fills = await store.load_task_fills(eng.config.task.task_id)
        assert len(fills) == 2
        # The original private feed finally arrives, twice, after REST recovery.
        for _ in range(2):
            await eng.event_bus.publish(gw.exchange_fills[req.client_order_id][0])
            await eng.event_bus.publish(terminal)
        assert eng.accumulator.gross_taker_filled_base == Decimal("0.02")
        assert eng.accumulator.confirmed_net_exposure_base == 0
        assert eng.hedge_tracker.summary().sample_count == 1
        assert len([r for r in gw.placed_requests if r.tag == "arbtaker"]) == 1
        assert not [e for e in eng.recent_events if e["event_type"] == "hedge_timeout_3s"]
    finally:
        worker.cancel()
        with suppress(asyncio.CancelledError):
            await worker


@pytest.mark.asyncio
async def test_still_open_hedge_keeps_lock_and_original_3s_protection(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta,
):
    eng, gw, _ = await _engine(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta)
    gw.taker_place_behavior = ["no_auto_fill"]
    await eng._evaluate_and_hedge(is_tail_sweep=False)
    req = next(r for r in gw.placed_requests if r.tag == "arbtaker")
    worker = asyncio.create_task(eng._confirm_pending_takers_loop())
    try:
        for _ in range(150):
            if req.client_order_id in gw.get_order_calls:
                break
            await asyncio.sleep(0.01)
        assert req.client_order_id in gw.get_order_calls
        assert eng.accumulator.in_flight_hedge_qty_base == req.qty_base
        assert not await eng._evaluate_and_hedge(is_tail_sweep=False)
        submitted = eng._owned_orders[req.client_order_id].order.created_ts_ms
        eng._clock_ms = lambda: submitted + 3100
        await eng._handle_stale_or_unknown_orders_if_needed()
        assert eng.fsm.state == TaskState.PAUSED_RISK
        assert eng.last_state_reason == "hedge_timeout_exceeded"
        assert len([r for r in gw.placed_requests if r.tag == "arbtaker"]) == 1
    finally:
        worker.cancel()
        with suppress(asyncio.CancelledError):
            await worker


@pytest.mark.asyncio
async def test_ws_terminal_before_http_ack_records_once_without_reviving_hedge(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta,
):
    eng, gw, _ = await _engine(tmp_path, okx_btc_spot_meta, okx_btc_perp_meta)
    gw.taker_place_behavior = ["no_auto_fill"]
    place = gw.place_order

    async def place_with_ws_first(req):
        ack = await place(req)
        await gw.emit_ws_fill(req.client_order_id, req.qty_base, Decimal("60010"), LegType.PERP, LegRole.TAKER)
        return ack

    gw.place_order = place_with_ws_first
    await eng._evaluate_and_hedge(is_tail_sweep=False)
    assert eng.accumulator.confirmed_net_exposure_base == 0
    assert eng.accumulator.in_flight_hedge_qty_base == 0
    assert not eng._taker_submit_meta
    assert eng.hedge_tracker.summary().sample_count == 1
    assert not await eng._evaluate_and_hedge(is_tail_sweep=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("status,qty", [(OrderStatus.FILLED, "0.02"), (OrderStatus.PARTIALLY_FILLED, "0.01")])
async def test_gateway_http_ack_preserves_ws_execution(status, qty):
    async def handler(request):
        if request.url.path == "/api/v5/public/instruments":
            return httpx.Response(200, json={"code": "0", "data": [_swap_instrument_raw()]})
        if request.url.path == "/api/v5/trade/order":
            await gw.event_bus.publish(OrderState(
                client_order_id="hedge", exchange_order_id="exchange", venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP", inst_type=InstrumentType.PERP, side=OrderSide.SELL,
                order_type=OrderType.MARKET, price=None, qty_base=Decimal("0.02"),
                filled_qty_base=Decimal(qty), avg_fill_price=Decimal("60010"), status=status,
            ))
            return httpx.Response(200, json={"code": "0", "data": [{"sCode": "0", "ordId": "exchange", "clOrdId": "hedge"}]})
        raise AssertionError(request.url)

    gw = _make_gateway(handler)
    try:
        order = await gw.place_order(OrderRequest(
            client_order_id="hedge", venue=VenueId.OKX, symbol="BTC-USDT-SWAP",
            inst_type=InstrumentType.PERP, side=OrderSide.SELL, order_type=OrderType.MARKET,
            qty_base=Decimal("0.02"), tag="arbtaker",
        ))
        assert order.status == status
        assert order.filled_qty_base == Decimal(qty)
        assert gw._order_cache["hedge"].status == status
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_hedge_queries_do_not_wait_for_account_scan_or_fill_audit_budget():
    limiter = OkxRateLimiter(jitter_ratio=0)
    limiter._rules["account_read"] = RateLimitRule(1, 60)
    limiter._rules["fills_read"] = RateLimitRule(1, 60)
    await limiter.acquire("account_read", "test")
    await limiter.acquire("fills_read", "test")
    bucket = classify_okx_endpoint_bucket("GET", "/api/v5/trade/order")
    assert bucket == "order_read"
    await asyncio.wait_for(limiter.acquire(bucket, "test"), timeout=0.1)
    assert classify_okx_endpoint_bucket("GET", "/api/v5/trade/fills") == "fills_read"
    assert classify_okx_endpoint_bucket("POST", "/api/v5/trade/order") == "trade_write"
