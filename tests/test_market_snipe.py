"""No network/live orders: burst sizing, execution evidence, hedge pipelines and recovery."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError, NetworkTransientError, OrderNotFoundError
from funding_arb.core.types import (
    FillEvent,
    FundingHistoryPoint,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderState,
    PriceLevel,
    TickerPriceSnapshot,
    now_ms,
)
from funding_arb.execution.market_snipe import (
    MarketSnipeEngine,
    MarketSnipeRequest,
    inventory_exhausted,
)
from funding_arb.gateways.okx.mapper import build_okx_order_payload, parse_okx_order_state
from funding_arb.server.app import create_app
from funding_arb.storage.market_snipe import MarketSnipeStore


async def past_funding(symbol, *, since_ts_ms, limit_per_page=100, max_pages=1):
    """Shorts have paid about 330% a year for more than three days: enough for grade A."""
    now = now_ms()
    return [FundingHistoryPoint(symbol, D("-0.003"), D("-0.003"), now - hours * 3_600_000)
            for hours in range(81, 0, -8)]


async def busy_ticker(symbol, inst_type=None):
    return TickerPriceSnapshot(symbol, D(100), D(100), D(100), D(100_000_000))


class FakeGateway:
    get_funding_rate_history = staticmethod(past_funding)
    get_ticker = staticmethod(busy_ticker)

    def __init__(self):
        self.event_bus = AsyncEventBus()
        self.requests = []
        self.states = {}
        self.fills = {}
        self.jobs = []
        self.spot = D("0")
        self.perp = D("0")
        self.fail_spot_at = {}
        self.fail_hedge = False
        self.hold_spot = asyncio.Event()
        self.hold_spot.set()
        self.hold_hedge = asyncio.Event()
        self.hold_hedge.set()
        self.accept_then_timeout = False
        self.partial_spot = False
        self.price = D("100")

    async def get_borrow_rate_history(self, ccy):
        return []  # No record: the current rate alone decides.

    async def get_account_config(self, **kwargs):
        return SimpleNamespace(acct_lv="3", pos_mode="net_mode", auto_loan=True)

    async def list_usdt_margin_markets(self):
        return {"SOL-USDT"}

    async def get_instrument_meta(self, symbol, kind):
        return InstrumentMeta(
            VenueId.OKX,
            symbol,
            kind,
            "SOL",
            "USDT",
            D(".01"),
            D(".1"),
            D(".1"),
            min_notional=D("1"),
        )

    async def subscribe_market_data(self, *args):
        pass

    async def subscribe_private_streams(self, *args):
        pass

    def get_cached_orderbook(self, symbol, kind, **kwargs):
        return OrderBookSnapshot(
            VenueId.OKX,
            symbol,
            (PriceLevel(self.price, D("1000000")),),
            (PriceLevel(self.price, D("1000000")),),
            inst_type=kind,
        )

    async def get_orderbook(self, *args, **kwargs):
        return self.get_cached_orderbook(*args)

    async def get_net_position_base(self, symbol, kind):
        return self.perp if kind == InstrumentType.PERP else self.spot

    async def place_order(self, req, *, pre_submit_check=None):
        if pre_submit_check:
            pre_submit_check()
        self.requests.append(req)
        n = sum(r.side == OrderSide.SELL for r in self.requests)
        if req.side == OrderSide.SELL and n in self.fail_spot_at:
            raise self.fail_spot_at[n]
        if req.side == OrderSide.BUY and self.fail_hedge:
            raise GatewayError("hedge rejected", code="51008")
        qty = (
            req.market_quote_notional_usdt / self.price
            if req.side == OrderSide.SELL
            else req.qty_base
        )
        state = OrderState(
            req.client_order_id,
            str(len(self.requests)),
            VenueId.OKX,
            req.symbol,
            req.inst_type,
            req.side,
            req.order_type,
            None,
            qty,
            status=OrderStatus.OPEN,
        )
        self.states[req.client_order_id] = state
        self.fills[req.client_order_id] = []

        async def fill():
            await (self.hold_spot if req.side == OrderSide.SELL else self.hold_hedge).wait()
            if req.side == OrderSide.SELL and self.partial_spot:
                await self._fill(req, state, qty / 2, False)
                await asyncio.sleep(0.02)
                await self._fill(req, state, qty / 2, True)
            else:
                await self._fill(req, state, qty, True)

        self.jobs.append(asyncio.create_task(fill()))
        if req.side == OrderSide.SELL and self.accept_then_timeout:
            raise NetworkTransientError("lost acknowledgement", outcome_unknown=True)
        return replace(state)

    async def _fill(self, req, state, qty, terminal):
        if req.side == OrderSide.SELL:
            self.spot -= qty
        else:
            self.perp += qty
        fill = FillEvent(
            state.exchange_order_id + "-" + str(len(self.fills[req.client_order_id]) + 1),
            req.client_order_id,
            state.exchange_order_id,
            VenueId.OKX,
            req.symbol,
            req.inst_type,
            LegType.SPOT if req.side == OrderSide.SELL else LegType.PERP,
            LegRole.MAKER if req.side == OrderSide.SELL else LegRole.TAKER,
            req.side,
            self.price,
            qty,
            D("0"),
            "USDT",
            False,
        )
        self.fills[req.client_order_id].append(fill)
        await self.event_bus.publish(fill)
        # Duplicate delivery must never create a second hedge or extra progress.
        await self.event_bus.publish(fill)
        state.filled_qty_base += qty
        state.avg_fill_price = self.price
        state.status = OrderStatus.FILLED if terminal else OrderStatus.PARTIALLY_FILLED
        await self.event_bus.publish(replace(state))

    async def get_order(self, symbol, kind, *, client_order_id, **kwargs):
        if client_order_id not in self.states:
            raise OrderNotFoundError("not found")
        return replace(self.states[client_order_id])

    async def get_order_fills(self, symbol, kind, *, client_order_id, **kwargs):
        return self.fills[client_order_id]


class FakeRisk:
    def __init__(self):
        self.budgets = []

    async def authorize(self, t, budget, *args):
        self.budgets.append(budget)

    async def finish(self, t):
        if t.pending or t.hedge_failed:
            raise ValueError("pending or failed hedge")
        assert t.acc.confirmed_net_exposure_base == 0


async def setup(tmp_path, target="3500", **kwargs):
    gw = FakeGateway()
    risk = FakeRisk()
    engine = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "market.sqlite"),
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk=risk,
        confirmation_timeout_ms=400,
    )
    await engine.initialize()
    req = MarketSnipeRequest(
        task_id="mstest123456",
        ccy="SOL",
        target_notional_usdt=D(target),
        max_unhedged_usdt=D("100000"),
        retry_interval_ms=100,
        **kwargs,
    )
    await engine.create(req)
    return engine, gw, engine.tasks[req.task_id], risk


async def finish_task(engine, t):
    await asyncio.wait_for(t.runner, timeout=6)
    return t.snapshot()


@pytest.mark.asyncio
async def test_exponential_burst_and_final_remainder(tmp_path):
    engine, gw, t, risk = await setup(tmp_path, "32000")

    async def unnecessary_rest(*args, **kwargs):
        raise AssertionError("Complete WebSocket fills must not trigger a redundant REST query")

    gw.get_order_fills = unnecessary_rest
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    entries = [r for r in gw.requests if r.side == OrderSide.SELL]
    assert [r.market_quote_notional_usdt for r in entries] == list(
        map(D, [500, 1000, 2000, 4000, 8000, 16000, 500])
    )
    assert all(r.order_type == OrderType.MARKET for r in gw.requests)
    assert snap["status"] == "completed", snap
    assert D(snap["completed_notional_usdt"]) == 32000
    assert D(snap["remaining_notional_usdt"]) == 0
    assert snap["successes"] == 7 and snap["attempts"] == 7
    assert gw.spot + gw.perp == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_only_pool_failure_resets_to_500(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "3250")
    gw.fail_spot_at[2] = GatewayError(
        "Order failed. Insufficient SOL available in loan pool to borrow.", code="51008"
    )
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(
        map(D, [500, 1000, 500, 1000, 1250])
    )
    assert snap["status"] == "completed" and snap["attempts"] == 5 and snap["successes"] == 4
    await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "code,message",
    [
        ("51008", "Insufficient account margin"),
        ("50011", "rate limited"),
        ("51008", "Exceeds position borrow limit"),
    ],
)
async def test_non_inventory_errors_pause_without_retry(tmp_path, code, message):
    engine, gw, t, _ = await setup(tmp_path)
    gw.fail_spot_at[1] = GatewayError(message, code=code)
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "paused" and len(gw.requests) == 1
    assert snap["completed_notional_usdt"] == "0"
    await engine.shutdown()


@pytest.mark.asyncio
async def test_ack_not_fill_and_spot_producer_overlaps_hedger(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    t.request = t.request.model_copy(update={"retry_interval_ms": 60000})
    gw.hold_spot.clear()
    gw.hold_hedge.clear()
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if gw.requests:
            break
        await asyncio.sleep(0.005)
    assert t.spot_notional == 0 and t.hedged_notional == 0 and t.successes == 0
    gw.hold_spot.set()
    for _ in range(100):
        if (sum(r.side == OrderSide.SELL for r in gw.requests) == 2
                and any(r.side == OrderSide.BUY for r in gw.requests)):
            break
        await asyncio.sleep(0.005)
    assert sum(r.side == OrderSide.SELL for r in gw.requests) == 2
    assert any(r.side == OrderSide.BUY for r in gw.requests)
    assert t.hedged_notional == 0
    gw.hold_hedge.set()
    assert (await finish_task(engine, t))["status"] == "completed"
    assert gw.spot + gw.perp == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_partial_spot_fills_hedged_immediately_and_deduplicated(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    gw.partial_spot = True
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    hedges = [r.qty_base for r in gw.requests if r.side == OrderSide.BUY]
    assert sum(hedges) == 5 and len(hedges) == 2
    assert snap["status"] == "completed" and D(snap["spot_filled_base"]) == 5
    await engine.shutdown()


@pytest.mark.asyncio
async def test_timeout_after_acceptance_queries_original_id_no_duplicate(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    gw.accept_then_timeout = True
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert len(gw.requests) == 2 and snap["status"] == "completed"
    assert len(set(r.client_order_id for r in gw.requests)) == 2
    await engine.shutdown()


@pytest.mark.asyncio
async def test_hedge_reject_blocks_new_spot_and_preserves_exposure(tmp_path):
    engine, gw, t, _ = await setup(tmp_path)
    gw.fail_hedge = True
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "reconciling" and D(snap["unhedged_base"]) < 0
    first_rejected_hedge = next(i for i, r in enumerate(gw.requests) if r.side == OrderSide.BUY)
    assert all(r.side != OrderSide.SELL for r in gw.requests[first_rejected_hedge + 1 :])
    assert abs(D(snap["unhedged_usdt"])) <= t.request.max_unhedged_usdt
    assert engine.reconcile_blocked
    await engine.shutdown()


@pytest.mark.asyncio
async def test_small_target_and_pause_stop_keep_positions(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "250")
    await engine.control(t.task_id, "start")
    assert (await finish_task(engine, t))["status"] == "completed"
    assert gw.requests[0].market_quote_notional_usdt == 250
    assert gw.spot == -D("2.5") and gw.perp == D("2.5")
    await engine.shutdown()


def test_mapper_quote_cap_preserves_other_strategies_and_normalizes_base():
    from funding_arb.core.types import OrderRequest

    meta = InstrumentMeta(
        VenueId.OKX, "SOL-USDT", InstrumentType.MARGIN, "SOL", "USDT", D(".01"), D(".01"), D(".01")
    )
    req = OrderRequest(
        "cap1",
        VenueId.OKX,
        meta.symbol,
        InstrumentType.MARGIN,
        OrderSide.SELL,
        OrderType.MARKET,
        D("5.1"),
        market_quote_notional_usdt=D("500"),
        market_slippage_bps=D("20"),
    )
    payload = build_okx_order_payload(req, meta)
    assert (
        payload["sz"] == "500"
        and payload["tgtCcy"] == "quote_ccy"
        and payload["slippagePct"] == "0.002"
    )
    assert "ccy" not in payload and payload["banAmend"] is True
    normal = build_okx_order_payload(
        replace(req, market_quote_notional_usdt=None, market_slippage_bps=None), meta
    )
    assert normal["sz"] == "5.1" and normal["ccy"] == "USDT" and "tgtCcy" not in normal
    parsed = parse_okx_order_state(
        dict(
            clOrdId="cap1",
            ordId="1",
            side="sell",
            ordType="market",
            tgtCcy="quote_ccy",
            sz="500",
            accFillSz="5",
            avgPx="100",
            state="filled",
        ),
        meta,
    )
    assert parsed.qty_base == 5 and parsed.filled_qty_base == 5


@pytest.mark.asyncio
async def test_api_auth_draft_idempotency_and_invalid_inputs(tmp_path):
    app = create_app(
        db_path=tmp_path / "api.sqlite",
        dashboard_token="test",
        server_env=Environment.LIVE,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
    )
    engine = app.state.runtimes[VenueId.OKX].market_snipe
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get("/api/v2/market-snipe/tasks")).status_code == 401
        client.headers["X-Dashboard-Token"] = "test"
        req = dict(task_id="mstestapi123", ccy="ZETA", target_notional_usdt="1000")
        first = await client.post("/api/v2/market-snipe/tasks", json=req)
        again = await client.post("/api/v2/market-snipe/tasks", json=req)
        assert first.status_code == 201 and again.json()["task_id"] == first.json()["task_id"]
        assert first.json()["max_unhedged_usdt"] is None
        assert first.json()["unhedged_limit_enabled"] is False
        assert first.json()["status"] == "draft" and engine.tasks[req["task_id"]].runner is None
        assert len((await client.get("/api/v2/market-snipe/tasks")).json()) == 1
        for target in ["NaN", "Infinity", "-1", "0"]:
            assert (
                await client.post(
                    "/api/v2/market-snipe/tasks", json={**req, "target_notional_usdt": target}
                )
            ).status_code == 422
        assert (await client.post("/api/v2/market-snipe/tasks/missing/pause")).status_code == 404
    await engine.shutdown()


def test_inventory_classifier_never_retries_ambiguous_margin_failure():
    assert inventory_exhausted(GatewayError("借币池库存不足", code="51008"))
    assert not inventory_exhausted(GatewayError("余额不足", code="51008"))
    assert not inventory_exhausted(GatewayError("loan pool liquidity", code="50011"))
    assert not inventory_exhausted(
        NetworkTransientError("insufficient loan pool", outcome_unknown=True)
    )


@pytest.mark.asyncio
async def test_manual_pause_drains_accepted_order_and_resume_keeps_progress(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    gw.hold_spot.clear()
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if gw.requests:
            break
        await asyncio.sleep(0.005)
    await engine.control(t.task_id, "pause")
    gw.hold_spot.set()
    snap = await finish_task(engine, t)
    assert snap["status"] == "paused" and D(snap["completed_notional_usdt"]) == 500
    await engine.control(t.task_id, "resume")
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed"
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == [
        D(500),
        D(1000),
    ]
    await engine.shutdown()


@pytest.mark.asyncio
async def test_exposure_budget_waits_for_actual_hedge_not_order_ack(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    t.request = t.request.model_copy(update={"max_unhedged_usdt": D(1200)})
    gw.hold_hedge.clear()
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if t.status == "waiting_hedge":
            break
        await asyncio.sleep(0.005)
    assert t.status == "waiting_hedge"
    assert sum(r.side == OrderSide.SELL for r in gw.requests) == 1
    assert t.acc.in_flight_hedge_qty_base == 5
    gw.hold_hedge.set()
    assert (await finish_task(engine, t))["status"] == "completed"
    await engine.shutdown()


@pytest.mark.asyncio
async def test_risk_rejection_never_shrinks_or_bypasses_next_batch(tmp_path):
    engine, gw, t, risk = await setup(tmp_path, "3500")

    async def authorize(task, budget, *args):
        if budget > 500:
            raise ValueError("V2 保证金上限")

    risk.authorize = authorize
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "paused" and "V2" in snap["failure_reason"]
    assert sum(r.side == OrderSide.SELL for r in gw.requests) == 1
    assert D(snap["completed_notional_usdt"]) == 500
    await engine.shutdown()


@pytest.mark.asyncio
async def test_restart_replays_real_fill_ids_and_never_autostarts(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    gw.hold_spot.clear()
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if gw.requests:
            break
        await asyncio.sleep(0.005)
    await engine.control(t.task_id, "pause")
    gw.hold_spot.set()
    await finish_task(engine, t)
    await engine.shutdown()
    count = len(gw.requests)
    second = MarketSnipeEngine(
        store=engine.store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk=FakeRisk(),
        confirmation_timeout_ms=400,
    )
    await second.initialize()
    restored = second.tasks[t.task_id]
    assert restored.runner is None and restored.control == "pause" and len(gw.requests) == count
    assert restored.spot_notional == 500 and restored.hedged_notional == 500
    assert restored.next_batch == 1000
    await second.control(t.task_id, "resume")
    snap = await finish_task(second, restored)
    assert snap["status"] == "completed" and D(snap["completed_notional_usdt"]) == 1500
    assert len({r.client_order_id for r in gw.requests}) == len(gw.requests)
    await second.shutdown()


@pytest.mark.asyncio
async def test_zero_execution_recovery_does_not_block_another_currency(tmp_path):
    from funding_arb.execution.market_snipe import MarketOrder
    from funding_arb.core.types import OrderRequest

    engine, gw, t, _ = await setup(tmp_path, '500')
    await engine.create(MarketSnipeRequest(task_id='msidleape', ccy='APE', target_notional_usdt=D('5000')))
    for task in engine.tasks.values():
        task.status = 'paused'
        await engine.store.put('tasks', task.task_id, task.payload())
    await engine.shutdown()
    restored = MarketSnipeEngine(store=engine.store, gateway_provider=lambda: asyncio.sleep(0, result=gw),
                                risk=FakeRisk(), confirmation_timeout_ms=400)
    await restored.initialize()
    try:
        assert all(x.status == 'reconciling' for x in restored.tasks.values())
        assert not restored.reconcile_blocked
        async def guard(*args):
            if restored.reconcile_blocked:
                raise ValueError('其他任务尚有未知订单或待处理敞口')
        restored.risk.authorize = guard
        await restored.control(t.task_id, 'resume')
        assert (await finish_task(restored, restored.tasks[t.task_id]))['status'] == 'completed'
        passive = restored.tasks['msidleape']
        req = OrderRequest('ms'+'0'*18+'s1', VenueId.OKX, 'APE-USDT', InstrumentType.MARGIN,
                           OrderSide.SELL, OrderType.MARKET, D('1'))
        order = MarketOrder(passive.task_id, req, D('500'), rejected=True, unknown=False)
        passive.orders[req.client_order_id] = order
        assert not restored.reconcile_blocked  # Known inventory rejection is not an accepted order.
        order.rejected = False
        assert restored.reconcile_blocked  # The same unresolved original intent remains blocking.
    finally:
        await restored.shutdown()


@pytest.mark.asyncio
async def test_terminal_partial_spot_stops_but_hedges_only_real_fills(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    original = gw._fill

    async def cancel_partial(req, state, qty, terminal):
        if req.side == OrderSide.SELL:
            await original(req, state, qty / 2, False)
            state.status = OrderStatus.CANCELED
            await gw.event_bus.publish(replace(state))
        else:
            await original(req, state, qty, terminal)

    gw._fill = cancel_partial
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "paused" and D(snap["completed_notional_usdt"]) == 250
    assert sum(r.qty_base for r in gw.requests if r.side == OrderSide.BUY) == D("2.5")
    assert len(gw.requests) == 2
    await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('thin_book', [False, True])
async def test_dynamic_admission_reuses_v2_without_mutating_500_cap(tmp_path, monkeypatch, thin_book):
    from test_risk_v2 import coin, frame

    from funding_arb.core.types import now_ms
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )
    from funding_arb.risk.ledger import RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk
    from funding_arb.risk.v2 import RiskPolicy

    ledger = RiskLedger(tmp_path / "risk.sqlite")
    ledger.save(RiskPolicy(concentration_pct=100))
    cfg = GlobalRiskConfig()
    reservations = CapitalReservationManager()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)
    engine, gw, t, _ = await setup(tmp_path, "5000")
    t.gw = gw
    c = replace(coin("SOL", "0"), funding_apr=D(-300), borrow_apr=D(5))
    f = replace(
        frame(),
        equity=D(100000),
        available=D(95000),
        imr=D(5000),
        mmr=D(1000),
        mm=D(100),
        coins=(c,),
        ts_ms=now_ms(),
        balance_ts=now_ms(),
        borrow_cap=D(1000000),
        book_cap=D('0.01') if thin_book else D(1000000),
        step_usd=D('0.7') if thin_book else D('0'),
        exchange_cap=D(1000000),
        free_cash=D(95000),
        minimum_usd=D(1),
        swap_max_size_usd=D(1000000),
        order_size_cap_usd=D(1000000),
    )
    risk._frames[t.task_id] = (f, D(1), D(0))
    # `prepare` does this for a running task.
    await risk.usual_borrow.ready(gw, t.ccy)
    await risk.past_market.ready(gw, t.perp_symbol)
    approved = await risk.authorize(t, D(1000), D(1100), D(100), D(100))
    assert cfg.single_exec_max_usdt == 500
    assert await reservations.reserved_for_task(t.task_id) == 1000
    assert ledger.other_reserved_usd() == 1000
    from unittest.mock import AsyncMock
    from funding_arb.risk import market_snipe as risk_module
    reader = AsyncMock(return_value=(f, D(1)))
    monkeypatch.setattr(risk_module, 'read_frame', reader)
    before = ledger.snapshot()
    preview = await risk.preview(t, gw)
    assert preview['allowed'] and preview['execution_mode'] == 'market_snipe'
    assert preview['other_reserved_usd'] == 0  # The task is not charged for its own reservation.
    assert ledger.snapshot() == before
    assert preview['opening_margin_budget']['paired_initial_usd'] > 0
    assert preview['opening_margin_budget']['additional_hedge_buffer_usd'] == 0
    assert reader.await_count == 1
    await risk.authorize(t, D(1000), D(1100), D(100), D(100))
    assert ledger.other_reserved_usd() == 1000
    assert await reservations.reserved_for_task(t.task_id) == 1000
    allowed, amount, _ = await reservations.try_reserve(
        task_id="other",
        ccy="ETH",
        requested_usdt=D(2000),
        account_equity_usd=D(100000),
        existing_coin_notional_usdt=D(0),
        existing_total_notional_usdt=D(0),
        risk_cfg=cfg,
        active_open_count=0,
    )
    assert allowed and amount == 2000
    await reservations.release(t.task_id)
    ledger.release(t.task_id, now_ms())
    ledger.unlock_executor(t.task_id)
    await engine.shutdown()


@pytest.mark.asyncio
async def test_incomplete_fill_audit_pauses_and_keeps_order_unaudited(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")

    async def incomplete(*args, **kwargs):
        return []

    publish = gw.event_bus.publish

    async def drop_trade_events(event):
        if not isinstance(event, FillEvent):
            await publish(event)

    gw.event_bus.publish = drop_trade_events
    gw.get_order_fills = incomplete
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "error" and "真实成交明细" in snap["failure_reason"]
    assert not all(o.audited for o in t.orders.values())
    assert len(gw.requests) == 2 and gw.spot + gw.perp == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_control_change_during_intent_persistence_never_posts_spot(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    save_intent = engine.store.save_intent

    async def pause_before_send(task_id, task_payload, order_payload, client_id):
        await save_intent(task_id, task_payload, order_payload, client_id)
        if order_payload["request"]["side"] == OrderSide.SELL:
            t.control = "pause"

    engine.store.save_intent = pause_before_send
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert not gw.requests and not t.pending
    assert snap["status"] == "paused"
    await engine.shutdown()


@pytest.mark.asyncio
async def test_live_exposure_violation_stops_additions_but_still_hedges(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    original = gw._fill

    async def reprice(req, state, qty, terminal):
        if req.side == OrderSide.SELL:
            # Unexpected actual amount, e.g. a venue invariant violation: do not
            # continue the doubling ladder even if the order becomes FILLED.
            qty *= 3
        await original(req, state, qty, terminal)

    gw._fill = reprice
    t.request = t.request.model_copy(update={"max_unhedged_usdt": D(1000)})
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "error" and "敞口" in snap["failure_reason"]
    assert sum(r.side == OrderSide.SELL for r in gw.requests) == 1
    assert gw.spot + gw.perp == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_inventory_wait_can_be_stopped_immediately(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    t.request = t.request.model_copy(update={"retry_interval_ms": 60000})
    gw.fail_spot_at[1] = GatewayError(
        "Insufficient SOL available in loan pool to borrow.", code="51008"
    )
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if t.status == "waiting_inventory":
            break
        await asyncio.sleep(0.005)
    await engine.stop_entries(action="stop", settle=True)
    assert t.status == "stopped" and len(gw.requests) == 1
    await engine.shutdown()


@pytest.mark.asyncio
async def test_market_frame_skips_pool_probe_but_enforces_shared_account_quota():
    from test_okx_v2_non_margin_coin import _gateway

    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import read_frame

    calls = []
    gw = _gateway(["VVV"], calls)
    original = gw.http.get
    limits = {
        "ccy": "VVV",
        "rate": "0.0001",
        "loanQuota": "10000",
        "usedLmt": "1000",
        "surplusLmt": "2000",
    }

    async def get(path, params=None, auth=False):
        p = path.removeprefix("/api/v5/")
        if p == "account/interest-limits":
            return [{"records": [limits]}]
        if p == "account/leverage-info" and "ccy" in (params or {}):
            return [{"lever": "10"}]
        if p == "public/position-tiers" and (params or {}).get("instType") == "MARGIN":
            return [
                {
                    "tier": "1",
                    "minSz": "0",
                    "maxSz": "1000000",
                    "mmr": "0.02",
                    "imr": "0.1",
                    "maxLever": "10",
                }
            ]
        if p == "account/max-size" and (params or {}).get("instId") == "VVV-USDT":
            return [{"maxBuy": "0", "maxSell": "0"}]
        return await original(path, params, auth)

    gw.http.get = get

    async def forbidden(*args, **kwargs):
        raise AssertionError("must not pre-query momentary pool inventory")

    gw.get_max_borrowable_batch = forbidden
    f, _ = await read_frame(gw, "VVV", ArbDirection.NEGATIVE, D(20), market_snipe=True)
    assert f.borrow_cap == D(2000) * 25 and f.exchange_cap > 0
    limits["surplusLmt"] = "0"
    f, _ = await read_frame(gw, "VVV", ArbDirection.NEGATIVE, D(20), market_snipe=True)
    assert f.borrow_cap == 0
    limits.pop("usedLmt")
    with pytest.raises(ValueError, match="缺少账户借币限额"):
        await read_frame(gw, "VVV", ArbDirection.NEGATIVE, D(20), market_snipe=True)


@pytest.mark.asyncio
async def test_recovery_acquires_executor_before_any_gateway_or_hedge(tmp_path):
    from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk

    first = RiskLedger(tmp_path / "shared-risk.sqlite")
    second = RiskLedger(tmp_path / "shared-risk.sqlite")
    first.lock_executor("mstest123456")
    risk = MarketSnipeRisk(
        gate=SimpleNamespace(v2_risk_ledger=second),
        reservations=None,
        risk_config_provider=lambda: None,
    )
    engine, gw, t, _ = await setup(tmp_path, "500")
    with pytest.raises(AdmissionDenied, match="其他执行进程"):
        risk.acquire_task(t)
    assert not gw.requests
    first.unlock_executor(t.task_id)
    risk.acquire_task(t)
    second.unlock_executor(t.task_id)
    await engine.shutdown()


@pytest.mark.asyncio
async def test_global_stop_snipers_includes_market_pipeline(tmp_path):
    from unittest.mock import AsyncMock

    engine, gw, t, _ = await setup(tmp_path, "500")
    gw.fail_spot_at[1] = GatewayError(
        "Insufficient SOL available in loan pool to borrow.", code="51008"
    )
    t.request = t.request.model_copy(update={"retry_interval_ms": 60000})
    app = create_app(
        db_path=tmp_path / "api.sqlite",
        dashboard_token="test",
        server_env=Environment.LIVE,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
    )
    rt = app.state.runtimes[VenueId.OKX]
    rt.market_snipe = engine
    rt.snipe_engine.stop_all_snipers = AsyncMock(return_value=[])
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if t.status == "waiting_inventory":
            break
        await asyncio.sleep(0.005)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
        headers={"X-Dashboard-Token": "test"},
    ) as client:
        response = await client.post("/api/v2/emergency/stop-snipers")
        assert response.status_code == 200 and response.json()["stopped_market_snipe_tasks"] == [
            t.task_id
        ]
    await finish_task(engine, t)
    assert t.status == "stopped" and len(gw.requests) == 1
    await engine.shutdown()


@pytest.mark.asyncio
async def test_completed_notification_reports_paired_notional_after_hedge(tmp_path):
    from unittest.mock import AsyncMock

    engine, gw, t, _ = await setup(tmp_path, "500")
    engine.alert = AsyncMock()
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    await asyncio.wait_for(engine._progress_idle.wait(), 2)
    assert snap["status"] == "completed" and gw.spot + gw.perp == 0
    calls = [c.args for c in engine.alert.await_args_list]
    assert len([c for c in calls if c[0] == "market_snipe_progress"]) == 1
    args = next(c for c in calls if c[0] == "market_snipe_completed")
    assert (
        args[0] == "market_snipe_completed" and t.task_id in args[1] and "500 / 500 USDT" in args[2]
    )
    await engine.shutdown()


@pytest.mark.asyncio
async def test_pause_during_last_book_await_blocks_unsent_entry(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    await engine._prepare(t)
    t.control = "run"
    books = engine._books

    async def fail_hedge_while_reading(task):
        result = await books(task)
        task.control, task.hedge_failed = "pause", True
        task.status, task.error = "error", "永续对冲异常：盘口查询期间拒单"
        return result

    engine._books = fail_hedge_while_reading
    try:
        with pytest.raises(GatewayError, match="永续对冲异常"):
            await engine._submit(t, spot=True, qty=D(6), budget=D(500))
        assert not gw.requests and not t.pending
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status,filled",
    [
        (OrderStatus.CANCELED, "0"),
        (OrderStatus.CANCELED, "2"),
        (OrderStatus.REJECTED, "0"),
        (OrderStatus.FILLED, "2"),
    ],
)
async def test_terminal_hedge_event_blocks_entries_before_the_ack(tmp_path, status, filled):
    from funding_arb.core.types import OrderRequest
    from funding_arb.execution.market_snipe import MarketOrder

    engine, gw, t, _ = await setup(tmp_path, "500")
    await engine._prepare(t)
    t.control = "run"
    req = OrderRequest(
        "hedge-ws-failure",
        VenueId.OKX,
        t.perp_symbol,
        InstrumentType.PERP,
        OrderSide.BUY,
        OrderType.MARKET,
        D(5),
    )
    t.orders[req.client_order_id] = MarketOrder(t.task_id, req, D(0))
    t.acc.lock_in_flight_hedge(req.client_order_id, D(5))
    state = OrderState(
        req.client_order_id,
        "failed-hedge",
        VenueId.OKX,
        req.symbol,
        req.inst_type,
        req.side,
        req.order_type,
        None,
        D(5),
        status=status,
        filled_qty_base=D(filled),
        avg_fill_price=D(100),
    )
    try:
        await gw.event_bus.publish(state)
        assert "永续" in t.error
        if status == OrderStatus.CANCELED:
            # The exchange found too little for sale. The hedger buys the rest.
            assert t.hedge_late and not t.hedge_failed and t.status == "waiting_hedge"
            assert t.acc.in_flight_hedge_qty_base == 0
            with pytest.raises(ValueError, match="正在自动重试"):
                engine._require_hedged(t)  # Part of the last check before every sale.
        else:
            assert t.hedge_failed and t.control == "pause"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_rate_limited_entry_is_aborted_before_http_after_hedge_failure(tmp_path):
    from unittest.mock import AsyncMock

    from okx_test_transport import OkxMockTransport

    from funding_arb.config.schema import ExchangeConfig
    from funding_arb.gateways.okx.gateway import OkxExchangeGateway

    engine, gw, t, _ = await setup(tmp_path, "500")
    await engine._prepare(t)
    t.control = "run"
    acquired, released = asyncio.Event(), asyncio.Event()

    class WaitingLimiter:
        def uid_of(self, api_key):
            return ""

        async def acquire(self, *args, **kwargs):
            acquired.set()
            await released.wait()

        async def record_success(self, *args, **kwargs):
            pass

    wire_calls = []

    def transport(req):
        wire_calls.append(req)
        raise AssertionError("Paused market entry reached the HTTP transport")

    real = OkxExchangeGateway(
        ExchangeConfig(),
        ExchangeCredentials("test-key", "test-secret", "test-pass", simulated=True),
        AsyncEventBus(),
        http_transport=OkxMockTransport(transport),
        rate_limiter=WaitingLimiter(),
    )
    real.get_instrument_meta = AsyncMock(return_value=t.spot_meta)
    gw.place_order = real.place_order
    submit = asyncio.create_task(engine._submit(t, spot=True, qty=D(6), budget=D(500)))
    try:
        await asyncio.wait_for(acquired.wait(), 1)
        engine._fail_hedge(t, "等待限速期间永续拒单")
        released.set()
        with pytest.raises(GatewayError, match="永续") as rejected:
            await submit
        assert rejected.value.code == "LOCAL_SUBMISSION_ABORT"
        assert not wire_calls and not t.pending
        assert all(o.rejected and not o.unknown for o in t.orders.values())
    finally:
        released.set()
        await asyncio.gather(submit, return_exceptions=True)
        await real.http.close()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_unknown_hedge_ack_holds_entries_until_the_original_order_is_found(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    original = gw.place_order
    uncertain = asyncio.Event()
    gw.hold_hedge.clear()

    async def lose_hedge_ack(req, **kwargs):
        state = await original(req, **kwargs)
        if req.side == OrderSide.BUY:
            uncertain.set()
            raise NetworkTransientError("hedge acknowledgement lost", outcome_unknown=True)
        return state

    gw.place_order = lose_hedge_ack
    try:
        await engine.control(t.task_id, "start")
        await asyncio.wait_for(uncertain.wait(), 1)
        assert t.hedge_late and not t.hedge_failed and t.control == "run"
        entries = sum(r.side == OrderSide.SELL for r in gw.requests)
        await asyncio.sleep(0.05)
        assert sum(r.side == OrderSide.SELL for r in gw.requests) == entries
        assert t.status == "waiting_hedge" and t.acc.in_flight_hedge_qty_base > 0
        gw.hold_hedge.set()
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed" and gw.spot + gw.perp == 0
        assert len({r.client_order_id for r in gw.requests}) == len(gw.requests)
    finally:
        gw.hold_hedge.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_repeated_inventory_misses_keep_retrying_then_resume_ladder(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "2000")
    for n in [1, 2, 3, 4, 5, 7]:
        gw.fail_spot_at[n] = GatewayError(
            "Insufficient SOL available in loan pool to borrow.", code="51008"
        )
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(
        map(D, [500, 500, 500, 500, 500, 500, 1000, 500, 1000])
    )
    assert snap["status"] == "completed" and snap["attempts"] == 9 and snap["successes"] == 3
    assert D(snap["completed_notional_usdt"]) == 2000
    await engine.shutdown()


@pytest.mark.asyncio
async def test_hedge_quantity_uses_actual_spot_fill_not_quote_budget_estimate(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    fill = gw._fill

    async def favorable_spot_price(req, state, qty, terminal):
        if req.side == OrderSide.SELL:
            # Book estimate is 100; the actual received-quote sell fills at 125.
            # Hedge 4/8 actual coins, not estimated 5/10 or conservative 5.01/10.02.
            gw.price = D(125)
            try:
                await fill(req, state, req.market_quote_notional_usdt / D(125), terminal)
            finally:
                gw.price = D(100)
        else:
            await fill(req, state, qty, terminal)

    gw._fill = favorable_spot_price
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert sum(r.qty_base for r in gw.requests if r.side == OrderSide.BUY) == 12
    assert D(snap["spot_filled_base"]) == D(snap["perp_filled_base"]) == 12
    assert D(snap["completed_notional_usdt"]) == 1500 and snap["status"] == "completed"
    await engine.shutdown()


@pytest.mark.asyncio
async def test_disabled_exposure_cap_allows_doubling_while_hedge_is_pending(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "3500")
    # Omission is the new disabled default, not a giant substitute numeric cap.
    t.request = MarketSnipeRequest.model_validate(
        t.request.model_dump(exclude={"max_unhedged_usdt"})
    )
    gw.hold_hedge.clear()
    try:
        await engine.control(t.task_id, "start")
        for _ in range(100):
            if t.spot_notional == 3500:
                break
            await asyncio.sleep(0.002)
        snap = t.snapshot()
        assert t.spot_notional == 3500 and t.acc.gross_taker_filled_base == 0
        assert t.control == "run" and not t.hedge_failed
        assert snap["max_unhedged_usdt"] is None and snap["unhedged_limit_enabled"] is False
        assert [
            r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL
        ] == list(map(D, [500, 1000, 2000]))
        gw.hold_hedge.set()
        assert (await finish_task(engine, t))["status"] == "completed"
    finally:
        gw.hold_hedge.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_disabled_cap_keeps_hedge_failure_interlock(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "3500")
    t.request = t.request.model_copy(update={"max_unhedged_usdt": None})
    gw.fail_hedge = True
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    first_failure = next(i for i, r in enumerate(gw.requests) if r.side == OrderSide.BUY)
    assert all(r.side != OrderSide.SELL for r in gw.requests[first_failure + 1 :])
    assert t.hedge_failed and t.control == "pause" and snap["status"] == "reconciling"
    assert engine.reconcile_blocked
    await engine.shutdown()


@pytest.mark.asyncio
async def test_disabled_cap_does_not_bypass_v2_admission(tmp_path):
    engine, gw, t, risk = await setup(tmp_path, "3500")
    t.request = t.request.model_copy(update={"max_unhedged_usdt": None})

    async def reject(task, budget, *args):
        if budget > 500:
            raise ValueError("V2 保证金不允许继续加码")

    risk.authorize = reject
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "paused" and "V2" in snap["failure_reason"]
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == [
        D(500)
    ]
    assert gw.spot + gw.perp == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_books_refreshed_after_every_slow_re_admission(tmp_path, monkeypatch):
    from funding_arb.core.types import now_ms

    engine, gw, t, risk = await setup(tmp_path, "396")
    clock = [now_ms()]
    monkeypatch.setattr("funding_arb.execution.market_snipe.now_ms", lambda: clock[0])
    get_book = gw.get_cached_orderbook

    def cached(*args, **kwargs):
        return replace(get_book(*args, **kwargs), ts_ms=clock[0])

    gw.get_cached_orderbook = cached
    prepared = []

    async def prepare(task):
        prepared.append(True)
        task.entry_fee_rate = D(".001")
        task.set_phase("读取官方资料")

    async def authorize(task, budget, *args):
        risk.budgets.append(budget)
        assert prepared, "Read official fee before capturing an admission book"
        clock[0] += 2000
        gw.price = D(99)  # Moving 1% requires another admission, not a stale-book stop.

    def validate(task, spot, perp):
        assert all(0 <= clock[0] - b.ts_ms <= 1500 for b in (spot, perp)), (
            "old admission book reused"
        )

    risk.prepare, risk.authorize, risk.validate_entry = prepare, authorize, validate
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed", snap
    assert len(risk.budgets) == 2
    assert len([r for r in gw.requests if r.side == OrderSide.SELL]) == 1
    assert gw.spot == -4 and gw.perp == 4
    await engine.shutdown()


@pytest.mark.asyncio
async def test_official_fee_collected_before_first_book_avoids_duplicate_admission(tmp_path):
    engine, gw, t, risk = await setup(tmp_path, "500")

    async def prepare(task):
        task.entry_fee_rate = D(".001")

    async def authorize(task, budget, *args):
        risk.budgets.append(budget)
        task.entry_fee_rate = D(".001")

    risk.prepare, risk.authorize = prepare, authorize
    await engine.control(t.task_id, "start")
    assert (await finish_task(engine, t))["status"] == "completed"
    assert risk.budgets == [D(500)]
    await engine.shutdown()


@pytest.mark.asyncio
async def test_collected_frame_cache_never_extends_v2_twenty_second_freshness(
    tmp_path, monkeypatch
):
    from unittest.mock import AsyncMock

    from funding_arb.core.types import now_ms
    from funding_arb.risk.market_snipe import MarketSnipeRisk

    engine, gw, t, _ = await setup(tmp_path, "500")
    t.gw = gw
    risk = MarketSnipeRisk(
        gate=SimpleNamespace(v2_risk_ledger=None),
        reservations=None,
        risk_config_provider=lambda: None,
    )
    stamp = now_ms()
    old = SimpleNamespace(ts_ms=stamp - 12000, balance_ts=stamp - 12000)
    risk._frames[t.task_id] = (old, D(1), D(0), stamp)
    read = AsyncMock(return_value=(SimpleNamespace(ts_ms=stamp, balance_ts=stamp, loan_quota=None), D(1)))
    monkeypatch.setattr("funding_arb.risk.market_snipe.read_frame", read)
    gw.get_funding_snapshot = AsyncMock(
        return_value=SimpleNamespace(funding_rate=D("-.001"), interval_hours=D(2))
    )
    assert (await risk._frame(t))[0] is old
    assert not read.await_count
    old.ts_ms = stamp - 21000
    assert (await risk._frame(t))[0] is not old
    assert read.await_count == 1
    await engine.shutdown()


@pytest.mark.asyncio
async def test_stop_during_preparation_stays_stopped_and_never_posts(tmp_path):
    engine, gw, t, risk = await setup(tmp_path, "500")
    entered, released = asyncio.Event(), asyncio.Event()

    async def prepare(task):
        task.set_phase("读取官方账户资料")
        entered.set()
        await released.wait()

    risk.prepare = prepare
    await engine.control(t.task_id, "start")
    await asyncio.wait_for(entered.wait(), 1)
    assert t.snapshot()["preparation_stage"] == "读取官方账户资料"
    await engine.control(t.task_id, "stop")
    released.set()
    snap = await finish_task(engine, t)
    assert snap["control"] == "stop" and snap["status"] == "stopped"
    assert not gw.requests
    await engine.shutdown()


@pytest.mark.parametrize(
    "message,expected",
    [
        (
            "Your order failed because it requires borrowing UMA, and the platform’s loan quota is insufficient.",
            True,
        ),
        (
            "Your order failed because it requires borrowing UMA, and the platform's loan quota is insufficient.",
            True,
        ),
        ("平台借贷额度不足", True),
        (
            "Your order failed because it requires borrowing UMA, and the account’s loan quota is insufficient.",
            False,
        ),
        ("Your loan quota is insufficient.", False),
    ],
)
def test_real_okx_platform_quota_message_is_distinct_from_account_limits(message, expected):
    assert inventory_exhausted(GatewayError(message, code="51008")) is expected
    assert not inventory_exhausted(GatewayError(message, code="51008", outcome_unknown=True))


@pytest.mark.asyncio
async def test_real_platform_quota_rejection_retries_and_completes(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1800")
    gw.fail_spot_at[1] = GatewayError(
        "Your order failed because it requires borrowing UMA, and the platform’s loan quota is insufficient.",
        code="51008",
    )
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed"
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(
        map(D, [500, 500, 1000, 300])
    )
    assert gw.spot + gw.perp == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_market_frame_collects_currencies_concurrently_without_dropping_any(tmp_path):
    from test_okx_v2_non_margin_coin import _gateway

    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import read_frame

    calls = []
    gw = _gateway(["SOL", "VVV"], calls)
    raw_get = gw.http.get
    old_meta = gw.get_instrument_meta
    fee_calls = []
    discount_calls = []
    entered = set()
    both = asyncio.Event()

    async def meta(symbol, kind):
        m = await old_meta(symbol, kind)
        return replace(m, symbol=symbol, base_ccy=symbol.split("-")[0])

    gw.get_instrument_meta = meta

    async def get(path, params=None, auth=False):
        params = params or {}
        p = path.removeprefix("/api/v5/")
        if p == "account/trade-fee":
            fee_calls.append(dict(params))
            if "instId" not in params and "instFamily" not in params:
                return [{"feeGroup": [{"taker": "-0.002"}, {"taker": "-0.0005"}]}]
        if p == "public/discount-rate-interest-free-quota":
            discount_calls.append(dict(params))
        if p == "public/position-tiers":
            ccy = params.get("ccy") or params["instFamily"].split("-")[0]
            entered.add(ccy)
            if len(entered) == 2:
                both.set()
            await asyncio.wait_for(both.wait(), 1)
            return [
                {
                    "tier": "1",
                    "minSz": "0",
                    "maxSz": "1000000",
                    "mmr": "0.02",
                    "imr": "0.1",
                    "maxLever": "10",
                }
            ]
        if p == "account/leverage-info":
            return [{"lever": "10"}]
        if p == "account/interest-limits":
            return [
                {
                    "records": [
                        {
                            "ccy": params["ccy"],
                            "rate": "0.0001",
                            "loanQuota": "10000",
                            "usedLmt": "0",
                            "surplusLmt": "5000",
                        }
                    ]
                }
            ]
        rows = await raw_get(path, params, auth)
        if p == "account/balance":
            rows[0]["details"].append(
                {
                    "ccy": "SOL",
                    "eq": "1",
                    "cashBal": "1",
                    "availBal": "1",
                    "liab": "0",
                    "interest": "0",
                }
            )
        if p == "public/discount-rate-interest-free-quota":
            if "ccy" in params:
                rows[0]["ccy"] = params["ccy"]
            else:
                rows = [{**rows[0], "ccy": ccy} for ccy in ["SOL", "VVV"]]
        if p == "public/instruments" and params.get("instType") == "SWAP":
            rows[0]["ctValCcy"] = params["instId"].split("-")[0]
        return rows

    gw.http.get = get
    f, _ = await read_frame(gw, "VVV", ArbDirection.NEGATIVE, D(20), market_snipe=True)
    assert entered == {"VVV", "SOL"}
    assert [c.symbol for c in f.coins] == ["SOL", "VVV"]
    assert f.borrow_cap == D(5000) * 25 and f.exchange_cap > 0
    assert len(fee_calls) == 4 and discount_calls == [{}]
    assert next(c for c in f.coins if c.symbol == "VVV").fee == D(".001")
    assert next(c for c in f.coins if c.symbol == "SOL").fee == D(".002")


@pytest.mark.asyncio
async def test_rule_reads_have_dedicated_safe_budgets_and_no_trade_cooldown(monkeypatch):
    from funding_arb.gateways.okx.rate_limiter import (
        OKX_RATE_LIMIT_RULES,
        OkxRateLimiter,
        classify_okx_endpoint_bucket,
    )

    expected = {
        "/api/v5/account/trade-fee": "trade_fee",
        "/api/v5/account/leverage-info": "leverage_info",
        "/api/v5/public/position-tiers": "position_tiers",
        "/api/v5/public/discount-rate-interest-free-quota": "discount_rate",
    }
    for endpoint, bucket in expected.items():
        assert classify_okx_endpoint_bucket("GET", endpoint) == bucket
    assert OKX_RATE_LIMIT_RULES["trade_fee"].max_requests <= 5
    assert OKX_RATE_LIMIT_RULES["position_tiers"].max_requests <= 10
    clock = [0.0]
    waits = []

    async def sleep(delay):
        waits.append(delay)
        clock[0] += delay

    monkeypatch.setattr("funding_arb.gateways.okx.rate_limiter.asyncio.sleep", sleep)
    limiter = OkxRateLimiter(clock=lambda: clock[0], jitter_ratio=0)
    for _ in range(5):
        await limiter.acquire("trade_fee", "uid:1")
    assert waits and sum(waits) >= 2
    await limiter.record_rate_limit("trade_fee", "uid:1")
    assert limiter.current_cooldown_sec("trade_write", "uid:1") == 0
    assert limiter.current_cooldown_sec("order_read", "uid:1") == 0


def test_wider_slippage_does_not_inflate_fixed_budget_depth_requirement():
    bids = (PriceLevel(D(100), D(4)), PriceLevel(D(99), D(2)))
    from funding_arb.execution.market_snipe import InsufficientDepth

    with pytest.raises(InsufficientDepth):
        MarketSnipeEngine.quote_sell_depth(bids, D(500), D(50))
    results = [MarketSnipeEngine.quote_sell_depth(bids, D(500), D(s)) for s in [100, 150, 200]]
    assert results[0] == results[1] == results[2]
    assert results[0][0] == D(4) + D(100) / D(99)


@pytest.mark.asyncio
async def test_risk_slippage_buffer_is_not_required_as_extra_market_liquidity(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500", max_slippage_bps=D(150))
    original = gw.get_cached_orderbook

    def exact(*args, **kwargs):
        b = original(*args, **kwargs)
        return replace(
            b, bids=(PriceLevel(D(100), D("5.01")),), asks=(PriceLevel(D(100), D("5.01")),)
        )

    gw.get_cached_orderbook = exact
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed", snap
    assert gw.spot == -5 and gw.perp == 5 and len(gw.requests) == 2
    await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("full_enough", [True, False])
async def test_shallow_ws_depth_falls_back_to_full_book_before_rejecting(tmp_path, full_enough):
    engine, gw, t, _ = await setup(tmp_path, "500", max_slippage_bps=D(150))
    original = gw.get_cached_orderbook
    calls = []

    def shallow(*args, **kwargs):
        b = original(*args, **kwargs)
        return replace(
            b,
            bids=tuple(PriceLevel(D(100), D(".2")) for _ in range(5)),
            asks=tuple(PriceLevel(D(100), D(".2")) for _ in range(5)),
        )

    async def deep(symbol, kind, depth=20):
        calls.append((symbol, depth))
        b = original(symbol, kind)
        levels = tuple(PriceLevel(D(100), D(".2") if full_enough else D(".01")) for _ in range(100))
        return replace(b, bids=levels, asks=levels)

    gw.get_cached_orderbook, gw.get_orderbook = shallow, deep
    await engine.control(t.task_id, "start")
    if not full_enough:
        for _ in range(100):
            if t.depth_wait_count >= 2:
                break
            await asyncio.sleep(0.005)
        assert t.status == "waiting_depth" and t.control == "run" and t.depth_wait_count >= 2
        await engine.control(t.task_id, "pause")
    snap = await finish_task(engine, t)
    assert len(calls) >= 2 and all(depth == 400 for _, depth in calls)
    if full_enough:
        assert snap["status"] == "completed", snap
        assert gw.spot + gw.perp == 0 and len(gw.requests) == 2
    else:
        assert snap["status"] == "paused" and "现货卖出 500 U" in snap["failure_reason"]
        assert not gw.requests and t.spot_notional == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_two_coin_market_reservations_share_margin_not_symbol_order_caps(tmp_path):
    from test_risk_v2 import coin, frame

    from funding_arb.core.enums import ArbDirection
    from funding_arb.core.types import now_ms
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )
    from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk
    from funding_arb.risk.v2 import Evaluator, RiskPolicy

    ledger = RiskLedger(tmp_path / "two-coin-risk.sqlite")
    ledger.save(RiskPolicy(concentration_pct=100))
    cfg = GlobalRiskConfig()
    reservations = CapitalReservationManager()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)
    engine, gw, first, _ = await setup(tmp_path, "1800")
    second_snap = await engine.create(MarketSnipeRequest(ccy="ETH", target_notional_usdt=D(1800)))
    second = engine.tasks[second_snap["task_id"]]
    first.gw = second.gw = gw

    async def markets():
        return ["SOL-USDT", "ETH-USDT"]

    gw.list_usdt_margin_markets = markets
    coins = tuple(
        replace(coin(s, "0"), funding_apr=D(-300), borrow_apr=D(5)) for s in ["SOL", "ETH"]
    )
    f = replace(
        frame(),
        equity=D(100000),
        available=D(95000),
        imr=D(5000),
        mmr=D(1000),
        mm=D(100),
        coins=coins,
        ts_ms=now_ms(),
        balance_ts=now_ms(),
        borrow_cap=D(1000000),
        book_cap=D(1000),
        exchange_cap=D(1000),
        free_cash=D(95000),
        minimum_usd=D(3),
        step_usd=D(3),
        swap_max_size_usd=D(1000000),
        order_size_cap_usd=D(1000),
    )
    try:
        for t in [first, second]:
            risk._frames[t.task_id] = (f, D(1), D(0))
            await risk.usual_borrow.ready(gw, t.ccy)
            await risk.past_market.ready(gw, t.perp_symbol)
            await risk.authorize(t, D(500), D(520), D(100), D(100))
        # Per-batch dynamic in-flight reservations hold only the active batch (500 + 500 = 1000),
        # while coin exclusivity prevents duplicate tasks on the same coin.
        assert ledger.other_reserved_usd() == 1000
        assert await reservations.reserved_for_task(first.task_id) == 500
        assert await reservations.reserved_for_task(second.task_id) == 500
        ev = Evaluator(f, first.ccy, ArbDirection.NEGATIVE, ledger.snapshot()["policy"])
        unreserved = ev.report(D(0), now_ms())
        with_marginal = ev.report(
            D(0),
            now_ms(),
            other_inflight_imr_usd=D("10000"),
            other_inflight_mmr_usd=D("2000"),
        )
        assert with_marginal["max_open"] < unreserved["max_open"]
        # The symbol's own native single-order cap still applies to each batch.
        await risk.authorize(first, D(1000), D(1040), D(100), D(100))
        with pytest.raises(AdmissionDenied, match="单笔交易限额"):
            await risk.authorize(first, D(1001), D(1041), D(100), D(100))
        assert ledger.other_reserved_usd() == 1500
    finally:
        for t in [first, second]:
            ledger.release(t.task_id, now_ms())
            ledger.unlock_executor(t.task_id)
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("revoke", [False, True])
@pytest.mark.parametrize("thin_first", [False, True])
async def test_startup_allowance_survives_hours_of_retries_without_account_resampling(
    tmp_path, monkeypatch, revoke, thin_first
):
    from unittest.mock import AsyncMock

    from test_risk_v2 import coin, frame

    from funding_arb.core.types import now_ms
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )
    from funding_arb.risk.ledger import RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk
    from funding_arb.risk.v2 import RiskPolicy

    engine, gw, t, _ = await setup(tmp_path, "1800")
    t.request = t.request.model_copy(update={"max_unhedged_usdt": None})
    ledger = RiskLedger(tmp_path / "startup-risk.sqlite")
    ledger.save(RiskPolicy(concentration_pct=100))
    cfg = GlobalRiskConfig()
    reservations = CapitalReservationManager()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    gate.evaluate_open_risk = AsyncMock(wraps=gate.evaluate_open_risk)
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)
    engine.risk = risk
    clock = [now_ms()]
    monkeypatch.setattr("funding_arb.risk.market_snipe.now_ms", lambda: clock[0])
    monkeypatch.setattr("funding_arb.risk.admission.now_ms", lambda: clock[0])
    monkeypatch.setattr("funding_arb.execution.market_snipe.now_ms", lambda: clock[0])
    book = gw.get_cached_orderbook

    def cached(*args, **kwargs):
        b = replace(book(*args, **kwargs), ts_ms=clock[0])
        if thin_first and t.depth_wait_count < 2:
            b = replace(b, bids=(PriceLevel(D(100), D(1)),), asks=(PriceLevel(D(100), D(1)),))
        return b

    gw.get_cached_orderbook = cached
    f = replace(
        frame(),
        equity=D(100000),
        available=D(95000),
        imr=D(5000),
        mmr=D(1000),
        mm=D(100),
        coins=(replace(coin("SOL", "0"), funding_apr=D(-300), borrow_apr=D(5)),),
        ts_ms=clock[0],
        balance_ts=clock[0],
        borrow_cap=D(1000000),
        book_cap=D(500),
        exchange_cap=D(1000),
        free_cash=D(95000),
        minimum_usd=D(1),
        swap_max_size_usd=D(1000000),
        order_size_cap_usd=D(1000),
    )

    async def frame_read(*args, **kwargs):
        return replace(f, ts_ms=clock[0], balance_ts=clock[0]), D(1)

    read = AsyncMock(side_effect=frame_read)
    monkeypatch.setattr("funding_arb.risk.market_snipe.read_frame", read)
    gw.get_funding_snapshot = AsyncMock(
        return_value=SimpleNamespace(funding_rate=D("-.001"), interval_hours=D(2))
    )
    gw.get_net_position_base = AsyncMock(wraps=gw.get_net_position_base)
    miss = GatewayError("platform's loan quota is insufficient", code="51008")
    gw.fail_spot_at = {1: miss, 2: miss}
    waits = []

    async def wait(task, milliseconds):
        waits.append(milliseconds)
        # Waiting tasks (waiting_inventory / waiting_depth) hold ZERO in-flight margin reservation
        # while retaining coin exclusivity, so peer coins are never deadlocked.
        assert ledger.other_reserved_usd() == 0
        assert await reservations.reserved_for_task(t.task_id) == 0
        clock[0] += 3600000
        if revoke:
            cfg.pause_new_tasks = True
        await asyncio.sleep(0)

    engine._wait = wait
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    # A pause received during the inventory wait aborts before another account
    # read. Otherwise the hour-old frame must be refreshed before admission.
    assert read.await_count >= (1 if revoke else 2)
    assert gate.evaluate_open_risk.await_count == 0
    if revoke:
        assert snap["status"] == "paused" and "暂停" in snap["failure_reason"]
        assert len(gw.requests) == (0 if thin_first else 1) and t.spot_notional == 0
    else:
        assert len(waits) == (4 if thin_first else 2)
        assert all(0 <= wait <= 100 for wait in waits)
        assert t.depth_wait_count == (2 if thin_first else 0)
        assert snap["status"] == "completed", snap
        assert t.spot_notional == t.hedged_notional == 1800
        assert snap["rates"]["account_check_mode"] == "inflight_batch"
        assert [
            r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL
        ] == list(map(D, [500, 500, 500, 1000, 300]))
        assert gw.spot + gw.perp == 0 and ledger.other_reserved_usd() == 0
    await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("target, milestones", [("400", []), ("1800", [1, 2, 3])])
async def test_progress_alert_every_500_actual_usdt_with_duplicate_partial_fills(
    tmp_path, target, milestones
):
    from unittest.mock import AsyncMock

    engine, gw, t, _ = await setup(tmp_path, target)
    engine.alert = AsyncMock()
    gw.partial_spot = True
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    await asyncio.wait_for(engine._progress_idle.wait(), 2)
    assert snap["status"] == "completed", snap
    progress = [
        c.args for c in engine.alert.await_args_list if c.args[0] == "market_snipe_progress"
    ]
    assert len(progress) == len(milestones)
    for call, step in zip(progress, milestones, strict=True):
        assert f"· {step * 500} USDT ·" in call[1] and t.task_id in call[1]
        assert "现货实际成交累计达到" in call[2] and "未对冲敞口" in call[2]
    rows = (await engine.store.load())["alerts"]
    assert [r["milestone"] for r in rows if r["sent"]] == milestones
    assert t.snapshot()["progress_alert_interval_usdt"] == "500"
    await engine.shutdown()


@pytest.mark.asyncio
async def test_progress_alert_waits_for_real_500_but_not_for_hedge_completion(tmp_path):
    from unittest.mock import AsyncMock

    engine, gw, t, _ = await setup(tmp_path, "500")
    engine.confirmation_timeout_ms = 5000
    engine.alert = AsyncMock()
    gw.partial_spot = True
    gw.hold_hedge.clear()
    first_half, second_half = asyncio.Event(), asyncio.Event()
    fill = gw._fill

    async def partial(req, state, qty, terminal):
        await fill(req, state, qty, terminal)
        if req.side == OrderSide.SELL and not terminal:
            first_half.set()
            await second_half.wait()

    gw._fill = partial
    await engine.control(t.task_id, "start")
    await asyncio.wait_for(first_half.wait(), 2)
    assert t.spot_notional == 250 and not any(c.args[0] == 'market_snipe_progress' for c in engine.alert.await_args_list)
    second_half.set()
    for _ in range(100):
        if any(c.args[0] == "market_snipe_progress" for c in engine.alert.await_args_list):
            break
        await asyncio.sleep(0.005)
    assert sum(c.args[0] == 'market_snipe_progress' for c in engine.alert.await_args_list) == 1
    assert t.spot_notional == 500 and t.acc.gross_taker_filled_base == 0
    gw.hold_hedge.set()
    assert (await finish_task(engine, t))["status"] == "completed"
    await engine.shutdown()


@pytest.mark.asyncio
async def test_slow_progress_sender_never_blocks_doubling_or_hedging(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1800")
    sending, release = asyncio.Event(), asyncio.Event()
    messages = []

    async def alert(event, title, detail):
        if event == "market_snipe_progress":
            sending.set()
            await release.wait()
            messages.append(title)

    engine.alert = alert
    await engine.control(t.task_id, "start")
    await asyncio.wait_for(sending.wait(), 2)
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed" and gw.spot + gw.perp == 0
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(
        map(D, [500, 1000, 300])
    )
    assert not messages and not engine._progress_idle.is_set()
    release.set()
    await asyncio.wait_for(engine._progress_idle.wait(), 2)
    assert len(messages) == 3
    await engine.shutdown()


@pytest.mark.asyncio
async def test_sent_progress_survives_restart_without_duplicate_500_alert(tmp_path):
    from unittest.mock import AsyncMock

    engine, gw, t, _ = await setup(tmp_path, "1800")
    engine.alert = AsyncMock()
    gw.hold_spot.clear()
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if gw.requests:
            break
        await asyncio.sleep(0.005)
    await engine.control(t.task_id, "pause")
    gw.hold_spot.set()
    await finish_task(engine, t)
    await asyncio.wait_for(engine._progress_idle.wait(), 2)
    assert t.spot_notional == 500 and sum(c.args[0] == 'market_snipe_progress' for c in engine.alert.await_args_list) == 1
    await engine.shutdown()
    alert = AsyncMock()
    second = MarketSnipeEngine(
        store=engine.store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk=FakeRisk(),
        alert=alert,
        confirmation_timeout_ms=400,
    )
    await second.initialize()
    restored = second.tasks[t.task_id]
    assert restored.progress_alert_milestone == 1 and alert.await_count == 0
    await second.control(t.task_id, "resume")
    assert (await finish_task(second, restored))["status"] == "completed"
    await asyncio.wait_for(second._progress_idle.wait(), 2)
    progress = [c.args for c in alert.await_args_list if c.args[0] == "market_snipe_progress"]
    assert len(progress) == 2 and all("· 500 USDT ·" not in c[1] for c in progress)
    assert [r["milestone"] for r in (await second.store.load())["alerts"] if r["sent"]] == [1, 2, 3]
    await second.shutdown()


@pytest.mark.asyncio
async def test_progress_alerts_for_two_coins_do_not_share_cooldown(tmp_path):
    from unittest.mock import AsyncMock

    from funding_arb.monitor.alerts_v2 import ArbitrageAlertDispatcher

    engine, gw, t, _ = await setup(tmp_path, "500")
    other = await engine.create(
        MarketSnipeRequest(task_id="msother123456", ccy="ETH", target_notional_usdt=D(500))
    )

    async def markets():
        return {"SOL-USDT", "ETH-USDT"}

    gw.list_usdt_margin_markets = markets
    notifier = SimpleNamespace(send_alert=AsyncMock())
    dispatcher = ArbitrageAlertDispatcher(notifier)

    async def alert(event, title, detail):
        await dispatcher.notify_event(event, title, detail)

    engine.alert = alert
    await engine.control(t.task_id, "start")
    await engine.control(other["task_id"], "start")
    await asyncio.gather(t.runner, engine.tasks[other["task_id"]].runner)
    await asyncio.wait_for(engine._progress_idle.wait(), 2)
    titles = [
        c.kwargs["title"]
        for c in notifier.send_alert.await_args_list
        if c.kwargs["title"].startswith("抢币成交")
    ]
    assert len(titles) == 2 and any("SOL" in x for x in titles) and any("ETH" in x for x in titles)
    await engine.shutdown()


@pytest.mark.asyncio
async def test_pending_progress_outbox_is_recovered_after_restart(tmp_path):
    from unittest.mock import AsyncMock

    engine, gw, t, _ = await setup(tmp_path, "500")
    await engine.control(t.task_id, "start")
    assert (await finish_task(engine, t))["status"] == "completed"
    await engine.shutdown()
    # Simulate a crash after the durable pending alert, before sending it.
    payload = dict(
        event="market_snipe_progress",
        title="pending SOL 500",
        detail="durable actual fill evidence",
    )
    await engine.store.queue_progress_alert(t.task_id, 1, payload)
    alert = AsyncMock()
    second = MarketSnipeEngine(
        store=engine.store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk=FakeRisk(),
        alert=alert,
    )
    await second.initialize()
    await asyncio.wait_for(second._progress_idle.wait(), 2)
    assert alert.await_count == 1
    assert alert.await_args.args == (payload["event"], payload["title"], payload["detail"])
    assert (await second.store.load())["alerts"][0]["sent"] is True
    assert not second.tasks[t.task_id].runner
    await second.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("native_margin", [False, True])
async def test_okx_cross_margin_fill_audit_falls_back_to_exact_spot_order(native_margin):
    from unittest.mock import AsyncMock

    from funding_arb.config.schema import ExchangeConfig
    from funding_arb.gateways.okx.gateway import OkxExchangeGateway

    gw = OkxExchangeGateway(
        ExchangeConfig(), ExchangeCredentials("k", "s", "p", simulated=True), AsyncEventBus()
    )
    meta = InstrumentMeta(
        VenueId.OKX,
        "APE-USDT",
        InstrumentType.MARGIN,
        "APE",
        "USDT",
        D(".00001"),
        D(".000001"),
        D(".000001"),
    )
    gw.get_instrument_meta = AsyncMock(return_value=meta)
    rows = [
        dict(
            instType="MARGIN" if native_margin else "SPOT",
            instId="APE-USDT",
            ordId="original-order",
            clOrdId="original-client",
            tradeId=str(i),
            side="sell",
            fillSz=str(q),
            fillPx=".05",
            fee="-.001",
            feeCcy="USDT",
        )
        for i, q in enumerate([D("3000.123456"), D("7000.654321")])
    ]
    calls = []

    async def get(path, params=None, auth=False):
        assert path == "/api/v5/trade/fills" and auth
        assert params["ordId"] == "original-order" and params["instId"] == "APE-USDT"
        calls.append(params["instType"])
        return rows if native_margin or params["instType"] == "SPOT" else []

    gw.http.get = get
    try:
        fills = await gw.get_order_fills(
            "APE-USDT",
            InstrumentType.MARGIN,
            exchange_order_id="original-order",
            client_order_id="original-client",
        )
        assert calls == (["MARGIN"] if native_margin else ["MARGIN", "SPOT"])
        assert sum((f.fill_qty_base for f in fills), D(0)) == D("10000.777777")
        assert all(
            f.inst_type == InstrumentType.MARGIN and f.exchange_order_id == "original-order"
            for f in fills
        )
    finally:
        await gw.close()


@pytest.mark.asyncio
async def test_resume_finishes_original_fill_audit_before_new_entry_admission(tmp_path):
    import json
    import sqlite3

    engine, gw, t, _ = await setup(tmp_path, "1500")
    gw.hold_spot.clear()
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if gw.requests:
            break
        await asyncio.sleep(0.005)
    await engine.control(t.task_id, "pause")
    gw.hold_spot.set()
    await finish_task(engine, t)
    await engine.shutdown()
    with sqlite3.connect(engine.store.path) as db:
        for cid, payload in db.execute(
            "SELECT client_id,payload FROM market_snipe_orders"
        ).fetchall():
            o = json.loads(payload)
            if o["request"]["side"] == "sell":
                o["audited"] = False
                db.execute(
                    "UPDATE market_snipe_orders SET payload=? WHERE client_id=?",
                    (json.dumps(o), cid),
                )
                for key, raw in db.execute(
                    "SELECT fill_key,payload FROM market_snipe_fills"
                ).fetchall():
                    if json.loads(raw)["fill"]["client_order_id"] == cid:
                        db.execute("DELETE FROM market_snipe_fills WHERE fill_key=?", (key,))
    entered, release = asyncio.Event(), asyncio.Event()
    original = gw.get_order_fills

    async def fills(*args, **kwargs):
        entered.set()
        await release.wait()
        return await original(*args, **kwargs)

    gw.get_order_fills = fills
    risk = FakeRisk()
    second = MarketSnipeEngine(
        store=engine.store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk=risk,
        confirmation_timeout_ms=400,
    )
    await second.initialize()
    count = len(gw.requests)
    await second.control(t.task_id, "resume")
    await asyncio.wait_for(entered.wait(), 2)
    assert not risk.budgets and len(gw.requests) == count
    release.set()
    assert (await finish_task(second, second.tasks[t.task_id]))["status"] == "completed"
    assert risk.budgets == [D(1000)]
    await second.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("unexplained", ["0", ".01", ".11"])
async def test_finish_recognizes_only_exact_official_capitalized_interest(tmp_path, unexplained):
    """One USDT more is no open position. Eleven are one order, and hold up every entry."""
    from unittest.mock import AsyncMock

    from funding_arb.core.types import now_ms
    from funding_arb.risk.ledger import AdmissionDenied
    from funding_arb.risk.market_snipe import MarketSnipeRisk

    engine, gw, t, _ = await setup(tmp_path, "500")
    await engine.control(t.task_id, "start")
    await finish_task(engine, t)
    assert gw.spot == -5 and gw.perp == 5
    t.spot_meta = replace(t.spot_meta, lot_size=D(".000001"))
    gw.spot -= D(".002") + D(unexplained)
    gw.get_interest_accrued = AsyncMock(
        return_value=[
            dict(
                ccy="SOL",
                type="2",
                mgnMode="cross",
                instId="",
                ts=str(now_ms()),
                interest=".002",
                liab="5",
            ),
            dict(
                ccy="ETH",
                type="2",
                mgnMode="cross",
                instId="",
                ts=str(now_ms()),
                interest="99",
                liab="5",
            ),
        ]
    )
    res = SimpleNamespace(release=AsyncMock())
    risk = MarketSnipeRisk(
        gate=SimpleNamespace(v2_risk_ledger=None),
        reservations=res,
        risk_config_provider=lambda: None,
    )
    if unexplained == ".11":
        with pytest.raises(AdmissionDenied, match="永续比现货少 0.112 SOL"):
            await risk.finish(t)
        assert not res.release.await_count and t.reconciled_interest_base == 0
        assert (t.baseline_spot, t.baseline_perp) == (0, 0)
    else:
        await risk.finish(t)
        assert res.release.await_count == 1
        booked, base = (D(".002"), 0) if unexplained == "0" else (0, D("-.012"))
        assert t.reconciled_interest_base == booked and t.baseline_spot == base
        assert t.acc.confirmed_net_exposure_base == 0 and len(gw.requests) == 2
        assert D(t.snapshot()["reconciled_interest_base"]) == booked
    await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("short_quote", [False, True])
async def test_normal_unexecutable_tail_completes_with_real_values_and_notification(
    tmp_path, short_quote
):
    from unittest.mock import AsyncMock

    from funding_arb.risk.market_snipe import MarketSnipeRisk

    engine, gw, t, risk = await setup(tmp_path, "500")
    engine.alert = AsyncMock()
    real = MarketSnipeRisk(
        gate=SimpleNamespace(v2_risk_ledger=None),
        reservations=SimpleNamespace(release=AsyncMock()),
        risk_config_provider=lambda: None,
    )
    risk.finish = real.finish
    fill = gw._fill

    async def rounded(req, state, qty, terminal):
        if req.side == OrderSide.SELL:
            before = gw.price
            gw.price = D(100) if short_quote else D(101)
            qty = (
                req.market_quote_notional_usdt - (D(".00001") if short_quote else D(0))
            ) / gw.price
            try:
                await fill(req, state, qty, terminal)
            finally:
                gw.price = before
        else:
            await fill(req, state, qty, terminal)

    gw._fill = rounded
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    await asyncio.wait_for(engine._progress_idle.wait(), 2)
    assert snap["status"] == "completed" and snap["completed_with_dust"], snap
    assert D(snap["completed_notional_usdt"]) < 500 and D(snap["remaining_notional_usdt"]) > 0
    assert snap["next_batch_usdt"] == "0" and "真实剩余目标" in snap["completion_note"]
    assert not engine.reconcile_blocked and real.reservations.release.await_count == 1
    assert sum(r.side == OrderSide.SELL for r in gw.requests) == 1
    completed = [
        c.args for c in engine.alert.await_args_list if c.args[0] == "market_snipe_completed"
    ]
    assert len(completed) == 1 and "最小交易粒度正常完成" in completed[0][2]
    await engine.shutdown()
    second = MarketSnipeEngine(
        store=engine.store, gateway_provider=lambda: asyncio.sleep(0, result=gw), risk=FakeRisk()
    )
    await second.initialize()
    restored = second.tasks[t.task_id]
    assert (
        restored.status == "completed"
        and restored.completed_with_dust
        and restored.completion_note == t.completion_note
    )
    assert (
        restored.spot_notional == t.spot_notional
        and restored.acc.confirmed_net_exposure_base == t.acc.confirmed_net_exposure_base
    )
    with pytest.raises(ValueError, match="已结束"):
        await second.control(t.task_id, "resume")
    await second.shutdown()


@pytest.mark.asyncio
async def test_initial_target_below_minimum_is_not_successful_dust_completion(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, ".00001")
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "paused" and not snap["completed_with_dust"] and not gw.requests
    await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("cause", ["reconcile", "manual"])
async def test_dust_cannot_hide_reconciliation_failure_or_manual_pause(tmp_path, cause):
    from funding_arb.execution.market_snipe import MinimumSizeRemainder

    engine, gw, t, risk = await setup(tmp_path / cause, "500")
    admit = engine._admit_batch

    async def tail(task, budget):
        if task.spot_notional > 0:
            if cause == "manual":
                await engine.control(task.task_id, "pause")
            raise MinimumSizeRemainder("test tiny tail")
        return await admit(task, budget)

    engine._admit_batch = tail
    fill = gw._fill

    async def rounded(req, state, qty, terminal):
        if req.side == OrderSide.SELL:
            qty = (req.market_quote_notional_usdt - D(".00001")) / gw.price
        await fill(req, state, qty, terminal)

    gw._fill = rounded
    if cause == "reconcile":

        async def reject(task):
            raise ValueError("position mismatch")

        risk.finish = reject
    else:

        async def matched(task):
            pass

        risk.finish = matched
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] in ["reconciling", "paused"] and not snap["completed_with_dust"]
    assert sum(r.side == OrderSide.SELL for r in gw.requests) == 1
    await engine.shutdown()


@pytest.mark.asyncio
async def test_executable_remaining_target_cannot_be_marked_complete(tmp_path):
    from funding_arb.execution.market_snipe import MinimumSizeRemainder

    engine, gw, t, _ = await setup(tmp_path, "1500")
    admit = engine._admit_batch

    async def tail(task, budget):
        if task.spot_notional > 0:
            raise MinimumSizeRemainder("not actually dust")
        return await admit(task, budget)

    engine._admit_batch = tail
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "paused" and not snap["completed_with_dust"]
    assert t.spot_notional == 500 and D(snap["remaining_notional_usdt"]) == 1000
    await engine.shutdown()


@pytest.mark.asyncio
async def test_unknown_price_cannot_make_executable_exposure_look_like_dust():
    from unittest.mock import AsyncMock

    from funding_arb.risk.ledger import AdmissionDenied
    from funding_arb.risk.market_snipe import MarketSnipeRisk

    meta = InstrumentMeta(
        VenueId.OKX,
        "SOL-USDT-SWAP",
        InstrumentType.PERP,
        "SOL",
        "USDT",
        D(".01"),
        D(".1"),
        D(".1"),
        min_notional=D(1),
    )
    t = SimpleNamespace(
        baseline_spot=D(0),
        baseline_perp=D(0),
        pending=[],
        hedge_failed=False,
        orders={},
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        spot_meta=meta,
        perp_meta=meta,
        ref_price=D(0),
        task_id="mstestunknown",
        ccy="SOL",
        acc=SimpleNamespace(
            in_flight_hedge_qty_base=D(0),
            _maker_signed_base=D(-5),
            _taker_signed_base=D("4.8"),
            confirmed_net_exposure_base=D("-.2"),
        ),
        gw=SimpleNamespace(get_net_position_base=AsyncMock(side_effect=[D(-5), D("4.8")])),
    )
    reservations = SimpleNamespace(release=AsyncMock())
    risk = MarketSnipeRisk(
        gate=SimpleNamespace(v2_risk_ledger=None),
        reservations=reservations,
        risk_config_provider=lambda: None,
    )
    with pytest.raises(AdmissionDenied, match="仍有可执行的未对冲敞口"):
        await risk.finish(t)
    assert not reservations.release.await_count


@pytest.mark.asyncio
async def test_depth_wait_preserves_doubled_batch_and_resumes_automatically(tmp_path):
    from funding_arb.execution.market_snipe import InsufficientDepth

    engine, gw, t, _ = await setup(tmp_path, "3500")
    liquid = engine._liquid_books
    waits = []

    async def books(task, *, budget=None, hedge_qty=None):
        if budget == 1000 and len(waits) < 2:
            raise InsufficientDepth("temporary thin depth")
        return await liquid(task, budget=budget, hedge_qty=hedge_qty)

    async def wait(task, milliseconds):
        assert task.status == "waiting_depth" and task.control == "run"
        assert task.current_batch == task.next_batch == 1000
        assert task.next_retry_ts_ms is not None
        waits.append(milliseconds)
        await asyncio.sleep(0)

    engine._liquid_books = books
    engine._wait = wait
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed" and len(waits) == 2 and snap["depth_wait_count"] == 2
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(
        map(D, [500, 1000, 2000])
    )
    assert gw.spot + gw.perp == 0 and t.next_retry_ts_ms is None
    await engine.shutdown()


@pytest.mark.asyncio
async def test_stale_public_books_wait_for_fresh_quotes_without_pausing_or_sending(tmp_path):
    from funding_arb.core.types import now_ms
    engine, gw, t, _ = await setup(tmp_path, '3500')
    original = gw.get_cached_orderbook
    fresh = False
    waits = []
    def quotes(*args, **kwargs):
        book = original(*args, **kwargs)
        return book if fresh else replace(book, ts_ms=now_ms()-5000)
    async def wait(task, milliseconds):
        nonlocal fresh
        assert task.status == 'waiting_depth' and task.control == 'run'
        assert task.attempts == 0 and not gw.requests
        assert '盘口过期' in task.error
        waits.append(milliseconds)
        fresh = True
        await asyncio.sleep(0)
    gw.get_cached_orderbook = quotes
    engine._wait = wait
    try:
        await engine.control(t.task_id, 'start')
        snap = await finish_task(engine, t)
        assert snap['status'] == 'completed' and waits == [100]
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(map(D,[500,1000,2000]))
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["pause", "stop"])
async def test_depth_wait_obeys_manual_control_without_sending_orders(tmp_path, action):
    engine, gw, t, _ = await setup(tmp_path, "1800")
    original = gw.get_cached_orderbook

    def thin(*args, **kwargs):
        return replace(
            original(*args, **kwargs),
            bids=(PriceLevel(D(100), D(1)),),
            asks=(PriceLevel(D(100), D(1)),),
        )

    gw.get_cached_orderbook = thin
    await engine.control(t.task_id, "start")
    for _ in range(100):
        if t.depth_wait_count:
            break
        await asyncio.sleep(0.005)
    assert t.status == "waiting_depth" and t.next_retry_ts_ms is not None
    await engine.control(t.task_id, action)
    snap = await finish_task(engine, t)
    assert snap["status"] == ("paused" if action == "pause" else "stopped") and not gw.requests
    assert t.next_retry_ts_ms is None
    await engine.shutdown()


@pytest.mark.asyncio
async def test_hedge_without_depth_is_retried_and_nothing_is_sold_meanwhile(tmp_path):
    from funding_arb.execution.market_snipe import InsufficientDepth

    engine, gw, t, _ = await setup(tmp_path, "1500")
    liquid, missing = engine._liquid_books, True

    async def books(task, *, budget=None, hedge_qty=None):
        if hedge_qty is not None and missing:
            raise InsufficientDepth("hedge depth is insufficient")
        return await liquid(task, budget=budget, hedge_qty=hedge_qty)

    engine._liquid_books = books
    await engine.control(t.task_id, "start")
    async with asyncio.timeout(3):
        while t.hedge_tries < 3:
            await asyncio.sleep(0.005)
    assert t.status == "waiting_hedge" and "hedge depth is insufficient" in t.error
    assert not t.hedge_failed and t.depth_wait_count == 0
    sold = [r.side for r in gw.requests]
    assert set(sold) == {OrderSide.SELL} and len(sold) <= 2  # The second was on its way.
    missing = False
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed" and gw.spot + gw.perp == 0
    await engine.shutdown()


@pytest.mark.asyncio
async def test_unknown_entry_outcome_is_never_retried_as_depth_wait(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    gw.fail_spot_at = {
        1: GatewayError(
            "unknown despite a depth-like code", code="LOCAL_DEPTH_WAIT", outcome_unknown=True
        )
    }
    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "reconciling" and snap["has_unknown_orders"]
    assert len(gw.requests) == 1 and t.depth_wait_count == 0
    await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('mode', ['depth', 'stale'])
async def test_depth_loss_after_http_limiter_is_known_unsent(tmp_path, monkeypatch, mode):
    from unittest.mock import AsyncMock

    from okx_test_transport import OkxMockTransport

    from funding_arb.config.schema import ExchangeConfig
    from funding_arb.gateways.okx.gateway import OkxExchangeGateway

    engine, gw, t, _ = await setup(tmp_path, "500")
    await engine._prepare(t)
    t.control = "run"
    acquired, release = asyncio.Event(), asyncio.Event()

    class Limiter:
        def uid_of(self, api_key):
            return ""

        async def acquire(self, *args, **kwargs):
            acquired.set()
            await release.wait()

        async def record_success(self, *args, **kwargs):
            pass

    wire = []

    def transport(req):
        wire.append(req)
        raise AssertionError("No trade request may reach the wire")

    real = OkxExchangeGateway(
        ExchangeConfig(),
        ExchangeCredentials("k", "s", "p", simulated=True),
        AsyncEventBus(),
        http_transport=OkxMockTransport(transport),
        rate_limiter=Limiter(),
    )
    real.get_instrument_meta = AsyncMock(return_value=t.spot_meta)
    gw.place_order = real.place_order
    original = gw.get_cached_orderbook
    submit = asyncio.create_task(engine._submit(t, spot=True, qty=D(6), budget=D(500)))
    try:
        await asyncio.wait_for(acquired.wait(), 2)

        def thin(*args, **kwargs):
            return replace(
                original(*args, **kwargs),
                bids=(PriceLevel(D(100), D(1)),),
                asks=(PriceLevel(D(100), D(1)),),
            )

        gw.get_cached_orderbook = thin
        if mode == 'stale':
            from funding_arb.execution import market_snipe as market_module
            clock = market_module.now_ms
            monkeypatch.setattr(market_module, 'now_ms', lambda: clock()+5000)
        release.set()
        with pytest.raises(GatewayError) as error:
            await submit
        assert error.value.code == "LOCAL_DEPTH_WAIT" and not error.value.outcome_unknown
        assert (
            not wire
            and not t.pending
            and all(o.rejected and not o.unknown for o in t.orders.values())
        )
    finally:
        release.set()
        await asyncio.gather(submit, return_exceptions=True)
        await real.http.close()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_waiting_depth_still_checks_executable_vwap_basis(tmp_path):
    from funding_arb.risk.global_risk import GlobalRiskConfig
    from funding_arb.risk.ledger import AdmissionDenied
    from funding_arb.risk.market_snipe import MarketSnipeRisk

    engine, gw, t, _ = await setup(tmp_path, "500", max_slippage_bps=D(200))
    cfg = GlobalRiskConfig()
    engine.risk = MarketSnipeRisk(
        gate=SimpleNamespace(v2_risk_ledger=None),
        reservations=None,
        risk_config_provider=lambda: cfg,
    )
    b = gw.get_cached_orderbook(t.spot_symbol, InstrumentType.MARGIN)
    spot = replace(b, bids=(PriceLevel(D(100), D(1)), PriceLevel(D(98), D(100))))
    perp = replace(b, asks=(PriceLevel(D(102), D(100)),))
    # The top-of-book basis is within 3%, but actual 500-U VWAP is not.
    with pytest.raises(AdmissionDenied, match="实际可执行跨腿基差"):
        engine._entry_depth(t, D(500), spot, perp)
    assert not gw.requests
    await engine.shutdown()


@pytest.mark.asyncio
async def test_hedge_failure_interrupts_depth_wait_without_more_spot_orders(tmp_path):
    from funding_arb.execution.market_snipe import InsufficientDepth

    engine, gw, t, _ = await setup(tmp_path, "1500")
    engine.confirmation_timeout_ms = 5000
    gw.hold_hedge.clear()
    liquid = engine._liquid_books

    async def books(task, *, budget=None, hedge_qty=None):
        if budget == 1000:
            raise InsufficientDepth("thin next batch")
        return await liquid(task, budget=budget, hedge_qty=hedge_qty)

    engine._liquid_books = books
    await engine.control(t.task_id, "start")
    for _ in range(200):
        if t.status == "waiting_depth" and any(r.side == OrderSide.BUY for r in gw.requests):
            break
        await asyncio.sleep(0.005)
    assert t.status == "waiting_depth" and t.spot_notional == 500
    engine._fail_hedge(t, "failure while waiting for depth")
    gw.hold_hedge.set()
    snap = await finish_task(engine, t)
    assert snap["control"] == "pause" and snap["status"] == "reconciling"
    assert sum(r.side == OrderSide.SELL for r in gw.requests) == 1 and t.next_retry_ts_ms is None
    await engine.shutdown()


@pytest.mark.asyncio
async def test_known_unsent_depth_wait_preserves_ladder_after_restart(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "1500")
    original = gw.place_order

    async def place(req, **kwargs):
        if req.side == OrderSide.SELL and req.market_quote_notional_usdt == 1000:
            raise GatewayError("known unsent thin book", code="LOCAL_DEPTH_WAIT")
        return await original(req, **kwargs)

    gw.place_order = place
    await engine.control(t.task_id, "start")
    for _ in range(200):
        if t.depth_wait_count:
            break
        await asyncio.sleep(0.005)
    assert t.status == "waiting_depth" and t.next_batch == 1000
    await engine.control(t.task_id, "pause")
    await finish_task(engine, t)
    await engine.shutdown()
    gw.place_order = original
    second = MarketSnipeEngine(
        store=engine.store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk=FakeRisk(),
        confirmation_timeout_ms=400,
    )
    await second.initialize()
    restored = second.tasks[t.task_id]
    assert restored.next_batch == 1000 and restored.depth_wait_count > 0
    await second.control(t.task_id, "resume")
    assert (await finish_task(second, restored))["status"] == "completed"
    assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(
        map(D, [500, 1000])
    )
    await second.shutdown()
