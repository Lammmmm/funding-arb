"""Offline regressions for fast chasing, permanent hard-cap stops and live renewal."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_p0_execution_safety import _SafetyMockGateway, _cfg

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import QuotingConfig
from funding_arb.core.enums import (
    ArbAction, InstrumentType, LegRole, LegType, OrderSide, OrderStatus, TaskState,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError, OrderNotFoundError, PostOnlyRejectedError
from funding_arb.core.types import OrderBookSnapshot, PriceLevel, now_ms
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.state_machine import TaskStateMachine
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.gateways.okx.ws_manager import OkxWsManager
from funding_arb.risk.guards import RuntimeRiskGuard
from funding_arb.risk.ledger import AdmissionDenied
from funding_arb.strategy.quoter import MakerQuoter
from funding_arb.strategy.leg_planner import build_leg_plan


@pytest.fixture
def engine(okx_btc_spot_meta, okx_btc_perp_meta):
    cfg = _cfg(target_base_qty="1", hard_max_unhedged_usdt="2500")
    bus = AsyncEventBus()
    gateway = _SafetyMockGateway(
        cfg.exchange, ExchangeCredentials("", "", "", simulated=True), bus,
        okx_btc_spot_meta, okx_btc_perp_meta,
    )
    gateway.ws = SimpleNamespace(trading_streams_ready=True)
    eng = ArbitrageExecutionEngine(cfg, gateway, bus, emergency_wait_timeout_sec=0)
    eng.fsm = TaskStateMachine(initial=TaskState.RUNNING)
    eng._maker_meta = eng._spot_meta = okx_btc_spot_meta
    eng._taker_meta = eng._perp_meta = okx_btc_perp_meta
    eng._get_ref_price = lambda: D("60000")
    return eng


def admit(eng, *, budget="2000", base="0.03"):
    ledger = SimpleNamespace(
        snapshot=lambda: {"revision": 1}, has_owner=lambda _: True,
        waiting=lambda _: None, clear_wait=lambda _: None,
        event=lambda *args: False, retry=lambda *args: now_ms() + 5000,
    )
    eng._risk_ledger = ledger
    eng._admission_revision = 1
    eng._admitted_until = now_ms() + 25000
    eng._admitted_batch_usdt = D(budget)
    eng._approved_base, eng._approved_step, eng._approved_min = D(base), D("0.0001"), D("0.0001")
    return ledger


@pytest.mark.parametrize("action", [ArbAction.OPEN, ArbAction.CLOSE])
@pytest.mark.parametrize("qty", ["0.04", "0.05"])
def test_fill_hard_cap_bypasses_step_lock_and_permanently_stops(engine, action, qty):
    async def run():
        engine.config.task.action = action
        engine.config.risk.hard_max_unhedged_usdt = D("2400")
        engine.leg_plan = build_leg_plan(engine.config)
        engine.accumulator.taker_side = engine.leg_plan.taker_leg.side
        await engine._place_maker_order(D("60000"), D("0.1"), now_ms())
        if action == ArbAction.OPEN:
            admit(engine)
        cid = engine._active_maker_order.client_order_id
        # A deliberately held quote lock and execution lock must not delay the WS cancel.
        async with engine._step_lock, engine._quote_lock:
            await asyncio.wait_for(engine.gateway.emit_ws_fill(
                cid, D(qty), D("60000"), LegType.SPOT, LegRole.MAKER,
            ), timeout=1)
            assert engine._hard_cap_breached
            await asyncio.wait_for(engine._hard_cap_cancel_job, timeout=1)
            assert cid in engine.gateway.canceled_ids
        transitions = []
        transition = engine._transition_to

        async def track(state, *args, **kwargs):
            transitions.append(state)
            await transition(state, *args, **kwargs)

        engine._transition_to = track
        await engine._step_execution_loop()
        assert transitions == [TaskState.EMERGENCY_UNWIND, TaskState.HALTED]
        count = len(engine.gateway.placed_requests)
        engine.gateway.amend_order = AsyncMock()
        for _ in range(3):
            await engine._manage_maker_quote()
            await engine._place_maker_order(D("60001"), D("0.01"), now_ms())
            await engine._place_maker_order(D("60001"), D("0.01"), now_ms(), force_market=True)
            await engine._amend_or_replace_maker_order(D("60001"), now_ms())
        assert engine._compute_next_slice_qty_base(D("60000")) == 0
        assert len(engine.gateway.placed_requests) == count
        engine.gateway.amend_order.assert_not_awaited()
    asyncio.run(run())


def test_exact_cap_and_projected_cap(engine):
    guard = RuntimeRiskGuard(engine.config.risk)
    assert guard.check_exposure(D("2500")).should_halt
    assert guard.check_exposure(D("0"), confirmed_abs_notional_usdt=D("2500")).should_halt
    assert guard.check_exposure(D("2499"), confirmed_abs_notional_usdt=D("2499")).passed

    async def run():
        # Projected exposure alone can breach even when confirmed is zero.
        engine.accumulator.lock_in_flight_hedge("pending", D("0.05"))
        assert engine._compute_next_slice_qty_base(D("60000")) == 0
        assert engine._hard_cap_breached
        await engine._hard_cap_cancel_job
    asyncio.run(run())


def test_order_watermark_can_trip_without_fill_and_without_book(engine):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.1"), now_ms())
        order = engine._active_maker_order
        engine._get_ref_price = lambda: None
        snapshot = replace(order, filled_qty_base=D("0.05"), avg_fill_price=D("60000"),
                           status=OrderStatus.PARTIALLY_FILLED, updated_ts_ms=now_ms()+1)
        async with engine._step_lock:
            await engine._on_order_state(snapshot)
            assert engine._hard_cap_breached
            await engine._hard_cap_cancel_job
        assert order.client_order_id in engine.gateway.canceled_ids
    asyncio.run(run())


@pytest.mark.parametrize("budget,expected", [("2000", None), ("1790", D("0.0297")), ("1", "cancel")])
def test_v2_amend_is_atomic_within_reserved_budget(engine, budget, expected):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine, budget=budget)
        engine.gateway.amend_order = AsyncMock(side_effect=lambda req: replace(
            engine._active_maker_order, price=req.new_price,
            qty_base=req.new_qty_base or engine._active_maker_order.qty_base,
        ))
        await engine._amend_or_replace_maker_order(D("60100"), now_ms())
        if expected == "cancel":
            engine.gateway.amend_order.assert_not_awaited()
            assert engine.gateway.canceled_ids
        else:
            req = engine.gateway.amend_order.await_args.args[0]
            assert req.new_price == D("60100") and req.new_qty_base == expected
            assert not engine.gateway.canceled_ids
            assert not engine.gateway.get_order_calls
    asyncio.run(run())


@pytest.mark.parametrize("outcome", ["success", "denied", "timeout", "disconnect"])
def test_background_renewal_keeps_fifo_or_cancels_on_failure(engine, monkeypatch, outcome):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine)
        clock = [now_ms()]
        engine._clock_ms = lambda: clock[0]
        old_until = engine._admitted_until
        clock[0] = old_until - 7000
        finish = asyncio.Event()

        async def renew(*args, **kwargs):
            assert kwargs["renewal_orders"][0][0] == engine._active_maker_order.client_order_id
            await finish.wait()
            if outcome == "denied":
                raise AdmissionDenied("MM < 500%")
            return {"ts_ms": clock[0], "revision": 1, "reserved_usdt": D("2000"),
                    "approved_base": D("0.03"), "step_base": D("0.0001"), "minimum_base": D("0.0001")}

        monkeypatch.setattr("funding_arb.execution.engine.assess", renew)
        assert await engine._v2_maker_allowed(D("60000"), clock[0])
        assert engine._admission_job is not None
        await asyncio.sleep(0)
        assert not engine.gateway.canceled_ids
        clock[0] = old_until + 1000
        assert await engine._v2_maker_allowed(D("60000"), clock[0])
        assert not engine.gateway.canceled_ids
        if outcome in {"timeout", "disconnect"}:
            job = engine._admission_job
            if outcome == "timeout":
                clock[0] = old_until + 5000
            else:
                engine.gateway.ws.trading_streams_ready = False
            assert not await engine._v2_maker_allowed(D("60000"), clock[0])
            engine._books_by_leg.clear()
            await engine._manage_maker_quote()
            assert engine.gateway.canceled_ids
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
            return
        engine._wake_event.clear()
        finish.set()
        await asyncio.gather(engine._admission_job, return_exceptions=True)
        await asyncio.sleep(0)
        assert engine._wake_event.is_set()
        result = await engine._v2_maker_allowed(D("60000"), clock[0])
        assert result == (outcome == "success")
        if outcome == "success":
            assert engine._admitted_until == clock[0] + 25000
            assert not engine.gateway.canceled_ids
        else:
            assert engine.gateway.canceled_ids
    asyncio.run(run())


@pytest.mark.parametrize("side", [OrderSide.BUY, OrderSide.SELL])
def test_self_pennying_asymmetric_chase_and_fifo(engine, side):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        active = replace(engine._active_maker_order, side=side, price=D("60000"))
        book = OrderBookSnapshot(
            venue=active.venue, symbol=active.symbol,
            bids=(PriceLevel(D("60000"), D("0.03")), PriceLevel(D("59999"), D("2"))),
            asks=(PriceLevel(D("60000"), D("0.03")), PriceLevel(D("60001"), D("2"))),
        )
        book = replace(book, asks=(PriceLevel(D("60002"), D("1")),)) if side == OrderSide.BUY else replace(
            book, bids=(PriceLevel(D("59998"), D("1")),))
        quoter = MakerQuoter(QuotingConfig())
        desired = quoter.compute_maker_price(book, side, engine._maker_meta, active)
        assert desired == (D("59999.1") if side == OrderSide.BUY else D("60000.9"))
        now = active.created_ts_ms + 60000
        assert not quoter.should_requote(active, active.price, now, 0)
        chase = active.price + (D("0.1") if side == OrderSide.BUY else D("-0.1"))
        retreat = active.price - (D("0.1") if side == OrderSide.BUY else D("-0.1"))
        assert quoter.should_requote(active, chase, now, now-120, D("0.1"))
        assert not quoter.should_requote(active, chase, now, now-119, D("0.1"))
        assert not quoter.should_requote(active, retreat, now, 0, D("0.1"))
    asyncio.run(run())


def test_post_only_first_two_retries_in_40ms_then_normal_throttle(engine):
    async def run():
        engine.gateway.maker_place_behavior = ["post_only_reject"] * 3
        ts = now_ms()
        for attempt, delay in enumerate((40, 40, 120), start=1):
            await engine._place_maker_order(D("60000"), D("0.01"), ts)
            assert engine._post_only_rejections == attempt
            assert engine._post_only_retry_at == ts + delay
            count = len(engine.gateway.placed_requests)
            await engine._place_maker_order(D("60000"), D("0.01"), ts+delay-1)
            assert len(engine.gateway.placed_requests) == count
            ts += delay
        await engine._place_maker_order(D("60000"), D("0.01"), ts)
        assert engine._post_only_rejections == 0
    asyncio.run(run())


def test_bbo_merges_only_worse_depth_and_ignores_old_frames(okx_btc_perp_meta):
    async def run():
        bus = AsyncEventBus()
        received = []
        bus.subscribe(OrderBookSnapshot, received.append)
        ws = OkxWsManager(ExchangeCredentials("", "", "", simulated=True), bus)
        ws.register_instrument_meta(okx_btc_perp_meta)

        async def push(channel, ts, bids, asks):
            await ws.handle_public_message(json.dumps({
                "arg": {"channel": channel, "instId": okx_btc_perp_meta.symbol},
                "data": [{"ts": str(ts), "bids": bids, "asks": asks}],
            }))

        await push("books5", 100, [["100", "10"], ["99", "20"], ["98", "30"]],
                   [["102", "10"], ["103", "20"], ["104", "30"]])
        await push("bbo-tbt", 110, [["99", "11"]], [["103", "12"]])
        assert [v.price for v in received[-1].bids] == [D("99"), D("98")]
        assert [v.price for v in received[-1].asks] == [D("103"), D("104")]
        assert received[-1].best_bid.qty_base == D("0.11")
        await push("books5", 105, [["101", "10"]], [["102", "10"]])
        await push("bbo-tbt", 109, [["100", "10"]], [["102", "10"]])
        assert len(received) == 2
        await ws.handle_public_message(json.dumps({"event": "error", "arg": {
            "channel": "bbo-tbt", "instId": okx_btc_perp_meta.symbol}, "code": "60018"}))
        assert not ws._public_sub_errors
    asyncio.run(run())


@pytest.mark.parametrize("code,error", [("0", None), ("51019", PostOnlyRejectedError),
                                        ("51502", OrderNotFoundError), ("50000", GatewayError)])
def test_private_ws_amend_response_mapping_and_rest_fallback(okx_btc_spot_meta, code, error):
    async def run():
        from funding_arb.config.schema import ExchangeConfig
        from funding_arb.core.types import AmendOrderRequest
        meta_with_code = replace(okx_btc_spot_meta, inst_id_code=10459)
        gw = OkxExchangeGateway(ExchangeConfig(), ExchangeCredentials("", "", "", simulated=True), AsyncEventBus(),
                                rate_limiter=OkxRateLimiter())
        gw.get_instrument_meta = AsyncMock(return_value=meta_with_code)
        gw.http.post = AsyncMock(return_value=[{"sCode": "0", "clOrdId": "maker"}])
        gw.ws._private_authed = True

        async def send(raw):
            req = json.loads(raw)
            assert req["op"] == "amend-order"
            arg = req["args"][0]
            assert arg["instIdCode"] == 10459
            assert "instId" not in arg
            await gw.ws.handle_private_message(json.dumps({
                "id": req["id"], "op": "amend-order", "code": "0" if code == "0" else "1",
                "data": [{"sCode": code, "clOrdId": "maker", "sMsg": "test"}],
            }))

        gw.ws._private_ws = SimpleNamespace(send=send)
        req = AmendOrderRequest(venue=okx_btc_spot_meta.venue, symbol=okx_btc_spot_meta.symbol,
                                inst_type=InstrumentType.SPOT, client_order_id="maker", new_price=D("60000"))
        if error:
            with pytest.raises(error):
                await gw.amend_order(req)
        else:
            assert (await gw.amend_order(req)).price == D("60000")
        gw.http.post.assert_not_awaited()
        assert not gw.ws._pending_requests
        gw.ws._private_authed = False
        await gw.amend_order(req)
        gw.http.post.assert_awaited_once()
    asyncio.run(run())


def test_v2_manage_chases_without_new_risk_assessment(engine, monkeypatch):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine)
        engine._last_requote_ts_ms = 0
        for leg in (engine.leg_plan.maker_leg, engine.leg_plan.taker_leg):
            engine._store_orderbook(engine.gateway.books[leg.symbol], fallback_inst_type=leg.inst_type)
        engine.gateway.amend_order = AsyncMock(side_effect=lambda req: replace(
            engine._active_maker_order, price=req.new_price,
        ))
        risk = AsyncMock()
        monkeypatch.setattr("funding_arb.execution.engine.assess", risk)
        await engine._manage_maker_quote()
        engine.gateway.amend_order.assert_awaited_once()
        risk.assert_not_awaited()
        assert not engine.gateway.canceled_ids
    asyncio.run(run())


def test_next_slice_reuses_remaining_admission_and_deducts_spend(engine, monkeypatch):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.01"), now_ms())
        admit(engine, budget="2000", base="0.03")
        cid = engine._active_maker_order.client_order_id
        await engine.gateway.emit_ws_fill(cid, D("0.01"), D("60000"), LegType.SPOT, LegRole.MAKER)
        assert engine._active_maker_order is None
        risk = AsyncMock()
        monkeypatch.setattr("funding_arb.execution.engine.assess", risk)
        assert await engine._v2_maker_allowed(D("60000"), now_ms())
        assert engine._approved_remaining_base() == D("0.02")
        assert engine._batch_remaining_usdt() == D("1400")
        assert engine._compute_next_slice_qty_base(D("60000")) <= D("1400") / D("60000")
        risk.assert_not_awaited()
    asyncio.run(run())


def test_hard_cap_while_place_is_awaiting_exchange_cancels_late_acceptance(engine):
    async def run():
        entered, finish = asyncio.Event(), asyncio.Event()
        place = engine.gateway.place_order

        async def slow(req):
            entered.set()
            await finish.wait()
            return await place(req)

        engine.gateway.place_order = slow
        job = asyncio.create_task(engine._place_maker_order(D("60000"), D("0.03"), now_ms()))
        await entered.wait()
        engine.accumulator.lock_in_flight_hedge("projected", D("0.05"))
        engine._trip_hard_exposure_cap()
        await engine._hard_cap_cancel_job
        finish.set()
        await job
        assert engine.gateway.canceled_ids
        assert engine._hard_cap_breached
        assert engine._active_maker_order.status == OrderStatus.CANCELING
    asyncio.run(run())


def test_ws_amend_timeout_disconnect_and_cancellation_clean_pending_requests():
    async def run():
        ws = OkxWsManager(ExchangeCredentials("", "", "", simulated=True), AsyncEventBus())
        ws._private_authed = True
        ws._private_ws = SimpleNamespace(send=AsyncMock())
        with pytest.raises(GatewayError) as timed:
            await ws.amend_order({"instId": "BTC-USDT", "newPx": "60000"}, timeout_ms=5)
        assert timed.value.outcome_unknown and not ws._pending_requests
        task = asyncio.create_task(ws.amend_order({"instId": "BTC-USDT", "newPx": "60000"}))
        await asyncio.sleep(0)
        ws._fail_pending_requests("disconnect")
        with pytest.raises(GatewayError):
            await task
        assert not ws._pending_requests
        task = asyncio.create_task(ws.amend_order({"instId": "BTC-USDT", "newPx": "60000"}))
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        assert not ws._pending_requests
    asyncio.run(run())


def test_rule_cache_ttl_does_not_cache_dynamic_account_samples(monkeypatch):
    from test_okx_v2_non_margin_coin import _gateway
    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import read_frame

    async def run():
        calls = []
        gw = _gateway([], calls)
        mono = [100000000000]
        monkeypatch.setattr("funding_arb.risk.okx_v2.time.monotonic_ns", lambda: mono[0])
        await read_frame(gw, "VVV", ArbDirection.POSITIVE, D("20"))
        rules = {"public/discount-rate-interest-free-quota", "account/trade-fee", "public/position-tiers"}
        count = sum(path.removeprefix("/api/v5/") in rules for path, _ in calls)
        calls.clear()
        await read_frame(gw, "VVV", ArbDirection.POSITIVE, D("20"))
        assert not any(path.removeprefix("/api/v5/") in rules for path, _ in calls)
        assert sum(path.endswith("account/balance") for path, _ in calls) == 2
        calls.clear()
        mono[0] += 20000000000
        await read_frame(gw, "VVV", ArbDirection.POSITIVE, D("20"))
        assert sum(path.removeprefix("/api/v5/") in rules for path, _ in calls) == count
    asyncio.run(run())


def test_algo_checks_run_concurrently_and_renewal_only_ignores_owned_orders():
    from test_okx_v2_non_margin_coin import _gateway
    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import read_frame

    async def run():
        gw = _gateway([], [])
        get = gw.http.get
        running, peak = 0, 0
        external = [False]

        async def slow(path, params=None, auth=False):
            nonlocal running, peak
            if path.endswith("orders-algo-pending"):
                running += 1
                peak = max(peak, running)
                await asyncio.sleep(0)
                running -= 1
            if path.endswith("trade/orders-pending"):
                return [{"instId": "VVV-USDT", "clOrdId": "other" if external[0] else "mine", "ordId": "123"}]
            return await get(path, params, auth)

        gw.http.get = slow
        f, _ = await read_frame(gw, "VVV", ArbDirection.POSITIVE, D("20"))
        assert f.issues and peak == 6
        f, _ = await read_frame(gw, "VVV", ArbDirection.POSITIVE, D("20"), renewal_orders=(("mine", "123"),))
        assert not f.issues
        external[0] = True
        f, _ = await read_frame(gw, "VVV", ArbDirection.POSITIVE, D("20"), renewal_orders=(("mine", ""),))
        assert f.issues
    asyncio.run(run())


def test_renewal_denial_cancels_before_execution_lock_is_released(engine, monkeypatch):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine)
        engine._admitted_until = now_ms() + 7000
        failed = asyncio.Event()

        async def deny(*args, **kwargs):
            await failed.wait()
            raise AdmissionDenied("MM < 500%")

        monkeypatch.setattr("funding_arb.execution.engine.assess", deny)
        async with engine._step_lock:
            assert await engine._v2_maker_allowed(D("60000"), now_ms())
            failed.set()
            await asyncio.gather(engine._admission_job, return_exceptions=True)
            await engine._admission_cancel_job
            assert engine.gateway.canceled_ids
        assert not await engine._v2_maker_allowed(D("60000"), now_ms())
        assert engine.last_quote_reason == "MM < 500%"
    asyncio.run(run())


def test_renewal_deducts_fills_arriving_after_sampling_started(engine, monkeypatch):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine)
        engine._admitted_until = now_ms() + 7000
        finish = asyncio.Event()

        async def renew(*args, **kwargs):
            assert kwargs["slice_base"] == D("0.03")
            assert kwargs["renewal_budget_usdt"] == D("2000")
            await finish.wait()
            return {"ts_ms": now_ms(), "revision": 1, "reserved_usdt": D("2000"),
                    "approved_base": D("0.03"), "step_base": D("0.0001"), "minimum_base": D("0.0001")}

        monkeypatch.setattr("funding_arb.execution.engine.assess", renew)
        assert await engine._v2_maker_allowed(D("60000"), now_ms())
        await asyncio.sleep(0)
        cid = engine._active_maker_order.client_order_id
        await engine.gateway.emit_ws_fill(cid, D("0.01"), D("60000"), LegType.SPOT, LegRole.MAKER)
        finish.set()
        await engine._admission_job
        assert await engine._v2_maker_allowed(D("60000"), now_ms())
        assert engine._approved_remaining_base() == D("0.02")
        assert engine._batch_remaining_usdt() == D("1400")
        assert not engine.gateway.canceled_ids
    asyncio.run(run())


def test_admission_expiry_starts_at_completion_not_old_snapshot_or_consumption(engine, monkeypatch):
    async def run():
        admit(engine)
        engine._admitted_until = 0
        clock = [now_ms()]
        engine._clock_ms = lambda: clock[0]

        async def assess(*args, **kwargs):
            return {"ts_ms": clock[0]-19000, "revision": 1, "reserved_usdt": D("2000"),
                    "approved_base": D("0.03"), "step_base": D("0.0001"), "minimum_base": D("0.0001")}

        monkeypatch.setattr("funding_arb.execution.engine.assess", assess)
        assert not await engine._v2_maker_allowed(D("60000"), clock[0])
        await engine._admission_job
        completed = clock[0]
        clock[0] += 500
        assert await engine._v2_maker_allowed(D("60000"), clock[0])
        assert engine._admitted_until == completed + 25000
    asyncio.run(run())


def test_rule_cache_isolates_account_and_simulated_environment():
    from funding_arb.risk.okx_v2 import _rule_cache

    def scope(key, simulated):
        return SimpleNamespace(http=SimpleNamespace(credentials=ExchangeCredentials(key, "", "", simulated=simulated)))

    a = _rule_cache(scope("test-account-a", False))
    assert a is _rule_cache(scope("test-account-a", False))
    assert a is not _rule_cache(scope("test-account-a", True))
    assert a is not _rule_cache(scope("test-account-b", False))


def test_concurrent_frames_share_rule_gets_and_coin_sampling_is_parallel():
    from test_okx_v2_non_margin_coin import _gateway
    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import read_frame

    async def run():
        calls = []
        gw = _gateway([], calls)
        get, meta = gw.http.get, gw.get_instrument_meta
        entered = set()
        both = asyncio.Event()

        async def instrument(symbol, inst_type):
            if inst_type == InstrumentType.PERP:
                entered.add(symbol)
                if len(entered) == 2:
                    both.set()
                await asyncio.wait_for(both.wait(), timeout=1)
            return replace(await meta(symbol, inst_type), symbol=symbol, base_ccy=symbol.split("-")[0])

        async def http(path, params=None, auth=False):
            rows = await get(path, params, auth)
            await asyncio.sleep(0)
            if path.endswith("account/balance"):
                rows[0]["details"].append({"ccy": "ETH", "eq": "1", "cashBal": "1", "liab": "0"})
            if path.endswith("discount-rate-interest-free-quota"):
                rows.append({**rows[0], "ccy": "ETH"})
            return rows

        gw.http.get, gw.get_instrument_meta = http, instrument
        frames = await asyncio.gather(*(
            read_frame(gw, "VVV", ArbDirection.POSITIVE, D("20")) for _ in range(2)
        ))
        assert [c.symbol for c in frames[0][0].coins] == ["ETH", "VVV"]
        assert sum(path.endswith("discount-rate-interest-free-quota") for path, _ in calls) == 1
    asyncio.run(run())


def test_trade_write_has_no_jitter_or_sleep_below_quota(monkeypatch):
    from funding_arb.gateways.okx.rate_limiter import classify_okx_endpoint_bucket

    async def run():
        sleep = AsyncMock(side_effect=AssertionError("unused quota must not sleep"))
        monkeypatch.setattr("funding_arb.gateways.okx.rate_limiter.asyncio.sleep", sleep)
        limiter = OkxRateLimiter()
        for _ in range(20):
            assert await limiter.acquire("trade_write", "test-account", apply_jitter=False) == 0
        assert classify_okx_endpoint_bucket("GET", "/api/v5/trade/orders-algo-pending") == "algo_order_read"
        assert classify_okx_endpoint_bucket("GET", "/api/v5/trade/orders-pending") == "open_order_read"
    asyncio.run(run())


def test_partial_fill_amend_clamps_remaining_but_sends_total_quantity(engine):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine, budget="1790")
        cid = engine._active_maker_order.client_order_id
        await engine.gateway.emit_ws_fill(cid, D("0.01"), D("60000"), LegType.SPOT, LegRole.MAKER)
        engine.gateway.amend_order = AsyncMock(side_effect=lambda req: replace(
            engine._active_maker_order, price=req.new_price, qty_base=req.new_qty_base,
        ))
        await engine._amend_or_replace_maker_order(D("60100"), now_ms())
        request = engine.gateway.amend_order.await_args.args[0]
        assert request.new_qty_base == D("0.0298")
        assert (request.new_qty_base - D("0.01")) * request.new_price <= D("1190")
        assert not engine.gateway.canceled_ids
    asyncio.run(run())


def test_amend_post_only_uses_short_retry_and_resets_after_success(engine):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        engine.gateway.amend_order = AsyncMock(side_effect=PostOnlyRejectedError("test"))
        ts = now_ms()
        await engine._amend_or_replace_maker_order(D("60001"), ts)
        assert engine._post_only_retry_at == ts + 40
        assert engine._wake_event.is_set()
        await engine._amend_or_replace_maker_order(D("60001"), ts+39)
        assert engine.gateway.amend_order.await_count == 1
        engine.gateway.amend_order = AsyncMock(side_effect=lambda req: replace(engine._active_maker_order, price=req.new_price))
        await engine._amend_or_replace_maker_order(D("60001"), ts+40)
        assert engine._post_only_rejections == 0
        assert not engine.gateway.canceled_ids
    asyncio.run(run())


def test_hard_cap_cancels_all_known_makers_despite_one_cancel_failure(engine):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.01"), now_ms())
        first = engine._active_maker_order.client_order_id
        await engine._place_maker_order(D("60000"), D("0.01"), now_ms())
        second = engine._active_maker_order.client_order_id
        cancel = engine.gateway.cancel_order

        async def fail_one(*args, **kwargs):
            if kwargs["client_order_id"] == first:
                raise GatewayError("transient cancel failure")
            return await cancel(*args, **kwargs)

        engine.gateway.cancel_order = fail_one
        engine.accumulator.lock_in_flight_hedge("pending", D("0.05"))
        engine._trip_hard_exposure_cap()
        await engine._hard_cap_cancel_job
        assert second in engine.gateway.canceled_ids
        engine.gateway.cancel_order = cancel
        await engine._manage_maker_quote()
        assert first in engine.gateway.canceled_ids
        assert len(engine.gateway.placed_requests) == 2
    asyncio.run(run())


def test_optional_bbo_unscoped_error_replays_required_books_subscription():
    async def run():
        ws = OkxWsManager(ExchangeCredentials("", "", "", simulated=True), AsyncEventBus())
        ws._public_subs = [{"channel": "books5", "instId": "BTC-USDT"},
                           {"channel": "bbo-tbt", "instId": "BTC-USDT"}]
        ws._public_ws = SimpleNamespace(send=AsyncMock())
        await ws.handle_public_message(json.dumps({"event": "error", "code": "60018", "msg": "channel unavailable"}))
        assert ws._public_subs == [{"channel": "books5", "instId": "BTC-USDT"}]
        assert not ws._public_sub_errors
        sent = json.loads(ws._public_ws.send.await_args.args[0])
        assert sent["args"] == ws._public_subs
    asyncio.run(run())


def test_real_assessment_renews_claim_and_never_shrinks_below_live_order(monkeypatch):
    from test_risk_v2 import frame
    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.admission import Simulation, assess
    from funding_arb.risk.ledger import RiskLedger

    async def run():
        ledger = RiskLedger()
        ledger.save(ledger.snapshot()["policy"].model_copy(update={"concentration_pct": D("100")}))
        gateway = SimpleNamespace(list_usdt_margin_markets=AsyncMock(return_value={"BTC-USDT"}))
        sampled = replace(frame(), borrow_cap=D("180"))
        read = AsyncMock(return_value=(sampled, D("1")))
        monkeypatch.setattr("funding_arb.risk.admission.read_frame", read)
        request = Simulation(symbol="BTC", direction=ArbDirection.NEGATIVE, amount_usdt=D("1000"))
        common = dict(owner="renewal", remaining_base=D("10"), slice_base=D("1.8"), allow_partial=True)
        try:
            initial = await assess(gateway, ledger, request, D("20"), **common)
            renewed = await assess(gateway, ledger, request, D("20"), **common,
                                  renewal_orders=(("mine", "123"),), renewal_budget_usdt=D("180"))
            assert renewed["reserved_usdt"] == initial["reserved_usdt"] == D("180")
            assert read.await_args.kwargs["renewal_orders"] == (("mine", "123"),)
            read.return_value = (replace(sampled, borrow_cap=D("100")), D("1"))
            with pytest.raises(AdmissionDenied, match="续期额度不足"):
                await assess(gateway, ledger, request, D("20"), **common,
                             renewal_orders=(("mine", "123"),), renewal_budget_usdt=D("180"))
            assert D(ledger.snapshot()["reserved_usd"]) == D("180")
        finally:
            ledger.unlock_executor("renewal")
    asyncio.run(run())


def test_public_stream_disconnect_cancels_live_v2_maker(engine):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine)
        await engine.on_ws_disconnected(is_private=False)
        assert engine.gateway.canceled_ids
        assert engine.fsm.state == TaskState.PAUSED_RISK
    asyncio.run(run())


def test_ws_becoming_unavailable_while_waiting_for_quota_uses_rest(okx_btc_spot_meta):
    async def run():
        from funding_arb.config.schema import ExchangeConfig
        from funding_arb.core.types import AmendOrderRequest
        meta_with_code = replace(okx_btc_spot_meta, inst_id_code=10459)
        gw = OkxExchangeGateway(ExchangeConfig(), ExchangeCredentials("", "", "", simulated=True), AsyncEventBus(),
                                rate_limiter=OkxRateLimiter())
        gw.get_instrument_meta = AsyncMock(return_value=meta_with_code)
        gw.http.post = AsyncMock(return_value=[{"sCode": "0", "clOrdId": "maker"}])
        gw.ws._private_authed = True
        gw.ws._private_ws = SimpleNamespace(send=AsyncMock())

        async def acquire(*args, **kwargs):
            gw.ws._private_authed = False
            return 0

        gw.rate_limiter.acquire = acquire
        await gw.amend_order(AmendOrderRequest(
            venue=okx_btc_spot_meta.venue, symbol=okx_btc_spot_meta.symbol,
            inst_type=InstrumentType.SPOT, client_order_id="maker", new_price=D("60000"),
        ))
        gw.http.post.assert_awaited_once()
        gw.ws._private_ws.send.assert_not_awaited()
    asyncio.run(run())


@pytest.mark.parametrize("live_ledger", [False, True])
def test_rejected_chase_retreating_to_existing_price_preserves_fifo(engine, live_ledger):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        if live_ledger:
            admit(engine)
        engine.gateway.amend_order = AsyncMock(side_effect=PostOnlyRejectedError("price moved"))
        ts = now_ms()
        await engine._amend_or_replace_maker_order(D("60001"), ts)
        assert engine._post_only_rejections == 1
        await engine._amend_or_replace_maker_order(D("60000"), ts + 40)
        engine.gateway.amend_order.assert_awaited_once()
        assert engine._post_only_rejections == 0 and engine._post_only_retry_at == 0
        assert not engine.gateway.canceled_ids
    asyncio.run(run())


def test_same_price_retry_still_amends_quantity_when_budget_requires_shrinking(engine):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine, budget="1000")
        engine._post_only_rejections = 1
        engine.gateway.amend_order = AsyncMock(side_effect=lambda req: replace(
            engine._active_maker_order, price=req.new_price, qty_base=req.new_qty_base,
        ))
        await engine._amend_or_replace_maker_order(D("60000"), now_ms())
        request = engine.gateway.amend_order.await_args.args[0]
        assert request.new_price == D("60000") and request.new_qty_base == D("0.0166")
        assert not engine.gateway.canceled_ids
    asyncio.run(run())


def test_renewal_denial_bypass_cancel_error_never_claims_quote_lock_ownership(engine):
    async def run():
        await engine._place_maker_order(D("60000"), D("0.03"), now_ms())
        admit(engine)
        engine._admission_renewing = True
        engine._handle_api_error = AsyncMock(side_effect=AssertionError("bypass must not claim quote lock"))
        engine.gateway.cancel_order = AsyncMock(side_effect=GatewayError("cancel unavailable"))
        engine.gateway.get_open_orders = AsyncMock(side_effect=AssertionError("bypass must not discover via REST"))

        async def denied():
            raise AdmissionDenied("MM < 500%")

        engine._admission_job = asyncio.create_task(denied())
        await asyncio.gather(engine._admission_job, return_exceptions=True)
        async with engine._step_lock, engine._quote_lock:
            engine._on_admission_completed(engine._admission_job)
            await asyncio.wait_for(engine._admission_cancel_job, timeout=1)
            assert engine._quote_lock.locked() and engine._step_lock.locked()
        engine.gateway.cancel_order.assert_awaited_once()
        engine._handle_api_error.assert_not_awaited()
        engine.gateway.get_open_orders.assert_not_awaited()
        assert not engine._maker_cancel_pending
    asyncio.run(run())
