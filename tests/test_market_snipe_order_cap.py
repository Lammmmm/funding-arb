"""Per-order size limits on cold start, frame refresh and final submission."""

from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from test_market_snipe import finish_task, setup
from test_market_snipe_latency import real_pipeline

from funding_arb.core.enums import OrderSide
from funding_arb.core.exceptions import AccountFrameInvalidated
from funding_arb.risk.market_snipe import AdmissionDenied, MarketSnipeRisk


def entries(gw):
    return [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL]


@pytest.mark.asyncio
@pytest.mark.parametrize("usd", ["0.9992", "1", "1.002"])
async def test_resume_large_batch_before_sample_uses_quote_and_usd_caps(tmp_path, monkeypatch, usd):
    engine, gw, t, _ = await real_pipeline(tmp_path, monkeypatch, "3000")
    raw = gw.http.get

    async def get(path, params=None, auth=False):
        data = await raw(path, params, auth)
        if path.endswith("public/instruments") and params.get("instType") == "SPOT":
            data[0]["maxMktAmt"] = "1200"
        if path.endswith("market/index-tickers") and params.get("instId") == "USDT-USD":
            data[0]["idxPx"] = usd
        return data

    gw.http.get = get
    t.next_batch = D(2000)
    try:
        assert engine.risk.order_size_cap_usdt(t) is None
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap["failure_reason"]
        budgets = entries(gw)
        assert len(budgets) == 3 and sum(budgets) == D(3000)
        assert all(0 < v <= 1200 and v * D(usd) <= 1200 for v in budgets)
        assert gw.spot + gw.perp == 0
        assert not t.pending and t.attempts == 3
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_refresh_shrinks_before_admission_and_keeps_remainder(tmp_path):
    engine, gw, t, risk = await setup(tmp_path, "3000")
    cap = D(5000)
    t.next_batch = D(2000)
    approved = []

    async def prepare(task):
        nonlocal cap
        cap = D(1200)

    async def approve(task, budget, *args):
        approved.append(budget)

    risk.prepare = prepare
    risk.authorize = approve
    risk.order_size_cap_usdt = lambda _: cap
    try:
        await engine.control(t.task_id, "start")
        assert (await finish_task(engine, t))["status"] == "completed"
        assert approved == entries(gw) == [1200, 1200, 600]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_pre_wire_limit_drop_never_sends_old_intent(tmp_path):
    engine, gw, t, risk = await setup(tmp_path, "1500")
    cap = D(2000)
    risk.order_size_cap_usdt = lambda _: cap
    t.next_batch = D(1500)
    raw = gw.place_order

    async def place(req, **kw):
        nonlocal cap
        cap = D(600)
        return await raw(req, **kw)

    gw.place_order = place
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap["failure_reason"]
        assert entries(gw) == [600, 600, 300]
        assert t.attempts == 3 and not snap["has_unknown_orders"]
    finally:
        await engine.shutdown()


def test_strict_order_cap_and_refresh_do_not_bypass_risk():
    frame = SimpleNamespace(order_size_cap_usd=D(1200), step_usd=D(7))
    assert MarketSnipeRisk._frame_order_cap(frame, D(1)) == D(1197)
    with pytest.raises(AdmissionDenied, match="单笔交易限额"):
        MarketSnipeRisk._check_order_limit(frame, D(1), D(2000), refreshed=False)
    with pytest.raises(AccountFrameInvalidated):
        MarketSnipeRisk._check_order_limit(frame, D(1), D(2000), refreshed=True)
    frame.step_usd = D(1201)
    with pytest.raises(AdmissionDenied, match="步长"):
        MarketSnipeRisk._frame_order_cap(frame, D(1))


@pytest.mark.asyncio
async def test_cold_restart_recomputes_doubled_budget_from_audited_fills(tmp_path):
    import asyncio

    from test_market_snipe import FakeRisk

    from funding_arb.execution.market_snipe import MarketSnipeEngine

    engine, gw, t, risk = await setup(tmp_path, "4500")
    # Stop after the second confirmed fill. The next stored budget is 2000.
    raw = risk.authorize

    async def pause_before_third(task, budget, *args):
        if len(entries(gw)) == 2:
            await engine.control(task.task_id, "pause")
        await raw(task, budget, *args)

    risk.authorize = pause_before_third
    try:
        await engine.control(t.task_id, "start")
        await finish_task(engine, t)
        assert entries(gw) == [500, 1000]
    finally:
        await engine.shutdown()

    cold = FakeRisk()
    cold.cap = None
    cold.order_size_cap_usdt = lambda _: cold.cap

    async def prepare(_):
        cold.cap = D(1200)

    cold.prepare = prepare
    restored = MarketSnipeEngine(
        store=engine.store,
        gateway_provider=lambda: asyncio.sleep(0, result=gw),
        risk=cold,
        confirmation_timeout_ms=400,
    )
    try:
        await restored.initialize()
        task = restored.tasks[t.task_id]
        assert task.control == "pause" and task.runner is None
        assert task.next_batch == 2000 and task.spot_notional == 1500
        assert entries(gw) == [500, 1000]
        await restored.control(task.task_id, "resume")
        snap = await finish_task(restored, task)
        assert snap["status"] == "completed", snap["failure_reason"]
        assert entries(gw) == [500, 1000, 1200, 1200, 600]
        assert task.successes == 5 and gw.spot + gw.perp == 0
    finally:
        await restored.shutdown()


@pytest.mark.asyncio
async def test_multiple_inventory_misses_and_repeated_growth_stay_inside_limit(tmp_path):
    from funding_arb.core.exceptions import GatewayError

    engine, gw, t, risk = await setup(tmp_path, "5200")
    cap = D(1200)
    risk.order_size_cap_usdt = lambda _: cap
    miss = GatewayError("Insufficient SOL available in loan pool to borrow.", code="51008")
    gw.fail_spot_at = {1: miss, 4: miss}
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap["failure_reason"]
        # The refused 1200 is halved at once, then the ladder restarts from 500.
        assert entries(gw) == [500, 500, 1000, 1200, 600, 500, 1000, 1200, 400]
        assert t.spot_notional == 5200 and t.successes == 7
        assert gw.spot + gw.perp == 0 and not t.pending
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_unexpected_exchange_cap_rejection_does_not_repeat_order(tmp_path):
    from funding_arb.core.exceptions import GatewayError

    engine, gw, t, risk = await setup(tmp_path, "5000")
    risk.order_size_cap_usdt = lambda _: D("1200")
    gw.fail_spot_at[3] = GatewayError(
        "The value of a market order can't exceed 900USDT.", code="51201"
    )
    try:
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "paused" and entries(gw) == [500, 1000, 1200]
        assert t.spot_notional == 1500 and t.successes == 2
        assert gw.spot + gw.perp == 0 and not t.pending
    finally:
        await engine.shutdown()
