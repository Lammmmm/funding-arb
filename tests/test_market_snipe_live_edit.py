"""Parameters of a running task change without a pause and without giving back any quota."""

import asyncio

import pytest
from test_market_snipe import D, FakeRisk
from test_market_snipe_batch_pace import pool_empty
from test_market_snipe_limit_follow import (  # noqa: F401
    Exchange,
    ThinBook,
    fast,
    flat,
    resting,
    start,
    until,
)
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.core.enums import InstrumentType, OrderSide, OrderType
from funding_arb.core.types import PriceLevel
from funding_arb.execution.market_snipe import MarketSnipeEngine, MarketSnipeUpdate


def new(target="3500", basis=-50, apr=0):
    return MarketSnipeUpdate(target_notional_usdt=D(target), min_acceptable_basis_bps=D(basis),
                             min_net_apr_pct=D(apr))


def market(gw):
    return [r for r in gw.requests if r.side == OrderSide.SELL and r.order_type == OrderType.MARKET]


@pytest.mark.asyncio
async def test_a_higher_target_locks_more_beside_the_orders_that_rest(tmp_path):
    engine, gw, t = await resting(tmp_path)
    try:
        runner, held = t.runner, set(gw.live)
        shown = await engine.update_parameters(t.task_id, new("5000"))
        assert shown["control"] == "run" and shown["resting_orders"] == len(held)
        await until(lambda: abs(t.progress_notional - 5000) < D("0.01") and t.status == "waiting_sale")
        assert held < set(gw.live) and not gw.cancels and t.runner is runner and len(market(gw)) == 1
        assert sum(gw.batches[1]) == 15  # 1500 more at 99.9, in one request.
        await gw.buy(100)
        await asyncio.wait_for(runner, 8)
        assert t.status == "completed" and flat(gw) and not t.interruptions
        stored = (await engine.store.load())["tasks"][0]
        assert stored["request"]["target_notional_usdt"] == "5000"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_the_target_never_goes_below_what_is_locked(tmp_path):
    gw = Exchange(pool="20", buyers=False)
    engine, t = await start(tmp_path, gw, target="5000")
    try:
        await until(lambda: gw.pool < 1 and flat(gw) and t.status == "waiting_inventory")
        held, locked = set(gw.live), t.committed_notional
        assert 1900 < locked < 2100
        with pytest.raises(ValueError, match="挂单已锁定.*先暂停任务"):
            await engine.update_parameters(t.task_id, new(locked - D("0.01")))
        assert t.request.target_notional_usdt == 5000
        # Exactly that: no more quota is asked for, and what rests is sold.
        await engine.update_parameters(t.task_id, new(locked))
        await asyncio.sleep(.2)
        assert set(gw.live) == held and not gw.cancels and t.control == "run"
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw), t.snapshot()
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_stricter_basis_moves_the_price_and_a_higher_apr_returns_the_quota(tmp_path):
    engine, gw, t = await resting(tmp_path, gw=Exchange(buyers=False, pool="35.1"))
    try:
        held = set(gw.live)
        assert min(s.price for s in gw.live.values()) < D("100.3")
        await engine.update_parameters(t.task_id, new(basis=100))
        floor = D("99.5") * D("1.01")
        await until(lambda: min(s.price for s in gw.live.values()) >= floor)
        assert set(gw.live) == held and not gw.cancels
        await engine.update_parameters(t.task_id, new(apr=600))  # It is 500 now.
        await until(lambda: held <= set(gw.cancels))
        await until(lambda: "低于门槛 600%" in t.limit_note)
        assert t.control == "run" and flat(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("first", [True, False])
@pytest.mark.parametrize("refused", [False, True])
async def test_an_order_sized_for_the_old_target_is_not_sent(tmp_path, first, refused):
    """The change arrives while an order is being approved. A refusal then says nothing."""
    risk, change = FakeRisk(), []
    authorize = risk.authorize

    async def slow(t, budget, *args):
        await authorize(t, budget, *args)
        if change and bool(t.limit_mode) is not first:
            await change.pop()()
            if refused:
                raise ValueError("本批超过剩余目标金额")

    risk.authorize = slow
    gw = Exchange(buyers=False)

    async def lower():
        await engine.update_parameters(t.task_id, new("300" if first else "1000"))

    change.append(lower)
    engine, t = await start(tmp_path, gw, risk=risk)
    try:
        if first:
            await asyncio.wait_for(t.runner, 5)
            assert [q for _, q, _ in gw.tried] == [D(3)]  # 300 USDT, not the approved 500.
            assert t.status == "completed"
        else:
            await until(lambda: t.resting and t.status == "waiting_sale")
            assert abs(t.committed_notional - 1000) < D("0.01") and len(market(gw)) == 1
        assert not change and not t.interruptions and not gw.cancels
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_target_raised_while_the_run_ends_is_still_reached(tmp_path):
    gw = Exchange()
    engine, t = await start(tmp_path, gw, target="500")
    drain, raised = engine._drain, []

    async def late(task):
        if not raised:
            raised.append(await engine.update_parameters(t.task_id, new("1500")))
        await drain(task)

    engine._drain = late
    try:
        await until(lambda: t.status == "completed", 8)
        assert raised and abs(t.spot_notional - 1500) < 11 and flat(gw)
        assert not t.halted
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_failed_write_never_leaves_less_than_was_sent(tmp_path):
    engine, gw, t = await resting(tmp_path)
    try:
        async def fail(*_):
            await until(lambda: t.committed_notional > 4900)
            raise OSError("disk full")

        engine.store.set_request = fail
        with pytest.raises(OSError):
            await engine.update_parameters(t.task_id, new("5000", apr=20))
        assert 4900 < t.request.target_notional_usdt <= 5000 and t.request.min_net_apr_pct == 0
        await until(lambda: not t.in_flight and t.status == "waiting_sale")
        await gw.buy(100)
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and flat(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_new_parameters_survive_a_restart(tmp_path):
    engine, gw, t = await resting(tmp_path)
    await engine.update_parameters(t.task_id, new("5000", basis=-25, apr=20))
    await engine.shutdown()
    restored = MarketSnipeEngine(
        store=engine.store, gateway_provider=engine.gateway_provider, risk=FakeRisk())
    await restored.initialize()
    try:
        assert restored.tasks[t.task_id].request == t.request
        assert t.request.min_net_apr_pct == 20 and t.request.limit_follow
    finally:
        await restored.shutdown()


class ThinPerp(Exchange):
    """Only a little can be bought near the best ask, enough within 1 %."""

    near = D(1)

    def book(self, kind):
        bids, asks = super().book(kind)
        if kind == InstrumentType.PERP:
            asks = (PriceLevel(self.perp_ask, self.near),
                    PriceLevel(self.perp_ask * D("1.009"), D(10**6)))
        return bids, asks


@pytest.mark.asyncio
async def test_a_thin_perpetual_book_does_not_stop_the_hedge(tmp_path):
    """Coins already sold have to be bought back, also when it costs 90 bps instead of 20."""
    gw = ThinPerp(buyers=False)
    gw.near = D(6)
    engine, t = await start(tmp_path, gw)
    try:
        await until(lambda: t.resting and t.status == "waiting_sale" and flat(gw))
        gw.near = D("0.1")
        await gw.buy(8)
        await until(lambda: gw.perp >= D("12.9"))
        assert t.control == "run" and not t.hedge_failed and not gw.cancels
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_the_first_order_may_cost_fifty_bps_if_the_basis_allows_it(tmp_path):
    class Steps(ThinBook):
        def book(self, kind):
            bids, asks = super().book(kind)
            if kind != InstrumentType.PERP:
                bids = (PriceLevel(self.bid, D(1)), PriceLevel(self.bid * D("0.9955"), D(10**6)))
            return bids, asks

    gw = Steps(sell=(45,), buyers=False)
    engine, t = await start(tmp_path, gw, max_slippage_bps=D(20))
    try:
        await until(lambda: t.resting and t.status == "waiting_sale")
        assert market(gw)[0].market_slippage_bps == 50 and t.snapshot()["max_slippage_bps"] == "50"
        assert t.first_order.timings["slippage_bps"] in (44, 45) and not t.interruptions
    finally:
        await engine.shutdown()

    gw = Steps(sell=(45,), buyers=False)
    engine, t = await start(tmp_path / "strict", gw, min_acceptable_basis_bps=D(10))
    try:
        await until(lambda: t.status == "waiting_basis")
        assert not gw.requests
        # A lower limit counts at once.
        await engine.update_parameters(t.task_id, new())
        await until(lambda: t.resting)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_leverage_is_matched_again_for_a_higher_target_only(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, target="1000", thin=False)
    task.request = task.request.model_copy(update={"auto_fit_leverage": True})
    gw.fail_spot_at = {i: pool_empty() for i in range(1, 500)}
    fit, fits = engine.risk._fit_leverage, []

    async def observe(t, *args, **kwargs):
        fits.append(t.request.target_notional_usdt)
        return await fit(t, *args, **kwargs)

    monkeypatch.setattr(engine.risk, "_fit_leverage", observe)
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.attempts > 1, 8)
        for target in ("900", "2000", "1500"):
            await engine.update_parameters(task.task_id, new(target))
            seen = task.attempts
            await until(lambda: task.attempts > seen + 1, 8)  # noqa: B023
        assert fits == [1000, 2000]
        assert task.control == "run" and not task.interruptions
    finally:
        await engine.shutdown()
