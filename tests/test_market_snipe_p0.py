"""Offline regressions for the NOT patrol and synchronized inventory stalls."""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe import setup
from test_market_snipe_log_bugfixes import _make_frame, _make_risk

from funding_arb.core.enums import InstrumentType, OrderSide, OrderType, VenueId
from funding_arb.core.types import (
    AccountHealth,
    OrderRequest,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    now_ms,
)
from funding_arb.execution.market_snipe import MarketOrder, MarketSnipeRequest, MarketTask
from funding_arb.risk.position_manager import PositionRiskManager


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["balance_first", "position_first", "foreign", "expired", "persistent"])
async def test_patrol_straddles_entire_hedge(tmp_path, case):
    engine, gw, task, _ = await setup(tmp_path, "1500")
    # Hold batch two until the patrol has processed a mixed account snapshot.
    entered, resume = asyncio.Event(), asyncio.Event()
    submit = engine._submit

    async def hold(t, **kwargs):
        if kwargs.get("budget") == 1000:
            entered.set()
            await resume.wait()
        return await submit(t, **kwargs)

    engine._submit = hold
    engine.confirmation_timeout_ms = 2000
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(entered.wait(), 3)
        async with asyncio.timeout(3):
            while gw.perp != 5 or task.pending:
                await asyncio.sleep(0.002)
        assert gw.spot == -5
        assert not engine.patrol_hedges()["SOL"].active
        if case == "expired":
            task.patrol_history.clear()
        spot = D(0 if case == "balance_first" else -6 if case == "foreign" else -5)
        health = AccountHealth(VenueId.OKX, D(100000), D(90000), D(1000), D(100))

        def balance(qty):
            return health, {"SOL": SpotBalanceSnapshot(VenueId.OKX, "SOL", qty, qty, -qty)}

        pos = PerpPositionSnapshot(
            VenueId.OKX, "SOL-USDT-SWAP", "SOL", "USDT", D(5), mark_price=D(100)
        )
        account = SimpleNamespace(
            get_account_health_and_balances=AsyncMock(
                side_effect=[balance(spot), balance(D(-5)), balance(D(-5))]
            ),
            get_all_swap_positions=AsyncMock(
                side_effect=[[pos] if case == "balance_first" else [],
                             [] if case == "persistent" else [pos], [pos]]
            ),
            get_account_risk_state=AsyncMock(return_value={"atRisk": False}),
        )
        stop = AsyncMock()
        pm = PositionRiskManager()
        pm.configure_runtime(
            gateway_provider=AsyncMock(return_value=account),
            managed_ccys_provider=AsyncMock(return_value={"SOL"}),
            spot_prices_provider=AsyncMock(return_value={"SOL": D(100)}),
            pending_hedges_provider=engine.patrol_hedges,
            stop_open_tasks_fn=stop,
        )
        (report,) = await pm.run_patrol_once()
        if case in {"foreign", "expired", "persistent"}:
            stop.assert_awaited_once_with("SOL", "emergency_exposure")
        else:
            assert not stop.await_count and report.net_delta_base == 0
            assert account.get_account_risk_state.await_count == 2
    finally:
        resume.set()
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("conflict", ["none", "fill", "release", "unknown", "cancel"])
async def test_periodic_refresh_isolates_other_probes(tmp_path, monkeypatch, conflict):
    risk, ledger, _, _ = _make_risk(tmp_path)
    tasks = [MarketTask(MarketSnipeRequest(ccy=c, target_notional_usdt=D(500)))
             for c in ("SOL", "NOT", "EGLD")]
    owner, sibling, other = tasks
    started, release = asyncio.Event(), asyncio.Event()
    calls = []

    async def read(*args, **kwargs):
        calls.append(risk._sampling_owner)
        started.set()
        await release.wait()
        return _make_frame(now_ms()), D(len(calls))

    monkeypatch.setattr("funding_arb.risk.market_snipe.read_frame", read)
    for task in tasks:
        risk.acquire_task(task)
        task.control = "run"
        task.gw = SimpleNamespace(get_funding_snapshot=AsyncMock(
            return_value=SimpleNamespace(funding_rate=D("-0.001"), interval_hours=4)))
        risk._fitted_tasks.add(task.task_id)
        stamp = now_ms() - 12000
        risk._frames[task.task_id] = (_make_frame(stamp, task.ccy), D(1), D(0), stamp, 0)
    job = asyncio.create_task(risk.prepare_retry(owner, 1000))
    try:
        await asyncio.wait_for(started.wait(), 2)
        assert calls == [None]
        for task in (sibling, other):
            await asyncio.wait_for(risk.wait_entry(task), 0.25)
            await asyncio.wait_for(risk.prepare_retry(task, 1000), 0.25)
        assert not job.done()
        if conflict == "fill":
            sibling.activity_version += 1
        elif conflict == "release":
            risk._invalidate_frames(sibling.task_id)
        elif conflict == "unknown":
            req = OrderRequest("unknown", VenueId.OKX, sibling.spot_symbol,
                               InstrumentType.MARGIN, OrderSide.SELL, OrderType.MARKET, D(5))
            sibling.track_order(MarketOrder(sibling.task_id, req, D(500)))
        elif conflict == "cancel":
            job.cancel()
            with pytest.raises(asyncio.CancelledError):
                await job
            assert owner.task_id not in risk._frames
            return
        release.set()
        if conflict == "unknown":
            async with asyncio.timeout(2):
                while risk._sampling_owner is None:
                    await asyncio.sleep(0.002)
            assert not job.done() and owner.task_id not in risk._frames
            sibling.orders["unknown"].rejected = True
            sibling.orders["unknown"].unknown = False
        await asyncio.wait_for(job, 2)
        assert calls == ([None] if conflict == "none" else [None, owner.task_id])
        assert risk._frames[owner.task_id][1] == len(calls)
    finally:
        release.set()
        job.cancel()
        await asyncio.gather(job, return_exceptions=True)
        assert risk._sampling_owner is None and not risk._sample_lock.locked()
        for task in tasks:
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_inventory_archive_keeps_durable_history_sequence_and_unknown(tmp_path):
    engine, _, task, _ = await setup(tmp_path)
    try:
        records = []
        for n in range(1, 401):
            cid = "ms" + "a" * 18 + f"s{n:x}"
            req = OrderRequest(cid, VenueId.OKX, task.spot_symbol, InstrumentType.MARGIN,
                               OrderSide.SELL, OrderType.MARKET, D(5))
            order = MarketOrder(task.task_id, req, D(500), sent_ts_ms=401 - n,
                                rejected=n != 399, unknown=n == 399,
                                error="OKX API error [51008]", error_code="51008")
            task.track_order(order)
            records.append(("orders", task.task_id, order.payload(), cid))
        await engine.store.put_many(records)
        for _, _, _, cid in records:
            task.archive_miss(cid)
        assert len(task.orders) == 257 and len(task.pending) == 1
        assert len((await engine.store.load())["orders"]) == 400
    finally:
        await engine.shutdown()
    restored = type(engine)(store=engine.store, gateway_provider=engine.gateway_provider, risk=engine.risk)
    try:
        await restored.initialize()
        recovered = restored.tasks[task.task_id]
        assert recovered.sequence == 400 and recovered.attempts == 400
        assert len(recovered.orders) == 129 and len(recovered.pending) == 1
        assert recovered.pending[0].request.client_order_id == records[398][-1]
        assert recovered.next_batch == 500 and recovered.successes == 0
    finally:
        await restored.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["new_fill", "foreign", "stalled", "different_task"])
async def test_new_batch_fills_during_patrol_recheck(case):
    import time

    from funding_arb.core.types import PendingMarketHedge

    pm = PositionRiskManager()
    deadline = time.monotonic_ns() + 1_000_000_000
    previous = PendingMarketHedge("task", D(-5), D(0), D(0), deadline, active=False)
    live = {"SOL": previous}
    reads = 0

    async def balances():
        nonlocal reads
        reads += 1
        if reads == 2 and case != "stalled":
            # The second spot fill arrives after the quiet check, before
            # the REST account pair is complete. The hedge settles promptly.
            live["SOL"] = PendingMarketHedge(
                "other" if case == "different_task" else "task", D(-15), D(15),
                D(0), deadline, ((D(-15), D(5)),), False,
            )
        qty = D(-16 if case == "foreign" else -5 if case == "stalled" else -15)
        return (AccountHealth(VenueId.OKX, D(100000), D(90000), D(1000), D(100)),
                {"SOL": SpotBalanceSnapshot(VenueId.OKX, "SOL", qty, qty, -qty)})

    def pos(qty):
        return [PerpPositionSnapshot(VenueId.OKX, "SOL-USDT-SWAP", "SOL", "USDT",
                                     D(qty), mark_price=D(100))]

    gw = SimpleNamespace(
        get_account_health_and_balances=balances,
        get_all_swap_positions=AsyncMock(side_effect=[[] if case == "stalled" else pos(5), pos(15)]),
        get_account_risk_state=AsyncMock(return_value={"atRisk": False}),
    )
    pm.configure_runtime(pending_hedges_provider=lambda: live)
    # Advance evidence during the first recheck of the original signal.
    reads = 1
    reports, _ = await pm._recheck_market_hedges(
        gw, {"SOL": previous}, spot_prices={"SOL": D(100)}
    )
    if case == "new_fill":
        assert reads == 3 and reports["SOL"].net_delta_base == 0
    else:
        assert reads == 2 and reports["SOL"].exit_signal == "emergency_exposure"
