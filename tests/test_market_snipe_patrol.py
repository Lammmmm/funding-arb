"""Reproduce the gap between market borrow fills and perpetual settlement offline."""

import asyncio
from decimal import Decimal as D
from unittest.mock import AsyncMock

import pytest
from test_market_snipe_latency import real_pipeline

from funding_arb.core.enums import OrderSide, VenueId
from funding_arb.core.types import (
    AccountHealth,
    FillEvent,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
)
from funding_arb.server import app as server


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.002)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "before_send",
        "in_flight",
        "stale",
        "confirmed",
        "manual_pause",
        "reject",
        "reject_race",
        "stuck",
        "foreign",
        "forced",
        "late_forced",
        "empty_risk",
        "margin",
        "missing_recheck",
        "residual",
        "risk_read_failed",
        "evidence_failed",
        "passive",
        "unknown",
    ],
)
async def test_market_hedge_during_position_patrol(tmp_path, monkeypatch, case):
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    create = server.create_app
    runtimes = []

    def capture(**kwargs):
        app = create(**kwargs)
        runtimes.append(app.state.runtimes[VenueId.OKX])
        return app

    monkeypatch.setattr(server, "create_app", capture)
    engine, gw, task, _ = await real_pipeline(tmp_path, monkeypatch, "1500")
    rt = runtimes[0]
    await rt.store.initialize()
    patrol = rt.position_manager
    # Retain the application's actual managed-coin, pause/settle and cap callbacks.
    stop = AsyncMock(wraps=patrol._stop_open_tasks_fn)
    read = asyncio.Event()
    allow_book, allow_terminal = asyncio.Event(), asyncio.Event()
    calls = 0

    async def balances():
        nonlocal calls
        calls += 1
        if case == "missing_recheck" and calls == 2:
            raise ValueError("no account data")
        health = AccountHealth(
            VenueId.OKX, D(100000), D(90000), D(1000), D(4) if case == "margin" else D(100)
        )
        mismatch = case == "foreign" or (case == "residual" and calls >= 2)
        qty = gw.spot - (D(1) if mismatch else D(0))
        return health, {"SOL": SpotBalanceSnapshot(VenueId.OKX, "SOL", qty, qty, -qty)}

    async def positions():
        if not gw.perp:
            return []
        return [
            PerpPositionSnapshot(
                VenueId.OKX, "SOL-USDT-SWAP", "SOL", "USDT", gw.perp, mark_price=D(100)
            )
        ]

    async def pnl(*args):
        read.set()
        if case == "stale":
            allow_book.set()
            await until(lambda: gw.perp == 5)
        return {}

    gw.get_account_health_and_balances = balances
    gw.get_all_swap_positions = positions
    gw.get_account_risk_state = AsyncMock(return_value={"atRisk": case == "forced"})
    patrol.configure_runtime(
        gateway_provider=AsyncMock(return_value=gw),
        realized_pnl_provider=pnl,
        stop_open_tasks_fn=stop,
        alert_callback=AsyncMock(),
    )
    if case == "late_forced":
        gw.get_account_risk_state = AsyncMock(side_effect=[{"atRisk": False}, {"atRisk": True}])
    if case == "empty_risk":
        gw.get_account_risk_state = AsyncMock(side_effect=[{"atRisk": False}, {}])
    if case == "risk_read_failed":
        gw.get_account_risk_state = AsyncMock(side_effect=RuntimeError("unavailable"))
    if case == "evidence_failed":

        def broken():
            raise ValueError("unavailable")

        patrol.configure_runtime(pending_hedges_provider=broken)
    # Deliver a fill before the order terminal message. In the confirmed case let
    # the terminal through and use a normal per-task exposure cap to hold batch 2.
    if case == "confirmed":
        task.request = task.request.model_copy(update={"max_unhedged_usdt": D(1100)})
        allow_terminal.set()
    publish = gw.event_bus.publish
    liquid = engine._liquid_books

    async def fill_first(event):
        await publish(event)
        if isinstance(event, FillEvent) and event.side == OrderSide.SELL:
            await allow_terminal.wait()

    async def books(t, *, budget=None, hedge_qty=None):
        if hedge_qty is not None:
            await allow_book.wait()
        return await liquid(t, budget=budget, hedge_qty=hedge_qty)

    gw.event_bus.publish = fill_first
    engine._liquid_books = books
    if case == "in_flight":
        gw.hold_hedge.clear()
        allow_book.set()
    if case == "stuck":
        engine.confirmation_timeout_ms = 200
    if case == "passive":
        patrol._last_leg_snapshot["SOL"] = (D(-5), D(5))
    gw.fail_hedge = case in {"reject", "reject_race"}
    job = None
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.spot_notional == 500)
        if case == "confirmed":
            await until(lambda: task.successes == 1 and task.status == "waiting_hedge")
        if case == "in_flight":
            await until(lambda: len(gw.requests) == 2)
        if case == "unknown":
            task.pending[0].error = "unknown acknowledgement"
        assert gw.perp == 0
        job = asyncio.create_task(patrol.run_patrol_once())
        await asyncio.wait_for(read.wait(), 2)
        immediate = case in {
            "foreign",
            "forced",
            "margin",
            "passive",
            "unknown",
            "risk_read_failed",
            "evidence_failed",
        }
        if immediate or case == "stuck":
            await until(lambda: stop.await_count == 1)
            assert task.control == "pause"
        elif case == "manual_pause":
            await engine.control(task.task_id, "pause")
        else:
            await asyncio.sleep(0.02)
            assert not stop.await_count
        allow_book.set()
        gw.hold_hedge.set()
        if case == "reject":
            await until(lambda: task.hedge_failed)
        if case in {"missing_recheck", "residual", "late_forced", "empty_risk"}:
            await until(lambda: stop.await_count == 1)
        allow_terminal.set()
        await asyncio.wait_for(task.runner, 5)
        (report,) = await asyncio.wait_for(job, 5)
        if case == "late_forced":
            stop.assert_awaited_once_with("SOL", "forced_repay_risk")
            assert report.exit_signal == "forced_repay_risk"
        if case in {"reject", "reject_race"}:
            assert task.status == "reconciling" and task.hedge_failed and gw.perp == 0
            assert [r.side for r in gw.requests] == [OrderSide.SELL, OrderSide.BUY]
            # The second approval can win the race against a rejection. Its reservation
            # stays frozen too, but no second sell may reach the gateway.
            reserved = engine.risk.ledger.other_reserved_usd()
            assert reserved in ({500, 1500} if case == "reject_race" else {500})
            return
        if immediate or case in {
            "stuck",
            "manual_pause",
            "missing_recheck",
            "residual",
            "late_forced",
            "empty_risk",
        }:
            assert task.status == "paused" and gw.perp == 5
        else:
            assert not stop.await_count and report.exit_signal is None
            assert task.status == "completed" and gw.perp == 15
            assert [
                r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL
            ] == [500, 1000]
            assert sum(r.side == OrderSide.BUY for r in gw.requests) == 2
        assert gw.spot + gw.perp == 0 and not task.pending and not task.hedge_failed
        assert engine.risk.ledger.other_reserved_usd() == 0
    finally:
        allow_book.set()
        allow_terminal.set()
        gw.hold_hedge.set()
        if job and not job.done():
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
        await engine.shutdown()
        await rt.store.close()


@pytest.mark.asyncio
async def test_patrol_timeout_keeps_only_unresolved_coin_halted():
    """A stalled second hedge must not discard a fresh, balanced first coin."""
    import time
    from types import SimpleNamespace

    from funding_arb.core.types import PendingMarketHedge
    from funding_arb.risk.position_manager import PositionRiskManager

    pm = PositionRiskManager()
    health = AccountHealth(VenueId.OKX, D(100000), D(90000), D(1000), D(100))
    balances = {c: SpotBalanceSnapshot(VenueId.OKX, c, D(-5), D(-5), D(5)) for c in ("BTC", "SOL")}
    btc = PerpPositionSnapshot(VenueId.OKX, "BTC-USDT-SWAP", "BTC", "USDT", D(5), mark_price=D(100))
    gw = SimpleNamespace(
        get_account_health_and_balances=AsyncMock(return_value=(health, balances)),
        get_account_risk_state=AsyncMock(return_value={"atRisk": False}),
        get_all_swap_positions=AsyncMock(side_effect=[[], [btc], [btc]]),
    )
    now = time.monotonic_ns()
    evidence = {
        "BTC": PendingMarketHedge("btc", D(-5), D(0), D(0), now + 50_000_000),
        "SOL": PendingMarketHedge("sol", D(-5), D(0), D(0), now + 1_000_000_000),
    }
    stop = AsyncMock()
    pm.configure_runtime(
        gateway_provider=AsyncMock(return_value=gw),
        managed_ccys_provider=AsyncMock(return_value=set(balances)),
        spot_prices_provider=AsyncMock(return_value=dict.fromkeys(balances, D(100))),
        pending_hedges_provider=lambda: evidence,
        stop_open_tasks_fn=stop,
    )
    btc_report, sol_report = await pm.run_patrol_once()
    assert btc_report.exit_signal is None and btc_report.net_delta_base == 0
    assert sol_report.exit_signal == "emergency_exposure"
    stop.assert_awaited_once_with("SOL", "emergency_exposure")
    assert set(pm.unresolved_blocks()) == {"SOL"}
