"""Reproduce the gap between market borrow fills and perpetual settlement offline."""

import asyncio
import itertools
import time
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe import setup
from test_market_snipe_latency import real_pipeline
from test_market_snipe_limit_follow import fast  # noqa: F401
from test_market_snipe_limit_risk import MODULE, real_risk

from funding_arb.core.enums import OrderSide, VenueId
from funding_arb.core.types import (
    AccountHealth,
    FillEvent,
    PendingMarketHedge,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
)
from funding_arb.risk import market_snipe
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.server import app as server

HEALTH = AccountHealth(VenueId.OKX, D(100000), D(90000), D(1000), D(100))


def coins(qty):
    return {"SOL": SpotBalanceSnapshot(VenueId.OKX, "SOL", qty, qty, -qty)}


def contracts(qty):
    return [PerpPositionSnapshot(
        VenueId.OKX, "SOL-USDT-SWAP", "SOL", "USDT", qty, mark_price=D(100))]


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.002)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case",
    [
        "before_send",
        "interest",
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
        qty = gw.spot - (D(1) if mismatch else D(".024") if case == "interest" else D(0))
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


@pytest.mark.asyncio
@pytest.mark.parametrize("accident", ["none", "hedge stuck", "position reduced"])
async def test_a_long_catch_is_stopped_only_by_a_real_accident(tmp_path, monkeypatch, accident):
    """TURBO on 2027-01-02 at 14:33: an old position, interest since the start of the task, and
    limit orders sold piece by piece. The patrol took the sales of the moment for exposure.
    """
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    create, runtimes = server.create_app, []

    def capture(**kwargs):
        app = create(**kwargs)
        runtimes.append(app.state.runtimes[VenueId.OKX])
        return app

    monkeypatch.setattr(server, "create_app", capture)
    engine, gw, t = await real_risk(tmp_path, monkeypatch, target="4000")
    await runtimes[0].store.initialize()
    patrol, read = runtimes[0].position_manager, market_snipe.read_frame
    gw.spot, gw.perp, gw.pool, interest = D(-100), D(100), D(0), D(".3")

    async def sample(*args, **kwargs):  # The task itself sees the same account.
        frame, usd = await read(*args, **kwargs)
        return replace(frame, coins=tuple(
            replace(c, spot=gw.spot, perp=gw.perp) if c.symbol == "SOL" else c
            for c in frame.coins)), usd

    async def balances():  # The later of the two, so it shows sales whose hedges it cannot know.
        await asyncio.sleep(.08)
        return HEALTH, coins(gw.spot)

    async def positions():
        await asyncio.sleep(.05)
        return contracts(gw.perp)

    monkeypatch.setattr(MODULE + "read_frame", sample)
    monkeypatch.setattr(MODULE + "cross_interest_since", AsyncMock(return_value=interest))
    gw.get_account_health_and_balances, gw.get_all_swap_positions = balances, positions
    gw.get_account_risk_state = AsyncMock(return_value={"atRisk": False})
    alarms, stop = [], patrol._stop_open_tasks_fn

    async def stopped(ccy, reason):
        alarms.append((time.monotonic(), reason))
        if accident == "none":
            await stop(ccy, reason)

    patrol.configure_runtime(
        gateway_provider=AsyncMock(return_value=gw),
        realized_pnl_provider=AsyncMock(return_value={}),
        stop_open_tasks_fn=stopped, alert_callback=AsyncMock(),
        managed_cap_provider=AsyncMock(return_value=D(0)))

    async def buyers():
        for qty in itertools.cycle(map(D, (".71", "1.27", ".93", "1.59", "1.17"))):
            await gw.buy(qty)
            await asyncio.sleep(.09)

    job = None
    try:
        await engine.control(t.task_id, "start")
        await until(lambda: t.attempts > 1)
        gw.spot -= interest  # 30 USDT, charged during the hours of waiting
        sampled = t.account_rest
        await until(lambda: t.account_rest != sampled)
        gw.pool = D(40)
        await until(lambda: t.limit_held)
        job, rounds, began = asyncio.create_task(buyers()), 0, time.monotonic()
        while not t.runner.done() and not alarms and time.monotonic() - began < 8:
            if time.monotonic() - began > .8 and accident != "none":
                if accident == "hedge stuck":
                    gw.hold_hedge.clear()
                elif gw.perp == 100 + t.acc._taker_signed_base:
                    gw.perp -= D("3.33")
            await patrol.run_patrol_once()
            rounds += 1
            await asyncio.sleep(.01)
        if accident == "none":
            assert not alarms and t.status == "completed", t.snapshot()
            assert rounds > 3 and gw.spot + gw.perp == -interest
        else:
            assert alarms[0][1] == "emergency_exposure"
            assert alarms[0][0] - began < 5  # A stuck hedge has 2 s, and then it is an accident.
    finally:
        gw.hold_hedge.set()
        if job:
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
        await engine.shutdown()
        await runtimes[0].store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["newer sale", "no newer sale", "sibling"])
async def test_what_is_open_when_the_time_of_the_recheck_is_up(case):
    """A catch may last longer. A sale since then has its own deadline, an older one has not."""
    pm = PositionRiskManager()
    now = time.monotonic_ns()
    first = PendingMarketHedge("task", D(-5), D(0), D(0), now)
    newer = PendingMarketHedge(
        "task", D(-15), D(5), D(0), now + 10**9, ((D(-5), D(0)), (D(-5), D(5))))
    live = {"SOL": first if case == "no newer sale" else newer}
    balances, swaps = coins(D(-5) if case == "no newer sale" else D(-15)), contracts(D(5))
    if case == "no newer sale":
        swaps = []
    candidates = {"SOL": first}
    if case == "sibling":  # Its own hedge is missing for good.
        candidates["BTC"] = PendingMarketHedge("btc", D(-5), D(0), D(0), now)
        balances["BTC"] = SpotBalanceSnapshot(VenueId.OKX, "BTC", D(-5), D(-5), D(5))
    gw = SimpleNamespace(
        get_account_health_and_balances=AsyncMock(return_value=(HEALTH, balances)),
        get_all_swap_positions=AsyncMock(return_value=swaps),
        get_account_risk_state=AsyncMock(return_value={"atRisk": False}))
    pm.configure_runtime(pending_hedges_provider=lambda: live)
    reports, _ = await pm._recheck_market_hedges(
        gw, candidates, spot_prices=dict.fromkeys(("SOL", "BTC"), D(100)))
    assert gw.get_account_health_and_balances.await_count == 1
    signals = {ccy: r.exit_signal for ccy, r in reports.items()}
    alarm = "emergency_exposure"
    assert signals == {"newer sale": {"SOL": None}, "no newer sale": {"SOL": alarm},
                       "sibling": {"SOL": None, "BTC": alarm}}[case]


@pytest.mark.parametrize("coins_off, contracts_off, known", [
    ("0", "0", True), ("-.049", "0", True), ("-.051", "0", False), ("0", "-.01", False),
    ("0", ".01", False), ("-1", "1", False)])
def test_only_an_hour_of_interest_may_differ_from_the_fills(coins_off, contracts_off, known):
    """A coin costs 100 USDT here, and 5 USDT may be interest. Contracts are never charged any."""
    pm = PositionRiskManager()
    hedge = PendingMarketHedge("task", D(-115), D(105), D(0), 0, ((D(-110), D(100)),))
    (report,) = pm.evaluate_positions(
        health=HEALTH, balances=coins(D(-115) + D(coins_off)),
        swap_positions=contracts(D(100) + D(contracts_off)), risk_state={"atRisk": False})
    assert report.exit_signal == "emergency_exposure"
    assert pm._matches_market_hedge(report, hedge) is known


@pytest.mark.asyncio
async def test_a_run_that_has_just_ended_still_explains_its_last_sale(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "500")
    engine.confirmation_timeout_ms = 300
    try:
        await engine.control(t.task_id, "start")
        await asyncio.wait_for(t.runner, 5)
        assert t.status == "completed"
        hedge = engine.patrol_hedges()["SOL"]
        assert not hedge.active and (hedge.spot_base, hedge.perp_base) == (-5, 5)
        assert (D(-5), D(0)) in hedge.previous_legs
        t.hedge_failed = True
        assert not engine.patrol_hedges()
        t.hedge_failed = False
        bought, t.acc._taker_signed_base = t.acc._taker_signed_base, D(0)
        assert not engine.patrol_hedges()  # Nobody buys what is missing.
        t.acc._taker_signed_base = bought
        assert engine.patrol_hedges()
        await asyncio.sleep(.31)
        assert not engine.patrol_hedges()
    finally:
        await engine.shutdown()


def test_the_account_sample_is_the_base_unless_a_sale_may_be_missing_in_it():
    coin = SimpleNamespace(symbol="SOL", spot=D("-100.3"), perp=D(100))
    frame = SimpleNamespace(coins=(coin,), loan_quota=None)
    funding = SimpleNamespace(funding_rate=D(0), interval_hours=8)
    risk = market_snipe.MarketSnipeRisk.__new__(market_snipe.MarketSnipeRisk)
    risk._invalidated, risk._frames, risk._sampled_fills = set(), {}, {}
    acc = SimpleNamespace(_maker_signed_base=D(-20), _taker_signed_base=D(20),
                          gross_maker_filled_base=D(20), gross_taker_filled_base=D(20))
    t = SimpleNamespace(task_id="task", ccy="SOL", acc=acc, rates={}, account_rest=None,
                        patrol_history=[(time.monotonic_ns(), D(0), D(0))])
    risk._store_sample(t, (frame, D(1), D(0), market_snipe.now_ms(), 0), funding)
    assert t.account_rest is None
    t.patrol_history = [(time.monotonic_ns() - 6 * 10**9, D(0), D(0))]
    risk._store_sample(t, (frame, D(1), D(0), market_snipe.now_ms() - 3000, 0), funding)
    assert t.account_rest is None  # Read 3 s after the sale, used only now.
    risk._store_sample(t, (frame, D(1), D(0), market_snipe.now_ms(), 0), funding)
    assert t.account_rest == (D("-80.3"), D(80))
