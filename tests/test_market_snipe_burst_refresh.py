"""Exercise real V2 admission, the order-intent store and offline gateway."""

import asyncio
from decimal import Decimal as D

import pytest
from test_market_snipe_latency import real_pipeline

from funding_arb.core.enums import OrderSide
from funding_arb.core.types import now_ms
from funding_arb.execution.market_snipe import InsufficientDepth, MarketSnipeRequest, MarketTask


async def until(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(0.002)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["transient", "persistent", "pause"])
async def test_depth_after_second_pair(tmp_path, monkeypatch, mode):
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    engine, gw, t, calls = await real_pipeline(tmp_path, monkeypatch, "4000")
    liquid = engine._liquid_books
    thin = asyncio.Event()
    at_gap = []

    async def depth(task, *, budget=None, hedge_qty=None):
        if budget == 2000 and (not thin.is_set() or mode != "transient"):
            # Live sequence: first two pairs are already settled when depth disappears.
            await until(lambda: gw.perp == 15 and not t.pending)
            if not thin.is_set():
                at_gap.append(len(calls))
                thin.set()
                asyncio.get_running_loop().call_later(0.01, t.book_changed.set)
            raise InsufficientDepth("2000 USDT depth not yet available")
        return await liquid(task, budget=budget, hedge_qty=hedge_qty)

    engine._liquid_books = depth
    try:
        await engine.control(t.task_id, "start")
        await asyncio.wait_for(thin.wait(), 4)
        if mode != "transient":
            if mode == "persistent":
                await until(
                    lambda: (
                        t.status == "waiting_depth" and not engine.risk.ledger.has_owner(t.task_id)
                    )
                )
            await engine.control(t.task_id, "pause")
        await asyncio.wait_for(t.runner, 6)
        sold = [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL]
        if mode == "transient":
            assert sold == [500, 1000, 2000, 500]
            assert t.status == "completed" and gw.perp == 40
            assert len(calls) == at_gap[0], "brief thin book forced a full V2 resample"
        else:
            assert sold == [500, 1000] and t.status == "paused"
        assert gw.spot + gw.perp == 0 and not t.pending
        assert engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stage", ["claim", "before_wire", "external", "persistent", "reduce_only", "pause"]
)
async def test_sibling_release_during_admission(tmp_path, monkeypatch, stage):
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    engine, gw, t, calls = await real_pipeline(tmp_path, monkeypatch, "500")
    risk = engine.risk
    sibling = MarketTask(MarketSnipeRequest(ccy="BTC", target_notional_usdt=D(500)))
    admit = risk._admit_with_frame
    send = gw.place_order
    invalidations = []

    async def settle():
        # This is the same release path used after a sibling's paired fills.
        await asyncio.sleep(0.004)
        stamp = now_ms()
        risk.ledger.claim(
            sibling.task_id, D(500), risk.ledger.snapshot()["revision"], stamp, stamp, symbol="BTC"
        )
        if stage == "external":
            await asyncio.to_thread(risk.ledger.release, sibling.task_id, stamp)
        else:
            await risk.release_inflight(sibling)
        invalidations.append(len(calls))
        if stage == "pause":
            await engine.control(t.task_id, "pause")
        if stage == "reduce_only":
            risk.risk_config_provider = lambda: cfg.model_copy(update={"reduce_only_mode": True})

    cfg = risk._cfg()

    async def intervene(*args, **kwargs):
        if stage == "claim" and not invalidations:
            await settle()
        return await admit(*args, **kwargs)

    async def post(req, **kwargs):
        if (
            req.side == OrderSide.SELL
            and stage != "claim"
            and (not invalidations or stage == "persistent")
        ):
            await settle()
        return await send(req, **kwargs)

    risk._admit_with_frame = intervene
    gw.place_order = post
    try:
        await engine.control(t.task_id, "start")
        if stage == "persistent":
            # Immediate rechecks stay bounded, then the task backs off with
            # nothing sent or reserved. It keeps running until told to pause.
            async with asyncio.timeout(5):
                while t.status != "waiting_account":
                    await asyncio.sleep(0.005)
            assert t.control == "run" and t.next_retry_ts_ms - now_ms() > 500
            assert len(invalidations) == 3 and "连续失效" in t.error
            assert risk.ledger.other_reserved_usd() == 0
            await engine.control(t.task_id, "pause")
        await asyncio.wait_for(t.runner, 5)
        assert invalidations
        if stage in {"claim", "before_wire", "external"}:
            assert t.status == "completed", t.error
            assert len(calls) > invalidations[0]
            assert [r.side for r in gw.requests] == [OrderSide.SELL, OrderSide.BUY]
            assert t.attempts == t.successes == 1
        else:
            assert t.status == "paused", t.error
            assert not gw.requests and t.attempts == 0
            if stage == "persistent":
                assert len(invalidations) == 3
        assert not t.pending and gw.spot + gw.perp == 0
        assert risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_active_ledger_connection_sees_committed_changes_and_rejects_other_risks(tmp_path):
    from funding_arb.risk.ledger import AdmissionDenied, ReleasedFrame, RiskLedger

    ledger = RiskLedger(tmp_path / "risk.sqlite")
    ledger.lock_executor("active")
    try:
        stamp = now_ms()
        ctx = ledger.burst_read_context("active", "SOL")
        rev = ctx["revision"]
        assert ledger._executor_db is not None
        await asyncio.to_thread(ledger.claim, "sibling", D(500), rev, stamp, stamp, symbol="BTC")
        assert ledger.burst_read_context("active", "SOL")["other_marginal"]["notional_usd"] == 500
        await asyncio.to_thread(ledger.release, "sibling", stamp + 1)
        rev2, released = ledger.fast_watermark()
        assert released == stamp + 1 and rev2 > rev
        with pytest.raises(ReleasedFrame):
            ledger.claim("active", D(500), rev2, stamp, stamp + 2, symbol="SOL")
        for revision, when in ((rev, stamp + 2), (rev2, stamp + 21000)):
            with pytest.raises(AdmissionDenied) as err:
                ledger.claim("active", D(500), revision, stamp, when, symbol="SOL")
            assert not isinstance(err.value, ReleasedFrame)
        with ledger.transaction() as db:
            db.execute("UPDATE risk_state SET reducing=1")
        with pytest.raises(AdmissionDenied) as err:
            ledger.claim("active", D(500), rev2, stamp, stamp + 3, symbol="SOL")
        assert not isinstance(err.value, ReleasedFrame)
        assert not ledger.has_owner("active")
    finally:
        ledger.unlock_executor("active")
    assert ledger._executor_db is None


@pytest.mark.asyncio
async def test_intents_durable_atomic_and_independent_of_history_reader(tmp_path):
    import sqlite3

    from funding_arb.storage.market_snipe import MarketSnipeStore

    path = tmp_path / "market.sqlite"
    store = MarketSnipeStore(path)
    await store.initialize()
    try:
        await asyncio.gather(
            *(store.save_intent(str(i), {"task": i}, {"order": i}, str(i)) for i in range(12))
        )
        with sqlite3.connect(path) as db:
            assert db.execute("SELECT count(*) FROM market_snipe_orders").fetchone()[0] == 12
            db.execute("""CREATE TRIGGER fail_order BEFORE INSERT ON market_snipe_orders
                          BEGIN SELECT RAISE(ABORT, 'intent blocked'); END""")
        with pytest.raises(sqlite3.IntegrityError, match="intent blocked"):
            await store.save_intent("failed", {"task": 99}, {"order": 99}, "failed")
        with store._lock:
            assert store._writer.execute("PRAGMA synchronous").fetchone()[0] == 2
            assert not store._writer.in_transaction
        await store.put("tasks", "extra", {"task": 13})
    finally:
        await asyncio.to_thread(store.close_writer)
    assert store._writer is None
    rows = await MarketSnipeStore(path).load()
    assert sorted(t["task"] for t in rows["tasks"]) == list(range(12)) + [13]
    assert sorted(o["order"] for o in rows["orders"]) == list(range(12))
