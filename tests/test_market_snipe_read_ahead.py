"""The account sample is renewed in the background, so probes and bursts never wait for it."""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe import D
from test_market_snipe_batch_pace import budgets, pool_empty
from test_market_snipe_log_bugfixes import _make_frame, _make_risk
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.core.enums import InstrumentType, OrderSide, OrderType, VenueId
from funding_arb.core.exceptions import NetworkTransientError
from funding_arb.core.types import OrderRequest, now_ms
from funding_arb.execution.market_snipe import MarketOrder, MarketSnipeRequest, MarketTask
from funding_arb.risk.ledger import ReleasedFrame

MODULE = "funding_arb.risk.market_snipe."


def wire_gaps(task):
    wire = sorted(
        o.timings["wire_send_ts_ms"] for o in task.orders.values()
        if o.request.side == OrderSide.SELL and "wire_send_ts_ms" in o.timings
    )
    return [b - a for a, b in zip(wire, wire[1:], strict=False)]


async def slow_reads(tmp_path, monkeypatch, *, target="500", read_ms=400):
    """A pipeline whose sample lives 2 s and takes `read_ms` to renew after the first one."""
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, target=target, thin=False)
    task.request = task.request.model_copy(update={"retry_interval_ms": 100})
    for name, value in (("IDLE_REFRESH_MS", 2000), ("FRAME_PRE_SEND_HEADROOM_MS", 200),
                        ("BACKGROUND_REFRESH_MS", 500)):
        monkeypatch.setattr(MODULE + name, value, raising=False)
    from funding_arb.risk import market_snipe
    read, reads = market_snipe.read_frame, []

    async def slow(*args, **kwargs):
        reads.append(now_ms())
        if len(reads) > 1:
            await asyncio.sleep(read_ms / 1000)
        return await read(*args, **kwargs)

    monkeypatch.setattr(MODULE + "read_frame", slow)
    return engine, gw, task, state, reads


@pytest.mark.asyncio
async def test_probes_never_pause_for_a_new_account_sample(tmp_path, monkeypatch):
    engine, gw, task, _, reads = await slow_reads(tmp_path, monkeypatch)
    gw.fail_spot_at = {n: pool_empty() for n in range(1, 41)}
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 20)
        assert task.status == "completed", task.snapshot()
        gaps = wire_gaps(task)
        # About four seconds of probing outlive the two-second sample.
        assert max(gaps) < 300, gaps
        assert len(gaps) == 40 and len(reads) >= 4
        # Waiting time is recorded per batch, and no batch waited for a sample.
        sells = [o for o in task.orders.values() if o.request.side == OrderSide.SELL]
        assert not any(o.timings.get("account_sample_ms") for o in sells[1:])
        assert gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_fill_during_a_background_read_drops_it_and_keeps_the_burst_going(tmp_path, monkeypatch):
    engine, gw, task, _, reads = await slow_reads(tmp_path, monkeypatch, target="3500", read_ms=700)
    place, filled_during = gw.place_order, []

    # The pool opens as soon as the first background read is under way.
    async def place_order(req, **kwargs):
        if req.side == OrderSide.SELL and len(reads) < 2:
            raise pool_empty()
        if req.side == OrderSide.SELL:
            filled_during.append(len(reads))
        return await place(req, **kwargs)

    gw.place_order = place_order
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 15)
        assert task.status == "completed", task.snapshot()
        assert budgets(gw)[-3:] == [500, 1000, 2000]
        assert filled_during == [2, 2, 2]  # nothing was sampled again inside the burst
        assert max(wire_gaps(task)[-2:]) < 400, wire_gaps(task)
        assert gw.spot + gw.perp == 0 and engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_failed_background_read_does_not_stop_the_task(tmp_path, monkeypatch):
    engine, gw, task, _, reads = await slow_reads(tmp_path, monkeypatch)
    gw.fail_spot_at = {n: pool_empty() for n in range(1, 21)}
    from funding_arb.risk import market_snipe
    read, statuses = market_snipe.read_frame, set()

    async def flaky(*args, **kwargs):
        if len(reads) == 1:
            reads.append(now_ms())
            raise NetworkTransientError("GET account/balance")
        return await read(*args, **kwargs)

    monkeypatch.setattr(MODULE + "read_frame", flaky)
    notify = engine._notify
    monkeypatch.setattr(engine, "_notify", lambda t: (statuses.add(t.status), notify(t)))
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 20)
        assert task.status == "completed" and "waiting_account" not in statuses, statuses
        assert max(wire_gaps(task)) < 300 and len(reads) >= 3 and task.data_retries == 0
    finally:
        await engine.shutdown()


async def warm_tasks(tmp_path, monkeypatch, age_ms=9000):
    risk, ledger, _, _ = _make_risk(tmp_path)
    tasks = [MarketTask(MarketSnipeRequest(ccy=c, target_notional_usdt=D(500))) for c in ("SOL", "NOT")]
    started, release, calls = asyncio.Event(), asyncio.Event(), []

    async def read(gw, symbol, *args, **kwargs):
        calls.append(symbol)
        started.set()
        await release.wait()
        return _make_frame(now_ms(), symbol), D(9)

    monkeypatch.setattr(MODULE + "read_frame", read)
    for task in tasks:
        risk.acquire_task(task)
        task.control = "run"
        task.gw = SimpleNamespace(get_funding_snapshot=AsyncMock(
            return_value=SimpleNamespace(funding_rate=D("-0.001"), interval_hours=4)))
        risk._fitted_tasks.add(task.task_id)
        stamp = now_ms() - age_ms
        risk._frames[task.task_id] = (_make_frame(stamp, task.ccy), D(1), D(0), stamp, 0)
    return risk, ledger, tasks, started, release, calls


def unknown_order(task):
    req = OrderRequest("unknown", VenueId.OKX, task.spot_symbol, InstrumentType.MARGIN,
                       OrderSide.SELL, OrderType.MARKET, D(5))
    task.track_order(MarketOrder(task.task_id, req, D(500)))


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [
    "none", "own fill", "sibling fill", "settlement", "ledger release", "unresolved order", "paused",
    "fill after the read",
])
async def test_background_sample_replaces_the_old_one_only_if_the_account_did_not_move(
    tmp_path, monkeypatch, change
):
    risk, ledger, (owner, sibling), started, release, calls = await warm_tasks(tmp_path, monkeypatch)
    old = risk._frames[owner.task_id]
    try:
        # The batch goes on with the old sample at once.
        await asyncio.wait_for(risk.prepare(owner), 0.25)
        await asyncio.wait_for(started.wait(), 1)
        assert risk._frames[owner.task_id] is old and risk._sampling_owner is None
        # A sibling neither waits nor queues a second read behind this one.
        await asyncio.wait_for(risk.prepare(sibling), 0.25)
        await asyncio.wait_for(risk.wait_entry(sibling), 0.25)
        if change == "own fill":
            owner.activity_version += 1
        elif change == "sibling fill":
            sibling.activity_version += 1
        elif change == "settlement":
            risk._account_generation += 1
        elif change == "ledger release":
            with ledger.transaction() as db:
                db.execute("UPDATE risk_state SET released=released+1")
        elif change == "unresolved order":
            unknown_order(sibling)
        elif change == "paused":
            sibling.control_version += 1
        release.set()
        await asyncio.wait_for(risk._read_ahead_job, 2)
        assert calls == ["SOL"]
        # It is never swapped in between a batch's check and its order.
        assert risk._frames[owner.task_id] is old
        if change == "fill after the read":
            sibling.activity_version += 1
        await risk.prepare(owner)
        renewed = risk._frames[owner.task_id]
        if change == "none":
            assert renewed[1] == 9 and now_ms() - renewed[0].ts_ms < 2000
        else:
            assert renewed is old
    finally:
        release.set()
        await asyncio.gather(risk._read_ahead_job, return_exceptions=True)
        assert not risk._sample_lock.locked()
        for task in (owner, sibling):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_required_read_does_not_queue_behind_a_useless_background_read(tmp_path, monkeypatch):
    risk, ledger, (owner, sibling), started, release, calls = await warm_tasks(tmp_path, monkeypatch)
    try:
        await risk.prepare(owner)
        await asyncio.wait_for(started.wait(), 1)
        job = risk._read_ahead_job
        # A settled burst invalidates every sample, including the one being read.
        risk._invalidate_frames(sibling.task_id)
        started.clear()
        required = asyncio.create_task(risk._frame(sibling))
        await asyncio.wait_for(started.wait(), 1)
        assert job.cancelled() and calls == ["SOL", "NOT"]
        release.set()
        await asyncio.wait_for(required, 2)
        assert risk._frames[sibling.task_id][1] == 9 and owner.task_id not in risk._frames
    finally:
        release.set()
        for task in (owner, sibling):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_expired_sample_uses_the_read_already_under_way(tmp_path, monkeypatch):
    risk, ledger, (owner, sibling), started, release, calls = await warm_tasks(tmp_path, monkeypatch)
    try:
        await risk.prepare(owner)
        await asyncio.wait_for(started.wait(), 1)
        f, usd, baseline, _, rev = risk._frames[owner.task_id]
        risk._frames[owner.task_id] = (f, usd, baseline, now_ms() - 16000, rev)
        waiting = asyncio.create_task(risk.prepare(owner))
        await asyncio.sleep(0.05)
        assert not waiting.done()  # an expired sample is never used
        release.set()
        await asyncio.wait_for(waiting, 2)
        assert calls == ["SOL"] and risk._frames[owner.task_id][1] == 9
    finally:
        release.set()
        for task in (owner, sibling):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_finishing_a_task_ends_its_background_read(tmp_path, monkeypatch):
    risk, ledger, (owner, sibling), started, release, _ = await warm_tasks(tmp_path, monkeypatch)
    try:
        await risk.prepare(owner)
        await asyncio.wait_for(started.wait(), 1)
        await risk.finish(owner)
        assert risk._read_ahead_job.cancelled() and not risk._sample_lock.locked()
        assert owner.task_id not in risk._frames
    finally:
        release.set()
        ledger.unlock_executor(sibling.task_id)


@pytest.mark.asyncio
async def test_reading_the_account_never_copies_or_changes_the_shared_catalogs():
    """Copying the 1.8 MB of catalogs blocked every order for 140 ms per sample."""
    from copy import deepcopy

    from test_market_snipe_probe_io import sample_gateway

    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import _rule_cache, read_frame

    class Row(dict):
        def __deepcopy__(self, memo):
            raise AssertionError("catalog row copied")

    gw, _ = sample_gateway()
    get, plain = gw.http.get, {}

    async def catalogs(path, params=None, **kwargs):
        rows = await get(path, params=params, **kwargs)
        if (params or {}).get("instType") == "MARGIN" and path.endswith("public/instruments") or (
            path.endswith("interest-free-quota")
        ):
            plain[path] = deepcopy(rows)
            return [Row(r) for r in rows]
        return rows

    gw.http.get = catalogs
    first, _ = await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D("20"), market_snipe=True)
    second, _ = await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D("20"), market_snipe=True)
    assert [c.discounts for c in first.coins] == [c.discounts for c in second.coins]
    cached = {key[0]: rows for key, (_, rows) in _rule_cache(gw).items() if key[0] != "pending"}
    assert len(plain) == 2
    for path, rows in plain.items():
        assert cached[path.removeprefix("/api/v5/")] == rows
    await gw.close()


@pytest.mark.asyncio
async def test_rules_are_renewed_before_they_expire_without_making_a_sample_wait():
    """2026-12-27 11:50:05: every 120 s all rules expired together and both coins stopped."""
    from test_market_snipe_probe_io import sample_gateway

    from funding_arb.core.enums import ArbDirection
    from funding_arb.risk.okx_v2 import MARKET_SNIPE_RULE_REFRESH_MS, _rule_cache, read_frame

    gw, _ = sample_gateway()
    get, release, calls, broken = gw.http.get, asyncio.Event(), [], []

    async def slow_rules(path, params=None, **kwargs):
        if path.endswith(("public/position-tiers", "account/trade-fee")):
            calls.append(path)
            await release.wait()
            if broken:
                raise RuntimeError("rules unavailable")
        return await get(path, params=params, **kwargs)

    async def sample():
        async with asyncio.timeout(2):
            return await read_frame(gw, "SOL", ArbDirection.NEGATIVE, D("20"), market_snipe=True)

    def age(ms):
        for key, (stamp, rows) in [(k, v) for k, v in cache.items() if k[0] != "pending"]:
            cache[key] = stamp - ms, rows

    def stamps():
        return {k: v[0] for k, v in cache.items() if k[0] == "public/position-tiers"}

    async def settle():
        jobs = [v for k, v in cache.items() if k[0] == "pending"]
        await asyncio.gather(*jobs, return_exceptions=True)

    gw.http.get = slow_rules
    try:
        cache = _rule_cache(gw)
        release.set()
        await sample()
        first = len(calls)
        await sample()
        assert first and len(calls) == first  # still young: nothing is read again

        release.clear()
        age(MARKET_SNIPE_RULE_REFRESH_MS + 1)
        aged = stamps()
        await sample()  # served at once although OKX has not answered
        await sample()  # and a second sample does not ask twice
        await asyncio.sleep(0)
        assert len(calls) == 2 * first and stamps() == aged

        broken.append(True)  # a failed renewal keeps the still valid rules
        release.set()
        await settle()
        assert stamps() == aged
        broken.clear()
        await sample()
        await settle()
        assert all(stamps()[k] > aged[k] for k in aged)

        # Past the unchanged limit a sample must wait for new rules.
        release.clear()
        age(120_001)
        with pytest.raises(TimeoutError):
            await sample()
    finally:
        release.set()
        await settle()
        await gw.close()


@pytest.mark.asyncio
async def test_background_read_starts_early_when_the_sample_was_already_old(tmp_path, monkeypatch):
    """2026-12-27 12:37:45: OKX's index time was seconds old, so the sample expired before its renewal."""
    risk, ledger, (owner, sibling), started, release, calls = await warm_tasks(tmp_path, monkeypatch)
    try:
        now = now_ms()
        for task, data_age in ((owner, 11000), (sibling, 4000)):
            risk._frames[task.task_id] = (
                _make_frame(now - data_age, task.ccy), D(1), D(0), now - 4000, 0)
        await risk.prepare(sibling)
        assert risk._read_ahead_job is None  # young in both respects
        # A price that stays old must not cause one read after the other.
        risk._frames[sibling.task_id] = (
            _make_frame(now - 12000, sibling.ccy), D(1), D(0), now - 500, 0)
        await risk.prepare(sibling)
        assert risk._read_ahead_job is None
        await risk.prepare(owner)
        await asyncio.wait_for(started.wait(), 1)
        release.set()
        await asyncio.wait_for(risk._read_ahead_job, 2)
        await risk.prepare(owner)
        assert risk._frames[owner.task_id][1] == 9 and calls == ["SOL"]
    finally:
        release.set()
        for task in (owner, sibling):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome, reads", [("refused", 1), ("filled", 2)])
async def test_required_read_waits_briefly_for_a_sibling_reply_instead_of_starting_over(
    tmp_path, monkeypatch, outcome, reads
):
    risk, ledger, (owner, sibling), started, release, calls = await warm_tasks(
        tmp_path, monkeypatch, age_ms=16000)
    try:
        required = asyncio.create_task(risk.prepare(owner))
        await asyncio.wait_for(started.wait(), 1)
        unknown_order(sibling)  # sent while the account was being read
        release.set()
        await asyncio.sleep(0.03)
        if outcome == "filled":
            sibling.activity_version += 1
        for order in sibling.pending:
            order.rejected = True
        await asyncio.wait_for(required, 2)
        assert len(calls) == reads and risk._frames[owner.task_id][1] == 9
    finally:
        release.set()
        for task in (owner, sibling):
            ledger.unlock_executor(task.task_id)


@pytest.mark.asyncio
async def test_first_probe_after_a_burst_does_not_wait_for_newer_prices(tmp_path, monkeypatch):
    """2026-12-27 16:39 MOVE: every new sample was refused for 6 s because of its oldest index price."""
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, target="3500", thin=False)
    task.request = task.request.model_copy(update={"retry_interval_ms": 200})
    # OKX index prices often lag by a few seconds. The balance in the sample is current.
    state["bulk_stale_ms"] = state["single_price_stale_ms"] = 3000
    # 500 and 1000 fill, then 2000, 1000 and 500 are refused and the burst is settled.
    gw.fail_spot_at = {n: pool_empty() for n in (3, 4, 5)}
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 15)
        assert task.status == "completed", task.snapshot()
        assert budgets(gw)[:6] == [500, 1000, 2000, 1000, 500, 500]
        assert wire_gaps(task)[4] < 1200, wire_gaps(task)
        assert gw.spot + gw.perp == 0 and engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.parametrize("read_after, balance_after, usable", [
    (True, True, True),     # Read after the settlement: old index prices alone do not matter.
    (True, False, False),   # The balance itself is older than the settlement.
    (False, True, False),   # The read began before it: the positions may be missing.
])
def test_sample_with_old_prices_counts_only_when_read_after_the_settlement(
    tmp_path, read_after, balance_after, usable
):
    risk, ledger, _, _ = _make_risk(tmp_path)
    task = MarketTask(MarketSnipeRequest(ccy="SOL", target_notional_usdt=D(500)))
    before = ledger.snapshot()["revision"]
    settled = now_ms() - 1000
    ledger.claim("other", D(100), before, settled - 1, settled, symbol="NOT")
    ledger.release("other", settled)
    revision = ledger.snapshot()["revision"]
    assert revision > before
    frame = replace(_make_frame(settled - 3000), balance_ts=settled + (500 if balance_after else -500))
    sampled = revision if read_after else before
    risk._frames[task.task_id] = (frame, D(1), D(0), now_ms(), sampled)

    assert risk._is_hot_frame_valid(task)[0] is usable

    def claim():
        ledger.claim(task.task_id, D(100), revision, frame.ts_ms, now_ms(), symbol="SOL",
                     sampled_revision=sampled, account_stamp=frame.balance_ts)
    if usable:
        claim()
    else:
        with pytest.raises(ReleasedFrame):
            claim()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["none", "sibling fill"])
async def test_read_after_a_settlement_does_not_hold_up_the_other_coin(tmp_path, monkeypatch, change):
    risk, ledger, (owner, sibling), started, release, calls = await warm_tasks(tmp_path, monkeypatch)
    # Another task's settlement dropped this coin's sample. Its sibling already has a new one.
    risk._frames.pop(owner.task_id)
    reading = asyncio.create_task(risk.prepare(owner))
    try:
        await asyncio.wait_for(started.wait(), 1)
        await asyncio.wait_for(risk.wait_entry(sibling), 0.25)
        assert not reading.done()
        if change == "sibling fill":
            sibling.activity_version += 1
        release.set()
        await asyncio.wait_for(reading, 2)
        # A fill meanwhile may be missing from the sample, so that one is read again.
        assert calls == (["SOL"] if change == "none" else ["SOL", "SOL"])
        assert risk._is_hot_frame_valid(owner)[0] and risk._sampling_owner is None
    finally:
        release.set()
        await asyncio.gather(reading, return_exceptions=True)
        for task in (owner, sibling):
            ledger.unlock_executor(task.task_id)
