"""Batch sizing at the account limit, smaller retries inside a burst, and :58-:59 pacing."""

import asyncio
import threading
import time
from types import SimpleNamespace

import pytest
from test_market_snipe import D, finish_task, setup
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.core import release_window
from funding_arb.core.enums import OrderSide
from funding_arb.core.exceptions import GatewayError
from funding_arb.risk.market_snipe import LeverageFitDenied
from funding_arb.risk.v2 import Evaluator


def budgets(gw):
    return [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL]


def pool_empty():
    return GatewayError("platform's loan quota is insufficient", code="51008")


@pytest.mark.asyncio
async def test_batch_shrinks_to_the_account_borrow_limit(tmp_path, monkeypatch):
    """2026-12-27 MOVE: target 6000 U while the account may only borrow about 3116 U."""
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, target="6000", thin=False)
    task.request = task.request.model_copy(update={"auto_fit_leverage": True})
    state["surplus"] = "31.16"  # at a price of 100
    fit, fits = engine.risk._fit_leverage, []

    async def observe(t, *args, **kwargs):
        fits.append(t.spot_notional)
        return await fit(t, *args, **kwargs)

    monkeypatch.setattr(engine.risk, "_fit_leverage", observe)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        sent = budgets(gw)
        assert sent[:2] == [500, 1000]
        # The third batch would have doubled to 2000 and passed the limit.
        assert len(sent) == 3 and 1550 <= sent[2] <= 1616, sent
        assert sum(sent) <= D("3116")
        # Nothing useful is left to borrow, so the task stops and says why.
        assert task.status == "paused" and "可借币额度" in task.error, task.error
        assert "剩余 2916.00 USDT" in task.error
        # No lower leverage raises this limit, so the burst never stopped to try one.
        assert fits == [0]
        assert abs(gw.spot + gw.perp) < task.perp_meta.lot_size and not task.pending
        assert engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_sizing_a_batch_down_never_holds_up_the_burst(tmp_path, monkeypatch):
    """2026-12-27 16:39 MOVE: the full limit report froze every task and hedge for 0.47 s."""
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, target="6000", thin=False)
    task.request = task.request.model_copy(update={"auto_fit_leverage": True})
    state["surplus"] = "31.16"  # at a price of 100
    report, reports, gaps = Evaluator.report, [], []

    def slow(self, *args, **kwargs):
        reports.append((len(budgets(gw)), threading.current_thread() is threading.main_thread()))
        time.sleep(0.3)  # eight held coins with about 90 tiers a leg take this long
        return report(self, *args, **kwargs)

    async def heartbeat():
        while True:
            started = time.monotonic()
            await asyncio.sleep(0.005)
            gaps.append(time.monotonic() - started)

    monkeypatch.setattr(Evaluator, "report", slow)
    beat = asyncio.create_task(heartbeat())
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        sent = budgets(gw)
        assert sent[:2] == [500, 1000] and len(sent) == 3 and 1550 <= sent[2] <= 1616, sent
        # A smaller batch needs no report. Only the final refusal explains itself.
        assert [count for count, _ in reports if 0 < count < 3] == []
        assert reports and not any(on_loop for _, on_loop in reports)
        assert max(gaps) < 0.2, max(gaps)
        assert task.status == "paused" and "可借币额度" in task.error, task.error
        assert abs(gw.spot + gw.perp) < task.perp_meta.lot_size and not task.pending
    finally:
        beat.cancel()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_rejected_large_batch_retries_smaller_at_once(tmp_path):
    engine, gw, t, _ = await setup(tmp_path, "8000")
    # Retry spacing is a minute, so any wait on it would time the test out.
    t.request = t.request.model_copy(update={"retry_interval_ms": 60000})
    gw.fail_spot_at = {4: pool_empty(), 7: pool_empty()}
    try:
        await engine.control(t.task_id, "start")
        async with asyncio.timeout(5):
            while len(budgets(gw)) < 9 and t.control == "run" and t.status != "waiting_inventory":
                await asyncio.sleep(0.005)
        # 4000 fails, then 2000, 1000, fails at 500 and only then waits.
        assert budgets(gw)[:7] == [500, 1000, 2000, 4000, 2000, 1000, 500]
        assert t.status == "waiting_inventory" and len(budgets(gw)) == 7
    finally:
        await engine.control(t.task_id, "stop")
        await engine.shutdown()


@pytest.mark.asyncio
async def test_step_down_keeps_the_sample_and_grows_again_from_500(tmp_path, monkeypatch):
    """Real risk and ledger: no new account sample between the rejection and the retries."""
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, target="5000", thin=False)
    task.request = task.request.model_copy(update={"retry_interval_ms": 60000})
    gw.fail_spot_at = {3: pool_empty()}
    before, place = [], gw.place_order

    def samples():
        return sum(path == "account/interest-limits" for path, _ in state["calls"])

    async def observe(req, **kwargs):
        if req.side == OrderSide.SELL:
            before.append((samples(), engine.risk.ledger.other_reserved_usd()))
        return await place(req, **kwargs)

    gw.place_order = observe
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        # 2000 refused: 1000, then 500, then the ladder starts over.
        assert budgets(gw) == [500, 1000, 2000, 1000, 500, 1000, 1000]
        assert len({count for count, _ in before}) == 1
        # Each reservation covers everything filled on this sample plus the batch.
        assert [int(usd) for _, usd in before] == [500, 1500, 3500, 2500, 3000, 4000, 5000]
        assert gw.spot + gw.perp == 0 and engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_batch_shrinks_to_the_tier_cap_and_never_passes_it(tmp_path, monkeypatch):
    """The 1000 U minimum belongs to the margin floor. Another limit still gets its 800 U."""
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, target="6000", thin=False)
    check, limit, admitted = Evaluator.fast_admit_burst, D("2300"), []

    def floor(self, cumulative_usd, *args, **kwargs):
        if cumulative_usd > limit:
            return dict(ok=False, reason_code="tier_cap", tier_cap_usd=limit,
                        published_tier_cap_usd=limit)
        return check(self, cumulative_usd, *args, **kwargs)

    report = Evaluator.report

    def denied(self, amount, *args, **kwargs):
        result = report(self, amount, *args, **kwargs)
        return dict(result, max_open=min(result["max_open"], limit), bottleneck="MM")

    claim = engine.risk.ledger.claim
    monkeypatch.setattr(
        engine.risk.ledger, "claim", lambda o, usd, *a, **k: (admitted.append(usd), claim(o, usd, *a, **k))[1]
    )
    monkeypatch.setattr(Evaluator, "fast_admit_burst", floor)
    monkeypatch.setattr(Evaluator, "report", denied)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert budgets(gw)[:2] == [500, 1000] and 700 <= budgets(gw)[2] <= 800
        assert max(admitted) <= limit and len(budgets(gw)) == 3
        assert task.status == "paused", task.error
        assert "账户可借币额度或仓位档位已用满" in task.error, task.error
        assert task.snapshot()["auto_resume"] is False and task.halted
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_unfittable_leverage_mid_run_shrinks_instead_of_pausing(tmp_path, monkeypatch):
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, target="3000", thin=False)
    task.request = task.request.model_copy(update={"auto_fit_leverage": True})
    check, fits = Evaluator.fast_admit_burst, 0

    def low_tier(self, cumulative_usd, *args, **kwargs):
        # The current leverage carries 1200 U; a lower one would carry more.
        if cumulative_usd > 1200:
            return dict(
                ok=False, reason_code="tier_cap", tier_cap_usd=D(1200), published_tier_cap_usd=D(9000)
            )
        return check(self, cumulative_usd, *args, **kwargs)

    fit, report = engine.risk._fit_leverage, Evaluator.report

    async def refused(t, frame, usd, **kwargs):
        nonlocal fits
        if "spot_price" not in kwargs:
            return await fit(t, frame, usd, **kwargs)
        fits += 1
        raise LeverageFitDenied("完整目标超过交易所公开最高梯度档位，未自动调整杠杆")

    monkeypatch.setattr(engine.risk, "_fit_leverage", refused)
    monkeypatch.setattr(Evaluator, "fast_admit_burst", low_tier)
    monkeypatch.setattr(
        Evaluator, "report", lambda self, *a, **k: dict(report(self, *a, **k), max_open=D(1200))
    )
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 15)
        # The refused fit re-samples the account, so the cap applies to new fills only.
        assert task.status == "completed", task.snapshot()
        assert fits and budgets(gw)[0] == 500 and max(budgets(gw)) <= 1200
        assert sum(budgets(gw)) == 3000 and abs(gw.spot + gw.perp) < task.perp_meta.lot_size
    finally:
        await engine.shutdown()


HOUR = 1_798_333_200_000  # 2026-12-27 01:00:00 UTC, a whole hour


def at(minute, second=0.0):
    return HOUR + int((minute * 60 + second) * 1000)


@pytest.mark.parametrize(
    "ts,base,running,expected",
    [
        (at(30), 1000, 2, 1000),
        (at(57, 57.5), 1000, 2, 500),  # up to the start of the window
        (at(57, 57.99), 1000, 2, 200),
        (at(57, 58), 1000, 2, 200),
        (at(58), 1000, 1, 200),
        (at(59, 29.9), 1000, 2, 200),
        (at(59, 30), 1000, 2, 1000),
        (at(0), 1000, 2, 1000),
        (at(58), 1000, 5, 500),  # ten entries per second for all tasks together
        (at(58), 1000, 20, 1000),
        (at(58), 100, 2, 100),  # never slower than the task's own setting
        (at(57), 60000, 1, 58000),
        (at(10), 60000, 1, 60000),
    ],
)
def test_retry_spacing_around_the_release_window(ts, base, running, expected):
    assert release_window.retry_delay_ms(base, ts, running) == expected


def test_account_sample_is_renewed_shortly_before_each_peak():
    due = release_window.sample_before_peak
    for peak in (58, 59):
        assert not due(at(peak, -9), at(peak, -20))
        assert due(at(peak, -7), at(peak, -12))
        assert not due(at(peak, -5), at(peak, -6))  # already renewed
        assert not due(at(peak, -1), at(peak, -12))  # too late to finish in time
        assert not due(at(peak, 1), at(peak, -12))
    assert not due(at(30), at(29))


@pytest.mark.asyncio
async def test_probes_speed_up_inside_the_window_only(tmp_path, monkeypatch):
    engine, gw, t, _ = await setup(tmp_path, "500")
    t.request = t.request.model_copy(update={"retry_interval_ms": 1000})
    clock = {"ts": at(58)}
    # Finished tasks stay listed with control == "run" and must not take a share.
    done = asyncio.get_running_loop().create_future()
    done.set_result(None)
    for n in range(10):
        engine.tasks[f"msfinished{n}"] = SimpleNamespace(control="run", runner=done)
    monkeypatch.setattr(
        "funding_arb.execution.market_snipe.retry_delay_ms",
        lambda base, ts, running: release_window.retry_delay_ms(base, clock["ts"], running),
    )
    gw.fail_spot_at = {n: pool_empty() for n in range(1, 8)}
    place = gw.place_order

    async def leave_window(req, **kwargs):
        if len(budgets(gw)) == 5:
            clock["ts"] = at(5)
        return await place(req, **kwargs)

    gw.place_order = leave_window
    try:
        await engine.control(t.task_id, "start")
        assert (await finish_task(engine, t))["status"] == "completed"
        wire = [o.timings["wire_send_ts_ms"] for o in t.orders.values() if o.request.side == OrderSide.SELL]
        gaps = [b - a for a, b in zip(wire, wire[1:], strict=False)]
        assert all(199 <= g < 400 for g in gaps[:5]) and all(g >= 999 for g in gaps[5:]), gaps
    finally:
        for n in range(10):
            del engine.tasks[f"msfinished{n}"]
        await engine.shutdown()


@pytest.mark.parametrize(("status", "others", "resting", "expected"), [
    ("waiting_inventory", "waiting_grade", [], 200),  # the others send nothing
    ("waiting_inventory", "waiting_grade", ["order"], 800),  # but for what they still sell
    ("waiting_inventory", "waiting_basis", [], 800),  # may send at any moment
    ("waiting_grade", "waiting_grade", [], 800),  # no more checks than before
    ("waiting_grade", "waiting_inventory", [], 800),
])
@pytest.mark.asyncio
async def test_tasks_waiting_for_their_grade_do_not_slow_down_the_others(
        tmp_path, monkeypatch, status, others, resting, expected):
    engine, _, t, _ = await setup(tmp_path, "500")
    monkeypatch.setattr(
        "funding_arb.execution.market_snipe.retry_delay_ms",
        lambda base, ts, running: release_window.retry_delay_ms(base, at(58), running),
    )
    t.request = t.request.model_copy(update={"retry_interval_ms": 1000})
    t.status, t.runner = status, asyncio.get_running_loop().create_future()
    listed = {f"ms{n}": SimpleNamespace(status=others, resting=resting, runner=t.runner) for n in range(7)}
    try:
        assert engine._retry_delay_ms(t) == 200
        engine.tasks.update(listed)
        assert engine._retry_delay_ms(t) == expected
    finally:
        for key in listed:
            engine.tasks.pop(key, None)
        t.runner = None
        await engine.shutdown()


@pytest.mark.asyncio
async def test_sample_is_renewed_for_a_peak_only_while_idle(tmp_path, monkeypatch):
    engine, gw, task, state = await sample_pipeline(tmp_path, monkeypatch, target="1500", thin=False)
    task.request = task.request.model_copy(update={"retry_interval_ms": 100})
    gw.fail_spot_at = {n: pool_empty() for n in range(1, 6)}
    renewals = []

    def due(ts_ms, sampled_ts_ms):
        # One peak: renew the first sample once, as the real rule does.
        if len(renewals) < 1 and len(budgets(gw)) >= 2:
            renewals.append(sampled_ts_ms)
            return True
        return False

    monkeypatch.setattr("funding_arb.risk.market_snipe.sample_before_peak", due)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        assert sum(path == "account/interest-limits" for path, _ in state["calls"]) == 2
        assert budgets(gw)[5:] == [500, 1000] and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()
