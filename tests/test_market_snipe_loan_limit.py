"""OKX lends an account only so many coins. The target never asks for more than that."""

import asyncio
from types import SimpleNamespace

import pytest
from test_market_snipe import D
from test_market_snipe_batch_pace import budgets, pool_empty
from test_market_snipe_limit_follow import flat
from test_market_snipe_limit_risk import real_risk
from test_market_snipe_margin_room import fit_leverage, run_until
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.execution.market_snipe import MarketSnipeUpdate

MODULE = "funding_arb.risk.market_snipe."


async def rig(tmp_path, monkeypatch, quota, *, used="0", target="5000"):
    """The real risk check on an account that OKX lends ``quota`` SOL at most, at 100 U each."""
    engine, gw, task, state = await sample_pipeline(
        tmp_path, monkeypatch, target=target, thin=False)
    task.request = task.request.model_copy(update={"retry_interval_ms": 100})
    for name, value in (("IDLE_REFRESH_MS", 500), ("FRAME_PRE_SEND_HEADROOM_MS", 200),
                        ("BACKGROUND_REFRESH_MS", 300)):
        monkeypatch.setattr(MODULE + name, value)
    state["loan"] = dict(quota=D(quota), used=D(used))
    limit_loans(gw, state["loan"])
    return engine, gw, task, state


def limit_loans(gw, loan):
    get = gw.http.get

    async def limited(path, params=None, **kwargs):
        rows = await get(path, params=params, **kwargs)
        if path.endswith("account/interest-limits"):
            # What was caught shows in the next sample, as it does at the exchange.
            lent = loan["used"] - gw.spot
            for record in rows[0]["records"]:
                record.update(loanQuota=str(loan["quota"]), usedLmt=str(lent),
                              surplusLmt=str(max(D(0), loan["quota"] - lent)))
        return rows

    gw.http.get = limited


@pytest.mark.asyncio
@pytest.mark.parametrize("quota, used, low", [("20", "0", 1900), ("60", "46", 1300), ("6", "0", 500)])
async def test_the_target_is_what_okx_lends_and_reaching_it_completes_the_task(
    tmp_path, monkeypatch, quota, used, low
):
    """Before, the task caught as much and then ended with an error, its target still 5000."""
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, quota, used=used)
    most = (D(quota) - D(used)) * 100
    seen = []
    send = gw.place_order

    async def place_order(*args, **kwargs):
        seen.append(task.request.target_notional_usdt)
        return await send(*args, **kwargs)

    gw.place_order = place_order
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and not task.error, (task.status, task.error)
        assert low <= sum(budgets(gw)) <= most
        assert abs(gw.spot + gw.perp) < task.perp_meta.lot_size
        assert seen and all(t <= most for t in seen), seen  # Known before the first order.
        shown = task.snapshot()
        assert D(shown["target_notional_usdt"]) <= most
        assert f"OKX 最多借给这个账户 {quota} SOL，目标从 5,000 U 改为" in shown["loan_note"]
        assert engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_target_within_the_limit_is_left_alone(tmp_path, monkeypatch):
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, "100", target="2000")
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and sum(budgets(gw)) == 2000
        assert task.request.target_notional_usdt == 2000
        assert task.wanted_usdt is None and not task.snapshot()["loan_note"]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_nothing_left_to_borrow_stops_before_the_first_order(tmp_path, monkeypatch):
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, "46", used="45.5")
    try:
        await run_until(engine, task, "paused", "completed")
        assert task.status == "paused" and not gw.requests and not task.keep_running
        assert "OKX 最多借给这个账户 46 SOL，已经借了 46，不能再抢" in task.error, task.error
        assert task.request.target_notional_usdt == 5000
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_more_room_gives_the_target_back_and_it_survives_a_restart(tmp_path, monkeypatch):
    engine, gw, task, state = await rig(tmp_path, monkeypatch, "20")
    gw.fail_spot_at = {n: pool_empty() for n in range(2, 400)}
    try:
        await engine.control(task.task_id, "start")
        async with asyncio.timeout(5):
            while task.spot_notional < 500:
                await asyncio.sleep(0.01)
        assert 1900 <= task.request.target_notional_usdt <= 2000 and task.wanted_usdt == 5000
        saved = task.payload()
        assert D(saved["wanted_usdt"]) == 5000 and "改为" in saved["loan_note"]
        state["loan"]["quota"] = D(1000)  # Another VIP level, or other loans were paid back.
        async with asyncio.timeout(5):
            while task.request.target_notional_usdt != 5000:
                await asyncio.sleep(0.01)
        assert task.wanted_usdt is None and not task.loan_note
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_new_target_of_the_owner_is_checked_anew(tmp_path, monkeypatch):
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, "20")
    gw.fail_spot_at = {n: pool_empty() for n in range(1, 400)}
    try:
        await engine.control(task.task_id, "start")
        async with asyncio.timeout(5):
            while task.wanted_usdt is None:
                await asyncio.sleep(0.01)
        await engine.update_parameters(task.task_id, MarketSnipeUpdate(target_notional_usdt=D(1000)))
        await asyncio.sleep(1)
        assert task.request.target_notional_usdt == 1000
        assert task.wanted_usdt is None and not task.loan_note
        await engine.update_parameters(task.task_id, MarketSnipeUpdate(target_notional_usdt=D(9000)))
        async with asyncio.timeout(5):
            while task.wanted_usdt != 9000:
                await asyncio.sleep(0.01)
        assert 1900 <= task.request.target_notional_usdt <= 2000
        assert "目标从 9,000 U 改为" in task.loan_note
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_leverage_is_matched_to_what_okx_lends(tmp_path, monkeypatch):
    """A target above it would need 5x. The first 10 SOL of a position allow 10x."""
    engine, gw, task, state = await rig(tmp_path, monkeypatch, "9")
    levers = fit_leverage(task, gw, state, 1000)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.error
        assert not levers and state["lever"] == "10" and 800 <= sum(budgets(gw)) <= 900
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_what_is_out_of_reach_is_not_planned_for_other_tasks(tmp_path, monkeypatch):
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, "20")
    gw.fail_spot_at = {n: pool_empty() for n in range(1, 400)}
    frame = SimpleNamespace(coins=[SimpleNamespace(symbol="SOL", px=D(100))])
    try:
        assert engine.risk._pending_target_base_by_ccy(frame) == {"SOL": 50}
        await engine.control(task.task_id, "start")
        async with asyncio.timeout(5):
            while task.wanted_usdt is None:
                await asyncio.sleep(0.01)
        assert 19 <= engine.risk._pending_target_base_by_ccy(frame)["SOL"] <= 20
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_task_paused_at_the_limit_by_the_old_version_completes_when_resumed(
    tmp_path, monkeypatch
):
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, "20")
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        sent = len(gw.requests)
        task.request = task.request.model_copy(update={"target_notional_usdt": D(5000)})
        task.wanted_usdt, task.loan_note, task.loan_limit = None, "", None
        task.status, task.control, task.keep_running = "paused", "pause", False
        await engine.control(task.task_id, "resume")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and not task.error, (task.status, task.error)
        assert len(gw.requests) == sent and task.loan_note.endswith("已借满")
        assert task.request.target_notional_usdt == task.spot_notional
    finally:
        await engine.shutdown()


async def caught_with_limit_orders(tmp_path, monkeypatch, sold_at):
    """As AVNT on 2027-01-02: limit orders lock the last of the limit, and sell at another price."""
    engine, gw, task = await real_risk(tmp_path, monkeypatch, target="5000")
    limit_loans(gw, dict(quota=D("20"), used=D(0)))
    await engine.control(task.task_id, "start")
    async with asyncio.timeout(10):
        while not task.runner.done():
            for state in list(gw.live.values()):  # The orders come one after another.
                await gw.fill(state, state.remaining_qty_base, D(sold_at))
            await asyncio.sleep(0.02)
    return engine, gw, task


@pytest.mark.asyncio
@pytest.mark.parametrize("sold_at", ["97", "100", "103"])
async def test_it_completes_whatever_the_limit_orders_sold_for(tmp_path, monkeypatch, sold_at):
    """The target counts them at their lock price. What they sold for can be less, or more."""
    engine, gw, task = await caught_with_limit_orders(tmp_path, monkeypatch, sold_at)
    try:
        assert task.status == "completed" and not task.error, (task.status, task.error)
        assert flat(gw) and 1900 * D(sold_at) / 100 <= task.spot_notional
        assert abs(task.request.target_notional_usdt - task.progress_notional) < D("0.0001")
        assert task.wanted_usdt == 5000 and engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("sold_at", ["97", "103"])
async def test_what_the_first_version_left_paused_completes_without_touching_anything(
    tmp_path, monkeypatch, sold_at
):
    """It took the sales as the target, found more progress than that, and paused the task."""
    engine, gw, task = await caught_with_limit_orders(tmp_path, monkeypatch, sold_at)
    levers = []

    async def set_cross_leverage(*, leg, leverage, **_):
        levers.append((leg, leverage))
        return leverage

    gw.set_cross_leverage = set_cross_leverage
    try:
        sent = len(gw.requests)
        for target, wanted in ((task.spot_notional, D(5000)), (D(5000), None)):
            task.request = task.request.model_copy(update={
                "target_notional_usdt": target, "auto_fit_leverage": True})
            task.wanted_usdt = wanted
            task.status, task.control, task.keep_running = "paused", "pause", False
            engine.risk._fitted_tasks.discard(task.task_id)
            await engine.control(task.task_id, "resume")
            await asyncio.wait_for(task.runner, 10)
            assert task.status == "completed" and not task.error, (task.status, task.error)
            assert len(gw.requests) == sent and not levers and flat(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_more_than_the_owner_wanted_is_still_an_error(tmp_path, monkeypatch):
    engine, gw, task = await caught_with_limit_orders(tmp_path, monkeypatch, "97")
    try:
        task.wanted_usdt = D(1500)
        task.request = task.request.model_copy(update={"target_notional_usdt": D(1500)})
        task.status, task.control, task.keep_running = "paused", "pause", False
        await engine.control(task.task_id, "resume")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "paused" and "超出目标" in task.error
    finally:
        await engine.shutdown()
