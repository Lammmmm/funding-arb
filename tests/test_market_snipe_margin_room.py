"""At the margin floor an entry is cut to what fits, and under 1000 U nothing is sent."""

import asyncio

import pytest
from test_market_snipe import D
from test_market_snipe_batch_pace import budgets
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.execution import market_snipe

EQUITY = D(10000)


async def rig(tmp_path, monkeypatch, room, target="6000", rate="0.0424"):
    """The real risk check on an account that carries ``room`` U more until MM 500%.

    ``rate``: two legs of 2% maintenance margin, and the fees.
    """
    engine, gw, task, state = await sample_pipeline(
        tmp_path, monkeypatch, target=target, thin=False)
    state["room"] = D(room)

    def account():
        # What was caught shows in the next sample, as it does at the exchange.
        mmr = EQUITY / 5 - (state["room"] - -gw.spot * gw.price) * D(rate)
        return dict(adjEq=str(EQUITY), mmr=str(mmr), mgnRatio=str(EQUITY / mmr))

    state["account"] = account
    return engine, gw, task, state


async def run_until(engine, task, *statuses):
    if task.runner is None:
        await engine.control(task.task_id, "start")
    async with asyncio.timeout(10):
        while task.status not in statuses:
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
@pytest.mark.parametrize("room, sent, left", [
    (2600, [500, 1000, (1030, 1100)], "20"),  # 2000 would be next: cut to what fits
    (1300, [500, (740, 800)], "20"),  # with the first order it makes more than 1000 U
    (2300, [500, 1000], "790"),  # 800 more would fit, but that is under 1000 U
    (900, [], "890"),  # not even the first 500 U: nothing worth holding could follow
    (80, [], "70"),
])
async def test_the_floor_cuts_the_entry_and_sends_nothing_under_1000(
    tmp_path, monkeypatch, room, sent, left
):
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, room)
    try:
        await run_until(engine, task, "waiting_margin", "paused", "completed")
        found = budgets(gw)
        assert len(found) == len(sent), (found, task.error)
        for got, want in zip(found, sent, strict=True):
            low, high = want if isinstance(want, tuple) else (want, want)
            assert low <= got <= high, found
        assert task.status == "waiting_margin" and "不到 1000 U 不发" in task.error, task.error
        assert sum(found) <= room and abs(gw.spot + gw.perp) < task.perp_meta.lot_size
        said = D(task.error.split("只放得下约 ")[1].split(" U")[0])
        assert abs(said - D(left)) <= 25, task.error
        assert task.control == "run" and not task.halted
        assert engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_it_goes_on_by_itself_once_margin_is_free_again(tmp_path, monkeypatch):
    monkeypatch.setattr(market_snipe, "MARGIN_RETRY_MS", 50)
    engine, gw, task, state = await rig(tmp_path, monkeypatch, 700, target="3000")
    try:
        await run_until(engine, task, "waiting_margin")
        await asyncio.sleep(0.3)
        assert not budgets(gw) and task.status == "waiting_margin"
        state["room"] = D(20000)
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and sum(budgets(gw)) == 3000
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_small_task_of_the_owner_is_not_cut_and_still_sent(tmp_path, monkeypatch):
    """The minimum is for what the floor cuts. 600 U that fit are 600 U."""
    engine, gw, task, _ = await rig(tmp_path, monkeypatch, 800, target="600")
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and sum(budgets(gw)) == 600, task.error
    finally:
        await engine.shutdown()


def fit_leverage(task, gw, state, last):
    """10x for the first 10 SOL of a position, 5x up to ``last`` SOL. Returns what is set."""
    task.request = task.request.model_copy(update={"auto_fit_leverage": True})
    levers = []

    def tiers(params):
        unit = 10 if params["instType"] == "SWAP" else 1  # contracts of 0.1 SOL
        return [
            dict(tier="1", minSz="0", maxSz=str(10 * unit), mmr="0.05", imr="0.1", maxLever="10"),
            dict(tier="2", minSz=str(10 * unit), maxSz=str(last * unit), mmr="0.05", imr="0.2",
                 maxLever="5"),
        ]

    async def set_cross_leverage(*, leg, leverage, **_):
        levers.append((leg, leverage))
        state["lever"] = str(leverage)
        return leverage

    state["tiers"], gw.set_cross_leverage = tiers, set_cross_leverage
    return levers


@pytest.mark.asyncio
@pytest.mark.parametrize("room, lever", [(3000, "5"), (900, "10")])
async def test_leverage_is_matched_to_what_fits_not_to_the_whole_target(
    tmp_path, monkeypatch, room, lever
):
    """Before, a target above the room was refused as a whole when it needed less leverage."""
    engine, gw, task, state = await rig(tmp_path, monkeypatch, room, target="8000", rate="0.1024")
    levers = fit_leverage(task, gw, state, 1000)
    try:
        await run_until(engine, task, "waiting_margin", "paused", "completed")
        assert task.status == "waiting_margin", task.error
        assert state["lever"] == lever and bool(levers) is (lever == "5")
        total = sum(budgets(gw))
        assert D("0.96") * room <= total <= room if lever == "5" else total == 0, budgets(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["2950", "3050", "8000"])
async def test_a_target_beyond_the_last_tier_gets_what_the_tiers_hold(
    tmp_path, monkeypatch, target
):
    """Before, 3000 U of room in the tiers and a target of 8000 U meant no start at all."""
    engine, gw, task, state = await rig(tmp_path, monkeypatch, 15000, target=target, rate="0.1024")
    fit_leverage(task, gw, state, 30)
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert state["lever"] == "5" and 2900 <= sum(budgets(gw)) <= 3000, task.error
        if target == "2950":
            assert task.status == "completed", task.error
        else:  # The tiers stay full: say so and stop, instead of trying again for ever.
            assert task.status == "paused" and not task.keep_running, task.error
            assert "已用满" in task.error and "最高档位" in task.error, task.error
    finally:
        await engine.shutdown()
