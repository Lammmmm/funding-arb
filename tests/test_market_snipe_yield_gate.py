"""The sniper does not borrow while the loan interest exceeds the funding it would receive."""

import asyncio

import pytest
from test_market_snipe import D
from test_market_snipe_batch_pace import pool_empty
from test_market_snipe_probe_io import sample_pipeline

from funding_arb.execution.market_snipe import MarketSnipeRequest, MarketSnipeUpdate

MODULE = "funding_arb.risk.market_snipe."
DEAR = "0.05"  # Daily loan rate: 1825% a year against 876% of funding.


async def priced_pipeline(tmp_path, monkeypatch, *, target="500", rate="0.000001"):
    """A pipeline with an adjustable loan rate whose account sample is renewed every 0.3 s."""
    engine, gw, task, _ = await sample_pipeline(tmp_path, monkeypatch, target=target, thin=False)
    task.request = task.request.model_copy(update={"retry_interval_ms": 100})
    for name, value in (("IDLE_REFRESH_MS", 2000), ("FRAME_PRE_SEND_HEADROOM_MS", 200),
                        ("BACKGROUND_REFRESH_MS", 300)):
        monkeypatch.setattr(MODULE + name, value)
    loan, get = {"rate": rate}, gw.http.get

    async def priced(path, params=None, **kwargs):
        rows = await get(path, params=params, **kwargs)
        if path.endswith("account/interest-limits"):
            for record in rows[0]["records"]:
                record["rate"] = loan["rate"]
        return rows

    gw.http.get = priced
    return engine, gw, task, loan


async def until(condition, seconds=5):
    async with asyncio.timeout(seconds):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_no_borrowing_at_a_loss_and_it_goes_on_by_itself(tmp_path, monkeypatch):
    engine, gw, task, loan = await priced_pipeline(tmp_path, monkeypatch, rate=DEAR)
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_yield")
        await asyncio.sleep(0.5)
        assert not gw.requests and task.attempts == 0 and task.basis_wait_count == 0
        assert engine.risk.ledger.other_reserved_usd() == 0
        shown = task.snapshot()
        assert shown["status"] == "waiting_yield" and D(shown["rates"]["net_apr_pct"]) < 0
        assert shown["min_net_apr_pct"] == "0"
        assert "低于门槛 0%" in task.error and "资金费 876.0%，借币利息 1825.0%" in task.error

        loan["rate"] = "0.000001"
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        assert gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_no_more_is_borrowed_once_the_loan_turns_dear(tmp_path, monkeypatch):
    engine, gw, task, loan = await priced_pipeline(tmp_path, monkeypatch, target="3500")
    # 500 and 1000 fill, then the pool is empty for a while.
    gw.fail_spot_at = {n: pool_empty() for n in range(3, 10)}
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.spot_notional >= 1500)
        loan["rate"] = DEAR
        await until(lambda: task.status == "waiting_yield")
        sent = len(gw.requests)
        await asyncio.sleep(0.5)
        # What was borrowed stays hedged, and nothing remains reserved.
        assert len(gw.requests) == sent and 1500 <= task.spot_notional < 1501
        assert gw.spot + gw.perp == 0 and not task.pending
        assert engine.risk.ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_lower_limit_allows_it_and_old_tasks_get_zero(tmp_path, monkeypatch):
    stored = {"ccy": "ME", "target_notional_usdt": "8000", "min_acceptable_basis_bps": "-5"}
    assert MarketSnipeRequest.model_validate(stored).min_net_apr_pct == 0
    with pytest.raises(ValueError):
        MarketSnipeRequest.model_validate({**stored, "min_net_apr_pct": "NaN"})

    engine, gw, task, _ = await priced_pipeline(tmp_path, monkeypatch, rate=DEAR)
    try:
        shown = await engine.update_parameters(task.task_id, MarketSnipeUpdate(
            target_notional_usdt=D(500), retry_interval_ms=100, max_slippage_bps=D(20),
            min_acceptable_basis_bps=D(-50), min_net_apr_pct=D(-1000)))
        assert shown["min_net_apr_pct"] == "-1000"
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_loan_that_is_cheap_only_for_the_moment_is_not_taken(tmp_path, monkeypatch):
    # ENJ on 2027-01-01: held back for hours at 305%, caught in the one hour at 64%.
    monkeypatch.setattr("funding_arb.risk.usual_borrow.RENEW_SEC", 0.2)
    engine, gw, task, _ = await priced_pipeline(tmp_path, monkeypatch)
    usual = {"rate": D(1825)}

    async def history(ccy):
        return [D("0.04"), *[usual["rate"]] * 24]

    gw.get_borrow_rate_history = history
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: "过去 24 小时多在 1825.0%" in task.error)
        await asyncio.sleep(0.5)
        assert task.status == "waiting_yield" and not gw.requests and task.attempts == 0
        assert engine.risk.ledger.other_reserved_usd() == 0
        assert "净年化 -949.0% 低于门槛 0%" in task.error
        rates = task.snapshot()["rates"]
        assert D(rates["net_apr_pct"]) > 800 and D(rates["usual_borrow_apr_pct"]) == 1825

        usual["rate"] = D("0.05")  # About as cheap as now, or the grade would hold it back.
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("floor", ["0", "-1000"])
async def test_an_unknown_past_day_holds_the_task_back_unless_the_check_is_off(tmp_path, monkeypatch, floor):
    monkeypatch.setattr("funding_arb.risk.usual_borrow.RETRY_SEC", 0.1)
    engine, gw, task, _ = await priced_pipeline(tmp_path, monkeypatch)
    task.request = task.request.model_copy(update={"min_net_apr_pct": D(floor)})
    broken = True

    async def history(ccy):
        if broken:
            raise RuntimeError("down")
        return [D("0.05")] * 25

    gw.get_borrow_rate_history = history
    try:
        await engine.control(task.task_id, "start")
        if floor == "0":
            await until(lambda: "还没读到过去 24 小时的借币利率" in task.error)
            await asyncio.sleep(0.3)
            assert task.status == "waiting_yield" and not gw.requests
            broken = False
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()
