"""The automatic loop borrows only what the scan page grades A. Tasks by hand take any grade."""

import asyncio
from types import SimpleNamespace

import pytest
from pydantic import ValidationError
from test_market_snipe import D, busy_ticker, past_funding
from test_market_snipe_limit_follow import (  # noqa: F401
    Exchange, FakeRisk, fast, flat, start,
)
from test_market_snipe_yield_gate import priced_pipeline, until

from funding_arb.core.exceptions import LowGradeWait
from funding_arb.core.types import FundingHistoryPoint, OrderBookSnapshot, PriceLevel, now_ms
from funding_arb.core.enums import VenueId
from funding_arb.execution import market_snipe
from funding_arb.execution.market_snipe import (
    MarketSnipeCreate, MarketSnipeEngine, MarketSnipeRequest, MarketSnipeStore, MarketSnipeUpdate,
)
from funding_arb.risk import entry_grade, usual_borrow
from funding_arb.risk.entry_grade import REFUSED_GRADES, PastMarket, PastTrading, grade_catch
from funding_arb.strategy.scan_rating import PUBLISH_SEC, SettledFunding

DAY = 24 * 3_600_000
FEES = D(5), D(5)


async def graded_pipeline(tmp_path, monkeypatch, *, volume="100000000"):
    """A task as the automatic loop makes it, and a daily volume that decides its grade."""
    engine, gw, task, loan = await priced_pipeline(tmp_path, monkeypatch)
    task.request = task.request.model_copy(update={"refuse_low_grades": True})
    traded = {"volume": D(volume)}

    async def ticker(symbol, inst_type=None):
        return SimpleNamespace(volume_24h_usdt=traded["volume"])

    gw.get_ticker = ticker
    return engine, gw, task, traded


def graded(funding="200", borrow="60", *, premium="-40", day=None, usual=None, volume="50000000",
           steady_days=1):
    settled = SettledFunding(-D(day or funding), steady_days * DAY)
    return grade_catch(D(funding), D(borrow), D(premium), PastTrading(settled, D(volume)),
                       None if usual is None else D(usual), FEES)


def test_the_rules_are_those_of_the_scan_page_for_quota_that_must_be_caught():
    good = graded(usual="60")
    assert good.grade == "A" and "额度要抢" in good.notes[0]  # Never higher, however good.
    assert graded("900", usual="60", premium="-190").grade == "A"
    assert graded(usual="60", volume="2900000").grade == "B"  # Hardly traded.
    assert graded("250", "64", usual="305").grade == "B"  # ENJ: cheap for one hour only.
    assert graded("70", usual="60", premium="0").grade == "C"  # Does not earn its fees.
    assert graded(usual=None) is None  # Not known whether the loan is always this cheap.
    # A wider gap is worth more.
    assert graded("110", usual="60", premium="-60").profit_bps > graded("110", usual="60", premium="-20").profit_bps


@pytest.mark.asyncio
async def test_a_coin_graded_b_is_not_borrowed_and_the_task_goes_on_at_a(tmp_path, monkeypatch):
    monkeypatch.setattr("funding_arb.risk.usual_borrow.RENEW_SEC", 0.2)
    assert REFUSED_GRADES == {"B", "C"}
    engine, gw, task, traded = await graded_pipeline(tmp_path, monkeypatch, volume="1000000")
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_grade")
        await asyncio.sleep(0.5)
        assert not gw.requests and task.attempts == 0 and task.basis_wait_count == 0
        assert engine.risk.ledger.other_reserved_usd() == 0 and not task.chase_stop
        assert "当前评级 B" in task.error and "太少" in task.error
        assert task.snapshot()["rates"]["entry_grade"] == "B"

        traded["volume"] = D(100_000_000)
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        assert gw.spot + gw.perp == 0 and task.snapshot()["rates"]["entry_grade"] == "A"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_task_by_hand_is_borrowed_at_grade_b_without_reading_the_past(tmp_path, monkeypatch):
    engine, gw, task, _ = await graded_pipeline(tmp_path, monkeypatch, volume="1")
    made = MarketSnipeCreate(ccy="SOL", target_notional_usdt=500).request()
    task.request = task.request.model_copy(update={"refuse_low_grades": made.refuse_low_grades})
    task.rates["entry_grade"] = "B"  # Left from before this rule.

    async def down(symbol, **kwargs):
        raise AssertionError("not needed")

    gw.get_funding_rate_history = down
    try:
        await engine.control(task.task_id, "start")
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed", task.snapshot()
        assert gw.spot + gw.perp == 0 and "entry_grade" not in task.snapshot()["rates"]
        assert engine.risk.past_market.get(gw, task.perp_symbol) is None
    finally:
        await engine.shutdown()


@pytest.mark.parametrize(("status", "limit"), [
    ("waiting_yield", {"min_net_apr_pct": D(1000)}),
    ("waiting_basis", {"min_acceptable_basis_bps": D(500)}),
])
@pytest.mark.asyncio
async def test_a_task_by_hand_still_keeps_its_own_minimum(tmp_path, monkeypatch, status, limit):
    engine, gw, task, _ = await priced_pipeline(tmp_path, monkeypatch)
    task.request = task.request.model_copy(update=limit)
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == status)
        await asyncio.sleep(0.3)
        assert not gw.requests and task.status == status
    finally:
        await engine.shutdown()


@pytest.mark.parametrize("auto", [True, False])
@pytest.mark.asyncio
async def test_who_started_it_survives_an_edit_and_a_restart(tmp_path, auto):
    def new():
        return MarketSnipeEngine(store=MarketSnipeStore(tmp_path / "m.sqlite"),
                                 gateway_provider=None, risk=FakeRisk())

    engine = new()
    await engine.initialize()
    made = await engine.create(MarketSnipeCreate(
        ccy="SOL", target_notional_usdt=500).request(refuse_low_grades=auto))
    await engine.update_parameters(made["task_id"], MarketSnipeUpdate(target_notional_usdt=D(900)))
    await engine.shutdown()
    engine = new()
    await engine.initialize()
    request = engine.tasks[made["task_id"]].request
    assert request.target_notional_usdt == 900 and request.refuse_low_grades is auto
    await engine.shutdown()


def test_a_task_stored_before_counts_as_by_hand_and_the_page_cannot_choose():
    assert not MarketSnipeRequest(ccy="SOL", target_notional_usdt=500).refuse_low_grades
    with pytest.raises(ValidationError):
        MarketSnipeCreate(ccy="SOL", target_notional_usdt=500, refuse_low_grades=True)


@pytest.mark.asyncio
async def test_the_lowest_minimum_rate_also_switches_the_grade_off_while_running(tmp_path, monkeypatch):
    engine, gw, task, _ = await graded_pipeline(tmp_path, monkeypatch, volume="1")
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.status == "waiting_grade")
        await engine.update_parameters(task.task_id, MarketSnipeUpdate(
            target_notional_usdt=D(500), min_acceptable_basis_bps=D(-50), min_net_apr_pct=D(-1000)))
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and gw.spot + gw.perp == 0
        assert "entry_grade" not in task.snapshot()["rates"]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_nothing_is_borrowed_until_the_past_days_are_known(tmp_path, monkeypatch):
    monkeypatch.setattr("funding_arb.risk.usual_borrow.RETRY_SEC", 0.1)
    engine, gw, task, _ = await graded_pipeline(tmp_path, monkeypatch)

    async def down(symbol, **kwargs):
        raise RuntimeError("down")

    gw.get_funding_rate_history = down
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: "还没读到过去 3 天" in task.error)
        await asyncio.sleep(0.3)
        assert task.status == "waiting_grade" and not gw.requests
        gw.get_funding_rate_history = past_funding
        await asyncio.wait_for(task.runner, 10)
        assert task.status == "completed" and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_worse_grade_stops_new_loans_and_keeps_the_quota_already_held(tmp_path):
    risk, gw = FakeRisk(), Exchange(pool="17", buyers=False)
    engine, t = await start(tmp_path, gw, risk=risk)
    try:
        await until(lambda: t.resting and t.status == "waiting_inventory")

        async def refuse(*args):
            raise LowGradeWait("当前评级 B")

        allowed, risk.authorize = risk.authorize, refuse
        await until(lambda: t.status == "waiting_grade")
        tried = len(gw.tried)
        await asyncio.sleep(0.4)
        assert gw.live and not gw.cancels and len(gw.tried) == tried and t.control == "run"
        sold = gw.spot
        await gw.buy(3)  # What is held is still sold, and hedged at once.
        await until(lambda: gw.spot < sold and flat(gw))
        risk.authorize = allowed
        await until(lambda: len(gw.tried) > tried)
    finally:
        await engine.shutdown()
        assert not gw.live


def quotes(bid, ask):
    return OrderBookSnapshot(VenueId.OKX, "X", (PriceLevel(D(bid), D(1)),), (PriceLevel(D(ask), D(1)),))


def test_an_own_sale_does_not_change_the_gap_at_once(monkeypatch):
    now = {"t": 100.0}
    monkeypatch.setattr(market_snipe, "time", SimpleNamespace(monotonic=lambda: now["t"]))
    t = SimpleNamespace(premium_bps=None, premium_at=float("-inf"), sold_at=float("-inf"))
    note, perp = MarketSnipeEngine._note_premium, quotes("99.5", "99.5")
    note(t, quotes("99.9", "100.1"), perp)
    assert t.premium_bps == -50
    now["t"] += 1
    note(t, quotes("99.8", "100"), perp)
    assert -41 < t.premium_bps < -39  # Anybody else moved the market: that counts.
    t.sold_at = now["t"]
    now["t"] += 5
    note(t, quotes("99.5", "99.7"), perp)
    assert -41 < t.premium_bps < -39
    now["t"] += 5
    note(t, quotes("99.5", "99.7"), perp)
    assert -11 < t.premium_bps < -9
    now["t"] += 1
    note(t, quotes("99.9", "100.1"), perp)
    assert t.premium_bps == -50


@pytest.mark.asyncio
async def test_the_past_is_read_in_the_background_with_one_page_of_history():
    asked = []

    async def history(symbol, **options):
        asked.append((symbol, options["max_pages"], now_ms() - options["since_ts_ms"]))
        return await past_funding(symbol, **options)

    past, gw = PastMarket(), SimpleNamespace(get_funding_rate_history=history, get_ticker=busy_ticker)
    assert past.get(gw, "SOL-USDT-SWAP") is None
    await past.ready(gw, "SOL-USDT-SWAP")
    known = past.get(gw, "SOL-USDT-SWAP")
    assert known.volume_usdt == 100_000_000 and known.settled.same_sign_ms >= 3 * DAY
    assert known.settled.day_apr_pct == D("-0.9") * 365
    assert [a[:2] for a in asked] == [("SOL-USDT-SWAP", 1)] and 80 < asked[0][2] / 3_600_000 < 82


@pytest.mark.asyncio
async def test_the_past_is_read_again_once_the_next_settlement_is_out(monkeypatch):
    clock, begin, reads = {"t": 0.0}, now_ms(), []
    monkeypatch.setattr(usual_borrow, "time", SimpleNamespace(monotonic=lambda: 1000 + clock["t"]))
    monkeypatch.setattr(entry_grade, "now_ms", lambda: begin + int(clock["t"] * 1000))

    async def history(symbol, **_):
        reads.append(clock["t"])
        newest = begin + 60_000 - (4 * 3_600_000 if clock["t"] < 60 else 0)
        return [FundingHistoryPoint(symbol, D(1), D(1), newest - n * 4 * 3_600_000) for n in range(9)]

    past, gw = PastMarket(), SimpleNamespace(get_funding_rate_history=history, get_ticker=busy_ticker)
    out = 60 + PUBLISH_SEC
    for at in (0, out - 1, out, out + 599, out + 600):
        clock["t"] = at
        past.get(gw, "SOL-USDT-SWAP")
        await asyncio.gather(*past._jobs.values())
        await asyncio.sleep(0)
    assert reads == [0, out, out + 600]
