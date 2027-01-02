"""A coin is levelled while its borrow task waits for quota, is paused, or is just ending.

Interest is charged in the borrowed coin. On 2027-01-02 TURBO lacked 2.2 USDT more of it every
hour. Nothing levelled that as long as its task looked for quota, and after about a day the
patrol would have stopped the task. And once somebody did level or close a coin with a task
that was not over, its fills no longer explained the account: that held up every other coin.
"""

import asyncio
import itertools
import time
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe_limit_follow import fast, until  # noqa: F401
from test_market_snipe_limit_risk import MODULE, real_risk
from test_market_snipe_patrol import HEALTH, coins, contracts

from funding_arb.core.enums import InstrumentType, LegType, OrderSide, OrderStatus, VenueId
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.release_window import HOUR_MS
from funding_arb.core.types import OrderState
from funding_arb.execution import market_snipe as engine_module
from funding_arb.execution.market_snipe import MarketSnipeEngine, MarketSnipeRequest
from funding_arb.risk import market_snipe as risk_module
from funding_arb.server import app as server
from funding_arb.server import drift_flattener

INTEREST = D(".3")  # 30 USDT


async def account(tmp_path, monkeypatch, target="2000", pool=0):
    """100 coins are already short and hedged when the task begins. The whole app is real."""
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    monkeypatch.setenv("FUNDING_ARB_OKX_AUTO_FLATTEN_LIVE", "true")
    monkeypatch.setattr(drift_flattener, "MIN_GAP_MS", 0)
    monkeypatch.setattr(engine_module, "WINDOW_END_MS", 0)  # Whatever time the tests run at.
    monkeypatch.setattr(engine_module, "LEVEL_QUIET_SEC", .2)
    monkeypatch.setattr(risk_module, "LOOK_AGAIN_SEC", .01)
    create, runtimes = server.create_app, []

    def capture(**kwargs):
        app = create(**kwargs)
        runtimes.append(app.state.runtimes[VenueId.OKX])
        return app

    monkeypatch.setattr(server, "create_app", capture)
    engine, gw, t = await real_risk(tmp_path, monkeypatch, target=target)
    rt, read, place = runtimes[0], risk_module.read_frame, gw.place_order
    await rt.store.initialize()
    gw.spot, gw.perp, gw.pool, gw.appetite = D(-100), D(100), D(pool), D(10**6)
    gw.booked, gw.levelled, gw.lose = D(0), [], False

    async def sample(*args, **kwargs):  # The task itself sees the same account.
        frame, usd = await read(*args, **kwargs)
        return replace(frame, coins=tuple(
            replace(c, spot=gw.spot, perp=gw.perp) if c.symbol == "SOL" else c
            for c in frame.coins)), usd

    async def interest(*args):
        return gw.booked

    async def order(req, *, pre_submit_check=None):
        if req.tag != "arbrebal":
            return await place(req, pre_submit_check=pre_submit_check)
        gw.levelled.append(req)
        fee = D(0)
        if req.inst_type == InstrumentType.PERP:
            gw.perp += req.qty_base
        else:
            fee = req.qty_base / 1000
            gw.spot += req.qty_base - fee
        if gw.lose:
            raise GatewayError("ReadTimeout", outcome_unknown=True)
        return OrderState(
            req.client_order_id, "r1", VenueId.OKX, req.symbol, req.inst_type, req.side,
            req.order_type, None, req.qty_base, filled_qty_base=req.qty_base, fee_paid=fee,
            fee_ccy="SOL" if fee else "USDT", status=OrderStatus.FILLED)

    monkeypatch.setattr(MODULE + "read_frame", sample)
    monkeypatch.setattr(MODULE + "cross_interest_since", interest)
    gw.place_order = order
    gw.get_account_health_and_balances = AsyncMock(
        side_effect=lambda: (HEALTH, coins(gw.spot)))
    gw.get_all_swap_positions = AsyncMock(side_effect=lambda: contracts(gw.perp))
    gw.get_account_risk_state = AsyncMock(return_value={"atRisk": False})
    rt.portfolio._gateway, rt.portfolio._has_credentials = gw, lambda: True
    rt.portfolio._get_gateway = AsyncMock(return_value=gw)
    gw.alarms = []

    async def stopped(ccy, reason):
        gw.alarms.append(reason)

    rt.position_manager.configure_runtime(
        gateway_provider=AsyncMock(return_value=gw),
        realized_pnl_provider=AsyncMock(return_value={}), stop_open_tasks_fn=stopped,
        alert_callback=AsyncMock(), managed_cap_provider=AsyncMock(return_value=D(0)))
    gw.rt = rt
    return engine, gw, t


def charge(gw, qty=INTEREST):
    gw.spot -= qty
    gw.booked += qty


def gap(gw):
    return gw.spot + gw.perp


async def look(gw, net_apr="20"):
    """What the exposure check does with every snapshot, four times a minute."""
    return await gw.rt.portfolio.drift_handler(SimpleNamespace(
        base_ccy="SOL", direction="negative", spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP", spot_base=str(gw.spot), perp_base=str(gw.perp),
        mark_price="100", net_apr_pct=net_apr, borrow_apr_pct="150",
        spot_liability_usdt="10000", position_created_ts_ms=1), D(9))


async def begin(engine, gw, t):
    """It has looked for quota in vain, or has caught what there was, and goes on looking."""
    await engine.control(t.task_id, "start")
    await until(lambda: t.attempts > 1 and t.status == "waiting_inventory" and not t.in_flight
                and gap(gw) == 0, 6)


async def end(engine, gw, t):
    """Quota for the whole rest."""
    gw.pool = D(40)
    await asyncio.wait_for(t.runner, 8)
    assert t.status == "completed" and not engine.reconcile_blocked, t.snapshot()


async def close(engine, gw):
    await engine.shutdown()
    await gw.rt.store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("net_apr, symbol", [("20", "SOL-USDT-SWAP"), ("-20", "SOL-USDT")])
async def test_interest_is_levelled_while_the_task_looks_for_quota(
    tmp_path, monkeypatch, net_apr, symbol
):
    engine, gw, t = await account(tmp_path, monkeypatch)
    patrol = gw.rt.position_manager
    try:
        await begin(engine, gw, t)
        charge(gw)  # In reality over many hours, so the task has seen almost all of it.
        await until(lambda: t.account_rest == (gw.spot, gw.perp), 6)
        assert "确认仓位稳定" in await look(gw, net_apr) and not gw.levelled
        assert await look(gw, net_apr) == ""
        assert [(o.symbol, o.side, o.qty_base) for o in gw.levelled] == [
            (symbol, OrderSide.BUY, INTEREST)]
        assert abs(gap(gw)) < D(".001") and t.control == "run"
        # It goes on at once, and what it catches now is explained to the last coin.
        tries = t.attempts
        await until(lambda: t.attempts > tries + 1)
        charge(gw, D(".02"))
        running = asyncio.create_task(end(engine, gw, t))
        while not running.done():
            await patrol.run_patrol_once()
            await asyncio.sleep(.01)
        await running
        assert not gw.alarms and len(gw.levelled) == 1
        assert t.reconciled_interest_base == INTEREST + D(".02")
        assert D(t.snapshot()["levelled_base"]) == 0  # Nothing of it was a hedge of the task.
        assert abs(gap(gw) + D(".02")) < D(".1")
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True])
@pytest.mark.parametrize("when", ["it waits", "it is paused"])
@pytest.mark.parametrize("what", ["levelled", "levelled elsewhere", "closed", "half closed"])
async def test_what_others_do_to_the_coin_holds_up_nobody(
    tmp_path, monkeypatch, what, when, restart
):
    """Elsewhere means at the exchange, or by the version before this one."""
    engine, gw, t = await account(tmp_path, monkeypatch, pool=8)
    try:
        await begin(engine, gw, t)
        sold = t.spot_notional
        assert sold > 400
        charge(gw)
        if when == "it is paused":
            await engine.control(t.task_id, "pause")
            await asyncio.wait_for(t.runner, 5)
            assert t.status == "paused"
        if what == "levelled":
            async with engine.levelling("SOL") as count:
                gw.perp += INTEREST
                await count(LegType.PERP, INTEREST)
            assert (t.baseline_spot, t.baseline_perp) == (-100, 100 + INTEREST)
        elif what == "levelled elsewhere":
            gw.perp += INTEREST
        else:
            left = D(0) if what == "closed" else D(50)
            gw.spot, gw.perp = -left, left
        if restart:
            await engine.store.put("tasks", t.task_id, t.payload())
            await engine.shutdown()
            engine = MarketSnipeEngine(store=engine.store, risk=engine.risk,
                                       gateway_provider=AsyncMock(return_value=gw))
            await engine.initialize()
            t = engine.tasks[t.task_id]
            assert t.status == "reconciling" and t.spot_notional == sold
            await engine.reconcile_inactive()
            await until(lambda: t.status not in {"reconciling", "preparing"})
        assert not engine.reconcile_blocked, t.error
        if t.control != "run":
            assert t.status == "paused"
            await engine.control(t.task_id, "resume")
            # A late hedge would be compared with this.
            await until(lambda: not t.check_base)
            assert t.baseline_perp + t.acc._taker_signed_base == gw.perp
        await end(engine, gw, t)
        assert abs(gap(gw)) < D(".1") and t.spot_notional == 2000
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
@pytest.mark.parametrize("spot, perp, explained", [
    ("-.3", "0", True),  # Only the interest, as far as the bills tell.
    ("-.4", "0", False), ("0", "-.4", False),  # Something more is open.
    ("0", "1", False), ("-1", "0", False), ("-1.3", ".9", False),
    ("0", "-50", False), ("50", "0", False),  # One leg is gone.
    ("-10.3", "10", True), ("-10.3", "10.3", True), ("49.7", "-50", True)])
async def test_only_a_level_account_is_taken_as_it_is(
    tmp_path, monkeypatch, spot, perp, explained
):
    """Otherwise a hedge can be missing or double, and no coin may be sold until that is clear."""
    engine, gw, t = await account(tmp_path, monkeypatch, pool=8)
    try:
        await begin(engine, gw, t)
        sold, before = t.spot_net, (t.baseline_spot, t.baseline_perp)
        gw.booked = INTEREST
        gw.spot, gw.perp = gw.spot + D(spot), gw.perp + D(perp)
        await engine.control(t.task_id, "pause")
        await asyncio.wait_for(t.runner, 5)
        assert t.status == ("paused" if explained else "reconciling"), t.error
        assert engine.reconcile_blocked is not explained
        assert explained or "拉平后会自动识别" in t.error
        if (spot, perp) == ("-.3", "0") or not explained:  # The old base still holds.
            assert (t.baseline_spot, t.baseline_perp) == before
        else:
            assert t.baseline_spot + t.baseline_perp == gap(gw)
            assert t.baseline_perp + sold == gw.perp
        if not explained:  # The way out that the page names.
            async with engine.levelling("SOL") as count:
                change, gw.perp = -gap(gw), -gw.spot
                await count(LegType.PERP, change)
            await engine.reconcile_inactive()
            assert t.status == "paused" and not engine.reconcile_blocked, t.error
    finally:
        await close(engine, gw)


def sending(gw):
    """The next sale stays on its way until the returned event is set."""
    place, sent, go = gw.place_order, asyncio.Event(), asyncio.Event()

    async def slow(req, *, pre_submit_check=None):
        if req.side == OrderSide.SELL and req.tag != "arbrebal" and not go.is_set():
            pre_submit_check()
            sent.set()
            await go.wait()
            pre_submit_check = None
        return await place(req, pre_submit_check=pre_submit_check)

    gw.place_order = slow
    return sent, go


@pytest.mark.asyncio
@pytest.mark.parametrize("caught", [False, True])
async def test_an_order_on_its_way_is_awaited_and_a_catch_comes_first(
    tmp_path, monkeypatch, caught
):
    engine, gw, t = await account(tmp_path, monkeypatch)
    try:
        await begin(engine, gw, t)
        charge(gw)
        await look(gw)
        sent, go = sending(gw)
        await asyncio.wait_for(sent.wait(), 2)
        levelling = asyncio.create_task(look(gw))
        await asyncio.sleep(.05)
        assert not gw.levelled and not levelling.done()
        gw.pool = D(5) if caught else D(0)
        sold_at = time.monotonic()
        go.set()
        if caught:
            await until(lambda: t.acc.gross_taker_filled_base == 5)
            assert time.monotonic() - sold_at < .3  # The hedge does not wait for anybody.
            assert "刚抢到货" in await levelling and not gw.levelled
            assert gap(gw) == -INTEREST
            await asyncio.sleep(.25)
            await look(gw)
        assert await (look(gw) if caught else levelling) == "" or gw.levelled
        assert [o.qty_base for o in gw.levelled] == [INTEREST] and gap(gw) == 0
        await end(engine, gw, t)
        assert abs(gap(gw)) < D(".1")
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
@pytest.mark.parametrize("caught", [0, 8])  # It looks for quota with market or limit orders.
async def test_nothing_is_sold_while_the_coin_is_levelled(tmp_path, monkeypatch, caught):
    """Otherwise the sale would be a part of the gap that is being levelled."""
    engine, gw, t = await account(tmp_path, monkeypatch, pool=caught)
    try:
        await begin(engine, gw, t)
        assert t.limit_mode is bool(caught)
        charge(gw)
        await asyncio.sleep(.25)  # See LEVEL_QUIET_SEC.
        async with engine.levelling("SOL", unattended=True) as count:
            tried = len(gw.tried)
            gw.pool = D(40)
            await until(lambda: t.status == "waiting_reconcile")
            assert "正在补平 SOL" in t.error
            await asyncio.sleep(.3)
            assert len(gw.tried) == tried and not t.pending and t.control == "run"
            gw.perp += INTEREST
            await count(LegType.PERP, INTEREST)
        released = time.monotonic()
        await until(lambda: len(gw.tried) > tried)
        assert time.monotonic() - released < 1
        await end(engine, gw, t)
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before", "in the middle"])
async def test_a_task_that_begins_meanwhile_starts_from_the_levelled_position(
    tmp_path, monkeypatch, when
):
    engine, gw, t = await account(tmp_path, monkeypatch)
    charge(gw)
    held, reading, go = gw.get_net_position_base, asyncio.Event(), asyncio.Event()

    async def slow(symbol, kind):
        found = await held(symbol, kind)
        reading.set()
        await go.wait()
        return found

    gw.get_net_position_base = slow
    try:
        if when == "in the middle":  # It is reading its base at this moment.
            await engine.control(t.task_id, "start")
            await asyncio.wait_for(reading.wait(), 2)
            asyncio.get_running_loop().call_later(.05, go.set)
        async with engine.levelling("SOL") as count:
            if when == "before":
                await engine.control(t.task_id, "start")
                await asyncio.sleep(.15)
                assert not reading.is_set()
            gw.perp += INTEREST
            await count(LegType.PERP, INTEREST)
        go.set()
        await until(lambda: t.baseline_perp is not None)
        assert (t.baseline_spot, t.baseline_perp) == (-100 - INTEREST, 100 + INTEREST)
        gw.booked = D(0)  # It was charged before the task began.
        await end(engine, gw, t)
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
async def test_the_last_comparison_waits_for_a_purchase_that_is_not_counted_yet(
    tmp_path, monkeypatch
):
    engine, gw, t = await account(tmp_path, monkeypatch, pool=8)
    try:
        await begin(engine, gw, t)
        charge(gw)
        async with engine.levelling("SOL") as count:
            gw.perp += INTEREST
            await engine.control(t.task_id, "pause")
            await asyncio.sleep(.1)
            assert not t.runner.done()
            await count(LegType.PERP, INTEREST)
        await asyncio.wait_for(t.runner, 3)
        assert t.status == "paused" and t.baseline_perp == 100 + INTEREST
        assert t.reconciled_interest_base == INTEREST
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
async def test_a_levelling_without_a_clear_answer_is_found_in_the_account(tmp_path, monkeypatch):
    engine, gw, t = await account(tmp_path, monkeypatch)
    try:
        await begin(engine, gw, t)
        charge(gw)
        gw.lose = True
        await look(gw)
        assert "失败" in await look(gw) and len(gw.levelled) == 1
        assert gap(gw) == 0 and t.baseline_perp == 100
        await end(engine, gw, t)
        assert t.baseline_perp == 100 + INTEREST
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
async def test_what_the_patrol_compares_with_moves_along(tmp_path, monkeypatch):
    """Otherwise the next catch would look like contracts that nobody has bought."""
    engine, gw, t = await account(tmp_path, monkeypatch)
    try:
        await begin(engine, gw, t)
        await until(lambda: t.account_rest == (-100, 100))
        read, reading, go = risk_module.read_frame, asyncio.Event(), asyncio.Event()

        async def slow(*args, **kwargs):
            frame = await read(*args, **kwargs)
            reading.set()
            await go.wait()
            return frame

        monkeypatch.setattr(MODULE + "read_frame", slow)
        await asyncio.wait_for(reading.wait(), 5)
        charge(gw)
        async with engine.levelling("SOL") as count:
            gw.perp += INTEREST
            await count(LegType.PERP, INTEREST)
        assert t.account_rest == (-100, 100 + INTEREST)
        go.set()  # That sample is from before the purchase.
        monkeypatch.setattr(MODULE + "read_frame", read)
        tries = t.attempts
        await until(lambda: t.attempts > tries + 2, 6)
        assert t.account_rest == (-100, 100 + INTEREST)
        t.levelled_ns -= 6 * 10**9  # Only a sample from some seconds later counts again.
        await until(lambda: t.account_rest == (-100 - INTEREST, 100 + INTEREST), 6)
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
@pytest.mark.parametrize("busy, why", [
    (lambda t: setattr(t, "hedge_late", "永续卖盘不够"), "没完成"),
    (lambda t: setattr(t, "hedge_doubt", "看不清"), "没完成"),
    (lambda t: setattr(t, "hedge_failed", True), "没完成"),
    (lambda t: setattr(t, "baseline_spot", None), "没完成"),
    (lambda t: t.acc.lock_in_flight_hedge("h1", D(1)), "没完成"),
    (lambda t: t.patrol_history.append((time.monotonic_ns(), D(0), D(0))), "刚抢到货"),
    (lambda t: setattr(t, "control", "pause"), "在途操作"),
    ("release", "放额度"), ("leverage", "杠杆"), ("resting", "没完成"), ("lost", "没完成"),
    ("sold", "没完成")])
async def test_a_task_that_does_more_than_to_wait_is_left_alone(
    tmp_path, monkeypatch, busy, why
):
    engine, gw, t = await account(tmp_path, monkeypatch)
    try:
        await begin(engine, gw, t)
        engine.ensure_may_level("SOL")
        if busy == "release":
            monkeypatch.setattr(engine_module, "WINDOW_START_MS", 0)
            monkeypatch.setattr(engine_module, "WINDOW_END_MS", HOUR_MS)
        elif busy == "leverage":
            monkeypatch.setattr(engine.risk, "adjusting_symbols", {"SOL"})
        elif busy == "sold":
            monkeypatch.setattr(engine, "_has_executable_unhedged", lambda t: True)
        elif busy in {"resting", "lost"}:
            order = SimpleNamespace(
                resting=busy == "resting", pending=True, lost=busy == "lost", rejected=False)
            monkeypatch.setattr(type(t), "pending", [order])
        else:
            busy(t)
        with pytest.raises(ValueError, match=why):
            engine.ensure_may_level("SOL")
        charge(gw)
        await look(gw)
        assert why in await look(gw) and not gw.levelled
        # It can also turn busy after that check. Then the hedge must not wait for anything.
        with pytest.raises(ValueError):
            async with engine.levelling("SOL", unattended=True):
                raise AssertionError("bought")
        assert not t.hedge_recheck and not t.hedge_lock.locked() and not engine._levelling["SOL"]
        engine.ensure_may_level("BTC")
    finally:
        monkeypatch.undo()
        t.hedge_failed, t.hedge_late, t.hedge_doubt = False, "", ""
        await close(engine, gw)


@pytest.mark.asyncio
async def test_a_long_wait_with_interest_every_hour_never_ends_in_an_alarm(tmp_path, monkeypatch):
    """Two days of TURBO: an hour of interest, then four looks and a round of the patrol."""
    engine, gw, t = await account(tmp_path, monkeypatch)
    patrol, widest, clock = gw.rt.position_manager, D(0), [10**12]
    monkeypatch.setattr(gw.rt.portfolio.drift_handler.__self__, "_clock", lambda: clock[0])
    try:
        await begin(engine, gw, t)
        for hour in range(48):
            charge(gw, D(".022"))
            widest = max(widest, -gap(gw) * 100)
            for _ in range(3):
                await look(gw, "20" if hour // 12 % 2 else "-20")
                clock[0] += HOUR_MS // 3
            await patrol.run_patrol_once()
        assert not gw.alarms and t.control == "run" and 25 <= widest < 30
        assert {o.symbol for o in gw.levelled} == {"SOL-USDT", "SOL-USDT-SWAP"}
        assert 3 <= len(gw.levelled) <= 5 and gw.booked == D("1.056")
        await end(engine, gw, t)
    finally:
        await close(engine, gw)


@pytest.mark.asyncio
async def test_a_task_created_after_a_finished_one_is_the_open_one(tmp_path, monkeypatch):
    engine, gw, t = await account(tmp_path, monkeypatch, pool=40)
    try:
        await engine.control(t.task_id, "start")
        await asyncio.wait_for(t.runner, 8)
        assert t.status == "completed" and engine._open_task("SOL") is None
        gw.pool = D(0)
        snap = await engine.create(MarketSnipeRequest(
            ccy="SOL", target_notional_usdt=D(1000), auto_fit_leverage=False))
        new = engine.tasks[snap["task_id"]]
        assert engine._open_task("SOL") is None  # A draft has no base yet.
        await begin(engine, gw, new)
        assert engine._open_task("SOL") is new
        held = gw.perp
        async with engine.levelling("SOL") as count:
            gw.perp += 1
            await count(LegType.PERP, D(1))
            gw.perp -= 1
            await count(LegType.PERP, D(-1))  # Selling counts as well.
        assert new.baseline_perp == held
    finally:
        await close(engine, gw)


def test_numbers_of_the_rule_stay_in_order():
    """Levelling starts long before the patrol says anything."""
    from funding_arb.risk import position_manager as patrol
    assert patrol._INTEREST_USDT < drift_flattener.TRIGGER_USDT < patrol._ABNORMAL_DELTA_USDT
    assert all(a < b for a, b in itertools.pairwise(
        (engine_module.LEVEL_QUIET_SEC, engine_module.HANDS_ON_WAIT_SEC, 60)))
