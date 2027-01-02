"""A task the owner started goes on after every interruption that is not the owner's to solve."""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace

import pytest

from funding_arb.core.enums import OrderSide, VenueId
from funding_arb.core.exceptions import (
    GatewayError, NeedsOwner, NetworkTransientError, OrderNotFoundError,
)
from funding_arb.core.types import AccountHealth, SpotBalanceSnapshot, now_ms
from funding_arb.execution import snipe_keeper
from funding_arb.execution.market_snipe import (
    MarketSnipeEngine,
    MarketSnipeRequest,
    MarketSnipeUpdate,
)
from funding_arb.gateways.okx.order_evidence import verify_empty_entry, verify_missing_entry
from funding_arb.risk import market_snipe as risk_module
from funding_arb.risk.market_snipe import MarketSnipeRisk
from funding_arb.storage.market_snipe import MarketSnipeStore
from test_market_snipe import FakeGateway, FakeRisk

EMPTY = GatewayError("platform's loan quota is insufficient", code="51008")


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(snipe_keeper, "POLL_SEC", 0.01)
    monkeypatch.setattr(snipe_keeper, "DELAYS_SEC", (0.02, 0.03, 0.04))
    monkeypatch.setattr(snipe_keeper, "LOOK_UP_SEC", 0.02)


class Exchange(FakeGateway):
    """`lose` maps the number of an entry to what happens to it while its reply is lost."""

    def __init__(self):
        super().__init__()
        self.lose, self.down, self.sent, self.lookups = {}, False, 0, 0
        self.http = SimpleNamespace(get=self._list)

    async def place_order(self, req, *, pre_submit_check=None):
        if req.side == OrderSide.SELL:
            self.sent += 1
            fate = self.lose.get(self.sent)
            if fate:
                if pre_submit_check:
                    pre_submit_check()
                self.down = True
                if fate == "executed":  # Neither the reply nor the private stream arrives.
                    publish, self.event_bus.publish = self.event_bus.publish, self._drop
                    await super().place_order(req)
                    await asyncio.gather(*self.jobs)
                    self.event_bus.publish = publish
                raise NetworkTransientError("OKX HTTP transport error: ", outcome_unknown=True)
        return await super().place_order(req, pre_submit_check=pre_submit_check)

    async def _drop(self, event):
        pass

    async def get_order(self, symbol, kind, *, client_order_id, **kwargs):
        self.lookups += 1
        if self.down:
            raise NetworkTransientError("OKX HTTP transport error: ")
        if client_order_id not in self.states:
            raise OrderNotFoundError("Order does not exist", code="51603")
        return await super().get_order(symbol, kind, client_order_id=client_order_id)

    async def _list(self, path, *, params, **kwargs):
        if self.down:
            raise NetworkTransientError("OKX HTTP transport error: ")
        if params["instType"] != "MARGIN" or path.endswith("orders-pending"):
            return []
        return [{"clOrdId": cid} for cid, s in self.states.items() if s.symbol == params["instId"]]

    async def get_account_health_and_balances(self):
        return AccountHealth(VenueId.OKX, D(10000), D(9000), D(100), D(100)), {}


class Risk(FakeRisk):
    refusals = ()
    count_outside_hedge = MarketSnipeRisk.count_outside_hedge
    _held, _count_outside, _negligible = map(staticmethod, (
        MarketSnipeRisk._held, MarketSnipeRisk._count_outside, MarketSnipeRisk._negligible))

    async def authorize(self, t, budget, *args):
        await super().authorize(t, budget, *args)
        if self.refusals:
            raise self.refusals.pop(0)

    async def check_positions(self, t):
        if t.gw.spot != t.acc._maker_signed_base or t.gw.perp != t.acc._taker_signed_base:
            raise ValueError("实盘仓位增量与成交账本不一致")

    async def check_lost_entry(self, t, lost):
        await self.check_positions(t)


def new_engine(tmp_path, gw, risk):
    return MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "market.sqlite"),
        gateway_provider=lambda: asyncio.sleep(0, result=gw), risk=risk, confirmation_timeout_ms=200,
    )


async def start(tmp_path, target="500", **exchange):
    gw, risk = Exchange(), Risk()
    for name, value in exchange.items():
        setattr(gw, name, value)
    engine = new_engine(tmp_path, gw, risk)
    await engine.initialize()
    snap = await engine.create(MarketSnipeRequest(
        ccy="SOL", target_notional_usdt=D(target), retry_interval_ms=100))
    t = engine.tasks[snap["task_id"]]
    await engine.control(t.task_id, "start")
    return engine, gw, risk, t


async def until(condition, seconds=5):
    async with asyncio.timeout(seconds):
        while not condition():
            await asyncio.sleep(0.005)


async def frozen(t):
    await until(lambda: t.runner.done())
    assert t.status == "reconciling" and t.snapshot()["auto_resume"]


def sent_long_ago(t):
    for o in t.pending:
        o.sent_ts_ms -= 120_000


def entries(gw):
    return [r for r in gw.requests if r.side == OrderSide.SELL]


@pytest.mark.asyncio
async def test_a_lost_reply_is_ruled_out_and_the_task_goes_on_alone(tmp_path):
    """BARD, 2026-12-29 19:10: the task stayed paused although nothing had been executed."""
    engine, gw, _, t = await start(tmp_path, lose={1: "never arrived"})
    try:
        await frozen(t)
        lost = t.pending[0]
        gw.down = False
        await until(lambda: gw.lookups > 5)
        assert t.status == "reconciling" and not entries(gw)  # Too early to be certain.
        assert "核实后自动继续" in t.error
        sent_long_ago(t)
        await until(lambda: t.status == "completed")
        assert lost.rejected and lost.reconciliation["kind"] == "verified_empty_entry"
        assert len(entries(gw)) == 1 and gw.spot == -gw.perp == D(-5)
        assert lost.request.client_order_id != entries(gw)[0].client_order_id
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_lost_order_that_was_filled_gets_its_hedge_as_soon_as_the_exchange_answers(tmp_path):
    engine, gw, _, t = await start(tmp_path, target="1500", lose={1: "executed"})
    try:
        await frozen(t)
        assert gw.spot == D(-5) and gw.perp == 0
        gw.down = False
        await until(lambda: gw.perp == D(5), 1)  # No wait of one minute here.
        await until(lambda: t.status == "completed")
        assert gw.spot == -gw.perp == D(-15) and t.spot_notional == t.hedged_notional == 1500
        assert len({r.client_order_id for r in gw.requests}) == len(gw.requests)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_lost_reply_is_not_waited_for_twice(tmp_path):
    """The run used to wait for a second confirmation time before anybody asked again."""
    engine, gw, _, t = await start(tmp_path, lose={1: "executed"})
    engine.confirmation_timeout_ms = 600
    try:
        await until(lambda: gw.down)
        lost = asyncio.get_running_loop().time()
        await frozen(t)
        assert asyncio.get_running_loop().time() - lost < 0.9
        # An unreachable exchange is asked again just as often, however long it takes.
        seen = t.interruptions
        await asyncio.sleep(0.3)
        assert t.interruptions == seen and t.next_retry_ts_ms
        assert t.error == "暂时连不上交易所，连上后自动继续"
        gw.down = False
        await until(lambda: t.status == "completed")
        assert gw.spot == -gw.perp == D(-5)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_no_second_hedge_when_somebody_has_already_closed_the_gap(tmp_path):
    engine, gw, _, t = await start(tmp_path, lose={1: "executed"})
    try:
        await frozen(t)
        gw.perp, gw.down = D(5), False  # Bought by hand during the outage.
        await until(lambda: t.status == "completed")
        assert gw.perp == D(5) and len(gw.requests) == 1
        assert t.snapshot()["levelled_base"] == "5" and t.hedged_notional == 500
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_partly_closed_gap_waits_until_it_is_level(tmp_path):
    engine, gw, _, t = await start(tmp_path, lose={1: "executed"})
    try:
        await frozen(t)
        gw.perp, gw.down = D(2), False
        await until(lambda: "不一致" in t.error)
        await asyncio.sleep(0.2)
        assert t.runner.done() and gw.perp == D(2) and t.snapshot()["auto_resume"]
        gw.perp = D(5)  # Now the rest was bought by hand as well.
        await until(lambda: t.status == "completed")
        assert gw.perp == D(5) and len(gw.requests) == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("doubt", ["", "listed", "positions"])
async def test_a_lost_reply_after_other_fills_is_ruled_out_by_its_id(tmp_path, doubt):
    engine, gw, _, t = await start(tmp_path, target="1500", lose={2: "never arrived"})
    try:
        await frozen(t)
        assert t.spot_notional == 500
        lost, gw.down = t.pending[0], False
        listed = gw._list
        if doubt == "listed":
            async def with_lost(path, **kwargs):
                return [*await listed(path, **kwargs), {"clOrdId": lost.request.client_order_id}]
            gw.http.get = with_lost
        if doubt == "positions":
            gw.spot -= 10
        sent_long_ago(t)
        if doubt:
            seen = gw.lookups
            await until(lambda: gw.lookups > seen + 4)
            assert lost.pending and t.runner.done() and len(entries(gw)) == 1
            gw.http.get = listed
            gw.spot = D(-5)
        await until(lambda: t.status == "completed")
        assert lost.reconciliation["kind"] == "verified_missing_entry"
        assert gw.spot == -gw.perp == D(-15) and t.spot_notional == 1500
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_any_temporary_error_is_followed_by_another_start(tmp_path):
    engine, gw, risk, t = await start(tmp_path)
    risk.refusals = [ValueError("预计 MM 440% < 最低开仓线 500%"), GatewayError("51000"), RuntimeError("?")]
    try:
        await until(lambda: t.status == "completed")
        assert not risk.refusals and gw.spot == -gw.perp == D(-5)
        assert not t.keep_running and t.trouble_ts_ms is None and not t.snapshot()["auto_resume"]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_starts_get_rarer_while_nothing_changes(tmp_path, monkeypatch):
    monkeypatch.setattr(snipe_keeper, "DELAYS_SEC", (0.02, 0.05, 5))
    engine, _, risk, t = await start(tmp_path)
    risk.refusals = [ValueError("保证金不足")] * 99
    try:
        await until(lambda: len(risk.budgets) == 3)
        since = t.trouble_ts_ms
        await asyncio.sleep(0.3)
        assert len(risk.budgets) == 3 and t.trouble_ts_ms == since
        assert t.next_retry_ts_ms and t.error == "保证金不足"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["pause", "stop", "close"])
async def test_the_owner_has_the_last_word_during_an_interruption(tmp_path, stop):
    engine, gw, _, t = await start(tmp_path, lose={1: "never arrived"})
    try:
        await frozen(t)
        if stop == "close":  # A one-click close pauses the coin in the same way.
            await engine.stop_entries(ccy="SOL")
        else:
            await engine.control(t.task_id, stop)
        saved = (await engine.store.load())["tasks"][0]
        assert not saved["keep_running"] and not t.snapshot()["auto_resume"]
        gw.down = False
        sent_long_ago(t)
        await engine.reconcile_task(t.task_id)
        await asyncio.sleep(0.2)
        assert t.status == ("stopped" if stop == "stop" else "paused")
        assert t.runner.done() and not entries(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_reason_for_the_owner_stops_for_good_and_survives_a_restart(tmp_path):
    class Used(NeedsOwner, ValueError):
        pass

    engine, gw, risk, t = await start(tmp_path)
    risk.refusals = [Used("账户可借币额度已用满")]
    await until(lambda: t.halted)
    await asyncio.sleep(0.2)
    assert t.status == "paused" and t.control == "pause" and not entries(gw)
    assert t.snapshot()["stop_reason"] == "账户可借币额度已用满" and not t.snapshot()["auto_resume"]
    await engine.shutdown()

    again = new_engine(tmp_path, gw, risk)
    await again.initialize()
    try:
        t = again.tasks[t.task_id]
        await asyncio.sleep(0.2)
        assert t.runner is None and t.stop_reason == "账户可借币额度已用满"
        await again.control(t.task_id, "resume")  # The owner can always start it again.
        await until(lambda: t.status == "completed")
        assert not t.stop_reason
    finally:
        await again.shutdown()


@pytest.mark.asyncio
async def test_a_failed_hedge_still_waits_for_the_owner(tmp_path):
    engine, gw, _, t = await start(tmp_path, target="1500", fail_hedge=True)
    try:
        await until(lambda: t.runner.done())
        await asyncio.sleep(0.2)
        assert t.halted and not t.keep_running and t.runner.done()
        assert len(entries(gw)) == 1 and "对冲" in t.stop_reason
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("paused", [False, True])
async def test_a_restart_only_brings_back_what_was_running(tmp_path, paused):
    engine, gw, risk, t = await start(tmp_path, fail_spot_at={i: EMPTY for i in range(1, 999)})
    await until(lambda: t.status == "waiting_inventory")
    if paused:
        await engine.control(t.task_id, "pause")
        await until(lambda: t.runner.done())
    await engine.shutdown()
    assert t.runner.done()

    gw.fail_spot_at = {}
    again = new_engine(tmp_path, gw, risk)
    await again.initialize()
    try:
        t = again.tasks[t.task_id]
        assert t.status == "reconciling" and t.snapshot()["auto_resume"] is not paused
        if paused:
            await asyncio.sleep(0.2)
            assert t.runner is None and gw.spot == 0
        else:
            await until(lambda: t.status == "completed")
            assert gw.spot == -gw.perp == D(-5)
    finally:
        await again.shutdown()


@pytest.mark.asyncio
async def test_a_restart_during_a_catch_settles_it_and_goes_on(tmp_path):
    engine, gw, risk, t = await start(tmp_path, target="3500")
    await until(lambda: t.spot_notional >= 500)
    await engine.shutdown()
    again = new_engine(tmp_path, gw, risk)
    await again.initialize()
    try:
        t = again.tasks[t.task_id]
        await until(lambda: t.status == "completed")
        assert gw.spot == -gw.perp == D(-35) and t.spot_notional == t.hedged_notional == 3500
    finally:
        await again.shutdown()


@pytest.mark.asyncio
async def test_missing_trade_details_do_not_stop_the_task(tmp_path):
    engine, gw, _, t = await start(tmp_path)
    details, broken, publish = gw.get_order_fills, [True], gw.event_bus.publish

    async def flaky(*args, **kwargs):
        if broken[0]:
            raise NetworkTransientError("OKX HTTP transport error: ")
        return await details(*args, **kwargs)

    async def without_fills(event):
        if not hasattr(event, "fill_id"):
            await publish(event)

    gw.get_order_fills, gw.event_bus.publish = flaky, without_fills
    try:
        await until(lambda: t.runner.done())
        assert t.spot_notional == 500 and not t.halted and t.snapshot()["auto_resume"]
        broken[0] = False
        await until(lambda: t.status == "completed")
        assert gw.spot == -gw.perp == D(-5) and len(entries(gw)) == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_waiting_task_can_be_edited_but_blocks_other_closes_until_it_is_paused(tmp_path):
    engine, _, risk, t = await start(tmp_path)
    risk.refusals = [ValueError("保证金不足")] * 99
    risk.adjusting_symbols = set()
    try:
        await until(lambda: t.interruptions > 1 and t.runner.done())
        await engine.update_parameters(t.task_id, MarketSnipeUpdate(target_notional_usdt=D(700)))
        assert t.keep_running and not t.halted and t.request.target_notional_usdt == 700
        with pytest.raises(ValueError, match="在途操作"):
            engine.ensure_close_allowed("SOL")
        await engine.control(t.task_id, "pause")
        await until(lambda: t.runner.done())
        engine.ensure_close_allowed("SOL")
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("age_sec, rows, proven", [
    (120, [], True), (120, [{"clOrdId": "other"}], True),
    (30, [], False),  # It may still arrive.
    (3 * 86400, [], False),  # Too old for the exchange's lists.
    (120, [{"clOrdId": "lost"}], False), (120, [{"clOrdId": "other"}] * 100, False),
])
async def test_what_proves_that_an_order_never_reached_the_exchange(age_sec, rows, proven):
    gw = Exchange()

    async def listed(path, **kwargs):
        return rows

    gw.http.get = listed
    proof = await verify_missing_entry(gw, "SOL-USDT", "lost", now_ms() - age_sec * 1000)
    assert bool(proof) is proven


class Account(Exchange):
    """The coin is already held when the task starts, and its debt grows by interest."""

    def __init__(self):
        super().__init__()
        self.interest, self.others = D(0), []

    async def get_account_health_and_balances(self):
        health, _ = await super().get_account_health_and_balances()
        return health, {"SOL": SpotBalanceSnapshot(
            VenueId.OKX, "SOL", self.spot, self.spot, max(D(0), -self.spot))}

    async def get_interest_accrued(self, ccy, limit):
        return [dict(ccy=ccy, ts=now_ms(), interest=str(self.interest), mgnMode="cross",
                     type="2")] if self.interest else []

    async def _list(self, path, *, params, **kwargs):
        return [*await super()._list(path, params=params, **kwargs), *self.others]


class AccountRisk(Risk):
    check_positions = MarketSnipeRisk.check_positions
    check_settled = MarketSnipeRisk.check_settled
    check_lost_entry = MarketSnipeRisk.check_lost_entry

    async def finish(self, t):
        await super().finish(t)
        await self.check_settled(t)


async def lost_on(tmp_path, spot, perp, reply=1, target=500):
    """Only one reply of a task is lost, and the account held this much before."""
    gw, risk = Account(), AccountRisk()
    gw.spot, gw.perp, gw.lose = D(spot), D(perp), {reply: "never arrived"}
    engine = new_engine(tmp_path, gw, risk)
    await engine.initialize()
    snap = await engine.create(MarketSnipeRequest(
        ccy="SOL", target_notional_usdt=D(target), retry_interval_ms=100))
    t = engine.tasks[snap["task_id"]]
    await engine.control(t.task_id, "start")
    await frozen(t)
    assert engine.reconcile_blocked  # No other coin gets an order meanwhile.
    return engine, gw, t, t.pending[0]


# TURBO, 2027-01-02: the debt as OKX reports it, before and after an hour's interest.
TURBO = D("-9760614.024828315"), D("9758000"), D("2261.9246941137116646"), D("-9762875.949522428")


@pytest.mark.asyncio
@pytest.mark.parametrize("off, proven", [(0, True), (D("0.001"), False), (-1, False)])
async def test_a_large_debt_is_compared_as_exactly_as_the_exchange_reports_it(off, proven):
    gw, sent = Account(), now_ms() - 120_000
    before, gw.perp, gw.interest, gw.spot = TURBO
    gw.spot += off
    proof = await verify_empty_entry(
        gw, "SOL-USDT", "lost", sent, baseline_spot=before, baseline_perp=gw.perp,
        baseline_ts_ms=sent - 3_600_000)
    assert bool(proof) is proven


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["interest", "leftover", "leftover debt", "other orders"])
async def test_a_lost_reply_never_holds_up_the_other_coins_for_long(tmp_path, case):
    """TURBO stood still for 25 minutes on 2027-01-02, and AVNT with it."""
    held = {"interest": TURBO[:2], "leftover": ("0.05", 0), "leftover debt": ("-0.05", 0),
            "other orders": (-100, 100)}[case]
    engine, gw, t, lost = await lost_on(tmp_path, *held)
    try:
        if case == "interest":
            gw.interest, gw.spot = TURBO[2:]
        if case == "other orders":
            gw.others = [{"clOrdId": "by hand"}]
        before = gw.spot, gw.perp
        gw.down = False
        sent_long_ago(t)
        await until(lambda: t.status == "completed")
        assert lost.rejected and not engine.reconcile_blocked
        assert (gw.spot, gw.perp) == (before[0] - 5, before[1] + 5) and len(entries(gw)) == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_position_closed_by_hand_meanwhile_is_the_new_start(tmp_path):
    engine, gw, t, lost = await lost_on(tmp_path, -100, 100)
    try:
        gw.spot, gw.perp, gw.down = D(-100), D(40), False  # Only one leg so far.
        sent_long_ago(t)
        await until(lambda: "60" in t.error)
        assert "拉平" in t.error and lost.pending and not entries(gw)
        gw.spot = D(-40)
        await until(lambda: t.status == "completed")
        assert lost.reconciliation["kind"] == "verified_missing_entry"
        assert (gw.spot, gw.perp) == (D(-45), D(45)) and t.spot_notional == 500
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("spot, perp", [
    ("-105.3", "105.3"), ("-105", "105"), (0, 0), ("-50", "50"),  # Levelled, or closed.
    ("-105.3", "105"),  # Nobody did anything.
])
async def test_what_others_do_meanwhile_does_not_hold_up_a_task_with_fills(
    tmp_path, monkeypatch, spot, perp
):
    """The owner is likely to do something, because that order holds up every other coin."""
    monkeypatch.setattr(risk_module, "LOOK_AGAIN_SEC", 0)
    engine, gw, t, lost = await lost_on(tmp_path, -100, 100, reply=2, target=1500)
    try:
        assert t.spot_notional == 500 and (gw.spot, gw.perp) == (-105, 105)
        gw.interest, gw.down = D(".3"), False
        gw.spot = D(-100)  # One leg of a close is always the first.
        sent_long_ago(t)
        await until(lambda: "永续比现货多 5 SOL" in t.error)
        assert lost.pending and len(entries(gw)) == 1
        gw.spot, gw.perp = D(spot), D(perp)
        await until(lambda: t.status == "completed")
        assert lost.reconciliation["kind"] == "verified_missing_entry"
        assert t.spot_notional == 1500 and not engine.reconcile_blocked
        assert (gw.spot, gw.perp) == (D(spot) - 10, D(perp) + 10)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize("action", ["pause", "stop"])
@pytest.mark.parametrize("held", [TURBO[:2], ("0.05", 0), (0, 0)])
async def test_a_lost_reply_is_settled_after_the_owner_has_stopped_the_task(tmp_path, action, held):
    engine, gw, t, lost = await lost_on(tmp_path, *held)
    try:
        await engine.control(t.task_id, action)
        await engine.reconcile_inactive()
        assert lost.pending and engine.reconcile_blocked and "自动继续" not in t.error
        gw.down = False
        sent_long_ago(t)
        await engine.reconcile_inactive()
        assert lost.rejected and not engine.reconcile_blocked
        assert t.status == ("stopped" if action == "stop" else "paused")
        await asyncio.sleep(0.05)
        assert t.runner.done() and not t.keep_running and not entries(gw)
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_a_restart_settles_a_lost_reply_from_before_it(tmp_path):
    engine, gw, t, lost = await lost_on(tmp_path, *TURBO[:2])
    sent_long_ago(t)
    await engine.store.put("orders", t.task_id, lost.payload(), lost.request.client_order_id)
    await engine.shutdown()
    _, _, gw.interest, gw.spot = TURBO
    gw.down = False
    again = new_engine(tmp_path, gw, AccountRisk())
    await again.initialize()
    try:
        t = again.tasks[t.task_id]
        await until(lambda: t.status == "completed")
        assert t.orders[lost.request.client_order_id].rejected and not again.reconcile_blocked
        assert gw.spot == TURBO[3] - 5 and len(entries(gw)) == 1
    finally:
        await again.shutdown()
