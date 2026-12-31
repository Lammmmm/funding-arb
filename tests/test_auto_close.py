"""The automatic close: real money moves without a click, so every way in and out is pinned."""

import asyncio
from decimal import Decimal as D
import time
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from test_closed_positions import HOUR, MIN, T0, VALUES, Ledger
from test_one_click_close import _FakeCloseTestGateway

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    ArbDirection, Environment, InstrumentType, OrderSide, OrderType, VenueId,
)
from funding_arb.core.types import (
    CandleBar, OrderBookSnapshot, PriceLevel, TickerPriceSnapshot, now_ms,
)
from funding_arb.monitor.push_center import PushCenter
from funding_arb.server.app import create_app
from funding_arb.server.auto_close import AutoCloser
from funding_arb.server.closed_positions import CarryLoss, build_rounds, carry_loss
from funding_arb.server.schemas import PremiumCloseWatchCreateRequest

DAY_BAR = 15 * MIN
ON_HOUR = T0 // HOUR * HOUR + HOUR  # a settlement
PAIR = ("STRK-USDT", "STRK-USDT-SWAP")


# --- how much a position has lost -----------------------------------------------------


def at(hours, seconds=0):
    """Bill time relative to T0, on a full hour plus the exchange's booking delay."""
    return ON_HOUR - T0 + int(hours * HOUR) + seconds * 1000


class Bills(Ledger):
    """1000 coins at 0.1 (100 U) against 100 contracts unless a test says otherwise."""

    def open(self, hours=-0.5, coins=1000):
        self.spot(at(hours), -D(coins), "0.1", fee="0")
        self.perp(at(hours, 1), coins // 10, "0.1", fee="0")

    def settle(self, hours, pct, contracts=100):
        amount = D(pct) / 100 * contracts * 10 * D("0.1")
        self._add(at(hours, 2), "8", "174", "SWAP", "USDT", amount,
                  px="0.1", pnl=str(amount), sz=str(contracts))

    def charge(self, hours, pct, owed=None):
        self.interest(at(hours, 80), abs(owed or self.held) * D(pct) / 100)

    @property
    def loss(self):
        return carry_loss(build_rounds("BARD", self.rows)[-1], VALUES)


def near(value, pct):
    return abs(value - D(pct)) < D("0.0005")


def test_loss_is_measured_from_the_best_point_and_starts_at_zero():
    led = Bills()
    led.open()
    assert led.loss.pct == 0 and led.loss.settled_ts is None
    led.charge(0, "0.02")
    assert near(led.loss.pct, "0.02")  # never earned anything: counted from the opening
    led.settle(4, "0.30")
    led.charge(4, "0.02")
    led.charge(5, "0.02")
    led.charge(6, "0.02")
    assert near(led.loss.pct, "0.04")  # below the best point, though still ahead overall
    assert led.loss.settled_ts == ON_HOUR + 4 * HOUR and led.loss.settled_pct == 0
    assert abs(led.loss.borrow_apr_pct - D("175.2")) < D("0.1")


def test_funding_is_no_best_point_before_its_interest_is_charged():
    """UMA, 2026-12-11 22:00: the 81 s between the two bills added an hour's interest to the loss."""
    led = Bills()
    led.open()
    led.settle(4, "0.10")
    assert led.loss.pct == 0
    led.charge(4, "0.04")
    assert led.loss.pct == led.loss.settled_pct == 0
    led.charge(5, "0.01")
    assert near(led.loss.pct, "0.01")


def test_adding_and_reducing_does_not_move_the_loss():
    led = Bills()
    led.open()
    led.charge(0, "0.10")
    led.open(0.5, coins=9000)  # ten times the size
    assert near(led.loss.pct, "0.10")
    led.charge(1, "0.10")
    led.settle(4, "-0.05", contracts=1000)
    assert near(led.loss.pct, "0.25")


def test_interest_counts_against_what_was_owed_on_the_hour():
    led = Bills()
    led.open()
    owed = led.held
    # Nine tenths bought back between the full hour and the moment the interest is booked.
    led.perp(at(4, 5), -90, "0.1", fee="0")
    led.spot(at(4, 6), "900", "0.1", fee="0")
    led.charge(4, "0.02", owed=owed)
    assert near(led.loss.pct, "0.02")


def test_a_settlement_counts_once_its_interest_has_arrived():
    led = Bills()
    led.open()
    led.charge(3, "0.01")
    led.settle(4, "-0.5")
    assert led.loss.settled_ts is None  # interest of the hour is still missing
    led.charge(4, "0.01")
    assert led.loss.settled_ts == ON_HOUR + 4 * HOUR and near(led.loss.settled_pct, "0.52")
    led.charge(5, "0.01")
    assert near(led.loss.settled_pct, "0.52") and near(led.loss.pct, "0.53")


def test_reopening_at_once_starts_from_zero():
    led = Bills()
    led.open()
    led.charge(0, "0.5")
    led.perp(at(1), -100, "0.1", fee="0")
    led.spot(at(1, 1), -led.held, "0.1", fee="0")
    led.open(1.1)
    assert len(build_rounds("BARD", led.rows)) == 1  # still one position in the books
    assert led.loss.pct == 0 and led.loss.since_ts == T0 + at(1.1, 1)


def test_unknown_contract_value_gives_no_figure_instead_of_a_wrong_one():
    led = Bills()
    led.open()
    led.settle(4, "-0.5")
    assert carry_loss(build_rounds("BARD", led.rows)[-1], {}) is None


# --- a simulated account that really moves ----------------------------------------------


def exchange():
    class Exchange(_FakeCloseTestGateway):
        coins, perp_bid, connections = {"spot": D("-5000"), "perp": D("5000")}, D("0.0557"), []

        def __init__(self, *args):
            super().__init__(*args)
            self.connections.append(self)

        def _move(self, order, quantity):
            leg = "perp" if order.inst_type == InstrumentType.PERP else "spot"
            self.coins[leg] += quantity if order.side == OrderSide.BUY else -quantity

        async def get_net_position_base(self, symbol, inst_type):
            return self.coins["perp" if inst_type == InstrumentType.PERP else "spot"]

        async def get_orderbook(self, symbol, inst_type, depth=5):
            bid = type(self).perp_bid if inst_type == InstrumentType.PERP else D("0.0558")
            return OrderBookSnapshot(
                venue=VenueId.OKX, symbol=symbol, ts_ms=now_ms(),
                bids=(PriceLevel(bid, D("50000")),), asks=(PriceLevel(bid + D("0.0002"), D("50000")),))

        async def place_order(self, req):
            if req.order_type == OrderType.MARKET:
                self._move(req, req.qty_base)
            return await super().place_order(req)

        async def emit_maker_fill(self, cid, quantity):
            self._move(self._open_orders[cid], quantity)
            await super().emit_maker_fill(cid, quantity)

    return Exchange


class Market:
    """Public prices: spot at 1, perpetual so that the premium is what the test asks for."""

    def __init__(self):
        self.day, self.now, self.calls = [D("0.1")] * 96, D("0.1"), 0

    async def get_candles(self, symbol, *, bar, limit, inst_type):
        assert (bar, limit) == ("15m", 96)
        self.calls += 1
        rates = self.day if inst_type == InstrumentType.PERP else [D(0)] * len(self.day)
        return [CandleBar(i * DAY_BAR, *[1 + r / 100] * 4) for i, r in enumerate(rates)]

    async def get_ticker(self, symbol, inst_type):
        price = 1 + self.now / 100 if inst_type == InstrumentType.PERP else D(1)
        return TickerPriceSnapshot(symbol, price, price, price)


class Phone:
    def __init__(self):
        self.messages = []

    async def send_alert(self, title, message, severity, **_):
        self.messages.append(f"{title}\n{message}")
        return True


def carry(pct="0.40", *, settled=ON_HOUR, since=ON_HOUR - 90 * HOUR, apr="50", contracts=5000, **over):
    loss = CarryLoss(since, D(pct), settled, D(pct), D(apr))
    return SimpleNamespace(**{
        "contracts": D(contracts), "held_base": D("-5000"), "complete": True, "loss": loss, **over})


class Rig:
    """An AutoCloser on a real supervisor, with its own clock."""

    def __init__(self, client, gateway):
        self.client, self.gateway = client, gateway
        self.sup, self.watcher = client.app.state.supervisor, client.app.state.premium_watcher
        self.now, self.mono, self.blocked, self.borrowed = ON_HOUR - HOUR, 0.0, False, set()
        self.market, self.phone = Market(), Phone()
        self.ledger = SimpleNamespace(
            synced_ts=self.now, open_positions={"STRK": carry("0.10", settled=ON_HOUR - 4 * HOUR)})
        self.closer = AutoCloser(
            supervisor=self.sup, store=self.sup.state_store, ledger=self.ledger,
            premium_watcher=self.watcher, market=self._market, portfolio=lambda: None,
            push=PushCenter(self.phone, clock=lambda: self.mono),
            blocked=lambda: self.blocked, borrowing=lambda coin: coin in self.borrowed,
            clock=lambda: self.now)
        client.portal.call(self.closer._load)

    async def _market(self):
        return self.market

    def on(self):
        self.client.portal.call(self.closer.switch, "STRK", True)
        return self

    def off(self):
        self.client.portal.call(self.closer.switch, "STRK", False)

    def later(self, ms):
        self.now += ms
        self.mono += ms / 1000
        self.ledger.synced_ts = self.now

    def step(self, ms=0):
        self.later(ms)
        self.client.portal.call(self.closer.step)

    def settle(self, pct="0.40", **over):
        """The settlement is booked and five minutes have passed."""
        self.ledger.open_positions["STRK"] = carry(pct, **over)
        self.step(ON_HOUR + 5 * MIN - self.now)

    @property
    def switch(self):
        return self.closer._switches.get("STRK")

    @property
    def running(self):
        return self.sup.running_close(*PAIR)

    def task(self, task_id):
        return next(t for t in self.client.get("/api/tasks").json() if t["task_id"] == task_id)

    def fill(self, quantity=None):
        """Fill the resting order of the close at work, wholly or in part."""
        managed = self.sup._active_tasks[self.running[0]]
        gateway = managed.engine.gateway
        order = until(lambda: next(
            (o for o in gateway._open_orders.values() if not o.status.is_terminal), None))
        self.client.portal.call(
            gateway.emit_maker_fill, order.client_order_id, quantity or order.qty_base)


def until(check, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        found = check()
        if found:
            return found
        time.sleep(0.01)
    pytest.fail("expected change did not happen")


def dashboard(db, gateway):
    return TestClient(create_app(
        venue=VenueId.OKX, db_path=db, server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=gateway, portfolio_gateway_factory=gateway, dashboard_token=""))


@pytest.fixture
def rig(tmp_path):
    gateway = exchange()
    with dashboard(tmp_path / "auto.sqlite", gateway) as client:
        yield Rig(client, gateway)


# --- when it closes ---------------------------------------------------------------------


def test_switched_off_it_never_acts(rig):
    rig.settle("9.99")
    assert rig.running is None and rig.switch is None


@pytest.mark.parametrize("pct, closes", [("0.3499", False), ("0.35", True)])
def test_closes_at_the_limit_and_not_before(rig, pct, closes):
    rig.on().settle(pct)
    assert (rig.running is not None) == closes
    assert rig.switch.status == ("closing" if closes else "armed")


def test_each_settlement_is_judged_once_with_its_own_bills(rig):
    rig.on()
    late = carry("0.40")
    rig.ledger.open_positions["STRK"] = late
    rig.step(HOUR + 4 * MIN)  # booked, but the five minutes are not over
    assert rig.running is None
    rig.ledger.synced_ts = rig.now - 6 * MIN  # the record has stopped updating
    rig.now += MIN
    rig.client.portal.call(rig.closer.step)
    assert rig.running is None
    # The loss at the settlement decides, not what has been charged since.
    rig.ledger.open_positions["STRK"] = carry("0.40", loss=CarryLoss(
        late.loss.since_ts, D("0.40"), ON_HOUR, D("0.30"), D("50")))
    rig.step(MIN)
    assert rig.running is None and rig.switch.checked_ts == ON_HOUR
    rig.ledger.open_positions["STRK"] = late
    rig.step(HOUR)
    assert rig.running is None  # that settlement has been judged
    rig.ledger.open_positions["STRK"] = carry("0.40", settled=ON_HOUR + 4 * HOUR)
    rig.step(3 * HOUR)
    assert rig.running is not None


def test_switching_on_beyond_the_limit_waits_for_the_next_settlement(rig):
    rig.later(HOUR + 30 * MIN)
    rig.ledger.open_positions["STRK"] = carry("0.98")
    rig.on().step(MIN)
    assert rig.running is None and rig.switch.status == "armed"
    rig.ledger.open_positions["STRK"] = carry("0.99", settled=ON_HOUR + 4 * HOUR)
    rig.step(4 * HOUR)
    assert rig.running is not None


def test_switching_on_right_after_a_settlement_leaves_that_one_out(rig):
    rig.later(HOUR + 3 * MIN)  # its bills are still coming in
    rig.on().settle("0.98")
    assert rig.running is None
    rig.ledger.open_positions["STRK"] = carry("0.99", settled=ON_HOUR + 4 * HOUR)
    rig.step(4 * HOUR)
    assert rig.running is not None


@pytest.mark.parametrize("gap", [{"loss": None}, {"complete": False}])
def test_incomplete_figures_never_close(rig, gap):
    rig.on().settle("9.99", **gap)
    assert rig.running is None and rig.switch.status == "armed"


# --- how it closes ------------------------------------------------------------------------


def test_closes_everything_with_limit_orders_then_switches_off(rig):
    rig.on().settle()
    task_id, premium = rig.running
    task = rig.task(task_id)
    assert premium is None and task["force_market_mode"] is False
    assert (task["action"], task["direction"], task["target_base_qty"]) == ("close", "negative", "5000")
    assert task["close_verification"]["auto_cleanup"] is True  # as the button on the page asks for
    maker = until(lambda: next(
        (o for g in rig.gateway.connections for o in g.placed_orders), None))
    assert (maker.order_type, maker.side) == (OrderType.POST_ONLY, OrderSide.BUY)
    while rig.running is not None:
        before = rig.gateway.coins["perp"]
        rig.fill()
        until(lambda was=before: rig.gateway.coins["perp"] < was)
        if not rig.gateway.coins["perp"]:
            until(lambda: rig.running is None)
    assert rig.gateway.coins == {"spot": 0, "perp": 0}
    rig.step(MIN)
    assert rig.switch is None and rig.phone.messages == []


def test_low_premium_waits_for_the_median_and_four_hours_at_most(rig):
    rig.market.day = [D("-0.2")] * 20 + [D("0.3")] * 76
    rig.market.now = D("-0.1")
    rig.on().settle()
    waiting, premium = rig.running
    assert premium == D("0.3")
    rig.step(4 * HOUR - MIN)
    assert rig.running == (waiting, premium)
    rig.step(MIN)
    task_id, premium = rig.running
    assert task_id != waiting and premium is None
    assert rig.task(waiting)["state_reason"] == "replace_premium_close"
    rig.step(MIN)
    assert rig.running == (task_id, None) and rig.switch.status == "closing"


def test_a_hand_over_that_fails_half_way_is_made_up_for(rig, monkeypatch):
    rig.market.now = D("-1")
    rig.on().settle()
    real = rig.sup.start_task

    async def refuse(*_, **__):
        raise ValueError("启动失败")

    monkeypatch.setattr(rig.sup, "start_task", refuse)
    rig.step(4 * HOUR)
    assert rig.running is None and rig.switch.status == "closing"  # stopped, not replaced
    monkeypatch.setattr(rig.sup, "start_task", real)
    rig.step(MIN)
    assert rig.running[1] is None and rig.switch.failures == 0


@pytest.mark.parametrize("change", [
    lambda m: setattr(m, "now", D("0.05")),  # above the lowest quarter
    lambda m: setattr(m, "day", m.day[:71]),  # listed today
    lambda m: setattr(m, "get_ticker", None),  # prices unavailable
])
def test_otherwise_it_does_not_wait(rig, change):
    rig.market.day = [D("0.0")] * 40 + [D("0.3")] * 56
    rig.market.now = D("-0.1")
    change(rig.market)
    rig.on().settle()
    assert rig.running[1] is None


def test_expensive_loans_do_not_wait(rig):
    rig.market.now = D("-1")
    rig.on().settle(apr="201")
    assert rig.running[1] is None and not rig.market.calls


def test_a_target_premium_set_by_hand_gives_way(rig):
    rig.client.portal.call(rig.watcher.create_watch, PremiumCloseWatchCreateRequest(
        spot_symbol=PAIR[0], perp_symbol=PAIR[1], direction="negative", close_premium_pct="5"))
    rig.on().settle()
    assert rig.running[1] is None
    assert rig.watcher.find_active_watch(*PAIR, ArbDirection.NEGATIVE) is None


# --- interruptions ------------------------------------------------------------------------


def test_stopping_the_close_by_hand_switches_off_and_keeps_the_rest(rig):
    rig.on().settle()
    task_id, _ = rig.running
    assert rig.client.post(f"/api/tasks/{task_id}/stop", json={"reason": "manual_stop"}).status_code == 200
    rig.step(MIN)
    assert rig.running is None and rig.switch is None
    rig.settle(settled=ON_HOUR + 8 * HOUR)
    assert rig.running is None and rig.gateway.coins["perp"] == 5000


def test_stopping_by_hand_wins_when_the_wait_ends_at_that_moment(rig, monkeypatch):
    rig.market.now = D("-1")
    rig.on().settle()
    waiting, _ = rig.running
    capacity = rig.closer._capacity

    async def stopped_meanwhile(coin):
        await rig.sup.stop_task(waiting)
        return await capacity(coin)

    monkeypatch.setattr(rig.closer, "_capacity", stopped_meanwhile)
    rig.step(4 * HOUR)
    monkeypatch.setattr(rig.closer, "_capacity", capacity)
    rig.step(MIN)
    assert rig.running is None and rig.switch is None and rig.gateway.coins["perp"] == 5000


def test_switching_off_does_not_cut_the_final_clean_up_short(rig, monkeypatch):
    rig.on().settle()
    managed, seen, release = rig.sup._active_tasks[rig.running[0]], [], []

    async def clean_up(*_, **__):
        seen.append("started")
        while not release:
            await asyncio.sleep(0.01)
        seen.append("finished")

    monkeypatch.setattr(rig.sup, "_verify_close_result", clean_up)
    rig.client.portal.call(managed.engine.stop_gracefully, "目标已完成")
    until(lambda: seen)
    rig.off()
    release.append(True)
    until(lambda: rig.running is None)
    assert seen == ["started", "finished"] and rig.switch is None


def test_switching_off_stops_a_close_at_work(rig):
    rig.on().settle()
    assert rig.running is not None
    rig.off()
    assert rig.running is None and rig.switch is None and rig.gateway.coins["perp"] == 5000


def test_closing_by_hand_instead_is_left_alone(rig):
    rig.on().settle()
    mine, _ = rig.running
    answer = rig.client.post("/api/portfolio/close-now?auto_cleanup=true", json={
        "spot_symbol": PAIR[0], "perp_symbol": PAIR[1], "direction": "negative",
        "target_base_qty": "5000", "force_market_mode": True, "replace_close_task_id": mine})
    assert answer.status_code == 200, answer.text
    rig.step(MIN)
    assert rig.switch is None


@pytest.mark.parametrize("clean_stop", [True, False])
def test_a_restart_goes_on_with_what_is_left(tmp_path, clean_stop):
    db, gateway = tmp_path / "restart.sqlite", exchange()
    with dashboard(db, gateway) as client:
        rig = Rig(client, gateway).on()
        rig.settle()
        first, _ = rig.running
        rig.fill(D("1500"))  # 84 U: enough to be hedged at once
        until(lambda: gateway.coins["perp"] < 5000)
        clock = rig.now
        if not clean_stop:  # the process dies: the task stays marked as running
            state = client.portal.call(rig.sup.state_store.load_task_record, first).state
    left = gateway.coins["perp"]
    assert left == -gateway.coins["spot"] and 0 < left < 5000
    with dashboard(db, gateway) as client:
        rig = Rig(client, gateway)
        rig.now, rig.ledger.synced_ts = clock, clock
        assert rig.switch.status == "closing" and rig.running is None
        if not clean_stop:
            client.portal.call(rig.sup.state_store.save_task_state, first, state)
        rig.step(MIN)
        task_id, _ = rig.running
        assert (task_id == first) != clean_stop
        assert clean_stop is False or D(rig.task(task_id)["target_base_qty"]) == left
        rig.step(MIN)
        assert rig.switch.task_id == task_id and rig.switch.failures == 0


def test_position_closed_or_reopened_by_hand_switches_off(rig):
    rig.on()
    rig.ledger.open_positions.clear()  # the record alone is not proof: it may be behind
    rig.gateway.coins["perp"] = D("5000")
    rig.step(MIN)
    assert rig.switch.status == "armed"
    rig.gateway.coins["perp"] = D("0")
    rig.step(MIN)
    assert rig.switch is None

    rig.gateway.coins["perp"] = D("5000")
    rig.ledger.open_positions["STRK"] = carry("0.10", settled=ON_HOUR - 4 * HOUR)
    rig.on().settle("9.99", since=rig.now + MIN)
    assert rig.switch is None and rig.running is None


def test_emergency_close_has_priority(rig):
    rig.on()
    rig.blocked = True
    rig.settle()
    assert rig.running is None and rig.switch.status == "armed"
    rig.blocked = False
    rig.step()
    assert rig.running is not None


def test_a_coin_that_is_still_being_borrowed_is_judged_afterwards(rig):
    pair = SimpleNamespace(base_ccy="STRK", direction="negative")
    rig.borrowed = {"ME"}
    assert not rig.on().closer.state(pair).borrowing
    rig.borrowed.add("STRK")
    rig.settle()
    rig.step(HOUR)
    assert rig.running is None and rig.switch.status == "armed" and rig.closer.state(pair).borrowing
    rig.borrowed.clear()
    rig.step()
    assert rig.running is not None and not rig.phone.messages
    rig.borrowed.add("STRK")  # It goes on by itself later. The close is not held up any more.
    rig.step(MIN)
    assert rig.running is not None and not rig.closer.state(pair).borrowing


def test_a_close_waiting_for_another_attempt_does_not_stop_a_new_borrow_task(rig, monkeypatch):
    started = failed(rig, monkeypatch)
    rig.on().settle()
    rig.step(MIN)  # broke off: goes on in five minutes
    rig.borrowed.add("STRK")
    for _ in range(40):
        rig.step(MIN)
    assert len(started) == 1 and rig.switch.status == "closing" and not rig.phone.messages
    rig.borrowed.clear()
    rig.step()
    assert len(started) == 2


def test_which_borrow_tasks_count(tmp_path, monkeypatch):
    """Paused by hand it no longer matters. Interrupted, it goes on by itself."""
    from funding_arb.execution.market_snipe import MarketSnipeRequest, MarketTask
    closers = []
    monkeypatch.setattr("funding_arb.server.app.AutoCloser",
                        lambda **options: closers.append(options) or SimpleNamespace())
    app = create_app(
        venues=[VenueId.OKX], server_envs={VenueId.OKX: Environment.LIVE}, dashboard_token="tok",
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        db_path=tmp_path / "live.sqlite")
    task = MarketTask(MarketSnipeRequest(ccy="STRK", target_notional_usdt=D(500)))
    app.state.runtimes[VenueId.OKX].market_snipe.tasks[task.task_id] = task
    borrowing = closers[0]["borrowing"]
    seen = {}
    for control, status, goes_on in (
        ("run", "waiting_inventory", True), ("pause", "paused", True), ("pause", "paused", False),
        ("pause", "draft", False), ("run", "completed", False), ("stop", "stopped", False),
    ):
        task.control, task.status, task.keep_running = control, status, goes_on
        seen[status, goes_on] = borrowing("STRK")
    assert [k for k, v in seen.items() if v] == [("waiting_inventory", True), ("paused", True)]
    task.control = "run"
    assert not borrowing("ME")


# --- trouble ------------------------------------------------------------------------------


def test_failing_to_start_is_retried_and_reported_after_half_an_hour(rig, monkeypatch):
    real = rig.sup.close_portfolio_position_now

    async def refuse(*_, **__):
        raise ValueError("循环抢币仍在确认成交或对冲")

    monkeypatch.setattr(rig.sup, "close_portfolio_position_now", refuse)
    rig.on().settle()
    assert rig.switch.status == "closing" and "循环抢币" in rig.switch.note
    for _ in range(29):
        rig.step(MIN)
    assert rig.phone.messages == []
    rig.step(MIN)
    rig.step(MIN)
    assert len(rig.phone.messages) == 1 and "STRK 自动平仓一直没做成" in rig.phone.messages[0]
    monkeypatch.setattr(rig.sup, "close_portfolio_position_now", real)
    rig.step(MIN)
    rig.step(MIN)
    assert rig.running is not None and rig.switch.note == ""
    assert "已恢复" in rig.phone.messages[1]


def failed(rig, monkeypatch, *, reason="risk_recovery_exhausted", **result):
    """Every close ends at once the way an exchange outage ends one."""
    started = []

    async def start(request, **_):
        started.append(request)
        return SimpleNamespace(task_id=f"t{len(started)}")

    async def snapshot(task_id):
        return SimpleNamespace(is_terminal=True, state_reason=reason, stop_reason=reason,
                               last_error=None, ref_price="0.0558")

    async def settlement(task_id):
        return {"open_order_count": 0, "has_unknown_orders": False, "unhedged_base_qty": D(0), **result}

    monkeypatch.setattr(rig.sup, "close_portfolio_position_now", start)
    monkeypatch.setattr(rig.sup, "get_task_snapshot", snapshot)
    monkeypatch.setattr(rig.sup, "get_execution_settlement_status", settlement)
    return started


def test_a_close_that_breaks_off_cleanly_is_tried_again_three_times(rig, monkeypatch):
    started = failed(rig, monkeypatch)
    rig.on().settle()
    for n in (2, 3, 4):
        rig.step(MIN)
        rig.step(4 * MIN)
        assert len(started) == n - 1  # not before the pause is over
        rig.step(MIN)
        assert len(started) == n
    rig.step(MIN)
    assert rig.switch.status == "stuck"
    rig.step(MIN)
    rig.step(HOUR)
    assert len(started) == 4 and len(rig.phone.messages) == 1
    assert "没平完" in rig.phone.messages[0] and "risk_recovery_exhausted" in rig.phone.messages[0]


@pytest.mark.parametrize("result", [
    {"unhedged_base_qty": D("-200")}, {"has_unknown_orders": True}, {"open_order_count": 1}])
def test_an_unhedged_or_unclear_end_needs_a_person(rig, monkeypatch, result):
    started = failed(rig, monkeypatch, **result)
    rig.on().settle()
    rig.step(MIN)
    rig.step(10 * MIN)
    assert len(started) == 1 and rig.switch.status == "stuck" and len(rig.phone.messages) == 1
    # Closed by hand: no switch is left behind, and the phone says that it is over.
    rig.ledger.open_positions.clear()
    rig.gateway.coins["perp"] = D("0")
    rig.step(MIN)
    assert rig.switch is None and "已恢复" in rig.phone.messages[1]


def test_giving_up_by_hand_sends_nothing(rig, monkeypatch):
    failed(rig, monkeypatch, open_order_count=1)
    rig.on().settle()
    rig.step(MIN)
    rig.step(MIN)
    assert rig.switch.status == "stuck" and len(rig.phone.messages) == 1
    rig.off()
    assert rig.switch is None and len(rig.phone.messages) == 1


def test_a_position_opened_after_the_close_is_never_closed_too(rig, monkeypatch):
    started = failed(rig, monkeypatch)
    rig.on().settle()
    rig.step(MIN)  # broke off: goes on in five minutes
    rig.ledger.open_positions["STRK"] = carry("0.01", since=rig.now + MIN)
    rig.step(6 * MIN)
    assert len(started) == 1 and rig.switch is None


def test_after_an_interruption_current_bills_come_first(rig, monkeypatch):
    """The position may have been closed and opened again by hand while the service was down."""
    started = failed(rig, monkeypatch, reason="server_shutdown")
    rig.on().settle()
    rig.now += 10 * MIN  # back up, bills not read yet
    rig.client.portal.call(rig.closer.step)
    assert len(started) == 1 and rig.switch.status == "closing"
    rig.ledger.open_positions["STRK"] = carry("0.01", since=rig.now)
    rig.step(2 * MIN)
    assert len(started) == 1 and rig.switch is None


def test_a_remainder_too_small_to_trade_counts_as_closed(rig, monkeypatch):
    failed(rig, monkeypatch, reason="剩余目标低于交易所最小下单门槛，目标尚未完成")
    rig.on().settle()
    rig.gateway.coins.update(spot=D("-90"), perp=D("90"))  # 5 U
    rig.step(MIN)
    assert rig.switch is None


# --- the switch on the page ---------------------------------------------------------------


@pytest.mark.parametrize("position, reason", [
    (None, "没有找到"), (carry(contracts=-5000), "没有找到"), (carry(held_base=D("3")), "没有找到"),
    (carry(complete=False), "早期账单缺失"), (carry(loss=None), "合约面值")])
def test_cannot_be_switched_on_without_reliable_figures(rig, position, reason):
    rig.ledger.open_positions = {"STRK": position} if position else {}
    with pytest.raises(ValueError, match=reason):
        rig.on()
    rig.ledger.open_positions = {"STRK": carry()}
    rig.ledger.synced_ts -= 6 * MIN
    with pytest.raises(ValueError, match="同步"):
        rig.on()
    assert rig.switch is None


def test_switching_on_again_only_counts_after_it_got_stuck(rig, monkeypatch):
    failed(rig, monkeypatch, open_order_count=1)
    rig.on().settle()
    closing = rig.switch
    assert rig.on().switch is closing and closing.status == "closing"
    rig.step(MIN)
    assert rig.switch.status == "stuck"
    assert rig.on().switch.status == "armed" and rig.switch.failures == 0


def test_the_table_shows_the_loss_and_what_is_going_on(rig):
    pair = SimpleNamespace(base_ccy="STRK", direction="negative")
    shown = rig.closer.state(pair)
    assert (shown.status, shown.lost_pct, shown.limit_pct) == ("off", "0.10", "0.35")
    rig.market.now = D("-1")
    rig.on().settle()
    shown = rig.closer.state(pair)
    assert (shown.status, shown.lost_pct) == ("closing", "0.40")
    assert shown.wait_until_ts_ms == rig.now + 4 * HOUR
    rig.ledger.open_positions["STRK"] = carry(complete=False)
    assert rig.closer.state(pair).lost_pct is None
    assert rig.closer.state(SimpleNamespace(base_ccy="STRK", direction="positive")) is None


def test_endpoint_needs_auth_and_a_live_account(tmp_path, monkeypatch):
    def app(simulated):
        env = Environment.DEMO if simulated else Environment.LIVE
        return create_app(
            venues=[VenueId.OKX], server_envs={VenueId.OKX: env}, dashboard_token="tok",
            credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=simulated),
            db_path=tmp_path / f"{env.value}.sqlite")

    asked = []

    async def switch(self, coin, enabled):
        asked.append((coin, enabled))
        if not enabled:
            raise ValueError("原因")

    monkeypatch.setattr(AutoCloser, "switch", switch)
    url, body = "/api/portfolio/auto-close", {"ccy": "ME", "enabled": True}
    with TestClient(app(False)) as client:
        assert client.put(url, json=body).status_code == 401
        client.headers["X-Dashboard-Token"] = "tok"
        assert client.put(url, json=body).json() == body
        refused = client.put(url, json={**body, "enabled": False})
        assert (refused.status_code, refused.json()["detail"]) == (409, "原因")
        assert client.put(url, json={**body, "ccy": "me/../x"}).status_code == 422
        assert asked == [("ME", True), ("ME", False)]
    with TestClient(app(True), headers={"X-Dashboard-Token": "tok"}) as client:
        assert client.put(url, json=body).status_code == 404


def test_the_loop_survives_errors_and_keeps_its_switches(rig, monkeypatch):
    rig.on()
    steps = []

    async def broken():
        steps.append(1)
        raise RuntimeError("boom")

    monkeypatch.setattr(rig.closer, "step", broken)

    async def run():
        job = asyncio.create_task(rig.closer.run(0.01))
        await asyncio.sleep(0.2)
        job.cancel()
        await asyncio.gather(job, return_exceptions=True)

    rig.client.portal.call(run)
    assert len(steps) > 2 and rig.switch.status == "armed"
