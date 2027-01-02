"""The automatic sniper borrows real money without a click: what starts, and what stops it."""

import asyncio
from contextlib import asynccontextmanager
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
import pytest_asyncio
from fastapi import HTTPException
from fastapi.testclient import TestClient
from test_market_snipe import FakeRisk
from test_market_snipe_limit_follow import Exchange

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.exceptions import GatewayError
from funding_arb.execution.market_snipe import (
    MarketSnipeCreate,
    MarketSnipeEngine,
    MarketSnipeStore,
)
from funding_arb.server.app import create_app
from funding_arb.server.auto_snipe import IDLE_MS, RETRY_MS, AutoSniper, Scan

HOUR = 3_600_000
DAY = 24 * HOUR


def row(coin, catch="A", rating=None, direction="negative", state="snipe", note="", room="8000",
        lent=None):
    return SimpleNamespace(base_ccy=coin, catch_rating=catch, rating=rating or catch,
                           direction=direction, rank_state=state, margin_note=note, room_usdt=room,
                           loan_room_usdt=lent)


def pair(coin, usdt, direction="negative"):
    return SimpleNamespace(base_ccy=coin, direction=direction,
                           spot_notional_usdt=str(-D(usdt)), perp_notional_usdt=str(usdt))


class Coins(Exchange):
    """No quota is released until a test says so. Spot costs 40 bps more than the perpetual."""

    async def list_usdt_margin_markets(self):
        return {f"{coin}-USDT" for coin in ("SOL", "ENJ", "CFX", "NOT")}


class Store:
    def __init__(self):
        self.saved = {}

    async def load_global_risk_config(self, *, config_key):
        return self.saved.get(config_key)

    async def save_global_risk_config(self, config, *, config_key):
        self.saved[config_key] = config


class Rig:
    def __init__(self, tmp_path):
        self.gw, self.risk, self.store = Coins(pool="0"), FakeRisk(), Store()
        self.risk.margin_floor = lambda: D(5)
        self.engine = MarketSnipeEngine(
            store=MarketSnipeStore(tmp_path / "market.sqlite"),
            gateway_provider=lambda: asyncio.sleep(0, result=self.gw),
            risk=self.risk, confirmation_timeout_ms=400)
        self.now = 1000 * DAY + 10 * 60_000
        self.mm, self.rows, self.closed, self.pairs = D("6.62"), [], {}, []
        self.scans = 0
        self.config = SimpleNamespace(
            pause_new_tasks=False, reduce_only_mode=False, max_active_open_tasks=20)
        self.closing, self.busy, self.emergency = set(), set(), False
        self.sniper = self.new()

    def new(self):
        return AutoSniper(
            engine=lambda: self.engine, scan=self.scan, live=lambda: self, store=self.store,
            reserve=self.reserve, risk_config=lambda: self.config,
            closing=self.closing.__contains__, blocked=lambda: self.emergency,
            clock=lambda: self.now)

    # What the live position table answers.
    def health(self):
        return None if self.mm == "unreadable" else SimpleNamespace(margin_ratio=self.mm)

    def fresh_view(self):
        return None if self.pairs is None else SimpleNamespace(pairs=self.pairs)

    async def scan(self):
        self.scans += 1
        if isinstance(self.rows, Exception):
            raise self.rows
        return Scan(self.rows, self.closed)

    @asynccontextmanager
    async def reserve(self, coin):
        if coin in self.busy:
            raise HTTPException(409, "正在清理零头")
        yield

    async def on(self, *rows):
        self.rows = list(rows)
        await self.sniper.switch(True)
        await self.sniper.scan()

    async def rescan(self, *rows, after=60_000):
        self.now += after
        self.rows = list(rows)
        await self.sniper.scan()

    def running(self):
        return {t.ccy: t.request.target_notional_usdt
                for t in self.engine.tasks.values() if t.keep_running}

    def task(self, coin):
        return [t for t in self.engine.tasks.values() if t.ccy == coin][-1]

    async def by_hand(self, coin, target=800):
        made = await self.engine.create(
            MarketSnipeCreate(ccy=coin, target_notional_usdt=target).request())
        await self.engine.control(made["task_id"], "start")
        return self.engine.tasks[made["task_id"]]

    async def why(self, coin):
        return next(c.note for c in (await self.sniper.view()).coins if c.ccy == coin)


@pytest_asyncio.fixture
async def rig(tmp_path):
    made = Rig(tmp_path)
    await made.engine.initialize()
    yield made
    await made.engine.shutdown()


async def until(check, timeout=4.0):
    async with asyncio.timeout(timeout):
        while not check():
            await asyncio.sleep(0.01)


pytestmark = pytest.mark.asyncio


# --- what starts ----------------------------------------------------------------------


async def test_every_coin_that_passes_starts_at_once_with_the_default_parameters(rig):
    await rig.on(row("SOL"), row("ENJ", "B"), row("CFX", None), row("NOT"),
                 row("BTC", "S", direction="positive"))
    assert rig.running() == {"SOL": 5000, "NOT": 5000}
    request = rig.task("SOL").request
    assert request.limit_follow and request.min_acceptable_basis_bps == 20
    assert request.min_net_apr_pct == 0 and request.refuse_low_grades
    await until(lambda: rig.task("SOL").status == "waiting_inventory")
    await rig.rescan(row("SOL"), row("NOT"), row("ENJ"))  # no second task for a coin
    assert rig.running().keys() == {"SOL", "NOT", "ENJ"} and len(rig.engine.tasks) == 3


async def test_nothing_happens_while_it_is_off(rig):
    rig.rows, rig.mm = [row("SOL")], D("4.9")
    hand = await rig.by_hand("NOT")
    await rig.sniper.scan()
    await rig.sniper.watch()
    assert rig.scans == 0 and rig.running() == {"NOT": 800} and hand.control == "run"


async def test_what_is_held_counts_towards_the_cap(rig):
    rig.pairs = [pair("SOL", "1234.5"), pair("ENJ", "4600"), pair("CFX", "30", "positive")]
    await rig.on(row("SOL"), row("ENJ"), row("CFX"), row("NOT"))
    assert rig.running() == {"SOL": 3765, "NOT": 5000}
    assert await rig.why("ENJ") == "已有 4,600 U，单币上限 5,000 U"
    assert await rig.why("CFX") == "已有正套持仓"


@pytest.mark.parametrize("held, room, state, why", [
    (0, "900", "snipe", "按借币上限、档位和 MM 500% 底线只放得下约 900 U，不到 1,000 U 不抢"),
    (4400, "500", "snipe", "按借币上限、档位和 MM 500% 底线只放得下约 500 U，不到 600 U 不抢"),
    (0, "1100", "snipe", None),  # the engine cuts the orders to what fits
    (4400, "700", "snipe", None),
    (0, "300", "open", None),  # here the room can be the quota that is free right now
])
async def test_a_coin_without_room_above_the_floor_is_left_out(rig, held, room, state, why):
    rig.pairs = [pair("ENJ", str(held))] if held else []
    await rig.on(row("ENJ", room=room, state=state))
    assert bool(rig.engine.tasks) is (why is None)
    if why:
        assert await rig.why("ENJ") == why


@pytest.mark.parametrize("held, lent, state, target", [
    (0, "20000", "snipe", 5000),
    (0, "1400.9", "snipe", 1386),  # 99% of it
    (0, "1400.9", "open", 1386),
    (1384, "1400", "snipe", 1386),
    (4000, "1400", "snipe", 1000),  # the cap of 5,000 U still counts
    (600, "510", "snipe", 504),
    (0, "900", "snipe", None),  # a position under 1,000 U is not worth having
    (0, "900", "open", None),
    (3000, "400", "snipe", None),
])
async def test_the_target_is_what_okx_lends_when_that_is_less_than_the_cap(
    rig, held, lent, state, target
):
    rig.pairs = [pair("ENJ", str(held))] if held else []
    await rig.on(row("ENJ", state=state, lent=lent, room=lent))
    assert rig.running() == ({"ENJ": target} if target else {})
    if target is None:
        assert await rig.why("ENJ") == f"OKX 按这个账户的借币上限只再借约 {lent} U，太少，不抢"


async def test_a_coin_that_passes_only_because_quota_is_there_is_named_but_not_started(rig):
    await rig.on(row("SOL", "B", rating="A"), row("ENJ", "B", rating="B"))
    assert not rig.running()
    assert [c.ccy for c in (await rig.sniper.view()).coins] == ["SOL"]
    assert await rig.why("SOL") == "额度要抢时只能算 B 级"


@pytest.mark.parametrize(("change", "why"), [
    (lambda r: r.closing.add("SOL"), "正在平仓"),
    (lambda r: r.closed.update(SOL=r.now - DAY + 1), "24 小时内平过仓"),
    (lambda r: setattr(r, "emergency", True), "不允许开新仓"),
    (lambda r: setattr(r.config, "pause_new_tasks", True), "不允许开新仓"),
    (lambda r: setattr(r.config, "reduce_only_mode", True), "不允许开新仓"),
    (lambda r: setattr(r, "pairs", None), "持仓数据没更新"),
    (lambda r: r.rows.__setitem__(0, row("SOL", state="blocked", note="保证金不足")), "保证金不足"),
    (lambda r: r.rows.__setitem__(0, row("SOL", state="unknown")), "还没核实"),
])
async def test_what_keeps_a_coin_that_passes_from_starting(rig, change, why):
    rig.rows = [row("SOL")]
    change(rig)
    await rig.sniper.switch(True)
    await rig.sniper.scan()
    assert not rig.engine.tasks and why in await rig.why("SOL")


async def test_a_close_more_than_a_day_ago_no_longer_counts(rig):
    rig.closed = {"SOL": rig.now - DAY}
    await rig.on(row("SOL"))
    assert rig.running() == {"SOL": 5000}


async def test_the_limit_of_running_tasks_creates_no_drafts(rig):
    rig.config.max_active_open_tasks = 1
    await rig.on(row("SOL"), row("ENJ"))
    assert rig.running() == {"SOL": 5000} and len(rig.engine.tasks) == 1
    assert "已经满了" in await rig.why("ENJ")


async def test_a_failed_start_leaves_no_draft_and_waits_before_the_next(rig):
    def refuse(task):
        raise ValueError("SOL 现在不行")

    rig.risk.check_start = refuse
    await rig.on(row("SOL"))
    assert rig.task("SOL").status == "stopped" and "现在不行" in await rig.why("SOL")
    await rig.rescan(row("SOL"))
    assert len(rig.engine.tasks) == 1 and "10 分钟后再试" in await rig.why("SOL")
    del rig.risk.check_start
    await rig.rescan(row("SOL"), after=RETRY_MS)
    assert rig.running() == {"SOL": 5000}


async def test_a_coin_reserved_by_another_action_is_not_touched(rig):
    rig.busy.add("SOL")
    await rig.on(row("SOL"))
    assert not rig.engine.tasks and "正在清理零头" in await rig.why("SOL")


async def test_no_scan_while_quota_is_usually_released(rig):
    await rig.on()
    for minute, scans in ((57.5, 2), (58, 2), (59.25, 2), (59.5, 3)):
        rig.now = 1001 * DAY + int(minute * 60_000)
        await rig.sniper.scan()
        assert rig.scans == scans, minute


# --- the margin ratio -------------------------------------------------------------------


async def test_at_the_line_every_task_stops_also_those_started_by_hand(rig):
    hand = await rig.by_hand("NOT")
    idle = await rig.engine.create(
        MarketSnipeCreate(ccy="CFX", target_notional_usdt=900).request())
    await rig.on(row("SOL"), row("ENJ"))
    await until(lambda: all(t.status == "waiting_inventory" for t in rig.engine.tasks.values()
                            if t.keep_running))
    rig.mm = D("5.06")
    await rig.sniper.watch()
    assert len(rig.running()) == 3
    rig.mm = D("5.05")  # no batch fits any more: the sniper itself refuses to go below 500%
    await rig.sniper.watch()
    assert not rig.running()
    await until(lambda: all(rig.task(c).status == "stopped" for c in ("SOL", "ENJ", "NOT")))
    assert hand.stop_reason == "账户 MM 到 500%，停止所有抢币任务"
    assert rig.engine.tasks[idle["task_id"]].status == "draft"  # it was not running
    view = await rig.sniper.view()
    assert not view.enabled and not view.stopping and "NOT、SOL、ENJ" in view.note
    rig.mm = D(9)  # it does not start again by itself
    await rig.sniper.watch()
    await rig.rescan(row("SOL"))
    assert not rig.running()


async def test_the_risk_policy_can_raise_the_line_but_not_lower_it(rig):
    rig.risk.margin_floor = lambda: D(3)
    await rig.on(row("SOL"))
    rig.mm = D("5.2")
    await rig.sniper.watch()
    assert rig.running()
    rig.risk.margin_floor = lambda: D(6)
    await rig.rescan(row("SOL"))
    await rig.sniper.watch()
    assert not rig.running()


@pytest.mark.parametrize(("mm", "why"), [(D("5.04"), "没有空间再抢"), ("unreadable", "读不到")])
async def test_it_cannot_be_switched_on_without_room(rig, mm, why):
    rig.mm = mm
    with pytest.raises(ValueError, match=why):
        await rig.sniper.switch(True)
    assert not (await rig.sniper.view()).enabled and not rig.store.saved


async def test_an_unreadable_ratio_stops_nothing_and_no_loan_at_all_is_room(rig):
    rig.mm = None  # the exchange gives no ratio to an account without loans
    await rig.on(row("SOL"))
    rig.mm = "unreadable"
    await rig.sniper.watch()
    assert rig.running() == {"SOL": 5000}


async def test_a_missing_hedge_is_bought_before_the_task_is_stopped(rig, monkeypatch):
    await rig.on(row("SOL"), row("ENJ"))
    monkeypatch.setattr(rig.engine, "only_hedges", lambda coin: coin == "SOL")
    rig.mm = D(4)
    await rig.sniper.watch()
    assert rig.running() == {"SOL": 5000}
    assert (await rig.sniper.view()).stopping == ["SOL"]
    later = rig.new()  # also after a restart
    later_by_hand = await rig.by_hand("NOT")
    monkeypatch.setattr(rig.engine, "only_hedges", lambda coin: False)
    await later.watch()
    assert rig.running() == {"NOT": 800} and later_by_hand.control == "run"
    assert not (await later.view()).stopping


async def test_what_was_caught_is_hedged_and_kept_when_it_stops(rig):
    rig.gw.pool = D(1000)
    rig.gw.hold_hedge.clear()
    await rig.on(row("SOL"))
    task = rig.task("SOL")
    await until(lambda: rig.gw.spot < 0)
    rig.mm = D(5)
    await rig.sniper.watch()
    rig.gw.hold_hedge.set()
    await asyncio.wait_for(task.runner, timeout=5)
    assert rig.gw.spot == -rig.gw.perp < 0 and task.status in {"stopped", "completed"}


async def test_a_stop_that_fails_is_tried_again(rig, monkeypatch):
    await rig.on(row("SOL"))
    real, tries = rig.engine.stop_entries, []

    async def flaky(**kwargs):
        tries.append(kwargs)
        if len(tries) == 1:
            raise OSError("disk")
        return await real(**kwargs)

    monkeypatch.setattr(rig.engine, "stop_entries", flaky)
    rig.mm = D(5)
    await rig.sniper.watch()
    assert rig.running()
    await rig.sniper.watch()
    assert not rig.running() and len(tries) == 2


# --- the owner goes first ---------------------------------------------------------------


async def test_switching_off_stops_its_own_tasks_only(rig):
    await rig.by_hand("NOT")
    await rig.on(row("SOL"), row("NOT"))
    assert await rig.why("NOT") == "已经有你自己开的抢币任务"
    await rig.sniper.switch(False)
    assert rig.running() == {"NOT": 800}
    view = await rig.sniper.view()
    assert not view.enabled and not view.coins and not view.note


async def test_a_task_stopped_by_hand_stays_stopped_until_the_switch_is_turned_on_again(rig):
    await rig.on(row("SOL"), row("ENJ"))
    await rig.engine.control(rig.task("SOL").task_id, "stop")
    await rig.engine.control(rig.task("ENJ").task_id, "pause")
    for _ in range(3):
        await rig.rescan(row("SOL"), row("ENJ"), after=HOUR)
    assert not rig.running() and len(rig.engine.tasks) == 2
    assert "手动停过" in await rig.why("SOL")
    await rig.sniper.switch(False)
    await until(lambda: rig.task("SOL").status == "stopped")
    await rig.on(row("SOL"))
    assert rig.running() == {"SOL": 5000}


async def test_a_coin_whose_own_task_the_owner_stopped_is_left_alone_too(rig):
    hand, done = await rig.by_hand("SOL"), await rig.by_hand("ENJ")
    await rig.on(row("SOL"), row("ENJ"))
    await rig.sniper.watch()
    await rig.engine.control(hand.task_id, "stop")
    await rig.engine.control(done.task_id, "pause")
    await rig.sniper.watch()
    await until(lambda: hand.status == "stopped")
    await rig.rescan(row("SOL"), row("ENJ"), after=HOUR)
    assert not rig.running() and "手动停过" in await rig.why("SOL")


async def test_a_finished_task_is_followed_only_once_the_position_is_shown(rig):
    rig.gw.pool = D(1000)
    await rig.on(row("SOL"))
    await asyncio.wait_for(rig.task("SOL").runner, timeout=5)
    assert rig.task("SOL").status == "completed"
    await rig.sniper.watch()
    rig.engine.tasks[rig.task("SOL").task_id].runner = None
    rig.sniper._seen["SOL"] = rig.now  # it ran until just now
    await rig.rescan(row("SOL"), after=30_000)
    assert len(rig.engine.tasks) == 1 and "等持仓更新" in await rig.why("SOL")
    rig.pairs = [pair("SOL", 5010)]
    await rig.rescan(row("SOL"), after=60_000)
    assert len(rig.engine.tasks) == 1 and "单币上限" in await rig.why("SOL")


async def test_a_task_whose_coin_has_not_passed_for_an_hour_makes_room(rig):
    await rig.on(row("SOL"))
    await rig.rescan(row("SOL", "B"), after=IDLE_MS - 60_000)
    await rig.rescan(row("SOL"), after=30_000)
    await rig.rescan(row("SOL", "B"), after=IDLE_MS - 60_000)
    assert rig.running()
    await rig.rescan(row("SOL", "B"), after=60_000)
    assert not rig.running() and "1 小时不到 A" in rig.task("SOL").stop_reason
    await until(lambda: rig.task("SOL").status == "stopped")
    await rig.rescan(row("SOL"), after=2 * 60_000)  # this was no decision of the owner
    assert rig.running() == {"SOL": 5000}


# --- restarts, errors, the page ---------------------------------------------------------


async def test_the_hour_without_a_pass_goes_on_after_a_restart(rig):
    await rig.on(row("SOL"), row("ENJ"))
    await rig.rescan(row("SOL", "C"), row("ENJ", "C"), after=30 * 60_000)
    rig.sniper = rig.new()
    await rig.rescan(row("SOL", "C"), row("ENJ"), after=20 * 60_000)  # ENJ passes again
    rig.sniper = rig.new()
    await rig.rescan(row("SOL", "C"), row("ENJ", "C"), after=9 * 60_000)
    assert set(rig.running()) == {"SOL", "ENJ"}  # 59 minutes
    await until(lambda: not rig.task("SOL").pending)  # an order under way is waited for
    await rig.rescan(row("SOL", "C"), row("ENJ", "C"))
    assert set(rig.running()) == {"ENJ"} and "1 小时不到 A" in rig.task("SOL").stop_reason
    # A task started later gets a whole hour again.
    await until(lambda: rig.task("SOL").status == "stopped")
    await rig.rescan(row("SOL"), row("ENJ"), after=2 * 60_000)
    rig.sniper = rig.new()
    await rig.rescan(row("SOL", "C"), row("ENJ", "C"), after=IDLE_MS - 60_000)
    assert set(rig.running()) == {"SOL", "ENJ"}


async def test_the_switch_and_its_tasks_survive_a_restart(rig):
    await rig.on(row("SOL"))
    await rig.engine.control(rig.task("SOL").task_id, "stop")
    await rig.rescan(row("SOL"), row("ENJ"))
    rig.sniper = rig.new()
    await rig.rescan(row("SOL"), row("ENJ"))
    view = await rig.sniper.view()
    assert view.enabled and rig.running() == {"ENJ": 5000} and len(rig.engine.tasks) == 2
    assert "手动停过" in await rig.why("SOL")


async def test_a_failed_scan_is_shown_and_the_loop_goes_on(rig, monkeypatch):
    monkeypatch.setattr("funding_arb.server.auto_snipe.SCAN_SEC", 0.01)
    monkeypatch.setattr("funding_arb.server.auto_snipe.WATCH_SEC", 0.01)
    rig.rows = GatewayError("down")
    loop = asyncio.create_task(rig.sniper.run())
    await rig.sniper.switch(True)
    await until(lambda: rig.scans > 2)
    assert "这次扫描没成功" in (await rig.sniper.view()).error
    rig.rows = [row("SOL")]
    await until(rig.running)
    assert not (await rig.sniper.view()).error
    rig.mm = D(5)
    await until(lambda: not rig.running())
    loop.cancel()


async def test_switched_off_during_a_scan_starts_nothing(rig):
    gate = asyncio.Event()
    await rig.sniper.switch(True)
    real = rig.sniper._scan

    async def slow():
        await gate.wait()
        return await real()

    rig.sniper._scan, rig.rows = slow, [row("SOL")]
    scan = asyncio.create_task(rig.sniper.scan())
    await asyncio.sleep(0)
    await rig.sniper.switch(False)
    gate.set()
    await scan
    assert not rig.engine.tasks


async def test_the_page_sees_progress_and_all_running_tasks(rig):
    await rig.by_hand("NOT")
    await rig.on(row("SOL"), row("ENJ", "B"))
    await until(lambda: rig.task("SOL").status == "waiting_inventory")
    view = await rig.sniper.view()
    assert (view.enabled, view.mm_pct, view.stop_mm_pct, view.coin_cap_usdt) == (
        True, "662", "500", "5000")
    assert view.scanned == 2 and view.scanned_ts_ms == rig.now
    assert view.running == ["NOT", "SOL"]
    coin = view.coins[0]
    assert (coin.ccy, coin.task_status, coin.caught_usdt, coin.target_usdt) == (
        "SOL", "waiting_inventory", "0", "5000")


async def test_endpoint_needs_auth_and_a_live_account(tmp_path, monkeypatch):
    def app(simulated):
        env = Environment.DEMO if simulated else Environment.LIVE
        return create_app(
            venues=[VenueId.OKX], server_envs={VenueId.OKX: env}, dashboard_token="tok",
            credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=simulated),
            db_path=tmp_path / f"{env.value}.sqlite")

    def check():
        url = "/api/v2/market-snipe/auto"
        with TestClient(app(False)) as client:
            assert client.get(url).status_code == 401
            assert client.put(url, json={"enabled": True}).status_code == 401
            client.headers["X-Dashboard-Token"] = "tok"
            shown = client.get(url).json()
            assert shown["enabled"] is False and shown["coins"] == []
            refused = client.put(url, json={"enabled": True})
            assert (refused.status_code, "MM" in refused.json()["detail"]) == (409, True)
            assert client.put(url, json={"enabled": "x"}).status_code == 422
            assert client.put(url, json={"enabled": False}).json()["enabled"] is False
        with TestClient(app(True), headers={"X-Dashboard-Token": "tok"}) as client:
            assert client.get(url).status_code == 404

    await asyncio.to_thread(check)


async def test_the_app_scans_reverse_coins_and_knows_recent_closes(tmp_path, monkeypatch):
    made = []
    monkeypatch.setattr("funding_arb.server.app.AutoSniper",
                        lambda **options: made.append(options) or SimpleNamespace())
    app = create_app(
        venues=[VenueId.OKX], server_envs={VenueId.OKX: Environment.LIVE}, dashboard_token="tok",
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        db_path=tmp_path / "live.sqlite")
    runtime, asked = app.state.runtimes[VenueId.OKX], []

    def closing(coin, ts, maker="0", taker="0", action="close"):
        return SimpleNamespace(
            action=action, symbol_base=coin, updated_ts_ms=ts, gross_maker_filled_base=maker,
            gross_taker_filled_base=taker)

    async def tasks():
        return [closing("SOL", 5, "1.5"), closing("SOL", 9, taker="2"), closing("SOL", 99),
                closing("ENJ", 7, "3", "3", action="open")]

    async def scan(**options):
        asked.append(options)
        return ["rows"]

    monkeypatch.setattr(runtime.supervisor, "list_tasks", tasks)
    monkeypatch.setattr(runtime.portfolio, "scan_opportunities", scan)
    found = await made[0]["scan"]()
    assert found == Scan(["rows"], {"SOL": 9})
    assert asked[0]["direction"] == "negative" and asked[0]["borrow_filter"] == "supported"
    assert asked[0]["min_volume"] == 3_000_000  # less is graded B at best
    assert not asked[0].get("pin_grades")  # tasks start in the order of the daily return
    assert made[0]["engine"]() is runtime.market_snipe and made[0]["live"]() is runtime.live
    monkeypatch.setattr(
        runtime.supervisor, "running_close", lambda *pair: pair[0] == "SOL-USDT" or None)
    assert made[0]["closing"]("SOL") and not made[0]["closing"]("ENJ")
    watched = SimpleNamespace(find_active_watch=lambda spot, *_: spot == "ENJ-USDT" or None)
    monkeypatch.setattr(runtime, "premium_watcher", watched)
    assert made[0]["closing"]("ENJ")
