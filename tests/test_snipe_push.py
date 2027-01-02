"""Each release the sniper catches reaches the phone once, as one message."""

from decimal import Decimal as D
from types import SimpleNamespace as NS

import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    Environment, InstrumentType, LegRole, LegType, OrderSide, OrderStatus, OrderType, VenueId,
)
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import FillEvent, OrderRequest, OrderState
from funding_arb.execution.market_snipe import MarketOrder, MarketSnipeRequest, MarketTask
from funding_arb.monitor.notifier import BaseNotifier
from funding_arb.monitor.push_center import PushCenter
from funding_arb.server import app as server
from funding_arb.server.snipe_push import Totals, build_snipe_message, run_snipe_push

NOON = 1_798_084_800_000  # 2026-12-24 12:00 Beijing
SEC = 1000


def new_task(coin="MOVE", target="6000"):
    task = MarketTask(MarketSnipeRequest(ccy=coin, target_notional_usdt=D(target)))
    task.control, task.status = "run", "waiting_inventory"
    return task


def trade(task, leg, usdt, price, ts):
    """One filled order, booked through the same accounting the engine uses."""
    spot = leg == LegType.SPOT
    number = len(task.orders)
    symbol = f"{task.ccy}-USDT" if spot else f"{task.ccy}-USDT-SWAP"
    kind = InstrumentType.MARGIN if spot else InstrumentType.PERP
    side = OrderSide.SELL if spot else OrderSide.BUY
    qty, cid = D(usdt) / D(price), f"c{number}"
    order = MarketOrder(task.task_id, OrderRequest(
        client_order_id=cid, venue=VenueId.OKX, symbol=symbol, inst_type=kind, side=side,
        order_type=OrderType.MARKET, qty_base=qty), D(usdt))
    task.track_order(order)
    fill = FillEvent(
        fill_id=f"f{number}", client_order_id=cid, exchange_order_id=cid, venue=VenueId.OKX,
        symbol=symbol, inst_type=kind, leg_type=leg,
        leg_role=LegRole.MAKER if spot else LegRole.TAKER, side=side, fill_price=D(price),
        fill_qty_base=qty, fee=D("0"), fee_ccy="USDT", is_maker=False, ts_ms=ts)
    order.real_fills[fill.dedup_key] = fill
    task.acc.record_fill(fill)
    order.state = OrderState(
        client_order_id=cid, exchange_order_id=cid, venue=VenueId.OKX, symbol=symbol,
        inst_type=kind, side=side, order_type=OrderType.MARKET, price=None, qty_base=qty,
        filled_qty_base=qty, avg_fill_price=D(price), status=OrderStatus.FILLED)


def catch(task, usdt, ts, *, spot="0.01", perp="0.00995"):
    trade(task, LegType.SPOT, usdt, spot, ts)
    qty = D(usdt) / D(spot)
    trade(task, LegType.PERP, qty * D(perp), perp, ts)


class Phone(BaseNotifier):
    def __init__(self):
        self.messages, self.ok = [], True

    async def send_alert(self, title, message, severity=None, *, silent=False):
        if self.ok:
            self.messages.append((title, message, silent))
        return self.ok


class Stop(Exception):
    pass


class World:
    """Runs the pusher on a fake clock; `plan` maps a second to what happens then."""

    def __init__(self, *tasks, start=NOON, saved=None):
        self.tasks, self.now, self.saved = list(tasks), start, saved
        self.phone = Phone()

    @property
    def titles(self):
        return [m[0] for m in self.phone.messages]

    async def run(self, seconds, plan=None):
        begin, plan = self.now, dict(plan or {})

        async def sleep(sec):
            self.now += int(sec * SEC)
            for at in sorted(k for k in plan if begin + k * SEC <= self.now):
                plan.pop(at)()
            if self.now >= begin + seconds * SEC:
                raise Stop

        async def load():
            return self.saved

        async def save(reported):
            self.saved = reported

        with pytest.raises(Stop):
            await run_snipe_push(
                push=PushCenter(self.phone), tasks=lambda: self.tasks, load_reported=load,
                save_reported=save, clock=lambda: self.now, sleep=sleep)


@pytest.mark.asyncio
async def test_a_burst_of_orders_is_one_message_after_it_settles():
    task = new_task()
    world = World(task, saved={})
    burst = {1: lambda: catch(task, 500, NOON), 6: lambda: catch(task, 1000, NOON),
             20: lambda: catch(task, 500, NOON)}
    await world.run(45, burst)
    assert world.titles == []  # a further order may still come
    await world.run(300)
    assert world.titles == ["🎯 抢到 MOVE 2,000.00U"]
    assert "成交 3 笔订单" in world.phone.messages[0][1]


@pytest.mark.asyncio
async def test_the_next_release_reports_only_what_is_new():
    task = new_task()
    world = World(task, saved={})
    await world.run(600, {1: lambda: catch(task, 500, NOON), 300: lambda: catch(task, 1000, NOON)})
    assert world.titles == ["🎯 抢到 MOVE 500.00U", "🎯 抢到 MOVE 1,000.00U"]
    assert "任务累计 1,500 / 6,000U" in world.phone.messages[1][1]


@pytest.mark.asyncio
async def test_restart_neither_repeats_nor_loses_a_catch():
    task = new_task()
    world = World(task, saved={})
    await world.run(120, {1: lambda: catch(task, 500, NOON)})
    await world.run(300)
    assert len(world.titles) == 1
    catch(task, 1000, NOON)  # the service went down before this one was sent
    await world.run(120)
    assert world.titles[1:] == ["🎯 抢到 MOVE 1,000.00U"]


@pytest.mark.asyncio
async def test_first_run_does_not_replay_old_catches_but_reports_new_tasks():
    old, fresh = new_task("BARD"), new_task("ME")
    catch(old, 3000, NOON)
    world = World(old)

    def begin():
        world.tasks.append(fresh)
        catch(fresh, 500, NOON)

    await world.run(300, {100: begin})
    assert world.titles == ["🎯 抢到 ME 500.00U"]
    assert set(world.saved) == {old.task_id, fresh.task_id}


@pytest.mark.asyncio
async def test_failed_delivery_is_retried_and_not_marked_as_sent():
    task = new_task()
    world = World(task, saved={})
    world.phone.ok = False
    await world.run(300, {1: lambda: catch(task, 500, NOON)})
    assert world.saved == {}
    world.phone.ok = True
    await world.run(120)
    assert world.titles == ["🎯 抢到 MOVE 500.00U"]


@pytest.mark.asyncio
async def test_a_task_that_cannot_be_read_does_not_hide_the_others():
    broken = NS(task_id="x", ccy="X")
    task = new_task()
    world = World(broken, task, saved={})
    await world.run(300, {1: lambda: catch(task, 500, NOON)})
    assert world.titles == ["🎯 抢到 MOVE 500.00U"]


@pytest.mark.asyncio
@pytest.mark.parametrize(("hour", "silent"), [(-5, True), (0, False)])
async def test_nights_are_silent(hour, silent):
    task = new_task()
    world = World(task, start=NOON + hour * 3600 * SEC, saved={})
    await world.run(120, {1: lambda: catch(task, 500, NOON)})
    assert [m[2] for m in world.phone.messages] == [silent]


@pytest.mark.asyncio
async def test_misses_and_waiting_never_ring():
    task = new_task()
    task.attempts, task.error = 54_847, "OKX API error [51008]"
    world = World(task, saved={})
    await world.run(600)
    assert world.titles == []


def test_message_text():
    task = new_task()
    catch(task, 500, NOON - 60 * SEC, spot="0.0043226", perp="0.0043067")
    catch(task, 1500, NOON, spot="0.0043226", perp="0.0043067")
    task.rates = {"net_apr_pct": "36.5"}
    title, text = build_snipe_message(task, Totals.of(task))
    assert title == "🎯 抢到 MOVE 2,000.00U"
    assert text == (
        "12:00:00 成交 2 笔订单\n"
        "永续已全部对冲 ✅\n"
        "现货均价 0.0043226，永续均价 0.0043067\n"
        "开仓差价 +7.36U（永续比现货低 0.37%，未扣手续费）\n"
        "按当前费率，这笔每天净 +2.00U（年化 +36.5%）\n"
        "任务累计 2,000 / 6,000U，继续抢"
    )


@pytest.mark.asyncio
async def test_slow_limit_sales_ring_twice_and_not_at_every_fill():
    task = new_task()

    class Selling:
        """The parts of a resting order the message reads."""

        unfilled, limit_price = D("400000.0"), D("0.01")

    resting = [Selling()]
    task.__class__ = type("Task", (type(task),), {"resting": property(lambda _t: list(resting))})
    world = World(task)

    def first():
        catch(task, 500, world.now)

    def trickle():
        catch(task, 100, world.now)

    plan = {10: first, **{at: trickle for at in range(60, 600, 60)}, 700: resting.clear}
    await world.run(900, plan)
    assert world.titles == ["🎯 抢到 MOVE 500.00U", "🎯 抢到 MOVE 900.00U"]
    texts = [m[1] for m in world.phone.messages]
    assert "另有 400,000 MOVE 的额度已锁定（约 4,000U）" in texts[0] and "已锁定" not in texts[1]


def test_refused_orders_are_never_walked():
    class Orders(dict):
        def values(self):
            raise AssertionError("walked the whole order history")

    task = new_task()
    catch(task, 500, NOON)
    task.orders = Orders(task.orders)
    assert "12:00:00 成交 1 笔订单" in build_snipe_message(task, Totals.of(task))[1]


def test_message_says_when_hedge_is_missing_or_carry_is_negative():
    task = new_task()
    trade(task, LegType.SPOT, 500, "0.01", NOON)
    task.control, task.status = "pause", "paused"
    task.rates = {"net_apr_pct": "-73"}
    _, text = build_snipe_message(task, Totals.of(task))
    assert "⚠️ 还有 500.00U 没对冲" in text and "永续均价" not in text
    assert "⚠️ 按当前费率，这笔每天净 -1.00U" in text
    assert text.endswith("⚠️ 已暂停，原因见面板")


def test_message_after_a_restart_has_no_rates_yet():
    task = new_task(target="500")
    catch(task, 500, NOON, perp="0.0101")
    task.status, task.control = "completed", "stop"
    _, text = build_snipe_message(task, Totals.of(task))
    assert "按当前费率" not in text
    assert "开仓差价 -5.00U（永续比现货高 1.00%" in text and text.endswith("已抢满")
    task.loan_note = "OKX 最多借给这个账户 25,920 MOVE"
    assert build_snipe_message(task, Totals.of(task))[1].endswith("已到 OKX 的借币上限")


@pytest.mark.parametrize("live", [True, False])
def test_only_the_live_server_starts_it_and_remembers_what_was_sent(tmp_path, monkeypatch, live):
    started = []

    async def fake_push(**wiring):
        assert await wiring["load_reported"]() is None
        await wiring["save_reported"]({"ms1": ["1", "2", "3", "4", "5"]})
        started.append((list(wiring["tasks"]()), await wiring["load_reported"]()))

    def offline(*_args, **_kwargs):
        raise GatewayError("offline")

    monkeypatch.setattr(server, "run_snipe_push", fake_push)
    app = server.create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.LIVE if live else Environment.DEMO},
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=not live),
        gateway_factory=offline, portfolio_gateway_factory=offline,
        db_path=tmp_path / "state.sqlite", dashboard_token="tok", notifier=Phone())
    with TestClient(app) as client:
        client.get("/")
    assert started == ([([], {"ms1": ["1", "2", "3", "4", "5"]})] if live else [])


def stop_for_good(task, reason="账户可借币额度已用满"):
    task.control, task.status, task.error = "pause", "paused", "对账未通过"
    task.halted, task.keep_running, task.stop_reason = True, False, reason


@pytest.mark.asyncio
async def test_a_task_that_needs_the_owner_is_reported_once_with_its_reason():
    task = new_task("BARD", "5000")
    world = World(task, saved={})
    await world.run(3600, {60: lambda: stop_for_good(task)})
    assert world.titles == ["⚠️ BARD 抢币已停下，不会自动继续"]
    assert "原因：账户可借币额度已用满" in world.phone.messages[0][1]
    assert "已抢 0 / 5,000U" in world.phone.messages[0][1]


@pytest.mark.asyncio
async def test_a_short_interruption_stays_silent_and_a_long_one_is_reported_with_its_end():
    task = new_task("BARD", "5000")
    task.keep_running = True
    world = World(task, saved={})

    def fail():
        task.trouble_ts_ms, task.control = world.now, "pause"
        task.status, task.error = "reconciling", "正在核实"

    def recover():
        task.control, task.status, task.trouble_ts_ms = "run", "running", None

    await world.run(900, {10: fail, 200: recover})
    assert world.titles == []
    await world.run(900, {10: fail, 290: lambda: None})
    assert world.titles == ["⚠️ BARD 抢币中断超过 5 分钟"]
    # Another start is no success yet. Only a task that keeps running has recovered.
    task.trouble_ts_ms = world.now - 400 * SEC
    world.phone.messages.clear()
    await world.run(900, {
        10: lambda: setattr(task, "control", "run"), 60: fail, 70: recover})
    assert world.titles == ["⚠️ BARD 抢币中断超过 5 分钟", "✅ BARD 抢币已恢复"]


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["paused", "stopped", "completed"])
async def test_no_recovery_message_after_the_owner_ended_it(end):
    task = new_task("BARD", "5000")
    task.control, task.status, task.keep_running = "pause", "reconciling", True
    task.trouble_ts_ms = NOON - 400 * SEC
    world = World(task, saved={})

    def finish():
        task.status, task.keep_running, task.trouble_ts_ms = end, False, None

    await world.run(600, {30: finish})
    assert world.titles == ["⚠️ BARD 抢币中断超过 5 分钟"]


@pytest.mark.asyncio
async def test_a_standstill_message_that_did_not_arrive_is_sent_again():
    task = new_task("BARD", "5000")
    stop_for_good(task)
    world = World(task, saved={})
    world.phone.ok = False
    await world.run(200, {100: lambda: setattr(world.phone, "ok", True)})
    assert world.titles == ["⚠️ BARD 抢币已停下，不会自动继续"]
