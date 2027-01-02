"""The phone only rings for unresolved account problems and one daily brief."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.monitor.alerts_v2 import ArbitrageAlertDispatcher
from funding_arb.monitor.notifier import AlertSeverity
from funding_arb.monitor.push_center import PushCenter
from funding_arb.risk.v2 import RiskPolicy
from funding_arb.server.daily_brief import build_daily_brief, run_daily_brief
from funding_arb.server.drift_flattener import DriftFlattener, choose_mode
from funding_arb.server.risk_monitor import AccountRiskMonitor

HOUR = 3_600_000


class Phone:
    def __init__(self):
        self.messages, self.ok = [], True

    async def send_alert(self, title, message, severity=AlertSeverity.INFO):
        if self.ok:
            self.messages.append((title, message))
        return self.ok


class Clock:
    def __init__(self, now=1_000.0):
        self.now = now

    def __call__(self):
        return self.now


@pytest.fixture
def phone():
    return Phone()


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture
def push(phone, clock):
    return PushCenter(phone, clock=clock)


# --- what never rings -----------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("severity", list(AlertSeverity))
async def test_task_chatter_is_never_pushed(push, phone, severity):
    await push.send_alert("Arbitrage Task Started", "running", severity)
    dispatcher = ArbitrageAlertDispatcher(push)
    for event in (
        "market_snipe_start:1", "market_snipe_stop:2", "market_snipe_progress",
        "milestone_25", "first_success", "forced_repay_or_adl", "exit_signal", "closed_and_repaid",
    ):
        # "handled" must be reported as success, or persistent senders retry for ever
        assert await dispatcher.notify_event(event, event, "detail", severity=severity)
    assert phone.messages == []


@pytest.mark.asyncio
async def test_account_wide_repay_risk_does_ring_once(push, phone, clock):
    dispatcher = ArbitrageAlertDispatcher(push, default_cooldown_sec=0)
    for _ in range(30):
        await dispatcher.notify_event("forced_repay_risk", "强制还币风险", "x")
        clock.now += 10
    assert len(phone.messages) == 1


# --- incidents ------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_incident_waits_then_rings_once_then_says_recovered(push, phone, clock):
    for _ in range(12):
        await push.incident("k", "BARD 有 80U 没对冲", "body", hold_sec=180)
        clock.now += 15
    assert phone.messages == []
    for _ in range(40):
        await push.incident("k", "BARD 有 80U 没对冲", "body", hold_sec=180)
        clock.now += 15
    assert [t for t, _ in phone.messages] == ["🔴 BARD 有 80U 没对冲"]
    await push.resolve("k")
    await push.resolve("k")
    assert phone.messages[1:] == [("✅ 已恢复：BARD 有 80U 没对冲", "不用再处理。")]


@pytest.mark.asyncio
async def test_problem_that_heals_by_itself_is_silent(push, phone, clock):
    await push.incident("k", "t", "m", hold_sec=180)
    clock.now += 100
    await push.resolve("k")
    # two blips far apart are not one long problem
    await push.incident("j", "t", "m", hold_sec=180)
    clock.now += 1000
    await push.incident("j", "t", "m", hold_sec=180)
    assert phone.messages == []


@pytest.mark.asyncio
async def test_failed_delivery_is_retried_not_counted(push, phone, clock):
    phone.ok = False
    assert not await push.incident("k", "t", "m")
    phone.ok = True
    clock.now += 15
    assert await push.incident("k", "t", "m")
    clock.now += 6 * 3600 + 1
    assert await push.incident("k", "t", "m")  # still unresolved six hours later


# --- margin line ----------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("live", [False, True])
async def test_margin_rings_below_reduce_line_and_again_in_emergency(push, phone, live, tmp_path):
    monitor = AccountRiskMonitor(SimpleNamespace(portfolio=SimpleNamespace(push=push)))
    monitor.live = live
    policy = RiskPolicy(reduce=D(3), emergency=D(2), recovery=D(5))
    await monitor.push_margin(D("4.1"), policy, False)
    assert phone.messages == []
    await monitor.push_margin(D("2.85"), policy, True)
    await monitor.push_margin(D("2.80"), policy, True)
    assert [t for t, _ in phone.messages] == ["🔴 保证金率只剩 285%"]
    assert ("自动减仓没有开启" in phone.messages[0][1]) is not live
    await monitor.push_margin(D("1.9"), policy, True)
    assert phone.messages[1][0] == "🔴 保证金率只剩 190%"
    await monitor.push_margin(None, policy, True)
    assert len(phone.messages) == 2  # unreadable is not recovered
    await monitor.push_margin(D("5.2"), policy, False)
    assert [t for t, _ in phone.messages[2:]] == ["✅ 已恢复：保证金率只剩 190%"]


# --- interest drift -------------------------------------------------------------------


def bard(gap_usdt, *, perp="97851", px="0.0786", net_apr="-9.5", apr="209", opened=0, **over):
    """The real 2026-12-23 position: 7.7k notional, 209% borrow APR, about 44 U interest a day."""
    debt = D(perp) + D(str(gap_usdt)) / D(px)
    fields = dict(
        base_ccy="BARD", direction="negative", spot_symbol="BARD-USDT",
        perp_symbol="BARD-USDT-SWAP", spot_base=str(-debt), perp_base=perp, mark_price=px,
        net_apr_pct=net_apr, borrow_apr_pct=apr, spot_liability_usdt=str(debt * D(px)),
        position_created_ts_ms=opened,
    )
    return SimpleNamespace(**{**fields, **over})


def flattener(clock, *, live=True, healthy=True, guard=None, result=None, error=None):
    done = result or SimpleNamespace(
        warning=None, symbol="BARD", filled_qty_base="1", post_net_delta_usdt="0")
    execute = AsyncMock(return_value=done, side_effect=error)
    unit = DriftFlattener(
        execute=execute, guard=guard or AsyncMock(), account_healthy=lambda mm: healthy,
        live=live, clock=clock)
    return unit, execute


@pytest.mark.parametrize("apr,healthy,mode", [
    (D(30), True, "add"), (D(30), False, "reduce"), (D(-9), True, "reduce"),
    (D(0), True, "reduce"), (None, True, "reduce"),
])
def test_mode_grows_only_a_profitable_pair_on_a_healthy_account(apr, healthy, mode):
    assert choose_mode(apr, healthy) == mode


@pytest.mark.asyncio
async def test_interest_is_flattened_long_before_the_50u_alarm():
    clock = Clock(48 * HOUR)
    unit, execute = flattener(clock)
    gap, runs = D(0), 0
    for _ in range(24 * 60):  # one day, one snapshot a minute, interest booked hourly
        clock.now += 60_000
        if clock.now % HOUR == 0:
            gap += D(44) / 24
        assert await unit.handle(bard(gap, opened=1), D(6)) in {"", "正在确认仓位稳定"}
        assert gap < 50
        if execute.await_count:
            execute.reset_mock()
            gap, runs = D("0.5"), runs + 1
    assert runs == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("net_apr,mode", [("35", "add"), ("-9.5", "reduce")])
async def test_direction_follows_the_carry(net_apr, mode):
    clock = Clock(48 * HOUR)
    unit, execute = flattener(clock)
    pair = bard(30, net_apr=net_apr, opened=1)
    await unit.handle(pair, D(6))
    execute.assert_not_awaited()  # one snapshot is never enough
    clock.now += 15_000
    assert await unit.handle(pair, D(6)) == ""
    assert execute.await_args.args[1:] == (mode, D(200))
    for _ in range(4):
        clock.now += 15_000
        note = await unit.handle(pair, D(6))
    assert note == "刚处理过，等待复核"
    assert execute.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("pairs", [
    pytest.param([bard(-60, opened=1)] * 3, id="perp-larger-than-debt"),
    pytest.param([bard(260, opened=1)] * 3, id="over-the-cap"),
    pytest.param([bard(120, opened=47 * HOUR)] * 3, id="more-than-interest-could-be"),
    pytest.param([bard(120, apr="0", opened=1)] * 3, id="rate-unknown"),
    pytest.param([bard(120, opened=None)] * 3, id="age-unknown"),
    pytest.param([bard(2, opened=1), bard(90, opened=1), bard(90, opened=1), bard(90, opened=1)],
                 id="debt-jumped"),
    pytest.param([bard(2, opened=1)] + [bard(80, perp="96860", opened=1)] * 4, id="adl"),
    pytest.param([bard(0, spot_base="-54686", perp_base="0", px="0.006")] * 3, id="single-leg"),
    pytest.param([bard(30, direction="positive")] * 3, id="forward-pair"),
    pytest.param([bard(30, mark_price="0")] * 3, id="no-price"),
])
async def test_anything_that_is_not_interest_is_left_for_the_owner(pairs):
    clock = Clock(48 * HOUR)
    unit, execute = flattener(clock)
    for pair in pairs:
        note = await unit.handle(pair, D(6))
        clock.now += 15_000
    execute.assert_not_awaited()
    assert note


@pytest.mark.asyncio
async def test_a_catch_seen_before_its_hedge_only_puts_the_levelling_off():
    """Borrow tasks go on meanwhile. One look may show a sale, and only the next one its hedge."""
    clock = Clock(48 * HOUR)
    unit, execute = flattener(clock)
    hedged = bard(26, perp="104213", opened=1)
    for pair, note in (
        (bard(26, opened=1), "确认仓位稳定"), (bard(526, opened=1), "负债一次增加 500U"),
        (hedged, "确认仓位稳定"), (bard(326, perp="104213", opened=1), "负债一次增加 300U"),
        (bard(326, perp="104213", opened=1), "负债一次增加 300U"),  # Its hedge takes a while.
        (bard(27, perp="108030", opened=1), "确认仓位稳定"),
    ):
        assert note in await unit.handle(pair, D(6))
        clock.now += 15_000
        execute.assert_not_awaited()
    assert await unit.handle(bard(27, perp="108030", opened=1), D(6)) == ""
    assert execute.await_count == 1


@pytest.mark.asyncio
async def test_busy_coin_dry_run_and_failures_never_spam_orders():
    clock = Clock(48 * HOUR)

    async def run(unit, minutes):
        for _ in range(minutes * 4):
            clock.now += 15_000
            note = await unit.handle(bard(30, opened=1), D(6))
        return note

    unit, execute = flattener(clock, guard=AsyncMock(side_effect=ValueError("正在抢币")))
    assert "正在抢币" in await run(unit, 5)
    execute.assert_not_awaited()
    unit, execute = flattener(clock, live=False)
    assert await run(unit, 5) == "自动拉平未开启"
    execute.assert_not_awaited()
    unit, execute = flattener(clock, error=RuntimeError("51008"))
    await run(unit, 9)
    assert execute.await_count == 1
    await run(unit, 23 * 60)
    assert execute.await_count == 12  # a loop that does not converge stops itself


# --- daily brief ----------------------------------------------------------------------


def report(**over):
    base = dict(
        report_date="2026-12-22", net_profit_usd="43.3760", safety_level="safe",
        safety_label="安全", margin_ratio="6.30", account_equity_usd="20089.51",
        risk_reasons=["正常"], positions=[
            dict(base_ccy="NOT", net_apr_pct="94.49", arb_notional_usdt="7657.51"),
            dict(base_ccy="BARD", net_apr_pct="-9.54", arb_notional_usdt="7696.38"),
            dict(base_ccy="TRUMP", net_apr_pct="-26.97", arb_notional_usdt="8450.67"),
            dict(base_ccy="TINY", net_apr_pct="-5", arb_notional_usdt="100"),
            dict(base_ccy="UNKNOWN", net_apr_pct=None, arb_notional_usdt="100"),
        ])
    return {**base, **over}


def test_brief_is_short_and_ends_with_the_decision():
    title, text = build_daily_brief(report())
    assert title == "📊 12-22 净赚 43.4U"
    assert text == (
        "安全｜保证金率 630%｜权益 20,090U\n\n要不要平掉（按当前费率在亏）：\n"
        "• TRUMP 每天约 -6.2U\n• BARD 每天约 -2.0U")
    title, text = build_daily_brief(report(net_profit_usd="-3", positions=[]))
    assert title.endswith("净亏 3.0U") and text.endswith("今天不用操作。")
    title, text = build_daily_brief(report(
        net_profit_usd=None, margin_ratio=None, safety_level="danger", safety_label="危险"))
    assert "未取全" in title and "⚠️" in text


@pytest.mark.asyncio
async def test_brief_is_sent_once_a_day_across_restarts(push, phone):
    beijing = timezone(timedelta(hours=8))
    state = {"now": datetime(2026, 12, 23, 6, 0, tzinfo=beijing), "saved": None}

    class Stop(Exception):
        pass

    async def run(until, collect=None):
        async def sleep(sec):
            state["now"] += timedelta(seconds=sec)
            if state["now"] >= until:
                raise Stop

        async def save(day):
            state["saved"] = day

        with pytest.raises(Stop):
            await run_daily_brief(
                push=push, collect=collect or AsyncMock(return_value=report()),
                load_last=AsyncMock(side_effect=lambda: state["saved"]), save_last=save, hour=9,
                clock=lambda: state["now"], sleep=sleep)

    await run(datetime(2026, 12, 23, 9, 0, tzinfo=beijing))
    assert phone.messages == []
    await run(datetime(2026, 12, 23, 10, 0, tzinfo=beijing))
    await run(datetime(2026, 12, 23, 23, 0, tzinfo=beijing))  # restarted
    assert len(phone.messages) == 1
    # Bills missing in the morning: wait for them, but still report before noon.
    await run(datetime(2026, 12, 24, 11, 0, tzinfo=beijing),
              AsyncMock(return_value=report(net_profit_usd=None)))
    assert len(phone.messages) == 1
    await run(datetime(2026, 12, 24, 13, 0, tzinfo=beijing),
              AsyncMock(return_value=report(net_profit_usd=None)))
    assert len(phone.messages) == 2 and "未取全" in phone.messages[1][0]
