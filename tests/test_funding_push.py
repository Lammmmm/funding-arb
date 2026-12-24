"""Each funding settlement reaches the phone once, with what the exchange actually booked."""

from decimal import Decimal as D
from types import SimpleNamespace as NS

import httpx
import pytest

from funding_arb.monitor.notifier import BaseNotifier, CompositeNotifier, TelegramNotifier
from funding_arb.monitor.push_center import PushCenter
from funding_arb.server.closed_positions import ClosedPositionService, _parse
from funding_arb.server.funding_push import (
    HOUR_MS, build_funding_message, run_funding_push, summarize_settlement, window_start,
)
from funding_arb.storage.bill_archive import BillArchive

DAY0 = 1_798_041_600_000  # 2026-12-24 00:00 Beijing
SEC = 1000


def at(hour):
    return DAY0 + hour * HOUR_MS


def funding(coin, hour, amount, *, px="2", sz="1000", late=2):
    return {"billId": f"f{coin}{hour}", "ts": str(at(hour) + late * SEC), "type": "8",
            "subType": "174", "instType": "SWAP", "instId": f"{coin}-USDT-SWAP", "ccy": "USDT",
            "balChg": amount, "bal": "0", "px": px, "sz": sz}


def interest(coin, hour, qty):
    return {"billId": f"i{coin}{hour}", "ts": str(at(hour) + 55 * SEC), "type": "7",
            "subType": "9", "instType": "MARGIN", "instId": "", "ccy": coin,
            "balChg": f"-{qty}", "bal": "0", "px": "", "sz": f"-{qty}"}


def parsed(*rows):
    out = {}
    for row in sorted(rows, key=lambda r: int(r["ts"])):
        out.setdefault((row["instId"] or row["ccy"]).split("-")[0], []).append(row)
    return {coin: _parse(found) for coin, found in out.items()}


VALUES = {"BARD-USDT-SWAP": D("1"), "GRAM-USDT-SWAP": D("1")}


def bard_day():
    return [
        funding("BARD", 8, "3"), *(interest("BARD", h, "0.5") for h in range(5, 21)),
        funding("BARD", 16, "5"), funding("BARD", 20, "10"),
    ]


def pair(coin, *, next_hour=24, net_apr="87.6", notional="1000"):
    return NS(base_ccy=coin, next_funding_ts_ms=at(next_hour), interval_hours="4",
              net_apr_pct=net_apr, arb_notional_usdt=notional)


def table(*pairs, ratio="5.5675"):
    return NS(pairs=list(pairs), account_health=NS(margin_ratio=ratio))


def test_interest_covers_exactly_the_hours_since_the_previous_settlement():
    got = summarize_settlement(at(20), parsed(*bard_day()), VALUES)
    bard = got.coins["BARD"]
    assert bard.funding == D("10")
    assert bard.interest == D("-4")  # 17, 18, 19 and 20 o'clock, 0.5 coins at 2 U each
    assert bard.rate == D("0.005")
    assert not bard.interest_missing
    assert got.day_funding == D("18") and got.day_interest == D("-16")


def test_midnight_settlement_reports_the_day_that_ended():
    rows = [funding("BARD", 20, "10"), interest("BARD", 23, "1"), interest("BARD", 24, "1"),
            funding("BARD", 24, "7")]
    got = summarize_settlement(at(24), parsed(*rows), VALUES)
    assert got.day_label == "昨天" and window_start(at(24)) == at(0)
    assert got.coins["BARD"].funding == D("7") and got.coins["BARD"].interest == D("-4")
    assert got.day_funding == D("10") and got.day_interest == D("-2")


def test_message_lists_every_coin_and_the_outlook():
    rows = [*bard_day(), funding("GRAM", 20, "-0.2")]
    got = summarize_settlement(at(20), parsed(*rows), VALUES)
    title, text = build_funding_message(got, table(
        pair("BARD"), pair("GRAM", net_apr="-8.76"), pair("WLD", next_hour=24)), at(20) + 180_000)
    assert title == "💰 20:00 资金费 +9.80U"
    assert text == (
        "借币利息 -4.00，净 +5.80U\n\n"
        "🟢 BARD 净 +6.00\n资金费 +10.00（+0.500%）｜利息 -4.00\n\n"
        "🔴 GRAM 净 -0.20\n资金费 -0.20（-0.010%）｜利息 +0.00\n\n"
        "本次没有资金费：WLD\n"
        "下次 00:00：3 个币，按当前费率预计净 +0.76U\n"
        "⚠️ 下次可能倒贴：GRAM -0.04\n"
        "今天累计净 +1.80U（资金费 +17.80，利息 -16.00，不含手续费）\n"
        "保证金率 557%"
    )


def test_message_survives_without_live_table_or_contract_value():
    got = summarize_settlement(at(20), parsed(*bard_day()), {})
    _, text = build_funding_message(got, None, at(20) + 180_000)
    assert "BARD 净 +6.00" in text and "%" not in text and "下次" not in text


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
    def __init__(self, rows, start):
        self.rows, self.now, self.saved, self.synced_ts = rows, start, None, None
        self.phone = Phone()
        self.lag = 0

    async def recent(self, since):
        return parsed(*(
            r for r in self.rows if since <= int(r["ts"]) <= self.now - self.lag)), VALUES

    async def run(self, until):
        async def sleep(sec):
            self.now += int(sec * SEC)
            self.synced_ts = self.now - 10 * SEC
            if self.now >= until:
                raise Stop

        async def load():
            return self.saved

        async def save(ts):
            self.saved = ts

        with pytest.raises(Stop):
            await run_funding_push(
                push=PushCenter(self.phone), ledger=self, portfolio=lambda: None,
                load_last=load, save_last=save, clock=lambda: self.now, sleep=sleep)


@pytest.mark.asyncio
async def test_each_settlement_is_sent_once_across_restarts():
    world = World(bard_day(), at(15))
    await world.run(at(16) + 120 * SEC)
    assert world.phone.messages == []  # interest of that hour may still be on its way
    await world.run(at(18))
    await world.run(at(19))  # restarted
    assert [m[0] for m in world.phone.messages] == ["💰 16:00 资金费 +5.00U"]
    await world.run(at(22))
    assert len(world.phone.messages) == 2 and world.saved == at(20)


@pytest.mark.asyncio
async def test_short_downtime_catches_up_but_old_settlements_are_dropped():
    world = World(bard_day(), at(22))
    await world.run(at(22) + 300 * SEC)
    assert [m[0][:7] for m in world.phone.messages] == ["💰 20:00"]


@pytest.mark.asyncio
async def test_failed_delivery_is_retried():
    world = World(bard_day(), at(19))
    world.saved = at(16)
    world.phone.ok = False
    await world.run(at(20) + 900 * SEC)
    assert world.saved == at(16)
    world.phone.ok = True
    await world.run(at(21))
    assert len(world.phone.messages) == 1


@pytest.mark.asyncio
async def test_late_interest_is_waited_for_then_flagged():
    rows = [r for r in bard_day() if r["billId"] != "iBARD20"]
    world = World(rows, at(19))
    world.saved = at(16)
    await world.run(at(20) + 540 * SEC)
    assert world.phone.messages == []
    await world.run(at(20) + 700 * SEC)
    assert "利息账单还没到" in world.phone.messages[0][1]


@pytest.mark.asyncio
async def test_late_funding_bills_are_not_skipped():
    world = World([*bard_day()[:-1], funding("BARD", 20, "10", late=300)], at(19))
    world.saved = at(16)
    await world.run(at(21))
    assert len(world.phone.messages) == 1


@pytest.mark.asyncio
async def test_night_settlements_arrive_without_sound():
    world = World([funding("BARD", 4, "3"), funding("BARD", 8, "3")], at(3))
    await world.run(at(9))
    assert [m[2] for m in world.phone.messages] == [True, False]


@pytest.mark.asyncio
async def test_silent_reaches_telegram_through_the_composite():
    bodies = []

    def handle(request):
        bodies.append(request.read().decode())
        return httpx.Response(200, json={"ok": True})

    phone = TelegramNotifier("t", "c", transport=httpx.MockTransport(handle))
    push = PushCenter(CompositeNotifier([phone]))
    assert await push.report("a", "b", silent=True) and await push.report("a", "b")
    assert "disable_notification" in bodies[0] and "disable_notification" not in bodies[1]


@pytest.mark.asyncio
async def test_ledger_returns_recent_bills_of_every_coin(tmp_path):
    archive = BillArchive(tmp_path / "bills.sqlite3")
    archive.add("u", [*bard_day(), funding("GRAM", 20, "1")])
    archive.save_contract_value("BARD-USDT-SWAP", "1")
    service = ClosedPositionService(None, archive)
    with pytest.raises(ValueError):
        await service.recent(at(16))
    service._account = "u"
    bills, values = await service.recent(at(16))
    assert set(bills) == {"BARD", "GRAM"} and len(bills["BARD"]) == 7
    assert values == {"BARD-USDT-SWAP": D("1")}
