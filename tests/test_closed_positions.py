"""Closed-position profit must equal what the exchange actually booked, to the last digit."""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, VenueId
from funding_arb.gateways.okx.rate_limiter import classify_okx_endpoint_bucket
from funding_arb.server.app import create_app
from funding_arb.server.closed_positions import (
    ClosedPositionService, build_rounds, describe, month_calendar, summarize,
)
from funding_arb.storage.bill_archive import BillArchive, bill_coin

MIN = 60_000
HOUR = 60 * MIN
T0 = 1_797_000_000_000
VALUES = {"BARD-USDT-SWAP": D("10")}


class Ledger:
    """Writes bills the way OKX does: a spot trade is two bills, a perpetual trade is one."""

    def __init__(self, coin="BARD", held="0"):
        self.coin, self.held, self.rows, self.seq = coin, D(held), [], 0

    def _add(self, ts, kind, sub, inst, ccy, amount, **extra):
        self.seq += 1
        if ccy == self.coin:
            self.held += D(amount)
        suffix = {"SPOT": "-USDT", "SWAP": "-USDT-SWAP"}.get(inst)
        self.rows.append({
            "billId": str(10**18 + self.seq), "ts": str(T0 + ts), "type": kind, "subType": sub,
            "instType": inst, "instId": self.coin + suffix if suffix else "", "ccy": ccy,
            "balChg": str(amount), "bal": str(self.held) if ccy == self.coin else "0",
            "fee": "0", "pnl": "0", "px": "", "sz": "0", "ordId": "", **extra,
        })

    def spot(self, ts, qty, px, *, order=None, fee="0.0007"):
        qty, px, order = D(qty), D(px), order or f"s{ts}"
        gross = abs(qty) * px
        if qty < 0:
            cut = -gross * D(fee)
            self._add(ts, "2", "2", "SPOT", self.coin, qty, px=str(px), sz=str(-qty), ordId=order)
            self._add(ts, "2", "1", "SPOT", "USDT", gross + cut, px=str(px), sz=str(gross),
                      fee=str(cut), ordId=order)
        else:
            cut = -qty * D(fee)
            self._add(ts, "2", "1", "SPOT", self.coin, qty + cut, px=str(px), sz=str(qty),
                      fee=str(cut), ordId=order)
            self._add(ts, "2", "2", "SPOT", "USDT", -gross, px=str(px), sz=str(gross), ordId=order)

    def perp(self, ts, contracts, px, *, pnl="0", fee="-0.1", kind="2", sub=None, order=None):
        self._add(ts, kind, sub or ("1" if contracts > 0 else "2"), "SWAP", "USDT",
                  D(pnl) + D(fee), px=str(px), sz=str(abs(contracts)), pnl=str(pnl), fee=str(fee),
                  ordId=order or f"p{ts}")

    def funding(self, ts, amount, px):
        self._add(ts, "8", "174", "SWAP", "USDT", amount, px=str(px), pnl=str(amount))

    def interest(self, ts, qty):
        self._add(ts, "7", "9", "MARGIN", self.coin, -D(qty), interest=str(qty))

    @property
    def booked(self):
        return sum((D(r["balChg"]) for r in self.rows if r["ccy"] == "USDT"), D(0))


def reverse_round(led, start=0):
    """Short 1000 coins at 0.10 against 100 contracts, then buy back debt plus interest."""
    led.spot(start, "-1000", "0.1")
    led.perp(start + 1000, 100, "0.0999")
    led.funding(start + 8 * HOUR, "1.5", "0.11")
    led.interest(start + 8 * HOUR, "4")
    led.interest(start + 9 * HOUR, "6")
    led.perp(start + 10 * HOUR, -100, "0.1195", pnl="19.6")
    owed = -led.held
    led.spot(start + 10 * HOUR + 500, owed / D("0.9993"), "0.12")
    return led


def test_profit_equals_booked_cash_and_parts_add_up():
    led = reverse_round(Ledger())
    [position] = build_rounds("BARD", led.rows)
    parts = position.parts()
    assert abs(led.held) < D("1e-20")
    assert abs(parts["net_usdt"] - led.booked) < D("1e-20")
    assert parts["funding_usdt"] == D("1.5")
    assert parts["interest_usdt"] == D("-4") * D("0.11") + D("-6") * D("0.11")
    assert sum(v for k, v in parts.items() if k != "net_usdt") == parts["net_usdt"]

    s = summarize(position, VALUES)
    assert (s["direction"], s["holding_hours"], s["complete"]) == ("negative", "10.0", True)
    assert D(s["net_usdt"]) == led.booked.quantize(D("0.0001"))
    d = describe(position, VALUES)
    assert d["averages"] == {
        "spot_sell_avg": "0.1", "spot_buy_avg": "0.12",
        "perp_buy_avg": "0.0999", "perp_sell_avg": "0.1195",
    }
    assert [(o["leg"], o["side"]) for o in d["orders"]] == [
        ("spot", "sell"), ("perp", "buy"), ("perp", "sell"), ("spot", "buy")]
    assert d["orders"][1]["qty_base"] == "1000"  # contracts shown as coins
    assert sum(D(x["funding_usdt"]) for x in d["daily"]) == D("1.5")


def test_one_order_filled_in_pieces_is_one_line():
    led = Ledger()
    for i in range(5):
        led.spot(i, "-200", D("0.1") + D(i) / 1000, order="same")
    led.perp(10, 100, "0.1")
    led.perp(HOUR, -100, "0.1")
    led.spot(HOUR + 1, -led.held / D("0.9993"), "0.1")
    first = describe(build_rounds("BARD", led.rows)[0], VALUES)["orders"][0]
    assert (first["qty_base"], first["avg_price"]) == ("1000", "0.102")


def test_separate_positions_split_but_immediate_reentry_does_not():
    led = reverse_round(Ledger())
    reverse_round(led, 10 * HOUR + 5 * MIN)
    reverse_round(led, 60 * HOUR)
    rounds = build_rounds("BARD", led.rows)
    assert [r.opened_ts - T0 for r in rounds] == [0, 60 * HOUR]
    assert abs(sum(r.parts()["net_usdt"] for r in rounds) - led.booked) < D("1e-18")
    assert len({r.round_id for r in rounds}) == 2


def test_dust_after_closing_belongs_to_the_closed_position():
    led = Ledger()
    led.spot(0, "-1000", "0.1")
    led.perp(1, 100, "0.1")
    led.perp(HOUR, -100, "0.1")
    led.spot(HOUR + 1, "996", "0.1")  # 4.7 coins (0.47 U) still owed
    led.interest(2 * HOUR, "0.01")
    led.spot(30 * HOUR, -led.held / D("0.9993"), "0.1")
    [position] = build_rounds("BARD", led.rows)
    assert position.closed_ts is not None
    assert abs(position.parts()["net_usdt"] - led.booked) < D("1e-18")


def test_open_position_is_never_reported_as_closed():
    led = reverse_round(Ledger())
    led.spot(60 * HOUR, "-1000", "0.1")
    led.perp(60 * HOUR + 1, 100, "0.1")
    assert [r.closed_ts is None for r in build_rounds("BARD", led.rows)] == [False, True]
    # A bare perpetual leg keeps it open even though no coin is owed.
    led = Ledger()
    led.perp(0, 1, "0.1")
    assert build_rounds("BARD", led.rows)[0].closed_ts is None


def test_moving_coins_out_and_back_is_not_profit():
    led = Ledger()
    led.spot(0, "-1000", "0.1")
    led.perp(1, 100, "0.1")
    led._add(2, "1", "12", "", "BARD", D("-500"))
    led.perp(MIN, 1, "0.2")
    led._add(MIN + 1, "1", "11", "", "BARD", D("500"))
    led.perp(HOUR, -101, "0.2", pnl="99")
    led.spot(HOUR + 1, -led.held / D("0.9993"), "0.2")
    [position] = build_rounds("BARD", led.rows)
    assert abs(position.parts()["net_usdt"] - led.booked) < D("1e-18")


def test_liquidation_and_adl_close_the_perpetual_leg():
    led = Ledger()
    led.spot(0, "-1000", "0.1")
    led.perp(1, 100, "0.1")
    led.perp(HOUR, 40, "0.1", kind="9", sub="125", order="adl")
    led.perp(HOUR + 1, 60, "0.1", kind="5", sub="104", order="liq")
    led.spot(HOUR + 2, -led.held / D("0.9993"), "0.1")
    [position] = build_rounds("BARD", led.rows)
    assert position.closed_ts == T0 + HOUR + 2
    assert [o["kind"] for o in describe(position, VALUES)["orders"]] == [
        "trade", "trade", "adl", "liquidation", "trade"]


def test_history_that_starts_mid_position_is_flagged():
    led = Ledger(held="-1000")
    led.perp(0, -100, "0.1")
    led.spot(1, -led.held / D("0.9993"), "0.1")
    led.perp(2, 100, "0.1")
    [position] = build_rounds("BARD", led.rows)
    assert summarize(position, VALUES)["complete"] is False


# --- archive and sync -----------------------------------------------------------------


class Gateway:
    def __init__(self, rows):
        self.rows, self.calls, self.fail_on = rows, [], None

    async def get_account_config(self):
        return SimpleNamespace(uid="u1")

    async def get_account_bills(self, bill_type=None, *, after=None, limit=100, archive=False):
        assert bill_type is None and archive
        self.calls.append(after)
        if self.fail_on == len(self.calls):
            raise ConnectionError("down")
        newest = [r for r in reversed(self.rows) if after is None or int(r["billId"]) < int(after)]
        return newest[:limit]

    async def get_instrument_meta(self, symbol, inst_type):
        return SimpleNamespace(contract_val=D("10"))


def service(tmp_path, gateway):
    portfolio = SimpleNamespace(
        _gateway_lock=asyncio.Lock(), _get_gateway=AsyncMock(return_value=gateway))
    return ClosedPositionService(
        portfolio, BillArchive(tmp_path / "bills.sqlite3"), page_pause_sec=0)


def test_calendar_days_add_up_to_the_profit():
    # T0 is 22:40 on 2026-12-11 in Beijing, so these positions run across midnight.
    bard, other = reverse_round(Ledger()), reverse_round(Ledger("CRO"), 24 * HOUR)
    other.funding(40 * HOUR, "9", "0.12")  # after closing: still income of its own day
    closed = {"BARD": build_rounds("BARD", bard.rows), "CRO": build_rounds("CRO", other.rows)}
    view = month_calendar(closed, "2026-12")
    assert [d["date"] for d in view["days"]] == ["2026-12-11", "2026-12-12", "2026-12-13"]
    nets = sum((D(d["net_usdt"]) for d in view["days"]), D(0))
    assert abs(nets - bard.booked - other.booked) < D("0.001")
    assert view["totals"] == view["all_time"]
    for day in view["days"]:
        parts = [day[n] for n in ("funding_usdt", "interest_usdt", "fees_usdt", "spread_usdt")]
        assert abs(sum(map(D, parts)) - D(day["net_usdt"])) < D("0.001")
        assert abs(sum(D(c["net_usdt"]) for c in day["coins"]) - D(day["net_usdt"])) < D("0.001")

    opening, closing = view["days"][0], view["days"][1]
    assert opening["funding_usdt"] == opening["spread_usdt"] == "0.0000"
    assert D(opening["fees_usdt"]) < 0 and closing["funding_usdt"] == "1.5000"
    [coin] = [c for c in closing["coins"] if c["base_ccy"] == "BARD"]
    assert coin["closed_count"] == 1 and coin["complete"] and D(coin["spread_usdt"]) != 0
    assert D(coin["carry_usdt"]) == D(coin["funding_usdt"]) + D(coin["interest_usdt"])
    empty = month_calendar(closed, "2026-11")
    assert empty["days"] == [] and empty["all_time"] == view["all_time"]


def test_calendar_splits_days_at_beijing_midnight():
    led = Ledger()
    midnight = 80 * MIN  # T0 + 80 minutes = 00:00
    led.spot(0, "-1000", "0.1")
    led.perp(1000, 100, "0.1")
    led.funding(midnight - 1, "1", "0.1")
    led.funding(midnight, "2", "0.1")
    view = month_calendar({"BARD": build_rounds("BARD", led.rows)}, "2026-12")
    assert [(d["date"][-2:], d["funding_usdt"]) for d in view["days"]] == [
        ("11", "1.0000"), ("12", "2.0000")]
    # The price gap of a position still open is not profit yet.
    assert view["open_coins"] == ["BARD"] and view["totals"]["spread_usdt"] == "0.0000"


@pytest.mark.asyncio
async def test_calendar_follows_new_bills_and_defaults_to_this_month(tmp_path):
    led = reverse_round(Ledger())
    unit = service(tmp_path, Gateway(led.rows))
    unit._clock = lambda: T0 + 30 * HOUR
    assert (await unit.calendar())["first_day"] is None
    await unit.sync()
    before = await unit.calendar()
    assert before["month"] == "2026-12" and before["today"] == "2026-12-13"
    assert before["first_day"] == "2026-12-11" and before["error"] is None
    led.funding(12 * HOUR, "5", "0.12")
    await unit.sync()
    after = await unit.calendar("2026-12")
    gained = D(after["totals"]["funding_usdt"]) - D(before["totals"]["funding_usdt"])
    assert gained == 5 and (await unit.calendar("2026-11"))["days"] == []


@pytest.mark.asyncio
async def test_first_import_then_only_the_new_pages(tmp_path):
    led = Ledger()
    for n in range(12):
        reverse_round(led, n * 40 * HOUR)
    led._add(500 * HOUR, "1", "381", "", "USDT", D("0.09"))
    gateway = Gateway(led.rows)
    unit = service(tmp_path, gateway)
    assert (await unit.overview())["coins"] == []

    for n in range(12, 40):
        reverse_round(led, n * 40 * HOUR)
    assert await unit.sync() == len(led.rows) and len(gateway.calls) > 3
    view = await unit.overview()
    assert [c["base_ccy"] for c in view["coins"]] == ["BARD"]
    assert len(view["coins"][0]["rounds"]) == 40
    assert D(view["totals"]["net_usdt"]) == (led.booked - D("0.09")).quantize(D("0.0001"))
    assert view["auto_earn_usdt"] == "0.0900" and view["error"] is None

    gateway.calls.clear()
    reverse_round(led, 2000 * HOUR)
    assert await unit.sync() == 9 and len(gateway.calls) == 1
    view = await unit.overview()
    assert len(view["coins"][0]["rounds"]) == 41
    newest = view["coins"][0]["rounds"][0]
    assert (await unit.detail(newest["round_id"]))["net_usdt"] == newest["net_usdt"]
    assert await unit.detail("BARD-1") is None and await unit.detail("nonsense") is None


@pytest.mark.asyncio
async def test_interrupted_import_leaves_no_hole_and_says_so(tmp_path):
    led = Ledger()
    for n in range(40):
        reverse_round(led, n * 40 * HOUR)
    gateway = Gateway(led.rows)
    gateway.fail_on = 3
    unit = service(tmp_path, gateway)
    with pytest.raises(ConnectionError):
        await unit.sync()
    assert unit.archive.counts("u1") == {}
    assert "ConnectionError" in (await unit.overview())["error"]
    assert await unit.sync() == len(led.rows)
    assert (await unit.overview())["error"] is None

    # Restarted while the exchange is unreachable: the recorded history is still there.
    offline = Gateway([])
    offline.get_account_config = AsyncMock(side_effect=ConnectionError)
    restarted = service(tmp_path, offline)
    with pytest.raises(ConnectionError):
        await restarted.sync()
    view = await restarted.overview()
    assert len(view["coins"][0]["rounds"]) == 40 and view["error"]


def test_archive_outlives_the_exchange_and_keeps_accounts_apart(tmp_path):
    led = reverse_round(Ledger())
    path = tmp_path / "bills.sqlite3"
    assert BillArchive(path).add("u1", led.rows) == len(led.rows)
    again = BillArchive(path)
    assert again.add("u1", led.rows) == 0
    assert again.rows("u1", "BARD") == led.rows and again.rows("u2", "BARD") == []
    assert bill_coin({"instId": "", "ccy": "usdt"}) == "USDT"


def test_endpoints_need_auth_and_live_okx(tmp_path):
    def app(simulated):
        env = Environment.DEMO if simulated else Environment.LIVE
        return create_app(
            venues=[VenueId.OKX], server_envs={VenueId.OKX: env},
            credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=simulated),
            db_path=tmp_path / f"{env.value}.sqlite", dashboard_token="tok", notifier=AsyncMock())

    with TestClient(app(False)) as client:
        assert client.get("/api/portfolio/closed").status_code == 401
        assert client.get("/api/account/pnl-calendar").status_code == 401
        client.headers["X-Dashboard-Token"] = "tok"
        assert client.get("/api/portfolio/closed").json()["coins"] == []
        assert client.get("/api/portfolio/closed/BARD-1").status_code == 404
        assert client.get("/api/account/pnl-calendar").json()["days"] == []
        assert client.get("/api/account/pnl-calendar?month=2026-13").status_code == 422
        assert 'id="cal-grid"' in client.get("/").text
        assert 'id="closed-table"' in client.get("/").text
    with TestClient(app(True)) as client:
        client.headers["X-Dashboard-Token"] = "tok"
        assert client.get("/api/portfolio/closed").status_code == 404
        assert client.get("/api/account/pnl-calendar").status_code == 404


def test_history_reads_never_use_the_trading_quota():
    assert classify_okx_endpoint_bucket("GET", "/api/v5/account/bills-archive") == "bills_archive"
    assert classify_okx_endpoint_bucket("GET", "/api/v5/account/balance") == "account_read"
