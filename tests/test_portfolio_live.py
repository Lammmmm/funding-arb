"""The live table must agree with a full read, and must never invent or lose a leg."""

import asyncio
from dataclasses import replace
from decimal import Decimal as D
import json
from types import SimpleNamespace

from fastapi.testclient import TestClient
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountHealth, BorrowRateSnapshot, FundingSnapshot, PerpPositionSnapshot, PremiumStats,
    SpotBalanceSnapshot, now_ms,
)
from funding_arb.gateways.okx.mapper import parse_okx_balance_details
from funding_arb.gateways.okx.ws_manager import OkxWsManager
from funding_arb.server.app import _DashboardWsHub, create_app
from funding_arb.server.auto_close import AutoCloser
from funding_arb.server.closed_positions import build_rounds, open_carry
from funding_arb.server.portfolio import OkxPortfolioService, PortfolioInputs
from funding_arb.server.portfolio_live import PortfolioLive
from funding_arb.server.schemas import PortfolioSummaryResponse

from test_closed_positions import (
    HOUR, T0, VALUES, Gateway, Ledger, reverse_round, service,
)
from test_portfolio_pair_detail import _DetailMockGateway

READ = 1_000_000


def position(coin="BARD", qty="1000", mark="0.10", avg="0.0999"):
    return PerpPositionSnapshot(
        venue=VenueId.OKX, symbol=f"{coin}-USDT-SWAP", base_ccy=coin, quote_ccy="USDT",
        position_base=D(qty), avg_price=D(avg), mark_price=D(mark), leverage=D(3),
        created_ts_ms=T0, ts_ms=READ,
    )


def balance(coin="BARD", debt="1000", price="0.10"):
    return SpotBalanceSnapshot(
        venue=VenueId.OKX, ccy=coin, cash_balance_base=-D(debt), liability_base=D(debt),
        equity_base=-D(debt), equity_usd=-D(debt) * D(price),
    )


def health(ratio="5.6"):
    return AccountHealth(
        venue=VenueId.OKX, total_equity_usd=D(20000), adjusted_equity_usd=D(20000),
        available_margin_usd=D(15000), margin_ratio=D(ratio), maintenance_margin_usd=D(100),
        ts_ms=READ,
    )


def funding(rate="-0.001", coin="BARD"):
    return FundingSnapshot(
        venue=VenueId.OKX, symbol=f"{coin}-USDT-SWAP", funding_rate=D(rate),
        predicted_rate=None, interval_hours=D(4), next_funding_ts_ms=READ + HOUR,
    )


class Overview:
    def __init__(self):
        self.account = (None, {})
        self.positions, self.funding, self.mark_prices, self.borrow_rates = {}, {}, {}, {}
        self.usdt_usd_rate = D(1)
        self.seen = {}

    def seen_ms(self, kind, key=""):
        return self.seen.get((kind, key), 0)


class Socketed:
    def __init__(self):
        self.asked, self.on_ticker = [], None

    def set_market_callbacks(self, *, on_ticker):
        self.on_ticker = on_ticker

    async def subscribe_tickers(self, symbols, *, timeout_sec=None):
        self.asked.append(tuple(symbols))


@pytest.fixture
def rig():
    service = OkxPortfolioService(
        env=Environment.LIVE, simulated=False,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
    )
    stats = PremiumStats(D("0.10"), D("0.0999"), D("-0.001"), None, None, None, None, None, None)
    service.live_inputs = PortfolioInputs(
        ts_ms=READ, health=health(), balances={"BARD": balance()}, positions=[position()],
        funding={"BARD-USDT-SWAP": funding()},
        borrow={"BARD": BorrowRateSnapshot(VenueId.OKX, "BARD", D("0.0001"), D(9))},
        fallback_prices={}, premium={"BARD": stats}, minimums={}, entry_orders={},
        open_tasks_usdt=D(0),
    )
    rig = SimpleNamespace(
        service=service, overview=Overview(), now=READ + 1000, reads=[], ledger=None,
        market=SimpleNamespace(ws=Socketed()), margin="70.00",
    )

    async def market():
        return rig.market

    async def read(force):
        rig.reads.append(force)
        base = PortfolioLive(service, Overview(), None)
        base._base = SimpleNamespace(
            pairs=[], reverse_capacity=None, capital_monitor=None, basis_monitor=None,
            external_alerts_configured=True)
        summary = base.view()
        for pair in summary.pairs:
            pair.maintenance_usd, pair.margin_note = rig.margin, "读取结果"
            pair.borrow_available_base = "7"
        service._cached_portfolio_mono += 1
        return summary

    service._get_market_gateway = market
    rig.live = PortfolioLive(
        service, rig.overview, read, ledger=rig.ledger, clock=lambda: rig.now)
    return rig


@pytest.mark.asyncio
async def test_without_newer_pushes_the_table_equals_the_full_read(rig):
    await rig.live.refresh()
    live, full = rig.live.view(), rig.live._base
    skip = {"combined_apr_pct"}
    assert [p.model_dump(exclude=skip) for p in live.pairs] == [
        p.model_dump(exclude=skip) for p in full.pairs]
    assert live.total_arb_notional_usdt == full.total_arb_notional_usdt == "100.00"


@pytest.mark.asyncio
async def test_pushes_move_every_live_figure_without_a_request(rig):
    await rig.live.refresh()
    o = rig.overview
    o.account, o.seen["account", ""] = (health("4.0"), {"BARD": balance(debt="1001")}), rig.now
    o.positions["BARD"], o.seen["position", "BARD"] = position(qty="1000"), rig.now
    o.mark_prices["BARD-USDT-SWAP"], o.seen["mark", "BARD-USDT-SWAP"] = D("0.2"), rig.now
    o.funding["BARD-USDT-SWAP"], o.seen["funding", "BARD-USDT-SWAP"] = funding("-0.002"), rig.now
    for symbol, bid, ask in (("BARD-USDT", "0.199", "0.201"), ("BARD-USDT-SWAP", "0.209", "0.211")):
        rig.live._on_ticker({"instId": symbol, "bidPx": bid, "askPx": ask, "last": "9"})
    view = rig.live.view()
    [pair] = view.pairs
    assert (pair.mark_price, pair.net_delta_usdt) == ("0.2", "-0.20")
    assert pair.funding_rate_pct == "-0.2000" and pair.premium_pct == "5.0000"
    assert view.account_health.margin_ratio.startswith("4")
    assert (pair.maintenance_usd, pair.borrow_available_base) == ("70.00", "7")
    assert rig.reads == [False]


@pytest.mark.asyncio
async def test_older_pushes_never_override_a_newer_read(rig):
    await rig.live.refresh()
    o, old = rig.overview, READ - 1
    o.account, o.seen["account", ""] = (health("1.1"), {}), old
    o.positions["GONE"], o.seen["position", "GONE"] = position("GONE"), old
    o.seen["position", "BARD"] = old
    o.mark_prices["BARD-USDT-SWAP"], o.seen["mark", "BARD-USDT-SWAP"] = D(9), old
    view = rig.live.view()
    assert [p.base_ccy for p in view.pairs] == ["BARD"]
    assert view.pairs[0].mark_price == "0.1" and view.pairs[0].position_status == "paired"


@pytest.mark.asyncio
async def test_closing_and_opening_show_up_at_once(rig):
    await rig.live.refresh()
    o = rig.overview
    o.account, o.seen["account", ""] = (health(), {"NEW": balance("NEW")}), rig.now
    o.seen["position", "BARD"] = rig.now  # pushed as zero, so no longer listed
    o.positions["NEW"], o.seen["position", "NEW"] = position("NEW"), rig.now
    [pair] = rig.live.view().pairs
    assert pair.base_ccy == "NEW" and "核算" in pair.margin_note
    # The costly full read waits until the sniper has most likely finished with the coin,
    # and showing the pair again does not start the wait over.
    rig.live._tried_mono = float("-inf")
    assert not rig.live._due()
    rig.live._new_pair_mono -= 3.1
    rig.live.view()
    assert rig.live._due()
    await rig.live.refresh(force=True)
    assert rig.live._new_pair_mono is None


@pytest.mark.asyncio
async def test_one_failed_margin_read_keeps_the_last_figures(rig):
    await rig.live.refresh()
    rig.margin = None
    await rig.live.refresh()
    [pair] = rig.live.view().pairs
    assert pair.maintenance_usd == "70.00" and "分钟前" in pair.margin_note
    # But never for a position of another size.
    inputs = rig.service.live_inputs
    rig.service.live_inputs = replace(inputs, positions=[position(qty="1500")])
    await rig.live.refresh()
    assert rig.live.view().pairs[0].maintenance_usd is None


@pytest.mark.asyncio
async def test_stale_account_data_is_reported_not_shown(rig):
    assert rig.live.frame() is None
    await rig.live.refresh()
    assert rig.live.frame()["pairs"]
    rig.now = READ + 60_000
    assert "没有更新" in rig.live.frame()["error"]
    assert rig.live.health() is None  # nothing may be decided on it either
    rig.overview.seen["account", ""] = rig.now
    assert "error" not in rig.live.frame()
    rig.overview.account = (health("5.01"), {})
    assert rig.live.health().margin_ratio == D("5.01")


@pytest.mark.asyncio
async def test_tickers_use_the_public_connection_once_per_position(rig):
    await rig.live._subscribe_tickers()
    await rig.live._subscribe_tickers()
    assert rig.market.ws.asked == [("BARD-USDT", "BARD-USDT-SWAP")]


def test_reads_follow_the_patrol_and_slow_down_when_nobody_watches(rig):
    live = rig.live
    live._base, live._base_mono = object(), __import__("time").monotonic()
    live._source_mono, rig.service._cached_portfolio_mono = 1.0, 2.0
    assert live._due()
    live._watched = lambda: False
    assert not live._due()
    live._base_mono -= 61
    assert live._due()


# --- earnings of open positions -------------------------------------------------------


def open_ledger():
    led = Ledger()
    led.spot(0, "-1000", "0.1")
    led.perp(1000, 100, "0.0999")
    led.funding(8 * HOUR, "1.5", "0.11")
    led.interest(8 * HOUR, "4")
    return led


def test_open_carry_is_funding_less_interest_and_entry_cost():
    [open_round] = build_rounds("BARD", open_ledger().rows)
    carry = open_carry(open_round, VALUES)
    got = carry.value(D("0.11"))
    entry = (D("0.1") - D("0.0999")) * 1000
    fees = D("0.0007") * 100 + D("0.1")
    assert got["net_usdt"] == D("1.5") - 4 * D("0.11") - fees + entry
    assert got["interest_usdt"] == -4 * D("0.11") and got["spread_usdt"] == entry
    # The hedged quantity cancels: only the interest owed moves with the price.
    assert carry.value(D("0.21"))["net_usdt"] - got["net_usdt"] == -4 * D("0.1")
    assert (carry.perp_base, carry.avg_price) == (1000, D("0.0999"))


def test_open_carry_becomes_the_closed_profit():
    led = open_ledger()
    led.perp(9 * HOUR, -99, "0.12", pnl=str((D("0.12") - D("0.0999")) * 990))
    led.spot(9 * HOUR + 1, D("994") / D("0.9993"), "0.12")
    carry = open_carry(build_rounds("BARD", led.rows)[-1], VALUES)
    led.perp(9 * HOUR + 2, -1, "0.12", pnl=str((D("0.12") - D("0.0999")) * 10), fee="0")
    led.spot(9 * HOUR + 3, -led.held / D("0.9993"), "0.12", fee="0.0007")
    closed = build_rounds("BARD", led.rows)[-1]
    assert closed.closed_ts
    assert abs(carry.value(D("0.12"))["net_usdt"] - closed.parts()["net_usdt"]) < D("0.01")


def test_a_closed_round_leaves_no_open_earnings():
    assert build_rounds("BARD", reverse_round(Ledger()).rows)[-1].closed_ts is not None


@pytest.mark.asyncio
async def test_unbooked_trade_keeps_the_last_earnings_and_asks_for_bills(rig):
    nudged = []
    carry = open_carry(build_rounds("BARD", open_ledger().rows)[-1], VALUES)
    rig.live.ledger = SimpleNamespace(
        open_positions={"BARD": carry}, synced_ts=READ - 60_000, nudge=lambda: nudged.append(1))
    await rig.live.refresh()
    [pair] = rig.live.view().pairs
    assert pair.carry.net_usdt is not None and not pair.carry.pending and not nudged
    rig.overview.positions["BARD"] = position(qty="1200")
    rig.overview.seen["position", "BARD"] = rig.now
    [pair] = rig.live.view().pairs
    assert pair.carry.pending and pair.carry.net_usdt is not None and nudged


@pytest.mark.asyncio
async def test_reverse_positions_carry_their_automatic_close(rig):
    ledger = SimpleNamespace(synced_ts=READ, nudge=lambda: None, open_positions={
        "BARD": open_carry(build_rounds("BARD", open_ledger().rows)[-1], VALUES)})
    unused = dict.fromkeys(("supervisor", "store", "premium_watcher", "market", "portfolio", "push"))
    rig.live.ledger, rig.live.auto_close = ledger, AutoCloser(ledger=ledger, **unused)
    await rig.live.refresh()
    assert rig.live.view().pairs[0].auto_close is None  # switches not read yet: show nothing
    rig.live.auto_close._switches = {}
    shown = rig.live.view().pairs[0].auto_close
    assert (shown.status, shown.limit_pct) == ("off", "0.35") and shown.lost_pct is not None


@pytest.mark.asyncio
async def test_positions_carry_their_grade(rig):
    def fill(pair):
        pair.rating, pair.rating_low_since_ts_ms = "C", T0
    rig.live.ratings = SimpleNamespace(fill=fill)
    await rig.live.refresh()
    assert rig.live.view().pairs[0].rating == "C"
    assert rig.live.frame()["pairs"][0]["rating_low_since_ts_ms"] == T0


@pytest.mark.asyncio
async def test_new_bills_update_open_earnings_and_serve_details(tmp_path):
    led = open_ledger()
    svc = service(tmp_path, Gateway(led.rows))
    assert await svc.bills("BARD", "8", 0) is None  # never synced: ask the exchange instead
    await svc.sync()
    before = svc.open_positions["BARD"]
    assert before.funding == D("1.5") and before.perp_base == 1000
    led.funding(16 * HOUR, "2.5", "0.11")
    await svc.sync()
    assert svc.open_positions["BARD"].funding == D("4.0")
    found = await svc.bills("BARD", "8", T0)
    assert [D(b["balChg"]) for b in found] == [D("2.5"), D("1.5")]  # newest first
    assert await svc.bills("BARD", "8", T0 - HOUR) is None  # older than the record
    svc._synced_ts -= 10 * 60_000
    assert await svc.bills("BARD", "8", T0) is None  # record not kept up to date


@pytest.mark.asyncio
async def test_details_match_the_table_and_do_not_page_through_the_exchange(tmp_path):
    led = open_ledger()
    record = service(tmp_path, Gateway(led.rows))
    await record.sync()
    gw = _DetailMockGateway(
        ExchangeConfig(venue=VenueId.OKX), ExchangeCredentials("k", "s", "p", simulated=False),
        AsyncEventBus(), positions=[position(mark="0.11")], balances={"BARD": balance()},
        funding=replace(funding(), next_funding_ts_ms=now_ms() + HOUR, mark_price=D("0.11")),
        borrow=BorrowRateSnapshot(VenueId.OKX, "BARD", D("0.0001"), D(9)),
        interest_bills=[], funding_bills=[],
    )
    detail_service = OkxPortfolioService(
        env=Environment.LIVE, simulated=False, gateway_factory=lambda *_: gw,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
    )
    detail_service.ledger = record
    got = await detail_service.get_portfolio_pair_detail(perp_symbol="BARD-USDT-SWAP")
    want = record.open_positions["BARD"].value(D("0.11"))
    assert D(got.net_realized_carry_usdt) == want["net_usdt"].quantize(D("0.0001"))
    assert D(got.realized_funding_usdt) == D("1.5")  # the exchange stub has no bills at all
    assert D(got.paid_interest_usdt) == 4 * D("0.11")
    assert D(got.open_total_cost_usdt) == -(want["fees_usdt"] + want["spread_usdt"])


def test_table_is_served_from_memory_and_refresh_reads_again(tmp_path):
    app = create_app(
        venue=VenueId.OKX, server_env=Environment.LIVE, db_path=tmp_path / "x.sqlite3",
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        dashboard_token="t", risk_alert_enabled=False,
    )
    calls = []

    class Live:
        running, age_ms = True, 500

        async def refresh(self, *, force=False):
            calls.append(force)

        def view(self):
            return PortfolioSummaryResponse.model_validate(
                {"env": "live", "simulated": False, "account_health": {}, "pairs": [],
                 "total_arb_notional_usdt": "42.00", "total_net_delta_usdt": "0",
                 "total_abs_net_delta_usdt": "0", "risk_monitor_enabled": False, "ts_ms": 1})

    with TestClient(app, headers={"X-Dashboard-Token": "t"}) as client:
        app.state.runtimes[VenueId.OKX].live = live = Live()
        got = client.get("/api/portfolio?refresh=false")
        assert got.status_code == 200 and got.json()["total_arb_notional_usdt"] == "42.00"
        assert calls == []
        client.get("/api/portfolio?refresh=true")
        live.age_ms = 60_000
        client.get("/api/portfolio?refresh=false")
        assert calls == [True, True]


# --- account pushes ---------------------------------------------------------------------


@pytest.mark.asyncio
async def test_event_push_with_one_currency_does_not_erase_the_others():
    ws = OkxWsManager(
        credentials=ExchangeCredentials("k", "s", "p", simulated=False), event_bus=AsyncEventBus())
    seen = []
    ws.set_account_callbacks(on_account=lambda row: seen.append(parse_okx_balance_details(row)))

    async def push(event, details, **extra):
        await ws.handle_private_message(json.dumps({
            "arg": {"channel": "account"}, "eventType": event,
            "data": [{"totalEq": "1", "details": details}], **extra}))

    def coin(ccy, liab):
        return {"ccy": ccy, "cashBal": f"-{liab}", "eq": f"-{liab}", "liab": liab, "eqUsd": "-1"}

    await push("event_update", [coin("BARD", "5")])
    assert seen == []  # nothing complete to merge into yet
    await push("snapshot", [coin("BARD", "5")], curPage=1, lastPage=False)
    assert seen == []
    await push("snapshot", [coin("CFX", "7")], curPage=2, lastPage=True)
    await push("event_update", [coin("BARD", "6")])
    assert {k: v.liability_base for k, v in seen[-1].items()} == {"BARD": 6, "CFX": 7}
    await push("snapshot", [coin("CFX", "7")], curPage=1, lastPage=True)
    assert set(seen[-1]) == {"CFX"}


# --- dashboard socket -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_socket_sends_everything_once_then_only_changes():
    tasks = {i: {"task_id": f"t{i}", "v": 0} for i in range(50)}

    class Supervisor:
        def active_task_count(self):
            return 0

        async def list_tasks(self):
            return [SimpleNamespace(model_dump=lambda t=t: dict(t)) for t in tasks.values()]

    class Socket:
        def __init__(self):
            self.frames = []

        async def send_json(self, frame):
            self.frames.append(json.loads(json.dumps(frame)))

        async def close(self, **kwargs):
            pass

    table = {"pairs": [1], "ts_ms": 1, "basis_monitor": {"n": 1}}
    hub = _DashboardWsHub(
        Supervisor(), server_env=Environment.LIVE, simulated=False, push_interval_sec=0.01)
    hub.set_portfolio_provider(lambda: dict(table))
    socket = Socket()
    old_page = Socket()
    await hub.add_client(socket, delta=True)
    await hub.add_client(old_page)
    hub.start()
    try:
        async def until(check):
            async with asyncio.timeout(3):
                while not (found := [f for f in socket.frames if check(f)]):
                    await asyncio.sleep(0.005)
            return found

        assert len(socket.frames[0]["tasks"]) == 50 and "partial" not in socket.frames[0]
        await until(lambda f: f.get("partial") and not f["tasks"])
        tasks[7] = {"task_id": "t7", "v": 1}
        del tasks[3]
        [frame, *_] = await until(lambda f: f.get("partial") and f["tasks"])
        assert frame["tasks"] == [{"task_id": "t7", "v": 1}]
        assert len(frame["task_ids"]) == 49 and "t3" not in frame["task_ids"]

        [first, *_] = await until(lambda f: f["type"] == "portfolio")
        assert first["data"]["basis_monitor"] == {"n": 1}
        table["pairs"] = [2]
        [moved, *_] = await until(lambda f: f["type"] == "portfolio" and f["data"]["pairs"] == [2])
        assert "basis_monitor" not in moved["data"]

        late = Socket()
        await hub.add_client(late, delta=True)
        async with asyncio.timeout(3):
            while len(late.frames) < 2:
                await asyncio.sleep(0.005)
        assert "partial" not in late.frames[1]  # nothing may be missed while joining
        assert not any("partial" in f for f in old_page.frames)
    finally:
        await hub.stop()
