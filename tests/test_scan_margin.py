"""Opportunity ranking must evaluate every candidate before taking the first page."""
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.core.enums import InstrumentType, VenueId
from funding_arb.core.types import AccountFeeRates, AccountHealth, FundingHistoryPoint, BorrowRateSnapshot, FundingSnapshot, now_ms
from funding_arb.risk.scan_margin import estimate_addition
from funding_arb.risk.v2 import Coin, RiskPolicy, Tier
from funding_arb.server import scan_margin
from funding_arb.server.portfolio import VenuePortfolioService
from funding_arb.server.scan_margin import OkxScanMargin, PlanLimits
from funding_arb.strategy.scan_rating import PUBLISH_SEC

HEALTH = AccountHealth(VenueId.OKX, D(1000), D(900), D(100), D(10),
                       adjusted_equity_usd=D(1000), initial_margin_usd=D(100))
LOW = Tier(D(10000), D(".02"), D(".05"), D(20))
COIN = Coin("X", D(0), D(0), D(0), D(1), D(1), (), (LOW,), (LOW,), D(20), D(20), D(0))


def size(coin=COIN, reverse=True, limit=D(10000), **kwargs):
    return estimate_addition(coin, HEALTH, RiskPolicy(), reverse=reverse, fx=D(1),
                             step=D(1), minimum=D(1), limit=limit, net_apr=D(20), **kwargs)


def test_same_equity_and_zero_versus_unverified_inventory():
    result = size()
    assert result.amount == 2500 and result.income == 500 and result.combined == 50
    assert result.swap_rate + result.loan_rate == D(".04")
    assert size(limit=D("123.99")).amount == 123
    assert size(limit=D(0)).income == 0
    assert size(limit=None).income is None
    assert size(blocked="busy").income is None


def test_crossing_tier_reprices_existing_holdings_and_rounds_to_last_valid_lot():
    # One extra unit after 1000 reprices the whole loan, consuming >100 of room.
    coin = replace(COIN, debt=D(900), spot=D(-900), perp=D(900),
                   margin_tiers=(replace(LOW, end=D(1000)), Tier(D(10000), D(".15"), D(".2"), D(5))))
    assert size(coin).amount == 100
    assert size(coin).loan_rate == D(".02")
    assert size(replace(coin, debt=D(0), spot=D(0), perp=D(0))).amount == 1000


def test_cash_spot_has_no_borrow_leg_but_discounts_reduce_capacity():
    free = replace(COIN, discounts=((D("Infinity"), D(1)),))
    discounted = replace(COIN, discounts=((D("Infinity"), D(".5")),))
    assert size(free, False).loan_rate == 0
    assert size(free, False).amount == 5000
    assert size(discounted, False).amount == 833
    assert size(free, False, D(50)).amount == 50


def test_cash_spot_stops_at_the_last_collateral_tier_instead_of_failing():
    # BLUR publishes tiers up to 240,000 coins. Probing beyond them raised an error, and
    # the page then listed a coin that could be opened as unusable.
    tiered = replace(COIN, discounts=((D(200), D(1)), (D(300), D(".9"))))
    assert size(tiered, False).amount == 300
    assert size(replace(tiered, spot=D(120), perp=D(-120)), False).amount == 180
    assert size(replace(tiered, spot=D(300), perp=D(-300)), False).amount == 0


@pytest.mark.asyncio
async def test_return_decides_the_first_page_and_quota_only_sets_the_state(monkeypatch):
    symbols = ["EXPENSIVE", "CHEAP", "EMPTY", "MISSING"]
    gateway = SimpleNamespace()
    gateway.list_usdt_swap_markets = AsyncMock(return_value=[
        dict(instId=s+"-USDT-SWAP", ctValCcy=s) for s in symbols])
    gateway.list_usdt_margin_markets = AsyncMock(return_value={s+"-USDT" for s in symbols})

    async def tickers(kind):
        return {s+("-USDT" if kind == InstrumentType.SPOT else "-USDT-SWAP"):
                SimpleNamespace(volume_24h_usdt=D(9000000), ref_price=D(1)) for s in symbols}

    gateway.get_tickers = tickers
    gateway.get_all_funding_snapshots = AsyncMock(return_value={
        s+"-USDT-SWAP": FundingSnapshot(VenueId.OKX, s+"-USDT-SWAP",
                                       D("-.0002") if s == "CHEAP" else D("-.0005"), None, now_ms()+60000)
        for s in symbols})
    gateway.get_all_borrow_rates = AsyncMock(return_value={
        s: BorrowRateSnapshot(VenueId.OKX, s, D("0.000001"), D(50000)) for s in symbols})
    gateway.get_max_loan_detailed = AsyncMock(return_value=(
        {"EXPENSIVE-USDT": D(50000), "CHEAP-USDT": D(50000), "EMPTY-USDT": D(0)}, {}))
    gateway.get_account_health_and_balances = AsyncMock(return_value=(replace(HEALTH, ts_ms=now_ms()), {}))
    gateway.get_all_swap_positions = AsyncMock(return_value=[])
    gateway.get_usdt_usd_rate = AsyncMock(return_value=D(1))
    gateway.get_account_trade_fee_rates = AsyncMock(return_value=AccountFeeRates(D(0), D(0), D(0), D(0), source="account"))
    gateway.get_account_config = AsyncMock(return_value=SimpleNamespace(
        acct_lv="3", pos_mode="net_mode", auto_loan=True, is_restricted=False, risk_state_at_risk=False))

    settled = {s+"-USDT-SWAP": D("-.0005") for s in symbols}

    async def history(symbol, *, since_ts_ms, limit_per_page, max_pages):
        if symbol not in settled:
            raise RuntimeError("no history")
        return [FundingHistoryPoint(symbol, settled[symbol], settled[symbol], since_ts_ms + n) for n in (1, 2, 3)]

    gateway.get_funding_rate_history = AsyncMock(side_effect=history)
    usual_borrow = dict.fromkeys(symbols, D("0.9"))

    async def borrow_history(ccy):
        return [usual_borrow[ccy]] * 25

    gateway.get_borrow_rate_history = AsyncMock(side_effect=borrow_history)

    async def get(path, params, auth):
        assert not auth
        if path.endswith("/instruments"):
            swap = params["instType"] == "SWAP"
            return [dict(instId=s+("-USDT-SWAP" if swap else "-USDT"), ctValCcy=s,
                         state="live", ctVal="2", tickSz=".01", lotSz="1", minSz="1") for s in symbols]
        assert path.endswith("/position-tiers")
        if "instFamily" in params:
            names = params["instFamily"].split(",")
            assert len(names) <= 5
        else:
            names = [params["ccy"]]
        return [dict(instFamily=name, minSz="0", maxSz="10000", tier="1", imr=".1",
                     mmr=".09" if name.startswith("EXPENSIVE") else ".02", maxLever="10")
                for name in names]

    gateway.http = SimpleNamespace(get=AsyncMock(side_effect=get))
    service = object.__new__(VenuePortfolioService)
    service.venue, service.simulated = VenueId.OKX, False
    service._has_credentials = lambda: True
    service._get_market_gateway = service._get_gateway = AsyncMock(return_value=gateway)
    service._scan_margin = OkxScanMargin()
    context = AsyncMock(return_value={})
    first = await service.scan_opportunities(top=1, margin_context=context, borrow_filter="supported")
    # EXPENSIVE uses 4.5x the margin of CHEAP but still nets more per unit traded.
    assert first[0].base_ccy == "EXPENSIVE" and first[0].rank == 1
    assert first[0].estimated_add_usdt == "554.00" and first[0].maintenance_pct == "18.00"
    reads = gateway.http.get.await_count
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    assert gateway.http.get.await_count == reads and gateway.get_account_health_and_balances.await_count == 2
    # An empty or unverified pool ties on return and must stay ahead of a weaker coin.
    by = {r.base_ccy: r for r in rows}
    assert rows[-1].base_ccy == "CHEAP" and {r.base_ccy for r in rows[:3]} == {"EXPENSIVE", "EMPTY", "MISSING"}
    assert {k: r.rank_state for k, r in by.items()} == {
        "EXPENSIVE": "open", "CHEAP": "open", "EMPTY": "snipe", "MISSING": "unknown"}
    assert by["CHEAP"].maintenance_pct == "4.00" and by["CHEAP"].estimated_add_usdt == "2500.00"
    assert by["EMPTY"].estimated_add_usdt == "0.00" and by["EMPTY"].room_usdt == "2500.00"
    assert by["MISSING"].estimated_add_usdt is None and by["MISSING"].room_usdt is None
    for r in rows:
        funding, borrow, net = (D(getattr(r, f"daily_{k}_bps")) for k in ("funding", "borrow", "net"))
        assert abs(funding - borrow - net) <= D(".2")
        assert D(r.breakeven_days) > 0 and r.round_trip_cost_bps == "5.0" and r.rate_note is None
    assert gateway.get_funding_rate_history.await_count == 4  # cached across both scans
    assert gateway.get_borrow_rate_history.await_count == 4
    assert rows[0].premium_pct == "0.0000"
    # A coin whose quota is empty or unverified is graded as a catch, at a narrower gap.
    assert D(by["EXPENSIVE"].rating_profit_bps) - D(by["EMPTY"].rating_profit_bps) == 15
    assert by["EMPTY"].rating_profit_bps == by["MISSING"].rating_profit_bps
    # The sniper always has to wait for quota, so its grade is never the better one.
    assert by["EXPENSIVE"].catch_rating == by["EMPTY"].catch_rating == by["EMPTY"].rating
    assert by["EXPENSIVE"].rating == by["CHEAP"].rating == "A"
    assert D(by["EXPENSIVE"].rating_profit_bps) > D(by["CHEAP"].rating_profit_bps)
    assert "回测" in by["EXPENSIVE"].rating_notes[0]

    # Only EXPENSIVE covers its fees after the usual fade. A 1,000 USD account earns too
    # little from it to justify the margin, which the page says instead of a wrong reason.
    assert by["EXPENSIVE"].plan_add_usdt is None and "赚不到什么" in by["EXPENSIVE"].plan_note
    monkeypatch.setattr("funding_arb.risk.tier_plan.MARGIN_CHARGE", D(0))
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    by = {r.base_ccy: r for r in rows}
    top = by["EXPENSIVE"]
    assert top.plan_step == 1 and D(top.plan_mm_pct) >= 600 and top.plan_note == ""
    assert D(top.plan_add_usdt) < D(top.estimated_add_usdt) and D(top.trade_profit_bps) > 0
    assert abs(D(top.plan_profit_usdt) - D(top.plan_add_usdt) * D(top.trade_profit_bps) / 10000) < D(".05")
    assert (top.loan_tier, top.loan_tiers, top.tier_pct, top.tier_room_usdt) == (1, 1, "18.00", "10000.00")
    assert D(by["CHEAP"].trade_profit_bps) < 0 and "不够付" in by["CHEAP"].plan_note
    assert "抢到额度" in by["EMPTY"].plan_note and "未核实" in by["MISSING"].plan_note
    assert all(r.plan_add_usdt is None for r in rows if r is not top)
    limits = PlanLimits(D(5), None)
    loose = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported", plan_limits=limits)
    assert D(loose[0].plan_add_usdt) > D(top.plan_add_usdt) and D(loose[0].plan_mm_pct) >= 500
    limits = PlanLimits(D(6), D(1000))  # 18% margin may use a quarter of the cap
    small = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported", plan_limits=limits)
    assert D(small[0].plan_add_usdt) <= 250
    limits = PlanLimits(D(20), None)
    none = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported", plan_limits=limits)
    assert none[0].plan_add_usdt is None and "规划线 2000%" in none[0].plan_note

    # Busy coins keep their place; unusable ones drop below every tradable coin.
    context.return_value = {"busy_symbols": {"EXPENSIVE"}}
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    assert {r.base_ccy: r.rank_state for r in rows}["EXPENSIVE"] == "busy" and rows[-1].base_ccy == "CHEAP"
    context.return_value = {}
    gateway.get_account_config.return_value.is_restricted = True
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    assert {r.rank_state for r in rows} == {"blocked"}
    gateway.get_account_config.return_value.is_restricted = False

    # What OKX lends this account at most limits the release that sniping waits for.
    for used, state, room in (("4000", "snipe", "1000.00"), ("4950", "blocked", "0.00")):
        gateway.get_all_borrow_rates.return_value = {
            s: BorrowRateSnapshot(VenueId.OKX, s, D("0.000001"), D(50000), loan_quota=D(5000),
                                  used_limit=D(used)) for s in symbols}
        rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
        by = {r.base_ccy: r for r in rows}
        assert (by["EMPTY"].rank_state, by["EMPTY"].room_usdt) == (state, room)
        assert D(by["EMPTY"].loan_room_usdt) == D(by["CHEAP"].loan_room_usdt) == 5000 - D(used)
    assert by["EMPTY"].margin_note == "OKX 最多借给这个账户 5,000 EMPTY，已经借满"
    assert by["CHEAP"].rank_state == "open"

    # A missing borrow rate must not look like free debt.
    gateway.get_all_borrow_rates.return_value = {
        s: BorrowRateSnapshot(VenueId.OKX, s, D("0.000001"), D(50000)) for s in symbols if s != "EXPENSIVE"}
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    assert rows[-1].base_ccy == "EXPENSIVE" and rows[-1].daily_net_bps is None

    # Without the account the order survives and nothing is reported as ready.
    gateway.get_account_health_and_balances.side_effect = RuntimeError("down")
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    assert {r.rank_state for r in rows} == {"unknown"} and all(r.estimated_add_usdt is None for r in rows)
    assert [r.base_ccy for r in rows[-2:]] == ["CHEAP", "EXPENSIVE"]

    # A coin whose rate only just spiked falls behind one that kept paying, and a
    # missing history is flagged instead of being taken as confirmation.
    gateway.get_account_health_and_balances.side_effect = None
    gateway.get_all_borrow_rates.return_value = {
        s: BorrowRateSnapshot(VenueId.OKX, s, D("0.00001"), D(50000)) for s in symbols}
    service._scan_margin = OkxScanMargin()
    settled["EXPENSIVE-USDT-SWAP"] = D("-.00001")
    del settled["CHEAP-USDT-SWAP"]
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    by = {r.base_ccy: r for r in rows}
    assert rows[-1].base_ccy == "EXPENSIVE" and by["EXPENSIVE"].rate_note == "spike"
    assert D(by["EXPENSIVE"].daily_net_bps) < 0 and by["EXPENSIVE"].breakeven_days is None
    assert by["CHEAP"].rate_note == "latest_only" and by["CHEAP"].day_funding_apr_pct is None
    assert by["CHEAP"].rating is None and "还不够付借币" in by["EXPENSIVE"].rating_notes[-1]

    # A borrow rate far below its past day caps the grade. Failing to read that record
    # leaves the coin ungraded instead of trusting a rate that may be an hour old.
    gateway.get_all_borrow_rates.return_value = {
        s: BorrowRateSnapshot(VenueId.OKX, s, D("0.000001"), D(50000)) for s in symbols}
    settled.update({s+"-USDT-SWAP": D("-.0005") for s in symbols})
    usual_borrow["EXPENSIVE"] = D(3)
    del usual_borrow["EMPTY"]
    service._scan_margin = OkxScanMargin()
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    by = {r.base_ccy: r for r in rows}
    assert by["EXPENSIVE"].rating == "B" and "3% 跌到 1%" in by["EXPENSIVE"].rating_notes[-1]
    assert by["EMPTY"].rating is None and by["CHEAP"].rating == "A"
    usual_borrow["EMPTY"] = D("0.9")
    rows = await service.scan_opportunities(top=4, margin_context=context, borrow_filter="supported")
    assert {r.base_ccy: r.rating for r in rows}["EMPTY"] == "A"  # a failed read is tried again


def market(rates, volume, *, since_newest_ms=0, perp=None):
    """A gateway quoting each coin's latest rate and three equal 8-hour settlements.

    ``perp`` holds perpetual prices other than 1. Spot always costs 1.
    """
    names = list(rates)
    gw = SimpleNamespace()
    gw.list_usdt_swap_markets = AsyncMock(return_value=[dict(instId=s+"-USDT-SWAP", ctValCcy=s) for s in names])
    gw.list_usdt_margin_markets = AsyncMock(return_value={s+"-USDT" for s in names})

    async def tickers(kind):
        end = "-USDT" if kind == InstrumentType.SPOT else "-USDT-SWAP"
        prices = {} if kind == InstrumentType.SPOT else perp or {}
        return {s+end: SimpleNamespace(volume_24h_usdt=D(volume[s]), ref_price=D(prices.get(s, 1))) for s in names}

    async def history(symbol, *, since_ts_ms, limit_per_page, max_pages):
        rate, newest = D(rates[symbol.split("-")[0]]), now_ms() - since_newest_ms
        points = [FundingHistoryPoint(symbol, rate, rate, newest - n * 8 * 3600 * 1000) for n in range(6)]
        return [p for p in points if p.funding_ts_ms >= since_ts_ms][:limit_per_page]

    async def snapshots(symbols):
        return {s: FundingSnapshot(VenueId.OKX, s, D(rates[s.split("-")[0]]), None, now_ms()+60000) for s in symbols}

    gw.get_tickers, gw.get_all_funding_snapshots = tickers, snapshots
    gw.get_funding_rate_history = AsyncMock(side_effect=history)
    gw.get_borrow_rate_history = AsyncMock(return_value=[D("0.876")] * 25)
    gw.get_all_borrow_rates = AsyncMock(return_value={
        s: BorrowRateSnapshot(VenueId.OKX, s, D("0.000001"), D(50000)) for s in names})
    gw.get_max_loan_detailed = AsyncMock(return_value=({s+"-USDT": D(50000) for s in names}, {}))
    gw.get_all_swap_positions = AsyncMock(return_value=[])
    # Sizing is covered above. Without the account every row is "unknown" but still ranked.
    gw.get_account_health_and_balances = AsyncMock(side_effect=RuntimeError("down"))
    gw.get_usdt_usd_rate = gw.get_account_trade_fee_rates = gw.get_account_config = AsyncMock(return_value=None)
    gw.http = SimpleNamespace(get=AsyncMock(return_value=[]))
    service = object.__new__(VenuePortfolioService)
    service.venue, service.simulated = VenueId.OKX, False
    service._has_credentials = lambda: True
    service._get_market_gateway = service._get_gateway = AsyncMock(return_value=gw)
    service._scan_margin = OkxScanMargin()

    async def scan(top=15, **kwargs):
        rows = await service.scan_opportunities(top=top, min_volume=D(1000000), margin_context=AsyncMock(return_value={}),
                                                borrow_filter="supported", **kwargs)
        return [(r.rank, r.base_ccy) for r in rows], {r.base_ccy: r for r in rows}

    return gw, scan


@pytest.mark.asyncio
async def test_held_coins_survive_the_volume_floor_and_the_row_limit():
    gw, scan = market({"THIN": "-.001", "BEST": "-.002", "MID": "-.0008", "LOW": "-.0001"},
                      {"THIN": 900000, "BEST": 5000000, "MID": 5000000, "LOW": 5000000})
    order, _ = await scan()
    assert order == [(1, "BEST"), (2, "MID"), (3, "LOW")]
    held = [SimpleNamespace(symbol=s+"-USDT-SWAP", position_base=D(q)) for s, q in (("THIN", 5), ("LOW", 5), ("MID", 0))]
    gw.get_all_swap_positions.return_value = held
    order, by = await scan(top=1)
    # Held coins keep their real place, so a gap in the numbering is expected.
    assert order == [(1, "BEST"), (2, "THIN"), (4, "LOW")]
    assert [by[s].held for s in ("BEST", "THIN", "LOW")] == [False, True, True]
    # Losing the position read must not make them flicker out, and other filters still apply.
    gw.get_all_swap_positions.side_effect = RuntimeError("down")
    assert (await scan(top=1))[0] == order
    assert (await scan(top=1, direction="positive"))[0] == []


@pytest.mark.asyncio
async def test_coins_graded_above_b_go_first_on_the_page_and_ignore_the_row_limit():
    rates = {"FAST": "-.0007", "MID": "-.0005", "WIDE": "-.0001", "WIDER": "-.0001", "SLOW": "-.0002"}
    _, scan = market(rates, dict.fromkeys(rates, 5000000), perp={"WIDE": ".993", "WIDER": ".985"})
    order, by = await scan(pin_grades=True)
    assert {s: r.rating for s, r in by.items()} == {"WIDER": "S", "WIDE": "A", "FAST": "B", "MID": "C", "SLOW": "C"}
    assert order == [(1, "WIDER"), (2, "WIDE"), (3, "FAST"), (4, "MID"), (5, "SLOW")]
    assert [s for s, r in by.items() if r.pinned] == ["WIDER", "WIDE"]
    assert (await scan(top=1, pin_grades=True))[0] == [(1, "WIDER"), (2, "WIDE")]
    # The sniper does not ask for it: the order in which it starts tasks stays by daily return.
    order, by = await scan()
    assert order == [(1, "FAST"), (2, "MID"), (3, "SLOW"), (4, "WIDE"), (5, "WIDER")]
    assert not any(r.pinned for r in by.values())
    assert (await scan(top=1))[0] == [(1, "FAST")]


@pytest.mark.asyncio
async def test_a_coin_that_drops_out_of_grade_a_stays_on_top_for_ten_minutes(monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(scan_margin, "time", SimpleNamespace(monotonic=lambda: clock[0]))
    rates, perp = {"FAST": "-.0007", "MID": "-.0005", "EDGE": "-.0001", "WIDE": "-.0001"}, {"EDGE": ".985"}
    _, scan = market(rates, dict.fromkeys(rates, 5000000), perp=perp)

    async def page(at):
        clock[0] = 1000.0 + at
        order, by = await scan(top=2, pin_grades=True)
        return [s for _, s in order], {s: (r.rating, r.pinned_from) for s, r in by.items() if r.pinned}

    # The sniper's own scan notes the grade as well, but its rows are never moved or marked.
    order, by = await scan(top=2)
    assert [s for _, s in order] == ["FAST", "MID"] and not any(r.pinned for r in by.values())
    perp.clear()
    assert await page(30) == (["EDGE", "FAST"], {"EDGE": ("C", "S")})
    # A coin that holds the grade now goes before one that lost it, and is not marked.
    perp["WIDE"] = ".993"
    assert await page(60) == (["WIDE", "EDGE"], {"WIDE": ("A", None), "EDGE": ("C", "S")})
    perp.clear()
    # Each coin has its own ten minutes, counted from when it last held the grade.
    assert (await page(599))[1] == {"EDGE": ("C", "S"), "WIDE": ("C", "A")}
    assert (await page(600))[1] == {"WIDE": ("C", "A")}
    assert await page(660) == (["FAST", "MID"], {})
    order, by = await scan(top=2)
    assert all(r.pinned_from is None for r in by.values())


@pytest.mark.asyncio
async def test_the_page_gets_the_gap_at_which_a_spike_loses_its_a():
    rates = {"SPIKE": "-.002", "STEADY": "-.002"}
    gw, scan = market(rates, dict.fromkeys(rates, 5000000), perp={"SPIKE": ".995", "STEADY": ".995"})
    steady = gw.get_funding_rate_history.side_effect

    async def history(symbol, **kwargs):
        points = await steady(symbol, **kwargs)
        return [replace(p, realized_rate=D(".001")) for p in points] if symbol.startswith("SPIKE") else points

    gw.get_funding_rate_history.side_effect = history
    _, by = await scan(pin_grades=True)
    turns = {s: (r.rating, r.rating_turns_to, r.rating_turns_at_bps) for s, r in by.items()}
    assert turns == {"SPIKE": ("A", "C", "40.0"), "STEADY": ("S", None, None)}


@pytest.mark.asyncio
async def test_a_settlement_changes_the_grade_as_soon_as_it_is_out(monkeypatch):
    clock, begin = [0.0], now_ms()
    monkeypatch.setattr(scan_margin, "time", SimpleNamespace(monotonic=lambda: 1000 + clock[0]))
    monkeypatch.setattr(scan_margin, "now_ms", lambda: begin + int(clock[0] * 1000))
    gw, scan = market({"X": "-.002"}, {"X": 5000000})
    due = begin + 60_000
    points = [FundingHistoryPoint("X-USDT-SWAP", r, r, due - n * 4 * 3600 * 1000)
              for n, r in enumerate([D("-.03"), *[D(".0001")] * 20])]
    shown = points[1:]
    gw.get_funding_rate_history = AsyncMock(side_effect=lambda symbol, **_: shown)

    async def at(sec):
        clock[0] = sec
        return (await scan())[1]["X"].rating, gw.get_funding_rate_history.await_count

    out = 60 + PUBLISH_SEC
    assert [await at(sec) for sec in (0, out - 1, out, out + 1)] == [("C", 1), ("C", 1), ("C", 2), ("C", 2)]
    shown = points  # published a little late
    assert await at(out + PUBLISH_SEC) == ("A", 3)
    assert await at(out + PUBLISH_SEC + 599) == ("A", 3)


@pytest.mark.asyncio
async def test_positive_trades_use_the_past_day_and_resting_rates_go_last():
    rates = {"REAL": ".0004", "REST": ".0001", "WEAK": "-.000005", "JUMP": ".0009"}
    gw, scan = market(rates, dict.fromkeys(rates, 5000000))
    steady = gw.get_funding_rate_history.side_effect

    async def history(symbol, **kwargs):
        points = await steady(symbol, **kwargs)
        return [replace(p, realized_rate=D("-.0001")) for p in points] if symbol.startswith("JUMP") else points

    gw.get_funding_rate_history.side_effect = history
    order, by = await scan()
    assert [c for _, c in order] == ["REAL", "WEAK", "JUMP", "REST"]
    assert D(by["REAL"].day_funding_apr_pct) == D("43.8") and by["REAL"].rate_note is None
    assert by["JUMP"].rate_note == "spike" and by["REST"].rate_note == "default"
    # Coins that cannot be worth opening are graded without reading their 24h record.
    assert by["REAL"].rating == "B" and by["JUMP"].rating == by["REST"].rating == by["WEAK"].rating == "C"
    read = {c.args[0] for c in gw.get_funding_rate_history.await_args_list}
    assert read == {"REAL-USDT-SWAP", "JUMP-USDT-SWAP"}  # resting rates are not worth a request
    gw.get_borrow_rate_history.assert_not_awaited()  # positive trades borrow nothing


@pytest.mark.asyncio
@pytest.mark.parametrize("late_ms", [0, 5 * 60000, 8 * 3600000 + 5 * 60000])
async def test_past_day_always_holds_three_settlements(late_ms):
    # The newest settlement is published late: the previous one is then over 8 hours old.
    _, scan = market({"X": "-.001"}, {"X": 5000000}, since_newest_ms=late_ms)
    _, by = await scan()
    assert D(by["X"].day_funding_apr_pct) == D("109.5")
