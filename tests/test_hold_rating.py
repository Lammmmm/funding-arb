"""The grade of a held coin: the scan's own rule, and how long a grade of C has lasted."""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace

import pytest

from funding_arb.core.types import AccountFeeRates, CandleBar, FundingHistoryPoint
from funding_arb.server import hold_rating
from funding_arb.server.hold_rating import HoldRatings
from funding_arb.strategy.hold_rating import (
    HOUR_MS, STAYED_BETTER, low_since, rate_holding,
)
from funding_arb.strategy.scan_rating import GRADES, SettledFunding, settled_funding

NOON = 1_798_776_000_000  # a full hour
NOW = NOON + 20 * 60_000
FEES = (D("5.3"), D("5.3"))
THICK = D("20000000")


def settled_every(hours, rates, newest=NOON):
    """Newest first, as percent of the position that shorts paid to longs in one period."""
    return [FundingHistoryPoint("X-USDT-SWAP", -D(r) / 100, -D(r) / 100,
                                newest - i * hours * HOUR_MS) for i, r in enumerate(rates)]


def hourly(value, count=25, newest=NOON):
    return {newest - i * HOUR_MS: D(value) for i in range(count)}


def grade(funding="200", borrow="50", premium="-20", day="-200", usual="50", volume=THICK):
    settled = SettledFunding(D(day), 0) if day is not None else None
    return rate_holding(D(funding), D(borrow), D(premium), settled, FEES, volume_usdt=volume,
                        usual_borrow_apr_pct=None if usual is None else D(usual))


def test_every_grade_says_how_often_staying_was_better():
    assert STAYED_BETTER.keys() == {name for name, *_ in GRADES}
    shares = [STAYED_BETTER[name] for name, *_ in GRADES]
    assert shares == sorted(shares, reverse=True)


def test_a_good_coin_keeps_the_scan_grade_and_explains_it():
    rated = grade(funding="250", day="-250")
    # (250 - 50) / 3.65 * 1.3 days = 71, 6 from 20 bp of gap, less 26 for a round trip.
    assert rated.grade == "S" and round(rated.profit_bps) == 51
    assert "81%" in rated.notes[0]
    assert not any("现在开仓" in n or "额度要抢" in n for n in rated.notes)
    assert any("借币" in n for n in rated.notes[2:])


def test_limits_of_the_scan_still_apply():
    assert grade().grade == "A"
    assert grade(usual="200").grade == "B"  # the loan only just got cheap
    assert grade(volume=D("1000000")).grade == "B"
    assert grade(usual=None) is None  # cannot tell whether the loan is unusually cheap
    low = grade(funding="40", borrow="50")
    assert low.grade == "C" and "12 小时" in low.notes[1]


def test_low_counts_back_over_full_hours_until_a_better_one():
    points = settled_every(4, ["0.01"] * 30)  # about 22% a year, borrow costs 60%
    borrow, premium = hourly("60"), hourly("-5")
    assert low_since(points, borrow, premium, FEES, NOW) == NOON - 24 * HOUR_MS
    borrow[NOON - 7 * HOUR_MS] = D("1")
    assert low_since(points, borrow, premium, FEES, NOW) == NOON - 6 * HOUR_MS
    # Paid well until the settlement 4 hours before the last one.
    points = settled_every(4, ["0.01"] * 2 + ["0.3"] * 28)
    assert low_since(points, hourly("60"), premium, FEES, NOW) == NOON - 4 * HOUR_MS


def test_low_needs_the_last_full_hour():
    points, premium = settled_every(4, ["0.2"] * 30), hourly("-20")
    assert low_since(points, hourly("60"), premium, FEES, NOW) is None
    assert low_since([], hourly("60"), premium, FEES, NOW) is None
    assert low_since(points, {}, premium, FEES, NOW) is None


def test_an_hour_that_is_not_published_yet_does_not_break_the_run():
    points, premium = settled_every(4, ["0.01"] * 30), hourly("-5")
    borrow = hourly("60", newest=NOON - HOUR_MS)
    assert low_since(points, borrow, premium, FEES, NOW) == NOON - 24 * HOUR_MS
    # Two missing hours are a hole in the record, not a late one.
    borrow = hourly("60", newest=NOON - 2 * HOUR_MS)
    assert low_since(points, borrow, premium, FEES, NOW) is None
    hole = hourly("60")
    del hole[NOON - 3 * HOUR_MS]
    assert low_since(points, hole, premium, FEES, NOW) == NOON - 2 * HOUR_MS


def test_later_settlements_do_not_leak_into_earlier_hours():
    points = settled_every(4, ["0.01", "0.4", "0.4"] + ["0.4"] * 25)
    premium = hourly("-20")
    assert low_since(points, hourly("60"), premium, FEES, NOW) == NOON


# --- the background reader ------------------------------------------------------------


class Market:
    def __init__(self):
        self.calls, self.fail = [], set()
        self.rate = "0.01"

    def _read(self, name, *key):
        self.calls.append((name, *key))
        if name in self.fail:
            raise TimeoutError(name)

    async def get_swap_tickers_volume_usdt(self):
        self._read("volume")
        return {"X-USDT-SWAP": THICK, "Y-USDT-SWAP": THICK}

    async def get_instrument_meta(self, symbol, inst_type):  # cached by the gateway
        assert symbol.endswith("-SWAP") == (inst_type.value == "perp")
        return SimpleNamespace(fee_group_id="9" if symbol.startswith("Y") else "1")

    async def get_funding_rate_history(self, symbol, *, since_ts_ms, limit_per_page, max_pages):
        self._read("funding", symbol)
        points = settled_every(4, [self.rate] * 40)
        assert since_ts_ms <= NOW - 96 * HOUR_MS
        return [p for p in points if p.funding_ts_ms >= since_ts_ms]

    async def get_borrow_rate_points(self, ccy):
        self._read("borrow", ccy)
        return list(hourly("60").items())

    async def get_candles(self, symbol, *, bar, limit):
        self._read("candles", symbol)
        close = D("99.9") if symbol.endswith("SWAP") else D(100)
        bars = [CandleBar(NOON - i * HOUR_MS, close, close, close, close, confirmed=i > 0)
                for i in range(limit)]
        return bars[::-1]


def pair(coin="X", direction="negative", funding="22", borrow="60", premium="-10"):
    return SimpleNamespace(
        base_ccy=coin, spot_symbol=f"{coin}-USDT", perp_symbol=f"{coin}-USDT-SWAP",
        direction=direction, funding_apr_pct=funding, borrow_apr_pct=borrow, premium_bps=premium,
        rating=None, rating_profit_bps=None, rating_notes=[], rating_low_since_ts_ms=None)


@pytest.fixture
def rig(monkeypatch):
    clock = SimpleNamespace(mono=1000.0)
    monkeypatch.setattr(hold_rating.time, "monotonic", lambda: clock.mono)
    monkeypatch.setattr(hold_rating, "COIN_GAP_SEC", 0)
    market = Market()

    async def gateway():
        return market

    async def fees(*, use_account_fees):
        assert use_account_fees
        return AccountFeeRates(D(2), D(4), D(1), D(3), source="account",
                               spot_group_taker_bps=(("1", FEES[0]),),
                               swap_group_taker_bps=(("1", FEES[1]),))

    ratings = HoldRatings(
        SimpleNamespace(_get_market_gateway=gateway, _get_effective_fee_rates=fees),
        clock=lambda: NOW)
    return SimpleNamespace(ratings=ratings, market=market, clock=clock)


async def shown(rig, *pairs):
    await rig.ratings.refresh(SimpleNamespace(pairs=list(pairs)))
    for p in pairs:
        rig.ratings.fill(p)
    return pairs


@pytest.mark.asyncio
async def test_a_position_gets_its_grade_and_how_long_it_was_low(rig):
    [low] = await shown(rig, pair())
    assert (low.rating, low.rating_low_since_ts_ms) == ("C", NOON - 24 * HOUR_MS)
    assert low.rating_profit_bps == "-25.0" and low.rating_notes
    # Once the grade is better, an old run of C must not be shown next to it.
    [better] = await shown(rig, pair(borrow="5"))
    assert better.rating == "B" and better.rating_low_since_ts_ms is None


@pytest.mark.asyncio
async def test_fees_are_those_of_the_coin_like_on_the_scan_page(rig):
    # The account's general fees are lower: 2 * (4 + 3) + 5 = 19 instead of 26.
    x, y = await shown(rig, pair("X"), pair("Y"))
    assert any(note.endswith("：-26 U") for note in x.rating_notes)
    assert any(note.endswith("：-19 U") for note in y.rating_notes)


@pytest.mark.asyncio
async def test_history_is_read_every_ten_minutes_but_rates_are_always_current(rig):
    await shown(rig, pair())
    first = len(rig.market.calls)
    assert first == 5
    rig.clock.mono += 590
    [now] = await shown(rig, pair(borrow="5"))
    assert len(rig.market.calls) == first and now.rating == "B"
    rig.clock.mono += 11
    await shown(rig, pair())
    assert len(rig.market.calls) == 2 * first


@pytest.mark.asyncio
async def test_failed_reads_keep_the_last_history_for_an_hour_and_are_not_hammered(rig):
    await shown(rig, pair())
    rig.market.fail = {"funding", "volume"}
    rig.clock.mono += 601
    before = len(rig.market.calls)
    [kept] = await shown(rig, pair())
    await shown(rig, pair())
    assert kept.rating == "C" and len(rig.market.calls) == before + 2
    rig.clock.mono += 3600
    [gone] = await shown(rig, pair())
    assert gone.rating is None


@pytest.mark.asyncio
async def test_coins_are_read_one_at_a_time_with_a_pause(rig, monkeypatch):
    log = rig.market.calls

    async def pause(seconds):
        log.append(("pause", seconds))
    monkeypatch.setattr(hold_rating, "COIN_GAP_SEC", 1)
    monkeypatch.setattr(hold_rating, "asyncio", SimpleNamespace(sleep=pause))
    await shown(rig, pair("X"), pair("Y"))
    assert [c[0] for c in log] == ["volume"] + ["pause", "funding", "borrow", "candles", "candles"] * 2
    await shown(rig, pair("X"), pair("Y"))
    assert len(log) == 11  # nothing due, nothing to wait for


@pytest.mark.asyncio
async def test_one_coin_that_cannot_be_read_does_not_hide_the_others(rig):
    async def borrow(ccy):
        if ccy == "Y":
            raise TimeoutError
        return list(hourly("60").items())
    rig.market.get_borrow_rate_points = borrow
    y, x = await shown(rig, pair("Y"), pair("X"))
    assert (y.rating, x.rating) == (None, "C")


@pytest.mark.asyncio
async def test_positive_and_closed_positions_have_no_grade(rig):
    [positive] = await shown(rig, pair(direction="positive"))
    assert positive.rating is None and not any(c[0] == "funding" for c in rig.market.calls)
    await shown(rig, pair())
    await shown(rig)
    late = pair()
    rig.ratings.fill(late)
    assert late.rating is None
    await rig.ratings.refresh(None)  # the table itself is not readable: nothing to do
    [again] = await shown(rig, pair())  # opened again: no wait for the next ten minutes
    assert again.rating == "C"


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", [dict(funding=None), dict(premium=None), dict(borrow="0")])
async def test_a_missing_figure_leaves_the_grade_out(rig, missing):
    [p] = await shown(rig, pair(**missing))
    assert p.rating is None


@pytest.mark.asyncio
async def test_a_grade_that_is_no_longer_renewed_disappears(rig):
    await shown(rig, pair())
    rig.clock.mono += 121
    late = pair()
    rig.ratings.fill(late)
    assert late.rating is None


@pytest.mark.asyncio
async def test_the_loop_survives_an_error(rig, monkeypatch):
    monkeypatch.setattr(hold_rating, "RATE_SEC", 0)
    seen = []

    def view():
        seen.append(1)
        if len(seen) == 1:
            raise RuntimeError("first read failed")
        return SimpleNamespace(pairs=[pair()])

    job = asyncio.create_task(rig.ratings.run(view))
    for _ in range(50):
        await asyncio.sleep(0)
    job.cancel()
    late = pair()
    rig.ratings.fill(late)
    assert len(seen) > 1 and late.rating == "C"


def test_settled_funding_of_a_past_hour_ignores_later_points():
    points = settled_every(4, ["0.01"] + ["0.4"] * 20)
    past = [p for p in points if p.funding_ts_ms <= NOON - HOUR_MS]
    assert settled_funding(past, NOON - HOUR_MS).day_apr_pct == -D("0.4") * 6 * 365
