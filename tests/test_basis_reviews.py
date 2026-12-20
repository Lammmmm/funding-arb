"""Offline settlement replay with no trading methods or credentials."""

from decimal import Decimal as D

import pytest
from test_basis_take_profit import META, book

from funding_arb.core.enums import InstrumentType
from funding_arb.server.basis_review import MINUTE, Reviewer, report
from funding_arb.storage.basis_paper import read_snapshot, save_snapshot
from funding_arb.storage.basis_reviews import ReviewLog
from funding_arb.strategy.basis_review import comparison
from funding_arb.strategy.basis_window import BAR, DAY, HOUR

SETTLE = 100 * DAY
DUE = SETTLE + BAR
QUOTE = SETTLE - HOUR
FUND = dict(rate="-.001", mark="100", previous_ms=SETTLE - 8 * HOUR)
END = dict(spot="100", perp="101", source="book", ts_ms=DUE)


def item(**kw):
    return (
        dict(
            cycle="ALGO-USDT-SWAP/negative/1",
            direction="negative",
            base_ccy="ALGO",
            signal=False,
            block="手动平仓优先",
            decision="等待回归",
            qty_base="2",
            quote_ms=QUOTE,
            settle_ms=SETTLE,
            horizon_ms=DUE,
            exit_spot="100",
            exit_perp="100",
            interest_usdt=".1",
            net_usdt="-5",
            hold_usdt="2",
            maker_bps="4",
            taker_bps="3",
        )
        | kw
    )


def test_two_paths_include_only_incremental_fees_and_signed_funding():
    r = comparison(item(), END, FUND)
    assert r["net_carry_usdt"] == D(".1") and r["fee_delta_usdt"] == D(".0006")
    assert r["edge_usdt"] == D("2.0994") and r["late_usdt"] == D("-2.9006")
    assert r["winner"] == "持有"
    positive = comparison(item(direction="positive", interest_usdt="0"), END, FUND)
    assert positive["settled_funding_usdt"] == D("-.2")
    assert positive["winner"] == "提前平仓" and positive["edge_usdt"] == D("-2.2006")
    assert comparison(item(net_usdt="500"), END, FUND)["edge_usdt"] == r["edge_usdt"]
    assert comparison(item(interest_usdt=".2"), END | dict(perp="100"), FUND)["winner"] == "持平"
    with pytest.raises(ValueError, match="额外结算"):
        comparison(item(), END, FUND | dict(previous_ms=QUOTE + 1))


class Public:
    def __init__(self):
        self.http = self
        self.ready = True
        self.confirmed = "1"
        self.offset = 0
        self.depth = "100"
        self.books = 0

    async def get(self, path, params, auth):
        assert not auth
        if path == "/api/v5/public/funding-rate-history":
            assert params["after"] == str(SETTLE + 1)
            return [
                dict(
                    instId=params["instId"],
                    fundingTime=str(t),
                    fundingRate=".04",
                    realizedRate="-.001" if self.ready else "",
                )
                for t in [SETTLE, SETTLE - 8 * HOUR]
            ]
        mark = path == "/api/v5/market/history-mark-price-candles"
        assert mark or path == "/api/v5/market/history-candles"
        ts = SETTLE if mark else DUE
        assert params["after"] == str(ts)
        price = "100" if mark or params["instId"] == "ALGO-USDT" else "101"
        return [
            [
                str(ts - MINUTE + self.offset),
                "100",
                "102",
                "99",
                price,
                *([] if mark else ["1", "2", "3"]),
                self.confirmed,
            ]
        ]

    async def get_instrument_meta(self, symbol, kind):
        return META

    async def get_orderbook(self, symbol, kind, depth):
        self.books += 1
        bid = 101 if kind == InstrumentType.PERP else 100
        return book(bid, str(D(bid) + D(".01")), self.depth, DUE + 10)


@pytest.mark.asyncio
async def test_replay_grouping_restart_frozen_book_and_empty_portfolio(tmp_path, monkeypatch):
    path = tmp_path / "review.db"
    log = ReviewLog(path)
    late = item(quote_ms=QUOTE + 100, decision="止盈候选", signal=True, block="", qty_base="1")
    log.record([late, item(), item(), item(hold_usdt=None), item(quote_ms=SETTLE)])
    assert not log.due(DUE - 1)
    snap = report(log, DUE - 1)
    assert snap["records"] == 2 and snap["pending"] == 1 and snap["next_ms"] == DUE
    market = Public()
    market.ready = False
    clock = [DUE + 100]
    monkeypatch.setattr("funding_arb.server.basis_review.now_ms", lambda: clock[0])
    await Reviewer(log, market).review(log.due(DUE)[0])
    assert market.books == 2 and report(log, DUE)["waiting"] == 1
    log = ReviewLog(path)
    clock[0] += DAY
    market.ready = True
    await Reviewer(log, market).review(log.due(clock[0])[0])
    assert market.books == 2 and not log.due(clock[0])
    log.record([late])
    result = report(log, clock[0])
    assert result["records"] == 2 and result["pending"] == 0
    assert result["first"]["total"] == result["signal"]["total"] == 1
    assert result["first"]["rows"][0]["block"] == "手动平仓优先"
    assert result["signal"]["rows"][0]["qty_base"] == "1"
    assert result["signal"]["rows"][0]["source"] == "book"
    assert result["first"]["rows"][0]["realized_rate"] == D("-.001")
    assert result["first"]["rows"][0]["edge_usdt"] == D("2.0994")
    save_snapshot(tmp_path / "snap", [], review=result)
    assert read_snapshot(tmp_path / "snap")["review"]["first"]["stats"][0]["hold"] == 1


@pytest.mark.asyncio
async def test_recover_past_deadline_exact_bars_and_legacy_rows(tmp_path, monkeypatch):
    market = Public()
    log = ReviewLog(tmp_path / "reviews")
    rows = [item(quote_ms=QUOTE + k, current_pct="0", noise_usdt=".04") for k in range(4)]
    for r in rows:
        for key in ("maker_bps", "taker_bps", "exit_spot", "exit_perp"):
            del r[key]
    log.record(rows, legacy=True)
    clock = DUE + DAY
    monkeypatch.setattr("funding_arb.server.basis_review.now_ms", lambda: clock)
    worker = Reviewer(log, market)
    market.confirmed = "0"
    await worker.review(log.due(clock)[0])
    assert report(log, clock)["first"]["total"] == 0
    market.confirmed = "1"
    market.offset = 1
    with pytest.raises(ValueError, match="收盘"):
        await worker.close("ALGO-USDT", DUE)
    market.offset = 0
    await worker.review(log.due(clock + DAY)[0])
    row = report(log, clock)["first"]["rows"][0]
    assert row["legacy"] and row["source"] == "bar" and market.books == 0
    assert row["edge_usdt"] == D("2.1")
    assert len(log.decisions(1)) == 4
    log.trim(clock + 31 * DAY)
    assert len(log.decisions(1)) == 1
    assert report(log, clock + 31 * DAY)["first"]["total"] == 0


@pytest.mark.asyncio
async def test_missing_depth_does_not_use_partial_or_future_price(tmp_path, monkeypatch):
    market = Public()
    log = ReviewLog(tmp_path / "reviews")
    log.record([item()])
    market.depth = "1"
    monkeypatch.setattr("funding_arb.server.basis_review.now_ms", lambda: DUE + 100)
    await Reviewer(log, market).review(log.due(DUE)[0])
    snap = report(log, DUE + 100)
    assert snap["waiting"] == 1 and "深度" in snap["pending_rows"][0]["issue"]
    assert snap["first"]["total"] == 0


@pytest.mark.asyncio
async def test_timeout_keeps_review_and_drops_live_quotes(tmp_path, monkeypatch):
    import asyncio

    from funding_arb.server import basis_monitor

    class Timeout:
        async def poll(self):
            raise TimeoutError

    async def stop(_):
        raise asyncio.CancelledError

    monkeypatch.setattr(basis_monitor.asyncio, "sleep", stop)
    monkeypatch.setattr(basis_monitor, "now_ms", lambda: QUOTE + 1000)
    path = tmp_path / "paper.db"
    log = ReviewLog(tmp_path / "reviews")
    log.record([item(quote_ms=QUOTE + i) for i in range(28)])
    with pytest.raises(asyncio.CancelledError):
        await basis_monitor.monitor(Timeout(), path, log)
    result = read_snapshot(path)
    assert result["rows"] == [] and result["error"]
    assert result["review"]["records"] == 28
    assert len(result["review"]["latest"]) == 25
    assert result["review"]["latest"][0]["quote_ms"] == QUOTE + 27
