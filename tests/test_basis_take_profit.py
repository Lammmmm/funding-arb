"""Paper signals only. The fake market has no trade methods."""

import sqlite3
from dataclasses import replace
from decimal import Decimal as D

import httpx
import pytest
from test_managed_position_basis import order
from test_portfolio_pair_detail import _capture_history

from funding_arb.core.enums import ArbDirection as Dir
from funding_arb.core.enums import InstrumentType, VenueId
from funding_arb.core.types import (
    InstrumentMeta,
    OrderBookSnapshot,
    PriceLevel,
    now_ms,
)
from funding_arb.server.basis_monitor import (
    Observer,
    PublicReadOnly,
    audit_entry,
    blocked_pairs,
)
from funding_arb.storage.basis_paper import read_snapshot, save_snapshot, snapshot_path
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.basis_take_profit import (
    Entry,
    carry_rates,
    simulate,
)
from funding_arb.strategy.basis_window import BAR, DAY, HOUR, calibrate

NOW = 1000 * HOUR + 15_000
META = InstrumentMeta(
    VenueId.OKX, "ALGO-USDT", InstrumentType.SPOT, "ALGO", "USDT", D("0.01"), D("0.01"), D("1")
)


def book(bid, ask, size=2, ts=NOW):
    return OrderBookSnapshot(
        VenueId.OKX,
        "ALGO-USDT",
        (PriceLevel(D(bid), D(size)),),
        (PriceLevel(D(ask), D(size)),),
        ts_ms=ts,
    )


def forecast(favorable=True, change="-.001"):
    sample = dict(
        rank=D(80),
        samples=30,
        threshold_pct=D(".3"),
        favorable=favorable,
        rates={"50": D(change)} if change else {},
    )
    return dict(smooth=sample, raw=sample)


def pair_for(direction):
    return dict(
        direction=direction,
        funding_rate="0",
        interval_hours="8",
        next_funding_ts_ms=1003 * HOUR,
        borrow_available_base="20",
    )


def check(direction=Dir.NEGATIVE, **overrides):
    neg = direction == Dir.NEGATIVE
    args = dict(
        direction=direction,
        entry=Entry(D(2), D(100), D(100), D("0.05")),
        stats=forecast(),
        spot=book("100", "100.01") if neg else book("99.99", "100"),
        perp=book("100.5", "100.6") if neg else book("99.4", "99.5"),
        meta=META,
        maker_bps=D(4),
        taker_bps=D(3),
        pair=pair_for(direction),
        detail=dict(borrow_rate_confirmed=True, borrow_apr_pct="0"),
        now=NOW,
    )
    return simulate(**(args | overrides))


@pytest.mark.parametrize("direction,net", [(Dir.NEGATIVE, "0.7597"), (Dir.POSITIVE, "0.7603")])
def test_signed_exit_spread_fees_and_hold_value(direction, net):
    row = check(direction)
    assert row["hit"] and row["net_usdt"] == D(net)
    assert row["hold_usdt"] == D("-.2")
    assert row["scenarios"]["smooth"]["estimates"]["flat"]["outcomes"]["0"]["decision"] == "观望"
    rate = "-.002" if direction == Dir.NEGATIVE else ".002"
    better = check(direction, pair=pair_for(direction) | dict(funding_rate=rate, mark_price="100"))
    assert not better["hit"] and better["decision"] == "套利持有"
    assert better["hold_usdt"] == D(".2")


def test_no_stop_loss_noise_shortfall_and_cost_previews():
    loss = check(entry=Entry(D(2), D(100), D(101), D(".05")))
    assert not loss["hit"] and loss["decision"] == "退出观察"
    assert loss["hold_usdt"] == check()["hold_usdt"]
    assert check(stats=forecast(False))["decision"] == "未到有利区间"
    assert check(stats=forecast(change=None))["decision"] == "样本不足"
    assert check(stats=forecast(change=".001"))["decision"] == "等待回归"
    row = check(stats=forecast(change="-.0002"))
    assert row["decision"] == "观望" and not row["hit"]
    assert row["scenarios"]["raw"]["estimates"]["50"]["outcomes"]["2"]["decision"] == "止盈候选"
    no_borrow = pair_for(Dir.NEGATIVE) | dict(borrow_available_base="0")
    blocked = check(stats=forecast(change="-.0005"), pair=no_borrow)
    assert blocked["inventory"] == "暂无可借" and blocked["reserve_usdt"] == D(".14")
    assert not blocked["hit"]


def test_matching_windows_are_causal_directional_and_require_current_data():
    cut = 80 * DAY
    spot = {t: D(100) for t in range(cut - 68 * DAY, cut + BAR, BAR)}
    perp = spot.copy()
    times = list(range(cut - 62 * DAY, cut + 1, 8 * HOUR))
    for t in times:
        if t + BAR <= cut:
            perp[t + BAR] = D(101)

    def model(direction=Dir.NEGATIVE):
        return calibrate(spot, perp, times, direction, cut, cut + 3 * HOUR, 8 * HOUR)

    # Use a cut five hours after the previous 8h settlement.
    cut -= 3 * HOUR
    stats = model()
    assert stats["smooth"]["samples"] == 180
    assert stats["smooth"]["rates"]["50"] == D(".01")
    assert model(Dir.POSITIVE)["raw"]["rates"]["50"] == D("-.01")
    perp[cut + BAR] = D(1000)
    assert model() == stats
    del perp[cut - BAR]
    with pytest.raises(ValueError, match="不完整"):
        model()
    del perp[cut]
    with pytest.raises(ValueError, match="收盘价"):
        model()


def test_unknown_or_changed_settlement_interval_is_not_extrapolated():
    cut = 80 * DAY
    prices = {t: D(100) for t in range(cut - 68 * DAY, cut + BAR, BAR)}
    times = list(range(cut - 61 * DAY, cut + 1, 4 * HOUR))
    stats = calibrate(prices, prices, times, Dir.NEGATIVE, cut, cut + 8 * HOUR, 8 * HOUR)
    assert stats["smooth"]["samples"] == 0 and not stats["smooth"]["rates"]
    with pytest.raises(ValueError, match="结算周期"):
        calibrate(prices, prices, times[:-1], Dir.NEGATIVE, cut, cut + 8 * HOUR, 8 * HOUR)


def test_reject_stale_skewed_or_insufficient_books_and_consume_depth():
    perp = book("100.5", "100.6", size=1)
    with pytest.raises(ValueError, match="深度"):
        check(perp=perp)
    with pytest.raises(ValueError, match="实时盘口"):
        check(perp=replace(perp, ts_ms=NOW - 3001))
    with pytest.raises(ValueError, match="时间差"):
        check(perp=replace(perp, ts_ms=NOW - 1200))
    assert not check(perp=replace(perp, bids=perp.bids + (PriceLevel(D(100), D(1)),)))["hit"]


def detail():
    return dict(
        windows=[
            dict(
                window_days=n,
                covered_days=str(n),
                settlement_count=3 * n,
                directional_cumulative_rate_pct=str(D(".03") * n),
            )
            for n in (1, 3)
        ],
        borrow_rate_confirmed=True,
        borrow_apr_pct="36.5",
        fee_source="account",
        fee_rates_spot_maker_bps="4",
        fee_rates_swap_taker_bps="3",
        direction="negative",
        perp_symbol="ALGO-USDT-SWAP",
        ts_ms=now_ms(),
    )


def test_funding_and_borrow_direction_missing_is_not_zero():
    pair = pair_for(Dir.NEGATIVE) | dict(funding_rate="-.0001")
    rates = carry_rates(pair, detail(), NOW)
    assert rates["interest_hours"] == 3 and rates["horizon_ms"] == 1003 * HOUR + BAR
    assert rates["funding"] == D(".0001") and rates["borrow"] == D(".000125")
    assert carry_rates(pair, detail(), 1002 * HOUR)["interest_hours"] == 1
    with pytest.raises(ValueError, match="借币"):
        carry_rates(pair, detail() | dict(borrow_rate_confirmed=False), NOW)
    assert carry_rates(pair | dict(borrow_apr_pct="73"), detail(), NOW)["borrow"] == D(".00025")
    positive = carry_rates(pair | dict(direction="positive"), detail(), NOW)
    assert positive["funding"] == D("-.0001") and positive["borrow"] == 0
    with pytest.raises(ValueError, match="结算"):
        carry_rates(pair, detail(), 1003 * HOUR)


def test_inventory_nets_base_fee_deduplicates_and_scales_after_reduction():
    pair = dict(
        base_ccy="ALGO", spot_base="20", perp_base="-20", spot_price="101", perp_price="100"
    )
    a, b = order("spot", "buy", "10", "100"), order("perp", "sell", "10", "101")
    a.order.fee_ccy, a.order.fee_paid = "ALGO", D("0.1")
    b.order.fee_ccy, b.order.fee_paid = "USDT", D(1)
    close = order("perp", "buy", "5", "102", ts=2)
    entry = audit_entry(pair, [a, b, b, close], Dir.POSITIVE)
    assert entry.qty == D(5) and entry.fee_per_base == D(10) / D("9.9") + D("0.1")
    with pytest.raises(ValueError, match="待核实"):
        audit_entry(pair, [a, replace(b, submission_unknown=True)], Dir.POSITIVE)
    with pytest.raises(ValueError, match="缺少"):
        audit_entry(pair, [a], Dir.POSITIVE)


def test_signal_persist_once_per_cycle_stale_read_fails_closed(tmp_path, monkeypatch):
    path = snapshot_path(tmp_path / "state.sqlite3")
    assert read_snapshot(path)["error"]
    row = dict(cycle="one", signal=True, quote_ms=now_ms())
    save_snapshot(path, [row])
    save_snapshot(
        path, [row | dict(quote_ms=row["quote_ms"] + 1), row | dict(cycle="two", signal=False)]
    )
    snap = read_snapshot(path)
    assert len(snap["recent"]) == 1 and snap["rows"][0]["first_signal_ms"] == row["quote_ms"]
    assert snap["rows"][1]["first_signal_ms"] is None
    monkeypatch.setattr("funding_arb.storage.basis_paper.now_ms", lambda: snap["ts_ms"] + 45001)
    assert read_snapshot(path)["rows"] == []


@pytest.mark.asyncio
async def test_trade_routes_blocked_before_network():
    async with httpx.AsyncClient(transport=PublicReadOnly()) as client:
        with pytest.raises(RuntimeError, match="只允许"):
            await client.post("https://www.okx.com/api/v5/trade/order")
        with pytest.raises(RuntimeError, match="只允许"):
            await client.get("https://www.okx.com/api/v5/account/balance")
    assert "ALGO" in blocked_pairs([], [dict(ccy="ALGO", has_unknown_orders=True)])


@pytest.mark.asyncio
async def test_poll_capture_read_only_manual_priority_and_independent_pairs(tmp_path):
    state = tmp_path / "state.sqlite3"
    store = SqliteStateStore(state)
    await store.initialize()
    await store.close()
    ro = SqliteStateStore.read_only(state)
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        ro._require_conn().execute("DELETE FROM orders")
    await ro.close()
    capture = MarketSnipeStore(state.with_suffix(".market-snipe.sqlite3"))
    await capture.initialize()
    opened = now_ms() - HOUR
    await _capture_history(capture, opened=opened, spot_price="100", perp_price="99")
    capture.close_writer()
    active = []
    pair = dict(
        base_ccy="ALGO",
        direction="negative",
        position_status="paired",
        delta_warning=False,
        position_created_ts_ms=opened,
        spot_symbol="ALGO-USDT",
        perp_symbol="ALGO-USDT-SWAP",
        spot_base="-6000",
        perp_base="6000",
        spot_price="100",
        perp_price="101",
        interval_hours="8",
        next_funding_ts_ms=(now_ms() // HOUR + 2) * HOUR,
        borrow_available_base="9999",
        funding_rate="-.0001",
    )
    unknown = pair | dict(base_ccy="ALT", spot_symbol="ALT-USDT", perp_symbol="ALT-USDT-SWAP")

    def reply(request):
        assert request.method == "GET"
        return httpx.Response(
            200,
            json={
                "/api/portfolio": dict(
                    venue="okx", simulated=False, ts_ms=now_ms(), pairs=[pair, unknown]
                ),
                "/api/tasks": active,
                "/api/v2/market-snipe/tasks": [
                    dict(
                        ccy="ALGO",
                        has_unknown_orders=False,
                        task_id="capture",
                        in_flight_hedge_base="0",
                        status="completed",
                        spot_filled_base="5000",
                        perp_filled_base="5000",
                    )
                ],
                "/api/opportunity/detail": detail(),
            }[request.url.path],
        )

    class Market:
        async def get_instrument_meta(self, *args):
            return META

        async def get_orderbook(self, symbol, inst_type, depth):
            return book(101 if inst_type == InstrumentType.PERP else 100, "101.01", 9999, now_ms())

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(reply), base_url="http://test"
    ) as client:
        observer = Observer(client, Market(), state)
        observer.history.get = lambda p, d: forecast()
        row, missing = await observer.poll()
        assert row["signal"] and row["qty_base"] == D(5000)
        assert not missing["signal"] and "缺少" in missing["status"]
        active.append(dict(is_active=True, spot_symbol="ALGO-USDT", action="close"))
        row, _ = await observer.poll()
        assert row["hit"] and not row["signal"] and row["status"] == "手动平仓优先"
        pair["position_status"] = "single_leg"
        assert not (await observer.poll())[0]["signal"]


def test_simulation_panel_uses_protected_portfolio_read(tmp_path):
    from fastapi.testclient import TestClient

    from funding_arb.config import ExchangeCredentials
    from funding_arb.core.enums import Environment
    from funding_arb.server.app import create_app

    state = tmp_path / "positions.sqlite3"
    save_snapshot(snapshot_path(state), [dict(cycle="x", base_ccy="ALGO", signal=False)])
    app = create_app(
        venue=VenueId.OKX,
        server_env=Environment.LIVE,
        db_path=state,
        dashboard_token="test",
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=False),
    )
    with TestClient(app) as client:
        assert client.get("/api/portfolio").status_code == 401
        result = client.get("/api/portfolio", headers={"X-Dashboard-Token": "test"})
        snap = result.json()["basis_monitor"]
        assert snap["mode"] == "paper" and snap["rows"][0]["base_ccy"] == "ALGO"
        assert "基差回归止盈" in client.get("/").text


def test_main_source_of_edge_and_reentry_reserve_only_affects_exit():
    pair = pair_for(Dir.NEGATIVE) | dict(
        funding_rate="-.0001", borrow_available_base="0", mark_price="100"
    )
    row = check(pair=pair, stats=forecast(change=".0003"))
    assert row["noise_usdt"] < row["hold_usdt"] < row["buffer_usdt"]
    assert row["decision"] == "等待回归"
    assert (
        check(pair=pair | dict(funding_rate="-.0004"), stats=forecast(change=".0001"))["decision"]
        == "套利持有"
    )


@pytest.mark.asyncio
async def test_public_cache_confirmed_close_times_and_incremental_refresh(tmp_path):
    from funding_arb.server.basis_history import WindowHistory

    calls = []
    cut = 80 * DAY

    class Market:
        async def get(self, path, params, auth):
            assert not auth and path == "/api/v5/market/history-candles"
            calls.append(int(params["after"]))
            if int(params["after"]) < cut:
                return []
            return [
                [str(t), "1", "3", "1", "2", "0", "0", "0", str(int(confirmed))]
                for t, confirmed in ((cut, False), (cut - BAR, True), (cut - 2 * BAR, True))
            ]

    market = Market()
    market.http = market
    cache = WindowHistory(market, tmp_path)
    assert await cache.candles("ABC", cut) == {cut: D(2), cut - BAR: D(2)}
    calls.clear()
    assert await cache.candles("ABC", cut + BAR) == {cut: D(2), cut - BAR: D(2)}
    assert calls[0] == cut + BAR
