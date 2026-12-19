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
    CandleBar,
    InstrumentMeta,
    OrderBookSnapshot,
    PremiumPoint,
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
    HOUR,
    Entry,
    calibrate,
    daily_carry_rates,
    simulate,
)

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


def check(direction=Dir.NEGATIVE, **overrides):
    neg = direction == Dir.NEGATIVE
    args = dict(
        direction=direction,
        entry=Entry(D(2), D(100), D(100), D("0.05")),
        stats=dict(historical_pct=D(0), best_7d_pct=D(1 if neg else -1)),
        spot=book("100", "100.01") if neg else book("99.99", "100"),
        perp=book("100.5", "100.6") if neg else book("99.4", "99.5"),
        meta=META,
        maker_bps=D(4),
        taker_bps=D(3),
        funding=D(0),
        borrow=D(0),
        now=NOW,
    )
    return simulate(**(args | overrides))


@pytest.mark.parametrize("direction,net", [(Dir.NEGATIVE, "0.7597"), (Dir.POSITIVE, "0.7603")])
def test_signed_exit_spread_fees_and_dynamic_target(direction, net):
    row = check(direction)
    assert row["hit"] and row["net_usdt"] == D(net) and row["days"] is None
    assert D("0.4") <= row["target_usdt"] < D("0.40001")
    assert (row["close_premium_pct"] > 0) == (direction == Dir.NEGATIVE)
    expensive = check(direction, funding=D(".002"))
    assert not expensive["hit"] and expensive["outside_history"]
    assert expensive["target_usdt"] >= 7 * expensive["daily_usdt"]
    assert check(direction, borrow=D(".002"))["target_usdt"] == row["target_usdt"]


def test_history_changes_gate_and_never_uses_incomplete_bars():
    points = tuple(
        PremiumPoint(i * HOUR, D(100), D(101), D(i - 900) / 10000) for i in range(832, 1001)
    )
    neg = calibrate(points, Dir.NEGATIVE, NOW)
    pos = calibrate(points, Dir.POSITIVE, NOW)
    assert neg["count_24h"] == 24 and neg["count_168h"] == 168
    assert neg["best_7d_pct"] == D(".99")
    assert neg["p_24h"] > pos["p_24h"] and neg["p_168h"] > pos["p_168h"]
    assert check(stats=neg)["close_premium_pct"] == neg["historical_pct"]
    assert not check(stats=neg)["hit"]
    with pytest.raises(ValueError, match="不足"):
        calibrate(points[-20:], Dir.POSITIVE, NOW)
    with pytest.raises(ValueError, match="过期"):
        calibrate(points[:-5], Dir.NEGATIVE, NOW)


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
    pair = dict(
        direction="negative",
        interval_hours="8",
        next_funding_ts_ms=NOW + HOUR,
        funding_rate="-.0001",
    )
    assert daily_carry_rates(pair, detail(), NOW) == (D(".0003"), D(".001"))
    with pytest.raises(ValueError, match="借币"):
        daily_carry_rates(pair, detail() | dict(borrow_rate_confirmed=False), NOW)
    assert daily_carry_rates(pair | dict(borrow_apr_pct="73"), detail(), NOW)[1] == D(".002")
    assert (
        daily_carry_rates(pair | dict(direction="positive", funding_rate=".0001"), detail(), NOW)[1]
        == 0
    )
    with pytest.raises(ValueError, match="结算"):
        daily_carry_rates(pair, detail(), NOW + HOUR)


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
        next_funding_ts_ms=now_ms() + HOUR,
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
        async def get_candles(self, symbol, **kw):
            return [
                CandleBar((now_ms() // HOUR - i) * HOUR, D(100), D(100), D(100), D(100), True)
                for i in range(1, 169)
            ]

        async def get_instrument_meta(self, *args):
            return META

        async def get_orderbook(self, symbol, inst_type, depth):
            return book(101 if inst_type == InstrumentType.PERP else 100, "101.01", 9999, now_ms())

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(reply), base_url="http://test"
    ) as client:
        observer = Observer(client, Market(), state)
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
