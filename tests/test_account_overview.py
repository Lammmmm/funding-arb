"""Tests for accurate USDT account valuation, yesterday PnL, last 4H, and next 4H overview."""

import asyncio
import calendar
from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, InstrumentType, LegRole, LegType, OrderSide, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import BorrowRateSnapshot, FillEvent, InstrumentMeta
from funding_arb.gateways.okx.ws_manager import OkxWsManager
from funding_arb.monitor.alerts_v2 import previous_beijing_day_window
from funding_arb.server.account_overview import (
    AccountOverviewLiveService,
    _format_4h_window_label,
    collect_account_overview,
    four_hour_windows,
)
from funding_arb.server.app import create_app
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.storage.state_store import SqliteStateStore

D = Decimal


def bjt_ms(date_time: str) -> int:
    return calendar.timegm(datetime.fromisoformat(date_time).timetuple()) * 1000 - 28_800_000


def _make_fill(
    fid: str,
    *,
    symbol: str = "SOL-USDT",
    fee: str = "1",
    fee_ccy: str = "USDT",
    ts: int,
    perp: bool = False,
) -> FillEvent:
    return FillEvent(
        fill_id=fid,
        client_order_id="client-" + fid + ("p" if perp else "s"),
        exchange_order_id="order-" + fid,
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=InstrumentType.PERP if perp else InstrumentType.SPOT,
        leg_type=LegType.PERP if perp else LegType.SPOT,
        leg_role=LegRole.TAKER if perp else LegRole.MAKER,
        side=OrderSide.BUY if perp else OrderSide.SELL,
        fill_price=D("100"),
        fill_qty_base=D("2"),
        fee=D(fee),
        fee_ccy=fee_ccy,
        is_maker=not perp,
        ts_ms=ts,
    )


class _FakePortfolio:
    def __init__(self, pairs, *, balances=None, borrow_map=None, gateway=None):
        self._gateway_lock = asyncio.Lock()
        self.snapshot = SimpleNamespace(
            venue="okx",
            warning=None,
            pairs=pairs,
            account_health=SimpleNamespace(
                total_equity_usd="20010.00",
                margin_ratio="7.36",
                unrealized_pnl_usd="12.50",
                credentials_configured=True,
            ),
            capital_monitor=SimpleNamespace(
                safety_level="safe",
                safety_label="安全 · 可继续套利",
            ),
        )
        self._cached_raw_account = (0.0, self.snapshot.account_health, balances or {}, [])
        self._cached_borrow_map = borrow_map or {}
        self.gateway = gateway
        self.get_portfolio_snapshot = AsyncMock(return_value=self.snapshot)

    def _has_credentials(self) -> bool:
        return True

    async def _get_gateway(self):
        return self.gateway


def test_four_hour_windows_and_midnight_label():
    # Normal daytime 10:30 BJT -> last 04:00-08:00, curr 08:00-12:00
    ref_day = bjt_ms("2026-12-15 10:30:00")
    prev_w, curr_w = four_hour_windows(ref_day)
    assert prev_w == (bjt_ms("2026-12-15 04:00:00"), bjt_ms("2026-12-15 08:00:00"))
    assert curr_w == (bjt_ms("2026-12-15 08:00:00"), bjt_ms("2026-12-15 12:00:00"))
    assert _format_4h_window_label(prev_w[0], prev_w[1], ref_day) == "04:00 - 08:00"
    assert _format_4h_window_label(curr_w[0], curr_w[1], ref_day) == "08:00 - 12:00"

    # Exact 4H boundary 08:00:00 -> belongs to 08:00-12:00 as current
    ref_exact = bjt_ms("2026-12-15 08:00:00")
    prev_e, curr_e = four_hour_windows(ref_exact)
    assert prev_e == (bjt_ms("2026-12-15 04:00:00"), bjt_ms("2026-12-15 08:00:00"))
    assert curr_e == (bjt_ms("2026-12-15 08:00:00"), bjt_ms("2026-12-15 12:00:00"))

    # Midnight crossover 01:30 BJT -> last is yesterday 20:00 - today 00:00
    ref_night = bjt_ms("2026-12-15 01:30:00")
    prev_n, curr_n = four_hour_windows(ref_night)
    assert prev_n == (bjt_ms("2026-12-14 20:00:00"), bjt_ms("2026-12-15 00:00:00"))
    assert curr_n == (bjt_ms("2026-12-15 00:00:00"), bjt_ms("2026-12-15 04:00:00"))
    assert _format_4h_window_label(prev_n[0], prev_n[1], ref_night) == "昨日 20:00 - 今日 00:00"
    assert _format_4h_window_label(curr_n[0], curr_n[1], ref_night) == "00:00 - 04:00"


@pytest.mark.asyncio
async def test_accurate_usdt_valuation_and_asset_valuation_fallback():
    ref = bjt_ms("2026-12-15 10:30:00")

    class _Gateway:
        async def get_usdt_usd_rate(self):
            return D("1.0005")

        async def get_asset_valuation_usdt(self):
            return {
                "totalBal": "20500.00",
                "details": {"trading": "20000.00", "funding": "300.00", "earn": "200.00"},
            }

        async def get_account_bills(self, kind, **kwargs):
            return []

    pf = _FakePortfolio([], gateway=_Gateway())
    res = await collect_account_overview(pf, ref_ts_ms=ref)
    val = res["valuation"]
    # 20010.00 / 1.0005 = 20000.00
    assert val["trading_equity_usdt"] == "20000.00"
    assert val["funding_account_usdt"] == "300.00"
    assert val["earn_account_usdt"] == "200.00"
    assert val["total_usdt"] == "20500.00"
    assert val["usdt_usd_rate"] == "1.0005"
    assert val["valuation_scope"] == "all_accounts"

    # Fallback when asset-valuation fails
    class _GatewayNoAsset(_Gateway):
        async def get_asset_valuation_usdt(self):
            raise RuntimeError("permission denied")

    pf_fallback = _FakePortfolio([], gateway=_GatewayNoAsset())
    res_fb = await collect_account_overview(pf_fallback, ref_ts_ms=ref)
    assert res_fb["valuation"]["trading_equity_usdt"] == "20000.00"
    assert res_fb["valuation"]["total_usdt"] == "20000.00"
    assert res_fb["valuation"]["valuation_scope"] == "trading_only"
    assert any("全账户资产估值未获取" in w for w in res_fb["warnings"])


@pytest.mark.asyncio
async def test_yesterday_all_coins_closed_ticker_interest_signs_and_fee_dedup(tmp_path):
    ref = bjt_ms("2026-12-15 10:30:00")
    y_start, y_end = previous_beijing_day_window(ref)

    sol_pair = SimpleNamespace(
        base_ccy="SOL",
        direction="negative",
        spot_price="100",
        mark_price="100",
        perp_price="100.2",
        perp_base="10",
        spot_liability_base="10",
        arb_notional_usdt="1000.00",
        interval_hours="4",
        funding_rate="-0.0004",
        predicted_rate="-0.0003",
        funding_rate_pct="-0.0400",
        borrow_apr_pct="8.76",
        next_funding_ts_ms=bjt_ms("2026-12-15 12:00:00"),
    )

    class _Gateway:
        async def get_usdt_usd_rate(self):
            return D("1")

        async def get_asset_valuation_usdt(self):
            return None

        async def get_ticker(self, symbol, inst_type=InstrumentType.SPOT):
            if symbol == "ADA-USDT":
                return SimpleNamespace(ref_price=D("0.5"))
            return None

        async def get_account_bills(self, kind, **kwargs):
            if kind == "8":
                return [
                    {"billId": "f1", "ts": str(y_start + 1000), "instId": "SOL-USDT-SWAP", "ccy": "USDT", "pnl": "12"},
                    {"billId": "f2", "ts": str(y_end - 1000), "instId": "ADA-USDT-SWAP", "ccy": "USDT", "pnl": "3"},
                    {"billId": "f-out", "ts": str(y_start - 1), "instId": "SOL-USDT-SWAP", "ccy": "USDT", "pnl": "999"},
                ]
            return [
                # balChg negative = normal cost (0.02 * 100 = 2.00)
                {"billId": "i1", "ts": str(y_start + 3_600_000), "ccy": "SOL", "balChg": "-0.02"},
                # balChg positive = interest refund (-0.01 * 100 = -1.00)
                {"billId": "i2", "ts": str(y_start + 7_200_000), "ccy": "SOL", "balChg": "0.01"},
                # interest-only fallback on closed ADA coin (2 * 0.5 = 1.00)
                {"billId": "i3", "ts": str(y_start + 10_800_000), "ccy": "ADA", "interest": "2"},
            ]

    store = SqliteStateStore(tmp_path / "trades.sqlite3")
    market = MarketSnipeStore(tmp_path / "market.sqlite3")
    await store.initialize()
    await market.initialize()
    f_dup = _make_fill("dup1", fee="1.5", ts=y_start + 5000)
    f_ada = _make_fill("ada1", symbol="ADA-USDT", fee="0.5", ts=y_start + 6000)
    try:
        await store.save_fill("t1", f_dup)
        for f in (f_dup, f_ada):
            await market.put(
                "fills",
                "t1",
                dict(task_id="t1", fill=asdict(f)),
                "|".join(map(str, f.dedup_key)),
            )
        pf = _FakePortfolio([sol_pair], gateway=_Gateway())
        res = await collect_account_overview(
            pf, state_store=store, market_snipe_store=market, ref_ts_ms=ref
        )
    finally:
        await store.close()

    yday = res["yesterday"]
    assert yday["date"] == "2026-12-14"
    assert yday["funding_usdt"] == "15.0000"
    assert yday["interest_usdt"] == "2.0000"  # (2 - 1) + 1
    assert yday["net_pnl_usdt"] == "13.0000"
    assert yday["trading_fee_usdt"] == "2.0000"  # 1.5 + 0.5 deduplicated
    assert yday["net_after_fees_usdt"] == "11.0000"
    by_ccy = {c["base_ccy"]: c for c in yday["coins"]}
    assert set(by_ccy) == {"SOL", "ADA"}
    assert by_ccy["SOL"]["is_active_position"] is True
    assert by_ccy["ADA"]["is_active_position"] is False
    assert by_ccy["SOL"]["net_pnl_usdt"] == "11.0000"
    assert by_ccy["ADA"]["net_pnl_usdt"] == "2.0000"


@pytest.mark.asyncio
async def test_last_4h_grace_window_and_next_4h_estimates():
    # Ref time: 09:30 BJT -> prev 4H = 04:00-08:00, curr 4H = 08:00-12:00
    ref = bjt_ms("2026-12-15 09:30:00")

    # SOL: 4H interval, next settle at 12:00, funding_rate = -0.0005, perp_base = 10, price = 100 -> +0.50 USDT
    # Borrow liab = 10, hourly_rate = 0.0001, 09:00 interest already billed (0.10), remaining ticks 10:00, 11:00, 12:00 -> 3 * 0.10 = 0.30
    sol_pair = SimpleNamespace(
        base_ccy="SOL",
        direction="negative",
        spot_price="100",
        mark_price="100",
        perp_price="100",
        perp_base="10",
        spot_liability_base="10",
        arb_notional_usdt="1000.00",
        interval_hours="4",
        funding_rate="-0.0005",
        predicted_rate="-0.0004",
        funding_rate_pct="-0.0500",
        borrow_apr_pct="87.60",
        next_funding_ts_ms=bjt_ms("2026-12-15 12:00:00"),
    )
    # BTC: 8H interval, next settle at 16:00 (after curr 4H end 12:00!), perp_base = -0.1, price = 50000, rate = 0.0001 -> deferred +0.50 USDT
    btc_pair = SimpleNamespace(
        base_ccy="BTC",
        direction="positive",
        spot_price="50000",
        mark_price="50000",
        perp_price="50000",
        perp_base="-0.1",
        spot_liability_base="0",
        arb_notional_usdt="5000.00",
        interval_hours="8",
        funding_rate="0.0001",
        predicted_rate="0.0001",
        funding_rate_pct="0.0100",
        borrow_apr_pct="0.00",
        next_funding_ts_ms=bjt_ms("2026-12-15 16:00:00"),
    )
    # DOGE: 1H interval, settled at 09:00 (+0.20), upcoming 10:00 (current rate -0.001 * 1000 = 1.00),
    # 11:00 & 12:00 (predicted rate -0.0005 * 1000 = 0.50 each) -> total 0.20 + 1.00 + 0.50 + 0.50 = 2.20
    doge_pair = SimpleNamespace(
        base_ccy="DOGE",
        direction="negative",
        spot_price="0.1",
        mark_price="0.1",
        perp_price="0.1",
        perp_base="10000",
        spot_liability_base="0",
        arb_notional_usdt="1000.00",
        interval_hours="1",
        funding_rate="-0.001",
        predicted_rate="-0.0005",
        funding_rate_pct="-0.1000",
        borrow_apr_pct="0.00",
        next_funding_ts_ms=bjt_ms("2026-12-15 10:00:00"),
    )

    class _Gateway:
        async def get_usdt_usd_rate(self):
            return D("1")

        async def get_asset_valuation_usdt(self):
            return None

        async def get_account_bills(self, kind, **kwargs):
            if kind == "8":
                return [
                    # 04:00:05 belongs to 00:00-04:00 (excluded from 04:00-08:00)
                    {"billId": "f-0400", "ts": str(bjt_ms("2026-12-15 04:00:05")), "instId": "SOL-USDT-SWAP", "ccy": "USDT", "pnl": "99"},
                    # 08:00:05 belongs to 04:00-08:00 (included in last_4h)
                    {"billId": "f-0800", "ts": str(bjt_ms("2026-12-15 08:00:05")), "instId": "SOL-USDT-SWAP", "ccy": "USDT", "pnl": "1.25"},
                    # 09:00:03 DOGE 1H already settled in curr_4h
                    {"billId": "f-0900", "ts": str(bjt_ms("2026-12-15 09:00:03")), "instId": "DOGE-USDT-SWAP", "ccy": "USDT", "pnl": "0.20"},
                ]
            return [
                # 04:00:05 excluded from 04:00-08:00
                {"billId": "i-0400", "ts": str(bjt_ms("2026-12-15 04:00:05")), "ccy": "SOL", "balChg": "-50"},
                # 05:00, 06:00, 07:00, 08:00:05 included in 04:00-08:00 (0.001 * 4 = 0.004 SOL = 0.40 USDT)
                {"billId": "i-0500", "ts": str(bjt_ms("2026-12-15 05:00:01")), "ccy": "SOL", "balChg": "-0.001"},
                {"billId": "i-0600", "ts": str(bjt_ms("2026-12-15 06:00:01")), "ccy": "SOL", "balChg": "-0.001"},
                {"billId": "i-0700", "ts": str(bjt_ms("2026-12-15 07:00:01")), "ccy": "SOL", "balChg": "-0.001"},
                {"billId": "i-0800", "ts": str(bjt_ms("2026-12-15 08:00:05")), "ccy": "SOL", "balChg": "-0.001"},
                # 09:00:02 SOL already billed in curr_4h (0.001 SOL = 0.10 USDT)
                {"billId": "i-0900", "ts": str(bjt_ms("2026-12-15 09:00:02")), "ccy": "SOL", "balChg": "-0.001"},
            ]

    borrow_map = {
        "SOL": BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy="SOL",
            hourly_rate=D("0.0001"),
            max_borrowable=D("1000"),
        )
    }
    pf = _FakePortfolio([sol_pair, btc_pair, doge_pair], borrow_map=borrow_map, gateway=_Gateway())
    res = await collect_account_overview(pf, ref_ts_ms=ref)

    l4 = res["last_4h"]
    assert l4["window_label"] == "04:00 - 08:00"
    assert l4["funding_usdt"] == "1.2500"
    assert l4["interest_usdt"] == "0.4000"
    assert l4["net_pnl_usdt"] == "0.8500"

    n4 = res["next_4h"]
    assert n4["window_label"] == "08:00 - 12:00"
    assert n4["settle_ts_ms"] == bjt_ms("2026-12-15 12:00:00")
    assert n4["deferred_8h_count"] == 1
    assert n4["deferred_next_funding_usdt"] == "0.5000"

    by_ccy = {c["base_ccy"]: c for c in n4["coins"]}
    assert by_ccy["SOL"]["funding_usdt"] == "0.5000"
    assert by_ccy["SOL"]["interest_usdt"] == "0.4000"  # 0.10 realized + 3 * 0.10 remaining
    assert by_ccy["SOL"]["remaining_interest_hours"] == 3
    assert by_ccy["DOGE"]["funding_usdt"] == "2.2000"
    assert by_ccy["BTC"]["funding_usdt"] == "0.0000"
    assert by_ccy["BTC"]["settles_in_window"] is False
    assert by_ccy["BTC"]["next_settlement_est_usdt"] == "0.5000"
    assert n4["funding_usdt"] == "2.7000"
    assert n4["interest_usdt"] == "0.4000"
    assert n4["net_pnl_usdt"] == "2.3000"


def test_account_overview_endpoint_auth_and_refactored_html(tmp_path, monkeypatch):
    async def _fake_overview(*args, **kwargs):
        return {
            "venue": "okx",
            "credentials_configured": True,
            "generated_ts_ms": bjt_ms("2026-12-15 10:30:00"),
            "warnings": [],
            "valuation": {"total_usdt": "20500.00", "safety_level": "safe", "safety_label": "安全"},
            "yesterday": {"date": "2026-12-14", "funding_usdt": "15.0000", "interest_usdt": "2.0000", "net_pnl_usdt": "13.0000", "coins": []},
            "last_4h": {"window_label": "04:00 - 08:00", "funding_usdt": "1.2500", "interest_usdt": "0.4000", "net_pnl_usdt": "0.8500", "coins": []},
            "next_4h": {"window_label": "08:00 - 12:00", "settle_ts_ms": bjt_ms("2026-12-15 12:00:00"), "funding_usdt": "2.7000", "interest_usdt": "0.4000", "net_pnl_usdt": "2.3000", "deferred_8h_count": 0, "coins": []},
        }

    monkeypatch.setattr("funding_arb.server.app.collect_account_overview", _fake_overview)
    app = create_app(
        venue=VenueId.OKX,
        db_path=tmp_path / "overview.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=True),
        dashboard_token="secret-tok",
        risk_alert_enabled=False,
    )
    with TestClient(app) as client:
        assert client.get("/api/account/overview").status_code == 401
        resp = client.get("/api/account/overview", headers={"X-Dashboard-Token": "secret-tok"})
        assert resp.status_code == 200
        assert resp.json()["valuation"]["total_usdt"] == "20500.00"

        html = client.get("/?token=secret-tok").text
        assert 'id="account-overview-valuation"' in html
        assert 'id="account-overview-yesterday"' in html
        assert 'id="account-overview-last4h"' in html
        assert 'id="account-overview-next4h"' in html
        assert 'id="leverage-advanced-tools"' in html
        assert 'id="capital-monitor-panel"' in html


@pytest.mark.asyncio
async def test_okx_ws_manager_dispatches_public_overview_channels():
    ws = OkxWsManager(
        credentials=ExchangeCredentials("", "", "", simulated=True),
        event_bus=AsyncEventBus(),
    )
    got_idx, got_fund, got_mark = [], [], []
    ws.set_market_callbacks(
        on_index_ticker=got_idx.append,
        on_funding_rate=got_fund.append,
        on_mark_price=got_mark.append,
    )
    await ws.handle_public_message(json.dumps({
        "arg": {"channel": "index-tickers", "instId": "USDT-USD"},
        "data": [{"instId": "USDT-USD", "idxPx": "0.9995"}],
    }))
    await ws.handle_public_message(json.dumps({
        "arg": {"channel": "funding-rate", "instId": "SOL-USDT-SWAP"},
        "data": [{"instId": "SOL-USDT-SWAP", "fundingRate": "-0.0005", "fundingTime": "1797307200000"}],
    }))
    await ws.handle_public_message(json.dumps({
        "arg": {"channel": "mark-price", "instId": "SOL-USDT-SWAP"},
        "data": [{"instId": "SOL-USDT-SWAP", "markPx": "105.00"}],
    }))
    assert got_idx == [{"instId": "USDT-USD", "idxPx": "0.9995"}]
    assert got_fund[0]["fundingRate"] == "-0.0005"
    assert got_mark[0]["markPx"] == "105.00"


@pytest.mark.asyncio
async def test_account_overview_live_service_ws_updates_without_extra_rest(monkeypatch):
    ref_ms = bjt_ms("2026-12-15 09:30:00")
    monkeypatch.setattr("funding_arb.server.account_overview.now_ms", lambda: ref_ms)

    sol_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="SOL-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="SOL",
        quote_ccy="USDT",
        tick_size=D("0.01"),
        lot_size=D("1"),
        min_size=D("1"),
        contract_val=D("1"),
    )
    sol_pair = SimpleNamespace(
        base_ccy="SOL",
        perp_symbol="SOL-USDT-SWAP",
        direction="negative",
        spot_base="-10",
        spot_price="100",
        mark_price="100",
        perp_price="100",
        perp_base="10",
        spot_liability_base="10",
        arb_notional_usdt="1000.00",
        interval_hours="4",
        funding_rate="-0.0005",
        predicted_rate="-0.0004",
        funding_rate_pct="-0.0500",
        borrow_apr_pct="87.60",
        next_funding_ts_ms=bjt_ms("2026-12-15 12:00:00"),
    )

    class _FakeWs:
        def __init__(self):
            self._on_account_push = None
            self.on_account = None
            self.on_positions = None
            self.on_index_ticker = None
            self.on_funding_rate = None
            self.on_mark_price = None
            self.subs = []

        def set_account_callbacks(self, *, on_account=None, on_positions=None):
            self.on_account = on_account
            self.on_positions = on_positions
            self._on_account_push = on_account

        def set_market_callbacks(self, *, on_index_ticker=None, on_funding_rate=None, on_mark_price=None):
            self.on_index_ticker = on_index_ticker
            self.on_funding_rate = on_funding_rate
            self.on_mark_price = on_mark_price

        async def subscribe_account_and_positions(self):
            self.subs.append("account_positions")

        async def subscribe_index_tickers(self, inst_ids):
            self.subs.append(("index-tickers", tuple(inst_ids)))

        async def subscribe_funding_and_mark(self, perps):
            self.subs.append(("funding_mark", tuple(perps)))

    class _Gateway:
        def __init__(self):
            self.ws = _FakeWs()
            self._meta_cache = {("SOL-USDT-SWAP", InstrumentType.PERP): sol_meta}
            self.base_account_calls = 0
            self.bill_calls = 0

        def _on_ws_account_push(self, row):
            self.base_account_calls += 1

        async def get_usdt_usd_rate(self):
            return D("1")

        async def get_asset_valuation_usdt(self):
            return {"totalBal": "20000.00", "details": {"trading": "20000.00", "funding": "100.00"}}

        async def get_account_bills(self, kind, **kwargs):
            self.bill_calls += 1
            return []

    gw = _Gateway()
    borrow_map = {
        "SOL": BorrowRateSnapshot(
            venue=VenueId.OKX, ccy="SOL", hourly_rate=D("0.0001"), max_borrowable=D("1000")
        )
    }
    pf = _FakePortfolio([sol_pair], borrow_map=borrow_map, gateway=gw)
    notified = 0

    def _on_upd():
        nonlocal notified
        notified += 1

    svc = AccountOverviewLiveService(pf, on_update=_on_upd)
    initial = await svc.refresh_now(force_bills=True)
    assert initial["stream_mode"] == "rest"
    assert initial["valuation"]["total_usdt"] == "20110.00"
    assert pf.get_portfolio_snapshot.call_count == 1
    assert gw.bill_calls == 2

    await svc._attach_ws()
    rev_after_attach, snap = svc.get_latest()
    assert snap["stream_mode"] == "ws"
    assert ("index-tickers", ("USDT-USD",)) in gw.ws.subs
    assert ("funding_mark", ("SOL-USDT-SWAP",)) in gw.ws.subs

    # Push live WS updates: account equity 20200, USDT/USD 0.999, SOL pos 20, markPx 110, funding -0.001
    gw.ws.on_account({
        "totalEq": "20200",
        "mgnRatio": "8.00",
        "upl": "55.00",
        "details": [
            {"ccy": "USDT", "cashBal": "20000", "liab": "0", "interest": "0", "eqUsd": "20000"},
            {"ccy": "SOL", "cashBal": "0", "liab": "10", "interest": "0.02", "eq": "-10", "eqUsd": "-1100"},
        ],
    })
    assert gw.base_account_calls == 1  # chained original callback preserved!
    gw.ws.on_index_ticker({"instId": "USDT-USD", "idxPx": "0.999"})
    gw.ws.on_mark_price({"instId": "SOL-USDT-SWAP", "markPx": "110"})
    gw.ws.on_funding_rate({
        "instId": "SOL-USDT-SWAP",
        "fundingRate": "-0.001",
        "nextFundingRate": "-0.001",
        "fundingTime": str(bjt_ms("2026-12-15 12:00:00")),
        "nextFundingTime": str(bjt_ms("2026-12-15 16:00:00")),
    })
    gw.ws.on_positions([{
        "instId": "SOL-USDT-SWAP",
        "pos": "20",
        "posSide": "net",
        "avgPx": "100",
        "markPx": "110",
        "upl": "200",
    }])

    rev_final, live = svc.get_latest()
    assert rev_final > rev_after_attach
    assert live["stream_mode"] == "ws"
    # 20200 / 0.999 = 20220.22 + 100 funding_account = 20320.22
    assert live["valuation"]["total_usdt"] == "20320.22"
    assert live["valuation"]["usdt_usd_rate"] == "0.999"
    assert live["valuation"]["accrued_unpaid_interest_usdt"] == "2.2000"  # 0.02 * 110
    # Next 4H funding: -20 * 110 * (-0.001) = +2.2000
    assert live["next_4h"]["funding_usdt"] == "2.2000"
    # Next 4H interest: 3 remaining ticks (10:00, 11:00, 12:00 at 09:30) * (10 * 0.0001 * 110) = 0.3300
    assert live["next_4h"]["interest_usdt"] == "0.3300"
    assert live["next_4h"]["net_pnl_usdt"] == "1.8700"
    # Close position via WS pos="0"
    gw.ws.on_positions([{"instId": "SOL-USDT-SWAP", "pos": "0", "posSide": "net"}])
    _, closed_live = svc.get_latest()
    assert closed_live["next_4h"]["funding_usdt"] == "0.0000"
    # Confirm ZERO extra REST portfolio or bill calls occurred during all WS updates!
    assert pf.get_portfolio_snapshot.call_count == 1
    assert gw.bill_calls == 2
    assert notified >= 1


def test_dashboard_ws_pushes_account_overview_frames(tmp_path):
    app = create_app(
        venue=VenueId.OKX,
        db_path=tmp_path / "ws_overview.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=True),
        dashboard_token="secret-tok",
        risk_alert_enabled=False,
    )
    with TestClient(app) as client:
        okx_rt = app.state.runtimes[VenueId.OKX]
        sample = {
            "venue": "okx",
            "stream_mode": "ws",
            "credentials_configured": True,
            "generated_ts_ms": bjt_ms("2026-12-15 10:30:00"),
            "warnings": [],
            "valuation": {"total_usdt": "20500.00"},
            "yesterday": {"date": "2026-12-14", "coins": []},
            "last_4h": {"window_label": "04:00 - 08:00", "coins": []},
            "next_4h": {"window_label": "08:00 - 12:00", "coins": []},
        }
        okx_rt.ws_hub.set_overview_provider(lambda: (1, sample))
        with client.websocket_connect("/ws/dashboard?venue=okx&token=secret-tok") as ws:
            msg1 = ws.receive_json()
            msg2 = ws.receive_json()
            assert msg1["type"] == "dashboard_snapshot"
            assert msg2["type"] == "account_overview"
            assert msg2["data"]["stream_mode"] == "ws"
            assert msg2["data"]["valuation"]["total_usdt"] == "20500.00"
