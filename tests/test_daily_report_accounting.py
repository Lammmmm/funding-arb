"""Period accounting must stay usable without lifetime basis and across both fill stores."""

import asyncio
import calendar
from dataclasses import asdict
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, InstrumentType, LegRole, LegType, OrderSide, VenueId
from funding_arb.core.types import FillEvent
from funding_arb.monitor.alerts_v2 import build_daily_arbitrage_report, previous_beijing_day_window
from funding_arb.server.app import create_app
from funding_arb.server.reporting import _bills, collect_daily_report
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.storage.state_store import SqliteStateStore

D = Decimal
REF = 1_797_076_800_000
START, END = previous_beijing_day_window(REF)


def beijing_ms(date_time):
    return calendar.timegm(datetime.fromisoformat(date_time).timetuple()) * 1000 - 28_800_000


@pytest.mark.parametrize(
    "generated,start,end",
    [
        ("2026-12-12 00:00:00", "2026-12-11", "2026-12-12"),
        ("2026-12-12 23:59:59", "2026-12-11", "2026-12-12"),
        ("2026-12-13 00:00:00", "2026-12-12", "2026-12-13"),
        ("2027-01-01 10:00:00", "2026-12-31", "2027-01-01"),
        ("2024-03-01 10:00:00", "2024-02-29", "2024-03-01"),
    ],
)
def test_previous_day_is_a_fixed_beijing_calendar_day(generated, start, end):
    ref = beijing_ms(generated)
    expected = (beijing_ms(start), beijing_ms(end))
    assert previous_beijing_day_window(ref) == expected
    result = report(generated_ts_ms=ref, period_start_ts_ms=None, period_end_ts_ms=None)
    assert (result["period_start_ts_ms"], result["period_end_ts_ms"]) == expected
    assert result["period_end_ts_ms"] - result["period_start_ts_ms"] == 86_400_000
    assert result["report_date"] == start
    assert result["generated_ts_ms"] == ref
    assert result["period_end_exclusive"] is True


def report(**kwargs):
    fields = dict(
        account_equity_usd=D("10010.19"),
        margin_ratio=D("5.18"),
        safety_level="warning",
        positions=[],
        realized_funding_usd=D("33.8310"),
        realized_interest_usd=D("7.5138"),
        trading_cost_usd=D("0.9192"),
        basis_pnl_usd=None,
        period_start_ts_ms=START,
        period_end_ts_ms=END,
        generated_ts_ms=REF,
    )
    return build_daily_arbitrage_report(**(fields | kwargs))


def test_reported_example_keeps_net_income_when_basis_is_missing():
    result = report()
    assert result["net_profit_usd"] == "25.3980"
    assert result["daily_roe_pct"] == "0.2537"
    assert result["basis_pnl_usd"] is None
    assert "昨日净赚：+25.40 USDT" in result["text"]
    assert "状态：预警" in result["text"]
    assert "warning" not in result["text"]
    assert "北京时间" in result["text"]
    assert "518%（5.18x" in result["text"]
    assert result["net_profit_scope"] == "funding_less_paid_interest_and_system_fees"
    assert "未确认：持仓开仓基差或实时价格" in result["data_note"]


def test_lifetime_basis_never_changes_period_profit_and_refunds_keep_their_sign():
    result = report(
        basis_pnl_usd=D("500"),
        realized_funding_usd=D("-2"),
        realized_interest_usd=D("-1"),
        trading_cost_usd=D("-0.5"),
    )
    assert result["net_profit_usd"] == "-0.5000"
    assert result["basis_pnl_usd"] == "500.0000"
    assert "昨日净赚：-0.50 USDT" in result["text"]
    assert "--" not in result["text"] and "-0.0000" not in result["text"]
    assert report(account_equity_usd=None)["daily_roe_pct"] is None
    assert report(realized_funding_usd=None)["net_profit_usd"] is None
    with pytest.raises(ValueError):
        report(period_start_ts_ms=END)


@pytest.mark.asyncio
async def test_bills_page_deduplication_bounds_and_completeness():
    calls = []

    async def query(kind, *, limit=100, after=None, begin=None, end=None):
        calls.append((kind, after, begin, end))
        if after is None:
            return [dict(billId=str(i), ts=str(2001 - i)) for i in range(1, 101)]
        return [
            dict(billId="100", ts="1901"),
            dict(billId="101", ts="1000"),
            dict(billId="old", ts="999"),
            dict(billId="future", ts="2001"),
        ]

    rows = await _bills(SimpleNamespace(get_account_bills=query), "8", 1000, 2000)
    assert len(rows) == 100 and len({r["billId"] for r in rows}) == 100
    assert calls == [("8", None, 999, 2000), ("8", "100", 999, 2000)]

    async def truncated(kind, *, limit):
        return [dict(billId=str(i), ts="1500") for i in range(100)]

    with pytest.raises(ValueError, match="分页不完整"):
        await _bills(SimpleNamespace(get_account_bills=truncated), "8", 1000, 2000)

    async def missing_time(kind, *, limit):
        return [{}]

    with pytest.raises(ValueError, match="缺少时间戳"):
        await _bills(SimpleNamespace(get_account_bills=missing_time), "8", 1000, 2000)


def fill(fid, *, symbol="SOL-USDT", fee="1", fee_ccy="USDT", ts=START, perp=False):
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


class Portfolio:
    def __init__(self):
        self._gateway_lock = asyncio.Lock()
        self.pair = SimpleNamespace(
            base_ccy="SOL",
            spot_symbol="SOL-USDT",
            perp_symbol="SOL-USDT-SWAP",
            direction="negative",
            spot_base="-2",
            perp_base="2",
            spot_price="100",
            perp_price="101",
            net_delta_usdt="0",
        )
        self.snapshot = SimpleNamespace(
            venue="okx",
            warning=None,
            pairs=[self.pair],
            account_health=SimpleNamespace(total_equity_usd="10000", margin_ratio="5.18"),
            capital_monitor=SimpleNamespace(
                safety_level="warning",
                safety_reasons=["初始保证金占用偏高"],
                available_margin_usd="7000",
                arb_leverage="1.20",
            ),
            total_net_delta_usdt="0",
        )
        self.detail = SimpleNamespace(
            open_orders_found=True,
            warnings=[],
            spot_open_vwap="100",
            perp_open_vwap="99",
            open_spot_qty_base="2",
            open_perp_qty_base="2",
        )
        self.get_portfolio_pair_detail = AsyncMock(return_value=self.detail)
        self.get_portfolio_snapshot = AsyncMock(return_value=self.snapshot)
        self.gateway = SimpleNamespace(get_account_bills=self.bills)
        self.fail_funding = False

    def _has_credentials(self):
        return True

    async def _get_gateway(self):
        return self.gateway

    async def bills(self, kind, *, limit=100, after=None, begin=None, end=None):
        if self.fail_funding and kind == "8":
            raise RuntimeError("unavailable")
        if kind == "8":
            return [
                dict(billId="f1", ts=str(START), instId="SOL-USDT-SWAP", ccy="USDT", pnl="10"),
                dict(billId="f2", ts=str(END - 1), instId="ADA-USDT-SWAP", ccy="USDT", pnl="2"),
                dict(billId="f3", ts=str(START - 1), instId="SOL-USDT-SWAP", ccy="USDT", pnl="999"),
            ]
        return [
            dict(billId="i1", ts=str(START), ccy="SOL", balChg="-0.02"),
            dict(billId="i-old", ts=str(START - 1), ccy="SOL", balChg="-999"),
        ]


@pytest.mark.asyncio
async def test_both_fill_stores_fee_rebates_closed_coins_and_basis_are_included(tmp_path):
    store = SqliteStateStore(tmp_path / "trades.sqlite3")
    market = MarketSnipeStore(tmp_path / "market.sqlite3")
    await store.initialize()
    await market.initialize()
    fills = [
        fill("same"),
        fill("rebate", fee="-0.1"),
        fill("base", fee="0.01", fee_ccy="SOL", perp=True),
        fill("closed", symbol="ADA-USDT", fee="0.1"),
        fill("old", fee="999", ts=START - 1),
        fill("future", fee="999", ts=END + 1),
    ]
    try:
        await store.save_fill("task", fills[0])
        for f in fills:
            await market.put(
                "fills",
                "task",
                dict(task_id="task", fill=asdict(f)),
                "|".join(map(str, f.dedup_key)),
            )
        pf = Portfolio()
        result = await collect_daily_report(
            pf, state_store=store, market_snipe_store=market, managed_ccys={"SOL"}, ref_ts_ms=REF
        )
        assert result["realized_funding_usd"] == "12.0000"
        assert result["realized_borrow_interest_usd"] == "2.0000"
        assert result["trading_cost_usd"] == "2.0000"  # 1 - .1 + .01*100 + .1, no duplicate 1
        assert result["net_profit_usd"] == "8.0000"
        assert result["total_income_usd"] == "12.1000"
        assert result["total_expense_usd"] == "4.1000"
        assert result["basis_pnl_usd"] == "4.0000"  # real spot and perp prices, separate from net 8
        assert {r["base_ccy"] for r in result["per_coin"]} == {"SOL", "ADA"}
        assert "初始保证金占用偏高" in result["text"]
        assert pf.get_portfolio_pair_detail.call_args.kwargs["market_snipe_store"] is market
        assert len(await market.load_fills_since(START)) == 5
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_missing_basis_does_not_hide_confirmed_cash_income_or_invent_zero(tmp_path):
    store = SqliteStateStore(tmp_path / "trades.sqlite3")
    await store.initialize()
    pf = Portfolio()
    pf.detail.open_orders_found = False
    try:
        result = await collect_daily_report(
            pf, state_store=store, managed_ccys={"SOL"}, ref_ts_ms=REF
        )
        assert result["basis_pnl_usd"] is None and result["net_profit_usd"] == "8.0000"
        assert (
            result["trading_cost_usd"] == "0.0000"
        )  # successful empty audit is distinct from failure
        assert "缺少本轮开仓成交成本" in result["data_note"]
        pf.fail_funding = True
        result = await collect_daily_report(pf, state_store=store, ref_ts_ms=REF)
        assert result["realized_funding_usd"] is None and result["net_profit_usd"] is None
        assert result["total_income_usd"] is None and result["total_expense_usd"] is None
        assert result["realized_borrow_interest_usd"] == "2.0000"
        assert "资金费账单未完整获取" in result["data_note"]
    finally:
        await store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode", ["unknown_currency", "ledger_failure", "limit", "same_direction", "short_history"]
)
async def test_incomplete_sources_do_not_become_plausible_profit(mode):
    pf = Portfolio()
    fee_fill = fill("one", fee_ccy="OKB" if mode == "unknown_currency" else "USDT")
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[("task", fee_fill)]))
    if mode == "ledger_failure":
        store.load_fills_since.side_effect = OSError("read failed")
    if mode == "limit":
        store.load_fills_since.return_value *= 5001
    if mode == "same_direction":
        pf.pair.spot_base = "2"
    if mode == "short_history":
        pf.detail.open_spot_qty_base = "1"
    result = await collect_daily_report(pf, state_store=store, ref_ts_ms=REF)
    if mode in {"same_direction", "short_history"}:
        assert result["basis_pnl_usd"] is None and result["net_profit_usd"] == "7.0000"
    else:
        assert result["trading_cost_usd"] is None and result["net_profit_usd"] is None
    assert result["data_note"]


@pytest.mark.parametrize("level,label", [("warning", "预警"), ("critical", "紧急")])
def test_daily_notification_is_the_short_brief_and_keeps_the_full_report_in_the_panel(
    tmp_path, monkeypatch, level, label
):
    captured = AsyncMock()

    async def collected(*args, **kwargs):
        return report(safety_level=level)

    monkeypatch.setattr("funding_arb.server.app.collect_daily_report", collected)
    app = create_app(
        db_path=tmp_path / "notify.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=True),
        notifier=captured,
        risk_alert_enabled=False,
    )
    with TestClient(app) as client:
        response = client.post("/api/v2/reports/daily/send")
        assert response.status_code == 200 and response.json()["sent"] is True
        sent = captured.send_alert.call_args.kwargs
        assert sent["title"].endswith("净赚 25.4U")
        assert sent["message"].startswith(label) and len(sent["message"]) < 300
        assert "昨日净赚：+25.40 USDT" in response.json()["report"]["text"]


def test_long_report_does_not_break_notification_size():
    many_coins = [
        {
            "base_ccy": f"COIN{i:02d}_" + "X" * 40,
            "funding": D("10"),
            "interest": D("2"),
            "fees": D("1"),
        }
        for i in range(15)
    ]
    many_pos = [
        {
            "base_ccy": f"POS{i:02d}_" + "Y" * 400,
            "direction": "negative",
            "arb_notional_usdt": D("1000"),
            "opened_ts_ms": REF - 3_600_000,
        }
        for i in range(15)
    ]
    result = report(
        per_coin=many_coins,
        positions=many_pos,
        data_note="暂未取得完整开仓历史；" * 600,
    )
    assert len(result["text"]) <= 3500
    assert "明细已省略" in result["text"]
    assert len(result["data_note"]) > 3500
    assert "昨日净赚：+25.40 USDT" in result["text"]


@pytest.mark.asyncio
async def test_settlement_refunds_and_stablecoin_interest_are_not_lost():
    pf = Portfolio()

    async def bills(kind, *, limit=100):
        if kind == "8":
            return [dict(ts=str(END - 1), instId="SOL-USDT-SWAP", ccy="USDT", pnl="10")]
        return [
            dict(ts=str(END - 1), ccy="SOL", balChg="0.01"),
            dict(ts=str(END - 1), ccy="USDT", balChg="-2"),
        ]

    pf.gateway.get_account_bills = bills
    store = SimpleNamespace(
        load_fills_since=AsyncMock(return_value=[("task", fill("rebate", fee="-0.1"))])
    )
    result = await collect_daily_report(pf, state_store=store, ref_ts_ms=REF)
    assert result["realized_borrow_interest_usd"] == "1.0000"  # -1 SOL refund + 2 USDT charge
    assert result["trading_cost_usd"] == "-0.1000"
    assert result["net_profit_usd"] == "9.1000"
    assert result["total_income_usd"] == "11.1000"
    assert result["total_expense_usd"] == "2.0000"


@pytest.mark.asyncio
async def test_gross_income_and_expenses_are_counted_before_netting():
    pf = Portfolio()

    async def bills(kind, *, limit=100):
        if kind == "8":
            return [
                dict(ts=str(START), instId="SOL-USDT-SWAP", ccy="USDT", pnl="10"),
                dict(ts=str(END - 1), instId="SOL-USDT-SWAP", ccy="USDT", pnl="-3"),
                dict(ts=str(END), instId="SOL-USDT-SWAP", ccy="USDT", pnl="999"),
                dict(ts=str(START - 1), instId="SOL-USDT-SWAP", ccy="USDT", pnl="999"),
            ]
        return [
            dict(ts=str(START), ccy="SOL", balChg="-0.02"),
            dict(ts=str(END - 1), ccy="SOL", balChg="0.005"),
            dict(ts=str(END), ccy="SOL", balChg="-999"),
        ]

    pf.gateway.get_account_bills = bills
    store = SimpleNamespace(
        load_fills_since=AsyncMock(
            return_value=[
                ("task", fill("fee", fee="1", ts=START)),
                ("task", fill("rebate", fee="-0.2", ts=END - 1)),
                ("task", fill("today", fee="999", ts=END)),
                ("task", fill("old", fee="999", ts=START - 1)),
            ]
        )
    )
    result = await collect_daily_report(pf, state_store=store, ref_ts_ms=REF)
    assert result["cashflow_breakdown"] == {
        "funding_income": "10.0000",
        "funding_expense": "3.0000",
        "interest_refund": "0.5000",
        "interest_expense": "2.0000",
        "fee_rebate": "0.2000",
        "fee_expense": "1.0000",
    }
    assert result["total_income_usd"] == "10.7000"
    assert result["total_expense_usd"] == "6.0000"
    assert result["net_profit_usd"] == "4.7000"
    sol = next(row for row in result["per_coin"] if row["base_ccy"] == "SOL")
    assert sol["total_income_usd"] == "10.7000"
    assert sol["total_expense_usd"] == "6.0000"
    assert sol["net_profit_usd"] == "4.7000"
    store.load_fills_since.assert_awaited_once_with(START, until_ts_ms=END, limit=5001)


@pytest.mark.asyncio
async def test_both_stores_apply_upper_bound_before_limiting_rows(tmp_path):
    store = SqliteStateStore(tmp_path / "trades.sqlite3")
    market = MarketSnipeStore(tmp_path / "market.sqlite3")
    await store.initialize()
    await market.initialize()
    try:
        for fid, ts in [("old", START - 1), ("start", START), ("last", END - 1), ("today", END)]:
            event = fill(fid, ts=ts)
            await store.save_fill("task", event)
            await market.put("fills", "task", dict(task_id="task", fill=asdict(event)), fid)
        standard = await store.load_fills_since(START, until_ts_ms=END, limit=3)
        snipe = await market.load_fills_since(START, until_ts_ms=END, limit=3)
        assert [event.fill_id for _, event in standard] == ["start", "last"]
        assert [row["fill"]["fill_id"] for row in snipe] == ["start", "last"]
        assert len(await store.load_fills_since(START)) == 3
        assert len(await market.load_fills_since(START)) == 3
    finally:
        await store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("venue,symbol", [("okx", "ADA-USDT"), ("binance", "ADAUSDT")])
async def test_closed_asset_interest_gets_one_public_reference_price(venue, symbol):
    pf = Portfolio()
    pf.snapshot.venue = venue

    async def bills(kind, *, limit=100):
        if kind == "8":
            return [dict(ts=str(START), instId="SOL-USDT-SWAP", ccy="USDT", pnl="10")]
        return [
            dict(ts=str(START), ccy="ADA", balChg="-2"),
            dict(ts=str(END - 1), ccy="ADA", balChg="0.5"),
            dict(ts=str(START), ccy="PEPE", balChg="0"),
        ]

    pf.gateway.get_account_bills = bills
    pf.gateway.get_ticker = AsyncMock(return_value=SimpleNamespace(ref_price=D("0.25")))
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[]))
    result = await collect_daily_report(
        pf, state_store=store, managed_ccys={"ADA", "PEPE"}, ref_ts_ms=REF
    )
    pf.gateway.get_ticker.assert_awaited_once_with(symbol, inst_type=InstrumentType.SPOT)
    assert result["net_profit_usd"] == "9.6250"
    assert result["total_income_usd"] == "10.1250"
    assert result["total_expense_usd"] == "0.5000"
    assert "ADA 已补查当前现货参考价 0.25 USDT" in result["data_note"]
    assert "ADA" in result["text"]


@pytest.mark.asyncio
async def test_coin_held_all_day_and_closed_before_the_report_is_included():
    """No fill that day, no position now: only its funding bills show it was held."""
    pf = Portfolio()

    async def bills(kind, *, limit=100):
        if kind == "8":
            return [
                dict(ts=str(START), instId="SOL-USDT-SWAP", ccy="USDT", pnl="10"),
                dict(ts=str(START), instId="EGLD-USDT-SWAP", ccy="USDT", pnl="9"),
                dict(ts=str(START), instId="ADA-USDT-SWAP", ccy="USDT", pnl="50"),  # never ours
            ]
        return [
            dict(ts=str(START), ccy="EGLD", balChg="-2"),
            dict(ts=str(START), ccy="ZETA", balChg="-100"),  # borrowed on its own, not a hedge
        ]

    pf.gateway.get_account_bills = bills
    pf.gateway.get_ticker = AsyncMock(return_value=SimpleNamespace(ref_price=D("3")))
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[]))
    result = await collect_daily_report(pf, state_store=store, managed_ccys=set(),
                                        traded_ccys={"SOL", "EGLD", "ZETA"}, ref_ts_ms=REF)
    assert result["realized_funding_usd"] == "19.0000"
    assert result["realized_borrow_interest_usd"] == "6.0000"
    assert result["net_profit_usd"] == "13.0000"
    assert {r["base_ccy"] for r in result["per_coin"]} == {"SOL", "EGLD"}


@pytest.mark.asyncio
@pytest.mark.parametrize("price", [None, "0", "NaN"])
async def test_missing_closed_asset_price_still_prevents_false_totals(price):
    pf = Portfolio()

    async def bills(kind, *, limit=100):
        return [] if kind == "8" else [dict(ts=str(START), ccy="ADA", balChg="-2")]

    pf.gateway.get_account_bills = bills
    pf.gateway.get_ticker = AsyncMock(
        return_value=SimpleNamespace(ref_price=None if price is None else D(price))
    )
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[]))
    result = await collect_daily_report(pf, state_store=store, managed_ccys={"ADA"}, ref_ts_ms=REF)
    assert result["net_profit_usd"] is None
    assert result["total_income_usd"] is None and result["total_expense_usd"] is None
    assert "ADA 缺少 USDT 折算价" in result["data_note"]


@pytest.mark.asyncio
async def test_identical_trade_ids_on_different_instruments_are_distinct():
    pf = Portfolio()
    spot = fill("same", fee="1")
    perp = fill("same", symbol="SOL-USDT-SWAP", fee="0.2", perp=True)
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[("task", spot)]))
    formatted_duplicate = asdict(spot) | {"fee": "1.0000", "fee_ccy": "usdt"}
    market = SimpleNamespace(
        load_fills_since=AsyncMock(
            return_value=[dict(fill=formatted_duplicate)] + [dict(fill=asdict(perp))] * 2
        )
    )
    result = await collect_daily_report(
        pf, state_store=store, market_snipe_store=market, ref_ts_ms=REF
    )
    assert result["trading_cost_usd"] == "1.2000"


@pytest.mark.asyncio
async def test_gateway_failure_preserves_a_report_with_unknown_bills():
    pf = Portfolio()
    pf._get_gateway = AsyncMock(side_effect=ConnectionError("offline"))
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[]))
    result = await collect_daily_report(pf, state_store=store, ref_ts_ms=REF)
    assert result["realized_funding_usd"] is None and result["realized_borrow_interest_usd"] is None
    assert result["trading_cost_usd"] == "0.0000"
    assert "账户账单连接失败" in result["data_note"]


@pytest.mark.asyncio
async def test_unconfigured_account_never_becomes_a_zero_profit_account():
    pf = Portfolio()
    pf._has_credentials = lambda: False
    pf.snapshot.pairs = []
    pf.snapshot.account_health.total_equity_usd = None
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[]))
    result = await collect_daily_report(pf, state_store=store, ref_ts_ms=REF)
    assert result["account_equity_usd"] is None and result["daily_roe_pct"] is None
    assert result["net_profit_usd"] is None and result["basis_pnl_usd"] is None


def test_concise_daily_report_hides_zero_coins_and_shows_duration_leverage_mm_headroom():
    # Active positions with varying holding durations; historic coins with zero activity must be hidden.
    per_coin = [
        {"base_ccy": "ALGO", "funding": D("0"), "interest": D("0"), "fees": D("0"), "total_income_usd": D("0"), "total_expense_usd": D("0")},
        {"base_ccy": "OKB", "funding": D("0"), "interest": D("0"), "fees": D("0"), "total_income_usd": D("0"), "total_expense_usd": D("0")},
        {"base_ccy": "APE", "funding": D("37.8524"), "interest": D("21.2236"), "fees": D("0")},
        {"base_ccy": "WLFI", "funding": D("27.7967"), "interest": D("6.9555"), "fees": D("0")},
        {"base_ccy": "BERA", "funding": D("0"), "interest": D("3.6239"), "fees": D("0")},
        {"base_ccy": "BABY", "funding": D("0"), "interest": D("0"), "fees": D("0"), "total_income_usd": D("0"), "total_expense_usd": D("0")},
    ]
    positions = [
        {
            "base_ccy": "APE",
            "direction": "negative",
            "arb_notional_usdt": D("8500"),
            "net_apr_pct": D("42.5"),
            "is_rate_inverted": False,
            "opened_ts_ms": REF - (3 * 86_400_000 + 14 * 3_600_000),  # 3天14小时
        },
        {
            "base_ccy": "WLFI",
            "direction": "negative",
            "arb_notional_usdt": D("5200"),
            "net_apr_pct": D("38.1"),
            "is_rate_inverted": False,
            "opened_ts_ms": REF - (5 * 3_600_000 + 25 * 60_000),  # 5小时25分
        },
        {
            "base_ccy": "BERA",
            "direction": "negative",
            "arb_notional_usdt": D("2640"),
            "net_apr_pct": D("-12.0"),
            "is_rate_inverted": True,
            "opened_ts_ms": REF - 40 * 60_000,  # 40分钟
        },
    ]
    res = build_daily_arbitrage_report(
        account_equity_usd=D("20051.12"),
        margin_ratio=D("9.59"),
        safety_level="safe",
        positions=positions,
        realized_funding_usd=D("65.6491"),
        realized_interest_usd=D("31.8030"),
        trading_cost_usd=D("2.6476"),
        basis_pnl_usd=None,
        data_note="APE 持仓基差未确认：ValueError（本地双腿成交数量不足以覆盖当前仓位）",
        per_coin=per_coin,
        risk_reasons=["维持保证金率 9.59x、IMR占用 22.4%、极端压测均处于安全阈值内"],
        available_margin_usd="15561.40",
        arb_leverage="0.89",
        net_delta_usd="-25.94",
        imr_utilization_pct="22.4",
        total_arb_notional_usd="17840",
        weighted_net_apr_pct="35.2",
        mm_floor=D("5.0"),
        mm_headroom_mmr_usd=D("1918.23"),
        mm_headroom_arb_usdt=D("30691.68"),
        mm_headroom_mmr_rate_pct=D("6.25"),
        generated_ts_ms=REF,
        period_start_ts_ms=START,
        period_end_ts_ms=END,
    )
    txt = res["text"]
    assert "昨日净赚：+31.20 USDT" in txt
    assert "WLFI：+20.84 U" in txt and "APE：+16.63 U" in txt and "BERA：-3.62 U" in txt
    # Contributors sorted highest net first
    assert txt.index("WLFI：") < txt.index("APE：") < txt.index("BERA：")
    # Zero-activity coins and noisy boilerplate/ValueError omitted from Telegram text
    assert "ALGO" not in txt and "OKB" not in txt and "ValueError" not in txt and "口径：" not in txt
    # Holding durations & inverted warning
    assert "已持 3天14小时" in txt and "已持 5小时25分" in txt and "已持 40分钟" in txt and "⚠️倒挂" in txt
    # Leverage, MM, and headroom to 500% MM
    assert "账户总杠杆：0.89x" in txt
    assert "当前 MM：959%（9.59x，底线 500%）" in txt
    assert "距 500% MM 还可套：约 $30,692 U" in txt
    # Audit fields remain intact in JSON
    assert res["mm_headroom_arb_usdt"] == "30691.68"
    assert len(res["per_coin"]) == 6


@pytest.mark.asyncio
async def test_collect_daily_report_prefers_okx_ctime_and_computes_mm_headroom(tmp_path, monkeypatch):
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk-daily.sqlite3"))
    from funding_arb.core.enums import MarginMode
    from funding_arb.core.types import InstrumentMeta
    from funding_arb.gateways.okx.mapper import parse_okx_swap_position

    meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="APE-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="APE",
        quote_ccy="USDT",
        tick_size=D("0.0001"),
        lot_size=D("1"),
        min_size=D("1"),
        min_notional=D("1"),
        is_contract=True,
        contract_val=D("10"),
    )
    c_ts = REF - (2 * 86_400_000 + 3 * 3_600_000)  # 2天3小时 ago
    pos = parse_okx_swap_position(
        {
            "instId": "APE-USDT-SWAP",
            "posSide": "net",
            "pos": "100",
            "avgPx": "1.0",
            "markPx": "1.0",
            "upl": "0",
            "lever": "10",
            "mgnMode": MarginMode.CROSS.value,
            "cTime": str(c_ts),
            "uTime": str(REF - 1000),
            "notionalUsd": "1000",
            "imr": "100",
            "mmr": "10",
        },
        meta,
    )
    assert pos is not None and pos.created_ts_ms == c_ts

    pf = Portfolio()
    pf.pair.position_created_ts_ms = c_ts
    pf.pair.arb_notional_usdt = "3000"
    pf.pair.net_apr_pct = "45.0"
    pf.pair.is_rate_inverted = False
    pf.snapshot.capital_monitor.adjusted_equity_usd = "20000"
    pf.snapshot.capital_monitor.maintenance_margin_usd = "2000"
    pf.snapshot.capital_monitor.empirical_portfolio_mmr_pct = "5.00"
    pf.snapshot.capital_monitor.imr_utilization_pct = "15.0"
    pf.snapshot.capital_monitor.total_arb_notional_usd = "3000"
    pf.snapshot.weighted_net_apr_pct = "45.0"
    store = SimpleNamespace(load_fills_since=AsyncMock(return_value=[]))

    res = await collect_daily_report(pf, state_store=store, ref_ts_ms=REF)
    # adj_eq=20000, mm_floor=5.0 -> budget MMR=4000, used=2000 -> rem MMR=2000 / 5% = 40000 U
    assert D(res["mm_headroom_mmr_usd"]) == D("2000.00")
    assert D(res["mm_headroom_arb_usdt"]) == D("40000.00")
    assert "已持 2天3小时" in res["text"]
    assert "距 500% MM 还可套：约 $40,000 U" in res["text"]
