"""Regression tests for full-stack entry basis preview, market-snipe basis gate,
portfolio zero-N+1 entry basis injection, locked basis summaries, and alert idempotency.
"""

import asyncio
import json
import sqlite3
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from test_market_snipe import finish_task, setup
from test_portfolio_pair_detail import _DetailMockGateway, _capture_history

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegType,
    OrderStatus,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountFeeRates,
    BorrowRateSnapshot,
    FundingSnapshot,
    OrderBookSnapshot,
    PerpPositionSnapshot,
    PriceLevel,
    SpotBalanceSnapshot,
    TickerPriceSnapshot,
    now_ms,
)
from funding_arb.execution.market_snipe import MarketSnipeEngine, MarketSnipeRequest, MarketSnipeUpdate
from funding_arb.server.app import create_app
from funding_arb.server.portfolio import OkxPortfolioService
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.entry_basis import (
    compute_locked_entry_basis,
    compute_net_apr_pct,
    estimate_entry_basis_preview,
    format_locked_entry_basis_line,
    serialize_entry_basis_preview,
    serialize_locked_entry_basis,
)


def _book(symbol: str, bids: list[tuple[str, str]], asks: list[tuple[str, str]]) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol=symbol,
        bids=tuple(PriceLevel(D(p), D(q)) for p, q in bids),
        asks=tuple(PriceLevel(D(p), D(q)) for p, q in asks),
        ts_ms=now_ms(),
    )


def _fees() -> AccountFeeRates:
    return AccountFeeRates(
        spot_maker_bps=D("8"),
        spot_taker_bps=D("10"),
        swap_maker_bps=D("2"),
        swap_taker_bps=D("5"),
        source="account",
    )


@pytest.mark.parametrize(
    "direction,action,spot_bids,spot_asks,perp_bids,perp_asks,exp_prem_bps,exp_eff_bps,exp_spread_u,exp_fee_u,exp_net_u",
    [
        # Positive open: Buy Spot @ 100.0 (bid), Sell Perp @ 100.2 (ask VWAP? taker sells perp bid!)
        (
            ArbDirection.POSITIVE,
            ArbAction.OPEN,
            [("100", "100")],
            [("100.1", "100")],
            [("100.2", "100")],
            [("100.3", "100")],
            D("20"),
            D("20"),
            D("2.00"),
            D("1.30"),
            D("0.70"),
        ),
        # Positive close: Sell Spot @ 100.1 (ask), Buy Perp @ 100.0 (ask) -> eff = +10 bps
        (
            ArbDirection.POSITIVE,
            ArbAction.CLOSE,
            [("100", "100")],
            [("100.1", "100")],
            [("99.9", "100")],
            [("100", "100")],
            D("-9.990009990009990009990009990"),
            D("10"),
            D("1.00"),
            D("1.30"),
            D("-0.30"),
        ),
        # Negative open: Sell Spot @ 100.2 (ask), Buy Perp @ 100.0 (ask) -> perp discount -19.96 bps, eff +20 bps
        (
            ArbDirection.NEGATIVE,
            ArbAction.OPEN,
            [("100.1", "100")],
            [("100.2", "100")],
            [("99.9", "100")],
            [("100", "100")],
            D("-19.96007984031936127744510978"),
            D("20"),
            D("2.00"),
            D("1.30"),
            D("0.70"),
        ),
        # Negative close: Buy Spot @ 100.0 (bid), Sell Perp @ 99.8 (bid) -> eff = -20 bps
        (
            ArbDirection.NEGATIVE,
            ArbAction.CLOSE,
            [("100", "100")],
            [("100.1", "100")],
            [("99.8", "100")],
            [("99.9", "100")],
            D("-20"),
            D("-20"),
            D("-2.00"),
            D("1.30"),
            D("-3.30"),
        ),
    ],
)
def test_four_quadrant_entry_basis_preview_exact_decimal(
    direction,
    action,
    spot_bids,
    spot_asks,
    perp_bids,
    perp_asks,
    exp_prem_bps,
    exp_eff_bps,
    exp_spread_u,
    exp_fee_u,
    exp_net_u,
):
    spot_book = _book("SOL-USDT", spot_bids, spot_asks)
    perp_book = _book("SOL-USDT-SWAP", perp_bids, perp_asks)
    preview = estimate_entry_basis_preview(
        direction=direction,
        action=action,
        notional_usdt=D("1000"),
        spot_book=spot_book,
        perp_book=perp_book,
        fee_rates=_fees(),
        mode="maker_taker",
        maker_leg=LegType.SPOT,
        net_apr_pct=D("87.6"),  # 1000 * 87.6 / 876000 = 0.10 U/hour
    )
    assert preview.est_market_premium_bps == pytest.approx(exp_prem_bps, rel=D("1e-9"), abs=D("1e-9"))
    assert preview.est_effective_basis_bps == exp_eff_bps
    assert preview.est_entry_spread_pnl_usdt == exp_spread_u
    assert preview.est_open_fee_usdt == exp_fee_u
    assert preview.est_net_open_start_usdt == exp_net_u
    if exp_net_u >= D("0"):
        assert preview.est_open_breakeven_hours == D("0")
        assert preview.est_open_breakeven_note is None
    else:
        assert preview.est_open_breakeven_hours == (-exp_net_u) / D("0.1")
        assert preview.est_open_breakeven_note is None


def test_dual_taker_preview_vwap_and_inverted_rate_note():
    # Spot bids: sell 1000 U -> 5 @ 100 (500U) + 5.0505... @ 99 (500U) -> VWAP < 100
    spot_book = _book("SOL-USDT", [("100", "5"), ("99", "20")], [("100.1", "20")])
    # Perp asks: buy ~10.05 base at 101 -> negative effective basis
    perp_book = _book("SOL-USDT-SWAP", [("100.8", "20")], [("101", "20")])
    preview = estimate_entry_basis_preview(
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.OPEN,
        notional_usdt=D("1000"),
        clip_usdt=D("1000"),
        spot_book=spot_book,
        perp_book=perp_book,
        fee_rates=_fees(),
        mode="dual_taker",
        net_apr_pct=D("-12.5"),
    )
    assert preview.est_open_fee_bps == D("15")
    assert preview.est_open_fee_usdt == D("1.50")
    assert preview.est_effective_basis_bps is not None and preview.est_effective_basis_bps < D("-100")
    assert preview.est_net_open_start_usdt is not None and preview.est_net_open_start_usdt < D("0")
    assert preview.est_open_breakeven_hours is None
    assert preview.est_open_breakeven_note == "息差倒挂无法回本"
    ser = serialize_entry_basis_preview(preview)
    assert ser["est_open_breakeven_note"] == "息差倒挂无法回本"
    assert ser["est_depth_sufficient"] is True

    # compute_net_apr_pct sign correctness
    fs_neg = FundingSnapshot(VenueId.OKX, "SOL-USDT-SWAP", D("-0.001"), None, 0, interval_hours=D("8"))
    br = BorrowRateSnapshot(VenueId.OKX, "SOL", D("0.0001"), D("10"))
    # gross APR = 0.001 * (8760/8) * 100 = 109.5%; borrow APR = 0.0001 * 8760 * 100 = 87.6%; net = 21.9%
    assert compute_net_apr_pct(fs_neg, br, ArbDirection.NEGATIVE) == D("21.9000")


def test_locked_entry_basis_base_fee_and_non_convertible_fee():
    # Positive open: maker spot buys 10 SOL @ 100 (0.01 SOL fee deducted -> net 9.99 SOL)
    # taker perp sells 9.99 SOL @ 100.20 (1 USDT fee)
    locked = compute_locked_entry_basis(
        direction=ArbDirection.POSITIVE,
        maker_leg=LegType.SPOT,
        symbol_base="SOL",
        gross_maker_filled_base=D("10"),
        maker_filled_notional_usdt=D("1000"),
        gross_taker_filled_base=D("9.99"),
        taker_filled_notional_usdt=D("1000.998"),
        maker_net_base=D("9.99"),
        taker_net_base=D("9.99"),
        total_fees_by_ccy={"SOL": D("0.01"), "USDT": D("1")},
    )
    assert locked.status == "locked"
    assert locked.paired_filled_base == D("9.99")
    assert locked.locked_entry_spread_pnl_usdt == D("1.998")
    # Fee: 0.01 * 100 + 1 = 2.00 U -> net start = -0.002 U
    assert locked.locked_open_fee_usdt == D("2.00")
    assert locked.locked_net_open_start_usdt == D("-0.002")
    line = format_locked_entry_basis_line(locked)
    assert "🎯 开仓基差已锁定" in line
    assert "入场锁盈 +2.00 U" in line

    # Non-convertible fee ccy (e.g. OKB) -> fee & net stay None
    unknown_fee = compute_locked_entry_basis(
        direction=ArbDirection.NEGATIVE,
        maker_leg=LegType.SPOT,
        symbol_base="SOL",
        gross_maker_filled_base=D("10"),
        maker_filled_notional_usdt=D("1000"),
        gross_taker_filled_base=D("10"),
        taker_filled_notional_usdt=D("1002"),
        maker_net_base=D("10"),
        taker_net_base=D("10"),
        total_fees_by_ccy={"OKB": D("0.01")},
    )
    assert unknown_fee.status == "locked"
    assert unknown_fee.locked_open_fee_usdt is None
    assert unknown_fee.locked_net_open_start_usdt is None
    assert "OKB" in unknown_fee.note
    bad_line = format_locked_entry_basis_line(unknown_fee)
    assert "⚠️ 开仓基差损耗" in bad_line

    # Unpaired -> pending
    pending = compute_locked_entry_basis(
        direction=ArbDirection.NEGATIVE,
        maker_leg=LegType.SPOT,
        symbol_base="SOL",
        gross_maker_filled_base=D("10"),
        maker_filled_notional_usdt=D("1000"),
        gross_taker_filled_base=D("0"),
        taker_filled_notional_usdt=D("0"),
        maker_net_base=D("10"),
        taker_net_base=D("0"),
        total_fees_by_ccy={},
    )
    assert pending.status == "pending"
    assert serialize_locked_entry_basis(pending)["locked_basis_status"] == "pending"
    assert "待双腿成交后确认" in format_locked_entry_basis_line(pending)


@pytest.mark.asyncio
async def test_market_snipe_basis_gate_waits_then_resumes_and_alerts(tmp_path):
    alerts: list[tuple[str, str, str]] = []

    async def alert(event, title, detail):
        alerts.append((event, title, detail))
        return True

    engine, gw, t, _ = await setup(tmp_path, "500")
    engine.alert = alert
    orig_book = gw.get_orderbook
    perp_ask_px = D("100.20")  # -19.96 bps vs spot bid 100.00 -> blocked by default -5 bps gate

    async def custom_book(symbol, inst_type=InstrumentType.SPOT, depth=20):
        _ = await orig_book(symbol, inst_type, depth=depth)
        if inst_type == InstrumentType.PERP:
            return OrderBookSnapshot(
                venue=VenueId.OKX,
                symbol=symbol,
                bids=(PriceLevel(perp_ask_px - D("0.01"), D("100000")),),
                asks=(PriceLevel(perp_ask_px, D("100000")),),
                ts_ms=now_ms(),
            )
        return OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol=symbol,
            bids=(PriceLevel(D("100"), D("100000")),),
            asks=(PriceLevel(D("100.01"), D("100000")),),
            ts_ms=now_ms(),
        )

    gw.get_orderbook = custom_book
    gw.get_cached_orderbook = lambda sym, kind, max_age_ms=1000: None
    try:
        assert t.request.min_acceptable_basis_bps == D("-5")
        await engine.control(t.task_id, "start")
        async with asyncio.timeout(3):
            while t.status != "waiting_basis":
                await asyncio.sleep(0.01)
        assert not gw.requests
        assert t.attempts == 0
        assert "等待有利基差" in t.error
        assert t.basis_wait_count >= 1
        snap_wait = t.snapshot()
        assert snap_wait["status"] == "waiting_basis"
        assert snap_wait["min_acceptable_basis_bps"] == "-5"

        # Now recover the perp ask so effective basis becomes +10 bps >= -5 bps
        perp_ask_px = D("99.90")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap["failure_reason"]
        assert snap["locked_basis_status"] == "locked"
        assert snap["locked_entry_premium_bps"] == "0.00"
        assert D(snap["locked_entry_spread_pnl_usdt"]) == D("0.00")

        # Wait for progress worker to flush
        async with asyncio.timeout(3):
            await engine._progress_idle.wait()

        # Both progress alert and completion alert carry locked basis line
        progress_alerts = [a for a in alerts if a[0] == "market_snipe_progress"]
        complete_alerts = [a for a in alerts if a[0] == "market_snipe_completed"]
        assert progress_alerts and "🎯 开仓基差已锁定" in progress_alerts[0][2]
        assert complete_alerts and "🎯 开仓基差已锁定" in complete_alerts[0][2]

        # Restart must NOT replay historical alerts
        alerts.clear()
        await engine.shutdown()
        restarted = MarketSnipeEngine(
            store=engine.store,
            gateway_provider=lambda: asyncio.sleep(0, result=gw),
            risk=engine.risk,
            alert=alert,
        )
        await restarted.initialize()
        await asyncio.sleep(0.05)
        assert alerts == []
        await restarted.shutdown()
    finally:
        if engine._initialized:
            await engine.shutdown()


@pytest.mark.asyncio
async def test_market_snipe_legacy_sqlite_row_without_min_basis_loads_default(tmp_path):
    store = MarketSnipeStore(tmp_path / "legacy_snipe.sqlite3")
    await store.initialize()
    legacy_payload = {
        "task_id": "mslegacytask0000000001",
        "request": {
            "task_id": "mslegacytask0000000001",
            "ccy": "DOGE",
            "target_notional_usdt": "1000",
            "retry_interval_ms": 1000,
            "max_slippage_bps": "20",
            "max_unhedged_usdt": None,
            "auto_fit_leverage": True,
        },
        "status": "draft",
        "control": "pause",
        "error": "",
        "next_batch": "500",
        "current_batch": "0",
        "attempts": 0,
        "successes": 0,
        "last_capture_ms": None,
        "last_hedge_ms": None,
        "baseline_spot": "0",
        "baseline_perp": "0",
        "baseline_ts_ms": now_ms(),
        "reconciled_interest_base": "0",
        "completed_with_dust": False,
        "completion_note": "",
        "depth_wait_count": 0,
        "last_depth_wait_ts_ms": None,
        "created_ts_ms": now_ms(),
        "sequence": 0,
    }
    with sqlite3.connect(store.path) as db:
        db.execute(
            "INSERT INTO market_snipe_tasks VALUES (?,?)",
            (legacy_payload["task_id"], json.dumps(legacy_payload)),
        )
    engine = MarketSnipeEngine(
        store=store,
        gateway_provider=AsyncMock(),
        risk=SimpleNamespace(reconcile_blocked=False),
    )
    await engine.initialize()
    try:
        loaded = engine.tasks[legacy_payload["task_id"]]
        assert loaded.request.min_acceptable_basis_bps == D("-5")
        assert loaded.snapshot()["min_acceptable_basis_bps"] == "-5"
        # Explicit update changes min_acceptable_basis_bps
        updated = await engine.update_parameters(
            loaded.task_id,
            MarketSnipeUpdate(
                target_notional_usdt=D("1500"),
                retry_interval_ms=1000,
                max_slippage_bps=D("20"),
                min_acceptable_basis_bps=D("2.5"),
            ),
        )
        assert updated["min_acceptable_basis_bps"] == "2.5"
    finally:
        await engine.shutdown()


def test_market_snipe_plan_endpoint_includes_dual_taker_preview(tmp_path):
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.LIVE},
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        db_path=tmp_path / "state.sqlite3",
        dashboard_token="test-token",
    )

    async def get(path, params, auth):
        symbol = params["instId"]
        if path == "/api/v5/market/index-tickers":
            return [dict(instId=symbol, idxPx="1" if symbol == "USDT-USD" else "100")]
        row = dict(instId=symbol, tickSz=".01", lotSz="1", minSz="1", state="live", maxLmtSz="10000", maxMktSz="100000")
        if params["instType"] == "SWAP":
            row.update(ctType="linear", ctValCcy="SOL", ctVal=".1", maxMktSz="500")
        else:
            row.update(maxMktAmt="1200", lotSz=".01", minSz=".01")
        return [row]

    async def get_orderbook(symbol, inst_type, depth=20):
        if inst_type == InstrumentType.PERP:
            return _book(symbol, [("99.7", "100")], [("99.8", "100")])
        return _book(symbol, [("100.0", "100")], [("100.1", "100")])

    async def get_funding_snapshot(symbol):
        return FundingSnapshot(VenueId.OKX, symbol, D("-0.0005"), None, now_ms() + 3600_000, interval_hours=D("8"))

    async def get_all_borrow_rates():
        return {"SOL": BorrowRateSnapshot(VenueId.OKX, "SOL", D("0.0001"), D("10"))}

    with TestClient(app) as client:
        rt = app.state.runtimes[VenueId.OKX]
        rt.portfolio._get_market_gateway = AsyncMock(
            return_value=SimpleNamespace(
                http=SimpleNamespace(get=get),
                get_orderbook=get_orderbook,
                get_funding_snapshot=get_funding_snapshot,
                get_all_borrow_rates=get_all_borrow_rates,
            )
        )
        client.headers.update({"X-Dashboard-Token": "test-token"})
        res = client.get("/api/v2/market-snipe/plan", params={"ccy": "SOL", "target_notional_usdt": "1000"})
        assert res.status_code == 200
        body = res.json()
        assert body["est_market_premium_bps"] == "-20.00"
        assert body["est_effective_basis_bps"] == "20.04"
        assert D(body["est_entry_spread_pnl_usdt"]) > D("0")
        assert body["est_open_fee_usdt"] == "1.50"
        assert D(body["est_net_open_start_usdt"]) > D("0")
        assert body["est_open_breakeven_hours"] == "0.00"
        assert "loan_limit_note" not in body

        # Once the account is known, the preview says what OKX lends it of this coin.
        rt.portfolio._cached_borrow_map = {"SOL": BorrowRateSnapshot(
            VenueId.OKX, "SOL", D("0.0001"), D("10"), loan_quota=D("25"), used_limit=D("17"))}
        params = {"ccy": "SOL", "target_notional_usdt": "1000"}
        body = client.get("/api/v2/market-snipe/plan", params=params).json()
        assert "最多借给这个账户 25 SOL，已借 17，还能借约 800 U。启动时" in body["loan_limit_note"]
        params["target_notional_usdt"] = "800"
        assert "loan_limit_note" not in client.get("/api/v2/market-snipe/plan", params=params).json()
        rt.portfolio._cached_borrow_map = {"SOL": BorrowRateSnapshot(
            VenueId.OKX, "SOL", D("0.0001"), D("10"), loan_quota=D("25"), used_limit=D("24.5"))}
        body = client.get("/api/v2/market-snipe/plan", params=params).json()
        assert "还能借约 50 U。不到 100 U 算借满，启动后不会下单" in body["loan_limit_note"]


@pytest.mark.asyncio
async def test_portfolio_snapshot_batch_entry_basis_consistency_and_unavailable(tmp_path):
    market_store = MarketSnipeStore(tmp_path / "snipe.sqlite3")
    await market_store.initialize()
    await _capture_history(
        market_store,
        opened=now_ms() - 3600_000,
        spot_price="0.1000",
        perp_price="0.0990",
    )
    state_store = SqliteStateStore(tmp_path / "state.sqlite3")
    await state_store.initialize()

    # Spy on load_pairs_history to assert zero N+1 across 2 pairs
    batch_calls = 0
    orig_batch = market_store.load_pairs_history

    async def counted_batch(ccys):
        nonlocal batch_calls
        batch_calls += 1
        return await orig_batch(ccys)

    market_store.load_pairs_history = counted_batch  # type: ignore[method-assign]

    class PortfolioMockGw(_DetailMockGateway):
        async def get_tickers(self, inst_type):
            if inst_type == InstrumentType.SPOT:
                return {
                    "ALGO-USDT": TickerPriceSnapshot(symbol="ALGO-USDT", last=D("0.100"), bid=None, ask=None),
                    "XRP-USDT": TickerPriceSnapshot(symbol="XRP-USDT", last=D("2.000"), bid=None, ask=None),
                }
            return {
                "ALGO-USDT-SWAP": TickerPriceSnapshot(symbol="ALGO-USDT-SWAP", last=D("0.098"), bid=None, ask=None),
                "XRP-USDT-SWAP": TickerPriceSnapshot(symbol="XRP-USDT-SWAP", last=D("2.002"), bid=None, ask=None),
            }

        async def get_all_funding_snapshots(self, symbols=None):
            return {
                "ALGO-USDT-SWAP": FundingSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", D("-0.001"), None, now_ms() + 3600_000),
                "XRP-USDT-SWAP": FundingSnapshot(VenueId.OKX, "XRP-USDT-SWAP", D("0.001"), None, now_ms() + 3600_000),
            }

        async def get_all_borrow_rates(self):
            return {"ALGO": BorrowRateSnapshot(VenueId.OKX, "ALGO", D("0.0001"), D("10"))}

        async def get_candles(self, *args, **kwargs):
            return []

        async def get_instrument_meta(self, *args, **kwargs):
            raise RuntimeError("skip meta")

    creds = ExchangeCredentials("k", "s", "p", simulated=False)
    gw = PortfolioMockGw(
        ExchangeConfig(),
        creds,
        AsyncEventBus(),
        balances={
            "ALGO": SpotBalanceSnapshot(VenueId.OKX, "ALGO", D("-5000"), D("0"), D("5000")),
            "XRP": SpotBalanceSnapshot(VenueId.OKX, "XRP", D("100"), D("100"), D("0")),
        },
        positions=[
            PerpPositionSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", "ALGO", "USDT", D("5000"), mark_price=D("0.098")),
            PerpPositionSnapshot(VenueId.OKX, "XRP-USDT-SWAP", "XRP", "USDT", D("-100"), mark_price=D("2.002")),
        ],
        funding=FundingSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", D("-0.001"), None, now_ms() + 3600_000),
        borrow=BorrowRateSnapshot(VenueId.OKX, "ALGO", D("0.0001"), D("10")),
        interest_bills=[],
        funding_bills=[],
    )
    svc = OkxPortfolioService(
        env=Environment.LIVE,
        simulated=False,
        credentials_provider=lambda: creds,
        gateway_factory=lambda *_: gw,
        state_store=state_store,
        market_snipe_store=market_store,
    )
    try:
        summary = await svc.get_portfolio_snapshot(force_refresh=True)
        assert batch_calls == 1
        by_ccy = {p.base_ccy: p for p in summary.pairs}
        algo = by_ccy["ALGO"]
        xrp = by_ccy["XRP"]

        assert algo.basis_pnl_scope == "full"
        assert algo.entry_spot_vwap == "0.1"
        assert algo.entry_perp_vwap == "0.099"
        assert algo.entry_premium_bps == "-100.00"
        assert algo.entry_basis_pnl_usdt == "5.0000"
        # Current: (0.098 - 0.100) - (0.099 - 0.100) = -0.001 * 5000 = -5.0000
        assert algo.basis_floating_pnl_usd == "-5.0000"

        # Verify strict parity with pair-detail
        detail = await svc.get_portfolio_pair_detail(
            perp_symbol="ALGO-USDT-SWAP",
            spot_symbol="ALGO-USDT",
            direction=ArbDirection.NEGATIVE,
            state_store=state_store,
            market_snipe_store=market_store,
        )
        assert algo.entry_basis_pnl_usdt == detail.entry_basis_pnl_usdt

        # XRP has no history -> MUST be unavailable, NEVER fabricated as "0"
        assert xrp.basis_pnl_scope == "unavailable"
        assert xrp.entry_premium_bps is None
        assert xrp.entry_basis_pnl_usdt is None
        assert xrp.basis_floating_pnl_usd is None
    finally:
        await state_store.close()


@pytest.mark.asyncio
async def test_normal_open_task_completed_alert_contains_locked_basis_and_no_replay(
    tmp_path,
    okx_btc_spot_meta,
    okx_btc_perp_meta,
):
    from test_engine_simulation import SimulatedExchangeGateway, _book as sim_book, _make_config

    from funding_arb.core.enums import TaskState
    from funding_arb.execution.engine import ArbitrageExecutionEngine
    from funding_arb.monitor.notifier import BaseNotifier

    class CaptureNotifier(BaseNotifier):
        def __init__(self) -> None:
            self.messages: list[tuple[str, str]] = []

        async def send_alert(self, title: str, message: str, severity=None) -> bool:
            self.messages.append((title, message))
            return True

    cfg = _make_config(
        direction=ArbDirection.NEGATIVE,
        target_notional_usdt=D("600"),
        hedge_threshold_usdt=D("300"),
        min_acceptable_basis_bps=D("-2.0"),
    )
    cfg = cfg.model_copy(
        update={
            "system": cfg.system.model_copy(update={"state_db_path": str(tmp_path / "normal_task.sqlite3")}),
            "task": cfg.task.model_copy(update={"target_notional_usdt": None, "target_base_qty": D("0.01")}),
            "quoting": cfg.quoting.model_copy(update={"single_slice_usdt": D("1000")}),
        }
    )
    store = SqliteStateStore(tmp_path / "normal_task.sqlite3")
    await store.initialize()
    bus = AsyncEventBus()
    notifier = CaptureNotifier()
    now_clock = [2_000_000]
    gw = SimulatedExchangeGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        # Negative open: spot sell ~60018, perp buy ~60002 -> favorable discount!
        initial_spot_book=sim_book("BTC-USDT", "60015.0", "60018.0"),
        initial_perp_book=sim_book("BTC-USDT-SWAP", "60000.0", "60002.0"),
    )
    engine = ArbitrageExecutionEngine(
        cfg,
        gw,
        bus,
        state_store=store,
        notifier=notifier,
        tick_interval_sec=0.02,
        clock_ms=lambda: now_clock[0],
    )

    async def _drive() -> None:
        for _ in range(50):
            if engine.fsm.state == TaskState.RUNNING and gw.open_orders:
                break
            await asyncio.sleep(0.01)
        for _ in range(30):
            if engine.fsm.is_terminal:
                break
            now_clock[0] += 100
            await gw.fill_open_maker_order(D("0.01"), ts_ms=now_clock[0])
            await asyncio.sleep(0.02)

    try:
        await asyncio.gather(engine.start(), _drive())
        assert engine.fsm.state == TaskState.COMPLETED
        completed_alerts = [m for m in notifier.messages if m[0] == "Arbitrage Task Completed"]
        assert len(completed_alerts) == 1
        assert "🎯 开仓基差已锁定" in completed_alerts[0][1]

        # Re-running a fresh engine against the same COMPLETED task must refuse without replaying alerts
        notifier.messages.clear()
        engine2 = ArbitrageExecutionEngine(
            cfg,
            gw,
            AsyncEventBus(),
            state_store=store,
            notifier=notifier,
            tick_interval_sec=0.02,
        )
        with pytest.raises(Exception, match="COMPLETED|已完成"):
            await engine2.start()
        assert notifier.messages == []
    finally:
        await store.close()


def test_create_app_wires_portfolio_market_snipe_store(tmp_path):
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.LIVE},
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        db_path=tmp_path / "state.sqlite3",
        dashboard_token="test-token",
    )
    rt = app.state.runtimes[VenueId.OKX]
    assert rt.market_snipe is not None
    assert rt.portfolio.market_snipe_store is rt.market_snipe.store


@pytest.mark.asyncio
async def test_portfolio_cache_does_not_poison_market_snipe_entry_basis(tmp_path):
    market_store = MarketSnipeStore(tmp_path / "snipe.sqlite3")
    await market_store.initialize()
    await _capture_history(
        market_store,
        opened=now_ms() - 3600_000,
        spot_price="0.1000",
        perp_price="0.0990",
    )
    state_store = SqliteStateStore(tmp_path / "state.sqlite3")
    await state_store.initialize()

    class CacheTestGw(_DetailMockGateway):
        async def get_tickers(self, inst_type):
            if inst_type == InstrumentType.SPOT:
                return {"ALGO-USDT": TickerPriceSnapshot(symbol="ALGO-USDT", last=D("0.100"), bid=None, ask=None)}
            return {"ALGO-USDT-SWAP": TickerPriceSnapshot(symbol="ALGO-USDT-SWAP", last=D("0.098"), bid=None, ask=None)}

        async def get_all_funding_snapshots(self, symbols=None):
            return {"ALGO-USDT-SWAP": FundingSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", D("-0.001"), None, now_ms() + 3600_000)}

        async def get_all_borrow_rates(self):
            return {"ALGO": BorrowRateSnapshot(VenueId.OKX, "ALGO", D("0.0001"), D("10"))}

        async def get_candles(self, *args, **kwargs):
            return []

        async def get_instrument_meta(self, *args, **kwargs):
            raise RuntimeError("skip meta")

    creds = ExchangeCredentials("k", "s", "p", simulated=False)
    gw = CacheTestGw(
        ExchangeConfig(),
        creds,
        AsyncEventBus(),
        balances={"ALGO": SpotBalanceSnapshot(VenueId.OKX, "ALGO", D("-5000"), D("0"), D("5000"))},
        positions=[PerpPositionSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", "ALGO", "USDT", D("5000"), mark_price=D("0.098"))],
        funding=FundingSnapshot(VenueId.OKX, "ALGO-USDT-SWAP", D("-0.001"), None, now_ms() + 3600_000),
        borrow=BorrowRateSnapshot(VenueId.OKX, "ALGO", D("0.0001"), D("10")),
        interest_bills=[],
        funding_bills=[],
    )

    try:
        # 1) Wired service: background force_refresh=True without explicit arg populates & caches enriched basis.
        wired = OkxPortfolioService(
            env=Environment.LIVE,
            simulated=False,
            credentials_provider=lambda: creds,
            gateway_factory=lambda *_: gw,
            state_store=state_store,
            market_snipe_store=market_store,
            cache_ttl_sec=60.0,
        )
        fresh = await wired.get_portfolio_snapshot(force_refresh=True)
        cached = await wired.get_portfolio_snapshot(force_refresh=False)
        for snap in (fresh, cached):
            algo = next(p for p in snap.pairs if p.base_ccy == "ALGO")
            assert algo.basis_pnl_scope == "full"
            assert algo.entry_premium_bps == "-100.00"
            assert algo.basis_floating_pnl_usd == "-5.0000"
        assert wired._cached_portfolio_has_snipe_store is True

        # 2) Defensive cache bypass: unwired service caches without store; explicit store on refresh=False recomputes.
        unwired = OkxPortfolioService(
            env=Environment.LIVE,
            simulated=False,
            credentials_provider=lambda: creds,
            gateway_factory=lambda *_: gw,
            state_store=state_store,
            market_snipe_store=None,
            cache_ttl_sec=60.0,
        )
        stale = await unwired.get_portfolio_snapshot(force_refresh=True)
        assert unwired._cached_portfolio_has_snipe_store is False
        assert next(p for p in stale.pairs if p.base_ccy == "ALGO").basis_pnl_scope == "unavailable"

        recovered = await unwired.get_portfolio_snapshot(
            force_refresh=False,
            market_snipe_store=market_store,
        )
        algo_rec = next(p for p in recovered.pairs if p.base_ccy == "ALGO")
        assert unwired._cached_portfolio_has_snipe_store is True
        assert algo_rec.basis_pnl_scope == "full"
        assert algo_rec.entry_premium_bps == "-100.00"
        assert algo_rec.basis_floating_pnl_usd == "-5.0000"
    finally:
        await state_store.close()
