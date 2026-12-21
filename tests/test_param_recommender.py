"""Tests for smart task parameter recommendation, history query, API endpoint, and UI contract."""

from decimal import Decimal
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import (
    AppConfig,
    ExchangeConfig,
    HedgingConfig,
    QuotingConfig,
    RiskConfig,
    TaskTargetConfig,
)
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegType,
    OrderSide,
    TakerOrderMode,
    VenueId,
)
from funding_arb.core.exceptions import GatewayError
from funding_arb.core.types import (
    HedgeLatencySample,
    InstrumentMeta,
    OrderBookSnapshot,
    PriceLevel,
    now_ms,
)
from funding_arb.gateways.base import GatewayCapabilities
from funding_arb.server.app import create_app
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.param_recommender import (
    compute_book_depth_metrics,
    recommend_task_params,
    round_clean_usdt,
    summarize_historical_hedge_metrics,
)


def _make_book(
    symbol: str,
    inst_type: InstrumentType,
    bid: str,
    ask: str,
    level_usdt: str,
    *,
    step_bps: str = "1.5",
    levels: int = 8,
) -> OrderBookSnapshot:
    bid_px = Decimal(bid)
    ask_px = Decimal(ask)
    step = Decimal(step_bps) / Decimal("10000")
    notional = Decimal(level_usdt)
    bids = []
    asks = []
    for i in range(levels):
        b_px = bid_px * (Decimal("1") - step * Decimal(i))
        a_px = ask_px * (Decimal("1") + step * Decimal(i))
        bids.append(PriceLevel(price=b_px, qty_base=notional / b_px))
        asks.append(PriceLevel(price=a_px, qty_base=notional / a_px))
    return OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=inst_type,
        bids=tuple(bids),
        asks=tuple(asks),
        ts_ms=now_ms(),
    )


def _make_meta(
    symbol: str,
    inst_type: InstrumentType,
    *,
    min_size: str = "1",
    contract_val: str = "1",
    is_contract: bool = False,
    min_notional: str = "0",
    max_market_notional: str | None = None,
) -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=inst_type,
        base_ccy=symbol.split("-")[0],
        quote_ccy="USDT",
        tick_size=Decimal("0.0001"),
        lot_size=Decimal("1"),
        min_size=Decimal(min_size),
        min_notional=Decimal(min_notional),
        is_contract=is_contract,
        contract_val=Decimal(contract_val),
        max_market_notional=Decimal(max_market_notional) if max_market_notional else None,
    )


def _validate_app_config(rec, *, direction: ArbDirection, action: ArbAction) -> AppConfig:
    return AppConfig(
        exchange=ExchangeConfig(
            venue=VenueId.OKX,
            leverage=rec.leverage,
            margin_leverage=rec.margin_leverage,
        ),
        task=TaskTargetConfig(
            task_id="test-rec-001",
            symbol_base="STRK",
            spot_symbol="STRK-USDT",
            perp_symbol="STRK-USDT-SWAP",
            direction=direction,
            action=action,
            target_notional_usdt=rec.target_notional_usdt,
            maker_leg=rec.maker_leg,
        ),
        quoting=QuotingConfig(
            single_slice_usdt=rec.single_slice_usdt,
            min_acceptable_basis_bps=rec.min_acceptable_basis_bps,
        ),
        hedging=HedgingConfig(
            hedge_threshold_usdt=rec.hedge_threshold_usdt,
            max_unhedged_sec=float(rec.max_unhedged_sec),
            adverse_move_bps=rec.adverse_move_bps,
            taker_order_type=rec.taker_order_type,
            max_slippage_bps=rec.max_slippage_bps,
        ),
        risk=RiskConfig(hard_max_unhedged_usdt=rec.hard_max_unhedged_usdt),
    )


def test_round_clean_usdt_steps() -> None:
    assert round_clean_usdt(Decimal("1234")) == Decimal("1250")
    assert round_clean_usdt(Decimal("320")) == Decimal("325")
    assert round_clean_usdt(Decimal("146")) == Decimal("150")
    assert round_clean_usdt(Decimal("62")) == Decimal("60")
    assert round_clean_usdt(Decimal("7.4")) == Decimal("7")
    assert round_clean_usdt(Decimal("0.456")) == Decimal("0.46")


@pytest.mark.parametrize("target", ["15", "500", "1000", "2000", "5000", "10000", "100000"])
def test_target_scaling_preserves_invariants(target: str) -> None:
    tgt = Decimal(target)
    rec = recommend_task_params(
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.OPEN,
        maker_leg=LegType.SPOT,
        target_notional_usdt=tgt,
    )
    cfg = _validate_app_config(rec, direction=ArbDirection.NEGATIVE, action=ArbAction.OPEN)
    assert cfg.quoting.single_slice_usdt <= cfg.risk.hard_max_unhedged_usdt
    assert cfg.hedging.hedge_threshold_usdt < cfg.risk.hard_max_unhedged_usdt
    assert rec.single_slice_usdt <= tgt
    if tgt >= Decimal("500"):
        assert rec.hard_max_unhedged_usdt >= rec.single_slice_usdt * Decimal("2")
    assert rec.taker_order_type == TakerOrderMode.MARKET


def test_deep_vs_thin_orderbook_adapts_all_parameters() -> None:
    deep_perp = _make_book("PEPE-USDT-SWAP", InstrumentType.PERP, "1.0000", "1.0001", "5000", step_bps="1")
    deep_spot = _make_book("PEPE-USDT", InstrumentType.SPOT, "1.0000", "1.0001", "5000", step_bps="1")
    thin_perp = _make_book("BERA-USDT-SWAP", InstrumentType.PERP, "1.0000", "1.0010", "120", step_bps="6")
    thin_spot = _make_book("BERA-USDT", InstrumentType.SPOT, "1.0000", "1.0012", "120", step_bps="6")

    deep_rec = recommend_task_params(
        direction=ArbDirection.POSITIVE,
        action=ArbAction.OPEN,
        target_notional_usdt=Decimal("5000"),
        spot_book=deep_spot,
        perp_book=deep_perp,
    )
    thin_rec = recommend_task_params(
        direction=ArbDirection.POSITIVE,
        action=ArbAction.OPEN,
        target_notional_usdt=Decimal("5000"),
        spot_book=thin_spot,
        perp_book=thin_perp,
    )

    assert deep_rec.liquidity_tier == "deep"
    assert thin_rec.liquidity_tier == "thin"
    assert deep_rec.single_slice_usdt > thin_rec.single_slice_usdt
    assert deep_rec.max_unhedged_sec == 12
    assert thin_rec.max_unhedged_sec == 6
    assert thin_rec.adverse_move_bps > deep_rec.adverse_move_bps
    assert thin_rec.max_slippage_bps >= deep_rec.max_slippage_bps


def test_historical_hedge_metrics_shrinks_high_timeout_symbol() -> None:
    ts = now_ms()
    # <5 samples ignored
    few = [
        HedgeLatencySample(
            task_id="t1",
            symbol="NEW-USDT-SWAP",
            maker_fill_ts_ms=ts - 1000,
            taker_submit_ts_ms=ts - 500,
            taker_done_ts_ms=ts,
            submit_latency_ms=500,
            total_latency_ms=1000,
            slippage_bps=Decimal("30"),
            unhedged_usdt=Decimal("200"),
            succeeded=True,
            timed_out=True,
        )
        for _ in range(4)
    ]
    assert summarize_historical_hedge_metrics(few, symbol="NEW-USDT-SWAP", now_ts_ms=ts) is None

    # High P90 slippage & timeout rate like historical BERA/BIGTIME
    bad = [
        HedgeLatencySample(
            task_id="t2",
            symbol="BERA-USDT-SWAP",
            maker_fill_ts_ms=ts - 1000 * (i + 1),
            taker_submit_ts_ms=ts - 500 * (i + 1),
            taker_done_ts_ms=ts,
            submit_latency_ms=4000,
            total_latency_ms=6000,
            slippage_bps=Decimal("15") if i >= 5 else Decimal("4"),
            unhedged_usdt=Decimal("250"),
            succeeded=True,
            timed_out=(i < 5),
        )
        for i in range(10)
    ]
    stats = summarize_historical_hedge_metrics(bad, symbol="BERA-USDT-SWAP", now_ts_ms=ts)
    assert stats is not None
    assert stats.sample_count == 10
    assert stats.safe_notional_cap_usdt == Decimal("150")

    deep_perp = _make_book("BERA-USDT-SWAP", InstrumentType.PERP, "1.0000", "1.0001", "5000", step_bps="1")
    deep_spot = _make_book("BERA-USDT", InstrumentType.SPOT, "1.0000", "1.0001", "5000", step_bps="1")
    rec = recommend_task_params(
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.OPEN,
        target_notional_usdt=Decimal("5000"),
        spot_book=deep_spot,
        perp_book=deep_perp,
        historical_stats=stats,
    )
    assert rec.liquidity_tier == "thin"
    assert rec.single_slice_usdt <= Decimal("150")
    assert rec.max_unhedged_sec == 6
    assert rec.max_slippage_bps >= Decimal("20")


def test_open_vs_close_basis_and_warning() -> None:
    # Negative open: sell spot (best ask 1.0000), buy perp (best ask 1.0015) -> -15bps
    spot = _make_book("STRK-USDT", InstrumentType.MARGIN, "0.9998", "1.0000", "3000")
    perp = _make_book("STRK-USDT-SWAP", InstrumentType.PERP, "1.0013", "1.0015", "3000")
    rec_open = recommend_task_params(
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.OPEN,
        target_notional_usdt=Decimal("5000"),
        spot_book=spot,
        perp_book=perp,
    )
    assert Decimal("-25.0") <= rec_open.min_acceptable_basis_bps < Decimal("-15.0")
    assert rec_open.basis_warning is not None

    rec_close_offline = recommend_task_params(
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.CLOSE,
        target_notional_usdt=Decimal("5000"),
    )
    assert rec_close_offline.min_acceptable_basis_bps == Decimal("-50.0")
    assert rec_close_offline.basis_warning is None


def test_exchange_market_cap_min_contract_and_tier_leverage() -> None:
    perp_meta = _make_meta(
        "BABY-USDT-SWAP",
        InstrumentType.PERP,
        min_size="1",
        contract_val="10",
        is_contract=True,
        max_market_notional="300",
    )
    spot_meta = _make_meta("BABY-USDT", InstrumentType.MARGIN, min_size="1", min_notional="5")
    perp = _make_book("BABY-USDT-SWAP", InstrumentType.PERP, "1.0000", "1.0002", "5000")
    spot = _make_book("BABY-USDT", InstrumentType.MARGIN, "1.0000", "1.0002", "5000")
    rec = recommend_task_params(
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.OPEN,
        target_base_qty=Decimal("5000"),
        spot_book=spot,
        perp_book=perp,
        spot_meta=spot_meta,
        perp_meta=perp_meta,
        tier_perp_leverage=8,
        tier_margin_leverage=5,
    )
    assert rec.single_slice_usdt <= Decimal("150")
    assert rec.leverage == 8
    assert rec.margin_leverage == 5
    assert rec.tier_leverage_applied is True
    assert rec.target_notional_usdt > Decimal("4900")


def test_depth_metrics_handles_empty_book() -> None:
    m = compute_book_depth_metrics(None, OrderSide.BUY)
    assert m.mid_price is None
    assert m.depth_10bps_usdt == Decimal("0")


@pytest.mark.asyncio
async def test_state_store_query_hedge_metrics_for_symbol(tmp_path: Path) -> None:
    store = SqliteStateStore(tmp_path / "metrics.sqlite3")
    await store.initialize()
    ts = now_ms()
    try:
        for sym, age_ms in [
            ("STRK-USDT-SWAP", 1000),
            ("strk-usdt-swap", 2000),
            ("STRK-USDT-SWAP", 40 * 86400 * 1000),
            ("BTC-USDT-SWAP", 1000),
        ]:
            await store.record_hedge_metric(
                HedgeLatencySample(
                    task_id="t1",
                    symbol=sym,
                    maker_fill_ts_ms=ts - age_ms,
                    taker_submit_ts_ms=ts - age_ms + 100,
                    taker_done_ts_ms=ts - age_ms + 250,
                    submit_latency_ms=100,
                    total_latency_ms=250,
                    slippage_bps=Decimal("2.5"),
                    unhedged_usdt=Decimal("100"),
                    succeeded=True,
                    timed_out=False,
                )
            )
        rows = await store.query_hedge_metrics_for_symbol(
            "STRK-USDT-SWAP", since_ts_ms=ts - 30 * 86400 * 1000
        )
        assert len(rows) == 2
        assert all(r.symbol.upper() == "STRK-USDT-SWAP" for r in rows)
    finally:
        await store.close()


class _FakeRecommendGateway:
    def __init__(self, fail_books: bool = False) -> None:
        self.fail_books = fail_books
        self.capabilities = GatewayCapabilities(
            venue=VenueId.OKX,
            supports_unified_margin=True,
            supports_native_amend=True,
            supports_auto_borrow_repay=True,
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def get_orderbook(self, symbol: str, inst_type: InstrumentType, depth: int = 20):
        if self.fail_books:
            raise GatewayError("book down")
        if inst_type == InstrumentType.PERP:
            return _make_book(symbol, inst_type, "0.5000", "0.5001", "2500", step_bps="2")
        return _make_book(symbol, inst_type, "0.4999", "0.5001", "2500", step_bps="2")

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType):
        return _make_meta(
            symbol,
            inst_type,
            min_size="1",
            contract_val="10" if inst_type == InstrumentType.PERP else "1",
            is_contract=(inst_type == InstrumentType.PERP),
        )


def test_api_recommend_params_and_ui_contract(tmp_path: Path) -> None:
    db = tmp_path / "api.sqlite3"
    app = create_app(
        db_path=db,
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=False),
        risk_alert_enabled=False,
        portfolio_gateway_factory=lambda _cfg, _c, _bus: _FakeRecommendGateway(fail_books=False),
    )
    with TestClient(app) as client:
        r = client.get(
            "/api/tasks/recommend-params",
            params={
                "perp_symbol": "STRK-USDT-SWAP",
                "direction": "negative",
                "action": "open",
                "target_notional_usdt": "5000",
                "venue": "okx",
            },
        )
        assert r.status_code == 200, r.text
        body = r.json()
        assert Decimal(body["single_slice_usdt"]) <= Decimal(body["hard_max_unhedged_usdt"])
        assert Decimal(body["hedge_threshold_usdt"]) < Decimal(body["hard_max_unhedged_usdt"])
        assert body["taker_order_type"] == "market"
        assert body["summary_notes"]

        r_base = client.get(
            "/api/tasks/recommend-params",
            params={
                "perp_symbol": "STRK-USDT-SWAP",
                "direction": "positive",
                "action": "close",
                "target_base_qty": "2000",
            },
        )
        assert r_base.status_code == 200, r_base.text
        assert Decimal(r_base.json()["target_notional_usdt"]) > Decimal("900")
        assert Decimal(r_base.json()["min_acceptable_basis_bps"]) <= Decimal("-30.0")

        bad = client.get(
            "/api/tasks/recommend-params",
            params={"perp_symbol": "STRK-USDT-SWAP", "target_notional_usdt": "-1"},
        )
        assert bad.status_code == 400

        bad_dir = client.get(
            "/api/tasks/recommend-params",
            params={"perp_symbol": "STRK-USDT-SWAP", "direction": "sideways"},
        )
        assert bad_dir.status_code == 400

        html = client.get("/").text
        assert 'id="task-recommend-meta"' in html
        assert "智能重算全部参数" in html
        js = client.get("/static/app.js").text
        assert "/api/tasks/recommend-params" in js

    # Graceful fallback when orderbook endpoint fails
    app_fallback = create_app(
        db_path=tmp_path / "fallback.sqlite3",
        dashboard_token="",
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=False),
        risk_alert_enabled=False,
        portfolio_gateway_factory=lambda _cfg, _c, _bus: _FakeRecommendGateway(fail_books=True),
    )
    with TestClient(app_fallback) as client:
        r_fb = client.get(
            "/api/tasks/recommend-params",
            params={
                "perp_symbol": "STRK-USDT-SWAP",
                "direction": "negative",
                "action": "open",
                "target_notional_usdt": "5000",
            },
        )
        assert r_fb.status_code == 200, r_fb.text
        assert Decimal(r_fb.json()["single_slice_usdt"]) >= Decimal("300")
