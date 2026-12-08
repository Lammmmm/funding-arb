"""Tests for held-position pair detail (`GET /api/portfolio/pair-detail`) & UI modal."""

from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountHealth,
    BorrowRateSnapshot,
    FillEvent,
    FundingSnapshot,
    HedgeLatencySample,
    OrderState,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    TickerPriceSnapshot,
    now_ms,
)
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.server.app import create_app
from funding_arb.server.portfolio import OkxPortfolioService
from funding_arb.storage.state_store import PersistedOrderRecord, SqliteStateStore


class _DetailMockGateway(BaseExchangeGateway):
    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        balances: dict[str, SpotBalanceSnapshot],
        positions: list[PerpPositionSnapshot],
        funding: FundingSnapshot,
        borrow: BorrowRateSnapshot,
        interest_bills: list[dict[str, Any]],
        funding_bills: list[dict[str, Any]],
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self._balances = balances
        self._positions = positions
        self._funding = funding
        self._borrow = borrow
        self._interest_bills = interest_bills
        self._funding_bills = funding_bills
        self.bill_calls: list[dict[str, Any]] = []

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.OKX,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> Any:
        raise NotImplementedError

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("2000"),
            adjusted_equity_usd=Decimal("1800"),
            available_margin_usd=Decimal("900"),
            initial_margin_usd=Decimal("600"),
            maintenance_margin_usd=Decimal("150"),
            margin_ratio=Decimal("8.5"),
            ts_ms=now_ms(),
        )

    async def get_account_health_and_balances(
        self,
    ) -> tuple[AccountHealth, dict[str, SpotBalanceSnapshot]]:
        return await self.get_account_health(), self._balances

    async def get_all_swap_positions(self) -> list[PerpPositionSnapshot]:
        return self._positions

    async def get_all_funding_snapshots(
        self, *, symbols: list[str] | None = None
    ) -> dict[str, FundingSnapshot]:
        return {self._funding.symbol: self._funding}

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return self._funding

    async def get_all_borrow_rates(
        self, *, assets: list[str] | None = None
    ) -> dict[str, BorrowRateSnapshot]:
        return {self._borrow.ccy: self._borrow}

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return self._borrow

    async def get_tickers(self, inst_type: InstrumentType) -> dict[str, TickerPriceSnapshot]:
        base = self._funding.symbol.split("-")[0]
        px = self._funding.mark_price or Decimal("1")
        if inst_type == InstrumentType.SPOT:
            sym = f"{base}-USDT"
            return {sym: TickerPriceSnapshot(symbol=sym, last=px, bid=px, ask=px)}
        return {
            self._funding.symbol: TickerPriceSnapshot(
                symbol=self._funding.symbol, last=px, bid=px, ask=px
            )
        }

    async def get_premium_history_candles(self, *args: Any, **kwargs: Any) -> list[Any]:
        return []

    async def get_candles(self, *args: Any, **kwargs: Any) -> list[Any]:
        return []

    async def get_account_bills(
        self,
        bill_type: str | None = None,
        *,
        ccy: str | None = None,
        inst_type: str | None = None,
        after: str | None = None,
        begin: int | None = None,
        end: int | None = None,
        limit: int = 100,
        archive: bool = False,
    ) -> list[dict[str, Any]]:
        self.bill_calls.append(
            {"bill_type": bill_type, "ccy": ccy, "inst_type": inst_type, "archive": archive}
        )
        if bill_type == "7":
            return list(self._interest_bills)
        if bill_type == "8":
            return list(self._funding_bills)
        return []

    async def configure_account_for_arb(self, *args: Any, **kwargs: Any) -> None:
        return None

    async def get_net_position_base(self, *args: Any, **kwargs: Any) -> Decimal:
        return Decimal("0")

    async def get_orderbook(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def place_order(self, req: Any) -> Any:
        raise NotImplementedError

    async def amend_order(self, req: Any) -> Any:
        raise NotImplementedError

    async def cancel_order(self, *args: Any, **kwargs: Any) -> bool:
        return True

    async def cancel_all_orders(self, *args: Any, **kwargs: Any) -> int:
        return 0

    async def get_order(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    async def get_open_orders(self, *args: Any, **kwargs: Any) -> list[Any]:
        return []

    async def subscribe_market_data(self, instruments: Any) -> None:
        return None

    async def subscribe_private_streams(self, instruments: Any) -> None:
        return None


@pytest.mark.asyncio
async def test_pair_detail_negative_arb_computes_interest_fees_sweep_slippage_and_funding(
    tmp_path: Path,
) -> None:
    now = now_ms()
    open_ts = now - 6 * 3600 * 1000
    next_funding_ts = now + 2 * 3600 * 1000

    store = SqliteStateStore(tmp_path / "state.sqlite3")
    await store.initialize()
    try:
        # Earlier closed cycle (should be ignored for the active open cycle)
        await store.save_task_config(
            "t-old-open",
            "{}",
            state=TaskState.COMPLETED,
            venue=VenueId.OKX,
            spot_symbol="ALGO-USDT",
            perp_symbol="ALGO-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="t-old-open",
                order=OrderState(
                    client_order_id="old-mk",
                    exchange_order_id="ex-old-mk",
                    venue=VenueId.OKX,
                    symbol="ALGO-USDT",
                    inst_type=InstrumentType.MARGIN,
                    side=OrderSide.SELL,
                    order_type=OrderType.POST_ONLY,
                    price=Decimal("0.10"),
                    qty_base=Decimal("1000"),
                    filled_qty_base=Decimal("1000"),
                    avg_fill_price=Decimal("0.10"),
                    fee_paid=Decimal("9.99"),
                    fee_ccy="USDT",
                    status=OrderStatus.FILLED,
                    created_ts_ms=open_ts - 48 * 3600 * 1000,
                    updated_ts_ms=open_ts - 48 * 3600 * 1000,
                ),
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                purpose=OrderPurpose_MAKER(),
            )
        )
        await store.save_task_config(
            "t-old-close",
            "{}",
            state=TaskState.COMPLETED,
            venue=VenueId.OKX,
            spot_symbol="ALGO-USDT",
            perp_symbol="ALGO-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            maker_leg=LegType.SPOT,
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="t-old-close",
                order=OrderState(
                    client_order_id="old-cl",
                    exchange_order_id="ex-old-cl",
                    venue=VenueId.OKX,
                    symbol="ALGO-USDT",
                    inst_type=InstrumentType.MARGIN,
                    side=OrderSide.BUY,
                    order_type=OrderType.POST_ONLY,
                    price=Decimal("0.10"),
                    qty_base=Decimal("1000"),
                    filled_qty_base=Decimal("1000"),
                    avg_fill_price=Decimal("0.10"),
                    fee_paid=Decimal("0.50"),
                    fee_ccy="USDT",
                    status=OrderStatus.FILLED,
                    created_ts_ms=open_ts - 24 * 3600 * 1000,
                    updated_ts_ms=open_ts - 24 * 3600 * 1000,
                ),
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                purpose=OrderPurpose_MAKER(),
            )
        )

        # Active open cycle
        await store.save_task_config(
            "t-cur-open",
            "{}",
            state=TaskState.COMPLETED,
            venue=VenueId.OKX,
            spot_symbol="ALGO-USDT",
            perp_symbol="ALGO-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="t-cur-open",
                order=OrderState(
                    client_order_id="cur-mk-1",
                    exchange_order_id="ex-cur-mk-1",
                    venue=VenueId.OKX,
                    symbol="ALGO-USDT",
                    inst_type=InstrumentType.MARGIN,
                    side=OrderSide.SELL,
                    order_type=OrderType.POST_ONLY,
                    price=Decimal("0.1000"),
                    qty_base=Decimal("5000"),
                    filled_qty_base=Decimal("5000"),
                    avg_fill_price=Decimal("0.1000"),
                    fee_paid=Decimal("0.4000"),
                    fee_ccy="USDT",
                    status=OrderStatus.FILLED,
                    created_ts_ms=open_ts,
                    updated_ts_ms=open_ts + 1000,
                ),
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                purpose=OrderPurpose_MAKER(),
            )
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="t-cur-open",
                order=OrderState(
                    client_order_id="cur-tk-1",
                    exchange_order_id="ex-cur-tk-1",
                    venue=VenueId.OKX,
                    symbol="ALGO-USDT-SWAP",
                    inst_type=InstrumentType.PERP,
                    side=OrderSide.BUY,
                    order_type=OrderType.MARKET,
                    price=None,
                    qty_base=Decimal("5000"),
                    filled_qty_base=Decimal("5000"),
                    avg_fill_price=Decimal("0.1001"),
                    fee_paid=Decimal("0.2500"),
                    fee_ccy="USDT",
                    status=OrderStatus.FILLED,
                    created_ts_ms=open_ts + 1200,
                    updated_ts_ms=open_ts + 1500,
                ),
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                purpose=OrderPurpose_TAKER(),
            )
        )
        # Multi-level taker fills: 3000 @ 0.1000, 2000 @ 0.10025 -> sweep = 0.50 USDT
        await store.save_fill(
            "t-cur-open",
            FillEvent(
                venue=VenueId.OKX,
                fill_id="f1",
                client_order_id="cur-tk-1",
                exchange_order_id="ex-cur-tk-1",
                symbol="ALGO-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                side=OrderSide.BUY,
                fill_price=Decimal("0.1000"),
                fill_qty_base=Decimal("3000"),
                fee=Decimal("0.15"),
                fee_ccy="USDT",
                is_maker=False,
                ts_ms=open_ts + 1300,
            ),
        )
        await store.save_fill(
            "t-cur-open",
            FillEvent(
                venue=VenueId.OKX,
                fill_id="f2",
                client_order_id="cur-tk-1",
                exchange_order_id="ex-cur-tk-1",
                symbol="ALGO-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                side=OrderSide.BUY,
                fill_price=Decimal("0.10025"),
                fill_qty_base=Decimal("2000"),
                fee=Decimal("0.10"),
                fee_ccy="USDT",
                is_maker=False,
                ts_ms=open_ts + 1400,
            ),
        )

        gw = _DetailMockGateway(
            ExchangeConfig(),
            ExchangeCredentials("k", "s", "p", simulated=False),
            AsyncEventBus(),
            balances={
                "ALGO": SpotBalanceSnapshot(
                    venue=VenueId.OKX,
                    ccy="ALGO",
                    equity_base=Decimal("-5001"),
                    cash_balance_base=Decimal("-5001"),
                    liability_base=Decimal("5001"),
                    interest_base=Decimal("0.25"),
                    equity_usd=Decimal("-500.1"),
                )
            },
            positions=[
                PerpPositionSnapshot(
                    venue=VenueId.OKX,
                    symbol="ALGO-USDT-SWAP",
                    base_ccy="ALGO",
                    quote_ccy="USDT",
                    position_base=Decimal("5000"),
                    avg_price=Decimal("0.1001"),
                    mark_price=Decimal("0.10"),
                )
            ],
            funding=FundingSnapshot(
                venue=VenueId.OKX,
                symbol="ALGO-USDT-SWAP",
                funding_rate=Decimal("-0.001"),
                predicted_rate=Decimal("-0.0008"),
                next_funding_ts_ms=next_funding_ts,
                interval_hours=Decimal("4"),
                mark_price=Decimal("0.10"),
                index_price=Decimal("0.10"),
            ),
            borrow=BorrowRateSnapshot(
                venue=VenueId.OKX,
                ccy="ALGO",
                hourly_rate=Decimal("0.0001"),
                max_borrowable=Decimal("10000"),
            ),
            interest_bills=[
                # Old bill before active open should be filtered out
                {
                    "billId": "ib-old",
                    "ts": str(open_ts - 3600 * 1000),
                    "ccy": "ALGO",
                    "interest": "99",
                    "balChg": "-99",
                },
                {
                    "billId": "ib-2",
                    "ts": str(open_ts + 2 * 3600 * 1000),
                    "ccy": "ALGO",
                    "interest": "0.5",
                    "balChg": "-0.5",
                },
                {
                    "billId": "ib-1",
                    "ts": str(open_ts + 1 * 3600 * 1000),
                    "ccy": "ALGO",
                    "interest": "0.5",
                    "balChg": "-0.5",
                },
            ],
            funding_bills=[
                {
                    "billId": "fb-1",
                    "ts": str(open_ts + 4 * 3600 * 1000),
                    "instId": "ALGO-USDT-SWAP",
                    "ccy": "USDT",
                    "pnl": "1.25",
                    "balChg": "1.25",
                    "px": "0.10",
                }
            ],
        )
        svc = OkxPortfolioService(
            env=Environment.LIVE,
            simulated=False,
            credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
            gateway_factory=lambda *_: gw,
            state_store=store,
        )

        detail = await svc.get_portfolio_pair_detail(
            perp_symbol="ALGO-USDT-SWAP",
            spot_symbol="ALGO-USDT",
            direction=ArbDirection.NEGATIVE,
            state_store=store,
            force_refresh=True,
        )

        # 1. Interest: 5001 * 0.0001 = 0.5001 ALGO/h = 0.05001 USDT/h; paid = 1.0 ALGO = 0.10 USDT
        assert Decimal(detail.hourly_interest_est_base) == Decimal("0.50010000")
        assert Decimal(detail.hourly_interest_est_usdt) == Decimal("0.050010")
        assert Decimal(detail.latest_interest_bill_base) == Decimal("0.50000000")
        assert Decimal(detail.paid_interest_base) == Decimal("1.00000000")
        assert Decimal(detail.paid_interest_usdt) == Decimal("0.100000")
        assert detail.interest_bill_count == 2
        assert Decimal(detail.accrued_interest_base) == Decimal("0.25000000")

        # 2. Open fees + sweep slippage: 0.40 + 0.25 = 0.65 fees, 0.50 sweep -> 1.15 total
        assert detail.open_orders_found is True
        assert Decimal(detail.open_spot_fee_usdt) == Decimal("0.400000")
        assert Decimal(detail.open_perp_fee_usdt) == Decimal("0.250000")
        assert Decimal(detail.open_total_fee_usdt) == Decimal("0.650000")
        assert detail.open_slippage_source == "taker_fills_sweep"
        assert Decimal(detail.open_slippage_usdt) == Decimal("0.500000")
        assert Decimal(detail.open_total_cost_usdt) == Decimal("1.150000")

        # 3. Funding: 1.25 realized, next est = -5000 * 0.10 * (-0.001) = +0.50 USDT
        assert Decimal(detail.realized_funding_usdt) == Decimal("1.250000")
        assert detail.funding_bill_count == 1
        assert detail.next_funding_ts_ms == next_funding_ts
        assert detail.funding_interval_hours == 4
        assert Decimal(detail.estimated_next_funding_usdt) == Decimal("0.5000")

        # Net = 1.25 - 0.10 - 1.15 = 0.0000
        assert Decimal(detail.net_realized_carry_usdt) == Decimal("0.0000")
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_pair_detail_prefers_hedge_metrics_and_handles_missing_credentials(
    tmp_path: Path,
) -> None:
    now = now_ms()
    store = SqliteStateStore(tmp_path / "hm.sqlite3")
    await store.initialize()
    try:
        await store.save_task_config(
            "t-hm",
            "{}",
            state=TaskState.COMPLETED,
            venue=VenueId.OKX,
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            maker_leg=LegType.SPOT,
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id="t-hm",
                order=OrderState(
                    client_order_id="mk-btc",
                    exchange_order_id="ex-mk-btc",
                    venue=VenueId.OKX,
                    symbol="BTC-USDT",
                    inst_type=InstrumentType.SPOT,
                    side=OrderSide.BUY,
                    order_type=OrderType.POST_ONLY,
                    price=Decimal("50000"),
                    qty_base=Decimal("0.02"),
                    filled_qty_base=Decimal("0.02"),
                    avg_fill_price=Decimal("50000"),
                    fee_paid=Decimal("0.20"),
                    fee_ccy="USDT",
                    status=OrderStatus.FILLED,
                    created_ts_ms=now - 3600 * 1000,
                    updated_ts_ms=now - 3600 * 1000,
                ),
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                purpose=OrderPurpose_MAKER(),
            )
        )
        await store.record_hedge_metric(
            HedgeLatencySample(
                task_id="t-hm",
                symbol="BTC-USDT-SWAP",
                maker_fill_ts_ms=now - 3600 * 1000,
                taker_submit_ts_ms=now - 3600 * 1000 + 20,
                taker_done_ts_ms=now - 3600 * 1000 + 80,
                submit_latency_ms=20,
                total_latency_ms=80,
                slippage_bps=Decimal("3.0"),
                unhedged_usdt=Decimal("1000"),
                succeeded=True,
                timed_out=False,
            )
        )
        svc = OkxPortfolioService(
            env=Environment.LIVE,
            simulated=False,
            credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
            state_store=store,
        )
        detail = await svc.get_portfolio_pair_detail(
            perp_symbol="BTC-USDT-SWAP",
            spot_symbol="BTC-USDT",
            direction=ArbDirection.POSITIVE,
            state_store=store,
        )
        assert detail.open_slippage_source == "hedge_metrics"
        assert Decimal(detail.open_slippage_usdt) == Decimal("0.300000")
        assert Decimal(detail.open_total_cost_usdt) == Decimal("0.500000")
        assert detail.realized_funding_usdt is None
        assert detail.paid_interest_usdt is None
        assert any("未配置账户" in w for w in detail.warnings)
    finally:
        await store.close()


def test_api_pair_detail_endpoint_and_frontend_position_mode(tmp_path: Path) -> None:
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.LIVE},
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        db_path=tmp_path / "api.sqlite3",
        dashboard_token="tok",
    )
    with TestClient(app) as client:
        unauth = client.get("/api/portfolio/pair-detail?perp_symbol=ALGO-USDT-SWAP")
        assert unauth.status_code == 401

        res = client.get(
            "/api/portfolio/pair-detail?perp_symbol=ALGO-USDT-SWAP&spot_symbol=ALGO-USDT&direction=negative",
            headers={"X-Dashboard-Token": "tok"},
        )
        assert res.status_code == 200, res.text
        body = res.json()
        assert body["base_ccy"] == "ALGO"
        assert body["direction"] == "negative"
        assert body["realized_funding_usdt"] is None

        html = client.get("/").text
        js = client.get("/static/app.js").text
        assert 'id="dm-position-section"' in html
        assert 'id="dm-pos-interest-tbody"' in html
        assert 'id="dm-pos-funding-tbody"' in html
        assert "loadPositionDetail" in js
        assert 'data-mode="position"' in js


def OrderPurpose_MAKER():
    from funding_arb.core.enums import OrderPurpose

    return OrderPurpose.MAKER


def OrderPurpose_TAKER():
    from funding_arb.core.enums import OrderPurpose

    return OrderPurpose.TAKER
