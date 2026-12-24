"""Tests for held-position pair detail (`GET /api/portfolio/pair-detail`) & UI modal."""

from decimal import Decimal
from dataclasses import asdict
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
from funding_arb.storage.market_snipe import MarketSnipeStore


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

        # Actual entry spread already includes the 0.50 sweep loss.
        # Fees 0.65 minus entry spread (0.10 - 0.1001) * 5000 = 1.15.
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
        # A single leg cannot establish a paired entry spread or net cost.
        assert detail.open_total_cost_usdt is None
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

        # The HTTP route must include the separate capture store, not only the legacy audit.
        market_store = app.state.runtimes[VenueId.OKX].market_snipe.store
        client.portal.call(lambda: _capture_history(market_store, opened=now_ms() - 10000))
        captured = client.get(
            "/api/portfolio/pair-detail?perp_symbol=ALGO-USDT-SWAP&direction=negative",
            headers={"X-Dashboard-Token": "tok"},
        )
        assert captured.status_code == 200
        assert captured.json()["open_orders_found"]
        assert Decimal(captured.json()["open_total_cost_usdt"]) == Decimal("5.65")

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


@pytest.mark.asyncio
@pytest.mark.parametrize("direction", [ArbDirection.POSITIVE, ArbDirection.NEGATIVE])
@pytest.mark.parametrize("buy_price,sell_price,spread,cost", [
    ("100", "101", "1.5", "-0.85"),
    ("101", "100", "-1.5", "2.15"),
    ("100", "100", "0", "0.65"),
])
async def test_entry_cost_uses_direction_and_paired_quantity(
    tmp_path, direction, buy_price, sell_price, spread, cost
):
    store = SqliteStateStore(tmp_path / "direction.sqlite3")
    await store.initialize()
    try:
        await store.save_task_config(
            "entry", "{}", state=TaskState.COMPLETED, venue=VenueId.OKX,
            spot_symbol="ALGO-USDT", perp_symbol="ALGO-USDT-SWAP",
            direction=direction, action=ArbAction.OPEN, maker_leg=LegType.SPOT,
        )
        spot_buy = direction == ArbDirection.POSITIVE
        for is_spot, qty, is_buy, fee in [
            (True, "2", spot_buy, "0.4"), (False, "1.5", not spot_buy, "0.25")
        ]:
            await store.save_order_record(PersistedOrderRecord(
                task_id="entry",
                order=OrderState(
                    client_order_id="spot" if is_spot else "perp",
                    exchange_order_id="ex-spot" if is_spot else "ex-perp",
                    venue=VenueId.OKX,
                    symbol="ALGO-USDT" if is_spot else "ALGO-USDT-SWAP",
                    inst_type=InstrumentType.SPOT if is_spot else InstrumentType.PERP,
                    side=OrderSide.BUY if is_buy else OrderSide.SELL,
                    order_type=OrderType.MARKET, price=None,
                    qty_base=Decimal(qty), filled_qty_base=Decimal(qty),
                    avg_fill_price=Decimal(buy_price if is_buy else sell_price),
                    fee_paid=Decimal(fee), fee_ccy="USDT", status=OrderStatus.FILLED,
                    created_ts_ms=now_ms() - 1000,
                ),
                leg_type=LegType.SPOT if is_spot else LegType.PERP,
                leg_role=LegRole.MAKER if is_spot else LegRole.TAKER,
                purpose=OrderPurpose_MAKER() if is_spot else OrderPurpose_TAKER(),
            ))
        svc = OkxPortfolioService(
            env=Environment.LIVE, simulated=False,
            credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
            state_store=store,
        )
        detail = await svc.get_portfolio_pair_detail(
            perp_symbol="ALGO-USDT-SWAP", direction=direction,
        )
        assert Decimal(detail.entry_basis_pnl_usdt) == Decimal(spread)
        assert Decimal(detail.open_total_cost_usdt) == Decimal(cost)
        # No fabricated execution slippage when historic references are unavailable.
        assert detail.open_slippage_usdt is None
    finally:
        await store.close()


async def _capture_history(
    store, *, opened, tid="capture", reference=True, complete=True,
    spot_price="0.10", perp_price="0.101",
):
    await store.put(
        "tasks",
        tid,
        dict(
            task_id=tid,
            request=dict(ccy="ALGO"),
            status="completed",
            created_ts_ms=opened - 3600000,
        ),
    )
    for leg, price, ref, side, fee in [
        ("spot", spot_price, "0.101", OrderSide.SELL, "0.4"),
        ("perp", perp_price, "0.1005", OrderSide.BUY, "0.25"),
    ]:
        cid = f"{tid}-{leg}"
        order = OrderState(
            client_order_id=cid,
            exchange_order_id=f"ex-{cid}",
            venue=VenueId.OKX,
            symbol="ALGO-USDT-SWAP" if leg == "perp" else "ALGO-USDT",
            inst_type=InstrumentType.PERP if leg == "perp" else InstrumentType.MARGIN,
            side=side,
            order_type=OrderType.MARKET,
            price=None,
            qty_base=Decimal("5000"),
            filled_qty_base=Decimal("5000"),
            avg_fill_price=Decimal(price),
            fee_paid=Decimal("99"),
            fee_ccy="USDT",
            status=OrderStatus.FILLED,
            created_ts_ms=opened - 20,
            updated_ts_ms=opened + 20,
        )
        await store.put(
            "orders",
            tid,
            dict(
                task_id=tid,
                state=asdict(order),
                reference_price=ref if reference else None,
            ),
            cid,
        )
        fill = FillEvent(
            fill_id=cid,
            client_order_id=cid,
            exchange_order_id=order.exchange_order_id,
            venue=VenueId.OKX,
            symbol=order.symbol,
            inst_type=order.inst_type,
            leg_type=LegType.PERP if leg == "perp" else LegType.SPOT,
            leg_role=LegRole.TAKER if leg == "perp" else LegRole.MAKER,
            side=side,
            fill_price=Decimal(price),
            fill_qty_base=Decimal("5000" if complete else "2500"),
            fee=Decimal(fee),
            fee_ccy="USDT",
            is_maker=False,
            ts_ms=opened + (10 if leg == "perp" else 0),
        )
        await store.put("fills", tid, dict(task_id=tid, fill=asdict(fill)), cid)
        # Repeated delivery cannot inflate the cost or quantity.
        await store.put("fills", tid, dict(task_id=tid, fill=asdict(fill)), cid)


@pytest.mark.asyncio
@pytest.mark.parametrize("reference,complete", [(True, True), (False, True), (True, False)])
@pytest.mark.parametrize("spot_price,perp_price,slippage,spread,cost,net", [
    ("0.10", "0.101", "7.5", "-5", "5.65", "4.25"),
    ("0.102", "0.099", "-12.5", "15", "-14.35", "24.25"),
    ("0.102", "0.101", "-2.5", "5", "-4.35", "14.25"),
    ("0.10", "0.099", "-2.5", "5", "-4.35", "14.25"),
    # Both fills worse than their own references, yet sell-high/buy-low overall.
    ("0.1009", "0.1006", "1", "1.5", "-0.85", "10.75"),
])
async def test_capture_pair_cost_uses_real_fills_and_actual_opening_window(
    tmp_path, reference, complete, spot_price, perp_price, slippage, spread, cost, net
):
    opened = now_ms() - 3600000
    market = MarketSnipeStore(tmp_path / "capture.sqlite3")
    await market.initialize()
    await _capture_history(
        market, opened=opened, reference=reference, complete=complete,
        spot_price=spot_price, perp_price=perp_price,
    )
    # A task with no fills must not change the opening timestamp.
    await market.put(
        "tasks",
        "empty",
        dict(
            task_id="empty",
            request=dict(ccy="ALGO"),
            status="stopped",
            created_ts_ms=opened - 10000,
        ),
    )
    gw = _DetailMockGateway(
        ExchangeConfig(),
        ExchangeCredentials("k", "s", "p", simulated=False),
        AsyncEventBus(),
        balances={
            "ALGO": SpotBalanceSnapshot(
                VenueId.OKX, "ALGO", Decimal("-5001"), Decimal("-5001"), Decimal("5001")
            )
        },
        positions=[
            PerpPositionSnapshot(
                VenueId.OKX,
                "ALGO-USDT-SWAP",
                "ALGO",
                "USDT",
                Decimal("5000"),
                mark_price=Decimal("0.1"),
            )
        ],
        funding=FundingSnapshot(
            VenueId.OKX,
            "ALGO-USDT-SWAP",
            Decimal("-0.001"),
            None,
            next_funding_ts_ms=now_ms() + 10000,
            mark_price=Decimal("0.1"),
        ),
        borrow=BorrowRateSnapshot(
            VenueId.OKX, "ALGO", Decimal("0.0001"), max_borrowable=Decimal("10000")
        ),
        interest_bills=[
            dict(billId="old", ts=str(opened - 1), ccy="ALGO", interest="99"),
            dict(billId="new", ts=str(opened + 1000), ccy="ALGO", interest="1"),
        ],
        funding_bills=[
            dict(
                billId="fund", ts=str(opened + 2000), instId="ALGO-USDT-SWAP", ccy="USDT", pnl="10"
            )
        ],
    )
    svc = OkxPortfolioService(
        env=Environment.LIVE,
        simulated=False,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
        gateway_factory=lambda *_: gw,
    )
    d = await svc.get_portfolio_pair_detail(perp_symbol="ALGO-USDT-SWAP", market_snipe_store=market)
    assert d.open_orders_found and d.open_spot_order_count == d.open_perp_order_count == 1
    assert d.opened_since_ts_ms == opened
    assert d.bill_scope_label == "本次持仓周期（自开仓时间起）"
    assert Decimal(d.paid_interest_base) == 1 and d.interest_bill_count == 1
    assert Decimal(d.spot_open_vwap) == Decimal(spot_price)
    if complete:
        assert Decimal(d.open_total_fee_usdt) == Decimal("0.65")  # Not snapshot's 198.
        assert Decimal(d.entry_basis_pnl_usdt) == Decimal(spread)
        assert Decimal(d.open_total_cost_usdt) == Decimal(cost)
        assert Decimal(d.net_realized_carry_usdt) == Decimal(net)
        if reference:
            assert Decimal(d.open_slippage_usdt) == Decimal(slippage)  # Both market legs.
            assert d.open_slippage_source == "order_reference"
            assert not d.warnings
        else:
            # Entry accounting needs actual fills, not historic quote snapshots.
            assert d.open_slippage_usdt is None
            assert any("执行滑点暂不计算" in w for w in d.warnings)
    else:
        assert d.open_total_cost_usdt is None and d.net_realized_carry_usdt is None
        assert d.open_total_fee_usdt is None
        assert any("净成本暂不计算" in w for w in d.warnings)


@pytest.mark.asyncio
async def test_capture_history_resets_after_legacy_close_and_deduplicates_orders(tmp_path):
    opened = now_ms() - 3600000
    market = MarketSnipeStore(tmp_path / "capture.sqlite3")
    await market.initialize()
    await _capture_history(market, opened=opened, tid="old")
    await _capture_history(market, opened=opened + 2000, tid="new")
    legacy = SqliteStateStore(tmp_path / "legacy.sqlite3")
    await legacy.initialize()
    try:
        await legacy.save_task_config(
            "close",
            "{}",
            state=TaskState.COMPLETED,
            venue=VenueId.OKX,
            spot_symbol="ALGO-USDT",
            perp_symbol="ALGO-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            maker_leg=LegType.SPOT,
        )
        close = OrderState(
            "closed",
            "ex-closed",
            VenueId.OKX,
            "ALGO-USDT-SWAP",
            InstrumentType.PERP,
            OrderSide.SELL,
            OrderType.MARKET,
            None,
            Decimal("5000"),
            filled_qty_base=Decimal("5000"),
            avg_fill_price=Decimal("0.1"),
            created_ts_ms=opened + 1000,
            updated_ts_ms=opened + 1000,
        )
        await legacy.save_order_record(
            PersistedOrderRecord(
                "close",
                close,
                LegType.PERP,
                LegRole.TAKER,
                OrderPurpose_TAKER(),
            )
        )
        # Simulate the same captured order also present in the old audit store.
        from funding_arb.server.portfolio import _market_open_records

        _, orders, _, _, _ = _market_open_records(await market.load_pair_history("ALGO"))
        for rec in orders:
            await legacy.save_order_record(rec)
        svc = OkxPortfolioService(
            env=Environment.LIVE,
            simulated=False,
            credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
            state_store=legacy,
        )
        d = await svc.get_portfolio_pair_detail(
            perp_symbol="ALGO-USDT-SWAP", market_snipe_store=market
        )
        assert d.opened_since_ts_ms == opened + 2000
        assert d.open_spot_order_count == d.open_perp_order_count == 1
        assert Decimal(d.open_total_fee_usdt) == Decimal("0.65")
        assert Decimal(d.open_total_cost_usdt) == Decimal("5.65")
        opposite = await svc.get_portfolio_pair_detail(
            perp_symbol="ALGO-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            market_snipe_store=market,
        )
        assert not opposite.open_orders_found and opposite.open_total_cost_usdt is None
    finally:
        await legacy.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("skew_ms", [0, 1])
@pytest.mark.parametrize("has_current", [True, False])
async def test_position_creation_excludes_prior_cycle_without_local_close(tmp_path, skew_ms, has_current):
    opened = now_ms() - 3600000
    market = MarketSnipeStore(tmp_path / "cycles.sqlite3")
    await market.initialize()
    # A manual close and immediate reopen are absent from the local task log.
    await _capture_history(market, opened=opened - 5000, tid="old", spot_price="0.50")
    if has_current:
        await _capture_history(market, opened=opened - 10 - skew_ms, tid="current")
        await _capture_history(market, opened=opened + 3000, tid="add")
    gw = _DetailMockGateway(
        ExchangeConfig(venue=VenueId.OKX),
        ExchangeCredentials("k", "s", "p", simulated=False),
        AsyncEventBus(),
        balances={"ALGO": SpotBalanceSnapshot(
            VenueId.OKX, "ALGO", Decimal("-10000"), Decimal("-10000"), Decimal("10000")
        )},
        positions=[PerpPositionSnapshot(
            VenueId.OKX, "ALGO-USDT-SWAP", "ALGO", "USDT", Decimal("10000"),
            mark_price=Decimal("0.1"), created_ts_ms=opened,
        )],
        funding=FundingSnapshot(
            VenueId.OKX, "ALGO-USDT-SWAP", Decimal("-0.001"), None,
            next_funding_ts_ms=now_ms() + 10000, mark_price=Decimal("0.1"),
        ),
        borrow=BorrowRateSnapshot(VenueId.OKX, "ALGO", Decimal("0.0001"), Decimal("10000")),
        interest_bills=[
            dict(billId="before", ts=str(opened - 1), ccy="ALGO", interest="90"),
            dict(billId="current", ts=str(opened), ccy="ALGO", interest="1"),
        ],
        funding_bills=[
            dict(billId="previous", ts=str(opened - 1), instId="ALGO-USDT-SWAP", pnl="999"),
            dict(billId="settled", ts=str(opened + 100), instId="ALGO-USDT-SWAP", pnl="20"),
        ],
    )
    svc = OkxPortfolioService(
        env=Environment.LIVE, simulated=False,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
        gateway_factory=lambda *_: gw,
    )
    d = await svc.get_portfolio_pair_detail(perp_symbol="ALGO-USDT-SWAP", market_snipe_store=market)
    assert d.opened_since_ts_ms == opened
    assert d.funding_bill_count == d.interest_bill_count == 1
    assert Decimal(d.realized_funding_usdt) == 20
    assert Decimal(d.paid_interest_usdt) == Decimal("0.1")
    if has_current:
        assert d.open_spot_order_count == d.open_perp_order_count == 2
        assert Decimal(d.open_total_fee_usdt) == Decimal("1.30")
        assert Decimal(d.entry_basis_pnl_usdt) == -10
        assert Decimal(d.net_realized_carry_usdt) == Decimal("8.60")
    else:
        assert not d.open_orders_found
        assert d.net_realized_carry_usdt is None

    # The table's entry VWAP and detail's fees must refer to the same cycle.
    summary = await svc.get_portfolio_snapshot()
    pair = summary.pairs[0]
    pair.spot_price = pair.perp_price = "0.1"
    svc.apply_entry_basis(
        summary, await svc._load_entry_orders(summary, state_store=None, market_snipe_store=market))
    assert pair.entry_basis_pnl_usdt == d.entry_basis_pnl_usdt
    if has_current:
        assert Decimal(pair.entry_spot_vwap) == Decimal(d.spot_open_vwap)
    else:
        assert pair.entry_spot_vwap is d.spot_open_vwap is None
