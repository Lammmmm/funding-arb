"""Shared pytest fixtures and reusable InMemoryMockGateway for agent simulation tests."""

from decimal import Decimal
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import InstrumentType, MarginMode, OrderStatus, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
)
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities


@pytest.fixture(autouse=True)
def isolated_risk_ledger(tmp_path, monkeypatch):
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "okx-risk.sqlite3"))
    monkeypatch.delenv("FUNDING_ARB_OKX_AUTO_REDUCE_LIVE", raising=False)


@pytest.fixture(autouse=True)
def ordinary_minute(monkeypatch):
    """Retry spacing must not depend on the minute the suite happens to run in."""
    monkeypatch.setattr(
        "funding_arb.execution.market_snipe.retry_delay_ms", lambda base_ms, ts_ms, running: base_ms
    )
    monkeypatch.setattr(
        "funding_arb.risk.market_snipe.sample_before_peak", lambda ts_ms, sampled_ts_ms: False
    )


@pytest.fixture(autouse=True)
def any_grade(monkeypatch):
    """Most fakes pay rates that are graded B. `test_market_snipe_grade_gate.py` tests the real rule."""
    monkeypatch.setattr("funding_arb.risk.market_snipe.REFUSED_GRADES", frozenset())


class InMemoryMockGateway(BaseExchangeGateway):
    """In-memory fake gateway allowing full execution & risk testing without network calls."""

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.placed_orders: list[OrderRequest] = []
        self.fail_next_orders: int = 0

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.MOCK,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        return self._meta_cache[(symbol, inst_type)]

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.MOCK,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("5000"),
            margin_ratio=Decimal("5.0"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        return Decimal("0")

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        raise NotImplementedError

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.MOCK,
            symbol=perp_symbol,
            funding_rate=Decimal("0.0002"),
            predicted_rate=Decimal("0.0002"),
            next_funding_ts_ms=1700000000000,
        )

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.MOCK,
            ccy=ccy,
            hourly_rate=Decimal("0.000005"),
            max_borrowable=Decimal("10"),
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed_orders.append(req)
        return OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=f"ex_{len(self.placed_orders)}",
            venue=req.venue,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            qty_base=req.qty_base,
            filled_qty_base=req.qty_base,
            status=OrderStatus.FILLED,
        )

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        raise NotImplementedError

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        return True

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        return 0

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        raise NotImplementedError

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        return []

    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        return None

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        return None


@pytest.fixture
def okx_btc_spot_meta() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("0.00001"),
        min_size=Decimal("0.00001"),
        is_contract=False,
        contract_val=Decimal("1"),
    )


@pytest.fixture
def okx_btc_perp_meta() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BTC-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="BTC",
        quote_ccy="USDT",
        tick_size=Decimal("0.1"),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        is_contract=True,
        contract_val=Decimal("0.01"),  # 1 contract = 0.01 BTC
    )
