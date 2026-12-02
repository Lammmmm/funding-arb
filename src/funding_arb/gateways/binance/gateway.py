"""Binance Exchange Gateway skeleton (Phase 2 expansion target)."""

from decimal import Decimal

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import AccountMode, InstrumentType, MarginMode, VenueId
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
from funding_arb.gateways.binance.ws_manager import BinanceWsManager


class BinanceExchangeGateway(BaseExchangeGateway):
    """
    Binance Gateway supporting both:
    1. Portfolio Margin (`AccountMode.PORTFOLIO_MARGIN`, `/papi/v1/...`) — shared unified collateral.
    2. Classic Split (`AccountMode.CLASSIC_SPLIT`, Spot/Cross-Margin + USD-M Futures).
    """

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.ws = BinanceWsManager(credentials=credentials, event_bus=event_bus)

    @property
    def capabilities(self) -> GatewayCapabilities:
        is_pm = self.config.account_mode == AccountMode.PORTFOLIO_MARGIN
        return GatewayCapabilities(
            venue=VenueId.BINANCE,
            supports_native_amend=True,  # Native PUT on UM Futures; cancelReplace on Spot
            supports_unified_margin=is_pm,
            supports_auto_borrow_repay=True,
            requires_internal_transfer=not is_pm,
        )

    async def connect(self) -> None:
        raise NotImplementedError("TODO(WP-07): Implement Binance HTTP & WS connect")

    async def close(self) -> None:
        await self.ws.stop()

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        raise NotImplementedError("TODO(WP-07): Implement Binance exchangeInfo parser")

    async def get_account_health(self) -> AccountHealth:
        raise NotImplementedError("TODO(WP-07): Implement Binance uniMMR / account health")

    async def configure_account_for_arb(
        self,
        perp_symbol: str,
        leverage: int,
        margin_mode: MarginMode,
    ) -> None:
        raise NotImplementedError("TODO(WP-07): Implement Binance dualSidePosition=false & leverage")

    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        raise NotImplementedError("TODO(WP-07): Implement Binance net asset / UM position query")

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        raise NotImplementedError("TODO(WP-07): Implement Binance depth snapshot")

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        raise NotImplementedError("TODO(WP-07): Implement Binance premiumIndex & fundingInfo")

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        raise NotImplementedError("TODO(WP-07): Implement Binance next-hourly-interest-rate")

    async def place_order(self, req: OrderRequest) -> OrderState:
        raise NotImplementedError("TODO(WP-07): Implement Binance place_order via mapper")

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        raise NotImplementedError("TODO(WP-07): Implement Binance PUT order / cancelReplace")

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        raise NotImplementedError("TODO(WP-07): Implement Binance cancel_order")

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        raise NotImplementedError("TODO(WP-07): Implement Binance openOrders cancel")

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        raise NotImplementedError("TODO(WP-07): Implement Binance get_order")

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        raise NotImplementedError("TODO(WP-07): Implement Binance get_open_orders")

    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        await self.ws.subscribe_books(instruments)

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        await self.ws.subscribe_orders(instruments)
