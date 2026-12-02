"""OKX V5 Unified Account Exchange Gateway skeleton (Phase 1 primary target)."""

from decimal import Decimal

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import InstrumentType, MarginMode, VenueId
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
from funding_arb.gateways.okx.ws_manager import OkxWsManager


class OkxExchangeGateway(BaseExchangeGateway):
    """
    OKX V5 Unified Account Gateway.

    Supports:
    - Positive Arb: `SPOT` (or `MARGIN` cross) Buy + `SWAP` Short
    - Negative Arb: `MARGIN` (cross auto-borrow) Sell + `SWAP` Long
    - Native low-latency in-place order amendment (`POST /api/v5/trade/amend-order` or WS `amend-order`)
    """

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.ws = OkxWsManager(credentials=credentials, event_bus=event_bus)

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.OKX,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
            requires_internal_transfer=False,
        )

    async def connect(self) -> None:
        # TODO(WP-01): Create async HTTP client (httpx/aiohttp) with HMAC-SHA256 signer
        # and header `x-simulated-trading: 1` when `self.credentials.simulated` is True.
        raise NotImplementedError("TODO(WP-01): Implement OKX HTTP session & WS initialization")

    async def close(self) -> None:
        await self.ws.stop()

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        # TODO(WP-01): Call GET /api/v5/public/instruments and parse via `parse_okx_instrument_meta`
        raise NotImplementedError("TODO(WP-01): Implement OKX get_instrument_meta")

    async def get_account_health(self) -> AccountHealth:
        # TODO(WP-01): Call GET /api/v5/account/balance (`totalEq`, `isoEq`, `mgnRatio`, `availEq`)
        raise NotImplementedError("TODO(WP-01): Implement OKX get_account_health")

    async def configure_account_for_arb(
        self,
        perp_symbol: str,
        leverage: int,
        margin_mode: MarginMode,
    ) -> None:
        # TODO(WP-01):
        # 1. GET /api/v5/account/config -> verify `acctLv` in {"3", "4"} and `posMode == "net_mode"`,
        #    and `autoLoan == True` if running negative arbitrage.
        # 2. POST /api/v5/account/set-leverage for `perp_symbol`.
        raise NotImplementedError("TODO(WP-01): Implement OKX pre-trade account configuration")

    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        # TODO(WP-01):
        # - For SPOT/MARGIN: GET /api/v5/account/balance -> `eq` (net equity of base_ccy including liab)
        # - For PERP: GET /api/v5/account/positions -> `pos * ctVal`
        raise NotImplementedError("TODO(WP-01): Implement OKX get_net_position_base")

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        # TODO(WP-01): GET /api/v5/market/books?instId={symbol}&sz={depth}
        raise NotImplementedError("TODO(WP-01): Implement OKX get_orderbook")

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        # TODO(WP-01): GET /api/v5/public/funding-rate?instId={perp_symbol}
        # Compute interval_hours = (fundingTime - prevFundingTime) or (nextFundingTime - fundingTime) / 3600_000
        raise NotImplementedError("TODO(WP-01): Implement OKX get_funding_snapshot")

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        # TODO(WP-01): GET /api/v5/account/interest-limits?ccy={ccy}
        raise NotImplementedError("TODO(WP-01): Implement OKX get_borrow_rate")

    async def place_order(self, req: OrderRequest) -> OrderState:
        # TODO(WP-01): Build payload via `build_okx_order_payload` -> POST /api/v5/trade/order
        # Map OKX error 51019 -> `PostOnlyRejectedError`, 51008 -> `InsufficientMarginError`.
        raise NotImplementedError("TODO(WP-01): Implement OKX place_order")

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        # TODO(WP-01): POST /api/v5/trade/amend-order (`newPx`, `newSz` converted via meta)
        raise NotImplementedError("TODO(WP-01): Implement OKX amend_order")

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        # TODO(WP-01): POST /api/v5/trade/cancel-order
        raise NotImplementedError("TODO(WP-01): Implement OKX cancel_order")

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        # TODO(WP-01): Fetch open orders & batch cancel via POST /api/v5/trade/cancel-batch-orders
        raise NotImplementedError("TODO(WP-01): Implement OKX cancel_all_orders")

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        # TODO(WP-01): GET /api/v5/trade/order
        raise NotImplementedError("TODO(WP-01): Implement OKX get_order")

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        # TODO(WP-01): GET /api/v5/trade/orders-pending
        raise NotImplementedError("TODO(WP-01): Implement OKX get_open_orders")

    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        await self.ws.subscribe_books(instruments)

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        await self.ws.subscribe_orders(instruments)
