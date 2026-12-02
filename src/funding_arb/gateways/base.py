"""Unified abstract exchange gateway contract for Spot/Margin and Perpetual venues."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from decimal import Decimal

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import InstrumentType, LegRole, LegType, MarginMode, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FillEvent,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
)


@dataclass(frozen=True, slots=True)
class GatewayCapabilities:
    """Declares venue-specific capabilities so the execution engine adapts cleanly."""

    venue: VenueId
    supports_native_amend: bool
    supports_unified_margin: bool
    supports_auto_borrow_repay: bool
    requires_internal_transfer: bool = False


class BaseExchangeGateway(ABC):
    """
    Abstract Exchange Gateway.

    ALL implementations MUST obey two golden rules:
    1. Every quantity entering or leaving this interface is in **BASE CURRENCY (`Decimal`)**,
       NEVER raw contract count (`sz`) or quote currency (`USDT`).
    2. WebSocket private streams MUST emit `OrderState` and deduplicatable `FillEvent` objects
       onto `self.event_bus`.
    """

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
    ) -> None:
        self.config = config
        self.credentials = credentials
        self.event_bus = event_bus
        self._meta_cache: dict[tuple[str, InstrumentType], InstrumentMeta] = {}

    @property
    @abstractmethod
    def capabilities(self) -> GatewayCapabilities:
        """Return static/configured capabilities of this exchange gateway."""

    # -------------------------------------------------------------------------
    # Lifecycle
    # -------------------------------------------------------------------------
    @abstractmethod
    async def connect(self) -> None:
        """Initialize HTTP session, load instrument metadata, and connect WS streams."""

    @abstractmethod
    async def close(self) -> None:
        """Gracefully close WS streams and HTTP sessions."""

    # -------------------------------------------------------------------------
    # Metadata & Account State
    # -------------------------------------------------------------------------
    @abstractmethod
    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        """Fetch and cache normalized instrument precision & contract multiplier metadata."""

    @abstractmethod
    async def get_account_health(self) -> AccountHealth:
        """Query unified account equity, available margin, and maintenance margin ratio."""

    @abstractmethod
    async def configure_account_for_arb(
        self,
        perp_symbol: str,
        leverage: int,
        margin_mode: MarginMode,
    ) -> None:
        """Verify unified account mode, set position mode (net), and set perp leverage."""

    @abstractmethod
    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        """
        Return signed net position in base currency (`+` for long/inventory, `-` for short/debt).
        - For SPOT/MARGIN: net balance (`equity - borrowed`) of `base_ccy`.
        - For PERP: signed position converted via `contracts * contract_val`.
        """

    # -------------------------------------------------------------------------
    # Market Data & Rates
    # -------------------------------------------------------------------------
    @abstractmethod
    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        """REST snapshot of top N order book levels."""

    @abstractmethod
    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        """Fetch current & predicted funding rate and next settlement timestamp."""

    @abstractmethod
    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        """Fetch current hourly borrow interest rate & max borrowable quota for `ccy`."""

    # -------------------------------------------------------------------------
    # Order Execution
    # -------------------------------------------------------------------------
    @abstractmethod
    async def place_order(self, req: OrderRequest) -> OrderState:
        """Submit a new Maker or Taker order."""

    @abstractmethod
    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        """Modify price and/or base quantity of an active order."""

    @abstractmethod
    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        """Cancel an active order by client_order_id or exchange_order_id."""

    @abstractmethod
    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        """Cancel all open orders on the given instrument. Returns count canceled."""

    @abstractmethod
    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        """Query latest state of a specific order via REST."""

    @abstractmethod
    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        """List all currently open orders on the given instrument via REST."""

    async def get_order_fills(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
        leg_type: LegType | None = None,
        leg_role: LegRole | None = None,
    ) -> list[FillEvent] | None:
        """
        Optional REST endpoint returning per-trade fills (`FillEvent` with real trade IDs)
        for a specific order. Returns `None` if unsupported by this gateway.
        """
        return None

    # -------------------------------------------------------------------------
    # WebSocket Subscriptions
    # -------------------------------------------------------------------------
    @abstractmethod
    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        """Subscribe to real-time L1/L5 order book updates (`OrderBookSnapshot` -> `event_bus`)."""

    @abstractmethod
    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        """Subscribe to real-time order & fill updates (`OrderState`, `FillEvent` -> `event_bus`)."""
