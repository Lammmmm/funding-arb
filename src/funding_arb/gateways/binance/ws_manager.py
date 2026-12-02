"""Binance WebSocket & ListenKey Manager skeleton (Phase 2)."""

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import InstrumentType
from funding_arb.core.events import AsyncEventBus


class BinanceWsManager:
    """
    Manages Binance Market Streams (`@bookTicker` / `@depth5@100ms`) and User Data Streams.

    Implementation Checklist for Agent (WP-07):
    - Create & renew `listenKey` every 25 minutes (`POST/PUT /papi/v1/listenKey` or Spot/FAPI).
    - Subscribe to Spot & USD-M market depth streams and publish `OrderBookSnapshot`.
    - Parse `executionReport` (Spot/Margin) and `ORDER_TRADE_UPDATE` (UM Perp) into
      normalized `OrderState` and `FillEvent` (`t` tradeId deduplication).
    """

    def __init__(self, credentials: ExchangeCredentials, event_bus: AsyncEventBus) -> None:
        self.credentials = credentials
        self.event_bus = event_bus
        self._running = False

    async def start(self) -> None:
        raise NotImplementedError("TODO(WP-07): Implement Binance WebSocket & listenKey lifecycle")

    async def stop(self) -> None:
        self._running = False

    async def subscribe_books(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        raise NotImplementedError("TODO(WP-07): Implement Binance depth/bookTicker stream")

    async def subscribe_orders(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        raise NotImplementedError("TODO(WP-07): Implement Binance User Data Stream handler")
