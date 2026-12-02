"""OKX V5 WebSocket Manager skeleton (Public + Private channels)."""

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import InstrumentType
from funding_arb.core.events import AsyncEventBus


class OkxWsManager:
    """
    Manages OKX V5 Public (`books5`) and Private (`orders`) WebSocket connections.

    Implementation Checklist for Agent (WP-02):
    - Authenticate private socket with HMAC-SHA256 signature (`timestamp + 'GET' + '/users/self/verify'`).
    - Maintain 20s heartbeat (`ping` -> `pong` string frame).
    - Auto-reconnect with exponential backoff and replay channel subscriptions.
    - Convert `books5` pushes -> `OrderBookSnapshot` -> `event_bus.publish(...)`.
    - Convert `orders` pushes -> `OrderState` AND `FillEvent` (using `fillId` / `tradeId` when
      `fillSz > 0`, converting `SWAP` contracts to `qty_base = fillSz * ctVal`) -> `event_bus.publish(...)`.
    """

    def __init__(self, credentials: ExchangeCredentials, event_bus: AsyncEventBus) -> None:
        self.credentials = credentials
        self.event_bus = event_bus
        self._running = False

    async def start(self) -> None:
        # TODO(WP-02): Establish public & private WebSocket tasks
        raise NotImplementedError("TODO(WP-02): Implement OKX V5 WebSocket connection lifecycle")

    async def stop(self) -> None:
        self._running = False

    async def subscribe_books(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        # TODO(WP-02): Subscribe to `books5` or `bbo-tbt` channel
        raise NotImplementedError("TODO(WP-02): Implement OKX orderbook subscription")

    async def subscribe_orders(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        # TODO(WP-02): Subscribe to private `orders` channel for SPOT, MARGIN, SWAP
        raise NotImplementedError("TODO(WP-02): Implement OKX private orders/fills subscription")
