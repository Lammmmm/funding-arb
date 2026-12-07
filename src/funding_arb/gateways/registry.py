"""Gateway factory registry for plug-and-play multi-exchange expansion."""

import inspect

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.gateways.binance.gateway import BinanceExchangeGateway
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter

_GATEWAY_REGISTRY: dict[VenueId, type[BaseExchangeGateway]] = {
    VenueId.OKX: OkxExchangeGateway,
    VenueId.BINANCE: BinanceExchangeGateway,
}


def register_gateway(venue: VenueId, cls: type[BaseExchangeGateway]) -> None:
    """Register a custom or mock exchange gateway implementation."""
    _GATEWAY_REGISTRY[venue] = cls


def create_gateway(
    config: ExchangeConfig,
    credentials: ExchangeCredentials,
    event_bus: AsyncEventBus,
    *,
    rate_limiter: OkxRateLimiter | None = None,
) -> BaseExchangeGateway:
    """Instantiate the configured exchange gateway."""
    gateway_cls = _GATEWAY_REGISTRY.get(config.venue)
    if gateway_cls is None:
        raise ValueError(f"Unsupported exchange venue: {config.venue}")
    if rate_limiter is not None:
        sig = inspect.signature(gateway_cls.__init__)
        if "rate_limiter" in sig.parameters:
            return gateway_cls(
                config=config,
                credentials=credentials,
                event_bus=event_bus,
                rate_limiter=rate_limiter,  # type: ignore[call-arg]
            )
    return gateway_cls(config=config, credentials=credentials, event_bus=event_bus)
