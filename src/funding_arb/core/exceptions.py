"""Hierarchical exception system for exchange gateways, execution, and risk guards."""


class FundingArbError(Exception):
    """Root exception for all funding arbitrage errors."""


class ConfigValidationError(FundingArbError):
    """Invalid strategy or system configuration."""


class GatewayError(FundingArbError):
    """Base error for exchange REST/WebSocket operations."""

    def __init__(self, message: str, *, code: str | None = None, retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


class RateLimitError(GatewayError):
    """Exchange HTTP 429 or endpoint rate limit exceeded."""

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message, code=code, retryable=True)


class NetworkTransientError(GatewayError):
    """Timeout, connection reset, or 5xx gateway error."""

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message, code=code, retryable=True)


class PostOnlyRejectedError(GatewayError):
    """Maker order rejected because it would cross the book and take liquidity."""

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message, code=code, retryable=True)


class OrderNotFoundError(GatewayError):
    """Order already filled or canceled when attempting amend/cancel."""


class InsufficientMarginError(GatewayError):
    """Insufficient available collateral or borrow quota."""


class PrecisionConstraintError(FundingArbError):
    """Order quantity is below exchange min_qty or min_notional after rounding."""


class InvalidStateTransitionError(FundingArbError):
    """Illegal finite state machine transition."""


class PreTradeCheckError(FundingArbError):
    """Account mode, leverage, margin ratio, or borrow quota failed pre-flight validation."""


class LeggingEmergencyError(FundingArbError):
    """Critical failure hedging accumulated exposure on the Taker leg."""
