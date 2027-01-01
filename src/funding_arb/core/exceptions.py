"""Hierarchical exception system for exchange gateways, execution, and risk guards."""

from decimal import Decimal


class FundingArbError(Exception):
    """Root exception for all funding arbitrage errors."""


class ConfigValidationError(FundingArbError):
    """Invalid strategy or system configuration."""


class GatewayError(FundingArbError):
    """Base error for exchange REST/WebSocket operations."""

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        retryable: bool = False,
        outcome_unknown: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.outcome_unknown = outcome_unknown


class RateLimitError(GatewayError):
    """Exchange HTTP 429 or endpoint rate limit exceeded."""

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message, code=code, retryable=True, outcome_unknown=False)


class NetworkTransientError(GatewayError):
    """Timeout, connection reset, or 5xx gateway error."""

    # There was no connection, so not a byte of the request left this machine.
    never_sent = False

    def __init__(
        self,
        message: str,
        *,
        code: str | None = None,
        outcome_unknown: bool = True,
    ) -> None:
        super().__init__(
            message,
            code=code,
            retryable=True,
            outcome_unknown=outcome_unknown,
        )


class OrderOutcomeUnknownError(GatewayError):
    """Order submission outcome is unknown after network/server ambiguity."""

    def __init__(
        self,
        message: str,
        *,
        client_order_id: str = "",
        code: str | None = None,
    ) -> None:
        super().__init__(message, code=code, retryable=False, outcome_unknown=True)
        self.client_order_id = client_order_id


class PostOnlyRejectedError(GatewayError):
    """Maker order rejected because it would cross the book and take liquidity."""

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message, code=code, retryable=True)


class OrderNotFoundError(GatewayError):
    """Order already filled or canceled when attempting amend/cancel."""


class InsufficientMarginError(GatewayError):
    """Insufficient available collateral or borrow quota."""


class PermissionDeniedError(GatewayError):
    """Non-recoverable API key permission, signature, IP, or account-mode error."""

    def __init__(self, message: str, *, code: str | None = None) -> None:
        super().__init__(message, code=code, retryable=False, outcome_unknown=False)


class PrecisionConstraintError(FundingArbError):
    """Order quantity is below exchange min_qty or min_notional after rounding."""


class InvalidStateTransitionError(FundingArbError):
    """Illegal finite state machine transition."""


class PreTradeCheckError(FundingArbError):
    """Account mode, leverage, margin ratio, or borrow quota failed pre-flight validation."""


class InsufficientBorrowError(PreTradeCheckError):
    """Insufficient borrow quota or borrow unsupported for negative arbitrage."""


class InsufficientFundsError(PreTradeCheckError):
    """Insufficient available margin, funds, or equity during pre-flight validation."""


class RiskAdmissionError(PreTradeCheckError):
    """Margin ratio, borrow APR, or risk admission constraints rejected task entry."""


class PositionsUnclear(ValueError):
    """The account is neither as the own fills explain it nor level. Do not trade on a guess."""


class NeedsOwner(Exception):
    """Waiting does not help: only the owner can change this. A task stops for good."""


class StaleMarketDataError(ValueError):
    """Known pre-send market-data wait; never evidence that an order was submitted."""


class FundingRefreshPending(GatewayError):
    """An otherwise valid funding sample expired before an entry was sent."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="LOCAL_FUNDING_WAIT", retryable=True)


class AccountSamplePending(FundingArbError):
    """Transient failure confined to reading the pre-entry account snapshot."""


class BatchCapacityReduced(FundingArbError):
    """The account has room for a smaller batch only. Nothing was reserved or sent."""

    def __init__(self, message: str, budget: Decimal) -> None:
        super().__init__(message)
        self.budget = budget


class UnfavorableYieldWait(FundingArbError):
    """Borrowing now would cost more than the funding pays. Nothing was reserved or sent."""


class LowGradeWait(FundingArbError):
    """Comparable entries mostly lost money. Nothing was reserved or sent."""


class MarginRoomWait(ValueError):
    """Too little fits above the margin floor to be worth an order. Nothing was reserved or sent."""


class ExchangeRetryPending(GatewayError):
    """A temporary API failure with proof that no entry order was accepted."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="LOCAL_EXCHANGE_WAIT", retryable=True)


class AccountFrameInvalidated(GatewayError):
    """A known local pre-send rejection after a settled reservation changed the account."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="LOCAL_FRAME_INVALIDATED")


class ReconciliationPendingError(GatewayError):
    """A shared entry fence: wait for existing evidence without submitting an order."""

    def __init__(self, message: str) -> None:
        super().__init__(message, code="LOCAL_RECONCILIATION_WAIT", retryable=True)


class LeverageSetupError(PreTradeCheckError):
    """Missing/invalid risk tiers, size above published tier, or leverage unconfirmed."""


class LeggingEmergencyError(FundingArbError):
    """Critical failure hedging accumulated exposure on the Taker leg."""
