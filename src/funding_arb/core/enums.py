"""Core domain enums for funding rate arbitrage engine."""

from enum import StrEnum


class VenueId(StrEnum):
    OKX = "okx"
    BINANCE = "binance"
    MOCK = "mock"


class Environment(StrEnum):
    DEMO = "demo"
    LIVE = "live"


class AccountMode(StrEnum):
    UNIFIED_SINGLE_CCY = "unified_single_ccy"
    UNIFIED_MULTI_CCY = "unified_multi_ccy"
    PORTFOLIO_MARGIN = "portfolio_margin"
    CLASSIC_SPLIT = "classic_split"


class MarginMode(StrEnum):
    CASH = "cash"
    CROSS = "cross"
    ISOLATED = "isolated"


class PositionMode(StrEnum):
    NET = "net"
    LONG_SHORT = "long_short"


class ArbDirection(StrEnum):
    """
    Arbitrage direction:
    - POSITIVE: Funding rate > 0 (Longs pay Shorts). Long Spot + Short Perp.
    - NEGATIVE: Funding rate < 0 (Shorts pay Longs). Short Spot (Borrow & Sell) + Long Perp.
    """

    POSITIVE = "positive"
    NEGATIVE = "negative"


class ArbAction(StrEnum):
    OPEN = "open"
    CLOSE = "close"


class LegType(StrEnum):
    SPOT = "spot"
    PERP = "perp"


class LegRole(StrEnum):
    MAKER = "maker"
    TAKER = "taker"


class OrderPurpose(StrEnum):
    MAKER = "maker"
    TAKER = "taker"
    UNWIND = "unwind"


class InstrumentType(StrEnum):
    SPOT = "spot"
    MARGIN = "margin"
    PERP = "perp"


class OrderSide(StrEnum):
    BUY = "buy"
    SELL = "sell"


class OrderType(StrEnum):
    LIMIT = "limit"
    POST_ONLY = "post_only"
    MARKET = "market"
    IOC = "ioc"
    FOK = "fok"


class TakerOrderMode(StrEnum):
    MARKET = "market"
    AGGRESSIVE_IOC = "aggressive_ioc"


class PricingMode(StrEnum):
    BEST_TOUCH = "best_touch"
    INSIDE_SPREAD = "inside_spread"
    OFFSET_BPS = "offset_bps"


class OrderStatus(StrEnum):
    PENDING_NEW = "pending_new"
    OPEN = "open"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELING = "canceling"
    CANCELED = "canceled"
    REJECTED = "rejected"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        return self in {
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.REJECTED,
            OrderStatus.FAILED,
        }


class TaskState(StrEnum):
    IDLE = "idle"
    PRE_CHECKING = "pre_checking"
    RUNNING = "running"
    HEDGING = "hedging"
    PAUSED_BASIS = "paused_basis"
    PAUSED_RISK = "paused_risk"
    TAIL_SWEEPING = "tail_sweeping"
    COMPLETED = "completed"
    EMERGENCY_UNWIND = "emergency_unwind"
    HALTED = "halted"


class HedgeTriggerReason(StrEnum):
    NONE = "none"
    NOTIONAL_THRESHOLD = "notional_threshold"
    MAX_DURATION_TIMEOUT = "max_duration_timeout"
    ADVERSE_PRICE_MOVE = "adverse_price_move"
    TAIL_SWEEP = "tail_sweep"
    MANUAL_FORCE = "manual_force"


class BorrowStatus(StrEnum):
    """Feasibility classification for negative-arb base asset borrowing."""

    AVAILABLE = "available"
    PARTIAL = "partial"
    WAITING = "waiting"
    UNSUPPORTED = "unsupported"
    ACCOUNT_LIMIT = "account_limit"
    MARGIN_LIMIT = "margin_limit"
    UNPROFITABLE = "unprofitable"
    UNKNOWN = "unknown"
    RESTRICTED = "restricted"


class SnipeTaskState(StrEnum):
    """Persistent state machine for adaptive borrow-sniping & arbitrage lifecycle."""

    DISCOVERED = "discovered"
    VALIDATING = "validating"
    WAITING_BORROW = "waiting_borrow"
    EXECUTING = "executing"
    HEDGING = "hedging"
    PARTIALLY_FILLED = "partially_filled"
    ACTIVE = "active"
    PAUSED = "paused"
    EXITING = "exiting"
    REPAYING = "repaying"
    RECONCILING = "reconciling"
    CLOSED = "closed"
    ERROR = "error"

    @property
    def is_terminal(self) -> bool:
        return self == SnipeTaskState.CLOSED

    @property
    def is_open_phase(self) -> bool:
        return self in {
            SnipeTaskState.DISCOVERED,
            SnipeTaskState.VALIDATING,
            SnipeTaskState.WAITING_BORROW,
            SnipeTaskState.EXECUTING,
            SnipeTaskState.HEDGING,
            SnipeTaskState.PARTIALLY_FILLED,
        }
