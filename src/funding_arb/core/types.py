"""Core domain data models using Decimal for exact financial arithmetic."""

from dataclasses import dataclass, field
from decimal import Decimal
import time

from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    HedgeTriggerReason,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)


def now_ms() -> int:
    """Current epoch timestamp in milliseconds."""
    return int(time.time() * 1000)


@dataclass(frozen=True, slots=True)
class InstrumentMeta:
    """
    Normalized exchange instrument metadata.

    IMPORTANT ON CONTRACT MULTIPLIERS (`contract_val`):
    - For SPOT/MARGIN (both OKX & Binance): `is_contract=False`, `contract_val=Decimal("1")`.
    - For OKX USDT-M SWAP (e.g. BTC-USDT-SWAP): `is_contract=True`, `contract_val=Decimal("0.01")`
      meaning 1 contract = 0.01 BTC, `lot_size=Decimal("1")` (or fractional contract on some pairs).
    - For Binance USDT-M Perp (e.g. BTCUSDT): `is_contract=False` (orders placed directly in BTC),
      `contract_val=Decimal("1")`, `lot_size=Decimal("0.001")`.
    """

    venue: VenueId
    symbol: str
    inst_type: InstrumentType
    base_ccy: str
    quote_ccy: str
    tick_size: Decimal
    lot_size: Decimal
    min_size: Decimal
    min_notional: Decimal = Decimal("0")
    is_contract: bool = False
    contract_val: Decimal = Decimal("1")
    max_market_size: Decimal | None = None


@dataclass(frozen=True, slots=True)
class PriceLevel:
    price: Decimal
    qty_base: Decimal


@dataclass(frozen=True, slots=True)
class OrderBookSnapshot:
    """Normalized top-of-book / L2 snapshot with quantities normalized to base currency."""

    venue: VenueId
    symbol: str
    bids: tuple[PriceLevel, ...]
    asks: tuple[PriceLevel, ...]
    ts_ms: int = field(default_factory=now_ms)

    @property
    def best_bid(self) -> PriceLevel | None:
        return self.bids[0] if self.bids else None

    @property
    def best_ask(self) -> PriceLevel | None:
        return self.asks[0] if self.asks else None

    @property
    def mid_price(self) -> Decimal | None:
        if not self.bids or not self.asks:
            return None
        return (self.bids[0].price + self.asks[0].price) / Decimal("2")

    @property
    def spread(self) -> Decimal | None:
        if not self.bids or not self.asks:
            return None
        return self.asks[0].price - self.bids[0].price


@dataclass(frozen=True, slots=True)
class FundingSnapshot:
    """Normalized perpetual funding rate snapshot."""

    venue: VenueId
    symbol: str
    funding_rate: Decimal          # e.g., Decimal("0.0001") for 0.01% per interval
    predicted_rate: Decimal | None
    next_funding_ts_ms: int
    interval_hours: Decimal = Decimal("8")
    mark_price: Decimal | None = None
    index_price: Decimal | None = None
    ts_ms: int = field(default_factory=now_ms)

    @property
    def annualized_apr_pct(self) -> Decimal:
        """Gross annualized APR in percentage (e.g. 0.01% / 8h -> 10.95%)."""
        periods_per_year = (Decimal("24") / self.interval_hours) * Decimal("365")
        return self.funding_rate * periods_per_year * Decimal("100")


@dataclass(frozen=True, slots=True)
class BorrowRateSnapshot:
    """Spot margin hourly/annualized borrow cost for negative funding arbitrage."""

    venue: VenueId
    ccy: str
    hourly_rate: Decimal
    max_borrowable: Decimal
    ts_ms: int = field(default_factory=now_ms)

    @property
    def annualized_apr_pct(self) -> Decimal:
        return self.hourly_rate * Decimal("24") * Decimal("365") * Decimal("100")


@dataclass(frozen=True, slots=True)
class LegSpec:
    """Execution specification for one leg of the arbitrage pair."""

    leg_type: LegType
    role: LegRole
    inst_type: InstrumentType
    symbol: str
    side: OrderSide
    margin_mode: MarginMode
    reduce_only: bool = False
    auto_borrow_repay: bool = False


@dataclass(frozen=True, slots=True)
class OrderRequest:
    """
    Unified order placement request.
    CRITICAL RULE: `qty_base` is ALWAYS denominated in BASE CURRENCY (e.g., BTC, ETH).
    The exchange gateway mapper MUST convert `qty_base` into contracts (`sz = qty_base / ctVal`)
    or set OKX `tgtCcy="base_ccy"` for spot market buys.
    """

    client_order_id: str
    venue: VenueId
    symbol: str
    inst_type: InstrumentType
    side: OrderSide
    order_type: OrderType
    qty_base: Decimal
    price: Decimal | None = None
    margin_mode: MarginMode = MarginMode.CROSS
    reduce_only: bool = False
    auto_borrow_repay: bool = False
    tag: str = ""


@dataclass(frozen=True, slots=True)
class AmendOrderRequest:
    """In-place order modification request (supported natively on OKX & Binance Futures)."""

    venue: VenueId
    symbol: str
    inst_type: InstrumentType
    client_order_id: str | None = None
    exchange_order_id: str | None = None
    new_qty_base: Decimal | None = None
    new_price: Decimal | None = None
    side: OrderSide | None = None


@dataclass(slots=True)
class OrderState:
    """Mutable or replaceable snapshot of an order's lifecycle."""

    client_order_id: str
    exchange_order_id: str
    venue: VenueId
    symbol: str
    inst_type: InstrumentType
    side: OrderSide
    order_type: OrderType
    price: Decimal | None
    qty_base: Decimal
    filled_qty_base: Decimal = Decimal("0")
    avg_fill_price: Decimal = Decimal("0")
    fee_paid: Decimal = Decimal("0")
    fee_ccy: str = ""
    status: OrderStatus = OrderStatus.PENDING_NEW
    created_ts_ms: int = field(default_factory=now_ms)
    updated_ts_ms: int = field(default_factory=now_ms)

    @property
    def remaining_qty_base(self) -> Decimal:
        rem = self.qty_base - self.filled_qty_base
        return rem if rem > Decimal("0") else Decimal("0")


@dataclass(frozen=True, slots=True)
class FillEvent:
    """
    Individual trade execution (fill) event from WebSocket or REST reconciliation.
    `fill_id` (tradeId) MUST be deduplicated by the accumulator!
    """

    fill_id: str
    client_order_id: str
    exchange_order_id: str
    venue: VenueId
    symbol: str
    inst_type: InstrumentType
    leg_type: LegType
    leg_role: LegRole
    side: OrderSide
    fill_price: Decimal
    fill_qty_base: Decimal
    fee: Decimal              # Positive value representing fee cost (negative if maker rebate)
    fee_ccy: str
    is_maker: bool
    ts_ms: int = field(default_factory=now_ms)

    @property
    def dedup_key(self) -> tuple[VenueId, InstrumentType, str, str]:
        """Globally scoped fill deduplication key across venues, instruments, and symbols."""
        return (self.venue, self.inst_type, self.symbol, self.fill_id)

    @property
    def net_base_delta(self) -> Decimal:
        """
        Signed net position change in base currency after accounting for base-denominated fees.
        Example: Spot BUY 1.000 BTC with 0.001 BTC fee deducted in BTC -> +0.999 BTC net inventory!
        If fee is paid in USDT or OKB/BNB, net base delta is +1.000 BTC.
        """
        signed_qty = self.fill_qty_base if self.side == OrderSide.BUY else -self.fill_qty_base
        return signed_qty


@dataclass(frozen=True, slots=True)
class AccountHealth:
    """Unified account equity, margin ratio, and collateral health."""

    venue: VenueId
    total_equity_usd: Decimal
    available_margin_usd: Decimal
    maintenance_margin_usd: Decimal
    margin_ratio: Decimal | None     # e.g., Decimal("3.50") = 350%; None if zero debt/position
    ts_ms: int = field(default_factory=now_ms)


@dataclass(frozen=True, slots=True)
class HedgeDecision:
    """Output decision from ExposureAccumulator indicating whether to fire a Taker hedge."""

    should_hedge: bool
    reason: HedgeTriggerReason = HedgeTriggerReason.NONE
    hedge_qty_base: Decimal = Decimal("0")
    unhedged_notional_usdt: Decimal = Decimal("0")
    residual_dust_base: Decimal = Decimal("0")


@dataclass(frozen=True, slots=True)
class TaskRecord:
    """Persisted task checkpoint including identity and pre-trade leg position baselines."""

    task_id: str
    state: TaskState
    metadata_json: str
    updated_ts_ms: int
    venue: VenueId | None = None
    spot_symbol: str = ""
    perp_symbol: str = ""
    direction: ArbDirection | None = None
    action: ArbAction | None = None
    maker_leg: LegType | None = None
    baseline_spot_base: Decimal | None = None
    baseline_perp_base: Decimal | None = None
    baseline_captured_ts_ms: int | None = None
    config_json: str = ""


@dataclass(frozen=True, slots=True)
class SpotBalanceSnapshot:
    """Normalized Spot/Margin currency balance & borrow liability snapshot."""

    venue: VenueId
    ccy: str
    equity_base: Decimal
    cash_balance_base: Decimal
    liability_base: Decimal
    interest_base: Decimal = Decimal("0")
    equity_usd: Decimal = Decimal("0")


@dataclass(frozen=True, slots=True)
class PerpPositionSnapshot:
    """Normalized USDT perpetual position snapshot expressed strictly in base currency."""

    venue: VenueId
    symbol: str
    base_ccy: str
    quote_ccy: str
    position_base: Decimal
    avg_price: Decimal = Decimal("0")
    mark_price: Decimal = Decimal("0")
    unrealized_pnl_usd: Decimal = Decimal("0")
    leverage: Decimal | None = None
    margin_mode: str = "cross"
    ts_ms: int = field(default_factory=now_ms)


@dataclass(slots=True)
class PersistedOrderRecord:
    """Persisted order intent, ownership metadata, and submission verification state."""

    task_id: str
    order: OrderState
    leg_type: LegType
    leg_role: LegRole
    purpose: OrderPurpose
    submission_unknown: bool = False
    not_found_count: int = 0
    last_query_ts_ms: int = 0


@dataclass(frozen=True, slots=True)
class OwnedOrderRef:
    """Minimal task-owned order reference for scoped cancellation."""

    client_order_id: str
    exchange_order_id: str
    symbol: str
    inst_type: InstrumentType
