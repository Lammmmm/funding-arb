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


def format_spot_symbol(
    venue: VenueId, base_ccy: str, quote_ccy: str = "USDT"
) -> str:
    """Format canonical spot/margin symbol for the target venue."""
    b = base_ccy.strip().upper()
    q = quote_ccy.strip().upper()
    if venue == VenueId.OKX:
        return f"{b}-{q}"
    if venue == VenueId.BINANCE:
        return f"{b}{q}"
    return f"{b}-{q}"


def format_perp_symbol(
    venue: VenueId, base_ccy: str, quote_ccy: str = "USDT"
) -> str:
    """Format canonical USDT perpetual swap symbol for the target venue."""
    b = base_ccy.strip().upper()
    q = quote_ccy.strip().upper()
    if venue == VenueId.OKX:
        return f"{b}-{q}-SWAP"
    if venue == VenueId.BINANCE:
        return f"{b}{q}"
    return f"{b}-{q}-SWAP"


def extract_base_ccy(symbol: str, quote_ccy: str = "USDT") -> str:
    """Extract uppercase base currency from OKX (`BTC-USDT[-SWAP]`) or Binance (`BTCUSDT`)."""
    s = symbol.strip().upper()
    if not s:
        return ""
    if "-" in s:
        return s.split("-")[0]
    q = quote_ccy.strip().upper()
    if q and s.endswith(q) and len(s) > len(q):
        return s[: -len(q)]
    return s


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
    inst_type: InstrumentType | None = None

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
class TickerPriceSnapshot:
    """Normalized public ticker snapshot with exact Decimal prices and 24h USDT volume."""

    symbol: str
    last: Decimal | None
    bid: Decimal | None
    ask: Decimal | None
    volume_24h_usdt: Decimal = Decimal("0")
    ts_ms: int = field(default_factory=now_ms)

    @property
    def ref_price(self) -> Decimal | None:
        """Return mid price when both best bid/ask > 0, falling back to last > 0."""
        if (
            self.bid is not None
            and self.ask is not None
            and self.bid > Decimal("0")
            and self.ask > Decimal("0")
        ):
            return (self.bid + self.ask) / Decimal("2")
        if self.last is not None and self.last > Decimal("0"):
            return self.last
        return None


@dataclass(frozen=True, slots=True)
class CandleBar:
    """Normalized OHLCV candlestick bar."""

    ts_ms: int
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    confirmed: bool = True


@dataclass(frozen=True, slots=True)
class PremiumPoint:
    """Timestamp-aligned perpetual-vs-spot premium data point."""

    ts_ms: int
    spot_price: Decimal
    perp_price: Decimal
    premium_rate: Decimal

    @property
    def premium_pct(self) -> Decimal:
        return self.premium_rate * Decimal("100")

    @property
    def premium_bps(self) -> Decimal:
        return self.premium_rate * Decimal("10000")


@dataclass(frozen=True, slots=True)
class PremiumStats:
    """Summary statistics for live and 24h/7d historical perp-vs-spot premium."""

    spot_price: Decimal | None
    perp_price: Decimal | None
    current_premium_rate: Decimal | None
    avg_24h_rate: Decimal | None
    avg_7d_rate: Decimal | None
    median_7d_rate: Decimal | None
    min_7d_rate: Decimal | None
    max_7d_rate: Decimal | None
    percentile_7d: Decimal | None
    sample_count_7d: int = 0

    @property
    def current_premium_pct(self) -> Decimal | None:
        return (
            self.current_premium_rate * Decimal("100")
            if self.current_premium_rate is not None
            else None
        )

    @property
    def current_premium_bps(self) -> Decimal | None:
        return (
            self.current_premium_rate * Decimal("10000")
            if self.current_premium_rate is not None
            else None
        )

    @property
    def avg_24h_pct(self) -> Decimal | None:
        return self.avg_24h_rate * Decimal("100") if self.avg_24h_rate is not None else None

    @property
    def avg_7d_pct(self) -> Decimal | None:
        return self.avg_7d_rate * Decimal("100") if self.avg_7d_rate is not None else None

    @property
    def median_7d_pct(self) -> Decimal | None:
        return (
            self.median_7d_rate * Decimal("100") if self.median_7d_rate is not None else None
        )

    @property
    def min_7d_pct(self) -> Decimal | None:
        return self.min_7d_rate * Decimal("100") if self.min_7d_rate is not None else None

    @property
    def max_7d_pct(self) -> Decimal | None:
        return self.max_7d_rate * Decimal("100") if self.max_7d_rate is not None else None


@dataclass(frozen=True, slots=True)
class PremiumHistorySeries:
    """Full historical perpetual-vs-spot premium series and summary stats for a window."""

    spot_symbol: str
    perp_symbol: str
    window: str
    bar: str
    current_spot_price: Decimal | None
    current_perp_price: Decimal | None
    current_premium_rate: Decimal | None
    avg_rate: Decimal | None
    median_rate: Decimal | None
    min_rate: Decimal | None
    max_rate: Decimal | None
    percentile: Decimal | None
    points: tuple[PremiumPoint, ...]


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
    adjusted_equity_usd: Decimal | None = None
    initial_margin_usd: Decimal | None = None
    order_frozen_margin_usd: Decimal | None = None
    position_notional_usd: Decimal | None = None
    unrealized_pnl_usd: Decimal | None = None
    isolated_equity_usd: Decimal | None = None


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
    source_open_task_id: str | None = None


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
    discount_equity_usd: Decimal | None = None
    available_balance_base: Decimal | None = None
    frozen_balance_base: Decimal = Decimal("0")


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
    notional_usd: Decimal | None = None
    initial_margin_usd: Decimal | None = None
    maintenance_margin_usd: Decimal | None = None
    liquidation_price: Decimal | None = None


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


@dataclass(frozen=True, slots=True)
class FundingHistoryPoint:
    """Single historical perpetual funding settlement point."""

    symbol: str
    funding_rate: Decimal
    realized_rate: Decimal
    funding_ts_ms: int


@dataclass(frozen=True, slots=True)
class FundingWindowStats:
    """Realized funding statistics over a rolling lookback window (1d / 3d / 7d)."""

    window: str
    window_days: int
    settlement_count: int
    covered_days: Decimal
    cumulative_rate: Decimal
    directional_cumulative_rate: Decimal
    avg_rate: Decimal
    min_rate: Decimal
    max_rate: Decimal
    positive_count: int
    negative_count: int
    favorable_count: int
    consistency_pct: Decimal
    daily_gross_rate: Decimal
    daily_borrow_rate: Decimal
    daily_net_rate: Decimal
    gross_apr_pct: Decimal
    net_apr_pct: Decimal


@dataclass(frozen=True, slots=True)
class AccountFeeRates:
    """Maker/Taker trading fee rates in basis points (positive = cost, negative = rebate)."""

    spot_maker_bps: Decimal
    spot_taker_bps: Decimal
    swap_maker_bps: Decimal
    swap_taker_bps: Decimal
    source: str = "okx_default_lv1"
    ts_ms: int = field(default_factory=now_ms)


@dataclass(frozen=True, slots=True)
class ExecutionCostEstimate:
    """Estimated Maker+Taker entry & round-trip execution friction and basis cost."""

    direction: ArbDirection
    maker_leg: LegType
    notional_usdt: Decimal
    slice_usdt: Decimal
    clip_usdt: Decimal
    has_spot_market: bool
    fee_source: str
    maker_fee_bps: Decimal
    taker_fee_bps: Decimal
    open_fee_bps: Decimal
    open_fee_usdt: Decimal
    spot_best_bid: Decimal | None
    spot_best_ask: Decimal | None
    spot_spread_bps: Decimal | None
    perp_best_bid: Decimal | None
    perp_best_ask: Decimal | None
    perp_spread_bps: Decimal | None
    maker_quote_price: Decimal | None
    taker_vwap_price: Decimal | None
    taker_depth_sufficient: bool
    taker_half_spread_bps: Decimal
    taker_depth_slippage_bps: Decimal
    open_taker_slippage_bps: Decimal
    open_taker_slippage_usdt: Decimal
    close_taker_slippage_bps: Decimal
    open_friction_cost_bps: Decimal
    open_friction_cost_usdt: Decimal
    mid_premium_bps: Decimal | None
    entry_basis_bps: Decimal | None
    open_net_with_basis_bps: Decimal | None
    open_net_with_basis_usdt: Decimal | None
    round_trip_fee_bps: Decimal
    round_trip_friction_cost_bps: Decimal
    round_trip_friction_cost_usdt: Decimal
    round_trip_with_basis_bps: Decimal | None
    round_trip_with_basis_usdt: Decimal | None
    warning: str | None = None


@dataclass(frozen=True, slots=True)
class BreakevenScenario:
    """Breakeven time and period projection under a specific funding baseline."""

    basis: str
    label: str
    daily_net_rate: Decimal
    daily_net_profit_usdt: Decimal
    net_apr_pct: Decimal
    open_breakeven_days: Decimal | None
    open_breakeven_hours: Decimal | None
    open_breakeven_periods: Decimal | None
    open_with_basis_breakeven_days: Decimal | None
    round_trip_breakeven_days: Decimal | None
    round_trip_breakeven_hours: Decimal | None
    round_trip_breakeven_periods: Decimal | None
