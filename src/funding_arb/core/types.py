"""Core domain data models using Decimal for exact financial arithmetic."""

from dataclasses import dataclass, field, replace
from decimal import Decimal
import time

from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    BorrowStatus,
    HedgeTriggerReason,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    SnipeTaskState,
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
class SpotCollateralInfo:
    """Account collateral eligibility and the published first-tier discount rate."""

    eligible: bool | None = None
    discount_rate: Decimal | None = None
    reason: str = "未核实抵押信息"
    discounts: tuple[tuple[Decimal, Decimal], ...] = ()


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
    # Quote notional limit, separate from native quantity (contracts or base).
    max_market_notional: Decimal | None = None
    inst_id_code: int | None = None
    fee_group_id: str = ""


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
    rate_confirmed: bool = True
    daily_rate: Decimal | None = None
    loan_quota: Decimal | None = None
    surplus_limit: Decimal | None = None
    used_limit: Decimal | None = None
    interest: Decimal | None = None
    interest_free_liab: Decimal | None = None
    source: str = "unknown"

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
    # Optional quote proceeds cap for the market-sniping entry only. Quantities
    # elsewhere remain base-denominated; the OKX mapper owns quote-side sizing.
    market_quote_notional_usdt: Decimal | None = None
    market_slippage_bps: Decimal | None = None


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
class PendingMarketHedge:
    """Local evidence for rechecking a transient account delta during a market hedge."""

    task_id: str
    spot_base: Decimal
    perp_base: Decimal
    baseline_delta: Decimal
    deadline_ns: int
    previous_legs: tuple[tuple[Decimal, Decimal], ...] = ()
    active: bool = True


@dataclass(frozen=True, slots=True)
class ActiveExecutionAllowance:
    """Transient exposure allowance for a healthy active Maker+Taker arbitrage task."""

    task_id: str
    action: ArbAction
    hard_max_unhedged_usdt: Decimal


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
    parent_snipe_task_id: str | None = None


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
    adl_level: int | None = None
    created_ts_ms: int | None = None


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
    # OKX charges by groups of coins. Most pay more for spot than the rates above, BTC included.
    spot_group_taker_bps: tuple[tuple[str, Decimal], ...] = ()
    swap_group_taker_bps: tuple[tuple[str, Decimal], ...] = ()
    spot_group_maker_bps: tuple[tuple[str, Decimal], ...] = ()
    swap_group_maker_bps: tuple[tuple[str, Decimal], ...] = ()

    def for_groups(self, spot: str, swap: str) -> "AccountFeeRates":
        """What a coin of these two fee groups pays. An unknown group keeps the rates above."""
        return replace(
            self,
            spot_maker_bps=dict(self.spot_group_maker_bps).get(spot, self.spot_maker_bps),
            spot_taker_bps=dict(self.spot_group_taker_bps).get(spot, self.spot_taker_bps),
            swap_maker_bps=dict(self.swap_group_maker_bps).get(swap, self.swap_maker_bps),
            swap_taker_bps=dict(self.swap_group_taker_bps).get(swap, self.swap_taker_bps),
        )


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
    pure_funding_breakeven_days: Decimal | None = None
    basis_unchanged_breakeven_days: Decimal | None = None
    basis_converge_projected_days: Decimal | None = None
    basis_stress_breakeven_days: Decimal | None = None
    basis_converge_note: str = ""


@dataclass(frozen=True, slots=True)
class OkxAccountProfile:
    """Read-only OKX account configuration & capability flags."""

    acct_lv: str
    account_mode_label: str
    pos_mode: str
    auto_loan: bool
    stgy_type: str
    level: str
    uid: str = ""
    main_uid: str = ""
    spot_manual_borrow_supported: bool = False
    cross_margin_auto_borrow_supported: bool = False
    risk_state_at_risk: bool = False
    is_restricted: bool = False
    restriction_reason: str = ""
    ts_ms: int = field(default_factory=now_ms)


@dataclass(frozen=True, slots=True)
class BorrowQuotaDetail:
    """Complete borrow feasibility classification & quota snapshot for a currency pair."""

    ccy: str
    spot_symbol: str
    perp_symbol: str
    status: BorrowStatus
    reason: str
    supports_borrow: bool
    has_spot_market: bool
    has_margin_market: bool
    has_perp_market: bool
    max_borrowable_base: Decimal | None
    max_borrowable_usdt: Decimal | None
    account_loan_quota: Decimal | None
    account_surplus_limit: Decimal | None
    account_used_limit: Decimal | None
    interest_free_liab: Decimal | None
    accrued_interest: Decimal | None
    borrow_hourly_rate: Decimal | None
    borrow_daily_rate: Decimal | None
    borrow_apr_pct: Decimal | None
    rate_confirmed: bool
    rate_source: str
    quota_source: str
    checked_ts_ms: int = field(default_factory=now_ms)


@dataclass(frozen=True, slots=True)
class FundingDynamics:
    """Funding settlement interval changes, decay speed, and historical coverage check."""

    interval_changes: tuple[tuple[int, Decimal], ...]
    decay_rate_pct_per_day: Decimal | None
    history_coverage_hours: Decimal
    meets_min_coverage: bool


@dataclass(frozen=True, slots=True)
class ConservativeYieldBreakdown:
    """Conservative, instant, and historical net yield breakdown with APR & ROE."""

    instant_net_apr_pct: Decimal | None
    historical_net_apr_pct: Decimal | None
    conservative_net_apr_pct: Decimal | None
    conservative_daily_funding_rate: Decimal | None
    conservative_daily_net_rate: Decimal | None
    capital_roe_pct: Decimal | None
    persistence_discount: Decimal
    borrow_apr_pct: Decimal | None
    borrow_rate_confirmed: bool
    notional_denominator_label: str = "single_leg_notional"
    equity_denominator_leverage: Decimal = Decimal("1")
    incremental_margin_ratio: Decimal | None = None
    roe_basis_note: str = ""


@dataclass(frozen=True, slots=True)
class BasisStressScenario:
    """Basis adverse expansion stress test result."""

    shock_pct: Decimal
    estimated_loss_usdt: Decimal
    projected_margin_ratio: Decimal | None
    recovery_days: Decimal | None
    survives: bool
    status: str


@dataclass(frozen=True, slots=True)
class BasisAnalytics:
    """Comprehensive historical basis percentiles, dispersion, velocity, and stress tests."""

    percentile_24h: Decimal | None
    percentile_7d: Decimal | None
    max_discount_pct: Decimal | None
    std_dev_pct: Decimal | None
    velocity_bps_per_hour: Decimal | None
    max_adverse_1m_pct: Decimal | None
    max_adverse_5m_pct: Decimal | None
    max_adverse_1h_pct: Decimal | None
    estimated_exit_cost_bps: Decimal
    stress_scenarios: tuple[BasisStressScenario, ...]


@dataclass(frozen=True, slots=True)
class HedgeLatencySample:
    """Single Maker-fill-to-Taker-hedge latency and slippage observation."""

    task_id: str
    symbol: str
    maker_fill_ts_ms: int
    taker_submit_ts_ms: int
    taker_done_ts_ms: int | None
    submit_latency_ms: int
    total_latency_ms: int | None
    slippage_bps: Decimal
    unhedged_usdt: Decimal
    succeeded: bool
    timed_out: bool


@dataclass(frozen=True, slots=True)
class HedgeLatencySummary:
    """Aggregated hedge latency and execution quality statistics."""

    sample_count: int
    p50_submit_ms: int | None
    p95_submit_ms: int | None
    p99_submit_ms: int | None
    p50_total_ms: int | None
    p95_total_ms: int | None
    p99_total_ms: int | None
    avg_slippage_bps: Decimal | None
    max_unhedged_usdt: Decimal
    single_leg_failure_count: int
    timeout_breach_count: int


@dataclass(frozen=True, slots=True)
class DeltaNeutralCcyComparison:
    """Comparison of borrow quotas between general (stgyType=0) and delta-neutral (stgyType=1)."""

    ccy: str
    general_quota: Decimal | None
    delta_neutral_quota: Decimal | None
    vip_level: str
    has_independent_quota: bool
    delta_vs_general: Decimal | None


@dataclass(frozen=True, slots=True)
class DeltaNeutralResearchReport:
    """Read-only Delta Neutral eligibility and independent quota research summary."""

    current_stgy_type: str
    current_acct_lv: str
    current_vip_level: str
    precheck_eligible: bool | None
    precheck_raw: dict[str, str]
    precheck_reason: str
    independent_quota_ccys: tuple[str, ...]
    comparisons: tuple[DeltaNeutralCcyComparison, ...]
    pool_caveat_note: str
    checked_ts_ms: int = field(default_factory=now_ms)


@dataclass(frozen=True, slots=True)
class SnipeTaskRecord:
    """Persistent checkpoint for an adaptive borrow-sniping arbitrage task."""

    task_id: str
    ccy: str
    spot_symbol: str
    perp_symbol: str
    direction: ArbDirection
    state: SnipeTaskState
    target_notional_usdt: Decimal
    completed_notional_usdt: Decimal
    remaining_notional_usdt: Decimal
    single_exec_max_usdt: Decimal
    min_conservative_apr_pct: Decimal
    priority_score: Decimal
    query_count: int = 0
    attempt_count: int = 0
    success_count: int = 0
    last_borrow_avail_base: Decimal | None = None
    last_borrow_avail_usdt: Decimal | None = None
    last_conservative_apr_pct: Decimal | None = None
    last_success_ts_ms: int | None = None
    last_failure_reason: str = ""
    created_ts_ms: int = field(default_factory=now_ms)
    updated_ts_ms: int = field(default_factory=now_ms)
    next_poll_ts_ms: int = field(default_factory=now_ms)
    poll_interval_sec: float = 30.0
    is_high_priority: bool = False
    auto_execute_authorized: bool = False
    reserved_margin_usdt: Decimal = Decimal("0")
    last_execution_task_id: str | None = None
    metadata_json: str = "{}"
    active_execution_task_id: str | None = None
    completed_base_qty: Decimal = Decimal("0")
    unhedged_exposure_base: Decimal = Decimal("0")
    state_version: int = 0


@dataclass(frozen=True, slots=True)
class SnipeChildBatchRecord:
    """Persistent parent-child link and settlement ledger for a single snipe execution batch."""

    exec_task_id: str
    snipe_task_id: str
    ccy: str
    spot_symbol: str
    perp_symbol: str
    planned_notional_usdt: Decimal
    reserved_usdt: Decimal
    status: str  # launched|executing|hedging|reconciled_filled|reconciled_partial|reconciled_zero|failed|unknown_reconciling
    baseline_spot_base: Decimal | None = None
    baseline_perp_base: Decimal | None = None
    baseline_liab_base: Decimal | None = None
    hedged_base_qty: Decimal = Decimal("0")
    hedged_notional_usdt: Decimal = Decimal("0")
    unhedged_base_qty: Decimal = Decimal("0")
    error_reason: str = ""
    created_ts_ms: int = field(default_factory=now_ms)
    updated_ts_ms: int = field(default_factory=now_ms)
    settled_ts_ms: int | None = None
