"""Pydantic v2 API & WebSocket schemas with strict Decimal-string financial serialization."""

from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Annotated, Any, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator

from funding_arb.config.schema import (
    AppConfig,
    ExchangeConfig,
    HedgingConfig,
    QuotingConfig,
    RiskConfig,
    SystemConfig,
    TaskTargetConfig,
)
from funding_arb.core.types import extract_base_ccy
from funding_arb.core.enums import (
    AccountMode,
    ArbAction,
    ArbDirection,
    Environment,
    LegType,
    MarginMode,
    PositionMode,
    PricingMode,
    TakerOrderMode,
    VenueId,
)


def dec_to_str(val: Decimal | None) -> str | None:
    """Serialize a Decimal as a plain non-scientific string (normalizing -0 to '0')."""
    if val is None:
        return None
    if val == Decimal("0"):
        return "0"
    normalized = val.normalize()
    if normalized == Decimal("0"):
        return "0"
    return format(normalized, "f")


def quantize_str(val: Decimal | None, places: int = 2) -> str | None:
    """Quantize a Decimal to fixed decimal places and serialize as a plain string."""
    if val is None:
        return None
    q = Decimal("1").scaleb(-places)
    rounded = val.quantize(q, rounding=ROUND_HALF_UP)
    if rounded == Decimal("0"):
        rounded = Decimal("0").quantize(q)
    return format(rounded, "f")


def _parse_safe_decimal(raw: Any) -> Decimal:
    if isinstance(raw, bool):
        raise ValueError("Boolean is not a valid Decimal value")
    if isinstance(raw, Decimal):
        d = raw
    elif isinstance(raw, (int, str)):
        text = str(raw).strip()
        if not text:
            raise ValueError("Empty string is not a valid Decimal value")
        try:
            d = Decimal(text)
        except InvalidOperation as exc:
            raise ValueError(f"Invalid Decimal value: {raw!r}") from exc
    elif isinstance(raw, float):
        try:
            d = Decimal(str(raw))
        except InvalidOperation as exc:
            raise ValueError(f"Invalid Decimal value: {raw!r}") from exc
    else:
        raise ValueError(f"Unsupported type for Decimal: {type(raw).__name__}")
    if not d.is_finite():
        raise ValueError(f"Non-finite Decimal value is not allowed: {raw!r}")
    return d


SafeDecimal = Annotated[Decimal, BeforeValidator(_parse_safe_decimal)]


class SpotBorrowRequest(BaseModel):
    ccy: str = Field(min_length=1, max_length=32)
    amount: str = Field(min_length=1, max_length=28)


class ExchangeCreateParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_mode: AccountMode | None = None
    margin_mode: MarginMode = MarginMode.CROSS
    leverage: int = Field(default=10, ge=1, le=50)
    margin_leverage: int = Field(default=10, ge=1, le=20)
    auto_apply_open_leverage: bool = True
    pos_mode: PositionMode = PositionMode.NET
    recv_window_ms: int = Field(default=5000, ge=1000, le=60000)


ClosePremiumPct = Annotated[SafeDecimal, Field(gt=-100, max_digits=12, decimal_places=6)]


class QuotingCreateParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pricing_mode: PricingMode = PricingMode.INSIDE_SPREAD
    offset_bps: SafeDecimal = Decimal("0")
    post_only: bool = True
    single_slice_usdt: SafeDecimal = Field(default=Decimal("1000"), gt=Decimal("0"))
    requote_tolerance_bps: SafeDecimal = Field(default=Decimal("1.5"), ge=Decimal("0"))
    min_requote_interval_ms: int = Field(default=400, ge=50)
    max_order_age_sec: float = Field(default=30.0, gt=1.0)
    min_acceptable_basis_bps: SafeDecimal = Decimal("-5.0")
    close_premium_pct: ClosePremiumPct | None = None
    close_premium_hysteresis_pct: SafeDecimal = Field(
        default=Decimal("0"), ge=Decimal("0"), le=Decimal("10")
    )
    min_anchor_notional_usdt: SafeDecimal = Field(default=Decimal("0"), ge=Decimal("0"))
    max_basis_clamp_distance_bps: SafeDecimal = Field(default=Decimal("5.0"), ge=Decimal("0"))
    close_premium_decay_interval_sec: float | None = Field(default=None, gt=0.0)
    close_premium_decay_step_pct: SafeDecimal | None = Field(
        default=None, gt=Decimal("0"), max_digits=12, decimal_places=6
    )
    close_premium_worst_pct: ClosePremiumPct | None = None


class HedgingCreateParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hedge_threshold_usdt: SafeDecimal = Field(default=Decimal("500"), gt=Decimal("0"))
    max_unhedged_sec: float = Field(default=12.0, gt=0.5)
    adverse_move_bps: SafeDecimal = Field(default=Decimal("12.0"), gt=Decimal("0"))
    taker_order_type: TakerOrderMode = TakerOrderMode.MARKET
    max_slippage_bps: SafeDecimal = Field(
        default=Decimal("20.0"), gt=Decimal("0"), le=Decimal("200")
    )
    max_hedge_retries: int = Field(default=3, ge=1, le=10)
    retry_backoff_ms: int = Field(default=200, ge=20)
    compensate_base_fee: bool = True


class RiskCreateParams(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hard_max_unhedged_usdt: SafeDecimal = Field(default=Decimal("2500"), gt=Decimal("0"))
    min_margin_ratio: SafeDecimal | None = Field(default=None, gt=Decimal("1.05"))
    max_borrow_apr_pct: SafeDecimal | None = Field(default=None, ge=Decimal("0"))
    min_net_funding_apr_pct: SafeDecimal = Decimal("5.0")
    max_consecutive_api_errors: int = Field(default=5, ge=1)
    auto_unwind_on_hedge_fail: bool = True


class TaskCreateRequest(BaseModel):
    """REST payload for previewing or launching an OKX funding arbitrage task."""

    model_config = ConfigDict(extra="forbid")

    task_id: str | None = Field(default=None, min_length=3, max_length=64)
    source_open_task_id: str | None = Field(default=None, min_length=3)
    parent_snipe_task_id: str | None = Field(default=None, min_length=3)
    env: Environment | None = None
    symbol_base: str | None = None
    symbol_quote: str = Field(default="USDT", min_length=1)
    spot_symbol: str = Field(min_length=3)
    perp_symbol: str = Field(min_length=3)
    direction: ArbDirection
    action: ArbAction
    maker_leg: LegType = LegType.SPOT
    force_market_mode: bool = False
    target_notional_usdt: SafeDecimal | None = Field(default=None, gt=Decimal("0"))
    target_base_qty: SafeDecimal | None = Field(default=None, gt=Decimal("0"))
    reconcile_interval_sec: float = Field(default=10.0, gt=0.5)
    exchange: ExchangeCreateParams = Field(default_factory=ExchangeCreateParams)
    quoting: QuotingCreateParams = Field(default_factory=QuotingCreateParams)
    hedging: HedgingCreateParams = Field(default_factory=HedgingCreateParams)
    risk: RiskCreateParams = Field(default_factory=RiskCreateParams)

    @model_validator(mode="after")
    def _validate_target_pair(self) -> "TaskCreateRequest":
        if self.source_open_task_id and (self.action != ArbAction.CLOSE or self.target_base_qty is None):
            raise ValueError("A linked close requires action=close and target_base_qty.")
        if self.force_market_mode and self.quoting.close_premium_pct is not None:
            raise ValueError("市价全平模式不可与溢价平仓条件同时设置")
        has_notional = self.target_notional_usdt is not None
        has_base = self.target_base_qty is not None
        if not has_notional and not has_base:
            raise ValueError("Either `target_notional_usdt` or `target_base_qty` must be provided.")
        if has_notional and has_base:
            raise ValueError(
                "Only one of `target_notional_usdt` or `target_base_qty` may be provided."
            )
        return self

    def resolved_symbol_base(self) -> str:
        if self.symbol_base and self.symbol_base.strip():
            return self.symbol_base.strip().upper()
        return extract_base_ccy(self.spot_symbol, self.symbol_quote)

    def to_app_config(
        self,
        *,
        resolved_env: Environment,
        state_db_path: str,
        resolved_task_id: str,
        venue: VenueId = VenueId.OKX,
        default_account_mode: AccountMode | None = None,
    ) -> AppConfig:
        """Convert API request into a fully validated `AppConfig` pinned to a single venue."""
        base_ccy = self.resolved_symbol_base()
        quote_ccy = self.symbol_quote.strip().upper()
        eff_account_mode = (
            self.exchange.account_mode
            or default_account_mode
            or (
                AccountMode.PORTFOLIO_MARGIN
                if venue == VenueId.BINANCE
                else AccountMode.UNIFIED_MULTI_CCY
            )
        )
        return AppConfig(
            system=SystemConfig(
                env=resolved_env,
                state_db_path=state_db_path,
                reconcile_interval_sec=self.reconcile_interval_sec,
            ),
            exchange=ExchangeConfig(
                venue=venue,
                account_mode=eff_account_mode,
                margin_mode=self.exchange.margin_mode,
                leverage=self.exchange.leverage,
                margin_leverage=self.exchange.margin_leverage,
                auto_apply_open_leverage=self.exchange.auto_apply_open_leverage,
                pos_mode=self.exchange.pos_mode,
                recv_window_ms=self.exchange.recv_window_ms,
            ),
            task=TaskTargetConfig(
                task_id=resolved_task_id,
                symbol_base=base_ccy,
                symbol_quote=quote_ccy,
                spot_symbol=self.spot_symbol.strip().upper(),
                perp_symbol=self.perp_symbol.strip().upper(),
                direction=self.direction,
                action=self.action,
                target_notional_usdt=self.target_notional_usdt,
                target_base_qty=self.target_base_qty,
                maker_leg=self.maker_leg,
            ),
            quoting=QuotingConfig(
                pricing_mode=self.quoting.pricing_mode,
                offset_bps=self.quoting.offset_bps,
                post_only=self.quoting.post_only,
                single_slice_usdt=self.quoting.single_slice_usdt,
                requote_tolerance_bps=self.quoting.requote_tolerance_bps,
                min_requote_interval_ms=self.quoting.min_requote_interval_ms,
                max_order_age_sec=self.quoting.max_order_age_sec,
                min_acceptable_basis_bps=self.quoting.min_acceptable_basis_bps,
                close_premium_pct=self.quoting.close_premium_pct,
                close_premium_hysteresis_pct=self.quoting.close_premium_hysteresis_pct,
                min_anchor_notional_usdt=self.quoting.min_anchor_notional_usdt,
                max_basis_clamp_distance_bps=self.quoting.max_basis_clamp_distance_bps,
                close_premium_decay_interval_sec=self.quoting.close_premium_decay_interval_sec,
                close_premium_decay_step_pct=self.quoting.close_premium_decay_step_pct,
                close_premium_worst_pct=self.quoting.close_premium_worst_pct,
            ),
            hedging=HedgingConfig(
                hedge_threshold_usdt=self.hedging.hedge_threshold_usdt,
                max_unhedged_sec=self.hedging.max_unhedged_sec,
                adverse_move_bps=self.hedging.adverse_move_bps,
                taker_order_type=self.hedging.taker_order_type,
                max_slippage_bps=self.hedging.max_slippage_bps,
                max_hedge_retries=self.hedging.max_hedge_retries,
                retry_backoff_ms=self.hedging.retry_backoff_ms,
                compensate_base_fee=self.hedging.compensate_base_fee,
            ),
            risk=RiskConfig(
                hard_max_unhedged_usdt=self.risk.hard_max_unhedged_usdt,
                min_margin_ratio=self.risk.min_margin_ratio,
                max_borrow_apr_pct=self.risk.max_borrow_apr_pct,
                min_net_funding_apr_pct=self.risk.min_net_funding_apr_pct,
                max_consecutive_api_errors=self.risk.max_consecutive_api_errors,
                auto_unwind_on_hedge_fail=self.risk.auto_unwind_on_hedge_fail,
            ),
        )


class TaskStopRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reason: str = "manual_stop"


class RiskMonitorToggleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


class AccountHealthResponse(BaseModel):
    venue: str = "okx"
    total_equity_usd: str | None = None
    available_margin_usd: str | None = None
    maintenance_margin_usd: str | None = None
    margin_ratio: str | None = None
    adjusted_equity_usd: str | None = None
    initial_margin_usd: str | None = None
    order_frozen_margin_usd: str | None = None
    position_notional_usd: str | None = None
    unrealized_pnl_usd: str | None = None
    isolated_equity_usd: str | None = None
    credentials_configured: bool = False
    ts_ms: int | None = None
    error: str | None = None


class ServiceStatusResponse(BaseModel):
    market_snipe_plan_enabled: bool = False
    status: str = "ok"
    venue: str = "okx"
    available_venues: list[str] = Field(default_factory=lambda: ["okx"])
    env: str
    simulated: bool
    auth_required: bool
    active_task_count: int
    total_task_count: int
    risk_monitor_enabled: bool
    account_health: AccountHealthResponse
    server_ts_ms: int


class LegBlueprintResponse(BaseModel):
    leg_type: str
    role: str
    inst_type: str
    symbol: str
    side: str
    margin_mode: str
    auto_borrow_repay: bool
    reduce_only: bool
    order_type: str


class TaskPreviewResponse(BaseModel):
    task_id: str
    env: str
    simulated: bool
    direction: str
    action: str
    symbol_base: str
    symbol_quote: str
    spot_symbol: str
    perp_symbol: str
    target_display: str
    target_notional_usdt: str | None = None
    target_base_qty: str | None = None
    maker_leg: LegBlueprintResponse
    taker_leg: LegBlueprintResponse
    single_slice_usdt: str
    hedge_threshold_usdt: str
    max_unhedged_sec: float
    adverse_move_bps: str
    min_acceptable_basis_bps: str
    close_premium_pct: str | None = None
    hard_max_unhedged_usdt: str
    min_margin_ratio: str | None = None
    max_borrow_apr_pct: str | None = None
    taker_order_type: str
    max_slippage_bps: str


class TaskParamRecommendationResponse(BaseModel):
    spot_symbol: str
    perp_symbol: str
    direction: str
    action: str
    maker_leg: str
    target_notional_usdt: str
    ref_price: str | None = None
    hard_max_unhedged_usdt: str
    single_slice_usdt: str
    hedge_threshold_usdt: str
    max_unhedged_sec: int
    adverse_move_bps: str
    min_acceptable_basis_bps: str
    taker_order_type: str
    max_slippage_bps: str
    leverage: int
    margin_leverage: int
    liquidity_tier: Literal["deep", "medium", "thin"]
    estimated_slices: int
    taker_depth_5bps_usdt: str | None = None
    taker_depth_10bps_usdt: str | None = None
    taker_spread_bps: str | None = None
    live_basis_bps: str | None = None
    est_slice_slippage_bps: str | None = None
    history_sample_count: int = 0
    history_p90_slippage_bps: str | None = None
    history_timeout_rate_pct: str | None = None
    tier_leverage_applied: bool = False
    basis_warning: str | None = None
    summary_notes: list[str] = Field(default_factory=list)
    est_spot_price: str | None = None
    est_perp_price: str | None = None
    est_market_premium_pct: str | None = None
    est_market_premium_bps: str | None = None
    est_effective_basis_bps: str | None = None
    est_entry_spread_pnl_usdt: str | None = None
    est_open_fee_bps: str | None = None
    est_open_fee_usdt: str | None = None
    est_net_open_start_usdt: str | None = None
    est_net_apr_pct: str | None = None
    est_open_breakeven_hours: str | None = None
    est_open_breakeven_note: str | None = None
    est_depth_sufficient: bool = False


class FillItemResponse(BaseModel):
    fill_id: str
    task_id: str
    client_order_id: str
    exchange_order_id: str
    symbol: str
    inst_type: str
    leg_type: str
    leg_role: str
    side: str
    fill_price: str
    fill_qty_base: str
    notional_usdt: str
    fee: str
    fee_ccy: str
    is_maker: bool
    ts_ms: int


class OrderBookLevelResponse(BaseModel):
    price: str
    qty_base: str
    notional_usdt: str


class LegOrderBookResponse(BaseModel):
    symbol: str
    inst_type: str
    leg_type: str
    leg_role: str
    side: str
    best_bid: str | None = None
    best_ask: str | None = None
    mid_price: str | None = None
    spread_bps: str | None = None
    ts_ms: int | None = None
    bids: list[OrderBookLevelResponse] = Field(default_factory=list)
    asks: list[OrderBookLevelResponse] = Field(default_factory=list)


class TaskEventItemResponse(BaseModel):
    ts_ms: int
    level: str
    event_type: str
    message: str
    count: int = 1


class TaskSnapshotResponse(BaseModel):
    task_id: str
    venue: str
    env: str
    spot_symbol: str
    perp_symbol: str
    symbol_base: str
    symbol_quote: str
    direction: str
    action: str
    maker_leg: str
    state: str
    state_reason: str | None = None
    state_label: str | None = None
    stop_reason: str | None = None
    target_reached: bool = False
    remaining_notional_usdt: str | None = None
    remaining_base_qty: str | None = None
    resume_block_reason: str | None = None
    is_active: bool
    is_terminal: bool
    can_resume: bool
    can_create_close: bool
    force_market_mode: bool = False
    close_premium_pct: str | None = None
    target_notional_usdt: str | None = None
    target_base_qty: str | None = None
    target_display: str
    progress_pct: str
    gross_maker_filled_base: str
    maker_filled_notional_usdt: str
    maker_avg_price: str | None = None
    gross_taker_filled_base: str
    taker_filled_notional_usdt: str
    taker_avg_price: str | None = None
    active_maker_order_price: str | None = None
    active_maker_order_qty_base: str | None = None
    active_maker_order_side: str | None = None
    active_maker_order_status: str | None = None
    target_quote_price: str | None = None
    quote_basis_allowed: bool | None = None
    quote_basis_reason: str | None = None
    current_basis_bps: str | None = None
    ref_price: str | None = None
    unhedged_net_base: str
    unhedged_net_usdt: str | None = None
    in_flight_hedge_base: str
    projected_unhedged_base: str
    total_fees_by_ccy: dict[str, str]
    fill_count: int
    last_error: str | None = None
    updated_ts_ms: int
    spot_orderbook: LegOrderBookResponse | None = None
    perp_orderbook: LegOrderBookResponse | None = None
    recent_events: list[TaskEventItemResponse] = Field(default_factory=list)
    recent_fills: list[FillItemResponse] = Field(default_factory=list)
    source_open_task_id: str | None = None
    parent_snipe_task_id: str | None = None
    remaining_close_qty_base: str | None = None
    close_verification: dict[str, Any] | None = None
    locked_spot_vwap: str | None = None
    locked_perp_vwap: str | None = None
    locked_entry_premium_pct: str | None = None
    locked_entry_premium_bps: str | None = None
    locked_effective_basis_bps: str | None = None
    locked_entry_spread_pnl_usdt: str | None = None
    locked_open_fee_usdt: str | None = None
    locked_net_open_start_usdt: str | None = None
    locked_basis_status: str | None = None
    locked_basis_note: str | None = None


class PortfolioCloseNowRequest(BaseModel):
    """REST payload for one-click direct close from the portfolio table."""

    model_config = ConfigDict(extra="forbid")

    spot_symbol: str = Field(min_length=3)
    perp_symbol: str = Field(min_length=3)
    direction: ArbDirection
    target_base_qty: SafeDecimal = Field(gt=Decimal("0"))
    notional_usdt: SafeDecimal | None = Field(default=None, gt=Decimal("0"))

    close_premium_pct: ClosePremiumPct | None = None
    force_market_mode: bool = False
    replace_premium_task_id: str | None = Field(default=None, min_length=3, max_length=64)
    replace_premium_watch_id: str | None = Field(default=None, min_length=3, max_length=64)
    replace_close_task_id: str | None = Field(default=None, min_length=3, max_length=64)

    @model_validator(mode="after")
    def validate_replacement(self) -> "PortfolioCloseNowRequest":
        if self.force_market_mode and self.close_premium_pct is not None:
            raise ValueError("市价全平模式不可与溢价平仓条件同时设置")
        replace_ids = [
            x
            for x in (
                self.replace_premium_task_id,
                self.replace_premium_watch_id,
                self.replace_close_task_id,
            )
            if x
        ]
        if replace_ids and self.close_premium_pct is not None:
            raise ValueError("仅一键平仓可接替溢价平仓任务")
        if len(replace_ids) > 1:
            raise ValueError("接替参数冲突，请刷新持仓后重试")
        if self.replace_close_task_id and not self.force_market_mode:
            raise ValueError("仅市价全平可接替运行中的限价平仓任务")
        return self


class ClosePremiumUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    close_premium_pct: ClosePremiumPct


class PremiumCloseWatchCreateRequest(BaseModel):
    """REST payload for Stage-1 preset premium close monitoring."""

    model_config = ConfigDict(extra="forbid")

    spot_symbol: str = Field(min_length=3)
    perp_symbol: str = Field(min_length=3)
    direction: ArbDirection
    close_premium_pct: ClosePremiumPct
    notional_usdt: SafeDecimal | None = Field(default=None, gt=Decimal("0"))


class PremiumCloseWatchResponse(BaseModel):
    """API/WebSocket representation of a Stage-1 preset premium close watch."""

    watch_id: str
    venue: str
    env: str
    spot_symbol: str
    perp_symbol: str
    symbol_base: str
    direction: str
    close_premium_pct: str
    auto_cleanup: bool
    notional_usdt: str | None = None
    status: str
    triggered_task_id: str | None = None
    stop_reason: str = ""
    created_ts_ms: int
    updated_ts_ms: int
    triggered_ts_ms: int | None = None
    last_checked_ts_ms: int | None = None
    current_premium_pct: str | None = None
    spot_price: str | None = None
    perp_bid: str | None = None
    perp_ask: str | None = None
    reason: str = ""
    last_error: str | None = None


class CleanupRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ccy: str = Field(pattern=r"^[A-Z0-9]{1,24}$")
    confirmation: str | None = Field(default=None, min_length=32, max_length=32)


class PortfolioRebalanceRequest(BaseModel):
    """REST payload for dual-leg delta rebalance (`add` or `reduce`)."""

    model_config = ConfigDict(extra="forbid")

    spot_symbol: str = Field(min_length=3)
    perp_symbol: str = Field(min_length=3)
    direction: ArbDirection
    mode: Literal["add", "reduce"]
    dry_run: bool = False


class PortfolioRebalanceResponse(BaseModel):
    executed: bool
    dry_run: bool
    mode: Literal["add", "reduce"]
    direction: str
    action_label: str
    leg_type: str
    inst_type: str
    symbol: str
    side: str
    qty_base: str
    exchange_size: str
    ref_price: str
    estimated_notional_usdt: str
    current_spot_base: str
    current_perp_base: str
    current_net_delta_base: str
    current_net_delta_usdt: str
    projected_net_delta_base: str
    projected_net_delta_usdt: str
    client_order_id: str | None = None
    exchange_order_id: str | None = None
    order_status: str | None = None
    filled_qty_base: str | None = None
    post_net_delta_base: str | None = None
    post_net_delta_usdt: str | None = None
    planned_order_count: int = 1
    batch_qty_base: list[str] = Field(default_factory=list)
    order_count: int = 0
    client_order_ids: list[str] = Field(default_factory=list)
    exchange_order_ids: list[str] = Field(default_factory=list)
    warning: str | None = None


class CloseDraftResponse(BaseModel):
    source_task_id: str
    source_direction: str
    source_gross_maker_filled_base: str
    draft: dict[str, Any]
    preview: TaskPreviewResponse


class MarginTierFields(BaseModel):
    # Margin tiers of the current position: tier in use and tier count per leg, the single-leg
    # USDT that still fits before a leg moves up, and what that step does to the whole pair.
    loan_tier: int | None = None
    loan_tiers: int | None = None
    swap_tier: int | None = None
    swap_tiers: int | None = None
    tier_pct: str | None = None
    tier_room_usdt: str | None = None
    tier_next_pct: str | None = None
    tier_jump_usd: str | None = None
    tier_cut_usdt: str | None = None
    tier_cut_pct: str | None = None
    tier_cut_freed_usd: str | None = None


class ScanOpportunityResponse(MarginTierFields):
    maintenance_pct: str | None = None
    loan_mm_pct: str | None = None
    swap_mm_pct: str | None = None
    estimated_add_usdt: str | None = None
    annual_income_usdt: str | None = None
    combined_apr_pct: str | None = None
    margin_note: str = ""
    # OKX margin_rank only. Carry per day at current rates on single-leg notional, before the
    # one-off round-trip cost, which is reported through breakeven_days.
    rank_state: Literal["open", "snipe", "busy", "unknown", "blocked"] | None = None
    room_usdt: str | None = None
    loan_room_usdt: str | None = None  # what OKX still lends this account, whatever its pool holds
    daily_net_bps: str | None = None
    daily_funding_bps: str | None = None
    daily_borrow_bps: str | None = None
    round_trip_cost_bps: str | None = None
    day_funding_apr_pct: str | None = None
    rate_note: Literal["spike", "latest_only", "default"] | None = None
    held: bool = False  # listed regardless of volume and of the requested row count
    # One plan across all listed coins on a shared margin budget. The ratio is cumulative: the
    # account after this step and every earlier one. trade_* is the historical average result of
    # one whole trade per 10,000 of single-leg notional, and plan_profit_usdt applies it.
    trade_carry_bps: str | None = None
    trade_basis_bps: str | None = None
    trade_profit_bps: str | None = None
    plan_step: int | None = None
    plan_add_usdt: str | None = None
    plan_margin_usd: str | None = None
    plan_rate_pct: str | None = None
    plan_mm_pct: str | None = None
    plan_profit_usdt: str | None = None
    plan_note: str = ""
    # How comparable new entries turned out, per 10,000 of single-leg notional after costs.
    # None when the 24h funding record, the borrow rate or a price is missing.
    rating: Literal["C", "B", "A", "S", "SS", "SSS"] | None = None
    rating_profit_bps: str | None = None
    rating_notes: list[str] = Field(default_factory=list)
    # Only where the gap alone decides about an A: the other grade, and the gap where it turns.
    rating_turns_to: str | None = None
    rating_turns_at_bps: str | None = None
    catch_rating: str | None = None  # for the coin sniper, which has to wait for quota
    pinned: bool = False  # grade A or better, or lost it just now: ahead of the daily return
    pinned_from: str | None = None  # the grade it has just lost
    rank: int
    perp_symbol: str
    spot_symbol: str
    base_ccy: str
    direction: str
    funding_rate: str
    funding_rate_pct: str
    predicted_rate: str | None = None
    predicted_rate_pct: str | None = None
    interval_hours: str
    gross_funding_apr_pct: str
    borrow_cost_apr_pct: str
    borrow_available_base: str | None = None
    borrow_available_usdt: str | None = None
    borrow_quota_source: str | None = None
    borrow_supported: bool | None = None
    borrow_availability_status: str = "unknown"
    borrow_status_reason: str = ""
    borrow_checked_ts_ms: int | None = None
    spot_collateral_eligible: bool | None = None
    spot_collateral_discount_rate: str | None = None
    spot_collateral_reason: str = ""
    net_apr_pct: str
    breakeven_days: str | None = None
    volume_24h_usdt: str
    spot_price: str | None = None
    perp_price: str | None = None
    premium_pct: str | None = None
    premium_bps: str | None = None
    premium_24h_avg_pct: str | None = None
    premium_7d_avg_pct: str | None = None
    premium_7d_min_pct: str | None = None
    premium_7d_max_pct: str | None = None
    premium_7d_percentile: str | None = None
    entry_spot_vwap: str | None = None
    entry_perp_vwap: str | None = None
    entry_premium_pct: str | None = None
    entry_premium_bps: str | None = None
    entry_basis_pnl_usdt: str | None = None
    basis_floating_pnl_usd: str | None = None
    basis_pnl_scope: str = "unavailable"
    basis_coverage_pct: str | None = None
    basis_pnl_note: str = ""


class PairCarryResponse(BaseModel):
    """Booked so far on a position that is still open; closing the rest is not included."""

    net_usdt: str | None = None
    funding_usdt: str | None = None
    interest_usdt: str | None = None
    fees_usdt: str | None = None
    spread_usdt: str | None = None
    since_ts_ms: int | None = None
    synced_ts_ms: int | None = None
    complete: bool = True
    pending: bool = False


class AutoSnipeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


class AutoSnipeCoin(BaseModel):
    """A coin the automatic sniper has a task for, or one it left out and why."""

    ccy: str
    grade: str | None = None
    task_status: str | None = None
    caught_usdt: str | None = None
    target_usdt: str | None = None
    note: str = ""


class AutoSnipeResponse(BaseModel):
    enabled: bool
    mm_pct: str | None = None
    stop_mm_pct: str
    coin_cap_usdt: str
    scanned_ts_ms: int | None = None
    scanned: int = 0
    stopping: list[str] = Field(default_factory=list)
    running: list[str] = Field(default_factory=list)  # all loop tasks, also those started by hand
    coins: list[AutoSnipeCoin] = Field(default_factory=list)
    note: str = ""
    error: str = ""


class AutoCloseRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ccy: str = Field(pattern=r"^[A-Z0-9]{1,24}$")
    enabled: bool


class AutoCloseResponse(BaseModel):
    """The automatic close of one coin, and how close it is to acting."""

    status: Literal["off", "armed", "closing", "stuck"]
    lost_pct: str | None = None  # None: the bills cannot tell
    limit_pct: str
    wait_until_ts_ms: int | None = None  # waiting for a better premium until then
    borrowing: bool = False  # not judged until the loop task of this coin has stopped
    note: str = ""


class PortfolioPairResponse(MarginTierFields):
    carry: PairCarryResponse | None = None
    auto_close: AutoCloseResponse | None = None
    # Is it worth keeping? Same letters as the scan page, reverse positions only.
    rating: Literal["C", "B", "A", "S", "SS", "SSS"] | None = None
    rating_profit_bps: str | None = None  # the estimate behind the grade, for sorting
    rating_low_since_ts_ms: int | None = None  # grade C at every full hour since, 60 h at most
    rating_notes: list[str] = Field(default_factory=list)
    # Grade and basis together: leave with the basis profit, wait for the basis, or leave.
    rating_advice: Literal["take", "wait", "close"] | None = None
    rating_advice_note: str = ""
    maintenance_pct: str | None = None
    loan_mm_pct: str | None = None
    swap_mm_pct: str | None = None
    maintenance_usd: str | None = None
    maintenance_share_pct: str | None = None
    paired_annual_income_usdt: str | None = None
    combined_apr_pct: str | None = None
    close_mm_pct: str | None = None
    close_mm_gain_pp: str | None = None
    close_mm_unbounded: bool = False
    margin_note: str = ""
    base_ccy: str
    spot_symbol: str
    perp_symbol: str
    direction: str
    spot_base: str
    spot_cash_base: str
    spot_liability_base: str
    spot_equity_usd: str
    spot_notional_usdt: str | None = None
    spot_liability_usdt: str | None = None
    borrow_available_base: str | None = None
    borrow_available_usdt: str | None = None
    borrow_inventory_status: str = "unknown"
    borrow_inventory_note: str = "当前账户可借额度尚未核实"
    borrow_inventory_checked_ts_ms: int | None = None
    perp_notional_usdt: str | None = None
    perp_base: str
    perp_avg_price: str
    mark_price: str
    perp_unrealized_pnl_usd: str
    net_delta_base: str
    net_delta_usdt: str
    abs_net_delta_usdt: str
    delta_warning: bool
    position_status: str = "paired"
    position_warning: str | None = None
    funding_rate: str | None = None
    funding_rate_pct: str | None = None
    predicted_rate: str | None = None
    predicted_rate_pct: str | None = None
    interval_hours: str | None = None
    next_funding_ts_ms: int | None = None
    borrow_apr_pct: str
    funding_apr_pct: str | None = None
    net_apr_pct: str | None = None
    is_rate_inverted: bool = False
    arb_notional_usdt: str
    recommended_close_qty_base: str
    position_created_ts_ms: int | None = None
    spot_price: str | None = None
    perp_price: str | None = None
    premium_pct: str | None = None
    premium_bps: str | None = None
    premium_24h_avg_pct: str | None = None
    premium_7d_avg_pct: str | None = None
    premium_7d_min_pct: str | None = None
    premium_7d_max_pct: str | None = None
    premium_7d_percentile: str | None = None
    entry_spot_vwap: str | None = None
    entry_perp_vwap: str | None = None
    entry_premium_pct: str | None = None
    entry_premium_bps: str | None = None
    entry_basis_pnl_usdt: str | None = None
    basis_floating_pnl_usd: str | None = None
    basis_pnl_scope: str = "unavailable"
    basis_coverage_pct: str | None = None
    basis_pnl_note: str = ""


class PremiumHistoryPointResponse(BaseModel):
    ts_ms: int
    spot_price: str
    perp_price: str
    premium_pct: str
    premium_bps: str


class PremiumHistoryResponse(BaseModel):
    spot_symbol: str
    perp_symbol: str
    window: str
    bar: str
    current_spot_price: str | None = None
    current_perp_price: str | None = None
    current_premium_pct: str | None = None
    current_premium_bps: str | None = None
    avg_premium_pct: str | None = None
    avg_premium_bps: str | None = None
    median_premium_pct: str | None = None
    median_premium_bps: str | None = None
    min_premium_pct: str | None = None
    min_premium_bps: str | None = None
    max_premium_pct: str | None = None
    max_premium_bps: str | None = None
    current_percentile: str | None = None
    sample_count: int
    points: list[PremiumHistoryPointResponse]
    ts_ms: int


class CapacityConstraintResponse(BaseModel):
    key: str
    label: str
    max_new_notional_usdt: str
    is_bottleneck: bool
    detail: str


class DirectionCapacityResponse(BaseModel):
    direction: str
    gross_max_new_usdt: str
    net_max_new_usdt: str
    bottleneck_key: str
    bottleneck_label: str
    per_usdt_margin_cost: str
    per_usdt_mmr_add: str
    projected_total_arb_usdt: str
    projected_margin_ratio: str | None = None
    projected_imr_utilization_pct: str
    projected_arb_leverage: str
    constraints: list[CapacityConstraintResponse] = Field(default_factory=list)


class StressScenarioResponse(BaseModel):
    label: str
    price_move_pct: str
    basis_shock_pct: str
    projected_adjusted_equity_usd: str
    projected_mmr_usd: str
    projected_margin_ratio: str | None = None
    survives: bool
    status: str


class CapitalSizingParamsResponse(BaseModel):
    target_margin_ratio: str = "2.00"
    planned_perp_leverage: str = "10"
    planned_margin_leverage: str = "10"
    reserve_margin_pct: str = "10"
    spot_collateral_discount: str = "0.85"
    assumed_perp_mmr_pct: str | None = None
    assumed_margin_mmr_pct: str | None = None
    stress_price_move_pct: str = "30"
    stress_basis_shock_pct: str = "2"
    max_arb_leverage_cap: str | None = None


class AccountCapitalMonitorResponse(BaseModel):
    execution_policy: dict[str, Any] | None = None
    venue: str = "okx"
    env: str
    simulated: bool
    credentials_configured: bool = False
    account_mode: str
    account_mode_label: str
    liquidation_margin_ratio: str = "1.00"
    safety_level: str = "unknown"
    safety_label: str = "未检测"
    safety_reasons: list[str] = Field(default_factory=list)
    total_equity_usd: str | None = None
    adjusted_equity_usd: str | None = None
    collateral_haircut_usd: str | None = None
    collateral_ratio_pct: str | None = None
    available_margin_usd: str | None = None
    initial_margin_usd: str | None = None
    maintenance_margin_usd: str | None = None
    order_frozen_margin_usd: str | None = None
    margin_ratio: str | None = None
    imr_utilization_pct: str | None = None
    mmr_utilization_pct: str | None = None
    liquidation_buffer_usd: str | None = None
    liquidation_drawdown_pct: str | None = None
    reserve_margin_usd: str | None = None
    deployable_margin_usd: str | None = None
    free_usdt_usd: str | None = None
    total_spot_long_usd: str | None = None
    total_spot_liability_usd: str | None = None
    total_perp_notional_usd: str | None = None
    total_arb_notional_usd: str | None = None
    gross_exposure_usd: str | None = None
    net_delta_usd: str | None = None
    abs_net_delta_usd: str | None = None
    arb_leverage: str | None = None
    gross_leverage: str | None = None
    net_delta_leverage: str | None = None
    liability_leverage: str | None = None
    empirical_portfolio_mmr_pct: str | None = None
    empirical_portfolio_imr_pct: str | None = None
    effective_perp_mmr_pct: str | None = None
    effective_margin_mmr_pct: str | None = None
    mmr_rate_source: str = "default"
    active_open_tasks_remaining_usdt: str = "0.00"
    max_survivable_pump_pct: str | None = None
    suggested_deleverage_usdt: str = "0.00"
    negative_capacity: DirectionCapacityResponse | None = None
    positive_capacity: DirectionCapacityResponse | None = None
    stress_scenarios: list[StressScenarioResponse] = Field(default_factory=list)
    params: CapitalSizingParamsResponse = Field(default_factory=CapitalSizingParamsResponse)
    ts_ms: int | None = None
    warning: str | None = None
    error: str | None = None


class ReverseCapacityResponse(BaseModel):
    floor_pct: str
    budget_fallback: bool = False
    mm_room_usdt: str | None = None
    mm_constraint: str | None = None
    estimated_usdt: str | None = None
    projected_mm_pct: str | None = None
    constraint: str | None = None
    allocations_usdt: dict[str, str] = Field(default_factory=dict)
    note: str | None = None


class PortfolioSummaryResponse(BaseModel):
    reverse_capacity: ReverseCapacityResponse | None = None
    venue: str = "okx"
    env: str
    simulated: bool
    account_health: AccountHealthResponse
    capital_monitor: AccountCapitalMonitorResponse | None = None
    pairs: list[PortfolioPairResponse]
    basis_monitor: dict[str, Any] | None = None
    cleanup_assets: list[str] = Field(default_factory=list)
    total_arb_notional_usdt: str
    total_net_delta_usdt: str
    total_abs_net_delta_usdt: str
    weighted_net_apr_pct: str | None = None
    risk_monitor_enabled: bool
    exposure_monitor_enabled: bool = True
    external_alerts_configured: bool = False
    ts_ms: int
    warning: str | None = None


class FundingHistoryItemResponse(BaseModel):
    ts_ms: int
    funding_rate: str
    funding_rate_pct: str
    realized_rate: str
    realized_rate_pct: str


class FundingWindowStatsResponse(BaseModel):
    window: str
    window_days: int
    settlement_count: int
    covered_days: str
    cumulative_rate_pct: str
    directional_cumulative_rate_pct: str
    avg_rate_pct: str
    min_rate_pct: str
    max_rate_pct: str
    positive_count: int
    negative_count: int
    favorable_count: int
    consistency_pct: str
    daily_net_rate_pct: str
    daily_net_bps: str
    daily_net_profit_usdt: str
    gross_apr_pct: str
    net_apr_pct: str


class ExecutionCostResponse(BaseModel):
    direction: str
    maker_leg: str
    notional_usdt: str
    slice_usdt: str
    clip_usdt: str
    has_spot_market: bool
    fee_source: str
    maker_fee_bps: str
    taker_fee_bps: str
    open_fee_bps: str
    open_fee_usdt: str
    spot_best_bid: str | None = None
    spot_best_ask: str | None = None
    spot_spread_bps: str | None = None
    perp_best_bid: str | None = None
    perp_best_ask: str | None = None
    perp_spread_bps: str | None = None
    maker_quote_price: str | None = None
    taker_vwap_price: str | None = None
    taker_depth_sufficient: bool
    taker_half_spread_bps: str
    taker_depth_slippage_bps: str
    open_taker_slippage_bps: str
    open_taker_slippage_usdt: str
    close_taker_slippage_bps: str
    open_friction_cost_bps: str
    open_friction_cost_usdt: str
    mid_premium_bps: str | None = None
    entry_basis_bps: str | None = None
    open_net_with_basis_bps: str | None = None
    open_net_with_basis_usdt: str | None = None
    round_trip_fee_bps: str
    round_trip_friction_cost_bps: str
    round_trip_friction_cost_usdt: str
    round_trip_with_basis_bps: str | None = None
    round_trip_with_basis_usdt: str | None = None
    warning: str | None = None
    est_spot_price: str | None = None
    est_perp_price: str | None = None
    est_market_premium_pct: str | None = None
    est_market_premium_bps: str | None = None
    est_effective_basis_bps: str | None = None
    est_entry_spread_pnl_usdt: str | None = None
    est_open_fee_bps: str | None = None
    est_open_fee_usdt: str | None = None
    est_net_open_start_usdt: str | None = None
    est_net_apr_pct: str | None = None
    est_open_breakeven_hours: str | None = None
    est_open_breakeven_note: str | None = None
    est_depth_sufficient: bool = False


class BreakevenScenarioResponse(BaseModel):
    basis: str
    label: str
    daily_net_rate_pct: str
    daily_net_bps: str
    daily_net_profit_usdt: str
    net_apr_pct: str
    open_breakeven_days: str | None = None
    open_breakeven_hours: str | None = None
    open_breakeven_periods: str | None = None
    open_with_basis_breakeven_days: str | None = None
    round_trip_breakeven_days: str | None = None
    round_trip_breakeven_hours: str | None = None
    round_trip_breakeven_periods: str | None = None
    pure_funding_breakeven_days: str | None = None
    basis_unchanged_breakeven_days: str | None = None
    basis_converge_projected_days: str | None = None
    basis_stress_breakeven_days: str | None = None
    basis_converge_note: str = ""


class BasisStressScenarioResponse(BaseModel):
    shock_pct: str
    estimated_loss_usdt: str
    projected_margin_ratio: str | None = None
    recovery_days: str | None = None
    survives: bool
    status: str


class BasisAnalyticsResponse(BaseModel):
    percentile_24h: str | None = None
    percentile_7d: str | None = None
    max_discount_pct: str | None = None
    std_dev_pct: str | None = None
    velocity_bps_per_hour: str | None = None
    max_adverse_1m_pct: str | None = None
    max_adverse_5m_pct: str | None = None
    max_adverse_1h_pct: str | None = None
    estimated_exit_cost_bps: str = "0.00"
    stress_scenarios: list[BasisStressScenarioResponse] = Field(default_factory=list)


class OpportunityDetailResponse(BaseModel):
    spot_symbol: str
    perp_symbol: str
    base_ccy: str
    direction: str
    recommended_direction: str
    has_spot_market: bool
    current_funding_rate_pct: str
    predicted_funding_rate_pct: str | None = None
    interval_hours: str
    next_funding_ts_ms: int
    borrow_apr_pct: str
    fee_rates_spot_maker_bps: str
    fee_rates_spot_taker_bps: str
    fee_rates_swap_maker_bps: str
    fee_rates_swap_taker_bps: str
    fee_source: str
    windows: list[FundingWindowStatsResponse]
    cost_estimate: ExecutionCostResponse
    breakeven_scenarios: list[BreakevenScenarioResponse]
    history_points: list[FundingHistoryItemResponse]
    ts_ms: int
    # V2 enrichments
    window_6h: FundingWindowStatsResponse | None = None
    instant_net_apr_pct: str | None = None
    historical_net_apr_pct: str | None = None
    conservative_net_apr_pct: str | None = None
    capital_roe_pct: str | None = None
    borrow_rate_confirmed: bool = True
    history_coverage_hours: str | None = None
    meets_min_coverage: bool = False
    decay_rate_pct_per_day: str | None = None
    basis_analytics: BasisAnalyticsResponse | None = None


class V2ScanOpportunityResponse(BaseModel):
    rank: int
    zone: str
    perp_symbol: str
    spot_symbol: str
    base_ccy: str
    direction: str
    funding_rate: str
    funding_rate_pct: str
    predicted_rate_pct: str | None = None
    interval_hours: str
    supports_borrow: bool
    borrow_status: str
    borrow_status_reason: str
    borrow_available_base: str | None = None
    borrow_available_usdt: str | None = None
    account_loan_quota: str | None = None
    account_surplus_limit: str | None = None
    account_used_limit: str | None = None
    borrow_rate_confirmed: bool
    actual_borrow_apr_pct: str | None = None
    instant_net_apr_pct: str | None = None
    historical_net_apr_pct: str | None = None
    conservative_net_apr_pct: str | None = None
    capital_roe_pct: str | None = None
    executable_scale_usdt: str
    expected_daily_net_profit_usdt: str
    premium_pct: str | None = None
    premium_bps: str | None = None
    last_borrow_check_ts_ms: int | None = None
    in_snipe_queue: bool = False
    risk_level: str = "normal"
    volume_24h_usdt: str


class V2ScanResponse(BaseModel):
    executable: list[V2ScanOpportunityResponse]
    waiting_borrow: list[V2ScanOpportunityResponse]
    non_executable: list[V2ScanOpportunityResponse]
    checked_ts_ms: int
    account_mode_label: str | None = None
    acct_lv: str | None = None
    stgy_type: str | None = None


class SnipeTaskCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    perp_symbol: str = Field(min_length=3)
    spot_symbol: str | None = None
    direction: ArbDirection = ArbDirection.NEGATIVE
    target_notional_usdt: SafeDecimal = Field(default=Decimal("2000"), gt=Decimal("0"))
    single_exec_max_usdt: SafeDecimal | None = Field(default=None, gt=Decimal("0"))
    min_conservative_apr_pct: SafeDecimal | None = None
    is_high_priority: bool = False
    auto_execute_authorized: bool = False
    min_batch_usdt: SafeDecimal = Field(default=Decimal("0"), ge=Decimal("0"))
    wait_for_recovery: bool = False

    @model_validator(mode="after")
    def validate_batch_target(self):
        if self.single_exec_max_usdt is not None and self.min_batch_usdt > self.single_exec_max_usdt:
            raise ValueError("触发批次金额不能超过单批上限")
        return self


class SnipeBatchCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    batch_id: str = Field(pattern=r"^[a-zA-Z0-9-]{8,64}$")
    items: list[SnipeTaskCreateRequest] = Field(min_length=1, max_length=20)

    @model_validator(mode="after")
    def unique_coins(self):
        coins = [extract_base_ccy(item.perp_symbol.strip().upper()) for item in self.items]
        if len(coins) != len(set(coins)):
            raise ValueError("同一批次不能重复添加币种")
        if any(item.direction != ArbDirection.NEGATIVE for item in self.items):
            raise ValueError("等待借币批次仅支持反套方向")
        return self


class SnipeTaskResponse(BaseModel):
    task_id: str
    ccy: str
    spot_symbol: str
    perp_symbol: str
    direction: str
    state: str
    target_notional_usdt: str
    completed_notional_usdt: str
    remaining_notional_usdt: str
    single_exec_max_usdt: str
    min_conservative_apr_pct: str
    priority_score: str
    query_count: int
    attempt_count: int
    success_count: int
    last_borrow_avail_base: str | None = None
    last_borrow_avail_usdt: str | None = None
    last_conservative_apr_pct: str | None = None
    last_success_ts_ms: int | None = None
    last_failure_reason: str = ""
    waited_sec: float = 0.0
    poll_interval_sec: float
    next_poll_ts_ms: int
    is_high_priority: bool
    auto_execute_authorized: bool
    min_batch_usdt: str = "0"
    wait_for_recovery: bool = False
    reserved_margin_usdt: str
    active_execution_task_id: str | None = None
    last_execution_task_id: str | None = None
    active_execution_state: str | None = None
    completed_base_qty: str = "0"
    unhedged_exposure_base: str = "0"
    state_version: int = 0
    reconciled_liability_base: str | None = None
    reconciled_spot_net_base: str | None = None
    reconciled_perp_base: str | None = None
    reconciled_net_delta_base: str | None = None


class EmergencyCloseAllRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    confirm_phrase: str = ""
    auto_repay_authorized: bool = False


class EmergencyToggleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = True


class PositionBillItemResponse(BaseModel):
    bill_id: str
    ts_ms: int
    ccy: str
    amount_base: str | None = None
    amount_usdt: str
    price: str | None = None
    note: str | None = None


class PortfolioPairDetailResponse(BaseModel):
    venue: str
    base_ccy: str
    spot_symbol: str
    perp_symbol: str
    direction: str
    spot_position_base: str
    spot_liability_base: str
    perp_position_base: str
    arb_notional_usdt: str
    ref_price: str
    opened_since_ts_ms: int | None = None
    holding_hours: str | None = None
    bill_scope_label: str
    warnings: list[str] = Field(default_factory=list)
    ts_ms: int

    # 1. Borrow interest
    borrow_apr_pct: str
    borrow_hourly_rate_pct: str
    hourly_interest_est_base: str
    hourly_interest_est_usdt: str
    latest_interest_bill_base: str | None = None
    latest_interest_bill_usdt: str | None = None
    latest_interest_bill_ts_ms: int | None = None
    paid_interest_base: str | None = None
    paid_interest_usdt: str | None = None
    accrued_interest_base: str = "0"
    accrued_interest_usdt: str = "0"
    interest_bill_count: int = 0
    interest_bills: list[PositionBillItemResponse] = Field(default_factory=list)

    # 2. Open fees & slippage
    open_orders_found: bool = False
    open_spot_order_count: int = 0
    open_perp_order_count: int = 0
    open_spot_qty_base: str = "0"
    open_perp_qty_base: str = "0"
    open_spot_notional_usdt: str = "0"
    open_perp_notional_usdt: str = "0"
    open_spot_fee_usdt: str | None = None
    open_perp_fee_usdt: str | None = None
    open_total_fee_usdt: str | None = None
    # Execution versus order reference: positive = loss, negative = improvement.
    # Diagnostic only; the actual entry spread already includes this effect.
    open_slippage_usdt: str | None = None
    open_slippage_bps: str | None = None
    open_slippage_source: str = "unavailable"
    # Fees minus directional entry spread PnL (negative cost = net entry benefit).
    open_total_cost_usdt: str | None = None
    open_total_cost_bps: str | None = None
    spot_open_vwap: str | None = None
    perp_open_vwap: str | None = None
    entry_basis_pnl_usdt: str | None = None
    entry_basis_bps: str | None = None

    # 3. Realized funding & next funding
    realized_funding_usdt: str | None = None
    funding_bill_count: int = 0
    funding_bills: list[PositionBillItemResponse] = Field(default_factory=list)
    current_funding_rate_pct: str | None = None
    predicted_funding_rate_pct: str | None = None
    funding_interval_hours: int | None = None
    next_funding_ts_ms: int | None = None
    estimated_next_funding_usdt: str | None = None

    # Summary
    # Includes entry spread; excludes closing costs and subsequent basis changes.
    net_realized_carry_usdt: str | None = None
