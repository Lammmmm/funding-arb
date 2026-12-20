"""Pydantic v2 configuration schemas with cross-field quantitative safety checks."""

from decimal import Decimal
from pydantic import BaseModel, ConfigDict, Field, model_validator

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


class SystemConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    env: Environment = Environment.DEMO
    log_level: str = "INFO"
    state_db_path: str = "data/state.sqlite3"
    reconcile_interval_sec: float = Field(default=10.0, gt=0.5)


class ExchangeConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    venue: VenueId = VenueId.OKX
    account_mode: AccountMode = AccountMode.UNIFIED_MULTI_CCY
    margin_mode: MarginMode = MarginMode.CROSS
    leverage: int = Field(default=10, ge=1, le=50)
    margin_leverage: int = Field(default=10, ge=1, le=20)
    auto_apply_open_leverage: bool = True
    pos_mode: PositionMode = PositionMode.NET
    recv_window_ms: int = Field(default=5000, ge=1000, le=60000)


class TaskTargetConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_id: str = Field(min_length=3)
    symbol_base: str = Field(min_length=1)
    symbol_quote: str = Field(default="USDT", min_length=1)
    spot_symbol: str = Field(min_length=3)
    perp_symbol: str = Field(min_length=3)
    direction: ArbDirection
    action: ArbAction
    target_notional_usdt: Decimal | None = Field(default=None, gt=Decimal("0"))
    target_base_qty: Decimal | None = Field(default=None, gt=Decimal("0"))
    maker_leg: LegType = LegType.SPOT

    @model_validator(mode="after")
    def validate_target_amount(self) -> "TaskTargetConfig":
        has_notional = self.target_notional_usdt is not None
        has_base = self.target_base_qty is not None
        if not has_notional and not has_base:
            raise ValueError(
                "Either `target_notional_usdt` or `target_base_qty` must be specified."
            )
        if has_notional and has_base:
            raise ValueError(
                "Only one of `target_notional_usdt` or `target_base_qty` may be specified, not both."
            )
        return self

    def format_target_display(self) -> str:
        """Render the single active target size using consistent preview/run semantics."""
        if self.target_notional_usdt is not None:
            return f"{self.target_notional_usdt} {self.symbol_quote}"
        assert self.target_base_qty is not None
        return f"{self.target_base_qty} {self.symbol_base}"

    def effective_maker_filled_base(
        self,
        *,
        gross_maker_filled_base: Decimal,
        net_maker_filled_base: Decimal,
    ) -> Decimal:
        """Use net settled base quantity for CLOSE tasks so base-fee deductions are compensated."""
        if self.action == ArbAction.CLOSE:
            return net_maker_filled_base
        return gross_maker_filled_base

    def is_target_filled(self, filled_base: Decimal, filled_notional_usdt: Decimal) -> bool:
        """A settled exposure or an untradeable remainder does not complete the target."""
        if self.target_base_qty is not None:
            return filled_base >= self.target_base_qty
        assert self.target_notional_usdt is not None
        return filled_notional_usdt >= self.target_notional_usdt

    def compute_required_base_qty(self, ref_price: Decimal) -> Decimal:
        """Compute total target quantity in base currency using consistent target semantics."""
        if self.target_base_qty is not None:
            return self.target_base_qty
        assert self.target_notional_usdt is not None
        if ref_price <= Decimal("0"):
            return Decimal("0")
        return self.target_notional_usdt / ref_price

    def compute_remaining_base_qty(
        self,
        *,
        filled_base: Decimal,
        filled_notional_usdt: Decimal,
        ref_price: Decimal,
    ) -> Decimal:
        """Compute remaining Maker target in base currency consistently with preview."""
        if self.target_base_qty is not None:
            rem = self.target_base_qty - filled_base
            return rem if rem > Decimal("0") else Decimal("0")
        assert self.target_notional_usdt is not None
        rem_notional = self.target_notional_usdt - filled_notional_usdt
        if rem_notional <= Decimal("0") or ref_price <= Decimal("0"):
            return Decimal("0")
        return rem_notional / ref_price


class QuotingConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pricing_mode: PricingMode = PricingMode.INSIDE_SPREAD
    offset_bps: Decimal = Decimal("0")
    post_only: bool = True
    single_slice_usdt: Decimal = Field(default=Decimal("1000"), gt=Decimal("0"))
    requote_tolerance_bps: Decimal = Field(default=Decimal("1.5"), ge=Decimal("0"))
    min_requote_interval_ms: int = Field(default=120, ge=30)
    chase_immediately_on_undercut: bool = True
    max_order_age_sec: float = Field(default=30.0, gt=1.0)
    min_acceptable_basis_bps: Decimal = Decimal("-10.0")
    # Portfolio close uses (perp - spot) / spot in percent, independently of the legacy bps gate.
    close_premium_pct: Decimal | None = Field(default=None, gt=-100, max_digits=12, decimal_places=6)
    close_premium_hysteresis_pct: Decimal = Field(
        default=Decimal("0"), ge=Decimal("0"), le=Decimal("10")
    )
    min_anchor_notional_usdt: Decimal = Field(default=Decimal("0"), ge=Decimal("0"))
    max_basis_clamp_distance_bps: Decimal = Field(default=Decimal("5.0"), ge=Decimal("0"))
    close_premium_decay_interval_sec: float | None = Field(default=None, gt=0.0)
    close_premium_decay_step_pct: Decimal | None = Field(
        default=None, gt=Decimal("0"), max_digits=12, decimal_places=6
    )
    close_premium_worst_pct: Decimal | None = Field(
        default=None, gt=Decimal("-100"), max_digits=12, decimal_places=6
    )

    @model_validator(mode="after")
    def validate_decay_fields(self) -> "QuotingConfig":
        decay_fields = (
            self.close_premium_decay_interval_sec,
            self.close_premium_decay_step_pct,
            self.close_premium_worst_pct,
        )
        if any(f is not None for f in decay_fields) and not all(
            f is not None for f in decay_fields
        ):
            raise ValueError(
                "close_premium_decay_interval_sec, close_premium_decay_step_pct, "
                "and close_premium_worst_pct must either all be set or all be None."
            )
        return self


class HedgingConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hedge_threshold_usdt: Decimal = Field(default=Decimal("500"), gt=Decimal("0"))
    max_unhedged_sec: float = Field(default=12.0, gt=0.5)
    adverse_move_bps: Decimal = Field(default=Decimal("12.0"), gt=Decimal("0"))
    taker_order_type: TakerOrderMode = TakerOrderMode.MARKET
    max_slippage_bps: Decimal = Field(default=Decimal("20.0"), gt=Decimal("0"), le=Decimal("200"))
    max_hedge_retries: int = Field(default=3, ge=1, le=10)
    retry_backoff_ms: int = Field(default=200, ge=20)
    compensate_base_fee: bool = True


class RiskConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hard_max_unhedged_usdt: Decimal = Field(default=Decimal("2500"), gt=Decimal("0"))
    min_margin_ratio: Decimal | None = Field(default=None, gt=Decimal("1.05"))
    max_borrow_apr_pct: Decimal | None = Field(default=None, ge=Decimal("0"))
    min_net_funding_apr_pct: Decimal = Decimal("5.0")
    max_consecutive_api_errors: int = Field(default=5, ge=1)
    auto_unwind_on_hedge_fail: bool = True


class AppConfig(BaseModel):
    """Top-level validated configuration object."""

    model_config = ConfigDict(extra="forbid")

    system: SystemConfig = Field(default_factory=SystemConfig)
    exchange: ExchangeConfig = Field(default_factory=ExchangeConfig)
    task: TaskTargetConfig
    quoting: QuotingConfig = Field(default_factory=QuotingConfig)
    hedging: HedgingConfig = Field(default_factory=HedgingConfig)
    risk: RiskConfig = Field(default_factory=RiskConfig)

    @model_validator(mode="after")
    def validate_instrument_pair(self) -> "AppConfig":
        t = self.task
        if self.quoting.close_premium_pct is not None and (
            t.action != ArbAction.CLOSE or t.maker_leg != LegType.SPOT or not self.quoting.post_only
        ):
            raise ValueError("溢价平仓仅支持现货腿 Post-Only 挂单平仓")
        if (
            self.quoting.close_premium_decay_interval_sec is not None
            and self.quoting.close_premium_pct is None
        ):
            raise ValueError("时间阶梯放宽仅支持溢价平仓模式 (close_premium_pct)")
        if self.exchange.venue == VenueId.OKX:
            spot = f"{t.symbol_base}-{t.symbol_quote}"
            perp = f"{spot}-SWAP"
        elif self.exchange.venue == VenueId.BINANCE:
            spot = perp = f"{t.symbol_base}{t.symbol_quote}"
        else:
            return self
        if (t.spot_symbol, t.perp_symbol) != (spot, perp):
            raise ValueError(f"Expected {spot} and {perp} for {t.symbol_base}/{t.symbol_quote}")
        return self

    @model_validator(mode="after")
    def validate_exposure_invariants(self) -> "AppConfig":
        if self.risk.hard_max_unhedged_usdt <= self.hedging.hedge_threshold_usdt:
            raise ValueError(
                f"risk.hard_max_unhedged_usdt ({self.risk.hard_max_unhedged_usdt}) must be strictly "
                f"greater than hedging.hedge_threshold_usdt ({self.hedging.hedge_threshold_usdt})."
            )
        if self.quoting.single_slice_usdt > self.risk.hard_max_unhedged_usdt:
            raise ValueError(
                f"quoting.single_slice_usdt ({self.quoting.single_slice_usdt}) cannot exceed "
                f"risk.hard_max_unhedged_usdt ({self.risk.hard_max_unhedged_usdt}) to prevent "
                "instantaneous exposure breach on full slice fill."
            )
        return self
