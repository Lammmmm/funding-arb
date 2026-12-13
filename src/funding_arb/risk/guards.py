"""Real-time runtime risk circuit breakers (unhedged exposure cap, margin ratio, API errors)."""

from dataclasses import dataclass
from decimal import Decimal

from funding_arb.config.schema import RiskConfig
from funding_arb.core.types import AccountHealth


@dataclass(frozen=True, slots=True)
class RiskCheckVerdict:
    passed: bool
    should_halt: bool = False
    should_pause: bool = False
    reason: str = "ok"


class RuntimeRiskGuard:
    """Evaluates hard exposure limits, unified margin health, and consecutive API error counts."""

    def __init__(self, config: RiskConfig) -> None:
        self.config = config
        self._consecutive_api_errors = 0

    def record_api_success(self) -> None:
        self._consecutive_api_errors = 0

    def record_api_error(self) -> RiskCheckVerdict:
        self._consecutive_api_errors += 1
        if self._consecutive_api_errors >= self.config.max_consecutive_api_errors:
            return RiskCheckVerdict(
                passed=False,
                should_pause=True,
                reason=f"consecutive_api_errors={self._consecutive_api_errors}",
            )
        return RiskCheckVerdict(passed=True)

    def check_exposure(
        self,
        abs_unhedged_notional_usdt: Decimal,
        *,
        confirmed_abs_notional_usdt: Decimal | None = None,
    ) -> RiskCheckVerdict:
        if (
            confirmed_abs_notional_usdt is not None
            and confirmed_abs_notional_usdt >= self.config.hard_max_unhedged_usdt
        ):
            return RiskCheckVerdict(
                passed=False,
                should_halt=True,
                reason=(
                    f"confirmed_unhedged_notional {confirmed_abs_notional_usdt:.2f} USDT >= "
                    f"hard_max {self.config.hard_max_unhedged_usdt:.2f} USDT"
                ),
            )
        if abs_unhedged_notional_usdt >= self.config.hard_max_unhedged_usdt:
            return RiskCheckVerdict(
                passed=False,
                should_halt=True,
                reason=(
                    f"unhedged_notional {abs_unhedged_notional_usdt:.2f} USDT >= "
                    f"hard_max {self.config.hard_max_unhedged_usdt:.2f} USDT"
                ),
            )
        return RiskCheckVerdict(passed=True)

    def check_account_health(self, health: AccountHealth) -> RiskCheckVerdict:
        min_mr = self.config.min_margin_ratio
        if min_mr is not None and health.margin_ratio is not None and health.margin_ratio < min_mr:
            return RiskCheckVerdict(
                passed=False,
                should_halt=True,
                reason=(
                    f"margin_ratio {health.margin_ratio:.2f} < "
                    f"min_margin_ratio {min_mr:.2f}"
                ),
            )
        return RiskCheckVerdict(passed=True)
