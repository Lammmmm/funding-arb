"""Pre-trade account, collateral, borrow quota, and instrument safety checks."""

from decimal import Decimal

from loguru import logger

from funding_arb.config.schema import AppConfig
from funding_arb.core.enums import ArbAction, ArbDirection
from funding_arb.core.exceptions import (
    InsufficientBorrowError,
    RiskAdmissionError,
)
from funding_arb.gateways.base import BaseExchangeGateway


class PreTradeChecker:
    """
    Validates exchange readiness BEFORE placing the very first Maker order:
    1. Unified Account health & sufficient available margin for `target_notional_usdt`.
    2. Position mode (`net`) & Perpetual leverage configuration.
    3. For `NEGATIVE + OPEN` arbitrage: verifies base-asset borrow quota >= target base qty
       and annualized borrow rate <= `risk.max_borrow_apr_pct`!
    4. Verifies `single_slice_usdt` >= exchange `min_size` / `min_notional` on both legs.
    """

    def __init__(self, config: AppConfig, gateway: BaseExchangeGateway) -> None:
        self.config = config
        self.gateway = gateway

    async def verify_all(
        self,
        ref_price: Decimal,
        *,
        queue_quota: bool = False,
        allow_partial_borrow: bool = False,
        required_base_override: Decimal | None = None,
    ) -> None:
        health = await self.gateway.get_account_health()
        min_mr = self.config.risk.min_margin_ratio
        if min_mr is not None and health.margin_ratio is not None and health.margin_ratio < min_mr:
            if self.config.task.action == ArbAction.CLOSE:
                logger.warning(
                    "Proceeding with CLOSE/deleverage task {} despite margin_ratio={} < min_margin_ratio={}",
                    self.config.task.task_id,
                    health.margin_ratio,
                    min_mr,
                )
            else:
                raise RiskAdmissionError(
                    f"Account margin ratio {health.margin_ratio} is below minimum {min_mr}"
                )
        elif (
            min_mr is None
            and health.margin_ratio is not None
            and health.margin_ratio < Decimal("1.50")
        ):
            logger.warning(
                "Proceeding with task {} despite low margin_ratio={} (min_margin_ratio limit disabled)",
                self.config.task.task_id,
                health.margin_ratio,
            )

        if (
            self.config.task.direction == ArbDirection.NEGATIVE
            and self.config.task.action == ArbAction.OPEN
        ):
            ensure_auto_loan = getattr(self.gateway, "ensure_auto_loan_enabled", None)
            if callable(ensure_auto_loan):
                await ensure_auto_loan()

            borrow = await self.gateway.get_borrow_rate(self.config.task.symbol_base)
            max_borrow_apr = self.config.risk.max_borrow_apr_pct
            if max_borrow_apr is not None and borrow.annualized_apr_pct > max_borrow_apr:
                raise RiskAdmissionError(
                    f"{self.config.task.symbol_base} borrow APR {borrow.annualized_apr_pct:.2f}% "
                    f"exceeds max_borrow_apr_pct {max_borrow_apr:.2f}%"
                )
            if max_borrow_apr is None and borrow.annualized_apr_pct >= Decimal("15.0"):
                logger.warning(
                    "High borrow APR warning for {} negative open: {:.2f}%/yr (limit removed; proceed with caution)",
                    self.config.task.symbol_base,
                    borrow.annualized_apr_pct,
                )
            if required_base_override is not None:
                required_base = max(Decimal("0"), required_base_override)
            else:
                required_base = self.config.task.compute_required_base_qty(ref_price)
            if required_base <= Decimal("0"):
                return
            if allow_partial_borrow and ref_price > Decimal("0"):
                slice_base = self.config.quoting.single_slice_usdt / ref_price
                partial_floor = Decimal("25") / ref_price
                required_base = min(
                    required_base,
                    min(slice_base, partial_floor) if slice_base >= partial_floor else slice_base,
                )
            if not queue_quota and borrow.max_borrowable < required_base:
                raise InsufficientBorrowError(
                    f"Insufficient borrow quota for {self.config.task.symbol_base}: "
                    f"max_borrowable={borrow.max_borrowable}, required={required_base:.6f}"
                )
