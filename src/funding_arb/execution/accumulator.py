"""
Exposure Accumulator & Hedge Trigger Evaluator.

Core mechanism implementing the low-exposure execution rule:
"Place passive orders on the Maker leg, accumulate partial/small fills, and fire an immediate
Market / Aggressive-IOC hedge on the Taker leg as soon as unhedged exposure hits threshold,
timeout, or adverse price drift."
"""

from decimal import Decimal

from funding_arb.config.schema import HedgingConfig
from funding_arb.core.enums import HedgeTriggerReason, LegRole, OrderSide
from funding_arb.core.precision import base_qty_to_exchange_size, compute_net_fill_delta
from funding_arb.core.types import FillEvent, HedgeDecision, InstrumentMeta

BPS_DIVISOR = Decimal("10000")


class ExposureAccumulator:
    """
    Tracks exact base-currency inventory delta across Maker & Taker fills with:
    1. Idempotent `fill_id` deduplication (handles duplicate WS + REST reconciliation safely).
    2. Base-currency fee compensation (prevents cumulative fee-deduction drift on Spot buys).
    3. Per-order `in_flight` hedge locks (prevents double-hedging while a Taker order is in flight).
    4. Automatic lot/contract (`ctVal`) truncation with residual dust carryover pool.
    """

    def __init__(
        self,
        base_ccy: str,
        taker_side: OrderSide,
        hedging_config: HedgingConfig,
    ) -> None:
        self.base_ccy = base_ccy.upper()
        self.taker_side = taker_side
        self.config = hedging_config

        self._seen_fill_ids: set[str] = set()
        self._maker_signed_base: Decimal = Decimal("0")
        self._taker_signed_base: Decimal = Decimal("0")
        self._gross_maker_filled_base: Decimal = Decimal("0")

        # client_order_id -> remaining unconfirmed base qty on in-flight Taker orders
        self._in_flight_taker: dict[str, Decimal] = {}

        # Tracking onset timestamp & reference entry price of current unhedged batch
        self._unhedged_since_ts_ms: int | None = None
        self._unhedged_ref_price: Decimal | None = None

    @property
    def gross_maker_filled_base(self) -> Decimal:
        """Total cumulative gross base quantity filled on the Maker leg (for progress tracking)."""
        return self._gross_maker_filled_base

    @property
    def raw_net_delta_base(self) -> Decimal:
        """Signed net inventory delta (`+` net long, `-` net short) from confirmed fills."""
        return self._maker_signed_base + self._taker_signed_base

    @property
    def in_flight_hedge_qty_base(self) -> Decimal:
        """Total unsigned base quantity currently being hedged by in-flight Taker orders."""
        return sum(self._in_flight_taker.values(), Decimal("0"))

    @property
    def effective_unhedged_signed_base(self) -> Decimal:
        """Signed unhedged delta after accounting for in-flight Taker hedge orders."""
        in_flight_signed = (
            self.in_flight_hedge_qty_base
            if self.taker_side == OrderSide.BUY
            else -self.in_flight_hedge_qty_base
        )
        return self.raw_net_delta_base + in_flight_signed

    def record_fill(self, fill: FillEvent) -> bool:
        """
        Ingest a `FillEvent` idempotently.
        Returns True if this is a new fill, False if `fill_id` was already processed.
        """
        if fill.fill_id in self._seen_fill_ids:
            return False
        self._seen_fill_ids.add(fill.fill_id)

        net_delta = compute_net_fill_delta(
            fill,
            self.base_ccy,
            compensate_base_fee=self.config.compensate_base_fee,
        )

        if fill.leg_role == LegRole.MAKER:
            was_flat = abs(self.effective_unhedged_signed_base) == Decimal("0")
            self._maker_signed_base += net_delta
            self._gross_maker_filled_base += fill.fill_qty_base
            if was_flat and abs(self.effective_unhedged_signed_base) > Decimal("0"):
                self._unhedged_since_ts_ms = fill.ts_ms
                self._unhedged_ref_price = fill.fill_price
        else:
            self._taker_signed_base += net_delta
            # Reduce in-flight lock proportionally if tracked
            if fill.client_order_id in self._in_flight_taker:
                rem = self._in_flight_taker[fill.client_order_id] - fill.fill_qty_base
                if rem <= Decimal("0"):
                    self._in_flight_taker.pop(fill.client_order_id, None)
                else:
                    self._in_flight_taker[fill.client_order_id] = rem

            if abs(self.effective_unhedged_signed_base) == Decimal("0"):
                self._unhedged_since_ts_ms = None
                self._unhedged_ref_price = None

        return True

    def lock_in_flight_hedge(self, client_order_id: str, qty_base: Decimal) -> None:
        """Reserve `qty_base` before sending a Taker hedge order to prevent duplicate triggers."""
        if qty_base > Decimal("0"):
            self._in_flight_taker[client_order_id] = qty_base

    def release_in_flight_hedge(self, client_order_id: str) -> None:
        """Release any remaining lock once a Taker order reaches terminal state (FILLED/CANCELED)."""
        self._in_flight_taker.pop(client_order_id, None)

    def evaluate_hedge(
        self,
        *,
        taker_meta: InstrumentMeta,
        mark_or_mid_price: Decimal,
        now_ts_ms: int,
        is_tail_sweep: bool = False,
    ) -> HedgeDecision:
        """
        Check if accumulated unhedged delta should trigger an immediate Taker hedge order.

        Guarantees:
        - Only hedges exposure matching the expected direction (`taker_side` opposes unhedged bias).
        - Aligns `hedge_qty_base` to `taker_meta` (`lot_size` & `contract_val`), carrying over any
          sub-contract / sub-lot fractional dust seamlessly to the next batch.
        """
        signed_unhedged = self.effective_unhedged_signed_base
        # Expected: if taker_side is SELL, Maker accumulated LONG (+); if BUY, Maker accumulated SHORT (-)
        expected_maker_positive = self.taker_side == OrderSide.SELL
        if expected_maker_positive and signed_unhedged <= Decimal("0"):
            return HedgeDecision(should_hedge=False)
        if not expected_maker_positive and signed_unhedged >= Decimal("0"):
            return HedgeDecision(should_hedge=False)

        abs_unhedged = abs(signed_unhedged)
        unhedged_notional = abs_unhedged * mark_or_mid_price

        # Check exchange precision / minimum contract size first
        _, orderable_base = base_qty_to_exchange_size(
            abs_unhedged,
            taker_meta,
            strict_min_check=False,
            ref_price=mark_or_mid_price,
        )
        residual_dust = abs_unhedged - orderable_base

        if orderable_base <= Decimal("0"):
            # Exposure exists (e.g. 0.004 BTC < 1 OKX swap contract of 0.01 BTC), keep accumulating
            if self._unhedged_since_ts_ms is None:
                self._unhedged_since_ts_ms = now_ts_ms
                self._unhedged_ref_price = mark_or_mid_price
            return HedgeDecision(
                should_hedge=False,
                reason=HedgeTriggerReason.NONE,
                hedge_qty_base=Decimal("0"),
                unhedged_notional_usdt=unhedged_notional,
                residual_dust_base=abs_unhedged,
            )

        # 1. Primary Trigger: Notional threshold reached
        if unhedged_notional >= self.config.hedge_threshold_usdt:
            return HedgeDecision(
                should_hedge=True,
                reason=HedgeTriggerReason.NOTIONAL_THRESHOLD,
                hedge_qty_base=orderable_base,
                unhedged_notional_usdt=unhedged_notional,
                residual_dust_base=residual_dust,
            )

        # 2. Tail Sweep Trigger: Final cleanup of orderable remainder at task completion
        if is_tail_sweep:
            return HedgeDecision(
                should_hedge=True,
                reason=HedgeTriggerReason.TAIL_SWEEP,
                hedge_qty_base=orderable_base,
                unhedged_notional_usdt=unhedged_notional,
                residual_dust_base=residual_dust,
            )

        # 3. Adverse Price Drift Trigger: Market moving against our unhedged exposure
        if self._unhedged_ref_price is not None and self._unhedged_ref_price > Decimal("0"):
            if expected_maker_positive:
                # Holding unhedged LONG -> price drop is adverse
                adverse_bps = (
                    (self._unhedged_ref_price - mark_or_mid_price)
                    / self._unhedged_ref_price
                    * BPS_DIVISOR
                )
            else:
                # Holding unhedged SHORT -> price spike is adverse
                adverse_bps = (
                    (mark_or_mid_price - self._unhedged_ref_price)
                    / self._unhedged_ref_price
                    * BPS_DIVISOR
                )
            if adverse_bps >= self.config.adverse_move_bps:
                return HedgeDecision(
                    should_hedge=True,
                    reason=HedgeTriggerReason.ADVERSE_PRICE_MOVE,
                    hedge_qty_base=orderable_base,
                    unhedged_notional_usdt=unhedged_notional,
                    residual_dust_base=residual_dust,
                )

        # 4. Timeout Trigger: Unhedged exposure sitting open longer than `max_unhedged_sec`
        if self._unhedged_since_ts_ms is not None:
            elapsed_sec = (now_ts_ms - self._unhedged_since_ts_ms) / 1000.0
            if elapsed_sec >= self.config.max_unhedged_sec:
                return HedgeDecision(
                    should_hedge=True,
                    reason=HedgeTriggerReason.MAX_DURATION_TIMEOUT,
                    hedge_qty_base=orderable_base,
                    unhedged_notional_usdt=unhedged_notional,
                    residual_dust_base=residual_dust,
                )

        return HedgeDecision(
            should_hedge=False,
            reason=HedgeTriggerReason.NONE,
            hedge_qty_base=Decimal("0"),
            unhedged_notional_usdt=unhedged_notional,
            residual_dust_base=residual_dust,
        )
