"""
Exposure Accumulator & Hedge Trigger Evaluator.

Core mechanism implementing the low-exposure execution rule:
"Place passive orders on the Maker leg, accumulate partial/small fills, and fire an immediate
Market / Aggressive-IOC hedge on the Taker leg as soon as unhedged exposure hits threshold,
timeout, or adverse price drift."
"""

from dataclasses import dataclass, field
from decimal import Decimal

from funding_arb.config.schema import HedgingConfig
from funding_arb.core.enums import (
    ArbDirection,
    HedgeTriggerReason,
    InstrumentType,
    LegRole,
    LegType,
    OrderPurpose,
    OrderSide,
    VenueId,
)
from funding_arb.core.precision import base_qty_to_exchange_size, compute_net_fill_delta
from funding_arb.core.types import FillEvent, HedgeDecision, InstrumentMeta, OrderState, now_ms

BPS_DIVISOR = Decimal("10000")

OrderKey = tuple[str, InstrumentType, str]
FillDedupKey = tuple[VenueId, InstrumentType, str, str]


@dataclass(slots=True)
class InFlightHedgeLock:
    """Tracks a single in-flight Taker order reserving base quantity."""

    client_order_id: str
    original_qty_base: Decimal
    remaining_qty_base: Decimal
    locked_ts_ms: int
    unknown_outcome: bool = False


@dataclass(frozen=True, slots=True)
class ExposureSnapshot:
    """Separated view of confirmed exposure, in-flight hedge, and projected exposure."""

    confirmed_net_exposure_base: Decimal
    in_flight_hedge_qty_base: Decimal
    in_flight_hedge_signed_base: Decimal
    projected_unhedged_signed_base: Decimal
    gross_maker_filled_base: Decimal
    maker_filled_notional_usdt: Decimal
    has_unknown_in_flight: bool
    net_maker_filled_base: Decimal = Decimal("0")


@dataclass(slots=True)
class _OrderAccounting:
    """Per-order reconciliation state merging real fills and provisional order watermarks."""

    leg_type: LegType
    leg_role: LegRole
    purpose: OrderPurpose
    side: OrderSide
    real_qty_base: Decimal = Decimal("0")
    real_net_delta_base: Decimal = Decimal("0")
    real_notional_usdt: Decimal = Decimal("0")
    real_fees_by_ccy: dict[str, Decimal] = field(default_factory=dict)
    watermark_qty_base: Decimal = Decimal("0")
    watermark_notional_usdt: Decimal = Decimal("0")
    watermark_fee_paid: Decimal = Decimal("0")
    watermark_fee_ccy: str = ""
    watermark_ts_ms: int = 0
    # Cached last-applied effective contributions
    applied_qty_base: Decimal = Decimal("0")
    applied_net_delta_base: Decimal = Decimal("0")
    applied_notional_usdt: Decimal = Decimal("0")
    applied_fees_by_ccy: dict[str, Decimal] = field(default_factory=dict)


class ExposureAccumulator:
    """
    Tracks exact base-currency inventory delta across Maker, Taker & Unwind activity with:
    1. Globally scoped `(venue, inst_type, symbol, fill_id)` fill deduplication.
    2. Unified order-level merging of real fills and provisional REST order snapshots.
    3. Base-currency fee compensation (prevents cumulative fee-deduction drift on Spot buys).
    4. Per-order `in_flight` hedge locks separating confirmed vs projected exposure.
    5. Automatic lot/contract (`ctVal`) truncation with residual dust carryover pool.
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

        self._seen_fill_keys: set[FillDedupKey] = set()
        self._orders: dict[OrderKey, _OrderAccounting] = {}

        self._maker_signed_base: Decimal = Decimal("0")
        self._taker_signed_base: Decimal = Decimal("0")
        self._unwind_signed_base: Decimal = Decimal("0")
        # The part of both legs that has no order of this task, see `count_outside_hedge`.
        self._outside_spot_base: Decimal = Decimal("0")
        self._outside_perp_base: Decimal = Decimal("0")
        self._gross_maker_filled_base: Decimal = Decimal("0")
        self._maker_filled_notional_usdt: Decimal = Decimal("0")
        self._gross_taker_filled_base: Decimal = Decimal("0")
        self._taker_filled_notional_usdt: Decimal = Decimal("0")
        self._taker_filled_by_client: dict[str, Decimal] = {}
        self._total_fees_by_ccy: dict[str, Decimal] = {}

        # client_order_id -> InFlightHedgeLock
        self._in_flight_taker: dict[str, InFlightHedgeLock] = {}

        # Tracking onset timestamp & reference entry price/leg of current unhedged batch
        self._unhedged_since_ts_ms: int | None = None
        self._unhedged_ref_price: Decimal | None = None
        self._unhedged_ref_leg: LegRole | None = None

    @property
    def gross_maker_filled_base(self) -> Decimal:
        """Total cumulative gross base quantity filled on the Maker leg (for progress tracking)."""
        return self._gross_maker_filled_base

    @property
    def net_maker_filled_base(self) -> Decimal:
        """Net Maker base quantity settled after base-currency fee deduction on BUY legs."""
        if self.taker_side == OrderSide.SELL and self.config.compensate_base_fee:
            return max(Decimal("0"), self._maker_signed_base)
        return self._gross_maker_filled_base

    @property
    def maker_base_fee_paid(self) -> Decimal:
        """Cumulative base-currency fee deducted from Maker BUY fills when compensation is active."""
        return max(Decimal("0"), self._gross_maker_filled_base - self.net_maker_filled_base)

    @property
    def maker_filled_notional_usdt(self) -> Decimal:
        """Total cumulative Maker filled notional in quote currency (USDT)."""
        return self._maker_filled_notional_usdt

    @property
    def gross_taker_filled_base(self) -> Decimal:
        """Total cumulative gross base quantity filled on the Taker hedge leg."""
        return self._gross_taker_filled_base

    @property
    def taker_filled_notional_usdt(self) -> Decimal:
        """Total cumulative Taker filled notional in quote currency (USDT)."""
        return self._taker_filled_notional_usdt

    @property
    def total_fees_by_ccy(self) -> dict[str, Decimal]:
        """Effective cumulative fees grouped by fee currency."""
        return dict(self._total_fees_by_ccy)

    @property
    def confirmed_net_exposure_base(self) -> Decimal:
        """Signed net inventory delta (`+` net long, `-` net short) from confirmed activity."""
        return self._maker_signed_base + self._taker_signed_base + self._unwind_signed_base

    @property
    def raw_net_delta_base(self) -> Decimal:
        """Alias of `confirmed_net_exposure_base` for backwards compatibility."""
        return self.confirmed_net_exposure_base

    @property
    def in_flight_hedge_qty_base(self) -> Decimal:
        """Total unsigned base quantity currently being hedged by in-flight Taker orders."""
        return sum((lock.remaining_qty_base for lock in self._in_flight_taker.values()), Decimal("0"))

    @property
    def in_flight_hedge_signed_base(self) -> Decimal:
        """Signed base quantity represented by in-flight Taker orders."""
        qty = self.in_flight_hedge_qty_base
        return qty if self.taker_side == OrderSide.BUY else -qty

    @property
    def projected_unhedged_signed_base(self) -> Decimal:
        """Signed unhedged delta assuming in-flight Taker orders fill."""
        return self.confirmed_net_exposure_base + self.in_flight_hedge_signed_base

    @property
    def effective_unhedged_signed_base(self) -> Decimal:
        """Alias of `projected_unhedged_signed_base` used to avoid duplicate hedge orders."""
        return self.projected_unhedged_signed_base

    def net_leg_positions(self) -> tuple[Decimal, Decimal]:
        """Signed spot and perpetual inventory from this task, including unwinds."""
        # Base-denominated fees debit the wallet even when hedge fee compensation is off.
        spot = self._outside_spot_base - self._total_fees_by_ccy.get(self.base_ccy, Decimal("0"))
        perp = self._outside_perp_base
        for order in self._orders.values():
            qty = order.applied_qty_base
            signed = qty if order.side == OrderSide.BUY else -qty
            if order.leg_type == LegType.SPOT:
                spot += signed
            else:
                perp += signed
        return spot, perp

    def paired_close_qty_base(
        self, direction: ArbDirection, *, closed_spot: Decimal = Decimal("0"),
        closed_perp: Decimal = Decimal("0"),
    ) -> Decimal:
        spot, perp = self.net_leg_positions()
        spot += closed_spot
        perp += closed_perp
        if direction == ArbDirection.NEGATIVE:
            spot, perp = -spot, -perp
        return max(Decimal("0"), min(spot, -perp))

    def snapshot(self) -> ExposureSnapshot:
        """Return a consistent view of confirmed, in-flight, and projected exposure."""
        return ExposureSnapshot(
            confirmed_net_exposure_base=self.confirmed_net_exposure_base,
            in_flight_hedge_qty_base=self.in_flight_hedge_qty_base,
            in_flight_hedge_signed_base=self.in_flight_hedge_signed_base,
            projected_unhedged_signed_base=self.projected_unhedged_signed_base,
            gross_maker_filled_base=self._gross_maker_filled_base,
            maker_filled_notional_usdt=self._maker_filled_notional_usdt,
            has_unknown_in_flight=self.has_unknown_in_flight(),
            net_maker_filled_base=self.net_maker_filled_base,
        )

    def has_unknown_in_flight(self) -> bool:
        return any(lock.unknown_outcome for lock in self._in_flight_taker.values())

    def in_flight_order_ids(self) -> tuple[str, ...]:
        return tuple(self._in_flight_taker.keys())

    def stale_in_flight_order_ids(self, now_ts_ms: int, stale_after_ms: int) -> tuple[str, ...]:
        """Return in-flight Taker `client_order_id`s older than `stale_after_ms` or outcome-unknown."""
        return tuple(
            cid
            for cid, lock in self._in_flight_taker.items()
            if lock.unknown_outcome or (now_ts_ms - lock.locked_ts_ms) >= stale_after_ms
        )

    @staticmethod
    def _make_order_key(
        client_order_id: str,
        exchange_order_id: str,
        inst_type: InstrumentType,
        symbol: str,
    ) -> OrderKey:
        oid = client_order_id or f"ex:{exchange_order_id}"
        return (oid, inst_type, symbol)

    def get_order_real_filled_qty(
        self,
        client_order_id: str,
        inst_type: InstrumentType,
        symbol: str,
        exchange_order_id: str = "",
    ) -> Decimal:
        key = self._make_order_key(client_order_id, exchange_order_id, inst_type, symbol)
        entry = self._orders.get(key)
        return entry.real_qty_base if entry is not None else Decimal("0")

    def _compute_effective_for_order(
        self, entry: _OrderAccounting
    ) -> tuple[Decimal, Decimal, Decimal, dict[str, Decimal]]:
        if entry.watermark_qty_base > entry.real_qty_base:
            eff_qty = entry.watermark_qty_base
            eff_notional = max(entry.real_notional_usdt, entry.watermark_notional_usdt)

            eff_fees = dict(entry.real_fees_by_ccy)
            wm_ccy = entry.watermark_fee_ccy.upper()
            if wm_ccy and (
                entry.watermark_fee_paid != Decimal("0") or entry.real_qty_base == Decimal("0")
            ):
                eff_fees[wm_ccy] = entry.watermark_fee_paid

            gross_signed = eff_qty if entry.side == OrderSide.BUY else -eff_qty
            if self.config.compensate_base_fee:
                base_fee = eff_fees.get(self.base_ccy, Decimal("0"))
                eff_net = gross_signed - base_fee
            else:
                eff_net = gross_signed
            return eff_qty, eff_net, eff_notional, eff_fees

        return (
            entry.real_qty_base,
            entry.real_net_delta_base,
            entry.real_notional_usdt,
            dict(entry.real_fees_by_ccy),
        )

    def _apply_order_diff(
        self,
        client_order_id: str,
        entry: _OrderAccounting,
        *,
        order_key: OrderKey,
        event_ts_ms: int,
        event_price: Decimal,
        ref_price: Decimal | None = None,
        ref_leg: LegRole | None = None,
    ) -> Decimal:
        was_confirmed_flat = abs(self.confirmed_net_exposure_base) == Decimal("0")
        eff_qty, eff_net, eff_notional, eff_fees = self._compute_effective_for_order(entry)

        delta_qty = eff_qty - entry.applied_qty_base
        delta_net = eff_net - entry.applied_net_delta_base
        delta_notional = eff_notional - entry.applied_notional_usdt
        if entry.purpose == OrderPurpose.TAKER:
            # Use the same effective-order deltas as inventory accounting, so
            # REST watermarks and duplicate/late native fills never double count.
            self._gross_taker_filled_base += delta_qty
            self._taker_filled_notional_usdt += delta_notional
            self._taker_filled_by_client[order_key[0]] = (
                self._taker_filled_by_client.get(order_key[0], Decimal("0")) + delta_qty
            )

        for ccy in set(entry.applied_fees_by_ccy) | set(eff_fees):
            diff_fee = eff_fees.get(ccy, Decimal("0")) - entry.applied_fees_by_ccy.get(
                ccy, Decimal("0")
            )
            if diff_fee != Decimal("0"):
                new_val = self._total_fees_by_ccy.get(ccy, Decimal("0")) + diff_fee
                if new_val == Decimal("0"):
                    self._total_fees_by_ccy.pop(ccy, None)
                else:
                    self._total_fees_by_ccy[ccy] = new_val

        entry.applied_qty_base = eff_qty
        entry.applied_net_delta_base = eff_net
        entry.applied_notional_usdt = eff_notional
        entry.applied_fees_by_ccy = eff_fees

        if entry.purpose == OrderPurpose.UNWIND:
            self._unwind_signed_base += delta_net
        elif entry.leg_role == LegRole.MAKER:
            self._maker_signed_base += delta_net
            self._gross_maker_filled_base += delta_qty
            self._maker_filled_notional_usdt += delta_notional
        else:
            self._taker_signed_base += delta_net
            if client_order_id in self._in_flight_taker:
                lock = self._in_flight_taker[client_order_id]
                rem = lock.original_qty_base - eff_qty
                if rem <= Decimal("0"):
                    self._in_flight_taker.pop(client_order_id, None)
                else:
                    lock.remaining_qty_base = rem

        if entry.purpose != OrderPurpose.UNWIND and entry.leg_role == LegRole.MAKER:
            if was_confirmed_flat and abs(self.confirmed_net_exposure_base) > Decimal("0"):
                self._unhedged_since_ts_ms = event_ts_ms
                if ref_price is not None and ref_price > Decimal("0"):
                    self._unhedged_ref_price = ref_price
                    self._unhedged_ref_leg = ref_leg or LegRole.TAKER
                elif event_price > Decimal("0"):
                    self._unhedged_ref_price = event_price
                    self._unhedged_ref_leg = LegRole.MAKER

        if (
            abs(self.confirmed_net_exposure_base) == Decimal("0")
            and self.in_flight_hedge_qty_base == Decimal("0")
        ):
            self._unhedged_since_ts_ms = None
            self._unhedged_ref_price = None
            self._unhedged_ref_leg = None

        return delta_net

    def record_fill(
        self,
        fill: FillEvent,
        *,
        ref_price: Decimal | None = None,
        ref_leg: LegRole | None = None,
    ) -> bool:
        """
        Ingest a `FillEvent` idempotently.
        Returns True if this is a new fill, False if `(venue, inst_type, symbol, fill_id)` was seen.
        """
        is_new, _ = self.record_fill_with_delta(fill, ref_price=ref_price, ref_leg=ref_leg)
        return is_new

    def record_unwind_fill(self, fill: FillEvent) -> bool:
        """Ingest an emergency unwind `FillEvent` into confirmed net exposure only."""
        is_new, _ = self.record_fill_with_delta(fill, purpose=OrderPurpose.UNWIND)
        return is_new

    def record_fill_with_delta(
        self,
        fill: FillEvent,
        *,
        purpose: OrderPurpose | None = None,
        ref_price: Decimal | None = None,
        ref_leg: LegRole | None = None,
    ) -> tuple[bool, Decimal]:
        """Ingest a `FillEvent` idempotently and return `(is_new, effective_net_delta_change)`."""
        dedup_key = fill.dedup_key
        if dedup_key in self._seen_fill_keys:
            return False, Decimal("0")
        self._seen_fill_keys.add(dedup_key)

        eff_purpose = purpose or (
            OrderPurpose.MAKER if fill.leg_role == LegRole.MAKER else OrderPurpose.TAKER
        )
        order_key = self._make_order_key(
            fill.client_order_id, fill.exchange_order_id, fill.inst_type, fill.symbol
        )
        entry = self._orders.get(order_key)
        if entry is None:
            entry = _OrderAccounting(
                leg_type=fill.leg_type,
                leg_role=fill.leg_role,
                purpose=eff_purpose,
                side=fill.side,
            )
            self._orders[order_key] = entry

        net_delta = compute_net_fill_delta(
            fill,
            self.base_ccy,
            compensate_base_fee=self.config.compensate_base_fee,
        )
        entry.real_qty_base += fill.fill_qty_base
        entry.real_net_delta_base += net_delta
        entry.real_notional_usdt += fill.fill_qty_base * fill.fill_price
        fee_ccy = fill.fee_ccy.upper()
        if fee_ccy:
            entry.real_fees_by_ccy[fee_ccy] = (
                entry.real_fees_by_ccy.get(fee_ccy, Decimal("0")) + fill.fee
            )

        delta_net = self._apply_order_diff(
            fill.client_order_id,
            entry,
            order_key=order_key,
            event_ts_ms=fill.ts_ms,
            event_price=fill.fill_price,
            ref_price=ref_price,
            ref_leg=ref_leg,
        )
        return True, delta_net

    def apply_order_snapshot(
        self,
        order: OrderState,
        *,
        leg_type: LegType,
        leg_role: LegRole,
        purpose: OrderPurpose | None = None,
        ref_price: Decimal | None = None,
        ref_leg: LegRole | None = None,
    ) -> Decimal:
        """
        Merge a provisional REST order cumulative fill snapshot (`accFillSz`, `avgPx`, `fee`).
        When true per-trade `FillEvent`s later arrive for the same order, provisional deltas shrink
        automatically so position, notional, and fees are never double-counted.
        Returns incremental effective base quantity added (`> 0` if snapshot exposed new fills).
        """
        if order.filled_qty_base <= Decimal("0"):
            return Decimal("0")

        eff_purpose = purpose or (
            OrderPurpose.MAKER if leg_role == LegRole.MAKER else OrderPurpose.TAKER
        )
        order_key = self._make_order_key(
            order.client_order_id, order.exchange_order_id, order.inst_type, order.symbol
        )
        entry = self._orders.get(order_key)
        if entry is None:
            entry = _OrderAccounting(
                leg_type=leg_type,
                leg_role=leg_role,
                purpose=eff_purpose,
                side=order.side,
            )
            self._orders[order_key] = entry

        prev_effective_qty = entry.applied_qty_base
        if order.filled_qty_base > entry.watermark_qty_base:
            entry.watermark_qty_base = order.filled_qty_base
            ref_px = order.avg_fill_price if order.avg_fill_price > Decimal("0") else (
                order.price or Decimal("0")
            )
            entry.watermark_notional_usdt = order.filled_qty_base * ref_px
            entry.watermark_fee_paid = order.fee_paid
            entry.watermark_fee_ccy = order.fee_ccy.upper()
            entry.watermark_ts_ms = order.updated_ts_ms

        ref_px = order.avg_fill_price if order.avg_fill_price > Decimal("0") else (
            order.price or Decimal("0")
        )
        self._apply_order_diff(
            order.client_order_id,
            entry,
            order_key=order_key,
            event_ts_ms=order.updated_ts_ms,
            event_price=ref_px,
            ref_price=ref_price,
            ref_leg=ref_leg,
        )
        qty_added = entry.applied_qty_base - prev_effective_qty
        return qty_added if qty_added > Decimal("0") else Decimal("0")

    def count_outside_hedge(self, spot_base: Decimal, perp_base: Decimal) -> None:
        """Count what somebody else has bought to hedge this task, so that nobody does it twice.

        For borrow tasks, whose maker leg is the coins they sell. It is part of the position,
        but not of the progress towards the target.
        """
        self._maker_signed_base += spot_base
        self._taker_signed_base += perp_base
        self._outside_spot_base += spot_base
        self._outside_perp_base += perp_base

    def lock_in_flight_hedge(
        self,
        client_order_id: str,
        qty_base: Decimal,
        *,
        ts_ms: int | None = None,
        unknown_outcome: bool = False,
    ) -> None:
        """Reserve `qty_base` before sending a Taker hedge order to prevent duplicate triggers."""
        if qty_base <= Decimal("0"):
            return
        locked_ts = ts_ms if ts_ms is not None else now_ms()
        already_filled = self._taker_filled_by_client.get(client_order_id, Decimal("0"))
        rem = qty_base - already_filled
        if rem <= Decimal("0"):
            self._in_flight_taker.pop(client_order_id, None)
            return
        self._in_flight_taker[client_order_id] = InFlightHedgeLock(
            client_order_id=client_order_id,
            original_qty_base=qty_base,
            remaining_qty_base=rem,
            locked_ts_ms=locked_ts,
            unknown_outcome=unknown_outcome,
        )

    def update_in_flight_hedge(
        self,
        client_order_id: str,
        remaining_qty_base: Decimal,
        *,
        unknown_outcome: bool | None = None,
    ) -> None:
        """Update remaining reserved base quantity or unknown-outcome flag for an in-flight Taker."""
        lock = self._in_flight_taker.get(client_order_id)
        if lock is None:
            return
        if remaining_qty_base <= Decimal("0"):
            self._in_flight_taker.pop(client_order_id, None)
            return
        lock.remaining_qty_base = remaining_qty_base
        if unknown_outcome is not None:
            lock.unknown_outcome = unknown_outcome

    def release_in_flight_hedge(self, client_order_id: str) -> None:
        """Release any remaining lock once a Taker order reaches terminal state (FILLED/CANCELED)."""
        self._in_flight_taker.pop(client_order_id, None)
        if (
            abs(self.confirmed_net_exposure_base) == Decimal("0")
            and self.in_flight_hedge_qty_base == Decimal("0")
        ):
            self._unhedged_since_ts_ms = None
            self._unhedged_ref_price = None
            self._unhedged_ref_leg = None

    def evaluate_hedge(
        self,
        *,
        taker_meta: InstrumentMeta,
        mark_or_mid_price: Decimal,
        now_ts_ms: int,
        is_tail_sweep: bool = False,
        price_leg: LegRole | None = None,
        fallback_same_leg_price: Decimal | None = None,
    ) -> HedgeDecision:
        """
        Check if accumulated projected unhedged delta should trigger a new Taker hedge order.

        Guarantees:
        - Uses `projected_unhedged_signed_base` solely to avoid double-hedging in-flight Takers.
        - Aligns `hedge_qty_base` to `taker_meta` (`lot_size` & `contract_val`), carrying over any
          sub-contract / sub-lot fractional dust seamlessly to the next batch.
        """
        signed_unhedged = self.projected_unhedged_signed_base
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
                self._unhedged_ref_leg = price_leg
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
        # Strictly compare reference price and current price on the SAME leg to prevent
        # cross-leg basis (e.g. negative perp discount) from firing false adverse triggers.
        if self._unhedged_ref_price is None and mark_or_mid_price > Decimal("0"):
            self._unhedged_ref_price = mark_or_mid_price
            self._unhedged_ref_leg = price_leg

        compare_price: Decimal | None
        if self._unhedged_ref_price is None or self._unhedged_ref_price <= Decimal("0"):
            compare_price = None
        elif (
            price_leg is None
            or self._unhedged_ref_leg is None
            or self._unhedged_ref_leg == price_leg
        ):
            compare_price = mark_or_mid_price
        elif fallback_same_leg_price is not None and fallback_same_leg_price > Decimal("0"):
            compare_price = fallback_same_leg_price
        else:
            compare_price = None

        if compare_price is not None and compare_price > Decimal("0"):
            assert self._unhedged_ref_price is not None
            if expected_maker_positive:
                # Holding unhedged LONG -> price drop is adverse
                adverse_bps = (
                    (self._unhedged_ref_price - compare_price)
                    / self._unhedged_ref_price
                    * BPS_DIVISOR
                )
            else:
                # Holding unhedged SHORT -> price spike is adverse
                adverse_bps = (
                    (compare_price - self._unhedged_ref_price)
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
