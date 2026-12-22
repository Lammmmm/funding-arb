"""Periodic REST Reconciler preventing WS packet drop / state drift."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal

from loguru import logger

from funding_arb.core.enums import InstrumentType, LegRole, LegType, OrderPurpose
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import OrderNotFoundError
from funding_arb.core.types import (
    FillEvent,
    LegSpec,
    OrderState,
    PersistedOrderRecord,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.storage.state_store import BaseStateStore


@dataclass(slots=True)
class TrackedOrderRef:
    client_order_id: str
    exchange_order_id: str
    symbol: str
    inst_type: InstrumentType
    leg_type: LegType
    leg_role: LegRole
    purpose: OrderPurpose = OrderPurpose.MAKER
    submission_unknown: bool = False
    not_found_count: int = 0
    consecutive_missing: int = 0


@dataclass(frozen=True, slots=True)
class ReconcileReport:
    """Result of a single REST reconciliation cycle."""

    skipped_in_flight: bool
    exchange_net_delta_base: Decimal
    accumulator_net_delta_base: Decimal
    discrepancy_base: Decimal
    repaired_fills: int = 0
    has_unresolved_drift: bool = False
    message: str = "ok"
    recovered_fills: tuple[FillEvent, ...] = ()
    recovered_orders: tuple[OrderState, ...] = ()
    unknown_orders_remaining: int = 0


class PositionReconciler:
    """
    Periodically queries REST positions, tracked orders, and per-trade fills to detect
    and repair any discrepancy between WebSocket-accumulated state and exchange truth.
    """

    def __init__(
        self,
        gateway: BaseExchangeGateway,
        accumulator: ExposureAccumulator,
        interval_sec: float = 10.0,
        *,
        spot_leg: LegSpec | None = None,
        perp_leg: LegSpec | None = None,
        notifier: BaseNotifier | None = None,
        state_store: BaseStateStore | None = None,
        task_id: str = "",
        event_bus: AsyncEventBus | None = None,
        in_flight_stale_sec: float = 5.0,
        on_order_recovered: Callable[[TrackedOrderRef, OrderState], Awaitable[None]] | None = None,
        on_order_not_found: Callable[[TrackedOrderRef], Awaitable[None]] | None = None,
        ref_price_provider: Callable[[], Decimal | None] | None = None,
        drift_alert_cooldown_sec: float = 300.0,
        drift_alert_min_step_base: Decimal | None = None,
    ) -> None:
        self.gateway = gateway
        self.accumulator = accumulator
        self.interval_sec = interval_sec
        self.spot_leg = spot_leg
        self.perp_leg = perp_leg
        self.notifier: BaseNotifier = notifier or NoopNotifier()
        self.state_store = state_store
        self.task_id = task_id
        self.event_bus = event_bus
        self.in_flight_stale_sec = in_flight_stale_sec
        self.on_order_recovered = on_order_recovered
        self.on_order_not_found = on_order_not_found
        self._ref_price_provider = ref_price_provider
        self.drift_alert_cooldown_sec = max(0.0, float(drift_alert_cooldown_sec))
        self.drift_alert_min_step_base = drift_alert_min_step_base
        self._last_drift_alert_ts_ms: int | None = None
        self._last_drift_alert_value: Decimal | None = None
        self._suppressed_drift_cycles: int = 0

        self._baseline_captured = False
        self._baseline_spot_base = Decimal("0")
        self._baseline_perp_base = Decimal("0")

        self._tracked_orders: dict[str, TrackedOrderRef] = {}
        self._settled_order_ids: set[str] = set()
        self._recorded_fill_qty: dict[str, Decimal] = {}
        self._recorded_fee_base: dict[str, Decimal] = {}
        self._order_query_lock = asyncio.Lock()

    def set_legs(self, spot_leg: LegSpec, perp_leg: LegSpec) -> None:
        self.spot_leg = spot_leg
        self.perp_leg = perp_leg

    def set_baseline(self, spot_base: Decimal, perp_base: Decimal) -> None:
        """Restore previously persisted pre-trade baselines without recomputing from live positions."""
        self._baseline_spot_base = spot_base
        self._baseline_perp_base = perp_base
        self._baseline_captured = True

    @property
    def has_baseline(self) -> bool:
        return self._baseline_captured

    @property
    def baseline_spot_base(self) -> Decimal:
        return self._baseline_spot_base

    @property
    def baseline_perp_base(self) -> Decimal:
        return self._baseline_perp_base

    async def capture_baseline(
        self,
        *,
        recovered_spot_delta: Decimal = Decimal("0"),
        recovered_perp_delta: Decimal = Decimal("0"),
    ) -> tuple[Decimal, Decimal]:
        """
        Record starting REST positions on Spot/Margin and Perp legs before trading begins.
        """
        if self.spot_leg is None or self.perp_leg is None:
            raise ValueError("spot_leg and perp_leg must be set before capture_baseline()")
        cur_spot = await self.gateway.get_net_position_base(
            self.spot_leg.symbol, self.spot_leg.inst_type
        )
        cur_perp = await self.gateway.get_net_position_base(
            self.perp_leg.symbol, self.perp_leg.inst_type
        )
        self._baseline_spot_base = cur_spot - recovered_spot_delta
        self._baseline_perp_base = cur_perp - recovered_perp_delta
        self._baseline_captured = True
        return self._baseline_spot_base, self._baseline_perp_base

    def track_order(
        self,
        *,
        client_order_id: str,
        exchange_order_id: str = "",
        symbol: str,
        inst_type: InstrumentType,
        leg_type: LegType,
        leg_role: LegRole,
        purpose: OrderPurpose | None = None,
        submission_unknown: bool = False,
    ) -> None:
        """Register an order placed by this task so REST reconciler can recover missed fills."""
        if not client_order_id:
            return
        eff_purpose = purpose or (
            OrderPurpose.MAKER if leg_role == LegRole.MAKER else OrderPurpose.TAKER
        )
        existing = self._tracked_orders.get(client_order_id)
        if existing is not None:
            if exchange_order_id:
                existing.exchange_order_id = exchange_order_id
            existing.submission_unknown = submission_unknown
            existing.purpose = eff_purpose
            return
        self._tracked_orders[client_order_id] = TrackedOrderRef(
            client_order_id=client_order_id,
            exchange_order_id=exchange_order_id,
            symbol=symbol,
            inst_type=inst_type,
            leg_type=leg_type,
            leg_role=leg_role,
            purpose=eff_purpose,
            submission_unknown=submission_unknown,
        )

    def mark_order_unknown(self, client_order_id: str) -> None:
        ref = self._tracked_orders.get(client_order_id)
        if ref is not None:
            ref.submission_unknown = True

    def mark_order_known(self, client_order_id: str, exchange_order_id: str = "") -> None:
        ref = self._tracked_orders.get(client_order_id)
        if ref is not None:
            ref.submission_unknown = False
            if exchange_order_id:
                ref.exchange_order_id = exchange_order_id

    def mark_order_settled(self, client_order_id: str) -> None:
        ref = self._tracked_orders.get(client_order_id)
        if ref is not None:
            ref.submission_unknown = False
        self._settled_order_ids.add(client_order_id)

    def is_order_settled(self, client_order_id: str) -> bool:
        """Return True once an order has been confirmed settled/terminal."""
        return client_order_id in self._settled_order_ids

    def record_known_fill(self, fill: FillEvent) -> None:
        """Record a processed fill so reconciler tracks WS fill quantities."""
        if not fill.client_order_id:
            return
        self._recorded_fill_qty[fill.client_order_id] = (
            self._recorded_fill_qty.get(fill.client_order_id, Decimal("0")) + fill.fill_qty_base
        )
        if fill.fee_ccy.upper() == self.accumulator.base_ccy:
            self._recorded_fee_base[fill.client_order_id] = (
                self._recorded_fee_base.get(fill.client_order_id, Decimal("0")) + fill.fee
            )

    def _has_unknown_orders(self) -> bool:
        return any(
            ref.submission_unknown and cid not in self._settled_order_ids
            for cid, ref in self._tracked_orders.items()
        )

    def _has_unsettled_orders(self, *, only_cids: set[str] | None = None) -> bool:
        for cid in self._tracked_orders:
            if cid in self._settled_order_ids:
                continue
            if only_cids is not None and cid not in only_cids:
                continue
            return True
        return False

    def _current_taker_ref(self) -> tuple[Decimal | None, LegRole | None]:
        if self._ref_price_provider is None:
            return None, None
        px = self._ref_price_provider()
        if px is not None and px > Decimal("0"):
            return px, LegRole.TAKER
        return None, None

    def _reset_drift_alert_state(self) -> None:
        self._last_drift_alert_ts_ms = None
        self._last_drift_alert_value = None
        self._suppressed_drift_cycles = 0

    async def reconcile_tracked_orders(
        self,
        *,
        only_cids: set[str] | None = None,
    ) -> tuple[list[FillEvent], list[OrderState], int]:
        """
        Actively query tracked unsettled orders (and their per-trade fills when supported).
        Returns `(recovered_fills, updated_orders, snapshot_repairs_count)`.
        """
        # The early confirmation worker and recovery paths share one query stream.
        async with self._order_query_lock:
            return await self._reconcile_tracked_orders(only_cids=only_cids)

    async def _reconcile_tracked_orders(
        self, *, only_cids: set[str] | None = None,
    ) -> tuple[list[FillEvent], list[OrderState], int]:
        recovered_fills: list[FillEvent] = []
        updated_orders: list[OrderState] = []
        snapshot_repairs = 0

        for cid, ref in list(self._tracked_orders.items()):
            if cid in self._settled_order_ids:
                continue
            if only_cids is not None and cid not in only_cids:
                continue

            try:
                order = await self.gateway.get_order(
                    ref.symbol,
                    ref.inst_type,
                    client_order_id=ref.client_order_id,
                    exchange_order_id=ref.exchange_order_id or None,
                )
            except OrderNotFoundError as exc:
                ref.consecutive_missing = ref.consecutive_missing + 1 if exc.code == "51603" else 0
                ref.not_found_count += 1
                ref.submission_unknown = True
                if self.on_order_not_found is not None:
                    with suppress(Exception):
                        await self.on_order_not_found(ref)
                continue
            except Exception as exc:
                ref.consecutive_missing = 0
                logger.warning(f"Reconciler failed querying order {cid}: {exc}")
                continue

            ref.consecutive_missing = 0
            ref.submission_unknown = False
            if order.exchange_order_id:
                ref.exchange_order_id = order.exchange_order_id
            updated_orders.append(order)

            # Confirm cumulative execution before the slower per-trade audit request.
            # Persist the snapshot before releasing a hedge lock so a crash can replay it.
            if self.state_store is not None and self.task_id:
                await self.state_store.save_order_record(
                    PersistedOrderRecord(
                        task_id=self.task_id, order=order,
                        leg_type=ref.leg_type, leg_role=ref.leg_role, purpose=ref.purpose,
                        submission_unknown=False, not_found_count=ref.not_found_count,
                        last_query_ts_ms=now_ms(),
                    )
                )
            if order.filled_qty_base > Decimal("0"):
                taker_px, taker_leg = self._current_taker_ref()
                added_qty = self.accumulator.apply_order_snapshot(
                    order,
                    leg_type=ref.leg_type,
                    leg_role=ref.leg_role,
                    purpose=ref.purpose,
                    ref_price=taker_px,
                    ref_leg=taker_leg,
                )
                if added_qty > Decimal("0"):
                    snapshot_repairs += 1

            if self.on_order_recovered is not None:
                await self.on_order_recovered(ref, order)
            if self.event_bus is not None:
                await self.event_bus.publish(order)
            if order.status.is_terminal and ref.purpose == OrderPurpose.TAKER:
                self.accumulator.release_in_flight_hedge(cid)

            # 1. Prefer true per-trade fills with real exchange trade IDs
            real_fills: list[FillEvent] | None = None
            if not (order.status.is_terminal and order.filled_qty_base <= Decimal("0")):
                with suppress(Exception):
                    real_fills = await self.gateway.get_order_fills(
                        ref.symbol,
                        ref.inst_type,
                        client_order_id=ref.client_order_id,
                        exchange_order_id=order.exchange_order_id or ref.exchange_order_id or None,
                        leg_type=ref.leg_type,
                        leg_role=ref.leg_role,
                    )

            if real_fills:
                for fill in real_fills:
                    normalized_fill = (
                        fill
                        if (
                            fill.client_order_id == cid
                            and fill.inst_type == ref.inst_type
                            and fill.leg_role == ref.leg_role
                            and fill.leg_type == ref.leg_type
                        )
                        else FillEvent(
                            fill_id=fill.fill_id,
                            client_order_id=fill.client_order_id or cid,
                            exchange_order_id=fill.exchange_order_id or order.exchange_order_id,
                            venue=fill.venue,
                            symbol=fill.symbol,
                            inst_type=ref.inst_type,
                            leg_type=ref.leg_type,
                            leg_role=ref.leg_role,
                            side=fill.side,
                            fill_price=fill.fill_price,
                            fill_qty_base=fill.fill_qty_base,
                            fee=fill.fee,
                            fee_ccy=fill.fee_ccy,
                            is_maker=fill.is_maker,
                            ts_ms=fill.ts_ms,
                        )
                    )
                    if normalized_fill.dedup_key in self.accumulator._seen_fill_keys:
                        continue
                    if ref.purpose == OrderPurpose.UNWIND:
                        if self.accumulator.record_unwind_fill(normalized_fill):
                            if self.state_store is not None and self.task_id:
                                with suppress(Exception):
                                    await self.state_store.save_fill(self.task_id, normalized_fill)
                            recovered_fills.append(normalized_fill)
                    elif self.event_bus is not None:
                        await self.event_bus.publish(normalized_fill)
                        if normalized_fill.dedup_key not in self.accumulator._seen_fill_keys:
                            taker_px, taker_leg = self._current_taker_ref()
                            if self.accumulator.record_fill(
                                normalized_fill, ref_price=taker_px, ref_leg=taker_leg
                            ):
                                self.record_known_fill(normalized_fill)
                                if self.state_store is not None and self.task_id:
                                    with suppress(Exception):
                                        await self.state_store.save_fill(
                                            self.task_id, normalized_fill
                                        )
                        recovered_fills.append(normalized_fill)
                    else:
                        taker_px, taker_leg = self._current_taker_ref()
                        if self.accumulator.record_fill(
                            normalized_fill, ref_price=taker_px, ref_leg=taker_leg
                        ):
                            self.record_known_fill(normalized_fill)
                            if self.state_store is not None and self.task_id:
                                with suppress(Exception):
                                    await self.state_store.save_fill(self.task_id, normalized_fill)
                            recovered_fills.append(normalized_fill)

            if order.status.is_terminal:
                if ref.leg_role == LegRole.TAKER and ref.purpose == OrderPurpose.TAKER:
                    self.accumulator.release_in_flight_hedge(cid)
                self._settled_order_ids.add(cid)

        return recovered_fills, updated_orders, snapshot_repairs

    async def reconcile_once(
        self,
        *,
        now_ts_ms: int | None = None,
        verify_in_flight: bool = False,
        query_orders: bool = True,
    ) -> ReconcileReport:
        """Compare REST net position delta against `accumulator.confirmed_net_exposure_base` and repair missed fills."""
        if self.spot_leg is None or self.perp_leg is None:
            raise ValueError("spot_leg and perp_leg must be configured for reconciliation")

        cur_ts = now_ts_ms if now_ts_ms is not None else now_ms()
        stale_cids = set(
            self.accumulator.stale_in_flight_order_ids(
                cur_ts, int(self.in_flight_stale_sec * 1000)
            )
        )
        has_unknown = self.accumulator.has_unknown_in_flight() or self._has_unknown_orders()

        if (
            self.accumulator.in_flight_hedge_qty_base > Decimal("0")
            and not verify_in_flight
            and not stale_cids
            and not has_unknown
        ):
            return ReconcileReport(
                skipped_in_flight=True,
                exchange_net_delta_base=Decimal("0"),
                accumulator_net_delta_base=self.accumulator.confirmed_net_exposure_base,
                discrepancy_base=Decimal("0"),
                message="skipped_due_to_in_flight_hedge",
            )

        if not self._baseline_captured:
            await self.capture_baseline()

        spot_pos = await self.gateway.get_net_position_base(
            self.spot_leg.symbol, self.spot_leg.inst_type
        )
        perp_pos = await self.gateway.get_net_position_base(
            self.perp_leg.symbol, self.perp_leg.inst_type
        )
        exchange_net_delta = (spot_pos - self._baseline_spot_base) + (
            perp_pos - self._baseline_perp_base
        )
        acc_delta = self.accumulator.confirmed_net_exposure_base
        discrepancy = exchange_net_delta - acc_delta

        spot_meta = await self.gateway.get_instrument_meta(
            self.spot_leg.symbol, self.spot_leg.inst_type
        )
        perp_meta = await self.gateway.get_instrument_meta(
            self.perp_leg.symbol, self.perp_leg.inst_type
        )
        tolerance = min(
            spot_meta.min_size * spot_meta.contract_val,
            perp_meta.min_size * perp_meta.contract_val,
        )

        need_order_query = (
            abs(discrepancy) >= tolerance
            or bool(stale_cids)
            or has_unknown
            or verify_in_flight
        )
        if not need_order_query:
            self._reset_drift_alert_state()
            return ReconcileReport(
                skipped_in_flight=False,
                exchange_net_delta_base=exchange_net_delta,
                accumulator_net_delta_base=acc_delta,
                discrepancy_base=discrepancy,
                message="matched",
            )

        if query_orders:
            only_cids = (
                stale_cids
                if (
                    abs(discrepancy) < tolerance
                    and not verify_in_flight
                    and not has_unknown
                    and stale_cids
                )
                else None
            )
            if self._has_unsettled_orders(only_cids=only_cids):
                recovered_fills, updated_orders, snapshot_repairs = (
                    await self.reconcile_tracked_orders(only_cids=only_cids)
                )
            else:
                recovered_fills, updated_orders, snapshot_repairs = [], [], 0
        else:
            recovered_fills, updated_orders, snapshot_repairs = [], [], 0
        repaired = len(recovered_fills) + snapshot_repairs
        if repaired > 0:
            spot_pos = await self.gateway.get_net_position_base(
                self.spot_leg.symbol, self.spot_leg.inst_type
            )
            perp_pos = await self.gateway.get_net_position_base(
                self.perp_leg.symbol, self.perp_leg.inst_type
            )
            exchange_net_delta = (spot_pos - self._baseline_spot_base) + (
                perp_pos - self._baseline_perp_base
            )

        acc_after = self.accumulator.confirmed_net_exposure_base
        discrepancy_after = exchange_net_delta - acc_after
        has_drift = abs(discrepancy_after) >= tolerance
        unknown_remaining = sum(
            1
            for cid, ref in self._tracked_orders.items()
            if ref.submission_unknown and cid not in self._settled_order_ids
        )

        if has_drift:
            min_step = (
                self.drift_alert_min_step_base
                if self.drift_alert_min_step_base is not None
                else tolerance
            )
            cooldown_ms = int(self.drift_alert_cooldown_sec * 1000)
            should_emit = (
                self._last_drift_alert_ts_ms is None
                or (cur_ts - self._last_drift_alert_ts_ms) >= cooldown_ms
                or self._last_drift_alert_value is None
                or abs(discrepancy_after - self._last_drift_alert_value) >= min_step
            )
            msg = (
                f"REST/WS position discrepancy remains for task {self.task_id}: "
                f"exchange_delta={exchange_net_delta}, acc_delta={acc_after}, "
                f"drift={discrepancy_after}, repaired={repaired}"
            )
            if should_emit:
                if self._suppressed_drift_cycles > 0:
                    msg = f"{msg}, suppressed_repeats={self._suppressed_drift_cycles}"
                self._last_drift_alert_ts_ms = cur_ts
                self._last_drift_alert_value = discrepancy_after
                self._suppressed_drift_cycles = 0
                logger.warning(msg)
                with suppress(Exception):
                    await self.notifier.send_alert(
                        "Position Reconciliation Drift",
                        msg,
                        AlertSeverity.WARNING,
                    )
            else:
                self._suppressed_drift_cycles += 1
                logger.debug(
                    f"Suppressed duplicate drift alert ({self._suppressed_drift_cycles}): {msg}"
                )
        elif repaired > 0:
            self._reset_drift_alert_state()
            msg = f"reconciled_ok (repaired={repaired})"
            logger.info(f"PositionReconciler repaired {repaired} missed fills for {self.task_id}")
        else:
            self._reset_drift_alert_state()
            msg = "matched"

        return ReconcileReport(
            skipped_in_flight=False,
            exchange_net_delta_base=exchange_net_delta,
            accumulator_net_delta_base=acc_after,
            discrepancy_base=discrepancy_after,
            repaired_fills=repaired,
            has_unresolved_drift=has_drift,
            message=msg,
            recovered_fills=tuple(recovered_fills),
            recovered_orders=tuple(updated_orders),
            unknown_orders_remaining=unknown_remaining,
        )
