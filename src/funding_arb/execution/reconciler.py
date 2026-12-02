"""Periodic REST Reconciler preventing WS packet drop / state drift."""

from contextlib import suppress
from dataclasses import dataclass
from decimal import Decimal

from loguru import logger

from funding_arb.core.enums import InstrumentType, LegRole, LegType
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import OrderNotFoundError
from funding_arb.core.types import FillEvent, LegSpec
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.storage.state_store import BaseStateStore


@dataclass(frozen=True, slots=True)
class TrackedOrderRef:
    client_order_id: str
    exchange_order_id: str
    symbol: str
    inst_type: InstrumentType
    leg_type: LegType
    leg_role: LegRole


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


class PositionReconciler:
    """
    Periodically queries REST positions, balances, and open/tracked orders to detect any
    discrepancy between WebSocket-accumulated state and exchange truth.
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

        self._baseline_captured = False
        self._baseline_spot_base = Decimal("0")
        self._baseline_perp_base = Decimal("0")

        self._tracked_orders: dict[str, TrackedOrderRef] = {}
        self._settled_order_ids: set[str] = set()
        self._recorded_fill_qty: dict[str, Decimal] = {}
        self._recorded_fee_base: dict[str, Decimal] = {}

    def set_legs(self, spot_leg: LegSpec, perp_leg: LegSpec) -> None:
        self.spot_leg = spot_leg
        self.perp_leg = perp_leg

    async def capture_baseline(
        self,
        *,
        recovered_spot_delta: Decimal = Decimal("0"),
        recovered_perp_delta: Decimal = Decimal("0"),
    ) -> tuple[Decimal, Decimal]:
        """
        Record starting REST positions on Spot/Margin and Perp legs before trading begins.
        When resuming after crash recovery, subtracts `recovered_*_delta` so pre-crash
        unhedged exposure remains visible to reconciliation.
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
    ) -> None:
        """Register an order placed by the engine so REST reconciler can recover missed fills."""
        if not client_order_id:
            return
        self._tracked_orders[client_order_id] = TrackedOrderRef(
            client_order_id=client_order_id,
            exchange_order_id=exchange_order_id,
            symbol=symbol,
            inst_type=inst_type,
            leg_type=leg_type,
            leg_role=leg_role,
        )

    def record_known_fill(self, fill: FillEvent) -> None:
        """Record a processed fill so reconciler knows how much was already received via WS."""
        if not fill.client_order_id:
            return
        self._recorded_fill_qty[fill.client_order_id] = (
            self._recorded_fill_qty.get(fill.client_order_id, Decimal("0")) + fill.fill_qty_base
        )
        if fill.fee_ccy.upper() == self.accumulator.base_ccy:
            self._recorded_fee_base[fill.client_order_id] = (
                self._recorded_fee_base.get(fill.client_order_id, Decimal("0")) + fill.fee
            )

    async def reconcile_once(self) -> ReconcileReport:
        """Compare REST net position delta against `accumulator.raw_net_delta_base` and repair missed fills."""
        if self.spot_leg is None or self.perp_leg is None:
            raise ValueError("spot_leg and perp_leg must be configured for reconciliation")

        if self.accumulator.in_flight_hedge_qty_base > Decimal("0"):
            return ReconcileReport(
                skipped_in_flight=True,
                exchange_net_delta_base=Decimal("0"),
                accumulator_net_delta_base=self.accumulator.raw_net_delta_base,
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
        acc_delta = self.accumulator.raw_net_delta_base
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

        if abs(discrepancy) < tolerance:
            return ReconcileReport(
                skipped_in_flight=False,
                exchange_net_delta_base=exchange_net_delta,
                accumulator_net_delta_base=acc_delta,
                discrepancy_base=discrepancy,
                message="matched",
            )

        recovered_fills = await self._recover_missed_order_fills()
        repaired = len(recovered_fills)
        if repaired > 0 and self.event_bus is not None:
            # Re-query REST positions in case publishing recovered fills triggered immediate hedging
            spot_pos = await self.gateway.get_net_position_base(
                self.spot_leg.symbol, self.spot_leg.inst_type
            )
            perp_pos = await self.gateway.get_net_position_base(
                self.perp_leg.symbol, self.perp_leg.inst_type
            )
            exchange_net_delta = (spot_pos - self._baseline_spot_base) + (
                perp_pos - self._baseline_perp_base
            )

        acc_after = self.accumulator.raw_net_delta_base
        discrepancy_after = exchange_net_delta - acc_after
        has_drift = abs(discrepancy_after) >= tolerance

        if has_drift:
            msg = (
                f"REST/WS position discrepancy remains for task {self.task_id}: "
                f"exchange_delta={exchange_net_delta}, acc_delta={acc_after}, "
                f"drift={discrepancy_after}, repaired={repaired}"
            )
            logger.warning(msg)
            with suppress(Exception):
                await self.notifier.send_alert(
                    "Position Reconciliation Drift",
                    msg,
                    AlertSeverity.WARNING,
                )
        else:
            msg = f"reconciled_ok (repaired={repaired})"
            logger.info(f"PositionReconciler repaired {repaired} missed fills for {self.task_id}")

        return ReconcileReport(
            skipped_in_flight=False,
            exchange_net_delta_base=exchange_net_delta,
            accumulator_net_delta_base=acc_after,
            discrepancy_base=discrepancy_after,
            repaired_fills=repaired,
            has_unresolved_drift=has_drift,
            message=msg,
            recovered_fills=tuple(recovered_fills),
        )

    async def _recover_missed_order_fills(self) -> list[FillEvent]:
        recovered: list[FillEvent] = []
        for cid, ref in list(self._tracked_orders.items()):
            if cid in self._settled_order_ids:
                continue
            try:
                order = await self.gateway.get_order(
                    ref.symbol,
                    ref.inst_type,
                    client_order_id=ref.client_order_id,
                    exchange_order_id=ref.exchange_order_id or None,
                )
            except OrderNotFoundError:
                self._settled_order_ids.add(cid)
                continue
            except Exception as exc:
                logger.warning(f"Reconciler failed querying order {cid}: {exc}")
                continue

            local_filled = self._recorded_fill_qty.get(cid, Decimal("0"))
            if order.filled_qty_base > local_filled:
                missing_qty = order.filled_qty_base - local_filled
                if order.fee_ccy.upper() == self.accumulator.base_ccy:
                    local_fee = self._recorded_fee_base.get(cid, Decimal("0"))
                    missing_fee = order.fee_paid - local_fee
                else:
                    missing_fee = order.fee_paid

                fill_id = (
                    f"reconcile:{order.exchange_order_id or cid}:{order.filled_qty_base}"
                )
                synthetic_fill = FillEvent(
                    fill_id=fill_id,
                    client_order_id=cid,
                    exchange_order_id=order.exchange_order_id,
                    venue=order.venue,
                    symbol=ref.symbol,
                    inst_type=ref.inst_type,
                    leg_type=ref.leg_type,
                    leg_role=ref.leg_role,
                    side=order.side,
                    fill_price=order.avg_fill_price or (order.price or Decimal("0")),
                    fill_qty_base=missing_qty,
                    fee=missing_fee,
                    fee_ccy=order.fee_ccy,
                    is_maker=(ref.leg_role == LegRole.MAKER),
                    ts_ms=order.updated_ts_ms,
                )
                if self.event_bus is not None:
                    prev_qty = self._recorded_fill_qty.get(cid, Decimal("0"))
                    await self.event_bus.publish(synthetic_fill)
                    if self._recorded_fill_qty.get(cid, Decimal("0")) > prev_qty:
                        recovered.append(synthetic_fill)
                elif self.accumulator.record_fill(synthetic_fill):
                    self.record_known_fill(synthetic_fill)
                    if self.state_store is not None and self.task_id:
                        with suppress(Exception):
                            await self.state_store.save_fill(self.task_id, synthetic_fill)
                    recovered.append(synthetic_fill)

            if order.status.is_terminal:
                self._settled_order_ids.add(cid)

        return recovered
