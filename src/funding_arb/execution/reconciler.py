"""Periodic REST Reconciler skeleton preventing WS packet drop / state drift."""

from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.gateways.base import BaseExchangeGateway


class PositionReconciler:
    """
    Periodically queries REST positions, balances, and open orders to detect any discrepancy
    between WebSocket-accumulated state and exchange truth.

    Implementation Checklist for Agent (WP-04):
    - Query `gateway.get_net_position_base` for both Spot/Margin and Perp legs.
    - Compare exchange net delta against `accumulator.raw_net_delta_base` (accounting for initial
      baseline positions recorded at task startup).
    - Fetch missed fills or open orders if WS disconnected and reconnected.
    """

    def __init__(
        self,
        gateway: BaseExchangeGateway,
        accumulator: ExposureAccumulator,
        interval_sec: float = 10.0,
    ) -> None:
        self.gateway = gateway
        self.accumulator = accumulator
        self.interval_sec = interval_sec

    async def reconcile_once(self) -> None:
        # TODO(WP-04): Implement single reconciliation cycle against exchange REST truth
        raise NotImplementedError("TODO(WP-04): Implement REST position & order reconciliation")
