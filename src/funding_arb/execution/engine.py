"""
Main Arbitrage Execution Engine Coordinator.

Orchestrates the closed-loop workflow:
1. Pre-trade account & collateral check (`PreTradeChecker`)
2. Subscribe to Spot & Perp OrderBooks + Private Orders/Fills (`BaseExchangeGateway`)
3. Slice total target into `single_slice_usdt` passive Maker orders (`MakerQuoter`)
4. Ingest Maker fills -> accumulate delta (`ExposureAccumulator`)
5. Trigger immediate Market / IOC Taker hedge when threshold/timeout/drift fires (`TakerHedger`)
6. Enforce real-time exposure & margin circuit breakers (`RuntimeRiskGuard`)
7. Perform tail sweep & persist state (`StateStore`)
"""

from funding_arb.config.schema import AppConfig
from funding_arb.core.enums import TaskState
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import FillEvent, OrderBookSnapshot, OrderState
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.state_machine import TaskStateMachine
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.strategy.leg_planner import ArbitrageLegPlan, build_leg_plan
from funding_arb.strategy.quoter import MakerQuoter


class ArbitrageExecutionEngine:
    """Top-level coordinator driving a single funding rate arbitrage task."""

    def __init__(
        self,
        config: AppConfig,
        gateway: BaseExchangeGateway,
        event_bus: AsyncEventBus,
    ) -> None:
        self.config = config
        self.gateway = gateway
        self.event_bus = event_bus

        self.fsm = TaskStateMachine(initial=TaskState.IDLE)
        self.leg_plan: ArbitrageLegPlan = build_leg_plan(config)
        self.quoter = MakerQuoter(config.quoting)
        self.accumulator = ExposureAccumulator(
            base_ccy=config.task.symbol_base,
            taker_side=self.leg_plan.taker_leg.side,
            hedging_config=config.hedging,
        )

        # Subscribe internal event handlers
        self.event_bus.subscribe(OrderBookSnapshot, self._on_orderbook)
        self.event_bus.subscribe(OrderState, self._on_order_state)
        self.event_bus.subscribe(FillEvent, self._on_fill)

    async def start(self) -> None:
        """
        Run the complete arbitrage execution loop until target notional/base is filled & hedged.

        Implementation Checklist for Agent (WP-03):
        1. Transition `IDLE -> PRE_CHECKING`, run `PreTradeChecker.verify_all()`.
        2. Fetch `spot_meta` & `perp_meta`, subscribe WS streams, initialize `TakerHedger`.
        3. Transition `PRE_CHECKING -> RUNNING`.
        4. Drive Maker quoting/amending loop (`single_slice_usdt` slices) + timeout tick timer
           evaluating `accumulator.evaluate_hedge(...)`.
        5. When Maker target reached, enter `TAIL_SWEEPING`, hedge final orderable lot, cancel
           residual Maker orders, verify net exposure within dust tolerance -> `COMPLETED`.
        """
        raise NotImplementedError("TODO(WP-03): Implement main async execution coordinator loop")

    async def stop_gracefully(self, reason: str = "manual_stop") -> None:
        """Cancel open Maker orders, hedge any remaining orderable exposure, and close gateway."""
        # TODO(WP-03): Cancel open Maker orders & run final hedge check before closing
        if not self.fsm.is_terminal:
            self.fsm.transition_to(TaskState.HALTED, reason=reason)
        await self.gateway.close()

    async def _on_orderbook(self, snapshot: OrderBookSnapshot) -> None:
        # TODO(WP-03): Cache latest Maker & Taker books, check basis gate, amend Maker quote if drifted,
        # and evaluate adverse price move trigger on `self.accumulator`.
        pass

    async def _on_order_state(self, order: OrderState) -> None:
        # TODO(WP-03): Track active Maker slice order lifecycle & release Taker in-flight lock on terminal state
        if order.status.is_terminal:
            self.accumulator.release_in_flight_hedge(order.client_order_id)

    async def _on_fill(self, fill: FillEvent) -> None:
        # TODO(WP-03): Persist fill to `StateStore`, feed `self.accumulator.record_fill(fill)`,
        # and immediately evaluate `evaluate_hedge()` -> `TakerHedger.execute_hedge()`!
        self.accumulator.record_fill(fill)
