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

import asyncio
from collections.abc import Callable
from contextlib import suppress
from decimal import Decimal
import uuid

from loguru import logger

from funding_arb.config.schema import AppConfig
from funding_arb.core.enums import LegRole, LegType, OrderType, TaskState
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import (
    GatewayError,
    LeggingEmergencyError,
    OrderNotFoundError,
    PostOnlyRejectedError,
    PreTradeCheckError,
)
from funding_arb.core.precision import base_qty_to_exchange_size, compute_net_fill_delta
from funding_arb.core.types import (
    AmendOrderRequest,
    FillEvent,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.hedger import TakerHedger
from funding_arb.execution.reconciler import PositionReconciler
from funding_arb.execution.state_machine import TaskStateMachine
from funding_arb.gateways.base import BaseExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.risk.guards import RuntimeRiskGuard
from funding_arb.risk.pre_trade import PreTradeChecker
from funding_arb.risk.unwind import EmergencyUnwinder
from funding_arb.storage.state_store import BaseStateStore
from funding_arb.strategy.leg_planner import ArbitrageLegPlan, build_leg_plan
from funding_arb.strategy.quoter import MakerQuoter


class ArbitrageExecutionEngine:
    """Top-level coordinator driving a single funding rate arbitrage task."""

    def __init__(
        self,
        config: AppConfig,
        gateway: BaseExchangeGateway,
        event_bus: AsyncEventBus,
        *,
        state_store: BaseStateStore | None = None,
        notifier: BaseNotifier | None = None,
        tick_interval_sec: float = 0.2,
        clock_ms: Callable[[], int] | None = None,
        risk_recovery_backoff_sec: float = 2.0,
        max_risk_recovery_attempts: int = 3,
    ) -> None:
        self.config = config
        self.gateway = gateway
        self.event_bus = event_bus
        self.state_store = state_store
        self.notifier: BaseNotifier = notifier or NoopNotifier()
        self.tick_interval_sec = tick_interval_sec
        self._clock_ms = clock_ms or now_ms
        self.risk_recovery_backoff_sec = risk_recovery_backoff_sec
        self.max_risk_recovery_attempts = max_risk_recovery_attempts

        self.fsm = TaskStateMachine(initial=TaskState.IDLE)
        self.leg_plan: ArbitrageLegPlan = build_leg_plan(config)
        self.quoter = MakerQuoter(config.quoting)
        self.accumulator = ExposureAccumulator(
            base_ccy=config.task.symbol_base,
            taker_side=self.leg_plan.taker_leg.side,
            hedging_config=config.hedging,
        )
        self.pre_trade_checker = PreTradeChecker(config, gateway)
        self.risk_guard = RuntimeRiskGuard(config.risk)
        self.unwinder = EmergencyUnwinder(gateway)
        self.reconciler = PositionReconciler(
            gateway=gateway,
            accumulator=self.accumulator,
            interval_sec=config.system.reconcile_interval_sec,
            spot_leg=self.leg_plan.spot_leg,
            perp_leg=self.leg_plan.perp_leg,
            notifier=self.notifier,
            state_store=state_store,
            task_id=config.task.task_id,
            event_bus=event_bus,
        )
        self.hedger: TakerHedger | None = None

        self._spot_meta: InstrumentMeta | None = None
        self._perp_meta: InstrumentMeta | None = None
        self._maker_meta: InstrumentMeta | None = None
        self._taker_meta: InstrumentMeta | None = None

        self._books: dict[str, OrderBookSnapshot] = {}
        self._active_maker_order: OrderState | None = None
        self._terminal_order_ids: set[str] = set()
        self._last_requote_ts_ms: int = 0
        self._maker_filled_notional_usdt: Decimal = Decimal("0")

        self._quote_lock = asyncio.Lock()
        self._hedge_lock = asyncio.Lock()
        self._done_event = asyncio.Event()
        self._tail_sweep_started = False
        self._emergency_triggered = False
        self._graceful_shutdown_done = False
        self._risk_recovery_attempts = 0
        self._next_risk_recovery_ts_ms = 0
        self._last_periodic_check_ts_ms = 0

        # Subscribe internal event handlers
        self.event_bus.subscribe(OrderBookSnapshot, self._on_orderbook)
        self.event_bus.subscribe(OrderState, self._on_order_state)
        self.event_bus.subscribe(FillEvent, self._on_fill)

    async def start(self) -> None:
        """
        Run the complete arbitrage execution loop until target notional/base is filled & hedged.
        """
        saved_state: tuple[TaskState, str] | None = None
        if self.state_store is not None:
            await self.state_store.initialize()
            load_state_fn = getattr(self.state_store, "load_task_state", None)
            if callable(load_state_fn):
                saved_state = await load_state_fn(self.config.task.task_id)
                if saved_state is not None and saved_state[0] == TaskState.COMPLETED:
                    raise PreTradeCheckError(
                        f"Task {self.config.task.task_id!r} is already COMPLETED; refusing to re-run."
                    )

        await self._transition_to(TaskState.PRE_CHECKING, "start_pre_check")
        try:
            await self.gateway.connect()

            spot_leg = self.leg_plan.spot_leg
            perp_leg = self.leg_plan.perp_leg
            self._spot_meta = await self.gateway.get_instrument_meta(
                spot_leg.symbol, spot_leg.inst_type
            )
            self._perp_meta = await self.gateway.get_instrument_meta(
                perp_leg.symbol, perp_leg.inst_type
            )

            if self.leg_plan.maker_leg.symbol == spot_leg.symbol:
                self._maker_meta = self._spot_meta
                self._taker_meta = self._perp_meta
            else:
                self._maker_meta = self._perp_meta
                self._taker_meta = self._spot_meta

            await self.gateway.configure_account_for_arb(
                perp_symbol=perp_leg.symbol,
                leverage=self.config.exchange.leverage,
                margin_mode=self.config.exchange.margin_mode,
            )

            spot_book = await self.gateway.get_orderbook(
                spot_leg.symbol, spot_leg.inst_type, depth=5
            )
            perp_book = await self.gateway.get_orderbook(
                perp_leg.symbol, perp_leg.inst_type, depth=5
            )
            self._books[spot_leg.symbol] = spot_book
            self._books[perp_leg.symbol] = perp_book

            ref_price = self._get_ref_price()
            if ref_price is None:
                raise RuntimeError("Initial order books are empty; cannot derive reference price")

            await self.pre_trade_checker.verify_all(ref_price=ref_price)

            recovered_spot_delta, recovered_perp_delta, has_history = (
                await self._restore_persisted_fills()
            )
            await self.reconciler.capture_baseline(
                recovered_spot_delta=recovered_spot_delta,
                recovered_perp_delta=recovered_perp_delta,
            )
            self._last_periodic_check_ts_ms = self._clock_ms()

            if saved_state is not None or has_history:
                logger.info(
                    f"Resuming task {self.config.task.task_id}: canceling any orphan Maker orders "
                    f"(recovered_maker_notional={self._maker_filled_notional_usdt})"
                )
                await self.gateway.cancel_all_orders(
                    self.leg_plan.maker_leg.symbol, self.leg_plan.maker_leg.inst_type
                )

            assert self._taker_meta is not None
            self.hedger = TakerHedger(
                gateway=self.gateway,
                taker_leg=self.leg_plan.taker_leg,
                taker_meta=self._taker_meta,
                accumulator=self.accumulator,
                config=self.config.hedging,
            )

            instruments = [
                (spot_leg.symbol, spot_leg.inst_type),
                (perp_leg.symbol, perp_leg.inst_type),
            ]
            await self.gateway.subscribe_market_data(instruments)
            await self.gateway.subscribe_private_streams(instruments)
        except asyncio.CancelledError:
            await self._run_shielded(self._shutdown_gracefully_core(reason="cancelled"))
            await self._run_shielded(self.gateway.close())
            raise
        except Exception as exc:
            logger.exception(f"Pre-trade check failed for task {self.config.task.task_id}: {exc}")
            if not self.fsm.is_terminal:
                await self._transition_to(TaskState.HALTED, f"pre_trade_failed: {exc}")
            await self._notify(
                "Pre-Trade Check Failed",
                f"Task {self.config.task.task_id} halted during pre-check: {exc}",
                AlertSeverity.CRITICAL,
            )
            await self.gateway.close()
            raise

        await self._transition_to(TaskState.RUNNING, "pre_check_passed")
        await self._notify(
            "Arbitrage Task Started",
            f"Task {self.config.task.task_id} running ({self.config.task.direction.value}/{self.config.task.action.value})",
            AlertSeverity.INFO,
        )

        try:
            await self._manage_maker_quote()
            while not self.fsm.is_terminal and not self._done_event.is_set():
                if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
                    if self._is_maker_target_reached():
                        await self._run_tail_sweep()
                        break
                    await self._check_runtime_exposure_guard()
                    if self.fsm.is_terminal or self._done_event.is_set():
                        break
                    await self._evaluate_and_hedge(is_tail_sweep=False)
                    if self.fsm.is_terminal or self._done_event.is_set():
                        break
                    if self._is_maker_target_reached():
                        await self._run_tail_sweep()
                        break
                    await self._run_periodic_checks_if_due()
                    if self.fsm.is_terminal or self._done_event.is_set():
                        break
                    await self._manage_maker_quote()
                elif self.fsm.state == TaskState.PAUSED_RISK:
                    await self._attempt_risk_recovery()
                elif self.fsm.state == TaskState.TAIL_SWEEPING and not self._tail_sweep_started:
                    await self._run_tail_sweep()
                    break

                with suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._done_event.wait(), timeout=self.tick_interval_sec)
        except asyncio.CancelledError:
            await self._run_shielded(self._shutdown_gracefully_core(reason="cancelled"))
            raise
        finally:
            await self._run_shielded(self.gateway.close())

    async def stop_gracefully(self, reason: str = "manual_stop") -> None:
        """Cancel open Maker orders, hedge any remaining orderable exposure, and close gateway."""
        await self._shutdown_gracefully_core(reason=reason)
        await self.gateway.close()

    async def _shutdown_gracefully_core(self, reason: str) -> None:
        """Idempotent shutdown sequence: cancel Maker orders, sweep orderable exposure, mark HALTED."""
        if self._graceful_shutdown_done:
            return
        self._graceful_shutdown_done = True

        async with self._quote_lock:
            with suppress(Exception):
                await self._cancel_active_maker_order()
            with suppress(Exception):
                maker_leg = self.leg_plan.maker_leg
                await self.gateway.cancel_all_orders(maker_leg.symbol, maker_leg.inst_type)

        if not self.fsm.is_terminal and self.hedger is not None:
            with suppress(Exception):
                await self._await_in_flight_hedges(timeout_sec=2.0)
                dispatched = await self._evaluate_and_hedge(is_tail_sweep=True)
                if dispatched:
                    await self._await_in_flight_hedges(timeout_sec=2.0)

        if not self.fsm.is_terminal:
            await self._transition_to(TaskState.HALTED, reason=reason)
        self._done_event.set()

    async def _restore_persisted_fills(self) -> tuple[Decimal, Decimal, bool]:
        """Replay historical fills from `state_store` into `accumulator` and `reconciler`."""
        if self.state_store is None:
            return Decimal("0"), Decimal("0"), False

        historical_fills = await self.state_store.load_task_fills(self.config.task.task_id)
        if not historical_fills:
            return Decimal("0"), Decimal("0"), False

        recovered_spot_delta = Decimal("0")
        recovered_perp_delta = Decimal("0")
        for fill in historical_fills:
            if not self.accumulator.record_fill(fill):
                continue
            self.reconciler.record_known_fill(fill)
            if fill.leg_role == LegRole.MAKER:
                self._maker_filled_notional_usdt += fill.fill_qty_base * fill.fill_price

            delta = compute_net_fill_delta(
                fill,
                self.config.task.symbol_base,
                compensate_base_fee=self.config.hedging.compensate_base_fee,
            )
            if fill.leg_type == LegType.PERP:
                recovered_perp_delta += delta
            else:
                recovered_spot_delta += delta

        logger.info(
            f"Restored {len(historical_fills)} fills for {self.config.task.task_id}: "
            f"maker_filled={self.accumulator.gross_maker_filled_base}, "
            f"net_delta={self.accumulator.raw_net_delta_base}"
        )
        return recovered_spot_delta, recovered_perp_delta, True

    @staticmethod
    async def _run_shielded(coro: object) -> None:
        task = asyncio.ensure_future(coro)  # type: ignore[arg-type]
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
        task.result()
        if cancelled:
            raise asyncio.CancelledError

    async def _on_orderbook(self, snapshot: OrderBookSnapshot) -> None:
        self._books[snapshot.symbol] = snapshot
        if self.fsm.is_terminal or self._done_event.is_set():
            return

        if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
            await self._check_runtime_exposure_guard()
            if self.fsm.is_terminal or self._done_event.is_set():
                return
            await self._evaluate_and_hedge(is_tail_sweep=False)
            if self.fsm.is_terminal or self._done_event.is_set():
                return
            if self._is_maker_target_reached():
                await self._run_tail_sweep()
                return
            await self._manage_maker_quote()

    async def _on_order_state(self, order: OrderState) -> None:
        if self.state_store is not None:
            await self.state_store.save_order(self.config.task.task_id, order)

        if order.status.is_terminal:
            self._terminal_order_ids.add(order.client_order_id)
            self.accumulator.release_in_flight_hedge(order.client_order_id)
            if self._active_maker_order is not None and (
                self._active_maker_order.client_order_id == order.client_order_id
                or (
                    order.exchange_order_id
                    and self._active_maker_order.exchange_order_id == order.exchange_order_id
                )
            ):
                self._active_maker_order = None
        elif self._active_maker_order is not None and (
            self._active_maker_order.client_order_id == order.client_order_id
        ):
            self._active_maker_order = order

    async def _on_fill(self, fill: FillEvent) -> None:
        if self.state_store is not None:
            await self.state_store.save_fill(self.config.task.task_id, fill)

        is_new = self.accumulator.record_fill(fill)
        if not is_new:
            return

        self.reconciler.record_known_fill(fill)
        if fill.leg_role == LegRole.MAKER:
            self._maker_filled_notional_usdt += fill.fill_qty_base * fill.fill_price

        if self.fsm.is_terminal or self._done_event.is_set():
            return

        await self._check_runtime_exposure_guard()
        if self.fsm.is_terminal or self._done_event.is_set():
            return

        await self._evaluate_and_hedge(
            is_tail_sweep=(self.fsm.state == TaskState.TAIL_SWEEPING)
        )

        if (
            not self.fsm.is_terminal
            and not self._done_event.is_set()
            and self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}
            and self._is_maker_target_reached()
        ):
            await self._run_tail_sweep()

    async def _manage_maker_quote(self) -> None:
        async with self._quote_lock:
            if self.fsm.is_terminal or self._done_event.is_set():
                return
            if self.fsm.state not in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
                return
            if self._maker_meta is None:
                return

            if self._is_maker_target_reached():
                await self._cancel_active_maker_order()
                return

            maker_leg = self.leg_plan.maker_leg
            taker_leg = self.leg_plan.taker_leg
            maker_book = self._books.get(maker_leg.symbol)
            taker_book = self._books.get(taker_leg.symbol)
            if maker_book is None or taker_book is None:
                return
            if (
                maker_book.best_bid is None
                or maker_book.best_ask is None
                or taker_book.best_bid is None
                or taker_book.best_ask is None
            ):
                return

            proposal = self.quoter.propose_quote(
                maker_book=maker_book,
                taker_book=taker_book,
                maker_side=maker_leg.side,
                maker_meta=self._maker_meta,
            )

            if not proposal.allowed_by_basis or proposal.target_price is None:
                await self._cancel_active_maker_order()
                if self.fsm.state != TaskState.PAUSED_BASIS:
                    await self._transition_to(TaskState.PAUSED_BASIS, proposal.reason)
                return

            if self.fsm.state == TaskState.PAUSED_BASIS:
                await self._transition_to(TaskState.RUNNING, "basis_recovered")

            desired_price = proposal.target_price
            now_ts = self._clock_ms()

            if self._active_maker_order is None:
                slice_qty = self._compute_next_slice_qty_base(desired_price)
                if slice_qty <= Decimal("0"):
                    return
                await self._place_maker_order(desired_price, slice_qty, now_ts)
                return

            if self.quoter.should_requote(
                active_order=self._active_maker_order,
                desired_price=desired_price,
                now_ts_ms=now_ts,
                last_requote_ts_ms=self._last_requote_ts_ms,
            ):
                await self._amend_or_replace_maker_order(desired_price, now_ts)

    async def _place_maker_order(
        self, price: Decimal, qty_base: Decimal, now_ts: int
    ) -> None:
        maker_leg = self.leg_plan.maker_leg
        cl_ord_id = f"mkr{uuid.uuid4().hex[:20]}"
        ord_type = OrderType.POST_ONLY if self.config.quoting.post_only else OrderType.LIMIT
        req = OrderRequest(
            client_order_id=cl_ord_id,
            venue=self.gateway.capabilities.venue,
            symbol=maker_leg.symbol,
            inst_type=maker_leg.inst_type,
            side=maker_leg.side,
            order_type=ord_type,
            qty_base=qty_base,
            price=price,
            margin_mode=maker_leg.margin_mode,
            reduce_only=maker_leg.reduce_only,
            auto_borrow_repay=maker_leg.auto_borrow_repay,
            tag="arbmaker",
        )
        try:
            order_state = await self.gateway.place_order(req)
            self.risk_guard.record_api_success()
            self._last_requote_ts_ms = now_ts
            self.reconciler.track_order(
                client_order_id=order_state.client_order_id or req.client_order_id,
                exchange_order_id=order_state.exchange_order_id,
                symbol=maker_leg.symbol,
                inst_type=maker_leg.inst_type,
                leg_type=maker_leg.leg_type,
                leg_role=LegRole.MAKER,
            )
            if (
                req.client_order_id not in self._terminal_order_ids
                and not order_state.status.is_terminal
            ):
                self._active_maker_order = order_state
        except PostOnlyRejectedError as exc:
            logger.debug(f"Maker Post-Only rejected at {price}: {exc}")
            self._last_requote_ts_ms = now_ts
        except GatewayError as exc:
            await self._handle_api_error(exc)

    async def _amend_or_replace_maker_order(
        self, desired_price: Decimal, now_ts: int
    ) -> None:
        active = self._active_maker_order
        if active is None:
            return
        maker_leg = self.leg_plan.maker_leg

        if self.gateway.capabilities.supports_native_amend:
            amend_req = AmendOrderRequest(
                venue=self.gateway.capabilities.venue,
                symbol=maker_leg.symbol,
                inst_type=maker_leg.inst_type,
                client_order_id=active.client_order_id,
                exchange_order_id=active.exchange_order_id or None,
                new_price=desired_price,
                side=active.side,
            )
            try:
                amended = await self.gateway.amend_order(amend_req)
                self.risk_guard.record_api_success()
                self._last_requote_ts_ms = now_ts
                current = self._active_maker_order
                if (
                    current is None
                    or amended.client_order_id in self._terminal_order_ids
                    or amended.status.is_terminal
                ):
                    self._active_maker_order = None
                else:
                    if current.filled_qty_base > amended.filled_qty_base:
                        amended.filled_qty_base = current.filled_qty_base
                        amended.avg_fill_price = current.avg_fill_price
                        amended.fee_paid = current.fee_paid
                        amended.fee_ccy = current.fee_ccy
                        amended.status = current.status
                    amended.created_ts_ms = min(active.created_ts_ms, current.created_ts_ms)
                    self._active_maker_order = amended
                return
            except PostOnlyRejectedError as exc:
                logger.debug(f"Amend Post-Only rejected at {desired_price}: {exc}")
                self._last_requote_ts_ms = now_ts
                return
            except OrderNotFoundError:
                self._terminal_order_ids.add(active.client_order_id)
                self._active_maker_order = None
                return
            except GatewayError as exc:
                await self._handle_api_error(exc)
                return

        # Non-native amend fallback: cancel and re-place on next cycle
        await self._cancel_active_maker_order()

    async def _cancel_active_maker_order(self) -> None:
        active = self._active_maker_order
        if active is None:
            return
        maker_leg = self.leg_plan.maker_leg
        try:
            await self.gateway.cancel_order(
                maker_leg.symbol,
                maker_leg.inst_type,
                client_order_id=active.client_order_id,
                exchange_order_id=active.exchange_order_id or None,
            )
            self.risk_guard.record_api_success()
            self._terminal_order_ids.add(active.client_order_id)
            self._active_maker_order = None
        except OrderNotFoundError:
            self._terminal_order_ids.add(active.client_order_id)
            self._active_maker_order = None
        except GatewayError as exc:
            await self._handle_api_error(exc)

    async def _evaluate_and_hedge(self, *, is_tail_sweep: bool) -> bool:
        async with self._hedge_lock:
            if self.fsm.is_terminal or self.hedger is None or self._taker_meta is None:
                return False

            ref_price = self._get_ref_price()
            if ref_price is None or ref_price <= Decimal("0"):
                return False

            decision = self.accumulator.evaluate_hedge(
                taker_meta=self._taker_meta,
                mark_or_mid_price=ref_price,
                now_ts_ms=self._clock_ms(),
                is_tail_sweep=is_tail_sweep,
            )
            if not decision.should_hedge or decision.hedge_qty_base <= Decimal("0"):
                return False

            taker_book = self._books.get(self.leg_plan.taker_leg.symbol)
            entered_hedging = False
            if self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
                await self._transition_to(TaskState.HEDGING, decision.reason.value)
                entered_hedging = True

            try:
                taker_order = await self.hedger.execute_hedge(
                    qty_base=decision.hedge_qty_base,
                    taker_book=taker_book,
                )
                self.reconciler.track_order(
                    client_order_id=taker_order.client_order_id,
                    exchange_order_id=taker_order.exchange_order_id,
                    symbol=self.leg_plan.taker_leg.symbol,
                    inst_type=self.leg_plan.taker_leg.inst_type,
                    leg_type=self.leg_plan.taker_leg.leg_type,
                    leg_role=LegRole.TAKER,
                )
                self.risk_guard.record_api_success()
            except LeggingEmergencyError as exc:
                await self._handle_emergency(str(exc))
                return False

            if entered_hedging and self.fsm.state == TaskState.HEDGING:
                await self._transition_to(TaskState.RUNNING, "hedge_dispatched")
            return True

    async def _run_tail_sweep(self) -> None:
        if self._tail_sweep_started or self.fsm.is_terminal:
            return
        self._tail_sweep_started = True

        if self.fsm.state == TaskState.HEDGING:
            await self._transition_to(TaskState.TAIL_SWEEPING, "maker_target_reached")
        elif self.fsm.state in {TaskState.RUNNING, TaskState.PAUSED_BASIS}:
            await self._transition_to(TaskState.TAIL_SWEEPING, "maker_target_reached")

        async with self._quote_lock:
            await self._cancel_active_maker_order()
            with suppress(Exception):
                maker_leg = self.leg_plan.maker_leg
                await self.gateway.cancel_all_orders(maker_leg.symbol, maker_leg.inst_type)

        await self._await_in_flight_hedges(timeout_sec=5.0)
        for _ in range(3):
            if self.fsm.is_terminal:
                return
            dispatched = await self._evaluate_and_hedge(is_tail_sweep=True)
            await self._await_in_flight_hedges(timeout_sec=5.0)
            if not dispatched:
                break

        if not self.fsm.is_terminal and self.fsm.state == TaskState.TAIL_SWEEPING:
            await self._transition_to(TaskState.COMPLETED, "tail_sweep_completed")
            await self._notify(
                "Arbitrage Task Completed",
                (
                    f"Task {self.config.task.task_id} completed. "
                    f"MakerFilled={self.accumulator.gross_maker_filled_base}, "
                    f"NetDelta={self.accumulator.raw_net_delta_base}"
                ),
                AlertSeverity.INFO,
            )
            self._done_event.set()

    async def _await_in_flight_hedges(self, *, timeout_sec: float) -> None:
        deadline = asyncio.get_running_loop().time() + timeout_sec
        while self.accumulator.in_flight_hedge_qty_base > Decimal("0"):
            if asyncio.get_running_loop().time() >= deadline:
                logger.warning(
                    "Timed out waiting for in-flight Taker hedges to settle: "
                    f"{self.accumulator.in_flight_hedge_qty_base}"
                )
                return
            await asyncio.sleep(0.01)

    async def _check_runtime_exposure_guard(self) -> None:
        if self.fsm.is_terminal or self._emergency_triggered:
            return
        ref_price = self._get_ref_price()
        if ref_price is None or ref_price <= Decimal("0"):
            return
        unhedged_notional = abs(self.accumulator.effective_unhedged_signed_base) * ref_price
        verdict = self.risk_guard.check_exposure(unhedged_notional)
        if not verdict.passed and verdict.should_halt:
            await self._handle_emergency(verdict.reason)

    async def _handle_api_error(self, exc: GatewayError) -> None:
        logger.warning(f"Gateway API error in task {self.config.task.task_id}: {exc}")
        verdict = self.risk_guard.record_api_error()
        if not verdict.passed and verdict.should_pause and not self.fsm.is_terminal:
            if self.fsm.state in {TaskState.RUNNING, TaskState.HEDGING, TaskState.PAUSED_BASIS}:
                await self._transition_to(TaskState.PAUSED_RISK, verdict.reason)
                self._risk_recovery_attempts = 0
                self._next_risk_recovery_ts_ms = self._clock_ms() + int(
                    self.risk_recovery_backoff_sec * 1000
                )
                await self._best_effort_cancel_active_maker_unlocked()
                await self._notify(
                    "Arbitrage Paused (API Errors)",
                    f"Task {self.config.task.task_id} paused: {verdict.reason}",
                    AlertSeverity.WARNING,
                )

    async def _best_effort_cancel_active_maker_unlocked(self) -> None:
        """Cancel resting Maker orders directly without acquiring `_quote_lock` or re-entering error handler."""
        maker_leg = self.leg_plan.maker_leg
        active = self._active_maker_order
        if active is not None:
            with suppress(Exception):
                await self.gateway.cancel_order(
                    maker_leg.symbol,
                    maker_leg.inst_type,
                    client_order_id=active.client_order_id,
                    exchange_order_id=active.exchange_order_id or None,
                )
                self._terminal_order_ids.add(active.client_order_id)
                self._active_maker_order = None
        with suppress(Exception):
            await self.gateway.cancel_all_orders(maker_leg.symbol, maker_leg.inst_type)

    async def _attempt_risk_recovery(self) -> None:
        """Probe gateway connectivity & margin health after `PAUSED_RISK` cooldown."""
        if self.fsm.state != TaskState.PAUSED_RISK or self.fsm.is_terminal:
            return
        now_ts = self._clock_ms()
        if now_ts < self._next_risk_recovery_ts_ms:
            return

        self._risk_recovery_attempts += 1
        try:
            health = await self.gateway.get_account_health()
        except Exception as exc:
            logger.warning(
                f"Risk recovery probe {self._risk_recovery_attempts}/"
                f"{self.max_risk_recovery_attempts} failed for {self.config.task.task_id}: {exc}"
            )
            if self._risk_recovery_attempts >= self.max_risk_recovery_attempts:
                await self._handle_emergency(f"risk_recovery_exhausted: {exc}")
            else:
                self._next_risk_recovery_ts_ms = self._clock_ms() + int(
                    self.risk_recovery_backoff_sec * 1000 * self._risk_recovery_attempts
                )
            return

        verdict = self.risk_guard.check_account_health(health)
        if not verdict.passed and verdict.should_halt:
            await self._handle_emergency(verdict.reason)
            return

        self.risk_guard.record_api_success()
        self._risk_recovery_attempts = 0
        await self._transition_to(TaskState.RUNNING, "risk_recovered")
        await self._notify(
            "Arbitrage Resumed",
            f"Task {self.config.task.task_id} recovered from PAUSED_RISK",
            AlertSeverity.INFO,
        )

    async def _run_periodic_checks_if_due(self) -> None:
        """Periodically reconcile positions via REST and check unified account margin ratio."""
        now_ts = self._clock_ms()
        interval_ms = int(self.config.system.reconcile_interval_sec * 1000)
        if now_ts - self._last_periodic_check_ts_ms < interval_ms:
            return
        self._last_periodic_check_ts_ms = now_ts

        try:
            await self.reconciler.reconcile_once()
        except Exception as exc:
            logger.warning(f"Periodic reconcile_once error for {self.config.task.task_id}: {exc}")

        try:
            health = await self.gateway.get_account_health()
        except GatewayError as exc:
            await self._handle_api_error(exc)
            return

        self.risk_guard.record_api_success()
        verdict = self.risk_guard.check_account_health(health)
        if not verdict.passed and verdict.should_halt:
            await self._handle_emergency(verdict.reason)

    async def _handle_emergency(self, reason: str) -> None:
        if self._emergency_triggered or self.fsm.is_terminal:
            return
        self._emergency_triggered = True
        logger.error(f"EMERGENCY UNWIND triggered for {self.config.task.task_id}: {reason}")

        async with self._quote_lock:
            with suppress(Exception):
                await self._cancel_active_maker_order()
                maker_leg = self.leg_plan.maker_leg
                await self.gateway.cancel_all_orders(maker_leg.symbol, maker_leg.inst_type)

        if self.fsm.state == TaskState.PAUSED_BASIS:
            await self._transition_to(TaskState.RUNNING, "prepare_emergency_unwind")
        if self.fsm.state in {
            TaskState.RUNNING,
            TaskState.HEDGING,
            TaskState.PAUSED_RISK,
            TaskState.TAIL_SWEEPING,
        }:
            await self._transition_to(TaskState.EMERGENCY_UNWIND, reason)

        try:
            await self.unwinder.flatten_unhedged_delta(
                maker_leg=self.leg_plan.maker_leg,
                signed_unhedged_base=self.accumulator.raw_net_delta_base,
                auto_unwind=self.config.risk.auto_unwind_on_hedge_fail,
                ref_price=self._get_ref_price(),
            )
        except Exception as exc:
            logger.exception(
                f"EmergencyUnwinder failed while flattening {self.config.task.task_id}: {exc}"
            )

        if not self.fsm.is_terminal:
            await self._transition_to(TaskState.HALTED, reason)

        await self._notify(
            "EMERGENCY HALT",
            f"Task {self.config.task.task_id} halted: {reason}",
            AlertSeverity.CRITICAL,
        )
        self._done_event.set()

    def _get_ref_price(self) -> Decimal | None:
        taker_book = self._books.get(self.leg_plan.taker_leg.symbol)
        maker_book = self._books.get(self.leg_plan.maker_leg.symbol)
        for book in (taker_book, maker_book):
            if book is None:
                continue
            if book.mid_price is not None:
                return book.mid_price
            if book.best_bid is not None:
                return book.best_bid.price
            if book.best_ask is not None:
                return book.best_ask.price
        return None

    def _remaining_maker_base_qty(self, ref_price: Decimal) -> Decimal:
        task = self.config.task
        if task.target_base_qty is not None:
            rem = task.target_base_qty - self.accumulator.gross_maker_filled_base
            return rem if rem > Decimal("0") else Decimal("0")

        target_notional = task.target_notional_usdt or Decimal("0")
        rem_notional = target_notional - self._maker_filled_notional_usdt
        if rem_notional <= Decimal("0") or ref_price <= Decimal("0"):
            return Decimal("0")
        return rem_notional / ref_price

    def _is_maker_target_reached(self) -> bool:
        if self._maker_meta is None:
            return False
        ref_price = self._get_ref_price()
        if ref_price is None or ref_price <= Decimal("0"):
            return False
        rem_base = self._remaining_maker_base_qty(ref_price)
        if rem_base <= Decimal("0"):
            return True
        _, orderable_rem = base_qty_to_exchange_size(
            rem_base, self._maker_meta, strict_min_check=False, ref_price=ref_price
        )
        return orderable_rem <= Decimal("0")

    def _compute_next_slice_qty_base(self, desired_price: Decimal) -> Decimal:
        if self._maker_meta is None or desired_price <= Decimal("0"):
            return Decimal("0")
        rem_base = self._remaining_maker_base_qty(desired_price)
        if rem_base <= Decimal("0"):
            return Decimal("0")
        max_slice_base = self.config.quoting.single_slice_usdt / desired_price
        raw_slice = min(rem_base, max_slice_base)
        _, actual_base = base_qty_to_exchange_size(
            raw_slice, self._maker_meta, strict_min_check=False, ref_price=desired_price
        )
        return actual_base

    async def _transition_to(self, target: TaskState, reason: str) -> None:
        self.fsm.transition_to(target, reason=reason)
        if self.state_store is not None:
            with suppress(Exception):
                await self.state_store.save_task_state(self.config.task.task_id, target)

    async def _notify(self, title: str, message: str, severity: AlertSeverity) -> None:
        with suppress(Exception):
            await self.notifier.send_alert(title=title, message=message, severity=severity)
