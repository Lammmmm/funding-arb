"""Simulation tests for WP-03: ArbitrageExecutionEngine closed-loop execution."""

import asyncio
from dataclasses import replace
from contextlib import suppress
from decimal import Decimal
from pathlib import Path
from typing import Any
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import (
    AppConfig,
    ExchangeConfig,
    HedgingConfig,
    QuotingConfig,
    RiskConfig,
    TaskTargetConfig,
)
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    PricingMode,
    TakerOrderMode,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import (
    GatewayError,
    OrderNotFoundError,
    PermissionDeniedError,
    PreTradeCheckError,
)
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.core.types import (
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FillEvent,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PriceLevel,
)
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities


class SimulatedExchangeGateway(BaseExchangeGateway):
    """
    High-fidelity in-memory exchange simulator supporting:
    - Independent Spot/Margin (`ctVal=1`) and Swap (`ctVal=0.01`) order books
    - Post-Only Maker orders, native `amend_order`, and partial/fragmented WS fills
    - Optional Spot base-asset fee deduction on BUY fills
    - Delayed async Taker fills exercising `in_flight` hedge locking
    - Configurable borrow APR failure & Taker failure injection
    """

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        spot_meta: InstrumentMeta,
        perp_meta: InstrumentMeta,
        initial_spot_book: OrderBookSnapshot,
        initial_perp_book: OrderBookSnapshot,
        spot_buy_base_fee_rate: Decimal = Decimal("0.001"),
        borrow_hourly_rate: Decimal = Decimal("0.000005"),
        taker_fill_delay_sec: float = 0.01,
        fail_taker_orders: int = 0,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self._meta_cache[(spot_meta.symbol, InstrumentType.SPOT)] = spot_meta
        self._meta_cache[(spot_meta.symbol, InstrumentType.MARGIN)] = InstrumentMeta(
            venue=spot_meta.venue,
            symbol=spot_meta.symbol,
            inst_type=InstrumentType.MARGIN,
            base_ccy=spot_meta.base_ccy,
            quote_ccy=spot_meta.quote_ccy,
            tick_size=spot_meta.tick_size,
            lot_size=spot_meta.lot_size,
            min_size=spot_meta.min_size,
            min_notional=spot_meta.min_notional,
            is_contract=False,
            contract_val=Decimal("1"),
        )
        self._meta_cache[(perp_meta.symbol, InstrumentType.PERP)] = perp_meta

        self.books: dict[str, OrderBookSnapshot] = {
            spot_meta.symbol: initial_spot_book,
            perp_meta.symbol: initial_perp_book,
        }
        self.spot_buy_base_fee_rate = spot_buy_base_fee_rate
        self.borrow_hourly_rate = borrow_hourly_rate
        self.taker_fill_delay_sec = taker_fill_delay_sec
        self.fail_taker_orders = fail_taker_orders

        self.placed_orders: list[OrderRequest] = []
        self.amended_orders: list[AmendOrderRequest] = []
        self.canceled_order_ids: list[str] = []
        self.open_orders: dict[str, OrderState] = {}
        self.order_history: dict[str, OrderState] = {}
        self.background_tasks: set[asyncio.Task[None]] = set()
        self._seq = 0
        self.closed = False

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.OKX,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
        )

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        self.closed = True
        for task in list(self.background_tasks):
            if not task.done():
                task.cancel()
        self.background_tasks.clear()

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        return self._meta_cache[(symbol, inst_type)]

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("100000"),
            available_margin_usd=Decimal("80000"),
            maintenance_margin_usd=Decimal("5000"),
            margin_ratio=Decimal("5.0"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        return Decimal("0")

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        return self.books[symbol]

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=Decimal("0.0002"),
            predicted_rate=Decimal("0.0002"),
            next_funding_ts_ms=1700000000000,
        )

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=self.borrow_hourly_rate,
            max_borrowable=Decimal("10"),
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed_orders.append(req)
        self._seq += 1
        ex_id = f"sim_ex_{self._seq}"

        if req.tag == "arbtaker":
            if self.fail_taker_orders > 0:
                self.fail_taker_orders -= 1
                raise GatewayError("Simulated taker rejection", code="50000", retryable=False)

            state = OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=req.venue,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=req.order_type,
                price=req.price,
                qty_base=req.qty_base,
                status=OrderStatus.OPEN,
            )
            self.open_orders[req.client_order_id] = state
            task = asyncio.create_task(self._emit_taker_fill(req, state))
            self.background_tasks.add(task)
            task.add_done_callback(self.background_tasks.discard)
            return state

        if req.order_type == OrderType.MARKET:
            st = OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=req.venue,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=req.order_type,
                price=req.price,
                qty_base=req.qty_base,
                filled_qty_base=req.qty_base,
                status=OrderStatus.FILLED,
            )
            self.order_history[req.client_order_id] = st
            return st

        # Maker order rests as OPEN
        state = OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=ex_id,
            venue=req.venue,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            qty_base=req.qty_base,
            status=OrderStatus.OPEN,
        )
        self.open_orders[req.client_order_id] = state
        return state

    async def _emit_taker_fill(self, req: OrderRequest, state: OrderState) -> None:
        await asyncio.sleep(self.taker_fill_delay_sec)
        book = self.books[req.symbol]
        assert book.best_bid is not None and book.best_ask is not None
        fill_px = book.best_ask.price if req.side == OrderSide.BUY else book.best_bid.price
        self._seq += 1
        fill = FillEvent(
            fill_id=f"sim_fill_{self._seq}",
            client_order_id=req.client_order_id,
            exchange_order_id=state.exchange_order_id,
            venue=req.venue,
            symbol=req.symbol,
            inst_type=req.inst_type,
            leg_type=LegType.PERP if req.inst_type == InstrumentType.PERP else LegType.SPOT,
            leg_role=LegRole.TAKER,
            side=req.side,
            fill_price=fill_px,
            fill_qty_base=req.qty_base,
            fee=fill_px * req.qty_base * Decimal("0.0005"),
            fee_ccy="USDT",
            is_maker=False,
        )
        self.open_orders.pop(req.client_order_id, None)
        filled_state = OrderState(
            client_order_id=state.client_order_id,
            exchange_order_id=state.exchange_order_id,
            venue=state.venue,
            symbol=state.symbol,
            inst_type=state.inst_type,
            side=state.side,
            order_type=state.order_type,
            price=fill_px,
            qty_base=state.qty_base,
            filled_qty_base=state.qty_base,
            avg_fill_price=fill_px,
            status=OrderStatus.FILLED,
        )
        self.order_history[state.client_order_id] = filled_state
        await self.event_bus.publish(fill)
        await self.event_bus.publish(filled_state)

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        self.amended_orders.append(req)
        assert req.client_order_id is not None
        existing = self.open_orders[req.client_order_id]
        updated = OrderState(
            client_order_id=existing.client_order_id,
            exchange_order_id=existing.exchange_order_id,
            venue=existing.venue,
            symbol=existing.symbol,
            inst_type=existing.inst_type,
            side=existing.side,
            order_type=existing.order_type,
            price=req.new_price if req.new_price is not None else existing.price,
            qty_base=req.new_qty_base if req.new_qty_base is not None else existing.qty_base,
            filled_qty_base=existing.filled_qty_base,
            avg_fill_price=existing.avg_fill_price,
            status=existing.status,
            created_ts_ms=existing.created_ts_ms,
        )
        self.open_orders[req.client_order_id] = updated
        return updated

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        if client_order_id and client_order_id in self.open_orders:
            existing = self.open_orders.pop(client_order_id)
            self.order_history[client_order_id] = OrderState(
                client_order_id=existing.client_order_id,
                exchange_order_id=existing.exchange_order_id,
                venue=existing.venue,
                symbol=existing.symbol,
                inst_type=existing.inst_type,
                side=existing.side,
                order_type=existing.order_type,
                price=existing.price,
                qty_base=existing.qty_base,
                filled_qty_base=existing.filled_qty_base,
                avg_fill_price=existing.avg_fill_price,
                fee_paid=existing.fee_paid,
                fee_ccy=existing.fee_ccy,
                status=OrderStatus.CANCELED,
                created_ts_ms=existing.created_ts_ms,
            )
            self.canceled_order_ids.append(client_order_id)
            return True
        return False

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        to_remove = [k for k, v in self.open_orders.items() if v.symbol == symbol]
        for k in to_remove:
            existing = self.open_orders.pop(k)
            self.order_history[k] = OrderState(
                client_order_id=existing.client_order_id,
                exchange_order_id=existing.exchange_order_id,
                venue=existing.venue,
                symbol=existing.symbol,
                inst_type=existing.inst_type,
                side=existing.side,
                order_type=existing.order_type,
                price=existing.price,
                qty_base=existing.qty_base,
                filled_qty_base=existing.filled_qty_base,
                avg_fill_price=existing.avg_fill_price,
                fee_paid=existing.fee_paid,
                fee_ccy=existing.fee_ccy,
                status=OrderStatus.CANCELED,
                created_ts_ms=existing.created_ts_ms,
            )
            self.canceled_order_ids.append(k)
        return len(to_remove)

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        assert client_order_id is not None
        if client_order_id in self.open_orders:
            return self.open_orders[client_order_id]
        if client_order_id in self.order_history:
            return self.order_history[client_order_id]
        raise OrderNotFoundError(f"Order {client_order_id} not found", code="51603")

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        return [o for o in self.open_orders.values() if o.symbol == symbol]

    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        return None

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        return None

    async def push_orderbook(self, book: OrderBookSnapshot) -> None:
        self.books[book.symbol] = book
        await self.event_bus.publish(book)

    async def fill_open_maker_order(
        self,
        fill_qty_base: Decimal,
        *,
        ts_ms: int = 1000,
    ) -> bool:
        maker_orders = [
            o
            for o in self.open_orders.values()
            if o.order_type in {OrderType.POST_ONLY, OrderType.LIMIT}
        ]
        if not maker_orders:
            return False
        order = maker_orders[0]
        actual_fill = min(fill_qty_base, order.remaining_qty_base)
        if actual_fill <= Decimal("0"):
            return False

        self._seq += 1
        fill_px = order.price or Decimal("60000")
        is_spot_buy = (
            order.inst_type == InstrumentType.SPOT and order.side == OrderSide.BUY
        )
        fee = (
            (actual_fill * self.spot_buy_base_fee_rate).quantize(Decimal("0.00000001"))
            if is_spot_buy
            else fill_px * actual_fill * Decimal("0.0002")
        )
        fee_ccy = "BTC" if is_spot_buy else "USDT"

        fill = FillEvent(
            fill_id=f"sim_mkr_fill_{self._seq}",
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            venue=order.venue,
            symbol=order.symbol,
            inst_type=order.inst_type,
            leg_type=LegType.SPOT if order.inst_type != InstrumentType.PERP else LegType.PERP,
            leg_role=LegRole.MAKER,
            side=order.side,
            fill_price=fill_px,
            fill_qty_base=actual_fill,
            fee=fee,
            fee_ccy=fee_ccy,
            is_maker=True,
            ts_ms=ts_ms,
        )

        new_filled = order.filled_qty_base + actual_fill
        new_status = (
            OrderStatus.FILLED
            if new_filled >= order.qty_base
            else OrderStatus.PARTIALLY_FILLED
        )
        updated = OrderState(
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            venue=order.venue,
            symbol=order.symbol,
            inst_type=order.inst_type,
            side=order.side,
            order_type=order.order_type,
            price=order.price,
            qty_base=order.qty_base,
            filled_qty_base=new_filled,
            avg_fill_price=fill_px,
            status=new_status,
            created_ts_ms=order.created_ts_ms,
        )
        if new_status.is_terminal:
            self.open_orders.pop(order.client_order_id, None)
            self.order_history[order.client_order_id] = updated
        else:
            self.open_orders[order.client_order_id] = updated

        await self.event_bus.publish(fill)
        await self.event_bus.publish(updated)
        return True


def _make_config(
    *,
    direction: ArbDirection,
    action: ArbAction = ArbAction.OPEN,
    target_notional_usdt: Decimal = Decimal("20000"),
    hedge_threshold_usdt: Decimal = Decimal("500"),
    min_acceptable_basis_bps: Decimal = Decimal("-2.0"),
    max_unhedged_sec: float = 12.0,
    adverse_move_bps: Decimal = Decimal("12.0"),
) -> AppConfig:
    return AppConfig(
        exchange=ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3),
        task=TaskTargetConfig(
            task_id=f"sim-{direction.value}-{action.value}",
            symbol_base="BTC",
            symbol_quote="USDT",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=direction,
            action=action,
            target_notional_usdt=target_notional_usdt,
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(
            pricing_mode=PricingMode.INSIDE_SPREAD,
            post_only=True,
            single_slice_usdt=Decimal("1000"),
            requote_tolerance_bps=Decimal("1.0"),
            min_requote_interval_ms=50,
            max_order_age_sec=30.0,
            min_acceptable_basis_bps=min_acceptable_basis_bps,
        ),
        hedging=HedgingConfig(
            hedge_threshold_usdt=hedge_threshold_usdt,
            max_unhedged_sec=max_unhedged_sec,
            adverse_move_bps=adverse_move_bps,
            taker_order_type=TakerOrderMode.MARKET,
            max_hedge_retries=2,
            retry_backoff_ms=20,
            compensate_base_fee=True,
        ),
        risk=RiskConfig(
            hard_max_unhedged_usdt=Decimal("2500"),
            min_margin_ratio=Decimal("1.50"),
            max_borrow_apr_pct=Decimal("15.0"),
            auto_unwind_on_hedge_fail=True,
        ),
    )


def _book(symbol: str, bid: str, ask: str) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol=symbol,
        bids=(PriceLevel(Decimal(bid), Decimal("5")),),
        asks=(PriceLevel(Decimal(ask), Decimal("5")),),
    )


def test_engine_checks_exchange_currency_before_trading(
    okx_btc_spot_meta: InstrumentMeta, okx_btc_perp_meta: InstrumentMeta
) -> None:
    cfg = _make_config(direction=ArbDirection.POSITIVE)
    bus = AsyncEventBus()
    gw = SimulatedExchangeGateway(
        cfg.exchange, ExchangeCredentials("k", "s", "p", simulated=True), bus,
        spot_meta=okx_btc_spot_meta, perp_meta=replace(okx_btc_perp_meta, base_ccy="ETH"),
        initial_spot_book=_book("BTC-USDT", "60000", "60001"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010", "60011"),
    )
    engine = ArbitrageExecutionEngine(cfg, gw, bus)
    with pytest.raises(PreTradeCheckError, match="metadata mismatch"):
        asyncio.run(engine.start())
    assert engine.fsm.state == TaskState.HALTED
    assert not gw.placed_orders


def test_engine_positive_open_20000_usdt_simulation(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Simulate full 20,000 USDT POSITIVE + OPEN arbitrage:
    - Fragmented partial Maker fills + BTC base-fee deduction compensation
    - Orderbook move triggering native amend_order
    - Temporary basis deterioration -> PAUSED_BASIS (cancels Maker) -> recovery
    - Taker in-flight lock preventing duplicate market hedges
    - Final net delta strictly < 1 swap contract (0.01 BTC)
    """
    cfg = _make_config(direction=ArbDirection.POSITIVE, min_acceptable_basis_bps=Decimal("-2.0"))
    bus = AsyncEventBus()
    now_clock = [1_000_000]
    gw = SimulatedExchangeGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    engine = ArbitrageExecutionEngine(
        cfg,
        gw,
        bus,
        tick_interval_sec=0.02,
        clock_ms=lambda: now_clock[0],
    )

    async def _drive_market() -> None:
        # Wait until RUNNING and first Maker slice placed
        for _ in range(50):
            if engine.fsm.state == TaskState.RUNNING and gw.open_orders:
                break
            await asyncio.sleep(0.01)

        # 1. Move Spot book up by ~3.3 bps -> triggers amend_order
        now_clock[0] += 200
        await gw.push_orderbook(_book("BTC-USDT", "60020.0", "60022.0"))
        await gw.push_orderbook(_book("BTC-USDT-SWAP", "60030.0", "60032.0"))
        await asyncio.sleep(0.02)

        # 2. Deteriorate basis (Perp drops well below Spot) -> PAUSED_BASIS + cancel Maker
        await gw.push_orderbook(_book("BTC-USDT-SWAP", "59900.0", "59902.0"))
        for _ in range(30):
            if engine.fsm.state == TaskState.PAUSED_BASIS:
                break
            await asyncio.sleep(0.01)
        assert engine.fsm.state == TaskState.PAUSED_BASIS
        assert len(gw.open_orders) == 0

        # 3. Restore favorable basis -> RUNNING & re-quote
        now_clock[0] += 200
        await gw.push_orderbook(_book("BTC-USDT-SWAP", "60030.0", "60032.0"))
        for _ in range(30):
            if engine.fsm.state == TaskState.RUNNING and gw.open_orders:
                break
            await asyncio.sleep(0.01)

        # 4. Feed fragmented fills until settled; a sub-minimum target remainder remains incomplete.
        max_unhedged_seen = Decimal("0")
        steps = 0
        while not engine.fsm.is_terminal and steps < 250:
            steps += 1
            now_clock[0] += 100
            chunk = Decimal("0.0045") if steps % 2 == 1 else Decimal("0.0085")
            await gw.fill_open_maker_order(chunk, ts_ms=now_clock[0])
            unhedged_notional = abs(engine.accumulator.effective_unhedged_signed_base) * Decimal("60020")
            if unhedged_notional > max_unhedged_seen:
                max_unhedged_seen = unhedged_notional
            await asyncio.sleep(0.015)

        assert max_unhedged_seen <= cfg.risk.hard_max_unhedged_usdt

    async def _run() -> None:
        await asyncio.gather(engine.start(), _drive_market())

    asyncio.run(_run())

    assert engine.fsm.state == TaskState.HALTED
    assert not cfg.task.is_target_filled(engine.accumulator.gross_maker_filled_base,
                                         engine.accumulator.maker_filled_notional_usdt)
    assert "最小下单" in engine.last_state_reason
    states_visited = [rec.to_state for rec in engine.fsm.history]
    assert TaskState.PAUSED_BASIS in states_visited
    assert TaskState.HEDGING in states_visited
    assert TaskState.TAIL_SWEEPING in states_visited
    assert TaskState.COMPLETED not in states_visited
    assert len(gw.amended_orders) >= 1
    assert abs(engine.accumulator.raw_net_delta_base) < okx_btc_perp_meta.contract_val
    assert engine.accumulator.in_flight_hedge_qty_base == Decimal("0")


def test_engine_negative_open_20000_usdt_simulation(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Simulate full 20,000 USDT NEGATIVE + OPEN arbitrage:
    - Maker: MARGIN SELL (`auto_borrow_repay=True`)
    - Taker: PERP BUY
    - Final net delta strictly < 1 swap contract (0.01 BTC)
    """
    cfg = _make_config(direction=ArbDirection.NEGATIVE, min_acceptable_basis_bps=Decimal("-2.0"))
    bus = AsyncEventBus()
    now_clock = [2_000_000]
    gw = SimulatedExchangeGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        # Negative open basis = (spot_sell_px - perp_ask) / perp_ask * 1e4 > 0
        initial_spot_book=_book("BTC-USDT", "60015.0", "60018.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60000.0", "60002.0"),
    )
    engine = ArbitrageExecutionEngine(
        cfg,
        gw,
        bus,
        tick_interval_sec=0.02,
        clock_ms=lambda: now_clock[0],
    )

    async def _drive_market() -> None:
        for _ in range(50):
            if engine.fsm.state == TaskState.RUNNING and gw.open_orders:
                break
            await asyncio.sleep(0.01)

        steps = 0
        while not engine.fsm.is_terminal and steps < 250:
            steps += 1
            now_clock[0] += 100
            await gw.fill_open_maker_order(Decimal("0.007"), ts_ms=now_clock[0])
            await asyncio.sleep(0.015)

    async def _run() -> None:
        await asyncio.gather(engine.start(), _drive_market())

    asyncio.run(_run())

    assert engine.fsm.state == TaskState.HALTED
    assert not cfg.task.is_target_filled(engine.accumulator.gross_maker_filled_base,
                                         engine.accumulator.maker_filled_notional_usdt)
    assert "最小下单" in engine.last_state_reason
    maker_reqs = [r for r in gw.placed_orders if r.tag == "arbmaker"]
    taker_reqs = [r for r in gw.placed_orders if r.tag == "arbtaker"]
    assert maker_reqs and all(
        r.inst_type == InstrumentType.MARGIN and r.side == OrderSide.SELL and r.auto_borrow_repay
        for r in maker_reqs
    )
    assert taker_reqs and all(
        r.inst_type == InstrumentType.PERP and r.side == OrderSide.BUY for r in taker_reqs
    )
    assert abs(engine.accumulator.raw_net_delta_base) < okx_btc_perp_meta.contract_val


def test_engine_timeout_and_adverse_move_hedge_triggers(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """Verify 200ms timer triggers MAX_DURATION_TIMEOUT and orderbook drift triggers ADVERSE_PRICE_MOVE."""
    # 1. Timeout trigger test (high notional threshold so only timeout triggers)
    cfg_timeout = _make_config(
        direction=ArbDirection.POSITIVE,
        target_notional_usdt=Decimal("5000"),
        hedge_threshold_usdt=Decimal("2000"),
        max_unhedged_sec=5.0,
    )
    bus1 = AsyncEventBus()
    clock1 = [100_000]
    gw1 = SimulatedExchangeGateway(
        cfg_timeout.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus1,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    eng1 = ArbitrageExecutionEngine(
        cfg_timeout, gw1, bus1, tick_interval_sec=0.02, clock_ms=lambda: clock1[0]
    )

    async def _run_timeout() -> None:
        task = asyncio.create_task(eng1.start())
        for _ in range(40):
            if eng1.fsm.state == TaskState.RUNNING and gw1.open_orders:
                break
            await asyncio.sleep(0.01)

        # Fill 0.015 BTC (net ~0.014985 BTC >= 1 perp contract, ~$900 < $2000 threshold)
        await gw1.fill_open_maker_order(Decimal("0.015"), ts_ms=clock1[0])
        await asyncio.sleep(0.03)
        assert not any(r.tag == "arbtaker" for r in gw1.placed_orders)

        # Advance virtual clock past max_unhedged_sec (5s) -> tick timer hedges!
        clock1[0] += 6000
        for _ in range(40):
            if any(r.tag == "arbtaker" for r in gw1.placed_orders):
                break
            await asyncio.sleep(0.02)

        assert any(r.tag == "arbtaker" for r in gw1.placed_orders)
        await eng1.stop_gracefully("test_done")
        await task

    asyncio.run(_run_timeout())

    # 2. Adverse price drift trigger test
    cfg_adv = _make_config(
        direction=ArbDirection.POSITIVE,
        target_notional_usdt=Decimal("5000"),
        hedge_threshold_usdt=Decimal("2000"),
        max_unhedged_sec=60.0,
        adverse_move_bps=Decimal("10.0"),
    )
    bus2 = AsyncEventBus()
    clock2 = [200_000]
    gw2 = SimulatedExchangeGateway(
        cfg_adv.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus2,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    eng2 = ArbitrageExecutionEngine(
        cfg_adv, gw2, bus2, tick_interval_sec=0.05, clock_ms=lambda: clock2[0]
    )

    async def _run_adverse() -> None:
        task = asyncio.create_task(eng2.start())
        for _ in range(40):
            if eng2.fsm.state == TaskState.RUNNING and gw2.open_orders:
                break
            await asyncio.sleep(0.01)

        await gw2.fill_open_maker_order(Decimal("0.015"), ts_ms=clock2[0])
        assert not any(r.tag == "arbtaker" for r in gw2.placed_orders)

        # Price drops 20 bps -> adverse move for unhedged LONG -> immediate Taker hedge on book update
        await gw2.push_orderbook(_book("BTC-USDT-SWAP", "59880.0", "59882.0"))
        assert any(r.tag == "arbtaker" for r in gw2.placed_orders)
        await eng2.stop_gracefully("test_done")
        await task

    asyncio.run(_run_adverse())


def test_engine_pretrade_failure_and_emergency_unwind(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """Verify PreTradeCheckError halts cleanly and Taker LeggingEmergencyError triggers EMERGENCY_UNWIND."""
    # 1. Pre-trade borrow rate rejection on NEGATIVE + OPEN
    cfg_neg = _make_config(direction=ArbDirection.NEGATIVE)
    bus1 = AsyncEventBus()
    gw1 = SimulatedExchangeGateway(
        cfg_neg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus1,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60015.0", "60018.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60000.0", "60002.0"),
        borrow_hourly_rate=Decimal("0.0001"),  # 87.6% APR > 15% max_borrow_apr_pct
    )
    eng1 = ArbitrageExecutionEngine(cfg_neg, gw1, bus1, tick_interval_sec=0.02)

    async def _run_precheck_fail() -> None:
        with pytest.raises(PreTradeCheckError, match="borrow APR"):
            await eng1.start()

    asyncio.run(_run_precheck_fail())
    assert eng1.fsm.state == TaskState.HALTED
    assert gw1.closed

    # 2. Taker continuous rejection -> LeggingEmergencyError -> EMERGENCY_UNWIND -> HALTED
    cfg_pos = _make_config(direction=ArbDirection.POSITIVE)
    bus2 = AsyncEventBus()
    gw2 = SimulatedExchangeGateway(
        cfg_pos.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus2,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
        fail_taker_orders=10,
    )
    eng2 = ArbitrageExecutionEngine(cfg_pos, gw2, bus2, tick_interval_sec=0.02)

    async def _drive_emergency() -> None:
        for _ in range(40):
            if eng2.fsm.state == TaskState.RUNNING and gw2.open_orders:
                break
            await asyncio.sleep(0.01)
        # Fill 0.015 BTC (net > 0.01 BTC, ~$900 >= $500) -> Taker fails -> EMERGENCY_UNWIND -> HALTED
        await gw2.fill_open_maker_order(Decimal("0.015"), ts_ms=1000)

    async def _run_emergency() -> None:
        await asyncio.wait_for(asyncio.gather(eng2.start(), _drive_emergency()), timeout=5.0)

    asyncio.run(_run_emergency())
    assert eng2.fsm.state == TaskState.HALTED
    states = [r.to_state for r in eng2.fsm.history]
    assert TaskState.EMERGENCY_UNWIND in states
    assert len(gw2.open_orders) == 0


def test_engine_amend_preserves_ws_fill_and_paused_risk_recovery_or_halt(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Verify:
    1. `_amend_or_replace_maker_order` never overwrites WS-updated `filled_qty_base` with 0.
    2. Entering `PAUSED_RISK` cancels resting Maker orders and either recovers to `RUNNING`
       when health check succeeds or exits cleanly via `EMERGENCY_UNWIND -> HALTED`.
    """

    class AmendRaceAndErrorGateway(SimulatedExchangeGateway):
        def __init__(self, *args: object, **kwargs: object) -> None:
            super().__init__(*args, **kwargs)  # type: ignore[arg-type]
            self.fail_health_probes = 0
            self.fail_next_amends = 0

        async def get_account_health(self) -> AccountHealth:
            if self.fail_health_probes > 0:
                self.fail_health_probes -= 1
                raise GatewayError("Simulated network outage", code="50001", retryable=True)
            return await super().get_account_health()

        async def amend_order(self, req: AmendOrderRequest) -> OrderState:
            if self.fail_next_amends > 0:
                self.fail_next_amends -= 1
                raise GatewayError("Simulated amend failure", code="50001", retryable=True)
            # Simulate a WS partial fill arriving during the amend HTTP roundtrip
            await self.fill_open_maker_order(Decimal("0.004"), ts_ms=5000)
            existing = self.open_orders[req.client_order_id or ""]
            # Return a stale-looking response (filled_qty_base=0) just like REST amend ack
            return OrderState(
                client_order_id=existing.client_order_id,
                exchange_order_id=existing.exchange_order_id,
                venue=existing.venue,
                symbol=existing.symbol,
                inst_type=existing.inst_type,
                side=existing.side,
                order_type=existing.order_type,
                price=req.new_price,
                qty_base=existing.qty_base,
                filled_qty_base=Decimal("0"),
                status=OrderStatus.OPEN,
                created_ts_ms=99999999,
            )

    # Case 1: Amend preserves WS fill + PAUSED_RISK cancels Maker order and recovers to RUNNING
    cfg1 = _make_config(direction=ArbDirection.POSITIVE)
    cfg1 = cfg1.model_copy(
        update={
            "risk": cfg1.risk.model_copy(update={"max_consecutive_api_errors": 2}),
        }
    )
    bus1 = AsyncEventBus()
    clock1 = [100_000]
    gw1 = AmendRaceAndErrorGateway(
        cfg1.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus1,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    eng1 = ArbitrageExecutionEngine(
        cfg1,
        gw1,
        bus1,
        tick_interval_sec=0.02,
        clock_ms=lambda: clock1[0],
        risk_recovery_backoff_sec=0.05,
        max_risk_recovery_attempts=2,
    )

    async def _run_case1() -> None:
        task = asyncio.create_task(eng1.start())
        for _ in range(40):
            if eng1.fsm.state == TaskState.RUNNING and gw1.open_orders:
                break
            await asyncio.sleep(0.01)

        orig_created_ts = eng1._active_maker_order.created_ts_ms  # type: ignore[union-attr]
        # Trigger amend -> WS fills 0.004 mid-flight, stale amend response has filled=0
        clock1[0] += 200
        await gw1.push_orderbook(_book("BTC-USDT", "60020.0", "60022.0"))
        await gw1.push_orderbook(_book("BTC-USDT-SWAP", "60030.0", "60032.0"))
        await asyncio.sleep(0.02)
        assert eng1._active_maker_order is not None
        assert eng1._active_maker_order.filled_qty_base == Decimal("0.004")
        assert eng1._active_maker_order.created_ts_ms == orig_created_ts

        # Inject 2 consecutive amend API errors -> enters PAUSED_RISK & cancels Maker order!
        gw1.fail_next_amends = 2
        clock1[0] += 200
        await gw1.push_orderbook(_book("BTC-USDT-SWAP", "60050.0", "60052.0"))
        await gw1.push_orderbook(_book("BTC-USDT", "60040.0", "60042.0"))
        clock1[0] += 200
        await gw1.push_orderbook(_book("BTC-USDT-SWAP", "60070.0", "60072.0"))
        await gw1.push_orderbook(_book("BTC-USDT", "60060.0", "60062.0"))
        assert eng1.fsm.state == TaskState.PAUSED_RISK
        assert len(gw1.open_orders) == 0

        # Advance virtual clock past recovery backoff -> health probe succeeds -> RUNNING!
        clock1[0] += 500
        for _ in range(40):
            if eng1.fsm.state == TaskState.RUNNING:
                break
            await asyncio.sleep(0.015)
        assert eng1.fsm.state == TaskState.RUNNING
        await eng1.stop_gracefully("test_done")
        await task

    asyncio.run(_run_case1())

    # Case 2: PAUSED_RISK exhausts recovery probes -> EMERGENCY_UNWIND -> HALTED
    cfg2 = _make_config(direction=ArbDirection.POSITIVE)
    cfg2 = cfg2.model_copy(
        update={
            "risk": cfg2.risk.model_copy(update={"max_consecutive_api_errors": 1}),
        }
    )
    bus2 = AsyncEventBus()
    clock2 = [200_000]
    gw2 = AmendRaceAndErrorGateway(
        cfg2.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus2,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    eng2 = ArbitrageExecutionEngine(
        cfg2,
        gw2,
        bus2,
        tick_interval_sec=0.02,
        clock_ms=lambda: clock2[0],
        risk_recovery_backoff_sec=0.02,
        max_risk_recovery_attempts=2,
    )

    async def _run_case2() -> None:
        task = asyncio.create_task(eng2.start())
        for _ in range(40):
            if eng2.fsm.state == TaskState.RUNNING and gw2.open_orders:
                break
            await asyncio.sleep(0.01)

        gw2.fail_next_amends = 1
        gw2.fail_health_probes = 5
        clock2[0] += 200
        await gw2.push_orderbook(_book("BTC-USDT-SWAP", "60030.0", "60032.0"))
        await gw2.push_orderbook(_book("BTC-USDT", "60020.0", "60022.0"))
        assert eng2.fsm.state == TaskState.PAUSED_RISK

        for _ in range(40):
            clock2[0] += 200
            if eng2.fsm.state == TaskState.HALTED:
                break
            await asyncio.sleep(0.015)

        assert eng2.fsm.state == TaskState.HALTED
        assert TaskState.EMERGENCY_UNWIND in [r.to_state for r in eng2.fsm.history]
        await asyncio.wait_for(task, timeout=2.0)

    asyncio.run(_run_case2())


def test_engine_crash_recovery_prevents_rerun_and_resumes_with_baseline_calibration(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
    tmp_path: Path,
) -> None:
    """
    Verify WP-05 <-> Engine crash recovery integration:
    1. Refuses to re-run a task already saved as `COMPLETED`.
    2. On resuming an interrupted task: cancels orphan Maker orders, replays historical
       fills into `accumulator` + `_maker_filled_notional_usdt` + `reconciler`, calibrates
       baseline so pre-crash unhedged delta is preserved, and finishes remaining target cleanly.
    """
    from funding_arb.core.enums import OrderPurpose
    from funding_arb.core.types import PersistedOrderRecord
    from funding_arb.storage.state_store import SqliteStateStore

    class PositionTrackingSimGateway(SimulatedExchangeGateway):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.spot_net_pos = Decimal("0")
            self.perp_net_pos = Decimal("0")

        async def get_net_position_base(
            self, symbol: str, inst_type: InstrumentType
        ) -> Decimal:
            return self.perp_net_pos if inst_type == InstrumentType.PERP else self.spot_net_pos

    db_path = tmp_path / "recovery.sqlite3"
    cfg = _make_config(direction=ArbDirection.POSITIVE, target_notional_usdt=Decimal("2000"))

    # 1. Completed task guard
    async def _test_completed_guard() -> None:
        store = SqliteStateStore(db_path)
        await store.initialize()
        await store.save_task_state(cfg.task.task_id, TaskState.COMPLETED, "{}")

        bus = AsyncEventBus()
        gw = PositionTrackingSimGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=True),
            bus,
            spot_meta=okx_btc_spot_meta,
            perp_meta=okx_btc_perp_meta,
            initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
            initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
        )
        eng = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store, tick_interval_sec=0.02)
        with pytest.raises(PreTradeCheckError, match="already COMPLETED"):
            await eng.start()
        assert len(gw.placed_orders) == 0
        assert await store.load_task_state(cfg.task.task_id) == (TaskState.COMPLETED, "{}")
        await store.close()

    asyncio.run(_test_completed_guard())

    # 2. Resume interrupted task with pre-crash fills + orphan Maker order
    db_resume = tmp_path / "resume.sqlite3"

    async def _test_resume() -> None:
        store = SqliteStateStore(db_resume)
        await store.initialize()
        await store.save_task_baseline(
            cfg.task.task_id,
            venue=cfg.exchange.venue,
            spot_symbol=cfg.task.spot_symbol,
            perp_symbol=cfg.task.perp_symbol,
            direction=cfg.task.direction,
            action=cfg.task.action,
            maker_leg=cfg.task.maker_leg,
            baseline_spot_base=Decimal("0"),
            baseline_perp_base=Decimal("0"),
            captured_ts_ms=900,
        )
        await store.save_task_state(cfg.task.task_id, TaskState.RUNNING, "{}")
        orphan_order = OrderState(
            client_order_id="orphan_mkr_1",
            exchange_order_id="orphan_ex_1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("59990.0"),
            qty_base=Decimal("0.01"),
            status=OrderStatus.OPEN,
        )
        await store.save_order_record(
            PersistedOrderRecord(
                task_id=cfg.task.task_id,
                order=orphan_order,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                purpose=OrderPurpose.MAKER,
            )
        )
        # Pre-crash: Maker bought 0.015 BTC @ 60000 ($900), fee=0.000015 BTC -> net +0.014985
        # Taker hedged 0.01 BTC -> perp -0.01 -> pre-crash unhedged = +0.004985 BTC
        await store.save_fill(
            cfg.task.task_id,
            FillEvent(
                fill_id="pre_mkr_1",
                client_order_id="old_mkr_1",
                exchange_order_id="old_ex_1",
                venue=VenueId.OKX,
                symbol="BTC-USDT",
                inst_type=InstrumentType.SPOT,
                leg_type=LegType.SPOT,
                leg_role=LegRole.MAKER,
                side=OrderSide.BUY,
                fill_price=Decimal("60000"),
                fill_qty_base=Decimal("0.015"),
                fee=Decimal("0.000015"),
                fee_ccy="BTC",
                is_maker=True,
                ts_ms=1000,
            ),
        )
        await store.save_fill(
            cfg.task.task_id,
            FillEvent(
                fill_id="pre_tkr_1",
                client_order_id="old_tkr_1",
                exchange_order_id="old_ex_2",
                venue=VenueId.OKX,
                symbol="BTC-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                leg_type=LegType.PERP,
                leg_role=LegRole.TAKER,
                side=OrderSide.SELL,
                fill_price=Decimal("60010"),
                fill_qty_base=Decimal("0.01"),
                fee=Decimal("0.3"),
                fee_ccy="USDT",
                is_maker=False,
                ts_ms=1100,
            ),
        )

        bus = AsyncEventBus()
        gw = PositionTrackingSimGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=True),
            bus,
            spot_meta=okx_btc_spot_meta,
            perp_meta=okx_btc_perp_meta,
            initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
            initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
        )
        # Pre-existing exchange balances & orphan Maker order from before crash
        gw.spot_net_pos = Decimal("0.014985")
        gw.perp_net_pos = Decimal("-0.01")
        gw.open_orders["orphan_mkr_1"] = OrderState(
            client_order_id="orphan_mkr_1",
            exchange_order_id="orphan_ex_1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("59990.0"),
            qty_base=Decimal("0.01"),
            status=OrderStatus.OPEN,
        )

        eng = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store, tick_interval_sec=0.02)

        async def _drive() -> None:
            for _ in range(50):
                if eng.fsm.state == TaskState.RUNNING and gw.open_orders:
                    break
                await asyncio.sleep(0.01)

            assert "orphan_mkr_1" in gw.canceled_order_ids
            assert eng._maker_filled_notional_usdt == Decimal("900")
            assert eng.accumulator.raw_net_delta_base == Decimal("0.004985")
            # Reconciler baseline calibrated so report matches with zero drift
            report = await eng.reconciler.reconcile_once()
            assert not report.has_unresolved_drift
            assert report.discrepancy_base == Decimal("0")

            # Execute the remaining $1100 target until only an untradeable remainder remains.
            steps = 0
            while not eng.fsm.is_terminal and steps < 40:
                steps += 1
                await gw.fill_open_maker_order(Decimal("0.01"), ts_ms=2000 + steps * 50)
                await asyncio.sleep(0.015)

        await asyncio.wait_for(asyncio.gather(eng.start(), _drive()), timeout=5.0)
        assert eng.fsm.state == TaskState.HALTED
        assert "最小下单" in eng.last_state_reason
        assert abs(eng.accumulator.raw_net_delta_base) < okx_btc_perp_meta.contract_val
        assert await store.load_task_state(cfg.task.task_id) is not None
        loaded = await store.load_task_state(cfg.task.task_id)
        assert loaded is not None and loaded[0] == TaskState.HALTED
        await store.close()

    asyncio.run(_test_resume())


def test_engine_cancelled_error_triggers_shielded_graceful_cancel_and_hedge(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Verify Ctrl+C / `asyncio.CancelledError` during execution:
    - Cancels resting Maker order (`open_orders` emptied)
    - Hedges remaining orderable exposure (`>= 1 contract`) before closing
    - Transitions FSM to `HALTED` and closes gateway cleanly
    """
    cfg = _make_config(
        direction=ArbDirection.POSITIVE,
        target_notional_usdt=Decimal("10000"),
        hedge_threshold_usdt=Decimal("2000"),  # Keep 0.015 BTC unhedged until shutdown
    )
    bus = AsyncEventBus()
    gw = SimulatedExchangeGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    eng = ArbitrageExecutionEngine(
        cfg, gw, bus, tick_interval_sec=0.05, clock_ms=lambda: 1000
    )

    async def _run() -> None:
        task = asyncio.create_task(eng.start())
        for _ in range(40):
            if eng.fsm.state == TaskState.RUNNING and gw.open_orders:
                break
            await asyncio.sleep(0.01)

        # Partially fill 0.015 BTC ($900 < $2000 threshold, leaving rest of slice open on book)
        await gw.fill_open_maker_order(Decimal("0.015"), ts_ms=1000)
        assert len(gw.open_orders) == 1
        assert not any(r.tag == "arbtaker" for r in gw.placed_orders)

        # Simulate Ctrl+C cancellation
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(_run())

    assert eng.fsm.state == TaskState.HALTED
    assert gw.closed
    assert len(gw.open_orders) == 0
    assert len(gw.canceled_order_ids) >= 1
    assert any(r.tag == "arbtaker" for r in gw.placed_orders)
    assert abs(eng.accumulator.raw_net_delta_base) < okx_btc_perp_meta.contract_val


def test_cli_run_handles_keyboard_interrupt_gracefully(monkeypatch: Any) -> None:
    from click.testing import CliRunner
    import funding_arb.cli as cli_mod

    class FakeStore:
        def __init__(self, _path: str) -> None:
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    class InterruptEngine:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        async def start(self) -> None:
            raise KeyboardInterrupt

    fake_store_holder: list[FakeStore] = []

    def _make_store(path: str) -> FakeStore:
        st = FakeStore(path)
        fake_store_holder.append(st)
        return st

    monkeypatch.setenv("OKX_SIMULATED", "1")
    monkeypatch.setattr(cli_mod, "SqliteStateStore", _make_store)
    monkeypatch.setattr(cli_mod, "ArbitrageExecutionEngine", InterruptEngine)
    monkeypatch.setattr(cli_mod, "create_gateway", lambda *_a, **_kw: object())

    root = Path(__file__).resolve().parents[1]
    runner = CliRunner()
    res = runner.invoke(
        cli_mod.main,
        ["run", "-c", str(root / "configs" / "okx_arb.example.yaml")],
    )
    assert res.exit_code == 0, res.output
    assert "stopped gracefully" in res.output.lower()
    assert fake_store_holder and fake_store_holder[0].closed


def test_engine_permission_denied_halts_immediately_without_retry_loop(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
    tmp_path: Path,
) -> None:
    """PermissionDeniedError (e.g. OKX 50124) must circuit-break to HALTED on first rejection."""
    import json

    class PermissionDeniedGateway(SimulatedExchangeGateway):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.place_attempts = 0

        async def place_order(self, req: OrderRequest) -> OrderState:
            self.place_attempts += 1
            raise PermissionDeniedError(
                "OKX API error [50124]: This API Key does not have trading permission for the market",
                code="50124",
            )

    cfg = _make_config(
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.OPEN,
    )
    cfg = cfg.model_copy(
        update={
            "system": cfg.system.model_copy(
                update={"state_db_path": str(tmp_path / "perm_halt.sqlite3")}
            ),
        }
    )
    bus = AsyncEventBus()
    gw = PermissionDeniedGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "59990.0", "59992.0"),
    )
    store = SqliteStateStore(tmp_path / "perm_halt.sqlite3")
    eng = ArbitrageExecutionEngine(
        cfg,
        gw,
        bus,
        state_store=store,
        tick_interval_sec=0.02,
        risk_recovery_backoff_sec=0.02,
    )

    async def _run() -> None:
        await asyncio.wait_for(eng.start(), timeout=2.0)
        rec = await store.load_task_record(cfg.task.task_id)
        await store.close()
        assert rec is not None
        assert rec.state == TaskState.HALTED
        meta = json.loads(rec.metadata_json)
        assert "50124" in meta["halt_reason"]
        assert "50124" in meta["last_error"]

    asyncio.run(_run())
    assert gw.place_attempts == 1
    assert eng.fsm.state == TaskState.HALTED
    assert eng.last_error is not None and "50124" in eng.last_error
    assert TaskState.PAUSED_RISK not in [t.to_state for t in eng.fsm.history]


def test_engine_repeated_api_pause_cycles_escalate_to_halt(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """Repeated PAUSED_RISK -> RUNNING loops from persistent write errors must escalate to HALTED."""

    class PersistentWriteFailGateway(SimulatedExchangeGateway):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.place_attempts = 0

        async def place_order(self, req: OrderRequest) -> OrderState:
            self.place_attempts += 1
            raise GatewayError("OKX API error [51000]: Persistent order reject", code="51000", retryable=False)

    cfg = _make_config(direction=ArbDirection.POSITIVE)
    cfg = cfg.model_copy(
        update={
            "risk": cfg.risk.model_copy(update={"max_consecutive_api_errors": 2}),
        }
    )
    bus = AsyncEventBus()
    clock = [100_000]
    gw = PersistentWriteFailGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    eng = ArbitrageExecutionEngine(
        cfg,
        gw,
        bus,
        tick_interval_sec=0.01,
        clock_ms=lambda: clock[0],
        risk_recovery_backoff_sec=0.02,
        max_consecutive_api_pause_cycles=2,
    )

    async def _run() -> None:
        task = asyncio.create_task(eng.start())
        for _ in range(100):
            clock[0] += 50
            if eng.fsm.state == TaskState.HALTED:
                break
            await asyncio.sleep(0.01)
        await asyncio.wait_for(task, timeout=2.0)

    asyncio.run(_run())
    assert eng.fsm.state == TaskState.HALTED
    assert TaskState.PAUSED_RISK in [t.to_state for t in eng.fsm.history]
    assert gw.place_attempts == 4
    assert eng.last_error is not None and "51000" in eng.last_error


def test_engine_okx_51503_on_amend_reconciles_instead_of_pausing(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """OrderNotFoundError (51503) when amending an already-filled Maker order reconciles cleanly."""

    class Amend51503FilledGateway(SimulatedExchangeGateway):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            self.amend_raised_51503 = False

        async def amend_order(self, req: AmendOrderRequest) -> OrderState:
            if not self.amend_raised_51503:
                self.amend_raised_51503 = True
                await self.fill_open_maker_order(Decimal("1"), ts_ms=5000)
                raise OrderNotFoundError(
                    "OKX API error [51503]: Your order has already been filled or canceled.",
                    code="51503",
                )
            return await super().amend_order(req)

    cfg = _make_config(direction=ArbDirection.POSITIVE)
    cfg = cfg.model_copy(
        update={
            "risk": cfg.risk.model_copy(update={"max_consecutive_api_errors": 1}),
        }
    )
    bus = AsyncEventBus()
    clock = [100_000]
    gw = Amend51503FilledGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "60000.0", "60002.0"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010.0", "60012.0"),
    )
    eng = ArbitrageExecutionEngine(
        cfg,
        gw,
        bus,
        tick_interval_sec=0.02,
        clock_ms=lambda: clock[0],
    )

    async def _run() -> None:
        task = asyncio.create_task(eng.start())
        for _ in range(40):
            if eng.fsm.state == TaskState.RUNNING and gw.open_orders:
                break
            await asyncio.sleep(0.01)

        clock[0] += 500
        await gw.push_orderbook(_book("BTC-USDT", "60020.0", "60022.0"))
        await gw.push_orderbook(_book("BTC-USDT-SWAP", "60030.0", "60032.0"))
        await asyncio.sleep(0.03)

        assert gw.amend_raised_51503
        assert eng.fsm.state == TaskState.RUNNING
        assert TaskState.PAUSED_RISK not in [t.to_state for t in eng.fsm.history]
        assert eng.accumulator.gross_maker_filled_base > Decimal("0")

        await eng.stop_gracefully("test_done")
        await task

    asyncio.run(_run())


