"""Unit tests for WP-04: PositionReconciler, EmergencyUnwinder, and Engine integration."""

import asyncio
from decimal import Decimal

import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import (
    AppConfig,
    ExchangeConfig,
    HedgingConfig,
    QuotingConfig,
    RiskConfig,
    SystemConfig,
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
    TakerOrderMode,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    FillEvent,
    FundingSnapshot,
    InstrumentMeta,
    LegSpec,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    OwnedOrderRef,
    PriceLevel,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.reconciler import PositionReconciler
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier
from funding_arb.risk.unwind import EmergencyUnwinder


class RecordingNotifier(BaseNotifier):
    def __init__(self) -> None:
        self.alerts: list[tuple[str, str, AlertSeverity]] = []

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
    ) -> None:
        self.alerts.append((title, message, severity))


class ReconcileMockGateway(BaseExchangeGateway):
    def __init__(
        self,
        spot_meta: InstrumentMeta,
        perp_meta: InstrumentMeta,
    ) -> None:
        super().__init__(
            ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS),
            ExchangeCredentials("k", "s", "p", simulated=True),
            AsyncEventBus(),
        )
        self._meta_cache[(spot_meta.symbol, spot_meta.inst_type)] = spot_meta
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
        self._meta_cache[(perp_meta.symbol, perp_meta.inst_type)] = perp_meta
        self.spot_pos = Decimal("1.0000")  # Initial baseline inventory
        self.perp_pos = Decimal("-1.00")
        self.orders: dict[str, OrderState] = {}
        self.placed: list[OrderRequest] = []
        self.canceled_orders: list[tuple[str, str | None, str | None]] = []
        self.canceled_all_calls: list[tuple[str, InstrumentType]] = []
        self.margin_ratio: Decimal | None = Decimal("5.0")
        self.fail_taker_orders: int = 0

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
        return None

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        return self._meta_cache[(symbol, inst_type)]

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=Decimal("50000"),
            available_margin_usd=Decimal("30000"),
            maintenance_margin_usd=Decimal("5000"),
            margin_ratio=self.margin_ratio,
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        return self.perp_pos if inst_type == InstrumentType.PERP else self.spot_pos

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        return OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol=symbol,
            bids=(PriceLevel(Decimal("60000.0"), Decimal("5")),),
            asks=(PriceLevel(Decimal("60001.0"), Decimal("5")),),
        )

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=Decimal("0.0001"),
            predicted_rate=Decimal("0.0001"),
            next_funding_ts_ms=1700000000000,
        )

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=Decimal("0.000005"),
            max_borrowable=Decimal("10"),
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed.append(req)
        if req.tag == "arbtaker" and self.fail_taker_orders > 0:
            from funding_arb.core.exceptions import GatewayError

            self.fail_taker_orders -= 1
            raise GatewayError("Simulated taker failure", code="50000", retryable=False)
        state = OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=f"ex_{len(self.placed)}",
            venue=req.venue,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            qty_base=req.qty_base,
            filled_qty_base=req.qty_base if req.order_type == OrderType.MARKET else Decimal("0"),
            status=OrderStatus.FILLED if req.order_type == OrderType.MARKET else OrderStatus.OPEN,
        )
        self.orders[req.client_order_id] = state
        return state

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        raise NotImplementedError

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        self.canceled_orders.append((symbol, client_order_id, exchange_order_id))
        if client_order_id and client_order_id in self.orders:
            existing = self.orders[client_order_id]
            if not existing.status.is_terminal:
                self.orders[client_order_id] = OrderState(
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
        return True

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        self.canceled_all_calls.append((symbol, inst_type))
        return 1

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        assert client_order_id is not None
        return self.orders[client_order_id]

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        return []

    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        return None

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        return None


def test_reconciler_repairs_missed_ws_fill_and_respects_inflight_lock(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    gw = ReconcileMockGateway(okx_btc_spot_meta, okx_btc_perp_meta)
    acc = ExposureAccumulator("BTC", OrderSide.SELL, HedgingConfig())
    notifier = RecordingNotifier()
    spot_leg = LegSpec(
        LegType.SPOT, LegRole.MAKER, InstrumentType.SPOT, "BTC-USDT", OrderSide.BUY, MarginMode.CASH
    )
    perp_leg = LegSpec(
        LegType.PERP, LegRole.TAKER, InstrumentType.PERP, "BTC-USDT-SWAP", OrderSide.SELL, MarginMode.CROSS
    )
    reconciler = PositionReconciler(
        gw,
        acc,
        interval_sec=5.0,
        spot_leg=spot_leg,
        perp_leg=perp_leg,
        notifier=notifier,
        task_id="rec-task-1",
    )

    async def _run() -> None:
        await reconciler.capture_baseline()
        reconciler.track_order(
            client_order_id="mkr_miss_1",
            exchange_order_id="ex_miss_1",
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
        )

        # Exchange executed 0.0200 BTC on spot (fee 0.00002 BTC deducted in BTC -> net +0.01998),
        # while WS dropped the FillEvent so accumulator is still at 0!
        gw.spot_pos = Decimal("1.01998")
        gw.orders["mkr_miss_1"] = OrderState(
            client_order_id="mkr_miss_1",
            exchange_order_id="ex_miss_1",
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("60000.0"),
            qty_base=Decimal("0.02"),
            filled_qty_base=Decimal("0.02"),
            avg_fill_price=Decimal("60000.0"),
            fee_paid=Decimal("0.00002"),
            fee_ccy="BTC",
            status=OrderStatus.FILLED,
        )

        # While in-flight hedge is active, reconciler skips without false alarms
        acc.lock_in_flight_hedge("hdg_temp", Decimal("0.02"))
        skipped = await reconciler.reconcile_once()
        assert skipped.skipped_in_flight
        acc.release_in_flight_hedge("hdg_temp")

        # Now run reconciliation -> repairs missed fill into accumulator!
        report = await reconciler.reconcile_once()
        assert report.repaired_fills == 1
        assert not report.has_unresolved_drift
        assert report.discrepancy_base == Decimal("0")
        assert acc.raw_net_delta_base == Decimal("0.01998")
        assert acc.gross_maker_filled_base == Decimal("0.02")

        # Idempotent second cycle -> no duplicate repair
        report2 = await reconciler.reconcile_once()
        assert report2.repaired_fills == 0
        assert report2.discrepancy_base == Decimal("0")

        # Unexplained external position change -> emits WARNING alert
        gw.perp_pos = Decimal("-1.05")
        drift_report = await reconciler.reconcile_once()
        assert drift_report.has_unresolved_drift
        assert any(sev == AlertSeverity.WARNING for _, _, sev in notifier.alerts)

    asyncio.run(_run())


def test_emergency_unwinder_flattens_or_skips_correctly(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    gw = ReconcileMockGateway(okx_btc_spot_meta, okx_btc_perp_meta)
    unwinder = EmergencyUnwinder(gw)
    spot_leg = LegSpec(
        LegType.SPOT, LegRole.MAKER, InstrumentType.SPOT, "BTC-USDT", OrderSide.BUY, MarginMode.CASH
    )
    margin_leg = LegSpec(
        LegType.SPOT,
        LegRole.MAKER,
        InstrumentType.MARGIN,
        "BTC-USDT",
        OrderSide.SELL,
        MarginMode.CROSS,
        auto_borrow_repay=True,
    )

    async def _run() -> None:
        # 1. Naked long (+0.025 BTC on SPOT) -> cancel_all + reverse SELL Market order
        res1 = await unwinder.flatten_unhedged_delta(
            spot_leg, Decimal("0.025"), auto_unwind=True, ref_price=Decimal("60000")
        )
        assert res1 is not None
        assert res1.side == OrderSide.SELL
        assert res1.order_type == OrderType.MARKET
        assert res1.qty_base == Decimal("0.025")
        assert gw.placed[-1].tag == "arbunwind"
        assert not gw.placed[-1].reduce_only

        # 2. Naked short (-0.03 BTC on MARGIN, OPEN maker_leg reduce_only=False)
        #    -> reverse BUY Market order with reduce_only=True & auto_borrow_repay=True
        res2 = await unwinder.flatten_unhedged_delta(
            margin_leg, Decimal("-0.03"), auto_unwind=True, ref_price=Decimal("60000")
        )
        assert res2 is not None
        assert res2.side == OrderSide.BUY
        assert gw.placed[-1].reduce_only
        assert gw.placed[-1].auto_borrow_repay

        # 3. CLOSE mode legs (`maker_leg.reduce_only=True` on PERP/MARGIN)
        #    -> emergency unwind restores hedge neutrality, so MUST set `reduce_only=False`!
        close_perp_leg = LegSpec(
            LegType.PERP,
            LegRole.MAKER,
            InstrumentType.PERP,
            "BTC-USDT-SWAP",
            OrderSide.BUY,
            MarginMode.CROSS,
            reduce_only=True,
        )
        res_close_perp = await unwinder.flatten_unhedged_delta(
            close_perp_leg, Decimal("0.03"), auto_unwind=True, ref_price=Decimal("60000")
        )
        assert res_close_perp is not None
        assert res_close_perp.side == OrderSide.SELL
        assert not gw.placed[-1].reduce_only

        close_margin_leg = LegSpec(
            LegType.SPOT,
            LegRole.MAKER,
            InstrumentType.MARGIN,
            "BTC-USDT",
            OrderSide.BUY,
            MarginMode.CROSS,
            reduce_only=True,
            auto_borrow_repay=True,
        )
        res_close_margin = await unwinder.flatten_unhedged_delta(
            close_margin_leg, Decimal("0.02"), auto_unwind=True, ref_price=Decimal("60000")
        )
        assert res_close_margin is not None
        assert res_close_margin.side == OrderSide.SELL
        assert not gw.placed[-1].reduce_only

        # 4. auto_unwind=False -> cancels owned orders only, places no reverse order, never calls cancel_all_orders
        prev_count = len(gw.placed)
        res3 = await unwinder.flatten_unhedged_delta(
            spot_leg,
            Decimal("0.05"),
            auto_unwind=False,
            owned_orders=[
                OwnedOrderRef(
                    client_order_id="mkr_owned_1",
                    exchange_order_id="ex_owned_1",
                    symbol="BTC-USDT",
                    inst_type=InstrumentType.SPOT,
                )
            ],
        )
        assert res3 is None
        assert len(gw.placed) == prev_count
        assert len(gw.canceled_all_calls) == 0
        assert ("BTC-USDT", "mkr_owned_1", "ex_owned_1") in gw.canceled_orders

    asyncio.run(_run())


def test_engine_integrates_unwinder_on_taker_fail_and_margin_guard_halt(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    from funding_arb.core.types import FillEvent

    # 1. Taker failure triggers EmergencyUnwinder reverse Market order on Maker leg
    gw1 = ReconcileMockGateway(okx_btc_spot_meta, okx_btc_perp_meta)
    gw1.fail_taker_orders = 10
    cfg1 = AppConfig(
        system=SystemConfig(reconcile_interval_sec=10.0),
        exchange=ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3),
        task=TaskTargetConfig(
            task_id="taker-fail-unwind",
            symbol_base="BTC",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            target_notional_usdt=Decimal("10000"),
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(single_slice_usdt=Decimal("1000")),
        hedging=HedgingConfig(
            hedge_threshold_usdt=Decimal("500"),
            taker_order_type=TakerOrderMode.MARKET,
            max_hedge_retries=1,
            retry_backoff_ms=20,
            compensate_base_fee=True,
        ),
        risk=RiskConfig(
            hard_max_unhedged_usdt=Decimal("2500"),
            min_margin_ratio=Decimal("1.50"),
            auto_unwind_on_hedge_fail=True,
        ),
    )
    eng1 = ArbitrageExecutionEngine(cfg1, gw1, gw1.event_bus, tick_interval_sec=0.02)

    async def _drive_unwind() -> None:
        for _ in range(40):
            if eng1.fsm.state == TaskState.RUNNING and any(
                r.tag == "arbmaker" for r in gw1.placed
            ):
                break
            await asyncio.sleep(0.01)
        maker_req = next(r for r in gw1.placed if r.tag == "arbmaker")
        maker_state = gw1.orders[maker_req.client_order_id]
        fill = FillEvent(
            fill_id="fill_unw_1",
            client_order_id=maker_req.client_order_id,
            exchange_order_id=maker_state.exchange_order_id,
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=OrderSide.BUY,
            fill_price=Decimal("60000.0"),
            fill_qty_base=Decimal("0.015"),
            fee=Decimal("0.000015"),
            fee_ccy="BTC",
            is_maker=True,
        )
        await gw1.event_bus.publish(fill)

    async def _run_unwind_case() -> None:
        await asyncio.wait_for(asyncio.gather(eng1.start(), _drive_unwind()), timeout=5.0)

    asyncio.run(_run_unwind_case())
    assert eng1.fsm.state == TaskState.HALTED
    unwind_orders = [r for r in gw1.placed if r.tag == "arbunwind"]
    assert len(unwind_orders) == 1
    assert unwind_orders[0].side == OrderSide.SELL
    assert unwind_orders[0].order_type == OrderType.MARKET
    assert unwind_orders[0].qty_base == Decimal("0.01498")  # 0.015 - 0.000015 truncated to 0.00001

    # 2. Periodic account health check detects margin_ratio < min_margin_ratio -> EMERGENCY_UNWIND -> HALTED
    gw2 = ReconcileMockGateway(okx_btc_spot_meta, okx_btc_perp_meta)
    cfg2 = AppConfig(
        system=SystemConfig(reconcile_interval_sec=0.6),
        exchange=ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3),
        task=TaskTargetConfig(
            task_id="margin-guard-test",
            symbol_base="BTC",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            target_notional_usdt=Decimal("10000"),
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(single_slice_usdt=Decimal("1000")),
        hedging=HedgingConfig(taker_order_type=TakerOrderMode.MARKET),
        risk=RiskConfig(
            hard_max_unhedged_usdt=Decimal("2500"),
            min_margin_ratio=Decimal("1.50"),
            auto_unwind_on_hedge_fail=True,
        ),
    )
    clock2 = [1_000_000]
    eng2 = ArbitrageExecutionEngine(
        cfg2, gw2, gw2.event_bus, tick_interval_sec=0.02, clock_ms=lambda: clock2[0]
    )

    async def _drive_margin_breach() -> None:
        task = asyncio.create_task(eng2.start())
        for _ in range(40):
            if eng2.fsm.state == TaskState.RUNNING:
                break
            await asyncio.sleep(0.01)
        gw2.margin_ratio = Decimal("1.20")  # Breaches min_margin_ratio=1.50
        clock2[0] += 700
        await asyncio.wait_for(task, timeout=2.0)

    asyncio.run(_drive_margin_breach())
    assert eng2.fsm.state == TaskState.HALTED
    assert TaskState.EMERGENCY_UNWIND in [r.to_state for r in eng2.fsm.history]


def test_reconciler_recovers_missed_fill_via_event_bus_and_syncs_notional_and_hedge(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    """
    Simulate WS dropping a Maker fill on a running ArbitrageExecutionEngine:
    Reconciler publishes synthetic FillEvent onto event_bus -> engine._on_fill updates
    `_maker_filled_notional_usdt` AND immediately triggers Taker hedge!
    """
    gw = ReconcileMockGateway(okx_btc_spot_meta, okx_btc_perp_meta)
    cfg = AppConfig(
        system=SystemConfig(reconcile_interval_sec=0.6),
        exchange=ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3),
        task=TaskTargetConfig(
            task_id="rec-sync-notional",
            symbol_base="BTC",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=ArbDirection.POSITIVE,
            action=ArbAction.OPEN,
            target_notional_usdt=Decimal("5000"),
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(single_slice_usdt=Decimal("1000")),
        hedging=HedgingConfig(
            hedge_threshold_usdt=Decimal("500"),
            taker_order_type=TakerOrderMode.MARKET,
            compensate_base_fee=True,
        ),
        risk=RiskConfig(hard_max_unhedged_usdt=Decimal("2500"), min_margin_ratio=Decimal("1.50")),
    )
    clock = [1_000_000]
    eng = ArbitrageExecutionEngine(
        cfg, gw, gw.event_bus, tick_interval_sec=0.02, clock_ms=lambda: clock[0]
    )

    async def _run() -> None:
        task = asyncio.create_task(eng.start())
        for _ in range(40):
            if eng.fsm.state == TaskState.RUNNING and any(
                r.tag == "arbmaker" for r in gw.placed
            ):
                break
            await asyncio.sleep(0.01)

        maker_req = next(r for r in gw.placed if r.tag == "arbmaker")
        maker_state = gw.orders[maker_req.client_order_id]

        # Exchange executed 0.015 BTC @ 60000 ($900) on Maker order, WS dropped the push
        gw.spot_pos = Decimal("1.015")
        gw.orders[maker_req.client_order_id] = OrderState(
            client_order_id=maker_req.client_order_id,
            exchange_order_id=maker_state.exchange_order_id,
            venue=VenueId.OKX,
            symbol="BTC-USDT",
            inst_type=InstrumentType.SPOT,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            price=Decimal("60000.0"),
            qty_base=maker_req.qty_base,
            filled_qty_base=Decimal("0.015"),
            avg_fill_price=Decimal("60000.0"),
            fee_paid=Decimal("0"),
            fee_ccy="USDT",
            status=OrderStatus.FILLED,
        )

        # Advance virtual clock to trigger periodic reconcile_once()
        clock[0] += 700
        for _ in range(50):
            if any(r.tag == "arbtaker" for r in gw.placed):
                break
            await asyncio.sleep(0.015)

        assert eng._maker_filled_notional_usdt == Decimal("900.0")
        taker_orders = [r for r in gw.placed if r.tag == "arbtaker"]
        assert len(taker_orders) == 1
        assert taker_orders[0].qty_base == Decimal("0.01")

        await eng.stop_gracefully("test_done")
        await task

    asyncio.run(_run())


@pytest.fixture
def running_close(okx_btc_spot_meta: InstrumentMeta, okx_btc_perp_meta: InstrumentMeta):
    """An engine that checks the account every 0.6 s of its own clock, and a list of alerts."""
    gw, notifier, clock = ReconcileMockGateway(okx_btc_spot_meta, okx_btc_perp_meta), RecordingNotifier(), [10**6]
    gw.spot_pos, gw.perp_pos = Decimal("-1"), Decimal("1")
    cfg = AppConfig(
        system=SystemConfig(reconcile_interval_sec=0.6),
        exchange=ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=3),
        task=TaskTargetConfig(
            task_id="slow-reply", symbol_base="BTC", spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP", direction=ArbDirection.NEGATIVE, action=ArbAction.CLOSE,
            target_base_qty=Decimal("0.5"), maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(single_slice_usdt=Decimal("900"), min_acceptable_basis_bps=Decimal("-50")),
        hedging=HedgingConfig(hedge_threshold_usdt=Decimal("500"), taker_order_type=TakerOrderMode.MARKET),
        risk=RiskConfig(hard_max_unhedged_usdt=Decimal("2500"), min_margin_ratio=Decimal("1.50")),
    )
    eng = ArbitrageExecutionEngine(
        cfg, gw, gw.event_bus, notifier=notifier, tick_interval_sec=0.02, clock_ms=lambda: clock[0]
    )
    return eng, gw, notifier, clock


def test_a_hedge_does_not_wait_for_a_slow_account_reading(running_close) -> None:
    """The main loop used to wait for the reply, and a fill stayed unhedged for up to 0.9 s."""
    eng, gw, notifier, clock = running_close
    queries, get_order = [], gw.get_order

    async def until(condition) -> None:
        async with asyncio.timeout(1):
            while not condition():
                await asyncio.sleep(0.005)

    async def counted(*args, **kwargs) -> OrderState:
        queries.append(kwargs)
        return await get_order(*args, **kwargs)

    async def _run() -> None:
        task = asyncio.create_task(eng.start())
        await until(lambda: any(r.tag == "arbmaker" for r in gw.placed))
        maker = next(r for r in gw.placed if r.tag == "arbmaker")
        reply, asked, health = asyncio.Event(), [], gw.get_account_health

        def slow(name, read):
            async def reading(*args):
                asked.append(name)
                value = await read(*args)  # As of now, although it arrives later.
                await reply.wait()
                return value
            return reading

        gw.get_order = counted  # type: ignore[method-assign]
        gw.get_account_health = slow("health", health)  # type: ignore[method-assign]
        gw.get_net_position_base = slow("position", gw.get_net_position_base)  # type: ignore[method-assign]
        clock[0] += 700
        await until(lambda: asked)

        await gw.event_bus.publish(FillEvent(
            "f1", maker.client_order_id, gw.orders[maker.client_order_id].exchange_order_id,
            VenueId.OKX, maker.symbol, maker.inst_type, LegType.SPOT, LegRole.MAKER, maker.side,
            Decimal("60000"), Decimal("0.01"), Decimal("0"), "USDT", is_maker=True))
        await until(lambda: any(r.tag == "arbtaker" for r in gw.placed))
        assert not reply.is_set()

        # The positions were read before the fill. Comparing them would report a drift.
        queries.clear()
        reply.set()
        await until(lambda: eng._account_read_job is None)
        await asyncio.sleep(0.05)
        assert not queries and not [a for a in notifier.alerts if "Drift" in a[0]]

        # A reading that still hangs at the end is given up.
        reply.clear()
        asked.clear()
        clock[0] += 700
        await until(lambda: "health" in asked)
        gw.get_net_position_base = type(gw).get_net_position_base.__get__(gw)  # type: ignore[method-assign]
        gw.get_account_health = health  # type: ignore[method-assign]
        await eng.stop_gracefully("test_done")
        await asyncio.wait_for(task, 2)
        assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("account-read")]

    asyncio.run(_run())


@pytest.mark.parametrize("age_ms, judged", [(1900, True), (2100, False)])
def test_an_account_reading_from_before_a_pause_is_not_judged(running_close, age_ms, judged) -> None:
    eng, gw, _, clock = running_close

    async def _run() -> None:
        gw.margin_ratio = Decimal("1.20")  # Low enough for an emergency.
        reading = asyncio.get_running_loop().create_future()
        reading.set_result((None, None, await gw.get_account_health(), clock[0]))
        eng._account_read_job, eng._last_periodic_check_ts_ms = reading, clock[0]
        clock[0] += age_ms
        assert await eng._run_periodic_checks_if_due() is judged
        assert eng._emergency_triggered is judged and eng._account_read_job is None

    asyncio.run(_run())


def test_positions_are_compared_only_with_the_fills_they_include(running_close) -> None:
    """Otherwise every fill during a reading would look like a position nobody knows about."""
    eng, gw, _, clock = running_close
    compared, acc = [], eng.accumulator

    async def reconcile_once(**kwargs) -> None:
        compared.append(kwargs["positions"])

    async def check(during=lambda: None) -> int:
        """How many comparisons one reading leads to."""
        compared.clear()
        clock[0] += 700
        assert not await eng._run_periodic_checks_if_due()
        await asyncio.sleep(0)  # The reading has begun.
        during()
        await asyncio.wait([eng._account_read_job])
        assert await eng._run_periodic_checks_if_due()
        return len(compared)

    def fill() -> None:
        acc._maker_signed_base += Decimal("0.01")
        acc._gross_maker_filled_base += Decimal("0.01")

    async def _run() -> None:
        eng.reconciler.reconcile_once = reconcile_once  # type: ignore[method-assign]
        assert await check() == 1 and compared == [(Decimal("-1"), Decimal("1"))]
        assert await check(fill) == 0
        assert await check() == 1
        acc.lock_in_flight_hedge("hedge", Decimal("0.01"))
        assert await check() == 0

    asyncio.run(_run())
