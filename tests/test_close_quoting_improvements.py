"""Dedicated regression and unit tests for Maker quoting, premium close, hedging, and reconciler upgrades."""

import asyncio
from contextlib import suppress
from dataclasses import replace
from decimal import Decimal as D
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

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
    Environment,
    HedgeTriggerReason,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    PricingMode,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError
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
    PriceLevel,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.reconciler import PositionReconciler
from funding_arb.execution.state_machine import TaskStateMachine
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier
from funding_arb.server.schemas import PortfolioCloseNowRequest
from funding_arb.server.supervisor import TaskSupervisor
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.quoter import (
    MakerQuoter,
    close_premium_block_reason,
    compute_basis_limit_price,
    compute_close_premium_limit_price,
    compute_decayed_close_premium_pct,
    compute_effective_basis_bps,
)


def _ape_spot_meta() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="APE-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="APE",
        quote_ccy="USDT",
        tick_size=D("0.00001"),
        lot_size=D("0.1"),
        min_size=D("1"),
        min_notional=D("1"),
        is_contract=False,
        contract_val=D("1"),
    )


def _ape_perp_meta() -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="APE-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="APE",
        quote_ccy="USDT",
        tick_size=D("0.00001"),
        lot_size=D("1"),
        min_size=D("1"),
        min_notional=D("0"),
        is_contract=True,
        contract_val=D("10"),
    )


class _QuotingTestGateway(BaseExchangeGateway):
    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        spot_meta: InstrumentMeta | None = None,
        perp_meta: InstrumentMeta | None = None,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.spot_meta = spot_meta or _ape_spot_meta()
        self.perp_meta = perp_meta or _ape_perp_meta()
        self.placed_orders: list[OrderRequest] = []
        self.amended_orders: list[AmendOrderRequest] = []
        self.canceled_ids: list[str] = []
        self.open_orders: dict[str, OrderState] = {}
        self.get_orderbook_calls: list[tuple[str, InstrumentType]] = []
        self.orderbook_override: dict[tuple[str, InstrumentType], OrderBookSnapshot | Exception] = {}
        self.orders_by_cid: dict[str, OrderState] = {}
        self.get_order_calls: list[str] = []
        self.get_order_fills_calls: list[str] = []
        self.spot_pos = D("-50000")
        self.perp_pos = D("50000")
        self.ws = SimpleNamespace(
            trading_streams_ready=True,
            _public_sub_errors={},
            _public_ws=object(),
            _running=True,
        )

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

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        return self.perp_meta if inst_type == InstrumentType.PERP else self.spot_meta

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=D("50000"),
            available_margin_usd=D("40000"),
            maintenance_margin_usd=D("200"),
            margin_ratio=D("10.0"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> D:
        return self.perp_pos if inst_type == InstrumentType.PERP else self.spot_pos

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        self.get_orderbook_calls.append((symbol, inst_type))
        override = self.orderbook_override.get((symbol, inst_type))
        if isinstance(override, Exception):
            raise override
        if override is not None:
            return override
        if inst_type == InstrumentType.PERP:
            return OrderBookSnapshot(
                venue=VenueId.OKX,
                symbol=symbol,
                inst_type=inst_type,
                bids=(PriceLevel(D("0.05167"), D("4000")), PriceLevel(D("0.05166"), D("4000"))),
                asks=(PriceLevel(D("0.05168"), D("4000")), PriceLevel(D("0.05169"), D("4000"))),
            )
        return OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol=symbol,
            inst_type=inst_type,
            bids=(PriceLevel(D("0.05187"), D("2000")),),
            asks=(PriceLevel(D("0.05192"), D("2000")),),
        )

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        raise NotImplementedError

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX, ccy=ccy, hourly_rate=D("0.00001"), max_borrowable=D("500000")
        )

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed_orders.append(req)
        st = OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=f"ex_{len(self.placed_orders)}",
            venue=req.venue,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            qty_base=req.qty_base,
            status=OrderStatus.OPEN,
        )
        self.open_orders[req.client_order_id] = st
        self.orders_by_cid[req.client_order_id] = st
        return st

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        self.amended_orders.append(req)
        prev = self.open_orders[req.client_order_id]
        updated = replace(
            prev,
            price=req.new_price if req.new_price is not None else prev.price,
            qty_base=req.new_qty_base if req.new_qty_base is not None else prev.qty_base,
        )
        self.open_orders[req.client_order_id] = updated
        self.orders_by_cid[req.client_order_id] = updated
        return updated

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        cid = client_order_id or ""
        self.canceled_ids.append(cid)
        if cid in self.open_orders:
            self.open_orders[cid] = replace(self.open_orders[cid], status=OrderStatus.CANCELED)
        return True

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        return 0

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        self.get_order_calls.append(client_order_id or "")
        return self.orders_by_cid[client_order_id or ""]

    async def get_order_fills(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
        leg_type: LegType | None = None,
        leg_role: LegRole | None = None,
    ) -> list[FillEvent]:
        self.get_order_fills_calls.append(client_order_id or "")
        return []

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType) -> list[OrderState]:
        return [o for o in self.open_orders.values() if not o.status.is_terminal]

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None


class _RecordingNotifier(BaseNotifier):
    def __init__(self) -> None:
        self.alerts: list[tuple[str, str, AlertSeverity]] = []

    async def send_alert(
        self, title: str, message: str, severity: AlertSeverity = AlertSeverity.INFO
    ) -> None:
        self.alerts.append((title, message, severity))


def _make_ape_engine(
    *,
    direction: ArbDirection = ArbDirection.NEGATIVE,
    quoting: QuotingConfig | None = None,
    hedging: HedgingConfig | None = None,
    clock: list[int] | None = None,
    target_base_qty: str = "10000",
    spot_meta: InstrumentMeta | None = None,
    perp_meta: InstrumentMeta | None = None,
) -> tuple[ArbitrageExecutionEngine, _QuotingTestGateway, list[int]]:
    clk = clock if clock is not None else [1_000_000]
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO),
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id="test-ape-close",
            symbol_base="APE",
            spot_symbol="APE-USDT",
            perp_symbol="APE-USDT-SWAP",
            direction=direction,
            action=ArbAction.CLOSE,
            target_base_qty=D(target_base_qty),
            maker_leg=LegType.SPOT,
        ),
        quoting=quoting
        or QuotingConfig(
            pricing_mode=PricingMode.INSIDE_SPREAD,
            single_slice_usdt=D("333"),
            close_premium_pct=D("-0.4"),
            min_anchor_notional_usdt=D("20"),
            close_premium_hysteresis_pct=D("0.03"),
        ),
        hedging=hedging or HedgingConfig(hedge_threshold_usdt=D("200"), adverse_move_bps=D("12")),
        risk=RiskConfig(hard_max_unhedged_usdt=D("1000")),
    )
    bus = AsyncEventBus()
    gw = _QuotingTestGateway(
        cfg.exchange,
        ExchangeCredentials("k", "s", "p", simulated=True),
        bus,
        spot_meta=spot_meta,
        perp_meta=perp_meta,
    )
    eng = ArbitrageExecutionEngine(cfg, gw, bus, clock_ms=lambda: clk[0])
    eng.fsm = TaskStateMachine(initial=TaskState.RUNNING)
    eng._spot_meta = gw.spot_meta
    eng._perp_meta = gw.perp_meta
    eng._maker_meta = gw.spot_meta
    eng._taker_meta = gw.perp_meta
    return eng, gw, clk


def _book(
    symbol: str,
    inst_type: InstrumentType,
    bids: list[tuple[str, str]],
    asks: list[tuple[str, str]],
    ts_ms: int,
) -> OrderBookSnapshot:
    return OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=inst_type,
        bids=tuple(PriceLevel(D(p), D(q)) for p, q in bids),
        asks=tuple(PriceLevel(D(p), D(q)) for p, q in asks),
        ts_ms=ts_ms,
    )


def _fill(
    fill_id: str,
    cid: str,
    symbol: str,
    inst_type: InstrumentType,
    leg_type: LegType,
    leg_role: LegRole,
    side: OrderSide,
    qty: str,
    price: str,
    ts_ms: int,
) -> FillEvent:
    return FillEvent(
        fill_id=fill_id,
        client_order_id=cid,
        exchange_order_id=f"ex_{fill_id}",
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=inst_type,
        leg_type=leg_type,
        leg_role=leg_role,
        side=side,
        fill_price=D(price),
        fill_qty_base=D(qty),
        fee=D("0"),
        fee_ccy="USDT",
        is_maker=(leg_role == LegRole.MAKER),
        ts_ms=ts_ms,
    )


# --- Task 1: ADVERSE_PRICE_MOVE cross-leg reference price ---


@pytest.mark.parametrize(
    "direction,spot_px,perp_init,perp_adverse",
    [
        (ArbDirection.NEGATIVE, "0.05188", "0.051672", "0.051600"),  # -40 bps basis, then -13.9 bps drop
        (ArbDirection.POSITIVE, "0.05167", "0.051880", "0.051950"),  # +40 bps basis, then +13.5 bps rally
    ],
)
def test_task1_no_false_adverse_move_across_legs(direction, spot_px, perp_init, perp_adverse):
    async def _run():
        eng, gw, clk = _make_ape_engine(
            direction=direction,
            quoting=QuotingConfig(
                pricing_mode=PricingMode.INSIDE_SPREAD,
                single_slice_usdt=D("333"),
                min_acceptable_basis_bps=D("-100"),
            ),
            hedging=HedgingConfig(hedge_threshold_usdt=D("200"), adverse_move_bps=D("12")),
        )
        side = OrderSide.BUY if direction == ArbDirection.NEGATIVE else OrderSide.SELL
        # Seed books with ~40 bps cross-leg basis.
        eng._store_orderbook(
            _book("APE-USDT", InstrumentType.MARGIN, [(spot_px, "5000")], [(str(D(spot_px) + D("0.00005")), "5000")], clk[0])
        )
        eng._store_orderbook(
            _book(
                "APE-USDT-SWAP",
                InstrumentType.PERP,
                [(str(D(perp_init) - D("0.00001")), "10000")],
                [(str(D(perp_init) + D("0.00001")), "10000")],
                clk[0],
            )
        )
        await eng._place_maker_order(D(spot_px), D("2000"), clk[0])
        cid = eng._active_maker_order.client_order_id

        # Small partial fill (~5 USDT << 200 USDT threshold, >= 1 contract of 10 APE).
        fill = _fill(
            "f1", cid, "APE-USDT", InstrumentType.MARGIN, LegType.SPOT, LegRole.MAKER, side, "100", spot_px, clk[0]
        )
        await eng._on_fill(fill)

        # Stationary market must NOT trigger ADVERSE_PRICE_MOVE.
        d_flat = eng.accumulator.evaluate_hedge(
            taker_meta=gw.perp_meta,
            mark_or_mid_price=eng._get_taker_ref_price(),
            now_ts_ms=clk[0] + 50,
            price_leg=LegRole.TAKER,
            fallback_same_leg_price=eng._get_maker_ref_price(),
        )
        assert not d_flat.should_hedge

        # Only when Perp itself moves adversely >= 12 bps does ADVERSE_PRICE_MOVE fire.
        d_adv = eng.accumulator.evaluate_hedge(
            taker_meta=gw.perp_meta,
            mark_or_mid_price=D(perp_adverse),
            now_ts_ms=clk[0] + 100,
            price_leg=LegRole.TAKER,
            fallback_same_leg_price=eng._get_maker_ref_price(),
        )
        assert d_adv.should_hedge
        assert d_adv.reason == HedgeTriggerReason.ADVERSE_PRICE_MOVE

    asyncio.run(_run())


def test_task1_watermark_and_restart_never_subtract_cross_leg_prices():
    acc = ExposureAccumulator("APE", OrderSide.SELL, HedgingConfig(hedge_threshold_usdt=D("200"), adverse_move_bps=D("12")))
    meta = _ape_perp_meta()
    # REST watermark establishes unhedged exposure with explicit Taker reference price.
    order = OrderState(
        client_order_id="wm1",
        exchange_order_id="ex1",
        venue=VenueId.OKX,
        symbol="APE-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.BUY,
        order_type=OrderType.POST_ONLY,
        price=D("0.05188"),
        qty_base=D("1000"),
        filled_qty_base=D("100"),
        avg_fill_price=D("0.05188"),
        status=OrderStatus.PARTIALLY_FILLED,
        updated_ts_ms=1000,
    )
    acc.apply_order_snapshot(
        order,
        leg_type=LegType.SPOT,
        leg_role=LegRole.MAKER,
        ref_price=D("0.051672"),
        ref_leg=LegRole.TAKER,
    )
    assert not acc.evaluate_hedge(
        taker_meta=meta,
        mark_or_mid_price=D("0.051672"),
        now_ts_ms=1050,
        price_leg=LegRole.TAKER,
    ).should_hedge

    # Restart recovery without Taker ref initializes _unhedged_ref_leg=MAKER;
    # evaluating against Taker price MUST NOT subtract Spot from Perp!
    acc_restart = ExposureAccumulator("APE", OrderSide.SELL, HedgingConfig(hedge_threshold_usdt=D("200"), adverse_move_bps=D("12")))
    acc_restart.record_fill(
        _fill("rf1", "ord1", "APE-USDT", InstrumentType.MARGIN, LegType.SPOT, LegRole.MAKER, OrderSide.BUY, "100", "0.05188", 1000)
    )
    assert not acc_restart.evaluate_hedge(
        taker_meta=meta,
        mark_or_mid_price=D("0.051672"),
        now_ts_ms=1050,
        price_leg=LegRole.TAKER,
        fallback_same_leg_price=D("0.05188"),
    ).should_hedge
    # Same-leg fallback (Maker drops 20 bps: 0.05188 -> 0.05177) DOES trigger.
    d_fb = acc_restart.evaluate_hedge(
        taker_meta=meta,
        mark_or_mid_price=D("0.051672"),
        now_ts_ms=1100,
        price_leg=LegRole.TAKER,
        fallback_same_leg_price=D("0.05177"),
    )
    assert d_fb.should_hedge and d_fb.reason == HedgeTriggerReason.ADVERSE_PRICE_MOVE
    # Without same-leg fallback, cross-leg subtraction is skipped safely.
    assert not acc_restart.evaluate_hedge(
        taker_meta=meta,
        mark_or_mid_price=D("0.051672"),
        now_ts_ms=1100,
        price_leg=LegRole.TAKER,
    ).should_hedge


# --- Task 2 & Task 4.3: Clamp & Hold + Min Anchor Notional ---


def test_task2_pure_limit_price_helpers_exact_boundary():
    perp_book = _book(
        "APE-USDT-SWAP",
        InstrumentType.PERP,
        bids=[("0.05167", "5000"), ("0.05165", "5000")],
        asks=[("0.05169", "5000"), ("0.05171", "5000")],
        ts_ms=1000,
    )
    maker_buy_book = _book(
        "APE-USDT",
        InstrumentType.MARGIN,
        bids=[("0.05187", "2000")],
        asks=[("0.05195", "2000")],
        ts_ms=1000,
    )
    # Reverse close (BUY spot, sell perp): limit must pass and limit+tick must fail.
    max_buy = compute_close_premium_limit_price(
        perp_book=perp_book,
        spot_side=OrderSide.BUY,
        qty_base=D("4000"),
        target_pct=D("-0.4"),
        tick_size=D("0.00001"),
        maker_book=maker_buy_book,
    )
    assert max_buy is not None
    assert (
        close_premium_block_reason(
            spot_price=max_buy,
            spot_side=OrderSide.BUY,
            perp_book=perp_book,
            qty_base=D("4000"),
            target_pct=D("-0.4"),
        )
        is None
    )
    assert (
        close_premium_block_reason(
            spot_price=max_buy + D("0.00001"),
            spot_side=OrderSide.BUY,
            perp_book=perp_book,
            qty_base=D("4000"),
            target_pct=D("-0.4"),
        )
        is not None
    )

    # Positive close (SELL spot, buy perp): limit must pass and limit-tick must fail.
    maker_sell_book = _book(
        "APE-USDT",
        InstrumentType.SPOT,
        bids=[("0.05140", "2000")],
        asks=[("0.05152", "2000")],
        ts_ms=1000,
    )
    min_sell = compute_close_premium_limit_price(
        perp_book=perp_book,
        spot_side=OrderSide.SELL,
        qty_base=D("4000"),
        target_pct=D("0.4"),
        tick_size=D("0.00001"),
        maker_book=maker_sell_book,
    )
    assert min_sell is not None
    assert (
        close_premium_block_reason(
            spot_price=min_sell,
            spot_side=OrderSide.SELL,
            perp_book=perp_book,
            qty_base=D("4000"),
            target_pct=D("0.4"),
        )
        is None
    )
    assert (
        close_premium_block_reason(
            spot_price=min_sell - D("0.00001"),
            spot_side=OrderSide.SELL,
            perp_book=perp_book,
            qty_base=D("4000"),
            target_pct=D("0.4"),
        )
        is not None
    )

    # Legacy bps limit helper (BUY & SELL)
    buy_bps = compute_basis_limit_price(
        taker_book=perp_book,
        maker_side=OrderSide.BUY,
        min_acceptable_basis_bps=D("-40"),
        tick_size=D("0.00001"),
        maker_book=maker_buy_book,
    )
    assert buy_bps is not None
    assert compute_effective_basis_bps(buy_leg_price=buy_bps, sell_leg_price=D("0.05167")) >= D("-40")
    assert (
        compute_effective_basis_bps(
            buy_leg_price=buy_bps + D("0.00001"), sell_leg_price=D("0.05167")
        )
        < D("-40")
    )

    sell_bps = compute_basis_limit_price(
        taker_book=perp_book,
        maker_side=OrderSide.SELL,
        min_acceptable_basis_bps=D("-40"),
        tick_size=D("0.00001"),
        maker_book=maker_sell_book,
    )
    assert sell_bps is not None
    assert compute_effective_basis_bps(buy_leg_price=D("0.05169"), sell_leg_price=sell_bps) >= D("-40")
    assert (
        compute_effective_basis_bps(
            buy_leg_price=D("0.05169"), sell_leg_price=sell_bps - D("0.00001")
        )
        < D("-40")
    )


def test_task2_and_4_3_ignore_dust_and_clamp_hold_preserves_order():
    async def _run():
        eng, gw, clk = _make_ape_engine()
        # Perp bid = 0.051675 -> max legal spot BUY for -0.4% is floor(0.051675 / 0.996) = 0.05188
        # (0.05189 gives -0.4143% < -0.4%, while 0.05188 gives -0.3951% >= -0.4%).
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051675", "10000")], [("0.051685", "10000")], clk[0])
        )
        eng._store_orderbook(
            _book(
                "APE-USDT",
                InstrumentType.MARGIN,
                [("0.05187", "2000")],
                [("0.05195", "2000")],
                clk[0],
            )
        )
        await eng._manage_maker_quote()
        assert eng._active_maker_order is not None
        assert eng._active_maker_order.price == D("0.05188")
        orig_cid = eng._active_maker_order.client_order_id

        # 1. Tiny 2 USDT fishing bid at 0.05189 appears (~38.5 APE * 0.05189 ≈ 2 USDT < 20 USDT).
        # Quoter ignores the dust order and anchors on 0.05187 -> stays at 0.05188.
        clk[0] += 100
        quoter = MakerQuoter(eng.config.quoting)
        dust_book = _book(
            "APE-USDT",
            InstrumentType.MARGIN,
            [("0.05189", "38"), ("0.05188", str(eng._active_maker_order.remaining_qty_base)), ("0.05187", "2000")],
            [("0.05195", "2000")],
            clk[0],
        )
        assert quoter.compute_maker_price(dust_book, OrderSide.BUY, gw.spot_meta, eng._active_maker_order) == D("0.05188")
        eng._store_orderbook(dust_book)
        await eng._manage_maker_quote()
        assert eng._active_maker_order is not None
        assert eng._active_maker_order.client_order_id == orig_cid
        assert eng._active_maker_order.price == D("0.05188")
        assert not gw.canceled_ids
        assert not gw.amended_orders

        # 2. Large external bid at 0.05189 pushes desired_price to 0.05190 (breaches -0.4%!).
        # Engine MUST clamp desired_price to 0.05188 and HOLD the existing order without canceling!
        clk[0] += 200
        large_book = _book(
            "APE-USDT",
            InstrumentType.MARGIN,
            [("0.05189", "2000"), ("0.05188", str(eng._active_maker_order.remaining_qty_base)), ("0.05187", "2000")],
            [("0.05195", "2000")],
            clk[0],
        )
        eng._store_orderbook(large_book)
        await eng._manage_maker_quote()
        assert eng._active_maker_order is not None
        assert eng._active_maker_order.client_order_id == orig_cid
        assert eng._active_maker_order.price == D("0.05188")
        assert not gw.canceled_ids
        assert not gw.amended_orders
        assert eng.fsm.state == TaskState.RUNNING

        # 3. Perp depth disappears -> engine MUST cancel and pause.
        clk[0] += 300
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051675", "10")], [("0.051685", "10000")], clk[0])
        )
        await eng._manage_maker_quote()
        assert orig_cid in gw.canceled_ids
        assert eng.fsm.state == TaskState.PAUSED_BASIS

    asyncio.run(_run())


# --- Task 3: Static book >3s REST verification vs true stale/empty ---


def test_task3_static_book_verified_via_rest_keeps_order_live():
    async def _run():
        eng, gw, clk = _make_ape_engine()
        t0 = clk[0]
        eng._store_orderbook(
            _book("APE-USDT", InstrumentType.MARGIN, [("0.05187", "2000")], [("0.05195", "2000")], t0)
        )
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051675", "10000")], [("0.051685", "10000")], t0)
        )
        await eng._manage_maker_quote()
        orig_cid = eng._active_maker_order.client_order_id

        # 4s pass with no WS push (ts_ms stays at t0), REST returns valid static book.
        gw.orderbook_override[("APE-USDT", InstrumentType.MARGIN)] = _book(
            "APE-USDT", InstrumentType.MARGIN, [("0.05187", "2000")], [("0.05195", "2000")], t0
        )
        gw.orderbook_override[("APE-USDT-SWAP", InstrumentType.PERP)] = _book(
            "APE-USDT-SWAP", InstrumentType.PERP, [("0.051675", "10000")], [("0.051685", "10000")], t0
        )
        clk[0] = t0 + 4000
        await eng._manage_maker_quote()
        assert eng.fsm.state == TaskState.RUNNING
        assert not gw.canceled_ids
        assert eng._active_maker_order.client_order_id == orig_cid
        assert len(gw.get_orderbook_calls) == 2

        # Next tick within 1.5s cooldown must NOT hammer REST.
        clk[0] = t0 + 4500
        await eng._manage_maker_quote()
        assert len(gw.get_orderbook_calls) == 2

        # After cooldown expires and verified_ts expires (>3s), if REST fails -> cancel & PAUSED_BASIS.
        gw.orderbook_override[("APE-USDT", InstrumentType.MARGIN)] = GatewayError("timeout")
        clk[0] = t0 + 7500
        await eng._manage_maker_quote()
        assert orig_cid in gw.canceled_ids
        assert eng.fsm.state == TaskState.PAUSED_BASIS

    asyncio.run(_run())


def test_task3_directly_injected_stale_book_cancels_immediately():
    async def _run():
        eng, gw, clk = _make_ape_engine()
        t0 = clk[0]
        eng._store_orderbook(
            _book("APE-USDT", InstrumentType.MARGIN, [("0.05187", "2000")], [("0.05195", "2000")], t0)
        )
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051675", "10000")], [("0.051685", "10000")], t0)
        )
        await eng._manage_maker_quote()
        orig_cid = eng._active_maker_order.client_order_id

        # Direct injection of already-stale book (ts_ms=1) must NOT call REST and must cancel.
        await eng._on_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051675", "10000")], [("0.051685", "10000")], 1)
        )
        assert not gw.get_orderbook_calls
        assert orig_cid in gw.canceled_ids
        assert eng.fsm.state == TaskState.PAUSED_BASIS

    asyncio.run(_run())


# --- Task 4.1: Hysteresis band ---


def test_task4_1_hysteresis_holds_through_jitter_and_retreats_on_breach():
    async def _run():
        eng, gw, clk = _make_ape_engine(
            quoting=QuotingConfig(
                pricing_mode=PricingMode.INSIDE_SPREAD,
                single_slice_usdt=D("333"),
                close_premium_pct=D("-0.4"),
                close_premium_hysteresis_pct=D("0.03"),
                max_basis_clamp_distance_bps=D("10"),
            )
        )
        # Enter cleanly at -0.3951% (perp bid 0.051675 vs spot buy 0.05188).
        eng._store_orderbook(
            _book("APE-USDT", InstrumentType.MARGIN, [("0.05187", "2000")], [("0.05195", "2000")], clk[0])
        )
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051675", "10000")], [("0.051685", "10000")], clk[0])
        )
        await eng._manage_maker_quote()
        orig_cid = eng._active_maker_order.client_order_id
        assert eng._active_maker_order.price == D("0.05188")

        # Perp drops 1 tick -> premium at 0.05188 is (0.051665 - 0.05188)/0.05188 = -0.4144%
        # Worse than -0.40%, but inside hysteresis floor -0.43% -> MUST hold!
        clk[0] += 500
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051665", "10000")], [("0.051675", "10000")], clk[0])
        )
        await eng._manage_maker_quote()
        assert eng.fsm.state == TaskState.RUNNING
        assert eng._active_maker_order.client_order_id == orig_cid
        assert not gw.canceled_ids
        assert not gw.amended_orders

        # Perp drops further to 0.051650 -> premium at 0.05188 is -0.4433% < -0.43%
        # Breaches hysteresis floor -> retreats via amend (to 0.05185), NOT cancel!
        clk[0] += 500
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.051650", "10000")], [("0.051660", "10000")], clk[0])
        )
        await eng._manage_maker_quote()
        assert not gw.canceled_ids
        assert len(gw.amended_orders) == 1
        assert gw.amended_orders[0].new_price == D("0.05185")
        assert eng._active_maker_order.price == D("0.05185")

    asyncio.run(_run())


# --- Task 4.2: Hedge-aligned depth & Supervisor depth-aware sizing ---


def test_task4_2_hedge_aligned_depth_allows_thin_perp_book():
    async def _run():
        eng, gw, clk = _make_ape_engine(
            quoting=QuotingConfig(
                pricing_mode=PricingMode.INSIDE_SPREAD,
                single_slice_usdt=D("333"),
                close_premium_pct=D("-0.4"),
            ),
            hedging=HedgingConfig(hedge_threshold_usdt=D("200"), adverse_move_bps=D("12")),
        )
        # Perp top-5 depth = 5000 * 0.05168 ≈ 258 USDT:
        # < single_slice (333 USDT), but > hedge_threshold (200 USDT).
        eng._store_orderbook(
            _book("APE-USDT", InstrumentType.MARGIN, [("0.05187", "10000")], [("0.05195", "10000")], clk[0])
        )
        eng._store_orderbook(
            _book("APE-USDT-SWAP", InstrumentType.PERP, [("0.05168", "5000")], [("0.05169", "5000")], clk[0])
        )
        await eng._manage_maker_quote()
        assert eng.fsm.state == TaskState.RUNNING
        assert eng._active_maker_order is not None
        assert len(gw.placed_orders) == 1

    asyncio.run(_run())


def test_task4_2_supervisor_caps_slice_to_perp_depth(tmp_path):
    async def _run():
        store = SqliteStateStore(tmp_path / "sup.sqlite")
        await store.initialize()

        def _gw_factory(ex_cfg, creds, bus):
            gw = _QuotingTestGateway(ex_cfg, creds, bus)
            gw.spot_pos = D("-50000")
            gw.perp_pos = D("50000")
            # Perp top-5 depth = 5000 * 0.05 = 250 USDT -> 50% cap = 125 USDT
            gw.orderbook_override[("APE-USDT-SWAP", InstrumentType.PERP)] = _book(
                "APE-USDT-SWAP",
                InstrumentType.PERP,
                [("0.05", "5000")],
                [("0.0501", "5000")],
                1_000_000,
            )
            return gw

        sup = TaskSupervisor(
            state_store=store,
            server_env=Environment.DEMO,
            simulated=True,
            state_db_path=str(tmp_path / "sup.sqlite"),
            credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
            gateway_factory=_gw_factory,
        )
        try:
            snap = await sup.close_portfolio_position_now(
                PortfolioCloseNowRequest(
                    spot_symbol="APE-USDT",
                    perp_symbol="APE-USDT-SWAP",
                    direction=ArbDirection.NEGATIVE,
                    target_base_qty=D("20000"),
                    notional_usdt=D("3500"),
                    close_premium_pct=D("-0.4"),
                )
            )
            managed = sup._active_tasks[snap.task_id]
            assert managed.config.quoting.single_slice_usdt == D("125")
            assert managed.config.hedging.hedge_threshold_usdt <= D("75")
            assert managed.config.quoting.close_premium_hysteresis_pct == D("0.03")
            assert managed.config.quoting.min_anchor_notional_usdt == D("12")
            await sup.stop_task(snap.task_id)
        finally:
            await sup.shutdown()

    asyncio.run(_run())


# --- Task 5: Time-decay escalation ---


def test_task5_time_decay_escalation_default_off_and_clamped():
    # Default off
    assert compute_decayed_close_premium_pct(
        base_target_pct=D("-0.4"),
        spot_side=OrderSide.BUY,
        elapsed_ms=3_600_000,
        interval_sec=None,
        step_pct=None,
        worst_pct=None,
    ) == (D("-0.4"), 0)

    # Negative close relaxes downward and clamps at worst_pct
    assert compute_decayed_close_premium_pct(
        base_target_pct=D("-0.4"),
        spot_side=OrderSide.BUY,
        elapsed_ms=120_000,
        interval_sec=60.0,
        step_pct=D("0.05"),
        worst_pct=D("-0.55"),
    ) == (D("-0.50"), 2)
    assert compute_decayed_close_premium_pct(
        base_target_pct=D("-0.4"),
        spot_side=OrderSide.BUY,
        elapsed_ms=600_000,
        interval_sec=60.0,
        step_pct=D("0.05"),
        worst_pct=D("-0.55"),
    ) == (D("-0.55"), 10)

    # Positive close relaxes upward and clamps at worst_pct
    assert compute_decayed_close_premium_pct(
        base_target_pct=D("0.4"),
        spot_side=OrderSide.SELL,
        elapsed_ms=180_000,
        interval_sec=60.0,
        step_pct=D("0.05"),
        worst_pct=D("0.52"),
    ) == (D("0.52"), 3)

    # Engine logs decay event when step applies and resets after update_close_premium
    async def _run():
        eng, gw, clk = _make_ape_engine(
            quoting=QuotingConfig(
                pricing_mode=PricingMode.INSIDE_SPREAD,
                single_slice_usdt=D("333"),
                close_premium_pct=D("-0.4"),
                close_premium_decay_interval_sec=60.0,
                close_premium_decay_step_pct=D("0.05"),
                close_premium_worst_pct=D("-0.55"),
            )
        )
        eng.state_store = SimpleNamespace(save_task_config=AsyncMock())
        assert eng._effective_close_premium_pct(clk[0]) == D("-0.4")
        clk[0] += 60_000
        assert eng._effective_close_premium_pct(clk[0]) == D("-0.45")
        assert any(ev["event_type"] == "close_premium_decay" for ev in eng.recent_events)
        # While in PAUSED_RISK, timer must not advance.
        eng.fsm = TaskStateMachine(initial=TaskState.PAUSED_RISK)
        eng._close_premium_decay_last_ts_ms = None
        clk[0] += 300_000
        assert eng._effective_close_premium_pct(clk[0]) == D("-0.45")
        # Reset on manual update_close_premium.
        eng.fsm = TaskStateMachine(initial=TaskState.RUNNING)
        await eng.update_close_premium(D("-0.35"))
        assert eng._close_premium_decay_accum_ms == 0
        assert eng._effective_close_premium_pct(clk[0]) == D("-0.35")

    asyncio.run(_run())


# --- Task 6: PositionReconciler drift alert throttling & settled-order guard ---


def test_task6_reconciler_throttles_drift_alerts_and_skips_settled_queries():
    async def _run():
        bus = AsyncEventBus()
        gw = _QuotingTestGateway(
            ExchangeConfig(venue=VenueId.OKX),
            ExchangeCredentials("k", "s", "p", simulated=True),
            bus,
        )
        acc = ExposureAccumulator("APE", OrderSide.SELL, HedgingConfig())
        notifier = _RecordingNotifier()
        spot_leg = LegSpec(
            LegType.SPOT, LegRole.MAKER, InstrumentType.MARGIN, "APE-USDT", OrderSide.BUY, MarginMode.CROSS
        )
        perp_leg = LegSpec(
            LegType.PERP, LegRole.TAKER, InstrumentType.PERP, "APE-USDT-SWAP", OrderSide.SELL, MarginMode.CROSS
        )
        reconciler = PositionReconciler(
            gw,
            acc,
            interval_sec=10.0,
            spot_leg=spot_leg,
            perp_leg=perp_leg,
            notifier=notifier,
            task_id="rec-drift",
            drift_alert_cooldown_sec=300.0,
            drift_alert_min_step_base=D("2.0"),
        )
        await reconciler.capture_baseline()
        # Track and settle an order -> subsequent drift cycles must NOT query it again!
        reconciler.track_order(
            client_order_id="settled-1",
            exchange_order_id="ex-1",
            symbol="APE-USDT",
            inst_type=InstrumentType.MARGIN,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
        )
        reconciler.mark_order_settled("settled-1")

        # Borrow interest drift of -2.77 APE
        gw.spot_pos -= D("2.77")
        r1 = await reconciler.reconcile_once(now_ts_ms=10_000)
        assert r1.has_unresolved_drift
        assert len(notifier.alerts) == 1
        assert not gw.get_order_calls
        assert not gw.get_order_fills_calls

        # Repeat 10s later with identical drift -> suppressed!
        r2 = await reconciler.reconcile_once(now_ts_ms=20_000)
        assert r2.has_unresolved_drift
        assert len(notifier.alerts) == 1

        # Small change (< min_step 2.0) within cooldown -> still suppressed!
        gw.spot_pos -= D("1.0")
        await reconciler.reconcile_once(now_ts_ms=30_000)
        assert len(notifier.alerts) == 1

        # Additional hourly borrow interest (>= min_step 2.0) -> alerts again!
        gw.spot_pos -= D("2.5")
        await reconciler.reconcile_once(now_ts_ms=40_000)
        assert len(notifier.alerts) == 2

        # Cooldown expiry (300s later) with same drift -> alerts again with suppressed count!
        await reconciler.reconcile_once(now_ts_ms=340_000)
        assert len(notifier.alerts) == 3

        # Drift cleared -> resets alert state so a new drift alerts immediately.
        gw.spot_pos = D("-50000")
        r_ok = await reconciler.reconcile_once(now_ts_ms=350_000)
        assert not r_ok.has_unresolved_drift
        gw.spot_pos -= D("2.77")
        await reconciler.reconcile_once(now_ts_ms=360_000)
        assert len(notifier.alerts) == 4

    asyncio.run(_run())


# --- Schema backward compatibility ---


def test_legacy_quoting_config_json_deserializes_with_safe_defaults():
    legacy_json = json.dumps(
        {
            "system": {"env": "demo", "log_level": "INFO", "state_db_path": "d.db", "reconcile_interval_sec": 10.0},
            "exchange": {"venue": "okx", "account_mode": "unified_multi_ccy", "margin_mode": "cross", "leverage": 10},
            "task": {
                "task_id": "legacy-1",
                "symbol_base": "APE",
                "symbol_quote": "USDT",
                "spot_symbol": "APE-USDT",
                "perp_symbol": "APE-USDT-SWAP",
                "direction": "negative",
                "action": "close",
                "target_base_qty": "1000",
                "maker_leg": "spot",
            },
            "quoting": {
                "pricing_mode": "inside_spread",
                "offset_bps": "0",
                "post_only": True,
                "single_slice_usdt": "333",
                "requote_tolerance_bps": "1.5",
                "min_requote_interval_ms": 120,
                "chase_immediately_on_undercut": True,
                "max_order_age_sec": 30.0,
                "min_acceptable_basis_bps": "-50",
                "close_premium_pct": "-0.4",
            },
            "hedging": {"hedge_threshold_usdt": "200"},
            "risk": {"hard_max_unhedged_usdt": "1000"},
        }
    )
    cfg = AppConfig.model_validate_json(legacy_json)
    assert cfg.quoting.close_premium_hysteresis_pct == D("0")
    assert cfg.quoting.min_anchor_notional_usdt == D("0")
    assert cfg.quoting.max_basis_clamp_distance_bps == D("5.0")
    assert cfg.quoting.close_premium_decay_interval_sec is None
    assert cfg.quoting.close_premium_decay_step_pct is None
    assert cfg.quoting.close_premium_worst_pct is None

    # Partial decay config must be rejected.
    with pytest.raises(ValueError, match="either all be set"):
        QuotingConfig(close_premium_decay_interval_sec=60.0)
