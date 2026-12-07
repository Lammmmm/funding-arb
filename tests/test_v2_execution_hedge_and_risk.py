"""Tests for V2 execution hardening: partial fills, hedge failure, timeout/WS guard, forced repay/ADL, and close verify."""

from decimal import Decimal

import pytest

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
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import NetworkTransientError
from funding_arb.core.types import (
    AccountHealth,
    FillEvent,
    InstrumentMeta,
    LegSpec,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PerpPositionSnapshot,
    PriceLevel,
    SpotBalanceSnapshot,
)
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.hedge_metrics import HedgeLatencyTracker
from funding_arb.execution.hedger import TakerHedger
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.risk.position_manager import PositionRiskManager
from funding_arb.risk.unwind import repay_unused_borrowed_asset


class _ScriptedGateway(BaseExchangeGateway):
    def __init__(self, bus: AsyncEventBus) -> None:
        super().__init__(ExchangeConfig(venue=VenueId.OKX), None, bus)  # type: ignore[arg-type]
        self.placed: list[OrderRequest] = []
        self.canceled: list[str] = []
        self.timeout_first_taker = False
        self.fail_all_takers = False
        self.spot_balance = SpotBalanceSnapshot(
            VenueId.OKX, "SOL", Decimal("0"), Decimal("0"), Decimal("0")
        )
        self.perp_pos = Decimal("0")
        self.repaid_calls: list[tuple[str, str, Decimal]] = []

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(VenueId.OKX, True, True, True, False)

    async def connect(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        if inst_type == InstrumentType.PERP:
            return InstrumentMeta(
                VenueId.OKX, symbol, inst_type, "SOL", "USDT",
                Decimal("0.01"), Decimal("1"), Decimal("1"), is_contract=True, contract_val=Decimal("1"),
            )
        return InstrumentMeta(
            VenueId.OKX, symbol, inst_type, "SOL", "USDT",
            Decimal("0.01"), Decimal("0.01"), Decimal("0.1"),
        )

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(VenueId.OKX, Decimal("10000"), Decimal("8000"), Decimal("100"), Decimal("20"))

    async def get_account_health_and_balances(self):
        return await self.get_account_health(), {"SOL": self.spot_balance}

    async def configure_account_for_arb(self, perp_symbol, leverage, margin_mode) -> None:
        return None

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        return self.perp_pos if inst_type == InstrumentType.PERP else self.spot_balance.equity_base

    async def get_orderbook(self, symbol: str, inst_type: InstrumentType, depth: int = 5) -> OrderBookSnapshot:
        return OrderBookSnapshot(
            VenueId.OKX, symbol,
            bids=(PriceLevel(Decimal("100"), Decimal("50")),),
            asks=(PriceLevel(Decimal("100.1"), Decimal("50")),),
            inst_type=inst_type,
        )

    async def get_funding_snapshot(self, perp_symbol: str):
        raise NotImplementedError

    async def get_borrow_rate(self, ccy: str):
        raise NotImplementedError

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed.append(req)
        if req.tag == "arbtaker":
            if self.timeout_first_taker:
                self.timeout_first_taker = False
                raise NetworkTransientError("timeout", outcome_unknown=True)
            if self.fail_all_takers:
                from funding_arb.core.exceptions import InsufficientMarginError
                raise InsufficientMarginError("rejected", code="51008")
        return OrderState(
            client_order_id=req.client_order_id,
            exchange_order_id=f"ex-{len(self.placed)}",
            venue=VenueId.OKX,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=req.price or Decimal("100"),
            qty_base=req.qty_base,
            filled_qty_base=req.qty_base if req.order_type == OrderType.MARKET else Decimal("0"),
            avg_fill_price=Decimal("100"),
            status=OrderStatus.FILLED if req.order_type == OrderType.MARKET else OrderStatus.OPEN,
        )

    async def amend_order(self, req):
        raise NotImplementedError

    async def cancel_order(self, symbol, inst_type, *, client_order_id=None, exchange_order_id=None) -> bool:
        self.canceled.append(client_order_id or exchange_order_id or "")
        return True

    async def cancel_all_orders(self, symbol, inst_type) -> int:
        return 0

    async def get_order(self, symbol, inst_type, *, client_order_id=None, exchange_order_id=None) -> OrderState:
        for req in self.placed:
            if req.client_order_id == client_order_id:
                return OrderState(
                    client_order_id=req.client_order_id,
                    exchange_order_id="ex-1",
                    venue=VenueId.OKX,
                    symbol=symbol,
                    inst_type=inst_type,
                    side=req.side,
                    order_type=req.order_type,
                    price=req.price or Decimal("100"),
                    qty_base=req.qty_base,
                    filled_qty_base=req.qty_base,
                    avg_fill_price=Decimal("100"),
                    status=OrderStatus.FILLED,
                )
        raise AssertionError("not found")

    async def get_open_orders(self, symbol, inst_type):
        return []

    async def subscribe_market_data(self, instruments) -> None:
        return None

    async def subscribe_private_streams(self, instruments) -> None:
        return None

    async def spot_manual_borrow_repay(self, ccy: str, side: str, amt: Decimal, *, authorized: bool = False):
        self.repaid_calls.append((ccy, side, amt))
        self.spot_balance = SpotBalanceSnapshot(VenueId.OKX, ccy, Decimal("0"), Decimal("0"), Decimal("0"))
        return {"ccy": ccy, "amt": str(amt)}


@pytest.mark.asyncio
async def test_api_timeout_succeeded_no_duplicate_order_and_partial_fill_hedges_only_filled_qty() -> None:
    bus = AsyncEventBus()
    gw = _ScriptedGateway(bus)
    gw.timeout_first_taker = True
    taker_meta = await gw.get_instrument_meta("SOL-USDT-SWAP", InstrumentType.PERP)
    taker_leg = LegSpec(LegType.PERP, LegRole.TAKER, InstrumentType.PERP, "SOL-USDT-SWAP", OrderSide.BUY, reduce_only=False, margin_mode="cross")  # type: ignore[arg-type]
    acc = ExposureAccumulator("SOL", OrderSide.BUY, HedgingConfig(hedge_threshold_usdt=Decimal("200")))

    # Spot sell 30% partial fill of 10 SOL = 3 SOL
    acc.record_fill(
        FillEvent(
            fill_id="f-partial-30",
            client_order_id="mkr1",
            exchange_order_id="exm1",
            venue=VenueId.OKX,
            symbol="SOL-USDT",
            inst_type=InstrumentType.MARGIN,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=OrderSide.SELL,
            fill_price=Decimal("100"),
            fill_qty_base=Decimal("3"),
            fee=Decimal("0.01"),
            fee_ccy="USDT",
            is_maker=True,
        )
    )
    decision = acc.evaluate_hedge(taker_meta=taker_meta, mark_or_mid_price=Decimal("100"), now_ts_ms=1000)
    assert decision.should_hedge is True
    assert decision.hedge_qty_base == Decimal("3")  # hedges ONLY the 30% filled!

    hedger = TakerHedger(gw, taker_leg, taker_meta, acc, HedgingConfig())
    state = await hedger.execute_hedge(decision.hedge_qty_base)
    assert state.status == OrderStatus.FILLED
    # Timed out on HTTP, verified succeeded via get_order -> MUST NOT send a duplicate 2nd order!
    assert len(gw.placed) == 1
    assert acc.in_flight_hedge_qty_base == Decimal("0")


@pytest.mark.asyncio
async def test_unused_borrowed_asset_repay_and_ws_disconnect_guard() -> None:
    bus = AsyncEventBus()
    gw = _ScriptedGateway(bus)
    # Borrowed 5 SOL, sold 0 -> cash=5, liab=5
    res = await repay_unused_borrowed_asset(
        gw,
        "SOL",
        balance=SpotBalanceSnapshot(VenueId.OKX, "SOL", Decimal("0"), Decimal("5"), Decimal("5")),
        authorized=True,
    )
    assert res["action"] == "manual_repaid"
    assert res["repaid_amount"] == "5"
    assert gw.repaid_calls == [("SOL", "repay", Decimal("5"))]

    # WS disconnect pauses engine & requires reconcile on reconnect
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO),
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id="ws-guard-01", symbol_base="SOL", symbol_quote="USDT",
            spot_symbol="SOL-USDT", perp_symbol="SOL-USDT-SWAP",
            direction=ArbDirection.NEGATIVE, action=ArbAction.OPEN,
            target_notional_usdt=Decimal("1000"),
        ),
        quoting=QuotingConfig(single_slice_usdt=Decimal("500")),
        hedging=HedgingConfig(hedge_threshold_usdt=Decimal("200")),
        risk=RiskConfig(hard_max_unhedged_usdt=Decimal("2500")),
    )
    engine = ArbitrageExecutionEngine(cfg, gw, bus)
    await engine._transition_to(TaskState.PRE_CHECKING, "test")
    await engine._transition_to(TaskState.RUNNING, "test")
    await engine.on_ws_disconnected(is_private=True)
    assert engine.fsm.state == TaskState.PAUSED_RISK
    assert engine.last_state_reason == "ws_disconnected"
    await engine.on_ws_reconnected(is_private=True)
    assert engine._paused_for_ws_disconnect is False
    assert engine._ws_reconnected_needs_reconcile is True


def test_hedge_latency_tracker_p50_p95_p99_and_3s_timeout() -> None:
    tracker = HedgeLatencyTracker(timeout_ms=3000)
    for idx, dur in enumerate((120, 200, 350, 800, 3500)):
        tracker.record_sample(
            task_id="t1",
            symbol="SOL-USDT-SWAP",
            maker_fill_ts_ms=1000 + idx * 10000,
            taker_submit_ts_ms=1050 + idx * 10000,
            taker_done_ts_ms=1000 + idx * 10000 + dur,
            slippage_bps=Decimal("2"),
            unhedged_usdt=Decimal("300"),
            succeeded=True,
        )
    s = tracker.summary()
    assert s.sample_count == 5
    assert s.p50_total_ms == 350
    assert s.p95_total_ms == 3500
    assert s.timeout_breach_count == 1


@pytest.mark.asyncio
async def test_position_risk_manager_detects_adl_forced_repay_and_verifies_close_interest() -> None:
    bus = AsyncEventBus()
    gw = _ScriptedGateway(bus)
    mgr = PositionRiskManager()
    health = AccountHealth(VenueId.OKX, Decimal("10000"), Decimal("8000"), Decimal("100"), Decimal("20"))

    # Snapshot 1: hedged -10 SOL spot / +10 SOL perp
    bal1 = {"SOL": SpotBalanceSnapshot(VenueId.OKX, "SOL", Decimal("-10"), Decimal("0"), Decimal("10"))}
    pos1 = [PerpPositionSnapshot(VenueId.OKX, "SOL-USDT-SWAP", "SOL", "USDT", Decimal("10"), mark_price=Decimal("100"), adl_level=2)]
    r1 = mgr.evaluate_positions(health=health, balances=bal1, swap_positions=pos1)
    assert r1[0].passive_reduction_detected is False

    # Snapshot 2: perp reduced from 10 to 4 via ADL while spot stayed -10
    pos2 = [PerpPositionSnapshot(VenueId.OKX, "SOL-USDT-SWAP", "SOL", "USDT", Decimal("4"), mark_price=Decimal("100"), adl_level=5)]
    r2 = mgr.evaluate_positions(health=health, balances=bal1, swap_positions=pos2)
    assert r2[0].passive_reduction_detected is True
    assert r2[0].exit_signal == "emergency_exposure"
    assert r2[0].net_delta_base == Decimal("-6")

    # Post-close residual interest prevents CLOSED until repaid
    gw.spot_balance = SpotBalanceSnapshot(VenueId.OKX, "SOL", Decimal("-0.01"), Decimal("0"), Decimal("0"), interest_base=Decimal("0.01"))
    chk_fail = await mgr.verify_position_closed_and_repaid(
        gw, base_ccy="SOL", spot_symbol="SOL-USDT", perp_symbol="SOL-USDT-SWAP"
    )
    assert chk_fail["can_close"] is False
    assert chk_fail["checks"]["interest_repaid"] is False

    # Clean balance -> can_close True
    gw.spot_balance = SpotBalanceSnapshot(VenueId.OKX, "SOL", Decimal("0"), Decimal("0"), Decimal("0"), interest_base=Decimal("0"))
    chk_ok = await mgr.verify_position_closed_and_repaid(
        gw, base_ccy="SOL", spot_symbol="SOL-USDT", perp_symbol="SOL-USDT-SWAP"
    )
    assert chk_ok["can_close"] is True
