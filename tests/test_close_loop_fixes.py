"""Regression tests for close base-fee compensation, market close-all, direction locks,
market-order caps (anti-51201), dynamic dust limits, two-stage sweep, interest tolerance,
and resume_task auto_cleanup preservation.
"""

from __future__ import annotations

import asyncio
from contextlib import suppress
from decimal import Decimal
import time
from typing import Any
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient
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
from funding_arb.core.exceptions import PreTradeCheckError
from funding_arb.core.precision import clamp_market_order_qty_base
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
    TickerPriceSnapshot,
    now_ms,
)
from funding_arb.execution.dust import plan_cleanup, sweep_after_close
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.okx.dust import TailBalance
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.exposure import is_cleanup_candidate, min_order_notional_usdt
from funding_arb.server.app import create_app
from funding_arb.storage.state_store import SqliteStateStore

D = Decimal
CREDS = ExchangeCredentials("k", "s", "p", simulated=True)


def _book(symbol: str, inst_type: InstrumentType, bid: str, ask: str, qty: str = "500000") -> OrderBookSnapshot:
    return OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=inst_type,
        bids=(PriceLevel(D(bid), D(qty)),),
        asks=(PriceLevel(D(ask), D(qty)),),
        ts_ms=now_ms(),
    )


class _CloseFeeSimGateway(BaseExchangeGateway):
    """Simulates OKX NEGATIVE/POSITIVE close with base-currency fee deduction on BUY."""

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        symbol_base: str = "APE",
        spot_meta: InstrumentMeta,
        perp_meta: InstrumentMeta,
        spot_book: OrderBookSnapshot,
        perp_book: OrderBookSnapshot,
        buy_base_fee_rate: Decimal = D("0.0007"),
        initial_spot: Decimal = D("-10000"),
        initial_perp: Decimal = D("10000"),
        auto_fill_maker_limit: bool = True,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.symbol_base = symbol_base
        self.spot_meta = spot_meta
        self.perp_meta = perp_meta
        self.spot_book = spot_book
        self.perp_book = perp_book
        self.buy_base_fee_rate = buy_base_fee_rate
        self.positions: dict[str, Decimal] = {"spot": initial_spot, "perp": initial_perp}
        self.auto_fill_maker_limit = auto_fill_maker_limit
        self.placed_orders: list[OrderRequest] = []
        self.canceled_ids: set[str] = set()
        self.orders: dict[str, OrderState] = {}
        self._seq = 0
        self._bg: set[asyncio.Task[Any]] = set()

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
        for t in list(self._bg):
            t.cancel()
        if self._bg:
            await asyncio.gather(*self._bg, return_exceptions=True)

    async def get_instrument_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta:
        if inst_type == InstrumentType.PERP:
            return self.perp_meta
        return InstrumentMeta(
            venue=self.spot_meta.venue,
            symbol=self.spot_meta.symbol,
            inst_type=inst_type,
            base_ccy=self.spot_meta.base_ccy,
            quote_ccy=self.spot_meta.quote_ccy,
            tick_size=self.spot_meta.tick_size,
            lot_size=self.spot_meta.lot_size,
            min_size=self.spot_meta.min_size,
            min_notional=self.spot_meta.min_notional,
            is_contract=self.spot_meta.is_contract,
            contract_val=self.spot_meta.contract_val,
            max_market_size=self.spot_meta.max_market_size,
            max_market_notional=self.spot_meta.max_market_notional,
        )

    async def get_account_health(self) -> AccountHealth:
        return AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=D("100000"),
            available_margin_usd=D("80000"),
            maintenance_margin_usd=D("500"),
            margin_ratio=D("10"),
        )

    async def configure_account_for_arb(
        self, perp_symbol: str, leverage: int, margin_mode: MarginMode
    ) -> None:
        return None

    async def get_net_position_base(self, symbol: str, inst_type: InstrumentType) -> Decimal:
        return self.positions["perp"] if inst_type == InstrumentType.PERP else self.positions["spot"]

    async def get_spot_equity_and_liability(
        self, symbol: str, inst_type: InstrumentType
    ) -> tuple[Decimal, Decimal]:
        eq = self.positions["spot"]
        return eq, max(D("0"), -eq)

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        return self.perp_book if inst_type == InstrumentType.PERP else self.spot_book

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        return FundingSnapshot(
            venue=VenueId.OKX,
            symbol=perp_symbol,
            funding_rate=D("-0.0005"),
            predicted_rate=D("-0.0004"),
            next_funding_ts_ms=now_ms() + 3600_000,
        )

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        return BorrowRateSnapshot(
            venue=VenueId.OKX,
            ccy=ccy,
            hourly_rate=D("0.00001"),
            max_borrowable=D("1000000"),
        )

    async def _fill_order(self, req: OrderRequest, st: OrderState, *, is_maker: bool) -> None:
        await asyncio.sleep(0.005)
        if st.status.is_terminal or req.client_order_id in self.canceled_ids:
            return
        self._seq += 1
        book = self.perp_book if req.inst_type == InstrumentType.PERP else self.spot_book
        px = req.price if req.price is not None else (
            book.best_ask.price if req.side == OrderSide.BUY else book.best_bid.price
        )
        fee = D("0")
        fee_ccy = "USDT"
        if (
            req.inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN}
            and req.side == OrderSide.BUY
            and self.buy_base_fee_rate > 0
        ):
            fee = (req.qty_base * self.buy_base_fee_rate).quantize(D("0.000001"))
            fee_ccy = self.symbol_base
        signed = req.qty_base if req.side == OrderSide.BUY else -req.qty_base
        if req.inst_type == InstrumentType.PERP:
            self.positions["perp"] += signed
        else:
            self.positions["spot"] += signed - (fee if fee_ccy == self.symbol_base else D("0"))
        fill = FillEvent(
            fill_id=f"fl_{self._seq}",
            client_order_id=req.client_order_id,
            exchange_order_id=st.exchange_order_id,
            venue=VenueId.OKX,
            symbol=req.symbol,
            inst_type=req.inst_type,
            leg_type=LegType.PERP if req.inst_type == InstrumentType.PERP else LegType.SPOT,
            leg_role=LegRole.MAKER if req.tag == "arbmaker" else LegRole.TAKER,
            side=req.side,
            fill_price=px,
            fill_qty_base=req.qty_base,
            fee=fee,
            fee_ccy=fee_ccy,
            is_maker=is_maker,
            ts_ms=now_ms(),
        )
        st.filled_qty_base = req.qty_base
        st.avg_fill_price = px
        st.fee_paid = fee
        st.fee_ccy = fee_ccy
        st.status = OrderStatus.FILLED
        st.updated_ts_ms = now_ms()
        await self.event_bus.publish(fill)
        await self.event_bus.publish(st)

    async def place_order(self, req: OrderRequest) -> OrderState:
        self.placed_orders.append(req)
        self._seq += 1
        ex_id = f"ex_{self._seq}"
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
            status=OrderStatus.OPEN,
            created_ts_ms=now_ms(),
            updated_ts_ms=now_ms(),
        )
        self.orders[req.client_order_id] = st
        if req.order_type == OrderType.MARKET or self.auto_fill_maker_limit:
            task = asyncio.create_task(self._fill_order(req, st, is_maker=(req.order_type != OrderType.MARKET)))
            self._bg.add(task)
            task.add_done_callback(self._bg.discard)
        return st

    async def emit_maker_fill(self, client_order_id: str, qty: Decimal) -> None:
        st = self.orders[client_order_id]
        req = next(r for r in self.placed_orders if r.client_order_id == client_order_id)
        self._seq += 1
        fee = D("0")
        fee_ccy = "USDT"
        if st.side == OrderSide.BUY and self.buy_base_fee_rate > 0:
            fee = (qty * self.buy_base_fee_rate).quantize(D("0.000001"))
            fee_ccy = self.symbol_base
        self.positions["spot"] += qty - fee
        px = st.price or self.spot_book.best_bid.price
        fill = FillEvent(
            fill_id=f"mfl_{self._seq}",
            client_order_id=client_order_id,
            exchange_order_id=st.exchange_order_id,
            venue=VenueId.OKX,
            symbol=st.symbol,
            inst_type=st.inst_type,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=st.side,
            fill_price=px,
            fill_qty_base=qty,
            fee=fee,
            fee_ccy=fee_ccy,
            is_maker=True,
            ts_ms=now_ms(),
        )
        st.filled_qty_base += qty
        st.avg_fill_price = px
        st.fee_paid += fee
        st.fee_ccy = fee_ccy
        st.status = OrderStatus.FILLED if st.filled_qty_base >= st.qty_base else OrderStatus.PARTIALLY_FILLED
        st.updated_ts_ms = now_ms()
        await self.event_bus.publish(fill)
        await self.event_bus.publish(st)

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        st = self.orders[req.client_order_id or ""]
        if req.new_price is not None:
            st.price = req.new_price
        return st

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        cid = client_order_id or ""
        self.canceled_ids.add(cid)
        st = self.orders.get(cid)
        if st is not None and not st.status.is_terminal:
            st.status = OrderStatus.CANCELED
            st.updated_ts_ms = now_ms()
            await self.event_bus.publish(st)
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
        return self.orders[client_order_id or ""]

    async def get_open_orders(self, symbol: str, inst_type: InstrumentType) -> list[OrderState]:
        return [o for o in self.orders.values() if o.symbol == symbol and not o.status.is_terminal]

    async def subscribe_market_data(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None

    async def subscribe_private_streams(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        return None


def _ape_metas(
    *,
    max_market_size: Decimal | None = None,
    max_market_notional: Decimal | None = None,
) -> tuple[InstrumentMeta, InstrumentMeta]:
    spot = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="APE-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="APE",
        quote_ccy="USDT",
        tick_size=D("0.0001"),
        lot_size=D("0.1"),
        min_size=D("1"),
        min_notional=D("0"),
        is_contract=False,
        contract_val=D("1"),
        max_market_size=max_market_size,
        max_market_notional=max_market_notional,
    )
    perp = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="APE-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="APE",
        quote_ccy="USDT",
        tick_size=D("0.0001"),
        lot_size=D("1"),
        min_size=D("1"),
        min_notional=D("0"),
        is_contract=True,
        contract_val=D("1"),
        max_market_size=max_market_size,
        max_market_notional=max_market_notional,
    )
    return spot, perp


# =============================================================================
# 1. Negative CLOSE base-currency fee compensation (limit / switch / direct mkt)
# =============================================================================


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["limit", "switch_market", "direct_market"])
async def test_negative_close_compensates_base_fee_across_modes(tmp_path, mode):
    spot_meta, perp_meta = _ape_metas()
    db_path = tmp_path / f"fee_{mode}.sqlite3"
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO, state_db_path=str(db_path)),
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id=f"ape-neg-close-{mode}",
            symbol_base="APE",
            spot_symbol="APE-USDT",
            perp_symbol="APE-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            target_base_qty=D("10000"),
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(
            single_slice_usdt=D("1500"),
            min_acceptable_basis_bps=D("-50"),
        ),
        hedging=HedgingConfig(
            hedge_threshold_usdt=D("200"),
            taker_order_type=TakerOrderMode.MARKET,
            compensate_base_fee=True,
        ),
        risk=RiskConfig(hard_max_unhedged_usdt=D("3000")),
    )
    store = SqliteStateStore(db_path)
    await store.initialize()
    bus = AsyncEventBus()
    gw = _CloseFeeSimGateway(
        cfg.exchange,
        CREDS,
        bus,
        symbol_base="APE",
        spot_meta=spot_meta,
        perp_meta=perp_meta,
        spot_book=_book("APE-USDT", InstrumentType.MARGIN, "0.1000", "0.1001"),
        perp_book=_book("APE-USDT-SWAP", InstrumentType.PERP, "0.1000", "0.1001"),
        buy_base_fee_rate=D("0.0007"),
        initial_spot=D("-10000"),
        initial_perp=D("10000"),
        auto_fill_maker_limit=(mode != "switch_market"),
    )
    engine = ArbitrageExecutionEngine(
        cfg,
        gw,
        bus,
        state_store=store,
        tick_interval_sec=0.02,
        force_market_mode=(mode == "direct_market"),
    )
    runner = asyncio.create_task(engine.start())
    try:
        if mode == "switch_market":
            deadline = asyncio.get_running_loop().time() + 3.0
            while engine._active_maker_order is None and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.01)
            assert engine._active_maker_order is not None
            assert engine._active_maker_order.order_type == OrderType.POST_ONLY
            await engine.enable_market_hedge_mode()
            assert engine.force_market_mode is True
            assert engine.last_quote_target_price is None

        await asyncio.wait_for(runner, timeout=5.0)
        assert engine.fsm.state == TaskState.COMPLETED
        assert engine.accumulator.net_maker_filled_base >= D("10000")
        assert engine.accumulator.gross_maker_filled_base > D("10000")
        assert engine.accumulator.maker_base_fee_paid > D("0")
        assert gw.positions["perp"] == D("0"), f"perp left open: {gw.positions['perp']}"
        assert abs(gw.positions["spot"]) < D("1")
        if mode == "direct_market":
            assert not any(
                o.order_type == OrderType.POST_ONLY for o in gw.placed_orders
            ), "direct_market must not place POST_ONLY order"
            assert engine.last_quote_target_price is None
    finally:
        if not runner.done():
            runner.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await runner
        await gw.close()
        await store.close()


# =============================================================================
# 2. Dynamic < min_order_size dust threshold & two-stage sweep_after_close
# =============================================================================


def test_dynamic_dust_threshold_uses_min_order_size():
    spot_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="CFX-USDT",
        inst_type=InstrumentType.SPOT,
        base_ccy="CFX",
        quote_ccy="USDT",
        tick_size=D("0.0001"),
        lot_size=D("0.1"),
        min_size=D("20"),  # 20 * 0.1 = 2.0 USDT (> 1 USDT!)
        is_contract=False,
        contract_val=D("1"),
    )
    perp_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="CFX-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="CFX",
        quote_ccy="USDT",
        tick_size=D("0.0001"),
        lot_size=D("1"),
        min_size=D("1"),
        is_contract=True,
        contract_val=D("10"),  # 10 * 0.1 = 1.0 USDT
    )
    price = D("0.1")
    spot_min = min_order_notional_usdt(spot_meta, price)
    perp_min = min_order_notional_usdt(perp_meta, price)
    assert spot_min == D("2.0")
    assert perp_min == D("1.0")
    # Default (< 1 USDT) rejects 1.5 USDT debt, dynamic (< spot_min=2.0) accepts it.
    assert not is_cleanup_candidate(D("-15"), D("15"), D("0"), price)
    assert is_cleanup_candidate(
        D("-15"), D("15"), D("0"), price, spot_min_usdt=spot_min, perp_min_usdt=perp_min
    )
    # Above spot_min (2.5 USDT) is rejected and handled by Stage 1 market buyback first.
    assert not is_cleanup_candidate(
        D("-25"), D("25"), D("0"), price, spot_min_usdt=spot_min, perp_min_usdt=perp_min
    )


class _CfxTwoStageAccount:
    """In-memory OKX REST account for CFX excess borrow-interest debt two-stage sweep."""

    def __init__(self) -> None:
        self.price = "0.1"
        self.spot_min_sz = "20"  # 2.0 USDT min order (> 1 USDT!)
        self.debt = D("184")  # 18.4 USDT excess interest debt after paired close
        self.spot = -self.debt
        self.perp = D("0")
        self.pending = False
        self.order_bodies: list[dict[str, Any]] = []
        self.repay_calls: list[dict[str, Any]] = []
        self.convert_calls: list[dict[str, Any]] = []
        self._ord_seq = 0
        self._orders: dict[str, dict[str, Any]] = {}

    async def get(self, path: str, *, params: dict[str, Any] | None = None, **kwargs: Any) -> Any:
        ep = path.split("/")[-1]
        if ep == "config":
            return [{"acctLv": "3", "posMode": "net_mode"}]
        if ep == "risk-state":
            return []
        if ep == "ticker":
            return [{"instId": params["instId"], "askPx": self.price, "bidPx": self.price, "last": self.price}]
        if ep == "balance":
            assert params == {"ccy": "CFX"}
            if self.spot == 0 and self.debt == 0:
                return [{"details": []}]
            return [
                {
                    "details": [
                        {
                            "ccy": "CFX",
                            "eq": str(self.spot),
                            "liab": str(self.debt),
                            "interest": "0",
                            "frozenBal": "0",
                        }
                    ]
                }
            ]
        if ep == "positions":
            if self.perp == 0:
                return []
            return [
                {
                    "instId": "CFX-USDT-SWAP",
                    "ccy": "",
                    "posSide": "net",
                    "pos": str(self.perp / D("10")),
                    "mgnMode": "cross",
                    "markPx": self.price,
                }
            ]
        if ep == "orders-pending":
            return [{"ordId": "p"}] if self.pending else []
        if ep == "instruments":
            swap = params["instType"] == "SWAP"
            return [
                {
                    "instId": params["instId"],
                    "tickSz": "0.0001",
                    "baseCcy": "CFX",
                    "quoteCcy": "USDT",
                    "minSz": "1" if swap else self.spot_min_sz,
                    "lotSz": "1" if swap else "0.1",
                    "ctVal": "10" if swap else "",
                }
            ]
        if ep == "one-click-repay-currency-list-v2":
            return [
                {
                    "debtData": [{"debtCcy": "CFX", "debtAmt": str(self.debt)}] if self.debt > 0 else [],
                    "repayData": [{"repayCcy": "USDT", "repayAmt": "100"}],
                }
            ]
        if ep == "easy-convert-currency-list":
            return [
                {
                    "fromData": [{"fromCcy": "CFX", "fromAmt": str(self.spot)}] if self.spot > 0 else [],
                    "toCcy": ["USDT"],
                }
            ]
        if ep == "order":
            return [self._orders[params["ordId"]]]
        raise AssertionError(path)

    async def post(self, path: str, *, body: dict[str, Any], **kwargs: Any) -> Any:
        if path.endswith("/order"):
            self.order_bodies.append(body)
            self._ord_seq += 1
            oid = str(self._ord_seq)
            if body["instId"] == "CFX-USDT":
                assert body["side"] == "buy"
                assert body["ordType"] == "market"
                assert body["tgtCcy"] == "base_ccy"
                qty = D(body["sz"])
                # Deduct 0.1% base fee, leaving sub-minimum residual debt (< 2.0 USDT)
                net = (qty * D("0.999")).quantize(D("0.0001"))
                self.debt = max(D("0"), self.debt - net)
                self.spot = -self.debt
            else:
                assert body["reduceOnly"] is True
                self.perp = D("0")
            rec = {**body, "ordId": oid, "state": "filled", "accFillSz": body["sz"]}
            self._orders[oid] = rec
            return [{"ordId": oid, "sCode": "0"}]
        if path.endswith("/one-click-repay-v2"):
            self.repay_calls.append(body)
            assert body == {"debtCcy": "CFX", "repayCcyList": ["USDT"]}
            # Repay minimum buy of 20 CFX leaves positive余币
            min_buy = D(self.spot_min_sz)
            self.spot = max(D("0"), min_buy - self.debt)
            self.debt = D("0")
            return [{**body, "ts": "123"}]
        if path.endswith("/easy-convert"):
            self.convert_calls.append(body)
            assert body == {"source": "1", "fromCcy": ["CFX"], "toCcy": "USDT"}
            self.spot = D("0")
            return [{"fromCcy": "CFX", "toCcy": "USDT", "status": "filled"}]
        raise AssertionError(path)


@pytest.mark.asyncio
async def test_two_stage_sweep_clears_excess_interest_debt_with_min_buy_above_1u():
    acc = _CfxTwoStageAccount()
    gw = OkxExchangeGateway(ExchangeConfig(), CREDS, AsyncEventBus())
    gw.http.get, gw.http.post = acc.get, acc.post
    steps: list[str] = []
    final = await sweep_after_close(
        gw,
        "CFX",
        ArbDirection.NEGATIVE,
        TailBalance(spot=acc.spot, debt=acc.debt, perp=acc.perp),
        steps=steps,
        baseline=(D("-64076.7"), D("63892.7")),
    )
    assert final == TailBalance(D("0"), D("0"), D("0"))
    # Stage 1 bought back orderable debt via MARGIN BUY MARKET (tgtCcy="base_ccy")
    assert len(acc.order_bodies) >= 1
    assert acc.order_bodies[0]["instId"] == "CFX-USDT"
    assert acc.order_bodies[0]["side"] == "buy"
    assert acc.order_bodies[0]["tgtCcy"] == "base_ccy"
    # Stage 2 cleared remaining sub-minimum debt via one-click-repay-v2 and converted dust
    assert len(acc.repay_calls) == 1
    assert len(acc.convert_calls) == 1
    assert "市价买回超额负债" in steps
    assert "USDT 还币" in steps
    assert "余币兑换 USDT" in steps


@pytest.mark.asyncio
async def test_plan_cleanup_allows_min_buy_above_1_usdt():
    acc = _CfxTwoStageAccount()
    acc.debt = D("15")  # 1.5 USDT < spot_min_usdt (2.0 USDT)
    acc.spot = -acc.debt
    gw = OkxExchangeGateway(ExchangeConfig(), CREDS, AsyncEventBus())
    gw.http.get, gw.http.post = acc.get, acc.post
    plan = await plan_cleanup(gw, "CFX")
    assert plan.min_buy == D("20")
    assert plan.balance.debt == D("15")


# =============================================================================
# 3. Long-duration limit close borrow-interest tolerance & double-sampling race
# =============================================================================


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case,pre_spot,rec_spot,actual_spot,should_pass",
    [
        # Double-sampling race: slight negative interest drift between precheck and rec.baseline
        ("baseline_race_ok", D("-64076.7"), D("-64077.5"), D("-184.8"), True),
        # Long-duration close accrued 3.2 CFX (~0.32 USDT) negative interest
        ("close_interest_ok", D("-64076.7"), D("-64076.7"), D("-187.2"), True),
        # Positive spot inflow (unexpected external buy/deposit) MUST be rejected
        ("positive_drift_rejected", D("-64076.7"), D("-64076.7"), D("-180.8"), False),
        # Large negative drift (> 5 USDT cap) MUST be rejected
        ("large_negative_rejected", D("-64076.7"), D("-64076.7"), D("-300.0"), False),
    ],
)
async def test_cleanup_after_close_interest_tolerance(
    tmp_path, monkeypatch, case, pre_spot, rec_spot, actual_spot, should_pass
):
    from contextlib import asynccontextmanager
    from funding_arb.server import supervisor as sup_mod

    db = tmp_path / f"{case}.sqlite3"
    store = SqliteStateStore(db)
    await store.initialize()
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO, state_db_path=str(db)),
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id=f"cfx-{case}",
            symbol_base="CFX",
            spot_symbol="CFX-USDT",
            perp_symbol="CFX-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            target_base_qty=D("63892.7"),
        ),
    )
    await store.save_task_config(
        cfg.task.task_id,
        cfg.model_dump_json(),
        state=TaskState.COMPLETED,
        venue=VenueId.OKX,
        spot_symbol="CFX-USDT",
        perp_symbol="CFX-USDT-SWAP",
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.CLOSE,
        maker_leg=LegType.SPOT,
    )
    await store.save_task_baseline(
        cfg.task.task_id,
        venue=VenueId.OKX,
        spot_symbol="CFX-USDT",
        perp_symbol="CFX-USDT-SWAP",
        direction=ArbDirection.NEGATIVE,
        action=ArbAction.CLOSE,
        maker_leg=LegType.SPOT,
        baseline_spot_base=rec_spot,
        baseline_perp_base=D("63892.7"),
        captured_ts_ms=now_ms() - 600_000,  # 10 min ago
    )
    sup = sup_mod.TaskSupervisor(
        state_store=store,
        server_env=Environment.DEMO,
        simulated=True,
        state_db_path=str(db),
        credentials_provider=lambda: CREDS,
    )

    @asynccontextmanager
    async def _guard(ccy, after_close=False):
        yield

    sup.configure_cleanup_guard(_guard)
    sup._symbol_locks[("CFX-USDT", "CFX-USDT-SWAP")] = cfg.task.task_id

    class _FakeAcc:
        def __init__(self):
            self.in_flight_hedge_qty_base = D("0")

        def net_leg_positions(self):
            return D("63892.7"), D("-63892.7")

    class _FakeEng:
        accumulator = _FakeAcc()
        event_bus = AsyncEventBus()

    managed = sup_mod._ManagedTask(
        task_id=cfg.task.task_id,
        config=cfg,
        engine=_FakeEng(),  # type: ignore[arg-type]
        symbol_key=("CFX-USDT", "CFX-USDT-SWAP"),
    )
    managed.cleanup_baseline = (pre_spot, D("63892.7"))
    managed.auto_cleanup_authorized = True

    monkeypatch.setattr(
        sup_mod,
        "read_tail",
        AsyncMock(return_value=TailBalance(spot=actual_spot, debt=abs(actual_spot), perp=D("0"))),
    )
    sweep_mock = AsyncMock(return_value=TailBalance(D("0"), D("0"), D("0")))
    monkeypatch.setattr(sup_mod, "sweep_after_close", sweep_mock)

    gw = AsyncMock()
    gw.get_ticker = AsyncMock(
        return_value=TickerPriceSnapshot(
            symbol="CFX-USDT",
            bid=D("0.1"),
            ask=D("0.1"),
            last=D("0.1"),
        )
    )
    steps: list[str] = []
    if should_pass:
        res = await sup._cleanup_after_close(managed, gw, steps)
        assert res == TailBalance(D("0"), D("0"), D("0"))
        sweep_mock.assert_awaited_once()
    else:
        with pytest.raises(ValueError, match="基线|不一致"):
            await sup._cleanup_after_close(managed, gw, steps)
        sweep_mock.assert_not_awaited()
    await store.close()


# =============================================================================
# 4. resume_task preserves auto_cleanup=True (while startup() stays read-only)
# =============================================================================


def test_resume_task_preserves_auto_cleanup(tmp_path):
    spot_meta, perp_meta = _ape_metas()
    positions = {"spot": D("-1000"), "perp": D("1000")}
    gw_holder: list[_CloseFeeSimGateway] = []

    def gw_factory(cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus) -> _CloseFeeSimGateway:
        gw = _CloseFeeSimGateway(
            cfg,
            creds,
            bus,
            symbol_base="APE",
            spot_meta=spot_meta,
            perp_meta=perp_meta,
            spot_book=_book("APE-USDT", InstrumentType.MARGIN, "0.1000", "0.1001"),
            perp_book=_book("APE-USDT-SWAP", InstrumentType.PERP, "0.1000", "0.1001"),
            buy_base_fee_rate=D("0"),
            initial_spot=positions["spot"],
            initial_perp=positions["perp"],
            auto_fill_maker_limit=False,
        )
        # Share live account position dict across gateway instances
        gw.positions = positions
        gw_holder.append(gw)
        return gw

    app = create_app(
        db_path=tmp_path / "resume_cleanup.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: CREDS,
        gateway_factory=gw_factory,
        portfolio_gateway_factory=gw_factory,
        dashboard_token="",
    )
    with TestClient(app) as client:
        r = client.post(
            "/api/portfolio/close-now?venue=okx&auto_cleanup=true",
            json={
                "spot_symbol": "APE-USDT",
                "perp_symbol": "APE-USDT-SWAP",
                "direction": "negative",
                "target_base_qty": "1000",
                "notional_usdt": "100",
            },
        )
        assert r.status_code == 200, r.text
        tid = r.json()["task_id"]
        sup = app.state.supervisor
        managed = sup._active_tasks[tid]
        # Wait for first limit maker order, partially fill 400, then stop
        deadline = time.monotonic() + 3.0
        while not gw_holder[-1].placed_orders and time.monotonic() < deadline:
            time.sleep(0.01)
        assert gw_holder[-1].placed_orders
        first_cid = gw_holder[-1].placed_orders[0].client_order_id
        asyncio.run_coroutine_threadsafe(
            gw_holder[-1].emit_maker_fill(first_cid, D("400")),
            managed.runner.get_loop(),
        ).result(timeout=2)
        time.sleep(0.1)
        stop_r = client.post(f"/api/tasks/{tid}/stop")
        assert stop_r.status_code == 200, stop_r.text

        # Resume task and verify auto_cleanup_authorized stays True
        resume_r = client.post(f"/api/tasks/{tid}/resume")
        assert resume_r.status_code == 200, resume_r.text
        resumed_managed = sup._active_tasks[tid]
        assert resumed_managed.auto_cleanup_authorized is True
        assert resumed_managed.cleanup_baseline is not None
        audit = client.portal.call(sup.state_store.load_close_audit, tid)
        assert audit is not None and audit.get("auto_cleanup") is True

        # Wait for resumed order and fill remainder -> verify cleanup stays authorized and executes
        deadline = time.monotonic() + 3.0
        while not gw_holder[-1].placed_orders and time.monotonic() < deadline:
            time.sleep(0.01)
        assert gw_holder[-1].placed_orders
        resumed_cid = gw_holder[-1].placed_orders[0].client_order_id
        sweep_called: list[tuple[str, ArbDirection, TailBalance]] = []
        from funding_arb.server import supervisor as sup_mod
        orig_sweep = sup_mod.sweep_after_close
        orig_read_tail = sup_mod.read_tail

        async def _spy_read_tail(gw, ccy):
            return TailBalance(
                spot=positions["spot"],
                debt=max(D("0"), -positions["spot"]),
                perp=positions["perp"],
            )

        async def _spy_sweep(gw, ccy, direction, initial, *, steps, baseline=None):
            sweep_called.append((ccy, direction, initial))
            return TailBalance(D("0"), D("0"), D("0"))

        sup_mod.read_tail = _spy_read_tail
        sup_mod.sweep_after_close = _spy_sweep
        try:
            asyncio.run_coroutine_threadsafe(
                gw_holder[-1].emit_maker_fill(resumed_cid, D("600")),
                resumed_managed.runner.get_loop(),
            ).result(timeout=2)
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                snap = next(t for t in client.get("/api/tasks").json() if t["task_id"] == tid)
                if snap["close_verification"]["status"] != "pending":
                    break
                time.sleep(0.05)
            assert snap["state"] == "COMPLETED", snap
            assert snap["close_verification"]["status"] == "flat", snap["close_verification"]
            assert len(sweep_called) == 1
        finally:
            sup_mod.read_tail = orig_read_tail
            sup_mod.sweep_after_close = orig_sweep

        # Verify startup() crash-recovery audit stays strictly read-only (never calls sweep_after_close)
        sweep_called.clear()
        positions["spot"] = D("-10")
        positions["perp"] = D("10")
        sup_mod.sweep_after_close = _spy_sweep
        try:
            async def _check_restart_readonly():
                await sup.state_store.save_close_audit(
                    tid,
                    scope="portfolio",
                    allocations={},
                    result={"auto_cleanup": True, "status": "pending"},
                )
                await sup.startup()
                return await sup.state_store.load_close_audit(tid)

            restarted_audit = client.portal.call(_check_restart_readonly)
            assert restarted_audit["status"] == "interrupted"
            assert not sweep_called
        finally:
            sup_mod.sweep_after_close = orig_sweep


# =============================================================================
# 5. Direction lock, premium switch-to-market, direct market close & cap clamp
# =============================================================================


def test_direction_conflict_rejected_and_premium_can_switch_to_market(tmp_path):
    spot_meta, perp_meta = _ape_metas()
    gw_holder: list[_CloseFeeSimGateway] = []

    def gw_factory(cfg: ExchangeConfig, creds: ExchangeCredentials, bus: AsyncEventBus) -> _CloseFeeSimGateway:
        gw = _CloseFeeSimGateway(
            cfg,
            creds,
            bus,
            symbol_base="APE",
            spot_meta=spot_meta,
            perp_meta=perp_meta,
            spot_book=_book("APE-USDT", InstrumentType.MARGIN, "0.1000", "0.1001"),
            perp_book=_book("APE-USDT-SWAP", InstrumentType.PERP, "0.0999", "0.1000"),
            buy_base_fee_rate=D("0"),
            initial_spot=D("-10000"),
            initial_perp=D("10000"),
            auto_fill_maker_limit=False,
        )
        gw_holder.append(gw)
        return gw

    app = create_app(
        db_path=tmp_path / "dir_lock.sqlite3",
        server_env=Environment.DEMO,
        credentials_provider=lambda: CREDS,
        gateway_factory=gw_factory,
        portfolio_gateway_factory=gw_factory,
        dashboard_token="",
    )
    with TestClient(app) as client:
        # Live account is NEGATIVE (-10000 / +10000); requesting POSITIVE close MUST fail with 400.
        r_bad = client.post(
            "/api/portfolio/close-now?venue=okx&auto_cleanup=true",
            json={
                "spot_symbol": "APE-USDT",
                "perp_symbol": "APE-USDT-SWAP",
                "direction": "positive",
                "target_base_qty": "10000",
                "notional_usdt": "1000",
            },
        )
        assert r_bad.status_code == 400
        assert "冲突" in r_bad.json()["detail"]
        assert all(not g.placed_orders for g in gw_holder)

        # Start a premium close task that waits (target premium = +1.0% > actual -0.01%)
        r_prem = client.post(
            "/api/portfolio/close-now?venue=okx&auto_cleanup=true",
            json={
                "spot_symbol": "APE-USDT",
                "perp_symbol": "APE-USDT-SWAP",
                "direction": "negative",
                "target_base_qty": "10000",
                "notional_usdt": "1000",
                "close_premium_pct": "1.0",
            },
        )
        assert r_prem.status_code == 200, r_prem.text
        tid = r_prem.json()["task_id"]
        time.sleep(0.15)
        # Switch running premium close directly to dual-market!
        r_sw = client.post(f"/api/tasks/{tid}/market-hedge?venue=okx")
        assert r_sw.status_code == 200, r_sw.text
        assert r_sw.json()["force_market_mode"] is True
        assert r_sw.json()["close_premium_pct"] is None
        # Wait for dual-market execution to finish
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            t = next(x for x in client.get("/api/tasks").json() if x["task_id"] == tid)
            if t["state"] == "COMPLETED":
                break
            time.sleep(0.05)
        assert t["state"] == "COMPLETED", t


@pytest.mark.asyncio
async def test_engine_close_order_invariants_block_wrong_side(tmp_path):
    spot_meta, perp_meta = _ape_metas()
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO, state_db_path=str(tmp_path / "inv.sqlite3")),
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id="inv-test",
            symbol_base="APE",
            spot_symbol="APE-USDT",
            perp_symbol="APE-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            target_base_qty=D("100"),
        ),
    )
    bus = AsyncEventBus()
    gw = _CloseFeeSimGateway(
        cfg.exchange,
        CREDS,
        bus,
        symbol_base="APE",
        spot_meta=spot_meta,
        perp_meta=perp_meta,
        spot_book=_book("APE-USDT", InstrumentType.MARGIN, "0.1000", "0.1001"),
        perp_book=_book("APE-USDT-SWAP", InstrumentType.PERP, "0.1000", "0.1001"),
    )
    engine = ArbitrageExecutionEngine(cfg, gw, bus)
    # Wrong side on NEGATIVE close spot leg (SELL instead of BUY)
    with pytest.raises(PreTradeCheckError, match="BUY"):
        engine._assert_close_order_invariants(
            OrderRequest(
                client_order_id="bad1",
                venue=VenueId.OKX,
                symbol="APE-USDT",
                inst_type=InstrumentType.MARGIN,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                qty_base=D("100"),
            )
        )
    # Wrong perp reduce_only on NEGATIVE close
    with pytest.raises(PreTradeCheckError, match="reduceOnly"):
        engine._assert_close_order_invariants(
            OrderRequest(
                client_order_id="bad2",
                venue=VenueId.OKX,
                symbol="APE-USDT-SWAP",
                inst_type=InstrumentType.PERP,
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                qty_base=D("100"),
                reduce_only=False,
            )
        )
    await gw.close()


@pytest.mark.asyncio
async def test_market_close_clamps_max_market_notional_and_splits_batches(tmp_path):
    spot_meta, perp_meta = _ape_metas(
        max_market_size=D("100000"),
        max_market_notional=D("4900"),
    )
    # At price 0.1, 4900 * 0.99 / 0.1 = 48510 APE per market order.
    max_allowed = clamp_market_order_qty_base(D("100000"), spot_meta, D("0.1"))
    assert max_allowed == D("48510")

    db_path = tmp_path / "cap_clamp.sqlite3"
    cfg = AppConfig(
        system=SystemConfig(env=Environment.DEMO, state_db_path=str(db_path)),
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id="ape-cap-clamp",
            symbol_base="APE",
            spot_symbol="APE-USDT",
            perp_symbol="APE-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            target_base_qty=D("80000"),  # 8000 USDT > 4900 USDT single-order cap!
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(
            single_slice_usdt=D("8000"),  # intentionally larger than 4900 cap
            min_acceptable_basis_bps=D("-50"),
        ),
        hedging=HedgingConfig(
            hedge_threshold_usdt=D("200"),
            taker_order_type=TakerOrderMode.MARKET,
            compensate_base_fee=False,
        ),
        risk=RiskConfig(hard_max_unhedged_usdt=D("10000")),
    )
    store = SqliteStateStore(db_path)
    await store.initialize()
    bus = AsyncEventBus()
    gw = _CloseFeeSimGateway(
        cfg.exchange,
        CREDS,
        bus,
        symbol_base="APE",
        spot_meta=spot_meta,
        perp_meta=perp_meta,
        spot_book=_book("APE-USDT", InstrumentType.MARGIN, "0.1000", "0.1000", qty="200000"),
        perp_book=_book("APE-USDT-SWAP", InstrumentType.PERP, "0.1000", "0.1000", qty="200000"),
        buy_base_fee_rate=D("0"),
        initial_spot=D("-80000"),
        initial_perp=D("80000"),
    )
    engine = ArbitrageExecutionEngine(
        cfg, gw, bus, state_store=store, tick_interval_sec=0.02, force_market_mode=True
    )
    runner = asyncio.create_task(engine.start())
    try:
        await asyncio.wait_for(runner, timeout=8.0)
        assert engine.fsm.state == TaskState.COMPLETED
        assert gw.positions["spot"] == D("0")
        assert gw.positions["perp"] == D("0")
        maker_orders = [o for o in gw.placed_orders if o.tag == "arbmaker"]
        taker_orders = [o for o in gw.placed_orders if o.tag == "arbtaker"]
        assert len(maker_orders) >= 2
        assert len(taker_orders) >= 2
        # No single market order exceeds 4900 * 0.99 / 0.1 = 48510 APE
        for o in maker_orders + taker_orders:
            assert o.qty_base <= D("48510"), f"order exceeded market cap: {o}"
            assert o.order_type == OrderType.MARKET
    finally:
        if not runner.done():
            runner.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await runner
        await gw.close()
        await store.close()
