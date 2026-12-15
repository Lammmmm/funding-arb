"""Regression tests for live close-execution issues observed on OKX BABY/BIGTIME closes."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from decimal import Decimal
import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from test_p0_execution_safety import _SafetyMockGateway, _cfg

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
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TakerOrderMode,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AmendOrderRequest,
    FillEvent,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PriceLevel,
    now_ms,
)
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.execution.hedger import TakerHedger
from funding_arb.execution.state_machine import TaskStateMachine
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.gateways.okx.mapper import build_okx_order_payload, parse_okx_instrument_meta
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
from funding_arb.gateways.okx.ws_manager import OkxWsManager
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.leg_planner import build_leg_plan
from okx_test_transport import OkxMockTransport


def _baby_close_cfg(
    *,
    task_id: str = "okx-baby-neg-close-test",
    target_base_qty: str = "10000",
    single_slice_usdt: str = "100",
    hedge_threshold_usdt: str = "60",
    hard_max_unhedged_usdt: str = "500",
    db_path: str = "data/test.sqlite3",
) -> AppConfig:
    return AppConfig(
        system=SystemConfig(state_db_path=db_path, reconcile_interval_sec=10.0),
        exchange=ExchangeConfig(venue=VenueId.OKX, margin_mode=MarginMode.CROSS, leverage=10),
        task=TaskTargetConfig(
            task_id=task_id,
            symbol_base="BABY",
            spot_symbol="BABY-USDT",
            perp_symbol="BABY-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            target_base_qty=Decimal(target_base_qty),
            maker_leg=LegType.SPOT,
        ),
        quoting=QuotingConfig(
            single_slice_usdt=Decimal(single_slice_usdt),
            min_acceptable_basis_bps=Decimal("-50.0"),
        ),
        hedging=HedgingConfig(
            hedge_threshold_usdt=Decimal(hedge_threshold_usdt),
            taker_order_type=TakerOrderMode.MARKET,
            max_hedge_retries=3,
            retry_backoff_ms=20,
            compensate_base_fee=True,
        ),
        risk=RiskConfig(
            hard_max_unhedged_usdt=Decimal(hard_max_unhedged_usdt),
            min_margin_ratio=None,
            auto_unwind_on_hedge_fail=True,
        ),
    )


def _make_okx_gateway(handler: Any) -> OkxExchangeGateway:
    cfg = ExchangeConfig(
        venue=VenueId.OKX,
        margin_mode=MarginMode.CROSS,
        leverage=10,
    )
    creds = ExchangeCredentials("k", "s", "p", simulated=False)
    bus = AsyncEventBus()
    return OkxExchangeGateway(cfg, creds, bus, http_transport=OkxMockTransport(handler))


def _baby_margin_meta(*, inst_id_code: int | None = 112233) -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BABY-USDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="BABY",
        quote_ccy="USDT",
        tick_size=Decimal("0.000001"),
        lot_size=Decimal("0.1"),
        min_size=Decimal("10"),
        is_contract=False,
        contract_val=Decimal("1"),
        inst_id_code=inst_id_code,
    )


def _baby_perp_meta(*, inst_id_code: int | None = 445566) -> InstrumentMeta:
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BABY-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="BABY",
        quote_ccy="USDT",
        tick_size=Decimal("0.000001"),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        is_contract=True,
        contract_val=Decimal("10"),
        inst_id_code=inst_id_code,
    )


def test_parse_inst_id_code_and_ws_amend_uses_integer_code_or_rest_fallback() -> None:
    raw_valid = {
        "instType": "MARGIN",
        "instId": "BABY-USDT",
        "baseCcy": "BABY",
        "quoteCcy": "USDT",
        "tickSz": "0.000001",
        "lotSz": "0.1",
        "minSz": "10",
        "instIdCode": "123456",
    }
    meta_valid = parse_okx_instrument_meta(raw_valid, InstrumentType.MARGIN)
    assert meta_valid.inst_id_code == 123456

    raw_empty = {**raw_valid, "instIdCode": ""}
    assert parse_okx_instrument_meta(raw_empty, InstrumentType.MARGIN).inst_id_code is None
    raw_missing = {k: v for k, v in raw_valid.items() if k != "instIdCode"}
    assert parse_okx_instrument_meta(raw_missing, InstrumentType.MARGIN).inst_id_code is None

    async def _run() -> None:
        ws_sent: list[dict[str, Any]] = []
        rest_posted: list[dict[str, Any]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/api/v5/trade/amend-order":
                body = json.loads(request.content.decode("utf-8"))
                rest_posted.append(body)
                return httpx.Response(
                    200,
                    json={"code": "0", "data": [{"sCode": "0", "clOrdId": body["clOrdId"], "ordId": "ex1"}]},
                )
            return httpx.Response(200, json={"code": "0", "data": []})

        gw = _make_okx_gateway(handler)
        gw.rate_limiter = OkxRateLimiter()
        gw.ws._private_authed = True

        async def _ws_send(raw: str) -> None:
            frame = json.loads(raw)
            ws_sent.append(frame)
            await gw.ws.handle_private_message(
                json.dumps(
                    {
                        "id": frame["id"],
                        "op": "amend-order",
                        "code": "0",
                        "data": [{"sCode": "0", "clOrdId": "mkr1", "ordId": "ex1"}],
                    }
                )
            )

        gw.ws._private_ws = SimpleNamespace(send=_ws_send)

        # 1. With inst_id_code -> WS amend sends integer instIdCode and omits instId
        gw.get_instrument_meta = AsyncMock(return_value=meta_valid)
        await gw.amend_order(
            AmendOrderRequest(
                venue=VenueId.OKX,
                symbol="BABY-USDT",
                inst_type=InstrumentType.MARGIN,
                client_order_id="mkr1",
                new_price=Decimal("0.004321"),
                side=OrderSide.BUY,
            )
        )
        assert len(ws_sent) == 1
        assert ws_sent[0]["args"][0]["instIdCode"] == 123456
        assert "instId" not in ws_sent[0]["args"][0]
        assert rest_posted == []

        # 2. Without inst_id_code -> skips WS and uses REST with instId
        meta_no_code = replace(meta_valid, inst_id_code=None)
        gw.get_instrument_meta = AsyncMock(return_value=meta_no_code)
        await gw.amend_order(
            AmendOrderRequest(
                venue=VenueId.OKX,
                symbol="BABY-USDT",
                inst_type=InstrumentType.MARGIN,
                client_order_id="mkr1",
                new_price=Decimal("0.004322"),
                side=OrderSide.BUY,
            )
        )
        assert len(ws_sent) == 1
        assert len(rest_posted) == 1
        assert rest_posted[0]["instId"] == "BABY-USDT"
        assert "instIdCode" not in rest_posted[0]

    asyncio.run(_run())


@pytest.mark.parametrize("acct_lv", ["3", "4"])
@pytest.mark.parametrize("side", [OrderSide.BUY, OrderSide.SELL])
def test_cross_margin_market_order_in_multi_ccy_uses_tgtccy_base_without_ccy(
    acct_lv: str,
    side: OrderSide,
) -> None:
    posted: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v5/public/instruments":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instType": "MARGIN",
                            "instId": "BABY-USDT",
                            "baseCcy": "BABY",
                            "quoteCcy": "USDT",
                            "tickSz": "0.000001",
                            "lotSz": "0.1",
                            "minSz": "10",
                            "instIdCode": "123456",
                        }
                    ],
                },
            )
        if path == "/api/v5/account/config":
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"acctLv": acct_lv, "posMode": "net_mode"}]},
            )
        if path == "/api/v5/trade/order":
            body = json.loads(request.content.decode("utf-8"))
            posted.append(body)
            return httpx.Response(
                200,
                json={"code": "0", "data": [{"sCode": "0", "clOrdId": body["clOrdId"], "ordId": "o1"}]},
            )
        return httpx.Response(200, json={"code": "0", "data": []})

    async def _run() -> None:
        gw = _make_okx_gateway(handler)
        await gw.connect()
        try:
            await gw.place_order(
                OrderRequest(
                    client_order_id="mkm_baby_1",
                    venue=VenueId.OKX,
                    symbol="BABY-USDT",
                    inst_type=InstrumentType.MARGIN,
                    side=side,
                    order_type=OrderType.MARKET,
                    qty_base=Decimal("76923"),
                    margin_mode=MarginMode.CROSS,
                    auto_borrow_repay=True,
                )
            )
        finally:
            await gw.close()

    asyncio.run(_run())
    assert len(posted) == 1
    payload = posted[0]
    assert payload["tdMode"] == "cross"
    assert payload["ordType"] == "market"
    assert payload["sz"] == "76923"
    assert payload["tgtCcy"] == "base_ccy"
    assert "ccy" not in payload


def test_single_ccy_or_isolated_or_limit_margin_keeps_ccy_usdt_and_no_tgtccy() -> None:
    meta = _baby_margin_meta()

    # Single-currency margin (spot_td_mode="cash") cross market buy
    p_single = build_okx_order_payload(
        OrderRequest(
            client_order_id="c1",
            venue=VenueId.OKX,
            symbol="BABY-USDT",
            inst_type=InstrumentType.MARGIN,
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            qty_base=Decimal("1000"),
            margin_mode=MarginMode.CROSS,
            auto_borrow_repay=True,
        ),
        meta,
        spot_td_mode="cash",
    )
    assert p_single["ccy"] == "USDT"
    assert "tgtCcy" not in p_single

    # Isolated margin market buy even if spot_td_mode="cross"
    p_iso = build_okx_order_payload(
        OrderRequest(
            client_order_id="c2",
            venue=VenueId.OKX,
            symbol="BABY-USDT",
            inst_type=InstrumentType.MARGIN,
            side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            qty_base=Decimal("1000"),
            margin_mode=MarginMode.ISOLATED,
            auto_borrow_repay=True,
        ),
        meta,
        spot_td_mode="cross",
    )
    assert p_iso["tdMode"] == "isolated"
    assert p_iso["ccy"] == "USDT"
    assert "tgtCcy" not in p_iso

    # Cross margin POST_ONLY limit order even if spot_td_mode="cross"
    p_limit = build_okx_order_payload(
        OrderRequest(
            client_order_id="c3",
            venue=VenueId.OKX,
            symbol="BABY-USDT",
            inst_type=InstrumentType.MARGIN,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            qty_base=Decimal("1000"),
            price=Decimal("0.0043"),
            margin_mode=MarginMode.CROSS,
            auto_borrow_repay=True,
        ),
        meta,
        spot_td_mode="cross",
    )
    assert p_limit["ccy"] == "USDT"
    assert "tgtCcy" not in p_limit


def test_margin_ws_subscribes_both_margin_and_spot_and_normalizes_fill_dedup(tmp_path) -> None:
    sent_subs: list[dict[str, Any]] = []

    class AckWs:
        def __init__(self) -> None:
            self._q: asyncio.Queue[str] = asyncio.Queue()
            self.closed = False

        async def send(self, raw: str) -> None:
            frame = json.loads(raw)
            if frame.get("op") == "login":
                await self._q.put(json.dumps({"event": "login", "code": "0", "msg": ""}))
            elif frame.get("op") == "subscribe":
                for arg in frame.get("args", []):
                    sent_subs.append(arg)
                    await self._q.put(json.dumps({"event": "subscribe", "arg": arg}))

        async def recv(self) -> str:
            return await self._q.get()

        async def close(self) -> None:
            self.closed = True

    ws_holder: list[AckWs] = []

    @asynccontextmanager
    async def fake_connect(url: str, **kwargs: Any):
        ws = AckWs()
        ws_holder.append(ws)
        yield ws

    async def _run() -> None:
        bus = AsyncEventBus()
        margin_meta = _baby_margin_meta()
        perp_meta = _baby_perp_meta()
        ws_mgr = OkxWsManager(
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            connect_fn=fake_connect,
            subscribe_timeout_sec=1.0,
            meta_registry={
                ("BABY-USDT", InstrumentType.MARGIN): margin_meta,
                ("BABY-USDT-SWAP", InstrumentType.PERP): perp_meta,
            },
        )
        ws_mgr.register_instrument_role("BABY-USDT", InstrumentType.MARGIN, LegRole.MAKER)

        await ws_mgr.subscribe_orders(
            [("BABY-USDT", InstrumentType.MARGIN), ("BABY-USDT-SWAP", InstrumentType.PERP)]
        )
        assert {"channel": "orders", "instType": "MARGIN", "instId": "BABY-USDT"} in sent_subs
        assert {"channel": "orders", "instType": "SPOT", "instId": "BABY-USDT"} in sent_subs
        assert {"channel": "orders", "instType": "SWAP", "instId": "BABY-USDT-SWAP"} in sent_subs

        # Attach engine + SqliteStateStore and simulate a SPOT-tagged WS fill for a MARGIN order
        db_path = tmp_path / "margin-ws.sqlite3"
        store = SqliteStateStore(db_path)
        await store.initialize()
        cfg = _baby_close_cfg(
            task_id="okx-baby-neg-close-ws",
            target_base_qty="10000",
            db_path=str(db_path),
        )
        await store.save_task_config(
            cfg.task.task_id,
            cfg.model_dump_json(),
            state=TaskState.RUNNING,
            venue=VenueId.OKX,
            spot_symbol="BABY-USDT",
            perp_symbol="BABY-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            maker_leg=LegType.SPOT,
        )
        gw = _SafetyMockGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            margin_meta,
            perp_meta,
        )
        eng = ArbitrageExecutionEngine(cfg, gw, bus, state_store=store)
        eng.fsm = TaskStateMachine(initial=TaskState.RUNNING)
        eng._maker_meta = eng._spot_meta = margin_meta
        eng._taker_meta = eng._perp_meta = perp_meta
        bus.subscribe(OrderState, eng._on_order_state)
        bus.subscribe(FillEvent, eng._on_fill)

        req = OrderRequest(
            client_order_id="mkr_baby_ws_1",
            venue=VenueId.OKX,
            symbol="BABY-USDT",
            inst_type=InstrumentType.MARGIN,
            side=OrderSide.BUY,
            order_type=OrderType.POST_ONLY,
            qty_base=Decimal("5000"),
            price=Decimal("0.0043"),
            margin_mode=MarginMode.CROSS,
            auto_borrow_repay=True,
            tag="arbmaker",
        )
        await eng._register_order_intent(
            req, leg_type=LegType.SPOT, leg_role=LegRole.MAKER, purpose=OrderPurpose.MAKER,
        )

        # OKX sends `instType: SPOT` for cross-margin spot orders on acctLv=3/4
        await ws_mgr.handle_private_message(
            json.dumps(
                {
                    "arg": {"channel": "orders", "instType": "SPOT", "instId": "BABY-USDT"},
                    "data": [
                        {
                            "instType": "SPOT",
                            "instId": "BABY-USDT",
                            "ordId": "ex_baby_1",
                            "clOrdId": "mkr_baby_ws_1",
                            "px": "0.0043",
                            "sz": "5000",
                            "accFillSz": "5000",
                            "avgPx": "0.0043",
                            "fillSz": "5000",
                            "fillPx": "0.0043",
                            "tradeId": "trd_baby_1",
                            "fillFee": "-3",
                            "fillFeeCcy": "BABY",
                            "execType": "M",
                            "side": "buy",
                            "ordType": "post_only",
                            "state": "filled",
                            "fillTime": "1797318000000",
                        }
                    ],
                }
            )
        )
        # Engine should normalize inst_type back to MARGIN for owned order & fill
        assert eng._owned_orders["mkr_baby_ws_1"].order.inst_type == InstrumentType.MARGIN
        assert eng.accumulator.gross_maker_filled_base == Decimal("5000")
        assert eng.accumulator.confirmed_net_exposure_base == Decimal("4997")

        # Duplicate fill arriving with inst_type=MARGIN (e.g. from REST reconciler) must dedup!
        rest_fill = FillEvent(
            fill_id="trd_baby_1",
            client_order_id="mkr_baby_ws_1",
            exchange_order_id="ex_baby_1",
            venue=VenueId.OKX,
            symbol="BABY-USDT",
            inst_type=InstrumentType.MARGIN,
            leg_type=LegType.SPOT,
            leg_role=LegRole.MAKER,
            side=OrderSide.BUY,
            fill_price=Decimal("0.0043"),
            fill_qty_base=Decimal("5000"),
            fee=Decimal("3"),
            fee_ccy="BABY",
            is_maker=True,
            ts_ms=1797318000000,
        )
        await eng._on_fill(rest_fill)
        assert eng.accumulator.gross_maker_filled_base == Decimal("5000")
        saved_fills = await store.load_task_fills(cfg.task.task_id)
        assert len(saved_fills) == 1
        assert saved_fills[0].inst_type == InstrumentType.MARGIN

        await ws_mgr.stop()
        await store.close()

    asyncio.run(_run())


def test_get_open_orders_for_margin_queries_both_margin_and_spot_and_dedups() -> None:
    queried_inst_types: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/v5/public/instruments":
            return httpx.Response(
                200,
                json={
                    "code": "0",
                    "data": [
                        {
                            "instType": "MARGIN",
                            "instId": "BABY-USDT",
                            "baseCcy": "BABY",
                            "quoteCcy": "USDT",
                            "tickSz": "0.000001",
                            "lotSz": "0.1",
                            "minSz": "10",
                            "instIdCode": "123456",
                        }
                    ],
                },
            )
        if request.url.path == "/api/v5/trade/orders-pending":
            inst_type = request.url.params.get("instType", "")
            queried_inst_types.append(inst_type)
            row = {
                "instId": "BABY-USDT",
                "ordId": "ord_cross_1",
                "clOrdId": "mkr_cross_1",
                "px": "0.0043",
                "sz": "1000",
                "accFillSz": "0",
                "avgPx": "0",
                "fee": "0",
                "feeCcy": "BABY",
                "side": "buy",
                "ordType": "post_only",
                "state": "live",
                "cTime": "1797318000000",
                "uTime": "1797318000000",
            }
            if inst_type == "SPOT":
                return httpx.Response(200, json={"code": "0", "data": [row]})
            return httpx.Response(200, json={"code": "0", "data": [row]})
        return httpx.Response(200, json={"code": "0", "data": []})

    async def _run() -> None:
        gw = _make_okx_gateway(handler)
        await gw.connect()
        try:
            orders = await gw.get_open_orders("BABY-USDT", InstrumentType.MARGIN)
        finally:
            await gw.close()
        assert set(queried_inst_types) == {"MARGIN", "SPOT"}
        assert len(orders) == 1
        assert orders[0].client_order_id == "mkr_cross_1"
        assert orders[0].inst_type == InstrumentType.MARGIN

    asyncio.run(_run())


def test_shutdown_blocks_new_makers_serializes_concurrent_stops_and_cancels_inflight_place() -> None:
    async def _run() -> None:
        cfg = _baby_close_cfg(
            task_id="okx-shutdown-race",
            target_base_qty="1000",
            single_slice_usdt="100",
            hard_max_unhedged_usdt="500",
        )
        bus = AsyncEventBus()
        spot_meta = _baby_margin_meta()
        perp_meta = _baby_perp_meta()
        gw = _SafetyMockGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            spot_meta,
            perp_meta,
        )
        gw.close = AsyncMock()
        eng = ArbitrageExecutionEngine(cfg, gw, bus)
        eng.fsm = TaskStateMachine(initial=TaskState.RUNNING)
        eng.leg_plan = build_leg_plan(cfg)
        eng._maker_meta = eng._spot_meta = spot_meta
        eng._taker_meta = eng._perp_meta = perp_meta
        eng.hedger = TakerHedger(gw, eng.leg_plan.taker_leg, perp_meta, eng.accumulator, cfg.hedging)

        book_spot = OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol="BABY-USDT",
            bids=(PriceLevel(Decimal("0.004300"), Decimal("10000")),),
            asks=(PriceLevel(Decimal("0.004305"), Decimal("10000")),),
            inst_type=InstrumentType.MARGIN,
        )
        book_perp = OrderBookSnapshot(
            venue=VenueId.OKX,
            symbol="BABY-USDT-SWAP",
            bids=(PriceLevel(Decimal("0.004310"), Decimal("10000")),),
            asks=(PriceLevel(Decimal("0.004315"), Decimal("10000")),),
            inst_type=InstrumentType.PERP,
        )
        eng._store_orderbook(book_spot, fallback_inst_type=InstrumentType.MARGIN)
        eng._store_orderbook(book_perp, fallback_inst_type=InstrumentType.PERP)

        # Simulate an in-flight hedge that takes 150ms during shutdown
        eng.accumulator.lock_in_flight_hedge("hdg_inflight", Decimal("100"), ts_ms=now_ms())

        async def _slow_await_hedges(timeout_sec: float = 2.0) -> None:
            # While shutdown is awaiting hedges, an orderbook tick arrives trying to quote!
            await eng._on_orderbook(book_spot)
            await asyncio.sleep(0.05)
            eng.accumulator.release_in_flight_hedge("hdg_inflight")

        eng._await_in_flight_hedges = _slow_await_hedges  # type: ignore[method-assign]

        # Run two concurrent stop_gracefully() calls: gateway.close() must NOT run
        # before shutdown finishes!
        stop1 = asyncio.create_task(eng.stop_gracefully("manual_stop"))
        await asyncio.sleep(0.01)
        stop2 = asyncio.create_task(eng.stop_gracefully("manual_stop"))

        # While stop1 is still running inside _shutdown_lock, stop2 must still be waiting
        assert not stop1.done()
        assert not stop2.done()
        gw.close.assert_not_awaited()

        await asyncio.gather(stop1, stop2)
        assert eng.fsm.state == TaskState.HALTED
        assert gw.placed_requests == []
        assert gw.close.await_count == 2

    asyncio.run(_run())


def test_inflight_place_maker_during_stop_is_immediately_canceled() -> None:
    async def _run() -> None:
        cfg = _baby_close_cfg(
            task_id="okx-inflight-place-stop",
            target_base_qty="1000",
        )
        bus = AsyncEventBus()
        spot_meta = _baby_margin_meta()
        perp_meta = _baby_perp_meta()
        gw = _SafetyMockGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            spot_meta,
            perp_meta,
        )
        eng = ArbitrageExecutionEngine(cfg, gw, bus)
        eng.fsm = TaskStateMachine(initial=TaskState.RUNNING)
        eng._maker_meta = eng._spot_meta = spot_meta
        eng._taker_meta = eng._perp_meta = perp_meta

        entered_place = asyncio.Event()
        allow_return = asyncio.Event()
        orig_place = gw.place_order

        async def _delayed_place(req: OrderRequest) -> OrderState:
            entered_place.set()
            await allow_return.wait()
            return await orig_place(req)

        gw.place_order = _delayed_place  # type: ignore[method-assign]

        place_task = asyncio.create_task(
            eng._place_maker_order(Decimal("0.0043"), Decimal("1000"), now_ms())
        )
        await entered_place.wait()
        eng._stopping = True
        allow_return.set()
        await place_task

        assert len(gw.placed_requests) == 1
        cid = gw.placed_requests[0].client_order_id
        assert cid in gw.canceled_ids

    asyncio.run(_run())


def test_step_execution_loop_hedges_reconciled_fills_before_placing_next_maker() -> None:
    async def _run() -> None:
        cfg = _baby_close_cfg(
            task_id="okx-hedge-before-maker",
            target_base_qty="10000",
            single_slice_usdt="50",
            hard_max_unhedged_usdt="500",
        )
        bus = AsyncEventBus()
        spot_meta = _baby_margin_meta()
        perp_meta = _baby_perp_meta()
        gw = _SafetyMockGateway(
            cfg.exchange,
            ExchangeCredentials("k", "s", "p", simulated=False),
            bus,
            spot_meta,
            perp_meta,
        )
        eng = ArbitrageExecutionEngine(cfg, gw, bus)
        eng.fsm = TaskStateMachine(initial=TaskState.RUNNING)
        eng._maker_meta = eng._spot_meta = spot_meta
        eng._taker_meta = eng._perp_meta = perp_meta
        eng._get_ref_price = lambda: Decimal("0.0043")

        call_order: list[str] = []

        async def _fake_periodic() -> bool:
            call_order.append("periodic")
            eng._repaired = True  # type: ignore[attr-defined]
            return True

        async def _fake_hedge(*, is_tail_sweep: bool) -> bool:
            repaired = getattr(eng, "_repaired", False)
            call_order.append(f"hedge:{'after_reconcile' if repaired else 'initial'}")
            return False

        async def _fake_manage() -> None:
            call_order.append("manage_maker")

        eng._run_periodic_checks_if_due = _fake_periodic  # type: ignore[method-assign]
        eng._evaluate_and_hedge = _fake_hedge  # type: ignore[method-assign]
        eng._manage_maker_quote = _fake_manage  # type: ignore[method-assign]

        await eng._step_execution_loop()
        assert call_order == [
            "hedge:initial",
            "periodic",
            "hedge:after_reconcile",
            "manage_maker",
        ]

    asyncio.run(_run())
