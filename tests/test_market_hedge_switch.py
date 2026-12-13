"""Tests for switching a live/paused ArbitrageExecutionEngine task to dual-market hedge mode."""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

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
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    PricingMode,
    TakerOrderMode,
    TaskState,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PriceLevel,
    now_ms,
)
from funding_arb.execution.engine import ArbitrageExecutionEngine
from funding_arb.gateways.okx.mapper import build_okx_order_payload
from funding_arb.server.app import create_app
from funding_arb.storage.state_store import SqliteStateStore
from test_engine_simulation import SimulatedExchangeGateway, _book, _make_config
from test_p0_execution_safety import _RecordingNotifier

D = Decimal
CREDS = ExchangeCredentials("test", "test", "test", simulated=True)


class DualMarketSimGateway(SimulatedExchangeGateway):
    """Simulate OKX asynchronous fills for both Maker-leg MARKET orders and Taker-leg MARKET orders."""

    async def get_borrow_rate(self, ccy: str):
        snap = await super().get_borrow_rate(ccy)
        return replace(snap, max_borrowable=Decimal("100000"))

    async def place_order(self, req: OrderRequest) -> OrderState:
        if req.tag == "arbmaker" and req.order_type == OrderType.MARKET:
            self.placed_orders.append(req)
            self._seq += 1
            ex_id = f"sim_mkt_{self._seq}"
            state = OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id=ex_id,
                venue=req.venue,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=req.order_type,
                price=None,
                qty_base=req.qty_base,
                status=OrderStatus.OPEN,
            )
            self.open_orders[req.client_order_id] = state
            task = asyncio.create_task(self._emit_taker_fill(req, state))
            self.background_tasks.add(task)
            task.add_done_callback(self.background_tasks.discard)
            return state
        return await super().place_order(req)


def _build_small_config(
    *,
    task_id: str,
    state_db_path: str,
    direction: ArbDirection = ArbDirection.NEGATIVE,
    target_usdt: Decimal = Decimal("100"),
    hedge_threshold_usdt: Decimal = Decimal("500"),
    min_basis_bps: Decimal = Decimal("-20"),
) -> AppConfig:
    base_cfg = _make_config(direction=direction, target_notional_usdt=target_usdt)
    return base_cfg.model_copy(
        update={
            "system": base_cfg.system.model_copy(
                update={
                    "env": Environment.DEMO,
                    "state_db_path": state_db_path,
                    "reconcile_interval_sec": 1.0,
                }
            ),
            "quoting": base_cfg.quoting.model_copy(
                update={
                    "post_only": True,
                    "single_slice_usdt": Decimal("2000"),
                    "min_acceptable_basis_bps": min_basis_bps,
                    "requote_interval_sec": 10.0,
                }
            ),
            "hedging": base_cfg.hedging.model_copy(
                update={
                    "hedge_threshold_usdt": hedge_threshold_usdt,
                    "max_unhedged_sec": 60.0,
                    "adverse_move_bps": Decimal("50"),
                    "taker_order_type": TakerOrderMode.AGGRESSIVE_IOC,
                    "max_slippage_bps": Decimal("20"),
                    "compensate_base_fee": False,
                }
            ),
            "risk": base_cfg.risk.model_copy(
                update={
                    "hard_max_unhedged_usdt": Decimal("1000"),
                    "max_consecutive_api_errors": 5,
                }
            ),
            "task": base_cfg.task.model_copy(
                update={
                    "task_id": task_id,
                    "target_notional_usdt": target_usdt,
                    "maker_leg": LegType.SPOT,
                }
            ),
        }
    )


async def _wait_until(pred, *, timeout: float = 5.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not pred():
        if asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError("Timed out waiting for condition")
        await asyncio.sleep(0.01)


@pytest.mark.asyncio
async def test_enable_market_hedge_cancels_maker_and_completes_dual_market(tmp_path):
    spot_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BERA-USDT",
        inst_type=InstrumentType.SPOT,
        base_ccy="BERA",
        quote_ccy="USDT",
        tick_size=Decimal("0.0001"),
        lot_size=Decimal("0.1"),
        min_size=Decimal("1"),
        min_notional=Decimal("1"),
        is_contract=False,
        contract_val=Decimal("1"),
    )
    perp_meta = InstrumentMeta(
        venue=VenueId.OKX,
        symbol="BERA-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        base_ccy="BERA",
        quote_ccy="USDT",
        tick_size=Decimal("0.0001"),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        min_notional=Decimal("1"),
        is_contract=True,
        contract_val=Decimal("1"),
    )
    base_cfg = _build_small_config(
        task_id="mkt-hedge-1",
        state_db_path=str(tmp_path / "mkt1.sqlite3"),
        direction=ArbDirection.NEGATIVE,
        target_usdt=Decimal("130"),  # Small order (< hedge_threshold_usdt=500)
        hedge_threshold_usdt=Decimal("500"),
    )
    cfg = base_cfg.model_copy(
        update={
            "task": base_cfg.task.model_copy(
                update={
                    "symbol_base": "BERA",
                    "spot_symbol": "BERA-USDT",
                    "perp_symbol": "BERA-USDT-SWAP",
                }
            )
        }
    )
    store = SqliteStateStore(tmp_path / "mkt1.sqlite3")
    await store.initialize()
    bus = AsyncEventBus()
    gw = DualMarketSimGateway(
        cfg.exchange,
        CREDS,
        bus,
        spot_meta=spot_meta,
        perp_meta=perp_meta,
        initial_spot_book=_book("BERA-USDT", "0.0650", "0.0651"),
        initial_perp_book=_book("BERA-USDT-SWAP", "0.0648", "0.0649"),
        spot_buy_base_fee_rate=Decimal("0"),
        taker_fill_delay_sec=0.01,
    )
    spy = _RecordingNotifier()
    engine = ArbitrageExecutionEngine(
        cfg, gw, bus, state_store=store, notifier=spy, tick_interval_sec=0.02
    )
    runner = asyncio.create_task(engine.start())
    try:
        # 1. Wait until passive POST_ONLY Maker order rests on book without filling
        await _wait_until(
            lambda: engine.fsm.state == TaskState.RUNNING and engine._active_maker_order is not None
        )
        resting_maker_cid = engine._active_maker_order.client_order_id
        assert engine._active_maker_order.order_type == OrderType.POST_ONLY
        assert engine.force_market_mode is False

        # 2. User clicks 「市价对冲」
        await engine.enable_market_hedge_mode()
        assert engine.force_market_mode is True

        # 3. Task should cancel resting maker, fill leg-1 via MARKET, immediately hedge leg-2 via MARKET, and COMPLETE
        await asyncio.wait_for(runner, timeout=5.0)
        assert engine.fsm.state == TaskState.COMPLETED
        assert resting_maker_cid in gw.canceled_order_ids
        assert engine.accumulator.confirmed_net_exposure_base == Decimal("0")

        maker_market_orders = [
            o for o in gw.placed_orders if o.tag == "arbmaker" and o.order_type == OrderType.MARKET
        ]
        taker_market_orders = [
            o for o in gw.placed_orders if o.tag == "arbtaker" and o.order_type == OrderType.MARKET
        ]
        assert len(maker_market_orders) >= 1
        assert all(o.price is None for o in maker_market_orders)
        assert len(taker_market_orders) >= 1
        assert all(o.price is None for o in taker_market_orders)
        # Ensure original AGGRESSIVE_IOC setting was overridden to MARKET
        assert not any(
            o.tag == "arbtaker" and o.order_type == OrderType.IOC for o in gw.placed_orders
        )
    finally:
        if not runner.done():
            runner.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await runner
        await gw.close()
        await store.close()


@pytest.mark.asyncio
async def test_enable_market_hedge_recovers_from_paused_basis(
    tmp_path, okx_btc_spot_meta, okx_btc_perp_meta
):
    cfg = _build_small_config(
        task_id="mkt-hedge-basis",
        state_db_path=str(tmp_path / "mkt-basis.sqlite3"),
        direction=ArbDirection.POSITIVE,
        target_usdt=Decimal("600"),  # Exact 0.01 BTC (1 SWAP contract) < hedge_threshold_usdt=1000
        hedge_threshold_usdt=Decimal("1000"),
        min_basis_bps=Decimal("100"),  # Unfavorable: book basis ~ +1.6 bps < 100 bps
    )
    store = SqliteStateStore(tmp_path / "mkt-basis.sqlite3")
    await store.initialize()
    bus = AsyncEventBus()
    gw = DualMarketSimGateway(
        cfg.exchange,
        CREDS,
        bus,
        spot_meta=okx_btc_spot_meta,
        perp_meta=okx_btc_perp_meta,
        initial_spot_book=_book("BTC-USDT", "59999", "60000"),
        initial_perp_book=_book("BTC-USDT-SWAP", "60010", "60011"),
        spot_buy_base_fee_rate=Decimal("0"),
        taker_fill_delay_sec=0.01,
    )
    engine = ArbitrageExecutionEngine(
        cfg, gw, bus, state_store=store, notifier=_RecordingNotifier(), tick_interval_sec=0.02
    )
    runner = asyncio.create_task(engine.start())
    try:
        await _wait_until(lambda: engine.fsm.state == TaskState.PAUSED_BASIS)
        assert not gw.placed_orders

        await engine.enable_market_hedge_mode()
        await asyncio.wait_for(runner, timeout=5.0)
        assert engine.fsm.state == TaskState.COMPLETED
        assert engine.force_market_mode is True
        assert engine.accumulator.confirmed_net_exposure_base == Decimal("0")
        assert any(o.tag == "arbmaker" and o.order_type == OrderType.MARKET for o in gw.placed_orders)
        assert any(o.tag == "arbtaker" and o.order_type == OrderType.MARKET for o in gw.placed_orders)
    finally:
        if not runner.done():
            runner.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await runner
        await gw.close()
        await store.close()


def test_enable_market_hedge_okx_payload_guards(okx_btc_spot_meta, okx_btc_perp_meta):
    # Positive arb leg-1: SPOT BUY MARKET MUST keep tgtCcy="base_ccy"
    spot_buy_req = OrderRequest(
        client_order_id="mkm-spot-buy",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.01"),
        price=None,
        tag="arbmaker",
    )
    spot_payload = build_okx_order_payload(spot_buy_req, okx_btc_spot_meta, spot_td_mode="cross")
    assert spot_payload["ordType"] == "market"
    assert spot_payload["tgtCcy"] == "base_ccy"
    assert "px" not in spot_payload

    # Negative arb leg-1: MARGIN SELL MARKET MUST set ccy="USDT" and NOT tgtCcy
    margin_meta = InstrumentMeta(
        venue=okx_btc_spot_meta.venue,
        symbol=okx_btc_spot_meta.symbol,
        inst_type=InstrumentType.MARGIN,
        base_ccy=okx_btc_spot_meta.base_ccy,
        quote_ccy=okx_btc_spot_meta.quote_ccy,
        tick_size=okx_btc_spot_meta.tick_size,
        lot_size=okx_btc_spot_meta.lot_size,
        min_size=okx_btc_spot_meta.min_size,
        min_notional=okx_btc_spot_meta.min_notional,
        is_contract=False,
        contract_val=Decimal("1"),
    )
    margin_sell_req = OrderRequest(
        client_order_id="mkm-margin-sell",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.01"),
        price=None,
        auto_borrow_repay=True,
        tag="arbmaker",
    )
    margin_payload = build_okx_order_payload(margin_sell_req, margin_meta)
    assert margin_payload["ordType"] == "market"
    assert margin_payload["ccy"] == "USDT"
    assert "tgtCcy" not in margin_payload


def test_api_market_hedge_endpoint(tmp_path):
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.DEMO},
        credentials_provider=lambda: CREDS,
        db_path=tmp_path / "api-mkt.sqlite3",
        dashboard_token="test-token",
    )
    auth = {"X-Dashboard-Token": "test-token"}
    rt = app.state.runtimes[VenueId.OKX]

    with TestClient(app) as client:
        # 1. Unknown task -> 404
        r404 = client.post("/api/tasks/nonexistent/market-hedge?venue=okx", headers=auth)
        assert r404.status_code == 404

        # 2. Active task -> 200 with force_market_mode=True
        fake_snap = {
            "task_id": "t-active",
            "venue": "okx",
            "env": "demo",
            "spot_symbol": "BERA-USDT",
            "perp_symbol": "BERA-USDT-SWAP",
            "symbol_base": "BERA",
            "symbol_quote": "USDT",
            "direction": "negative",
            "action": "open",
            "maker_leg": "spot",
            "state": "RUNNING",
            "is_active": True,
            "is_terminal": False,
            "can_resume": False,
            "can_create_close": False,
            "force_market_mode": True,
            "target_display": "1500 USDT",
            "progress_pct": "0.00",
            "gross_maker_filled_base": "0",
            "maker_filled_notional_usdt": "0.00",
            "gross_taker_filled_base": "0",
            "taker_filled_notional_usdt": "0.00",
            "unhedged_net_base": "0",
            "in_flight_hedge_base": "0",
            "projected_unhedged_base": "0",
            "total_fees_by_ccy": {},
            "fill_count": 0,
            "updated_ts_ms": now_ms(),
        }
        orig_switch = rt.supervisor.switch_task_to_market_hedge
        rt.supervisor.switch_task_to_market_hedge = AsyncMock(return_value=fake_snap)
        try:
            r200 = client.post("/api/tasks/t-active/market-hedge?venue=okx", headers=auth)
            assert r200.status_code == 200, r200.text
            assert r200.json()["force_market_mode"] is True
        finally:
            rt.supervisor.switch_task_to_market_hedge = orig_switch

        # 3. Inactive / persisted terminal task -> 409
        async def _seed_inactive():
            cfg_done = _build_small_config(
                task_id="t-done", state_db_path=str(tmp_path / "api-mkt.sqlite3")
            )
            await rt.supervisor.state_store.save_task_config(
                "t-done",
                cfg_done.model_dump_json(),
                state=TaskState.COMPLETED,
                venue=cfg_done.exchange.venue,
                spot_symbol=cfg_done.task.spot_symbol,
                perp_symbol=cfg_done.task.perp_symbol,
                direction=cfg_done.task.direction,
                action=cfg_done.task.action,
                maker_leg=cfg_done.task.maker_leg,
            )

        asyncio.run(_seed_inactive())
        r409 = client.post("/api/tasks/t-done/market-hedge?venue=okx", headers=auth)
        assert r409.status_code == 409
