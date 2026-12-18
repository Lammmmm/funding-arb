"""A late native price refinement must recalculate, never enlarge the tail budget."""

from decimal import Decimal as D
from unittest.mock import AsyncMock

import pytest
from test_market_snipe_latency import real_pipeline

from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.types import FillEvent, OrderRequest, OrderState
from funding_arb.execution.market_snipe import MarketOrder
from funding_arb.risk.market_snipe import AdmissionDenied


@pytest.mark.asyncio
async def test_native_fill_refines_remaining_between_budget_selection_and_authorization(
    tmp_path, monkeypatch
):
    engine, gw, task, _ = await real_pipeline(tmp_path, monkeypatch, "4000")
    task.control = "run"
    await engine._prepare(task)
    engine.risk.acquire_task(task)
    for spot in (True, False):
        cid = "prior-spot" if spot else "prior-hedge"
        kind = InstrumentType.MARGIN if spot else InstrumentType.PERP
        side = OrderSide.SELL if spot else OrderSide.BUY
        symbol = task.spot_symbol if spot else task.perp_symbol
        req = OrderRequest(cid, VenueId.OKX, symbol, kind, side, OrderType.MARKET, D(35))
        state = OrderState(
            cid,
            "exchange-" + cid,
            VenueId.OKX,
            symbol,
            kind,
            side,
            OrderType.MARKET,
            None,
            D(35),
            filled_qty_base=D(35),
            avg_fill_price=D(100),
            status=OrderStatus.FILLED,
        )
        order = MarketOrder(
            task.task_id, req, D(3500) if spot else D(0), state=state, unknown=False, audited=True
        )
        task.track_order(order)
        task.acc.apply_order_snapshot(
            state,
            leg_type=LegType.SPOT if spot else LegType.PERP,
            leg_role=LegRole.MAKER if spot else LegRole.TAKER,
        )
    gw.spot, gw.perp = D(-35), D(35)
    original = engine._books
    injected = False

    async def books(*args, **kwargs):
        nonlocal injected
        result = await original(*args, **kwargs)
        if not injected:
            injected = True
            # Same filled base amount; native trade precision replaces the
            # earlier rounded average-price watermark, as in the live audit.
            native = FillEvent(
                "native-refinement",
                "prior-spot",
                "exchange-prior-spot",
                VenueId.OKX,
                task.spot_symbol,
                InstrumentType.MARGIN,
                LegType.SPOT,
                LegRole.MAKER,
                OrderSide.SELL,
                D("100.0001"),
                D(35),
                D(0),
                "USDT",
                False,
            )
            engine._account_fill(task, native)
        return result

    engine._books = books
    authorize = AsyncMock(wraps=engine.risk.authorize)
    engine.risk.authorize = authorize
    try:
        assert task.spot_notional == D(3500)
        assert await engine._admit_batch(task, D(500)) is None
        assert task.control == "run" and not gw.requests and authorize.await_count == 0
        assert task.spot_notional == D("3500.0035")
        # Strict risk approval still rejects the obsolete budget.
        with pytest.raises(AdmissionDenied, match="本批超过剩余目标金额"):
            await authorize(task, D(500), D(500), D(100), D(100))
        remaining = task.request.target_notional_usdt - task.spot_notional
        result = await engine._admit_batch(task, remaining)
        assert result is not None and remaining == D("499.9965")
        assert authorize.call_args.args[1] == remaining and not gw.requests
        assert task.acc.confirmed_net_exposure_base == 0
    finally:
        await engine.shutdown()
