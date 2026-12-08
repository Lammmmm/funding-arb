from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    ArbDirection,
    Environment,
    InstrumentType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.types import InstrumentMeta, OrderState, PerpPositionSnapshot, SpotBalanceSnapshot
from funding_arb.server.app import create_app
from funding_arb.strategy.rebalance import plan_dual_leg_rebalance


def _spot_meta(symbol="WLFI-USDT", inst_type=InstrumentType.MARGIN):
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=inst_type,
        base_ccy=symbol.split("-")[0],
        quote_ccy="USDT",
        tick_size=Decimal("0.00001"),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        min_notional=Decimal("1"),
        contract_val=Decimal("1"),
        is_contract=False,
    )


def _perp_meta(symbol="WLFI-USDT-SWAP"):
    return InstrumentMeta(
        venue=VenueId.OKX,
        symbol=symbol,
        inst_type=InstrumentType.PERP,
        base_ccy=symbol.split("-")[0],
        quote_ccy="USDT",
        tick_size=Decimal("0.00001"),
        lot_size=Decimal("1"),
        min_size=Decimal("1"),
        min_notional=Decimal("0"),
        contract_val=Decimal("10"),
        is_contract=True,
    )


def test_rebalance_all_four_quadrants_add_and_reduce():
    spot_m = _spot_meta()
    perp_m = _perp_meta()
    px = Decimal("0.0073")

    # 1. NEGATIVE, net_delta < 0 (exact WLFI live case: -165,572.69 / +151,490)
    p_add = plan_dual_leg_rebalance(
        direction=ArbDirection.NEGATIVE,
        mode="add",
        spot_symbol="WLFI-USDT",
        perp_symbol="WLFI-USDT-SWAP",
        spot_base=Decimal("-165572.69"),
        perp_base=Decimal("151490"),
        spot_meta=spot_m,
        perp_meta=perp_m,
        ref_price=px,
    )
    assert p_add.symbol == "WLFI-USDT-SWAP" and p_add.side == OrderSide.BUY
    assert p_add.qty_base == Decimal("14080") and p_add.exchange_size == Decimal("1408")
    assert p_add.reduce_only is False and abs(p_add.projected_net_delta_base) < Decimal("3")

    p_red = plan_dual_leg_rebalance(
        direction=ArbDirection.NEGATIVE,
        mode="reduce",
        spot_symbol="WLFI-USDT",
        perp_symbol="WLFI-USDT-SWAP",
        spot_base=Decimal("-165572.69"),
        perp_base=Decimal("151490"),
        spot_meta=spot_m,
        perp_meta=perp_m,
        ref_price=px,
    )
    assert p_red.symbol == "WLFI-USDT" and p_red.inst_type == InstrumentType.MARGIN
    assert p_red.side == OrderSide.BUY and p_red.auto_borrow_repay is True
    assert p_red.qty_base == Decimal("14082") and abs(p_red.projected_net_delta_base) < Decimal("1")

    # 2. NEGATIVE, net_delta > 0 (perp long > spot short)
    p2_add = plan_dual_leg_rebalance(
        direction=ArbDirection.NEGATIVE,
        mode="add",
        spot_symbol="WLFI-USDT",
        perp_symbol="WLFI-USDT-SWAP",
        spot_base=Decimal("-1000"),
        perp_base=Decimal("1500"),
        spot_meta=spot_m,
        perp_meta=perp_m,
        ref_price=px,
    )
    assert p2_add.symbol == "WLFI-USDT" and p2_add.side == OrderSide.SELL and p2_add.auto_borrow_repay is True
    assert p2_add.qty_base == Decimal("500") and p2_add.projected_net_delta_base == Decimal("0")

    p2_red = plan_dual_leg_rebalance(
        direction=ArbDirection.NEGATIVE,
        mode="reduce",
        spot_symbol="WLFI-USDT",
        perp_symbol="WLFI-USDT-SWAP",
        spot_base=Decimal("-1000"),
        perp_base=Decimal("1500"),
        spot_meta=spot_m,
        perp_meta=perp_m,
        ref_price=px,
    )
    assert p2_red.symbol == "WLFI-USDT-SWAP" and p2_red.side == OrderSide.SELL and p2_red.reduce_only is True
    assert p2_red.qty_base == Decimal("500") and p2_red.projected_net_delta_base == Decimal("0")

    # 3. POSITIVE, net_delta > 0 (spot long > perp short)
    pos_spot_m = _spot_meta("BTC-USDT", InstrumentType.SPOT)
    pos_perp_m = _perp_meta("BTC-USDT-SWAP")
    p3_add = plan_dual_leg_rebalance(
        direction=ArbDirection.POSITIVE,
        mode="add",
        spot_symbol="BTC-USDT",
        perp_symbol="BTC-USDT-SWAP",
        spot_base=Decimal("1000"),
        perp_base=Decimal("-700"),
        spot_meta=pos_spot_m,
        perp_meta=pos_perp_m,
        ref_price=Decimal("1"),
    )
    assert p3_add.symbol == "BTC-USDT-SWAP" and p3_add.side == OrderSide.SELL and p3_add.reduce_only is False
    assert p3_add.qty_base == Decimal("300") and p3_add.projected_net_delta_base == Decimal("0")

    p3_red = plan_dual_leg_rebalance(
        direction=ArbDirection.POSITIVE,
        mode="reduce",
        spot_symbol="BTC-USDT",
        perp_symbol="BTC-USDT-SWAP",
        spot_base=Decimal("1000"),
        perp_base=Decimal("-700"),
        spot_meta=pos_spot_m,
        perp_meta=pos_perp_m,
        ref_price=Decimal("1"),
    )
    assert p3_red.symbol == "BTC-USDT" and p3_red.side == OrderSide.SELL and p3_red.margin_mode == MarginMode.CASH
    assert p3_red.qty_base == Decimal("300") and p3_red.projected_net_delta_base == Decimal("0")

    # 4. POSITIVE, net_delta < 0 (perp short > spot long)
    p4_add = plan_dual_leg_rebalance(
        direction=ArbDirection.POSITIVE,
        mode="add",
        spot_symbol="BTC-USDT",
        perp_symbol="BTC-USDT-SWAP",
        spot_base=Decimal("600"),
        perp_base=Decimal("-900"),
        spot_meta=pos_spot_m,
        perp_meta=pos_perp_m,
        ref_price=Decimal("1"),
    )
    assert p4_add.symbol == "BTC-USDT" and p4_add.side == OrderSide.BUY and p4_add.margin_mode == MarginMode.CASH
    assert p4_add.qty_base == Decimal("300") and p4_add.projected_net_delta_base == Decimal("0")

    p4_red = plan_dual_leg_rebalance(
        direction=ArbDirection.POSITIVE,
        mode="reduce",
        spot_symbol="BTC-USDT",
        perp_symbol="BTC-USDT-SWAP",
        spot_base=Decimal("600"),
        perp_base=Decimal("-900"),
        spot_meta=pos_spot_m,
        perp_meta=pos_perp_m,
        ref_price=Decimal("1"),
    )
    assert p4_red.symbol == "BTC-USDT-SWAP" and p4_red.side == OrderSide.BUY and p4_red.reduce_only is True
    assert p4_red.qty_base == Decimal("300") and p4_red.projected_net_delta_base == Decimal("0")


def test_rebalance_rejections_zero_delta_min_size_and_reduce_cap():
    spot_m = _spot_meta()
    perp_m = _perp_meta()
    with pytest.raises(ValueError, match="无需拉平"):
        plan_dual_leg_rebalance(
            direction=ArbDirection.NEGATIVE,
            mode="add",
            spot_symbol="WLFI-USDT",
            perp_symbol="WLFI-USDT-SWAP",
            spot_base=Decimal("-1000"),
            perp_base=Decimal("1000"),
            spot_meta=spot_m,
            perp_meta=perp_m,
            ref_price=Decimal("0.01"),
        )
    # Below contract lot step (10 WLFI) -> raises ValueError
    with pytest.raises(ValueError, match="最小下单门槛"):
        plan_dual_leg_rebalance(
            direction=ArbDirection.NEGATIVE,
            mode="add",
            spot_symbol="WLFI-USDT",
            perp_symbol="WLFI-USDT-SWAP",
            spot_base=Decimal("-1005"),
            perp_base=Decimal("1000"),
            spot_meta=spot_m,
            perp_meta=perp_m,
            ref_price=Decimal("0.01"),
        )
    # Reduce cap: when spot_base is >= 0 on NEGATIVE & net_delta < 0 (impossible normally) or perp_base=0 on net_delta>0
    p_capped = plan_dual_leg_rebalance(
        direction=ArbDirection.NEGATIVE,
        mode="reduce",
        spot_symbol="WLFI-USDT",
        perp_symbol="WLFI-USDT-SWAP",
        spot_base=Decimal("100"),
        perp_base=Decimal("200"),
        spot_meta=spot_m,
        perp_meta=perp_m,
        ref_price=Decimal("0.01"),
    )
    assert p_capped.qty_base == Decimal("200")


def test_api_portfolio_rebalance_dry_run_execute_and_conflicts(tmp_path):
    placed_orders = []
    spot_bal = [Decimal("-165572.69")]
    perp_pos = [Decimal("151490")]

    class FakeGateway:
        async def get_account_health_and_balances(self):
            health = SimpleNamespace(
                venue=VenueId.OKX,
                total_equity_usd=Decimal("1000"),
                adjusted_equity_usd=Decimal("1000"),
                available_margin_usd=Decimal("738"),
                initial_margin_usd=Decimal("262"),
                maintenance_margin_usd=Decimal("83"),
                margin_ratio=Decimal("11.8"),
            )
            bals = {
                "WLFI": SpotBalanceSnapshot(
                    venue=VenueId.OKX,
                    ccy="WLFI",
                    equity_base=spot_bal[0],
                    cash_balance_base=Decimal("0"),
                    liability_base=max(Decimal("0"), -spot_bal[0]),
                    equity_usd=spot_bal[0] * Decimal("0.0073"),
                )
            }
            return health, bals

        async def get_all_swap_positions(self):
            return [
                PerpPositionSnapshot(
                    venue=VenueId.OKX,
                    symbol="WLFI-USDT-SWAP",
                    base_ccy="WLFI",
                    quote_ccy="USDT",
                    position_base=perp_pos[0],
                    avg_price=Decimal("0.0073"),
                    mark_price=Decimal("0.0073"),
                    unrealized_pnl_usd=Decimal("0"),
                    leverage=Decimal("10"),
                    margin_mode="cross",
                )
            ]

        async def get_instrument_meta(self, symbol, inst_type):
            return _perp_meta(symbol) if inst_type == InstrumentType.PERP else _spot_meta(symbol, inst_type)

        async def place_order(self, req):
            placed_orders.append(req)
            if req.symbol == "WLFI-USDT-SWAP" and req.side == OrderSide.BUY:
                perp_pos[0] += req.qty_base
            elif req.symbol == "WLFI-USDT" and req.side == OrderSide.BUY:
                spot_bal[0] += req.qty_base
            return OrderState(
                client_order_id=req.client_order_id,
                exchange_order_id="ex-rebal-1",
                venue=VenueId.OKX,
                symbol=req.symbol,
                inst_type=req.inst_type,
                side=req.side,
                order_type=OrderType.MARKET,
                price=None,
                qty_base=req.qty_base,
                filled_qty_base=req.qty_base,
                avg_fill_price=Decimal("0.0073"),
                status=OrderStatus.FILLED,
            )

    gw = FakeGateway()
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.DEMO},
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        db_path=tmp_path / "rebal.sqlite",
        dashboard_token="tok",
    )
    with TestClient(app) as c:
        rt = app.state.runtimes[VenueId.OKX]
        rt.portfolio._gateway = gw
        rt.portfolio._get_gateway = AsyncMock(return_value=gw)
        rt.position_manager._unresolved_blocks["WLFI"] = "legacy unhedged"
        rt.position_manager.run_patrol_once = AsyncMock(
            side_effect=lambda: rt.position_manager._unresolved_blocks.clear() or []
        )

        url = "/api/portfolio/rebalance?venue=okx"
        payload = {
            "spot_symbol": "WLFI-USDT",
            "perp_symbol": "WLFI-USDT-SWAP",
            "direction": "negative",
            "mode": "add",
            "dry_run": True,
        }
        assert c.post(url, json=payload).status_code == 401
        c.headers["X-Dashboard-Token"] = "tok"

        # Dry-run: zero orders placed
        r_dry = c.post(url, json=payload)
        assert r_dry.status_code == 200
        d = r_dry.json()
        assert d["executed"] is False and d["dry_run"] is True
        assert d["symbol"] == "WLFI-USDT-SWAP" and d["qty_base"] == "14080"
        assert placed_orders == []

        # Live execution: places market order, refreshes delta, clears unresolved block via patrol
        r_exec = c.post(url, json={**payload, "dry_run": False})
        assert r_exec.status_code == 200
        e = r_exec.json()
        assert e["executed"] is True and e["order_status"] == "filled"
        assert e["qty_base"] == "14080" and Decimal(e["post_net_delta_base"]) == Decimal("-2.69")
        assert len(placed_orders) == 1
        assert not rt.position_manager.has_unresolved_exposures()

        # Conflict check when an active task holds the symbol pair
        rt.supervisor._symbol_locks[("WLFI-USDT", "WLFI-USDT-SWAP")] = "active-task-1"
        r_conf = c.post(url, json={**payload, "dry_run": False})
        assert r_conf.status_code == 409
