"""Tests for precision conversion, contract sizing, mapper pitfalls, and 4-quadrant leg planning."""

from decimal import Decimal
import pytest

from funding_arb.config.schema import AppConfig, TaskTargetConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
    OrderType,
    VenueId,
)
from funding_arb.core.precision import base_qty_to_exchange_size, compute_net_fill_delta
from funding_arb.core.types import FillEvent, InstrumentMeta, OrderRequest
from funding_arb.gateways.binance.mapper import build_binance_order_payload
from funding_arb.gateways.okx.mapper import build_okx_order_payload
from funding_arb.strategy.leg_planner import build_leg_plan


def test_okx_swap_contract_conversion(okx_btc_perp_meta: InstrumentMeta) -> None:
    exch_sz, actual_base = base_qty_to_exchange_size(Decimal("0.0275"), okx_btc_perp_meta)
    assert exch_sz == Decimal("2")           # 2 contracts
    assert actual_base == Decimal("0.02")    # 0.02 BTC hedged, 0.0075 BTC remains as dust


def test_spot_buy_base_fee_deduction_compensation() -> None:
    fill = FillEvent(
        fill_id="t1",
        client_order_id="c1",
        exchange_order_id="e1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        leg_type=LegType.SPOT,
        leg_role=LegRole.MAKER,
        side=OrderSide.BUY,
        fill_price=Decimal("60000"),
        fill_qty_base=Decimal("0.1000"),
        fee=Decimal("0.0001"),
        fee_ccy="BTC",
        is_maker=True,
    )
    net_delta = compute_net_fill_delta(fill, "BTC", compensate_base_fee=True)
    assert net_delta == Decimal("0.0999")


@pytest.mark.parametrize(
    ("direction", "action", "expected_spot_side", "expected_perp_side", "expected_spot_inst", "auto_borrow", "perp_ro"),
    [
        (ArbDirection.POSITIVE, ArbAction.OPEN, OrderSide.BUY, OrderSide.SELL, InstrumentType.SPOT, False, False),
        (ArbDirection.POSITIVE, ArbAction.CLOSE, OrderSide.SELL, OrderSide.BUY, InstrumentType.SPOT, False, True),
        (ArbDirection.NEGATIVE, ArbAction.OPEN, OrderSide.SELL, OrderSide.BUY, InstrumentType.MARGIN, True, False),
        (ArbDirection.NEGATIVE, ArbAction.CLOSE, OrderSide.BUY, OrderSide.SELL, InstrumentType.MARGIN, True, True),
    ],
)
def test_four_quadrant_leg_planner(
    direction: ArbDirection,
    action: ArbAction,
    expected_spot_side: OrderSide,
    expected_perp_side: OrderSide,
    expected_spot_inst: InstrumentType,
    auto_borrow: bool,
    perp_ro: bool,
) -> None:
    cfg = AppConfig(
        task=TaskTargetConfig(
            task_id="test-quadrant",
            symbol_base="BTC",
            spot_symbol="BTC-USDT",
            perp_symbol="BTC-USDT-SWAP",
            direction=direction,
            action=action,
            target_notional_usdt=Decimal("10000"),
            maker_leg=LegType.SPOT,
        )
    )
    plan = build_leg_plan(cfg)
    assert plan.spot_leg.side == expected_spot_side
    assert plan.perp_leg.side == expected_perp_side
    assert plan.spot_leg.inst_type == expected_spot_inst
    assert plan.spot_leg.auto_borrow_repay is auto_borrow
    assert plan.perp_leg.reduce_only is perp_ro
    assert plan.maker_leg.leg_type == LegType.SPOT
    assert plan.taker_leg.leg_type == LegType.PERP


def test_okx_mapper_enforces_base_ccy_and_contracts(
    okx_btc_spot_meta: InstrumentMeta,
    okx_btc_perp_meta: InstrumentMeta,
) -> None:
    spot_mkt_req = OrderRequest(
        client_order_id="cl_spot_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT,
        side=OrderSide.BUY,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.02"),
    )
    spot_payload = build_okx_order_payload(spot_mkt_req, okx_btc_spot_meta)
    assert spot_payload["tgtCcy"] == "base_ccy"
    assert spot_payload["sz"] == "0.02"

    perp_mkt_req = OrderRequest(
        client_order_id="cl_perp_1",
        venue=VenueId.OKX,
        symbol="BTC-USDT-SWAP",
        inst_type=InstrumentType.PERP,
        side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        qty_base=Decimal("0.03"),
        margin_mode=MarginMode.CROSS,
    )
    perp_payload = build_okx_order_payload(perp_mkt_req, okx_btc_perp_meta)
    assert perp_payload["sz"] == "3"  # 0.03 BTC -> 3 contracts!


def test_binance_mapper_negative_arb_auto_borrow() -> None:
    bn_margin_meta = InstrumentMeta(
        venue=VenueId.BINANCE,
        symbol="ETHUSDT",
        inst_type=InstrumentType.MARGIN,
        base_ccy="ETH",
        quote_ccy="USDT",
        tick_size=Decimal("0.01"),
        lot_size=Decimal("0.001"),
        min_size=Decimal("0.001"),
    )
    req = OrderRequest(
        client_order_id="bn_neg_1",
        venue=VenueId.BINANCE,
        symbol="ETHUSDT",
        inst_type=InstrumentType.MARGIN,
        side=OrderSide.SELL,
        order_type=OrderType.POST_ONLY,
        qty_base=Decimal("0.5"),
        price=Decimal("3000.00"),
        auto_borrow_repay=True,
    )
    payload = build_binance_order_payload(req, bn_margin_meta)
    assert payload["type"] == "LIMIT_MAKER"
    assert payload["sideEffectType"] == "AUTO_BORROW_REPAY"
    assert payload["quantity"] == "0.5"
