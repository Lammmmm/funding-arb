"""Tests for ExposureAccumulator low-exposure triggers, in-flight lock, and MakerQuoter."""

from dataclasses import replace
from decimal import Decimal

import pytest

from funding_arb.config.schema import HedgingConfig, QuotingConfig
from funding_arb.core.enums import (
    ArbDirection,
    HedgeTriggerReason,
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    PricingMode,
    VenueId,
)
from funding_arb.core.types import FillEvent, InstrumentMeta, OrderBookSnapshot, PriceLevel
from funding_arb.execution.accumulator import ExposureAccumulator
from funding_arb.strategy.quoter import MakerQuoter


def _make_fill(
    fill_id: str,
    role: LegRole,
    side: OrderSide,
    qty_base: str,
    price: str = "60000",
    cl_ord_id: str = "ord1",
    ts_ms: int = 1000,
) -> FillEvent:
    return FillEvent(
        fill_id=fill_id,
        client_order_id=cl_ord_id,
        exchange_order_id=f"ex_{fill_id}",
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        inst_type=InstrumentType.SPOT if role == LegRole.MAKER else InstrumentType.PERP,
        leg_type=LegType.SPOT if role == LegRole.MAKER else LegType.PERP,
        leg_role=role,
        side=side,
        fill_price=Decimal(price),
        fill_qty_base=Decimal(qty_base),
        fee=Decimal("0"),
        fee_ccy="USDT",
        is_maker=(role == LegRole.MAKER),
        ts_ms=ts_ms,
    )


@pytest.mark.parametrize("compensate", [False, True])
def test_paired_close_qty_includes_wallet_fee_and_unwind(compensate: bool) -> None:
    acc = ExposureAccumulator("BTC", OrderSide.SELL, HedgingConfig(compensate_base_fee=compensate))
    spot = replace(_make_fill("s", LegRole.MAKER, OrderSide.BUY, "0.1"),
                   fee=Decimal("0.0001"), fee_ccy="BTC")
    perp = _make_fill("p", LegRole.TAKER, OrderSide.SELL, "0.1", cl_ord_id="hedge")
    acc.record_fill(spot)
    assert acc.paired_close_qty_base(ArbDirection.POSITIVE) == 0
    acc.record_fill(perp)
    acc.record_fill(spot)
    assert acc.paired_close_qty_base(ArbDirection.POSITIVE) == Decimal("0.0999")
    acc.record_unwind_fill(_make_fill("u", LegRole.MAKER, OrderSide.SELL, "0.04", cl_ord_id="unwind"))
    assert acc.paired_close_qty_base(ArbDirection.POSITIVE) == Decimal("0.0599")
    assert acc.paired_close_qty_base(ArbDirection.NEGATIVE) == 0


def test_reverse_close_qty_with_perp_maker() -> None:
    acc = ExposureAccumulator("BTC", OrderSide.SELL, HedgingConfig())
    acc.record_fill(replace(_make_fill("p", LegRole.MAKER, OrderSide.BUY, "0.12"),
                            inst_type=InstrumentType.PERP, leg_type=LegType.PERP))
    acc.record_fill(replace(_make_fill("s", LegRole.TAKER, OrderSide.SELL, "0.1"),
                            inst_type=InstrumentType.MARGIN, leg_type=LegType.SPOT))
    assert acc.paired_close_qty_base(ArbDirection.NEGATIVE) == Decimal("0.1")


def test_accumulator_threshold_dust_and_inflight_lock(okx_btc_perp_meta: InstrumentMeta) -> None:
    cfg = HedgingConfig(
        hedge_threshold_usdt=Decimal("500"),
        max_unhedged_sec=15.0,
        adverse_move_bps=Decimal("20"),
    )
    acc = ExposureAccumulator(base_ccy="BTC", taker_side=OrderSide.SELL, hedging_config=cfg)

    # 1. Small partial Maker fill: 0.004 BTC ($240 < $500 and < 1 contract of 0.01 BTC)
    assert acc.record_fill(_make_fill("f1", LegRole.MAKER, OrderSide.BUY, "0.004", ts_ms=1000))
    # Duplicate WS fill must be ignored
    assert not acc.record_fill(_make_fill("f1", LegRole.MAKER, OrderSide.BUY, "0.004", ts_ms=1000))

    d1 = acc.evaluate_hedge(
        taker_meta=okx_btc_perp_meta,
        mark_or_mid_price=Decimal("60000"),
        now_ts_ms=1100,
    )
    assert not d1.should_hedge
    assert d1.residual_dust_base == Decimal("0.004")

    # 2. Second Maker fill: +0.009 BTC -> cumulative 0.013 BTC ($780 >= $500)
    # Orderable on OKX Perp (ctVal=0.01) = 0.01 BTC (1 contract), residual dust = 0.003 BTC!
    acc.record_fill(_make_fill("f2", LegRole.MAKER, OrderSide.BUY, "0.009", ts_ms=1500))
    d2 = acc.evaluate_hedge(
        taker_meta=okx_btc_perp_meta,
        mark_or_mid_price=Decimal("60000"),
        now_ts_ms=1600,
    )
    assert d2.should_hedge
    assert d2.reason == HedgeTriggerReason.NOTIONAL_THRESHOLD
    assert d2.hedge_qty_base == Decimal("0.01")
    assert d2.residual_dust_base == Decimal("0.003")

    # 3. Lock in-flight Taker order -> subsequent check MUST NOT double-hedge while order is in flight!
    acc.lock_in_flight_hedge("hdg_1", Decimal("0.01"))
    d3 = acc.evaluate_hedge(
        taker_meta=okx_btc_perp_meta,
        mark_or_mid_price=Decimal("60000"),
        now_ts_ms=1650,
    )
    assert not d3.should_hedge
    assert acc.effective_unhedged_signed_base == Decimal("0.003")

    # 4. Taker fill arrives -> net delta drops to +0.003 BTC and in-flight lock clears automatically
    acc.record_fill(
        _make_fill("f3", LegRole.TAKER, OrderSide.SELL, "0.01", cl_ord_id="hdg_1", ts_ms=1700)
    )
    assert acc.in_flight_hedge_qty_base == Decimal("0")
    assert acc.raw_net_delta_base == Decimal("0.003")


def test_accumulator_timeout_and_adverse_drift_triggers(okx_btc_perp_meta: InstrumentMeta) -> None:
    cfg = HedgingConfig(
        hedge_threshold_usdt=Decimal("2000"),  # High threshold so notional won't trigger
        max_unhedged_sec=10.0,
        adverse_move_bps=Decimal("15"),
    )
    acc = ExposureAccumulator(base_ccy="BTC", taker_side=OrderSide.SELL, hedging_config=cfg)
    # 0.01 BTC @ 60000 = $600 (< $2000 threshold, but >= 1 contract)
    acc.record_fill(_make_fill("f1", LegRole.MAKER, OrderSide.BUY, "0.01", price="60000", ts_ms=1000))

    # Price drops 20 bps (60000 -> 59880) before timeout -> triggers ADVERSE_PRICE_MOVE!
    d_adverse = acc.evaluate_hedge(
        taker_meta=okx_btc_perp_meta,
        mark_or_mid_price=Decimal("59880"),
        now_ts_ms=3000,
    )
    assert d_adverse.should_hedge
    assert d_adverse.reason == HedgeTriggerReason.ADVERSE_PRICE_MOVE

    # If price stays flat at 60000, after 11s -> triggers MAX_DURATION_TIMEOUT!
    d_timeout = acc.evaluate_hedge(
        taker_meta=okx_btc_perp_meta,
        mark_or_mid_price=Decimal("60000"),
        now_ts_ms=12000,
    )
    assert d_timeout.should_hedge
    assert d_timeout.reason == HedgeTriggerReason.MAX_DURATION_TIMEOUT


def test_maker_quoter_inside_spread_and_basis_gate(okx_btc_spot_meta: InstrumentMeta) -> None:
    quoter = MakerQuoter(
        QuotingConfig(
            pricing_mode=PricingMode.INSIDE_SPREAD,
            post_only=True,
            min_acceptable_basis_bps=Decimal("-2.0"),
        )
    )
    spot_book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="BTC-USDT",
        bids=(PriceLevel(Decimal("60000.0"), Decimal("1")),),
        asks=(PriceLevel(Decimal("60000.5"), Decimal("1")),),
    )
    perp_good_book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="BTC-USDT-SWAP",
        bids=(PriceLevel(Decimal("60006.0"), Decimal("5")),),
        asks=(PriceLevel(Decimal("60006.5"), Decimal("5")),),
    )
    proposal = quoter.propose_quote(
        maker_book=spot_book,
        taker_book=perp_good_book,
        maker_side=OrderSide.BUY,
        maker_meta=okx_btc_spot_meta,
    )
    assert proposal.allowed_by_basis
    assert proposal.target_price == Decimal("60000.1")  # bid1 + 1 tick, strictly < ask1

    # Deeply backwardated Perp book -> rejected by basis gate
    perp_bad_book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="BTC-USDT-SWAP",
        bids=(PriceLevel(Decimal("59950.0"), Decimal("5")),),
        asks=(PriceLevel(Decimal("59950.5"), Decimal("5")),),
    )
    bad_proposal = quoter.propose_quote(
        maker_book=spot_book,
        taker_book=perp_bad_book,
        maker_side=OrderSide.BUY,
        maker_meta=okx_btc_spot_meta,
    )
    assert not bad_proposal.allowed_by_basis
