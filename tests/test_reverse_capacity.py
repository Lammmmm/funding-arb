from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from funding_arb.core.enums import VenueId
from funding_arb.core.types import AccountHealth
from funding_arb.risk.reverse_capacity import ReverseHolding, size_reverse_basket
from funding_arb.risk.v2 import Coin, RiskPolicy, Tier
from funding_arb.server.reverse_capacity import OkxReverseCapacity


def account():
    # 1000 / 10 = 100 effective denominator, including 10 beyond maintenance.
    return AccountHealth(
        VenueId.OKX,
        D(1000),
        D(800),
        D(90),
        D(10),
        adjusted_equity_usd=D(1000),
        initial_margin_usd=D(200),
    )


def holding(symbol="A", borrow=D(5000)):
    tiers = (Tier(D(10000), D(".05"), D(".1"), D(10)),)
    coin = Coin(symbol, D(-100), D(100), D(100), D(1), D(1), (), tiers, tiers, D(10), D(10), D(0))
    return ReverseHolding(coin, D(1), D(1), borrow)


def size(*items, health=None, inventory=True, policy=None, fx=D(1)):
    return size_reverse_basket(
        health or account(), list(items), policy or RiskPolicy(), fx, inventory=inventory
    )


def test_shared_denominator_redistribution_fx_and_custom_floor():
    a, b = holding("A", D(100)), holding("B")
    r = size(a, b)
    assert r.amount_usdt == 1000 and r.projected_mm == 5
    assert r.allocations_usdt == {"A": D(100), "B": D(900)}
    assert size(a, b, inventory=False).allocations_usdt == {"A": D(500), "B": D(500)}
    assert size(a, b, fx=D(".8")).amount_usdt == 1250
    assert size(a, b, policy=RiskPolicy(post_open=D(8))).amount_usdt == 250
    assert size(a, b, health=replace(account(), margin_ratio=D("4.9"))).amount_usdt == 0


def test_both_legs_repriced_at_tier_jump_and_leverage_ceiling():
    a = holding()
    tiers = (Tier(D(600), D(".05"), D(".1"), D(10)), Tier(D(2000), D(".1"), D(".2"), D(5)))
    c = replace(a.coin, margin_tiers=tiers, perp_tiers=tiers, spot_lever=D(5), perp_lever=D(5))
    assert size(replace(a, coin=c)).amount_usdt == 500  # next lot reprices all 601
    assert size(replace(a, coin=replace(c, spot_lever=D(10))), holding("B")).amount_usdt == 1000
    b = replace(a, coin=replace(c, spot_lever=D(10)))
    assert (
        size(
            b, health=replace(account(), margin_ratio=D(20), maintenance_margin_usd=D(45))
        ).amount_usdt
        == 500
    )


def test_available_imr_fees_lots_and_minimum():
    a = holding()
    assert size(a, health=replace(account(), available_margin_usd=D(100))).amount_usdt == 497
    assert size(a, policy=RiskPolicy(max_imr_pct=D(25))).amount_usdt == 249
    assert size(a, policy=RiskPolicy(reserve_pct=D(70))).amount_usdt == 480
    r = size(replace(a, coin=replace(a.coin, fee=D(".001"))))
    assert r.amount_usdt == 976 and r.projected_mm >= 5
    assert size(replace(a, step=D(3), borrow=D("8.9"))).amount_usdt == 6
    assert size(replace(a, minimum=D(9), borrow=D("8.9"))).amount_usdt == 0
    assert size(replace(a, borrow=D(0))).amount_usdt == 0
    with pytest.raises(ValueError):
        size(replace(a, borrow=None))


@pytest.mark.asyncio
async def test_unconfirmed_borrow_keeps_mm_only_and_refresh_rechecks_policy():
    service = OkxReverseCapacity()
    pair = SimpleNamespace(base_ccy="A", direction="negative", position_status="paired")
    pf = SimpleNamespace(pairs=[pair])
    gw = SimpleNamespace(
        get_account_config=AsyncMock(
            return_value=SimpleNamespace(
                acct_lv="3",
                pos_mode="net_mode",
                auto_loan=True,
                is_restricted=False,
                risk_state_at_risk=False,
            )
        ),
        get_usdt_usd_rate=AsyncMock(return_value=D(1)),
        get_account_trade_fee_rates=AsyncMock(
            return_value=SimpleNamespace(spot_taker_bps=D(0), swap_taker_bps=D(0), source="account")
        ),
    )
    service._holding = AsyncMock(return_value=holding(borrow=None))
    raw = account(), {"A": object()}, [pair]
    r = await service.estimate(gw, pf, raw, {}, D(0))
    assert r.estimated_usdt is None and r.mm_room_usdt == "1000.00"
    service._holding.return_value = holding()
    r = await service.estimate(gw, pf, raw, {"post_open": "8"}, D(0))
    assert r.estimated_usdt == "250.00" and r.projected_mm_pct == "800.00"
    # Inventory wait without a pending order must not blank the whole account.
    waiting = await service.estimate(gw, pf, raw, {"busy_symbols": ["BARD"]}, D(5000))
    assert waiting.estimated_usdt == "1000.00"
    assert "5000.00 USDT" in waiting.note and "BARD" in waiting.note
    # OKX availEq is already net of ordFroz. Charging it twice understates room.
    frozen = replace(account(), order_frozen_margin_usd=D(20), available_margin_usd=D(100))
    r = await service.estimate(gw, pf, (frozen, *raw[1:]), {}, D(0))
    assert r.estimated_usdt == "497.00" and "20.00 USD" in r.note
    r = await service.estimate(gw, pf, raw, {"busy_symbols": ["A"]}, D(10))
    assert r.estimated_usdt == "0.00" and not r.allocations_usdt
    assert (
        await service.estimate(gw, pf, raw, {"reserved_notional_usd": "10"}, D(0))
    ).estimated_usdt is None
    assert (await service.estimate(gw, pf, raw, {"post_open": "10"}, D(0))).estimated_usdt == "0.00"
    assert (
        await service.estimate(gw, pf, raw, {"stress_hard_gate": True}, D(0))
    ).estimated_usdt is None
    service._holding.side_effect = TimeoutError()
    assert (await service.estimate(gw, pf, raw, {}, D(0))).mm_room_usdt is None
    pair.direction = "positive"
    assert (await service.estimate(gw, pf, raw, {}, D(0))).estimated_usdt is None


@pytest.mark.asyncio
async def test_live_adapter_converts_contract_tiers_once_and_refreshes_account_values():
    from funding_arb.core.enums import InstrumentType
    from funding_arb.core.types import InstrumentMeta

    adapter = OkxReverseCapacity()
    pair = SimpleNamespace(
        base_ccy="A", spot_symbol="A-USDT", perp_symbol="A-USDT-SWAP", borrow_available_base="5.5"
    )
    pos = SimpleNamespace(margin_mode="cross", leverage=D(5), mark_price=D(2), position_base=D(100))
    bal = SimpleNamespace(equity_usd=D(-210), equity_base=D(-100), liability_base=D(100))

    async def meta(symbol, kind):
        perp = kind == InstrumentType.PERP
        return InstrumentMeta(
            VenueId.OKX,
            symbol,
            kind,
            "A",
            "USDT",
            D(".01"),
            D(1),
            D(1),
            is_contract=perp,
            contract_val=D(2) if perp else D(1),
        )

    async def get(path, *, auth, params):
        if path.endswith("leverage-info"):
            assert auth and params["ccy"] == "A"
            return [{"lever": "5"}]
        assert path.endswith("position-tiers") and not auth
        return [dict(tier="1", minSz="0", maxSz="200", mmr=".05", imr=".1", maxLever="10")]

    gw = SimpleNamespace(
        get_instrument_meta=meta, http=SimpleNamespace(get=AsyncMock(side_effect=get))
    )
    h = await adapter._holding(gw, pair, pos, bal, D(".9"), D(".001"))
    assert h.step == 2 and h.coin.px == D("2.1") and h.coin.mark == D("1.8")
    assert h.coin.margin_tiers[0].end == 200 and h.coin.perp_tiers[0].end == 400
    assert h.limit(True) == 4
    pair.borrow_available_base = "0"
    assert (await adapter._holding(gw, pair, pos, bal, D(1), D(".001"))).limit(True) == 0
    assert gw.http.get.await_count == 4


@pytest.mark.asyncio
async def test_terminal_reservation_retained_once_and_its_symbol_excluded():
    svc = OkxReverseCapacity()
    pairs = [
        SimpleNamespace(base_ccy=c, direction="negative", position_status="paired") for c in "AB"
    ]
    gw = SimpleNamespace(
        get_account_config=AsyncMock(
            return_value=SimpleNamespace(
                acct_lv="3",
                pos_mode="net_mode",
                auto_loan=True,
                is_restricted=False,
                risk_state_at_risk=False,
            )
        ),
        get_usdt_usd_rate=AsyncMock(return_value=D(1)),
        get_account_trade_fee_rates=AsyncMock(
            return_value=SimpleNamespace(spot_taker_bps=D(0), swap_taker_bps=D(0), source="account")
        ),
    )
    svc._holding = AsyncMock(return_value=holding("B"))
    row = dict(
        owner="parent",
        parent_snipe_task_id=None,
        symbol="A",
        reserved_usd="120",
        reserved_mmr_usd="10",
        reserved_imr_usd="20",
        reserved_fees_usd="5",
        reserved_cash_usd="0",
    )
    policy = dict(
        reserved_notional_usd="120",
        reservations=[row, dict(row, owner="child", parent_snipe_task_id="parent")],
    )
    raw = account(), {"A": object(), "B": object()}, pairs
    result = await svc.estimate(gw, SimpleNamespace(pairs=pairs), raw, policy, D(0))
    assert result.estimated_usdt == "890.00" and "A" in result.note
    assert svc._holding.await_count == 1 and svc._holding.await_args.args[1].base_ccy == "B"
    assert raw[0].margin_ratio == 10
