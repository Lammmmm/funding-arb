from __future__ import annotations

import asyncio
import sqlite3
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi.testclient import TestClient

from funding_arb.config.schema import AppConfig, ExchangeConfig, RiskConfig, TaskTargetConfig
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    OrderSide,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError, LeverageSetupError
from funding_arb.core.types import AccountHealth, SpotBalanceSnapshot, now_ms
from funding_arb.gateways.base import ExchangeCredentials
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.global_risk import (
    CapitalReservationManager,
    GlobalCapitalRiskGate,
    GlobalRiskConfig,
)
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.leverage_engine import (
    apply_portfolio_leverage_plan,
    plan_portfolio_leverage,
)
from funding_arb.risk.market_snipe import MarketSnipeRisk
from funding_arb.risk.pre_trade import PreTradeChecker
from funding_arb.risk.v2 import (
    Coin,
    Evaluator,
    Frame,
    RiskPolicy,
    Tier,
)
from funding_arb.server.app import create_app

D = Decimal


def _coin(
    symbol: str = "SOL",
    *,
    px: str = "100",
    spot: str = "0",
    debt: str = "0",
    perp: str = "0",
    perp_lever: str = "10",
    spot_lever: str = "5",
    inst_perp_max_lever: str = "50",
    perp_tiers: tuple[Tier, ...] | None = None,
    margin_tiers: tuple[Tier, ...] | None = None,
    funding_apr: str = "10",
    borrow_apr: str = "30",
    fee: str = "0.0005",
) -> Coin:
    p_tiers = perp_tiers or (
        Tier(D("20"), D("0.005"), D("0.05"), D("20")),
        Tier(D("100"), D("0.02"), D("0.20"), D("5")),
        Tier(D("500"), D("0.05"), D("0.3333"), D("3")),
    )
    m_tiers = margin_tiers or (
        Tier(D("20"), D("0.02"), D("0.10"), D("10")),
        Tier(D("100"), D("0.05"), D("0.20"), D("5")),
        Tier(D("500"), D("0.10"), D("0.3333"), D("3")),
    )
    p = D(px)
    return Coin(
        symbol=symbol,
        spot=D(spot),
        debt=D(debt),
        perp=D(perp),
        px=p,
        mark=p,
        discounts=((D("Infinity"), D("1")),),
        margin_tiers=m_tiers,
        perp_tiers=p_tiers,
        perp_lever=D(perp_lever),
        spot_lever=D(spot_lever),
        fee=D(fee),
        funding_apr=D(funding_apr),
        borrow_apr=D(borrow_apr),
        inst_perp_max_lever=D(inst_perp_max_lever),
    )


def _frame(
    *,
    equity: str = "10000",
    available: str = "9000",
    imr: str = "1000",
    mmr: str = "200",
    free_cash: str = "9000",
    coins: tuple[Coin, ...] | None = None,
    borrow_cap: str = "100000",
    book_cap: str = "100000",
    exchange_cap: str = "100000",
    swap_max_size_usd: str = "100000",
    order_size_cap_usd: str = "100000",
    pending_order_symbols: tuple[str, ...] = (),
    ts_ms: int | None = None,
) -> Frame:
    eq = D(equity)
    mmr_d = D(mmr)
    stamp = now_ms() if ts_ms is None else ts_ms
    return Frame(
        equity=eq,
        available=D(available),
        imr=D(imr),
        mmr=mmr_d,
        mm=(eq / mmr_d) if mmr_d > 0 else None,
        ts_ms=stamp,
        coins=coins or (_coin("SOL"),),
        borrow_cap=D(borrow_cap),
        book_cap=D(book_cap),
        exchange_cap=D(exchange_cap),
        free_cash=D(free_cash),
        balance_ts=stamp,
        step_usd=D("1"),
        minimum_usd=D("1"),
        swap_max_size_usd=D(swap_max_size_usd),
        order_size_cap_usd=D(order_size_cap_usd),
        pending_order_symbols=pending_order_symbols,
    )


# ---------------------------------------------------------------------------
# 1. Sole Open Hard Floor: MM >= 500% & Unconditional CLOSE
# ---------------------------------------------------------------------------


def test_mm_500_sole_open_floor_and_legacy_caps_removed():
    policy = RiskPolicy()
    assert policy.post_open == D("5.0")
    assert policy.stress_hard_gate is False
    assert policy.concentration_pct == D("100")
    assert policy.max_imr_pct == D("100")
    assert policy.reserve_pct == D("0")

    wide_tier = (Tier(D("5000"), D("0.01"), D("0.05"), D("20")),)
    c = _coin(
        "SOL",
        perp_lever="20",
        spot_lever="10",
        perp_tiers=wide_tier,
        margin_tiers=(Tier(D("5000"), D("0.02"), D("0.10"), D("10")),),
        funding_apr="25",  # informational only
        borrow_apr="80",
    )
    f = _frame(
        equity="10000",
        available="9800",
        imr="200",
        mmr="100",
        free_cash="9800",
        coins=(c,),
        borrow_cap="0",  # instant borrow 0 must NOT reject total max_open
        book_cap="0",  # instant book 0 must NOT reject total max_open
        order_size_cap_usd="500",
    )
    ev = Evaluator(f, "SOL", ArbDirection.NEGATIVE, policy)
    report = ev.report(D("20000"), f.ts_ms)
    assert report["reasons"] == []
    assert report["max_open"] >= D("20000")
    assert report["projected_mm"] >= D("5.0")
    keys = [b["key"] for b in report["capacity_breakdown"]]
    assert keys == [
        "mm_floor_capacity",
        "avail_margin",
        "published_tier_cap",
        "immediate_batch_liquidity",
    ]
    assert report["capacity_breakdown"][-1]["usd"] == D("0")

    low_eq = _frame(
        equity="1000",
        available="950",
        imr="100",
        mmr="180",  # current MM = 5.55x
        free_cash="950",
        coins=(c,),
    )
    ev_low = Evaluator(low_eq, "SOL", ArbDirection.NEGATIVE, policy)
    rep_low = ev_low.report(D("2000"), low_eq.ts_ms)
    assert rep_low["projected_mm"] < D("5.0") or rep_low["max_open"] < D("2000")


@pytest.mark.asyncio
async def test_global_gate_mm_500_and_unconditional_close(tmp_path):
    ledger = RiskLedger(tmp_path / "risk.sqlite3")
    res = CapitalReservationManager()
    cfg_default = GlobalRiskConfig()
    assert cfg_default.auto_increase_leverage is True
    assert cfg_default.max_active_open_tasks == 20
    assert cfg_default.min_margin_ratio == D("5.00")
    cfg = cfg_default.model_copy(update={"margin_ratio_gate_enabled": True})

    # Even with historical reducing=1 in ledger, OPEN still succeeds when projected MM >= 5.0
    ledger.observe(D("2.5"), 1000, 1000)
    assert ledger.snapshot()["reducing"] == 1

    # Without V2 ledger override, GlobalCapitalRiskGate enforces MM >= 5.0 directly
    gate_direct = GlobalCapitalRiskGate(
        reservations=res,
        risk_config_provider=lambda: cfg,
        v2_risk_ledger=None,
    )
    health_low = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=D("1000"),
        available_margin_usd=D("800"),
        maintenance_margin_usd=D("222"),
        margin_ratio=D("4.50"),
        initial_margin_usd=D("200"),
    )
    d_open_low = await gate_direct.evaluate_open_risk(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        direction=ArbDirection.NEGATIVE,
        planned_notional_usdt=D("2000"),
        single_slice_usdt=D("500"),
        health=health_low,
        balances={},
        swap_positions=[],
        prefer_official_simulation=False,
    )
    assert not d_open_low.allowed and "5.00" in d_open_low.reason

    # With V2 ledger + historical reducing=1 flag, V2 authoritative mode delegates MM>=5.0 to Evaluator
    gate = GlobalCapitalRiskGate(
        reservations=res,
        risk_config_provider=lambda: cfg,
        v2_risk_ledger=ledger,
    )

    # Legacy single/total caps (e.g. 5000 on 1000 equity) do NOT block when projected MM >= 5.0
    health_high = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=D("1000"),
        available_margin_usd=D("800"),
        maintenance_margin_usd=D("50"),
        margin_ratio=D("20.0"),
        initial_margin_usd=D("100"),
    )
    d_open_ok = await gate.evaluate_open_risk(
        ccy="SOL",
        spot_symbol="SOL-USDT",
        perp_symbol="SOL-USDT-SWAP",
        direction=ArbDirection.NEGATIVE,
        planned_notional_usdt=D("5000"),
        single_slice_usdt=D("500"),
        health=health_high,
        balances={},
        swap_positions=[],
        prefer_official_simulation=False,
    )
    assert d_open_ok.allowed and d_open_ok.max_allowed_notional_usdt == D("5000")

    # CLOSE task is unconditionally allowed even at MM = 1.50
    cfg_close = AppConfig(
        exchange=ExchangeConfig(venue=VenueId.OKX),
        task=TaskTargetConfig(
            task_id="close-mm-low",
            symbol_base="SOL",
            spot_symbol="SOL-USDT",
            perp_symbol="SOL-USDT-SWAP",
            action=ArbAction.CLOSE,
            direction=ArbDirection.NEGATIVE,
            target_notional_usdt=D("1000"),
        ),
        risk=RiskConfig(min_margin_ratio=D("5.00")),
    )
    crit_health = AccountHealth(
        venue=VenueId.OKX,
        total_equity_usd=D("1000"),
        available_margin_usd=D("100"),
        maintenance_margin_usd=D("666.67"),
        margin_ratio=D("1.50"),
        initial_margin_usd=D("800"),
    )
    close_gw = SimpleNamespace(
        get_account_health=AsyncMock(return_value=crit_health),
        get_account_balances=AsyncMock(
            return_value={
                "USDT": SpotBalanceSnapshot(
                    venue=VenueId.OKX,
                    ccy="USDT",
                    equity_base=D("100"),
                    cash_balance_base=D("100"),
                    liability_base=D("0"),
                    available_balance_base=D("100"),
                ),
                "SOL": SpotBalanceSnapshot(
                    venue=VenueId.OKX,
                    ccy="SOL",
                    equity_base=D("10"),
                    cash_balance_base=D("10"),
                    liability_base=D("0"),
                    available_balance_base=D("10"),
                ),
            }
        ),
        get_instrument_meta=AsyncMock(
            side_effect=lambda sym, inst_type: SimpleNamespace(
                min_size=D("0.01"),
                min_notional=D("1"),
                contract_value=D("1"),
                max_leverage=D("50"),
            )
        ),
        get_borrow_info=AsyncMock(
            return_value=SimpleNamespace(available_base=D("0"), annual_rate=D("0"), max_borrow_base=D("0"))
        ),
        get_swap_position=AsyncMock(return_value=SimpleNamespace(position_base=D("-10"))),
        configure_account_for_arb=AsyncMock(),
    )
    await PreTradeChecker(cfg_close, close_gw).verify_all(D("100"))


# ---------------------------------------------------------------------------
# 2. Tier-Aware Bidirectional Cross-Margin Leverage Engine
# ---------------------------------------------------------------------------


def test_tier_aware_step_down_with_buffer_and_smart_fallback():
    # Perp tier1: 0..20 (max 20x), tier2: 20..52 (max 5x), tier3: 52..200 (max 3x)
    # 50 * 1.10 = 55 SOL -> Tier 3 (3x); 50 * 1.02 = 51 SOL -> Tier 2 (5x)
    p_tiers = (
        Tier(D("20"), D("0.005"), D("0.05"), D("20")),
        Tier(D("52"), D("0.02"), D("0.20"), D("5")),
        Tier(D("200"), D("0.05"), D("0.3333"), D("3")),
    )
    m_tiers = (
        Tier(D("20"), D("0.02"), D("0.10"), D("10")),
        Tier(D("52"), D("0.05"), D("0.20"), D("5")),
        Tier(D("200"), D("0.10"), D("0.3333"), D("3")),
    )
    sol = _coin(
        "SOL",
        perp_lever="20",
        spot_lever="10",
        perp_tiers=p_tiers,
        margin_tiers=m_tiers,
    )
    # Plenty of availEq (4000) -> 1.10x buffer wins cleanly (steps down to 3x/3x)
    f_rich = _frame(equity="10000", available="4000", imr="0", mmr="100", coins=(sol,))
    plan_a = plan_portfolio_leverage(
        frame=f_rich,
        policy=RiskPolicy(),
        target_symbol="SOL",
        target_direction=ArbDirection.NEGATIVE,
        planned_remaining_base=D("50"),
        planned_remaining_usd=D("5000"),
    )
    assert plan_a.buffer_multiplier == D("1.10")
    assert plan_a.used_tight_fallback is False
    assert {lp.leg: lp.optimal_leverage for lp in plan_a.legs} == {"perp": D("3"), "borrow": D("3")}

    # availEq = 2200 -> 3x+3x requires ~3333 > 2200, smart fallback to 1.02 keeps Tier 2 (5x+5x -> 2000 <= 2200)!
    f_tight = _frame(equity="10000", available="2200", imr="0", mmr="100", coins=(sol,))
    plan_b = plan_portfolio_leverage(
        frame=f_tight,
        policy=RiskPolicy(),
        target_symbol="SOL",
        target_direction=ArbDirection.NEGATIVE,
        planned_remaining_base=D("50"),
        planned_remaining_usd=D("5000"),
    )
    assert plan_b.buffer_multiplier == D("1.02")
    assert plan_b.used_tight_fallback is True
    assert {lp.leg: lp.optimal_leverage for lp in plan_b.legs} == {"perp": D("5"), "borrow": D("5")}
    assert plan_b.admissible_after_plan is True


def test_existing_holdings_step_up_interest_headroom_pending_protection_and_pending_orders():
    btc = _coin(
        "BTC",
        px="100",
        perp="-10",
        debt="19.6",
        perp_lever="3",
        spot_lever="3",
        perp_tiers=(
            Tier(D("50"), D("0.005"), D("0.04"), D("25")),
            Tier(D("200"), D("0.02"), D("0.10"), D("10")),
        ),
        margin_tiers=(
            Tier(D("20"), D("0.02"), D("0.10"), D("10")),
            Tier(D("100"), D("0.05"), D("0.20"), D("5")),
        ),
    )
    eth = _coin(
        "ETH",
        px="100",
        perp="-2",
        debt="2",
        perp_lever="5",
        spot_lever="5",
        perp_tiers=(
            Tier(D("10"), D("0.005"), D("0.05"), D("20")),
            Tier(D("100"), D("0.02"), D("0.20"), D("5")),
        ),
        margin_tiers=(
            Tier(D("10"), D("0.02"), D("0.10"), D("10")),
            Tier(D("100"), D("0.05"), D("0.20"), D("5")),
        ),
    )
    xrp = _coin("XRP", px="100", perp="-5", debt="5", perp_lever="3", spot_lever="3")
    f = _frame(
        equity="20000",
        available="12000",
        imr="4000",
        mmr="500",
        coins=(btc, eth, xrp),
        pending_order_symbols=("XRP",),
    )

    plan = plan_portfolio_leverage(
        frame=f,
        policy=RiskPolicy(),
        target_symbol=None,
        pending_target_base_by_ccy={"ETH": D("20")},
    )
    by_key = {(lp.symbol, lp.leg): lp for lp in plan.legs}

    assert by_key[("BTC", "perp")].action == "raise"
    assert by_key[("BTC", "perp")].optimal_leverage == D("25")
    assert by_key[("BTC", "borrow")].action == "raise"
    assert by_key[("BTC", "borrow")].optimal_leverage == D("5")
    assert by_key[("BTC", "borrow")].interest_buffer_applied is True

    assert by_key[("ETH", "perp")].action == "hold"
    assert by_key[("ETH", "perp")].optimal_leverage == D("5")
    assert by_key[("ETH", "perp")].protected_by_pending_task is True

    assert by_key[("XRP", "perp")].action == "hold"
    assert by_key[("XRP", "perp")].blocked_by_pending_orders is True
    assert by_key[("XRP", "borrow")].action == "hold"


@pytest.mark.asyncio
async def test_apply_plan_step_ups_before_step_downs_and_partial_raise_tolerance():
    btc = _coin("BTC", perp="-1", debt="0", perp_lever="3", spot_lever="5")
    eth = _coin("ETH", perp="-1", debt="0", perp_lever="3", spot_lever="5")
    sol = _coin(
        "SOL",
        perp="0",
        debt="0",
        perp_lever="20",
        spot_lever="5",
        perp_tiers=(
            Tier(D("10"), D("0.005"), D("0.05"), D("20")),
            Tier(D("100"), D("0.02"), D("0.20"), D("5")),
        ),
    )
    f = _frame(equity="10000", available="5000", imr="1000", mmr="200", coins=(btc, eth, sol))
    plan = plan_portfolio_leverage(
        frame=f,
        policy=RiskPolicy(),
        target_symbol="SOL",
        target_direction=ArbDirection.NEGATIVE,
        planned_remaining_base=D("20"),
        planned_remaining_usd=D("2000"),
    )

    calls: list[tuple[str, str, str]] = []

    class MockBiGateway:
        async def set_cross_leverage(
            self,
            *,
            base_ccy: str,
            perp_symbol: str,
            leg: str,
            leverage: Decimal,
            expected_current: Decimal | None = None,
            allow_increase: bool = True,
            allow_decrease: bool = True,
        ) -> Decimal:
            calls.append((base_ccy, leg, str(leverage)))
            if base_ccy == "ETH" and leg == "perp":
                raise GatewayError("exchange temporarily rejected auxiliary raise")
            return leverage

    res = await apply_portfolio_leverage_plan(
        MockBiGateway(),
        plan,
        allow_increase=True,
        allow_decrease=True,
        require_target_step_down=True,
    )
    raise_indices = [i for i, c in enumerate(calls) if c[0] in ("BTC", "ETH")]
    down_indices = [i for i, c in enumerate(calls) if c[0] == "SOL" and c[1] == "perp"]
    assert raise_indices and down_indices and max(raise_indices) < min(down_indices)
    assert len(res["failed"]) == 1 and res["failed"][0]["symbol"] == "ETH"
    assert any(c["symbol"] == "SOL" and c["leg"] == "perp" and c["confirmed"] == "5" for c in res["applied"])


@pytest.mark.asyncio
async def test_okx_set_cross_leverage_readback_confirmation():
    bus = AsyncEventBus()
    state = {"perp": "5", "margin": "5", "unconfirmed": False}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v5/public/time":
            return httpx.Response(200, json={"code": "0", "data": [{"ts": "1700000000000"}]})
        if path == "/api/v5/account/leverage-info":
            if "instId" in request.url.params:
                return httpx.Response(200, json={"code": "0", "data": [{"lever": state["perp"], "mgnMode": "cross"}]})
            return httpx.Response(200, json={"code": "0", "data": [{"lever": state["margin"], "mgnMode": "cross"}]})
        if path == "/api/v5/account/set-leverage":
            import json as _json

            body = _json.loads(request.content.decode())
            if not state["unconfirmed"]:
                if "instId" in body:
                    state["perp"] = str(body["lever"])
                else:
                    state["margin"] = str(body["lever"])
            return httpx.Response(200, json={"code": "0", "data": [{"lever": str(body["lever"]), "mgnMode": "cross"}]})
        return httpx.Response(404, json={"code": "1", "msg": path})

    gw = OkxExchangeGateway(
        ExchangeConfig(),
        ExchangeCredentials("k", "s", "p", simulated=False),
        bus,
        http_transport=httpx.MockTransport(handler),
    )
    await gw.connect()
    try:
        new_perp = await gw.set_cross_leverage(
            base_ccy="SOL",
            perp_symbol="SOL-USDT-SWAP",
            leg="perp",
            leverage=D("15"),
            expected_current=D("5"),
        )
        assert new_perp == D("15") and state["perp"] == "15"

        state["unconfirmed"] = True
        with pytest.raises(LeverageSetupError, match="未确认"):
            await gw.set_cross_leverage(
                base_ccy="SOL",
                perp_symbol="SOL-USDT-SWAP",
                leg="borrow",
                leverage=D("8"),
                expected_current=D("5"),
            )
    finally:
        await gw.close()


# ---------------------------------------------------------------------------
# 3. Mid-Run Dynamic Step-Down, Concurrency, Waiting=0 Reservation, Marginal Math
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_market_snipe_mid_run_dynamic_tier_step_down_and_resampling(tmp_path, monkeypatch):
    from test_market_snipe import finish_task, setup

    engine, gw, t, _ = await setup(tmp_path, "2500")
    t.request = t.request.model_copy(update={"max_unhedged_usdt": None, "auto_fit_leverage": True})
    ledger = RiskLedger(tmp_path / "midrun.sqlite3")
    reservations = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(
        gate=gate,
        reservations=reservations,
        risk_config_provider=lambda: cfg,
    )
    engine.risk = risk

    lev_state = {"perp": D("10"), "borrow": D("10"), "resamples_after_stepdown": 0}
    stepdown_calls: list[tuple[str, str, str]] = []

    async def mock_set_cross_leverage(
        *,
        base_ccy: str,
        perp_symbol: str,
        leg: str,
        leverage: Decimal,
        expected_current: Decimal | None = None,
        allow_increase: bool = True,
        allow_decrease: bool = True,
    ) -> Decimal:
        stepdown_calls.append((base_ccy, leg, str(leverage)))
        lev_state[leg] = leverage
        return leverage

    gw.set_cross_leverage = mock_set_cross_leverage

    async def dynamic_frame(*args, **kwargs):
        from funding_arb.core.types import now_ms

        ts = now_ms()
        if lev_state["perp"] <= D("3"):
            lev_state["resamples_after_stepdown"] += 1
        c = _coin(
            "SOL",
            px="100",
            perp=str(t.hedged_notional / D("100")),
            debt=str(t.spot_notional / D("100")),
            perp_lever=str(lev_state["perp"]),
            spot_lever=str(lev_state["borrow"]),
            perp_tiers=(
                Tier(D("10"), D("0.005"), D("0.05"), D("20")),
                Tier(D("100"), D("0.02"), D("0.20"), D("3")),
            ),
            margin_tiers=(
                Tier(D("10"), D("0.02"), D("0.10"), D("10")),
                Tier(D("100"), D("0.05"), D("0.20"), D("3")),
            ),
        )
        return replace(
            _frame(
                equity="100000",
                available="80000",
                imr="1000",
                mmr="200",
                coins=(c,),
                order_size_cap_usd="1000",
                book_cap="1000",
            ),
            ts_ms=ts,
            balance_ts=ts,
        ), D("1")

    monkeypatch.setattr("funding_arb.risk.market_snipe.read_frame", AsyncMock(side_effect=dynamic_frame))
    gw.get_funding_snapshot = AsyncMock(
        return_value=SimpleNamespace(funding_rate=D("-0.001"), interval_hours=D("2"))
    )

    await engine.control(t.task_id, "start")
    snap = await finish_task(engine, t)
    assert snap["status"] == "completed", snap
    assert t.spot_notional == D("2500") and t.hedged_notional == D("2500")
    sell_batches = [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL]
    assert len(sell_batches) >= 3 and all(b <= D("1000") for b in sell_batches)
    assert sum(sell_batches) == D("2500")
    assert ("SOL", "perp", "3") in stepdown_calls
    assert lev_state["resamples_after_stepdown"] >= 1
    await engine.shutdown()


@pytest.mark.asyncio
async def test_five_concurrent_waiting_tasks_zero_reservation_and_exact_marginal_mm_block(tmp_path, monkeypatch):
    from funding_arb.core.types import now_ms

    ledger = RiskLedger(tmp_path / "conc.sqlite3")
    reservations = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    assert cfg.max_active_open_tasks == 20
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)

    class TaskStub:
        def __init__(self, tid: str, ccy: str, target: str) -> None:
            self.task_id = tid
            self.ccy = ccy
            self.spot_symbol = f"{ccy}-USDT"
            self.perp_symbol = f"{ccy}-USDT-SWAP"
            self.request = SimpleNamespace(
                target_notional_usdt=D(target),
                max_slippage_bps=D("20"),
                auto_fit_leverage=False,
            )
            self.status = "waiting_inventory"
            self.control = "run"
            self.spot_notional = D("0")
            self.hedged_notional = D("0")
            self.activity_version = 1
            self.pending = {}
            self.hedge_failed = False
            self.perp_meta = None
            self.ref_price = D("100")
            self.entry_fee_rate = D("0")
            self.rates = {}
            self.acc = SimpleNamespace(
                in_flight_hedge_qty_base=D("0"),
                confirmed_net_exposure_base=D("0"),
            )
            self.gw = SimpleNamespace(
                list_usdt_margin_markets=AsyncMock(return_value={"BTC-USDT", "ETH-USDT", "SOL-USDT", "XRP-USDT", "DOGE-USDT"}),
                get_funding_snapshot=AsyncMock(
                    return_value=SimpleNamespace(funding_rate=D("-0.001"), interval_hours=D("8"))
                ),
            )

        def set_phase(self, msg: str) -> None:
            self.rates["phase"] = msg

    coins = tuple(
        _coin(
            sym,
            perp_lever="10",
            spot_lever="10",
            perp_tiers=(Tier(D("1000"), D("0.02"), D("0.10"), D("10")),),
            margin_tiers=(Tier(D("1000"), D("0.02"), D("0.10"), D("10")),),
        )
        for sym in ["BTC", "ETH", "SOL", "XRP", "DOGE"]
    )

    async def frame_fn(*args, **kwargs):
        ts = now_ms()
        return _frame(
            equity="1500",
            available="1300",
            imr="200",
            mmr="200",
            coins=coins,
            ts_ms=ts,
        ), D("1")

    monkeypatch.setattr("funding_arb.risk.market_snipe.read_frame", AsyncMock(side_effect=frame_fn))

    tasks = [TaskStub(f"t-{i}", sym, "1000") for i, sym in enumerate(["BTC", "ETH", "SOL", "XRP", "DOGE"], start=1)]
    for t in tasks:
        risk.acquire_task(t)
        await risk.prepare(t)

    assert ledger.other_reserved_usd() == D("0")
    assert ledger.other_reserved_marginal()["imr_usd"] == D("0")

    await risk.authorize(tasks[0], D("1000"), D("0"), D("100"), D("100"))
    other = ledger.other_reserved_marginal(owner="t-2")
    assert other["imr_usd"] == D("200") and other["mmr_usd"] == D("40")

    # Marginal deduction leaves room for ETH (mmr 200+40+40=280 -> MM=1498/280=5.35 >= 5.0)
    await risk.authorize(tasks[1], D("1000"), D("0"), D("100"), D("100"))

    # SOL batch pushes MMR to 320 -> projected MM ~ 4.68 < 5.0 -> precisely blocked by MM floor
    with pytest.raises(AdmissionDenied, match="MM：本批"):
        await risk.authorize(tasks[2], D("1000"), D("0"), D("100"), D("100"))


# ---------------------------------------------------------------------------
# 4. Server APIs & Legacy SQLite Compatibility
# ---------------------------------------------------------------------------


def test_legacy_risk_state_json_loads_without_validation_error(tmp_path):
    db_path = tmp_path / "legacy.sqlite3"
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE risk_state (id INTEGER PRIMARY KEY, policy TEXT NOT NULL, revision INTEGER NOT NULL, "
        "reducing INTEGER NOT NULL, observed INTEGER NOT NULL, owner TEXT, reserved_usd TEXT, "
        "level TEXT, released INTEGER NOT NULL)"
    )
    legacy_json = (
        '{"normal":"4.0","post_open":"3.4","reduce":"3.0","emergency":"2.0",'
        '"recovery":"4.0","stress_hard_gate":true,"concentration_pct":"35"}'
    )
    conn.execute(
        "INSERT INTO risk_state VALUES (1, ?, 7, 1, 1000, NULL, NULL, 'normal', 0)",
        (legacy_json,),
    )
    conn.commit()
    conn.close()

    ledger = RiskLedger(db_path)
    snap = ledger.snapshot()
    assert snap["revision"] == 7
    assert snap["policy"].post_open == D("3.4")
    assert snap["policy"].normal == D("4.0")
    assert snap["policy"].recovery == D("4.0")


def test_server_leverage_preview_optimize_and_simulate_endpoints(tmp_path, monkeypatch):
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "v2-risk.sqlite3"))

    async def _check_assess():
        ledger_tmp = RiskLedger(tmp_path / "assess.sqlite3")
        f_tmp = _frame(
            equity="10000",
            available="9000",
            imr="500",
            mmr="100",
            borrow_cap="0",
            book_cap="0",
            coins=(
                _coin(
                    "SOL",
                    perp_tiers=(Tier(D("500"), D("0.01"), D("0.05"), D("20")),),
                    margin_tiers=(Tier(D("500"), D("0.02"), D("0.10"), D("10")),),
                ),
            ),
        )
        gw_tmp = SimpleNamespace(list_usdt_margin_markets=AsyncMock(return_value={"SOL-USDT"}))
        rep = await assess(
            gw_tmp,
            ledger_tmp,
            Simulation(symbol="SOL", direction="negative", amount_usdt=D("2000")),
            D("20"),
            frame_snapshot=(f_tmp, D("1")),
            market_snipe=True,
        )
        assert rep["max_open_usdt"] >= D("2000")
        assert rep["immediate_batch_cap_usd"] == D("0")

    asyncio.run(_check_assess())

    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.LIVE},
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=False),
        db_path=tmp_path / "state.sqlite3",
        dashboard_token="test-token",
    )
    auth = {"X-Dashboard-Token": "test-token"}

    state = {"imr": D("1000"), "avail": D("8500"), "perp_lever": "3"}

    async def fake_read_frame(*args, **kwargs):
        from funding_arb.core.types import now_ms

        ts = now_ms()
        return replace(
            _frame(
                equity="10000",
                available=str(state["avail"]),
                imr=str(state["imr"]),
                mmr="200",
                coins=(
                    _coin("BTC", perp="-2", perp_lever=state["perp_lever"], debt="0"),
                    _coin("SOL", perp_lever="10", spot_lever="10"),
                ),
            ),
            ts_ms=ts,
            balance_ts=ts,
        ), D("1")

    monkeypatch.setattr("funding_arb.server.app.read_frame", fake_read_frame)
    monkeypatch.setattr("funding_arb.risk.admission.read_frame", fake_read_frame)

    async def fake_apply(gateway, plan, **kwargs):
        state["imr"] = D("200")
        state["avail"] = D("9300")
        state["perp_lever"] = "20"
        return {
            "applied": [{"symbol": "BTC", "leg": "perp", "from": "3", "to": "20", "imr_delta_usd": "-666.67"}],
            "warnings": [],
            "net_estimated_imr_delta_usd": D("-666.67"),
            "total_releasable_imr_usd": D("666.67"),
            "used_tight_fallback": False,
        }

    monkeypatch.setattr("funding_arb.server.app.apply_portfolio_leverage_plan", fake_apply)

    fake_gw = SimpleNamespace(
        list_usdt_margin_markets=AsyncMock(return_value={"BTC-USDT", "SOL-USDT"}),
        get_all_swap_positions=AsyncMock(return_value=[]),
        get_orderbook=AsyncMock(return_value=None),
        get_account_health_and_balances=AsyncMock(
            return_value=(
                AccountHealth(
                    venue=VenueId.OKX,
                    total_equity_usd=D("10000"),
                    available_margin_usd=state["avail"],
                    maintenance_margin_usd=D("200"),
                    margin_ratio=D("50"),
                    initial_margin_usd=state["imr"],
                ),
                {},
            )
        ),
    )
    rt = app.state.runtimes[VenueId.OKX]
    monkeypatch.setattr(rt.portfolio, "_has_credentials", lambda: True)
    monkeypatch.setattr(rt.portfolio, "_get_gateway", AsyncMock(return_value=fake_gw))
    fake_snipe_task = SimpleNamespace(
        task_id="snipe-api-check",
        ccy="BTC",
        status="waiting_inventory",
        request=SimpleNamespace(target_notional_usdt=D("0")),
        spot_notional=D("0"),
        runner=None,
        gw=None,
    )
    rt.market_snipe.risk.preview = AsyncMock(
        return_value={
            "valid": True,
            "task_id": "snipe-api-check",
            "max_open_usdt": D("5000"),
            "capacity_breakdown": [
                {"key": "mm_floor_capacity"},
                {"key": "avail_margin"},
                {"key": "published_tier_cap"},
                {"key": "immediate_batch_liquidity"},
            ],
            "leverage_plan": {"summary": "提升 BTC 永续杠杆 3x->20x"},
        }
    )

    with TestClient(app) as client:
        try:
            prev = client.get("/api/risk/v2/leverage/preview?venue=okx&symbol=BTC", headers=auth)
            assert prev.status_code == 200
            prev_data = prev.json()
            assert prev_data["valid"] is True, prev_data
            assert Decimal(prev_data["summary"]["total_releasable_imr_usd"]) > D("0"), prev_data

            opt = client.post("/api/risk/v2/leverage/optimize?venue=okx", json={"symbol": "BTC"}, headers=auth)
            assert opt.status_code == 200
            opt_data = opt.json()
            assert opt_data["valid"] is True, opt_data
            assert Decimal(opt_data["after"]["avail_eq_usd"]) > Decimal(opt_data["before"]["avail_eq_usd"]), opt_data

            sim = client.post(
                "/api/risk/v2/simulate?venue=okx",
                json={"symbol": "SOL", "direction": "negative", "amount_usdt": "1000"},
                headers=auth,
            )
            assert sim.status_code == 200
            sim_data = sim.json()
            assert sim_data["valid"] is True, sim_data
            assert len(sim_data["capacity_breakdown"]) == 4

            rt.market_snipe.tasks["snipe-api-check"] = fake_snipe_task
            task_risk = client.get("/api/v2/market-snipe/tasks/snipe-api-check/risk?venue=okx", headers=auth)
            assert task_risk.status_code == 200
            tr_data = task_risk.json()
            assert tr_data["valid"] is True, tr_data
            assert len(tr_data["capacity_breakdown"]) == 4
            assert "leverage_plan" in tr_data
        finally:
            rt.market_snipe.tasks.pop("snipe-api-check", None)
