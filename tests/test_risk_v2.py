import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import now_ms
from funding_arb.risk.admission import Simulation, assess, scenario
from funding_arb.risk.advisor import analyze_capital_efficiency
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.okx_v2 import ladder
from funding_arb.risk.pre_trade import PreTradeChecker
from funding_arb.risk.v2 import (
    PRESETS,
    SCENARIOS,
    ZERO,
    Coin,
    Evaluator,
    Frame,
    RiskPolicy,
    Tier,
    static_reference,
)
from funding_arb.server.risk_monitor import plan_batch
from funding_arb.strategy.borrow_classifier import (
    classify_borrow_eligibility,
    classify_borrow_limit_source,
)


def coin(symbol="BTC", gross="5"):
    tiers = (Tier(D("10"), D(".01"), D(".05"), D(20)), Tier(D(100000), D(".03"), D(".1"), D(10)))
    qty = D(gross)
    return Coin(
        symbol,
        -qty,
        qty,
        qty,
        D(100),
        D(100),
        ((D("Infinity"), D(".95")),),
        tiers,
        tiers,
        D(3),
        D(3),
        D(".001"),
    )


def frame():
    return Frame(
        D(1000),
        D(700),
        D(300),
        D(40),
        D(24),
        now_ms(),
        (coin(), coin("ETH")),
        D(2000),
        D(4000),
        D(3000),
        D(700),
    )


def test_market_pair_does_not_reserve_hedge_initial_margin_twice():
    c = replace(coin('APE'), spot_lever=D('5'))
    f = replace(frame(), equity=D('10000'), available=D('5200'), imr=D('4800'),
                mmr=D('1000'), mm=D('10'), coins=(c,), borrow_cap=D('50000'),
                book_cap=D('50000'), exchange_cap=D('50000'), free_cash=D('5200'))
    policy = RiskPolicy(concentration_pct=100, reserve_pct=0)
    ev = Evaluator(f, 'APE', ArbDirection.NEGATIVE, policy)
    rep = ev.report(ZERO, now_ms())
    assert rep['max_open'] >= D('5000')
    budget = ev.opening_margin_budget(D('5000'))
    assert budget['additional_hedge_buffer_usd'] == ZERO
    assert budget['effective_reserve_usd'] == ZERO
    assert budget['required_usd'] <= budget['effective_available_usd']


def test_opening_margin_budget_uses_exact_paired_imr_and_995_tolerance():
    c = replace(coin('APE'), perp_tiers=(Tier(D('10'), D('.01'), D('.1'), D('10')),
                                        Tier(D('100000'), D('.1'), D('.5'), D('2'))))
    ev = Evaluator(replace(frame(), coins=(c,)), 'APE', ArbDirection.NEGATIVE, RiskPolicy())
    b = ev.opening_margin_budget(D('1000'))
    # At 15 qty (crosses into Tier 2 IM=0.5), perp IM goes from 5*100/3 to 15*100*0.5, plus margin IM
    assert b['paired_initial_usd'] > D('600')
    assert b['additional_hedge_buffer_usd'] == ZERO
    assert b['effective_available_usd'] == ev.f.available * D('0.995')


def evaluate(f=None, p=None):
    return Evaluator(
        f or frame(), "BTC", ArbDirection.NEGATIVE, p or RiskPolicy(concentration_pct=100)
    )


def test_screenshot_static_reference_and_official_mm():
    legacy = RiskPolicy(
        normal=5, post_open=4, recovery=5, max_imr_pct=85, reserve_pct=5, enforced=("standard",)
    )
    r = static_reference(
        D("1001.26"), D("789.40"), D("211.86"), D("11.3771"), D("3947.03"), D(3), D(3), legacy
    )
    assert abs(r["reduction_floor"] - 5511) < 1 and int(r["reduction_floor"] / 1000) == 5
    assert abs(r["opening_floor"] - 3641) < 2
    assert r["available"].quantize(D(".01")) == D("242.70")
    assert r["initial"].quantize(D(".01")) == D("92.51")
    assert int(r["initial"] / 1000) == 0
    assert abs(evaluate().project(D(0)).mm - frame().mm) < D("1e-23")
    balanced = RiskPolicy()
    assert balanced.post_open == D("5.0") and balanced.normal == D("5.0")
    assert balanced.max_imr_pct == D("100") and balanced.reserve_pct == D("0")
    assert balanced.concentration_pct == D("100") and balanced.stress_hard_gate is False
    assert balanced.extreme_stress_floor == D("3") and balanced.cautious_pct == D("100")
    assert balanced.enforced == ("standard", "extreme_up")


@pytest.mark.parametrize(
    ("mm", "level"),
    [
        ("5", "normal"),
        ("4.9", "warning"),
        ("3", "warning"),
        ("2", "reduce"),
        ("1.99", "emergency"),
    ],
)
def test_levels(mm, level):
    assert RiskPolicy().level(D(mm)) == level


@pytest.mark.parametrize(
    "params",
    [
        {"reduce": "1.09"},
        {"stress_floor": "2.99"},
        {"emergency": 3},
        {"enforced": ["extreme_up"]},
        {"max_imr_pct": 101},
    ],
)
def test_policy_rejects_invalid(params):
    with pytest.raises(ValidationError):
        RiskPolicy(**params)


def test_cross_tier_and_market_shocks():
    ev = evaluate()
    edge = ev.project(D(500))
    over = ev.project(D("500.01"))
    assert over.maintenance - edge.maintenance > 39
    initial = ev.project(D(0))
    for moves, basis in SCENARIOS.values():
        for move in moves:
            v = ev.project(D(0), move, basis, "BTC")
            assert v.basis_pnl < 0
            assert v.debt_value == D(500) * (2 + move)
            assert v.equity < initial.equity
    result = ev.stress(D(100), SCENARIOS)
    assert set(result) == set(SCENARIOS)
    for name, (moves, basis) in SCENARIOS.items():
        assert result[name]["mm"] == min(
            ev.project(D(100), move, basis, scope).mm
            for move in moves
            for scope in (None, "BTC", "ETH")
        )


def test_stress_single_coin_can_be_worse_than_common_shock():
    f = frame()
    # Leave delta of opposite sign in the second currency: common shocks can cancel.
    f = replace(
        f,
        equity=D(120),
        mm=D(3),
        coins=(replace(f.coins[0], perp=D(8)), replace(f.coins[1], perp=D(2))),
    )
    result = evaluate(f).stress(D(0), ("standard",))
    assert result["standard"]["scope"] in ("BTC", "ETH")


def test_concentration_bootstrap_and_monotonic_diversification():
    # Default policy sets concentration_pct=100 (no artificial single-coin cap); explicit 35% still works if opted in.
    empty = replace(frame(), imr=ZERO, available=D(1000), mmr=ZERO, mm=None, coins=(coin("BTC", "0"),))
    r_default = evaluate(empty, RiskPolicy()).report(D(100), empty.ts_ms)
    assert r_default["constraints"]["concentration"] is None
    assert r_default["max_open"] > 0

    r_explicit = evaluate(empty, RiskPolicy(concentration_pct=D("35"))).report(D(100), empty.ts_ms)
    assert r_explicit["constraints"]["concentration"] == D(350)

    opt_in = RiskPolicy(
        concentration_pct=D("35"),
        single_coin_equity_mult=D("1.2"),
        single_coin_mm_budget_pct=D("40"),
    )
    # Cold-start empty account with opt-in cap: allows up to single_coin_equity_mult * equity (1200 USD)
    r_empty = evaluate(empty, opt_in).report(D(100), empty.ts_ms)
    assert r_empty["constraints"]["concentration"] == D(1200)
    assert r_empty["max_open"] > 0

    # Two-coin bootstrap (< 3 coins / < 2.5x equity): 3rd coin is NOT deadlocked
    two = replace(frame(), coins=(*frame().coins, coin("SOL", "0")), borrow_cap=D(100))
    r_sol = Evaluator(two, "SOL", ArbDirection.NEGATIVE, opt_in).report(D(80), two.ts_ms)
    assert r_sol["constraints"]["concentration"] == D("538.46")
    assert r_sol["immediate_batch_cap_usd"] == D(100)
    assert r_sol["max_open"] > D(100)

    # Steady-state (>= 2.5x equity and >= 3 coins): overweight coin blocked, underweight coin allowed
    steady = replace(
        frame(),
        available=D(5000),
        coins=(coin("BTC", "15"), coin("ETH", "10"), coin("SOL", "10")),
    )
    r_btc = Evaluator(steady, "BTC", ArbDirection.NEGATIVE, opt_in).report(D(100), steady.ts_ms)
    r_eth = Evaluator(steady, "ETH", ArbDirection.NEGATIVE, opt_in).report(D(100), steady.ts_ms)
    r_eth_rel = Evaluator(
        steady,
        "ETH",
        ArbDirection.NEGATIVE,
        opt_in.model_copy(update={"single_coin_equity_mult": D("1.5")}),
    ).report(D(100), steady.ts_ms)
    assert r_btc["constraints"]["concentration"] == ZERO
    assert r_eth["constraints"]["concentration"] == D("200")
    assert r_eth_rel["constraints"]["concentration"] == D(500)

    # Single-coin MMR budget caps high-MMR coins even in bootstrap
    high_mmr_tiers = (Tier(D(100000), D(".25"), D(".30"), D(3)),)
    heavy = replace(coin("MEME", "0"), margin_tiers=high_mmr_tiers, perp_tiers=high_mmr_tiers)
    f_heavy = replace(empty, coins=(heavy,))
    c_heavy = Evaluator(f_heavy, "MEME", ArbDirection.NEGATIVE, opt_in).limits()["concentration"]
    # equity/reduce * 40% = 1000/3 * 0.4 = 133.3333 USD MMR budget; dual-leg MMR = 0.50 -> ~266.66 USD
    assert D("266") <= c_heavy <= D("267")


def test_global_risk_single_coin_cap_toggle():
    from funding_arb.core.types import AccountHealth, PerpPositionSnapshot, SpotBalanceSnapshot
    from funding_arb.core.enums import VenueId
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )

    async def run():
        health = AccountHealth(
            venue=VenueId.OKX,
            total_equity_usd=D("1000"),
            adjusted_equity_usd=D("1000"),
            available_margin_usd=D("700"),
            initial_margin_usd=D("300"),
            maintenance_margin_usd=D("80"),
            margin_ratio=D("10"),
        )
        bals = {
            "USDT": SpotBalanceSnapshot(
                venue=VenueId.OKX,
                ccy="USDT",
                equity_base=D("1000"),
                cash_balance_base=D("1000"),
                liability_base=D("0"),
                equity_usd=D("1000"),
            ),
            "WLFI": SpotBalanceSnapshot(
                venue=VenueId.OKX,
                ccy="WLFI",
                equity_base=D("-150000"),
                cash_balance_base=D("0"),
                liability_base=D("150000"),
                equity_usd=D("-1200"),
            ),
        }
        pos = [
            PerpPositionSnapshot(
                venue=VenueId.OKX,
                symbol="WLFI-USDT-SWAP",
                base_ccy="WLFI",
                quote_ccy="USDT",
                position_base=D("150000"),
                mark_price=D("0.008"),
            )
        ]

        cfg_off = GlobalRiskConfig()
        assert cfg_off.single_coin_cap_enabled is False
        gate_off = GlobalCapitalRiskGate(
            reservations=CapitalReservationManager(),
            risk_config_provider=lambda: cfg_off,
        )
        res_off = await gate_off.evaluate_open_risk(
            ccy="WLFI",
            spot_symbol="WLFI-USDT",
            perp_symbol="WLFI-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            planned_notional_usdt=D("500"),
            ref_price=D("0.008"),
            health=health,
            balances=bals,
            swap_positions=pos,
        )
        assert res_off.allowed is True

        cfg_on = GlobalRiskConfig(single_coin_cap_enabled=True, single_coin_max_equity_pct=D("120"))
        gate_on = GlobalCapitalRiskGate(
            reservations=CapitalReservationManager(),
            risk_config_provider=lambda: cfg_on,
        )
        res_on = await gate_on.evaluate_open_risk(
            ccy="WLFI",
            spot_symbol="WLFI-USDT",
            perp_symbol="WLFI-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            planned_notional_usdt=D("500"),
            ref_price=D("0.008"),
            health=health,
            balances=bals,
            swap_positions=pos,
        )
        # Artificial single-coin / equity caps are abolished even if legacy fields are populated.
        assert res_on.allowed is True

    asyncio.run(run())


def test_independent_limits_and_reasons():
    f = frame()
    for changed in (
        replace(f, available=D(0)),
        replace(f, mm=D("4.99")),
        replace(f, issues=("unconfirmed order",)),
    ):
        r = evaluate(changed).report(D(1), f.ts_ms)
        assert r["max_open"] == 0 and r["reasons"]
    # Liquidity caps (borrow_cap / book_cap) bound immediate_batch_cap_usd without zeroing total max_open.
    r_zero_liq = evaluate(replace(f, borrow_cap=D(0), book_cap=D(0))).report(D(1), f.ts_ms)
    assert r_zero_liq["max_open"] > 0 and r_zero_liq["immediate_batch_cap_usd"] == 0
    assert evaluate(f).report(D(1), f.ts_ms + 20001)["max_open"] == 0
    cautious = replace(f, mm=D("5.2"))
    r = evaluate(cautious, RiskPolicy(normal=D("6.0"), recovery=D("6.0"), cautious_pct=50)).report(
        D(0), cautious.ts_ms
    )
    assert r["max_open"] <= min(v for k, v in r["constraints"].items() if k in {"MM", "available", "exchange"} and v is not None) / 2


def test_atomic_reserve_restart_policy_and_watermark(tmp_path):
    path = tmp_path / "ledger"
    ledger = RiskLedger(path)
    ts = now_ms()

    def claim(owner):
        try:
            RiskLedger(path).claim(owner, D(90), 0, ts, ts)
            return owner
        except AdmissionDenied:
            return None

    with ThreadPoolExecutor(2) as workers:
        winners = list(filter(None, workers.map(claim, ("t1", "t2"))))
    assert len(winners) == 1
    assert RiskLedger(path).snapshot()["owner"] == winners[0]
    ledger.release(winners[0], ts)
    with pytest.raises(AdmissionDenied):
        ledger.claim("t3", D(1), ledger.snapshot()["revision"], ts, ts)
    ledger.save(PRESETS["conservative"])
    assert RiskLedger(path).snapshot()["policy"] == PRESETS["conservative"]


def test_hysteresis_and_pending_reduction_survive_restart(tmp_path):
    db = tmp_path / "risk"
    ledger = RiskLedger(db)
    ts = now_ms()
    assert ledger.observe(D("2.99"), ts, ts)
    assert RiskLedger(db).observe(D("3.99"), ts + 1, ts + 1)
    rev = ledger.snapshot()["revision"]
    # Historical `reducing` flag no longer deadlocks `claim()`; only an active reduction_batch blocks it.
    assert ledger.begin_batch("close", "{}", rev)
    assert not ledger.begin_batch("duplicate", "{}", rev)
    assert not ledger.observe(D(5), ts + 2, ts + 2)
    with pytest.raises(AdmissionDenied):
        ledger.claim("new", D(5), ledger.snapshot()["revision"], ts + 2, ts + 2)
    ledger.finish_batch("close")
    ledger.claim("new", D(5), ledger.snapshot()["revision"], ts + 2, ts + 2)


def test_borrow_retry_dedup_backoff_and_expiry(tmp_path):
    db = tmp_path / "ledger"
    ledger = RiskLedger(db)
    next_check = ledger.retry("a", "BTC", "zero quota", 10000)
    assert next_check > 10000
    assert ledger.retry("b", "BTC", "zero", 10001) > 10001 and not ledger.waiting("b")
    deadline = ledger.waiting("a")["deadline"]
    assert RiskLedger(db).retry("a", "BTC", "zero", next_check) > next_check
    ledger.retry("b", "BTC", "zero", deadline + 1)
    assert ledger.waiting("b") and not ledger.waiting("a")


def test_paired_reduction_must_improve_actual_projection():
    f = replace(frame(), mm=D("2.9"))
    p = plan_batch(f, "BTC", ArbDirection.NEGATIVE, RiskPolicy())
    assert p["predicted"] > f.mm and p["released"] > 0 and p["qty"] <= f.coins[0].debt
    assert plan_batch(replace(f, book_cap=D(0)), "BTC", ArbDirection.NEGATIVE, RiskPolicy()) is None


def test_contract_tiers_inclusive_bounds_and_gaps():
    meta = SimpleNamespace(is_contract=True, contract_val=D(".1"))

    def row(n, a, b):
        return dict(tier=str(n), minSz=str(a), maxSz=str(b), mmr=".01", imr=".05", maxLever="20")

    assert ladder([row(1, 0, 10), row(2, 11, 20)], meta)[1].end == D(2)
    with pytest.raises(ValueError):
        ladder([row(1, 0, 10), row(2, 12, 20)], meta)


def test_dashboard_simulation_has_no_exchange_writes_and_shares_admission(monkeypatch, tmp_path):
    async def run():
        f = frame()

        class Gateway:
            async def list_usdt_margin_markets(self):
                return {"BTC-USDT"}

        async def read(*args):
            return f, D(1)

        monkeypatch.setattr("funding_arb.risk.admission.read_frame", read)
        ledger = RiskLedger(tmp_path / "l")
        ledger.save(RiskPolicy(concentration_pct=100))
        req = Simulation(symbol="BTC", direction="negative", amount_usdt="1")
        r = await assess(Gateway(), ledger, req, D(20), compare=True)
        assert r["valid"] and len(r["comparison"]) == 5 and ledger.snapshot()["owner"] is None
        assert all(not row["admissible"] for row in r["comparison"] if not row["actual_settings"])
        await assess(Gateway(), ledger, req, D(20), owner="a")
        with pytest.raises(AdmissionDenied):
            await assess(Gateway(), ledger, req, D(20), owner="b")

    asyncio.run(run())


def _live_1000u_snapshot():
    algo_m = (Tier(D("52000"), D(".03"), D(".10"), D(10)), Tier(D("200000"), D(".05"), D(".12"), D(5)))
    algo_p = (Tier(D("120000"), D(".0065"), D(".02"), D(50)), Tier(D("500000"), D(".02"), D(".05"), D(20)))
    wlfi_m = (
        Tier(D("150000"), D(".03"), D(".10"), D(10)),
        Tier(D("250000"), D(".05"), D(".11"), D("9.09")),
        Tier(D("500000"), D(".08"), D(".20"), D(5)),
    )
    wlfi_p = (Tier(D("375000"), D(".02"), D(".10"), D(10)), Tier(D("1000000"), D(".05"), D(".20"), D(5)))
    strk_m = (Tier(D("100000"), D(".03"), D(".10"), D(10)), Tier(D("500000"), D(".05"), D(".15"), D("6.67")))
    strk_p = (Tier(D("200000"), D(".0065"), D(".02"), D(50)), Tier(D("1000000"), D(".02"), D(".05"), D(20)))
    algo = Coin(
        "ALGO",
        D("-8115.31"),
        D("8115.31"),
        D("8100"),
        D("0.1087"),
        D("0.1086"),
        ((D("Infinity"), D("0.95")),),
        algo_m,
        algo_p,
        D(5),
        D(5),
        D(".0008"),
    )
    wlfi = Coin(
        "WLFI",
        D("-165572.69"),
        D("165572.69"),
        D("151490"),
        D("0.00724"),
        D("0.00720"),
        ((D("Infinity"), D("0.95")),),
        wlfi_m,
        wlfi_p,
        D(3),
        D(5),
        D(".0008"),
    )
    strk = Coin(
        "STRK",
        ZERO,
        ZERO,
        ZERO,
        D("0.10"),
        D("0.10"),
        ((D("Infinity"), D("0.95")),),
        strk_m,
        strk_p,
        D(3),
        D(5),
        D(".0008"),
    )
    imr = algo.margins(algo.debt, algo.perp, algo.px, algo.mark)[1] + wlfi.margins(
        wlfi.debt, wlfi.perp, wlfi.px, wlfi.mark
    )[1]
    mmr = algo.margins(algo.debt, algo.perp, algo.px, algo.mark)[0] + wlfi.margins(
        wlfi.debt, wlfi.perp, wlfi.px, wlfi.mark
    )[0]
    eq = D("1001.59")
    return Frame(
        equity=eq,
        available=eq - imr,
        imr=imr,
        mmr=mmr,
        mm=eq / (mmr + D("2.23")),
        ts_ms=now_ms(),
        coins=(algo, wlfi, strk),
        borrow_cap=D("231"),
        book_cap=D("5000"),
        exchange_cap=D("136"),
        free_cash=D("3080"),
        minimum_usd=D("5"),
        market_max_loan_lever=D(10),
        borrow_surplus_usd=D("50000"),
        borrow_limit_source="account_margin",
        order_size_cap_usd=D("50000"),
    )


def test_live_1000u_snapshot_no_deadlock_and_advisor():
    f = _live_1000u_snapshot()
    p = RiskPolicy(
        normal=D("4"), post_open=D("3.4"), recovery=D("4"),
        concentration_pct=D("35"), reserve_pct=D("8"), max_imr_pct=D("92"),
        stress_hard_gate=True,
    )
    r = Evaluator(f, "STRK", ArbDirection.NEGATIVE, p).report(D("1000"), f.ts_ms)
    assert r["constraints"]["concentration"] > 0  # A smaller third coin improves diversification.
    assert len(r["capacity_breakdown"]) == 4
    assert r["constraints"]["exchange"] > 0
    assert D("80") <= r["capacity_breakdown"][1]["avail_raw_exchange_usdt"] <= D("95")
    assert r["max_open"] == ZERO
    assert r["constraints"]["available"] == r["constraints"]["IMR"] == r["constraints"]["stress"] == 0
    assert r["limit_origin"] == "internal" and r["primary_bottleneck"] == "stress"

    adv = analyze_capital_efficiency(
        f, p, target_symbol="STRK", target_direction=ArbDirection.NEGATIVE, planned_add_usdt=D("1000")
    )
    assert adv["valid"] and adv["read_only"] and not adv["auto_mutate_leverage"]
    assert any(a["symbol"] == "WLFI" and a["net_delta_usd"] < D("-90") for a in adv["unhedged_alerts"])
    wlfi_margin = next(l for l in adv["legs"] if l["symbol"] == "WLFI" and l["leg"] == "margin_debt")
    assert wlfi_margin["tier_index"] == 2
    assert wlfi_margin["recommended_leverage"] == D(9)
    assert wlfi_margin["tier_safe_max_leverage"] == D(9)
    assert adv["summary"]["releasable_imr_recommended_usd"] > D("500")

    plan_c = next(pl for pl in adv["plans"] if pl["plan_id"] == "balanced_recommended")
    plan_cur = next(pl for pl in adv["plans"] if pl["plan_id"] == "current")
    assert plan_c["static_mm"] == plan_cur["static_mm"]
    assert plan_c["stress_extreme_up_mm"] == plan_cur["stress_extreme_up_mm"]
    assert plan_c["released_imr_usd"] > D("500")
    assert plan_c["max_additional_usdt"] == ZERO  # Releasing IM cannot repair tail-stress MM.
    assert "模拟容量" in plan_c["notice"]


def test_extreme_up_blocks_oversized_tier2_smallcap():
    f = _live_1000u_snapshot()
    # Simulate Tier 2 ALT2 small-cap (3%->5% margin MMR, 2% perp MMR) with unlocked leverage
    alt_m = (Tier(D("11000"), D(".03"), D(".10"), D(10)), Tier(D("50000"), D(".05"), D(".12"), D(8)))
    alt_p = (Tier(D("50000"), D(".02"), D(".05"), D(10)),)
    alt = Coin(
        "ALT2",
        D("0"),
        D("0"),
        D("0"),
        D("0.10"),
        D("0.10"),
        ((D("Infinity"), D("0.95")),),
        alt_m,
        alt_p,
        D(10),
        D(8),
        D(".0008"),
    )
    f_unlocked = replace(
        f,
        available=D("566"),
        imr=D("435"),
        coins=(
            replace(f.coins[0], perp_lever=D(10), spot_lever=D(10)),
            replace(f.coins[1], perp_lever=D(10), spot_lever=D(8)),
            alt,
        ),
        borrow_cap=D("5000"),
        exchange_cap=D("5000"),
    )
    p = RiskPolicy(
        single_coin_equity_mult=D("2.0"),
        single_coin_mm_budget_pct=D("80"),
        stress_hard_gate=True,
    )
    limits = Evaluator(f_unlocked, "ALT2", ArbDirection.NEGATIVE, p).limits()
    # At +1500 U ALT2 crosses Tier 2 (7% MMR) and breaches the stress floor when stress_hard_gate=True
    assert limits["stress"] < D("1500")


def test_borrow_limit_source_attribution_and_classifier():
    assert (
        classify_borrow_limit_source(
            max_loan_usdt=D("231"),
            available_margin_usd=D("46.2"),
            spot_leverage=D("5"),
            surplus_limit_usdt=D("50000"),
        )
        == "account_margin"
    )
    assert (
        classify_borrow_limit_source(
            max_loan_usdt=D("120"),
            available_margin_usd=D("500"),
            spot_leverage=D("5"),
            surplus_limit_usdt=D("50000"),
        )
        == "pool_liquidity"
    )
    detail = classify_borrow_eligibility(
        ccy="STRK",
        spot_symbol="STRK-USDT",
        perp_symbol="STRK-USDT-SWAP",
        ref_price=D("1"),
        has_spot_market=True,
        has_margin_market=True,
        has_perp_market=True,
        interest_limit_record={
            "rate_confirmed": True,
            "hourly_rate": D("0.00001"),
            "surplus_limit": D("50000"),
        },
        max_loan_base=D("231"),
        available_margin_usd=D("46.2"),
        spot_leverage=D("5"),
        target_notional_usdt=D("1000"),
    )
    assert detail.quota_source == "account_margin_capped"
    assert "受本账户可用保证金/杠杆约束" in detail.reason


def test_partial_quota_admission_and_portfolio_simulation(monkeypatch, tmp_path):
    async def run():
        f = replace(frame(), borrow_cap=D("180"), available=D("700"), imr=D("300"))
        f = replace(f, coins=(*f.coins, coin("SOL", "0")))

        class Gateway:
            async def list_usdt_margin_markets(self):
                return {"SOL-USDT", "BTC-USDT"}

        async def read(*args):
            return f, D(1)

        monkeypatch.setattr("funding_arb.risk.admission.read_frame", read)
        ledger = RiskLedger(tmp_path / "partial.sqlite3")
        req = Simulation(symbol="SOL", direction="negative", amount_usdt=D("1000"))

        # Low momentary borrow_cap=180 bounds immediate_batch_cap_usd without truncating total max_open.
        r = await assess(Gateway(), ledger, req, D(20), owner="partial-task", slice_base=D("10"), allow_partial=True)
        assert r["immediate_batch_cap_usd"] == D("180")
        assert r["admitted_open_usdt"] == D("180.00")
        assert D(ledger.snapshot()["reservations"][0]["reserved_usd"]) == D("180")

        ledger.release("partial-task", now_ms())
        # A short-lived pocket of liquidity only funds a common-step slice.
        f = replace(f, ts_ms=now_ms()+1, borrow_cap=D("8.75"), step_usd=D("1"), minimum_usd=D("5"))
        await asyncio.sleep(.003)
        small = await assess(Gateway(), ledger, req, D(20), owner="small", remaining_base=D(10),
                             slice_base=D(1), allow_partial=True)
        assert small["approved_base"] == D(".08") and small["reserved_usdt"] == D(8)
        assert ledger.other_reserved_usd(owner="another") == D(8)
        with pytest.raises(AdmissionDenied, match="预占已变化"):
            ledger.claim("another", D(8), small["revision"], f.ts_ms, now_ms(),
                         symbol="ETH", expected_other_reserved=D(0))

        # Portfolio simulation unlocks leverage across existing coins
        sim_row = scenario(
            f,
            f.coins[2],
            ArbDirection.NEGATIVE,
            ledger.snapshot()["policy"],
            req,
            D(1),
            (D(10), D(10)),
            portfolio_leverages={"BTC": (D(10), D(10)), "ETH": (D(10), D(10))},
        )
        assert sim_row["supported"] and sim_row["is_simulated"] and sim_row["portfolio_applied"]
        assert "模拟容量" in sim_row["notice"]
        assert sim_row["extreme_stress_mm"] is not None

    asyncio.run(run())


def test_multi_coin_concurrent_ledger_reservations_and_parent_snipe(tmp_path):
    ledger = RiskLedger(tmp_path / "multi.sqlite3")
    ts = now_ms()
    rev = ledger.snapshot()["revision"]
    ledger.claim("snipe-btc", D("300"), rev, ts, ts, symbol="BTC")
    # Different coin succeeds concurrently
    ledger.claim("exec-eth", D("200"), rev, ts, ts, symbol="ETH")
    # Child of snipe-btc inherits parent budget without conflict & without double-counting
    ledger.claim(
        "exec-btc-1", D("250"), rev, ts, ts, symbol="BTC", parent_snipe_task_id="snipe-btc"
    )
    assert ledger.other_reserved_usd(owner="exec-eth") == D("300")
    assert ledger.other_reserved_usd(owner="exec-btc-1", parent_snipe_task_id="snipe-btc") == D("200")
    # Unrelated task on BTC is blocked
    with pytest.raises(AdmissionDenied):
        ledger.claim("other-btc", D("100"), rev, ts, ts, symbol="BTC")
    ledger.release("exec-btc-1", ts + 1)
    ledger.release("snipe-btc", ts + 2)
    ledger.release("exec-eth", ts + 3)
    assert ledger.snapshot()["owner"] is None


def test_pre_trade_checker_allow_partial_borrow():
    from funding_arb.config.schema import AppConfig
    from funding_arb.core.exceptions import PreTradeCheckError

    async def run():
        cfg = AppConfig.model_validate(
            {
                "system": {"env": "live"},
                "task": {
                    "task_id": "partial-pretrade",
                    "symbol_base": "STRK",
                    "spot_symbol": "STRK-USDT",
                    "perp_symbol": "STRK-USDT-SWAP",
                    "direction": "negative",
                    "action": "open",
                    "target_notional_usdt": "1000",
                },
                "quoting": {"single_slice_usdt": "200"},
            }
        )
        gw = SimpleNamespace(
            get_account_health=AsyncMock_health(),
            get_borrow_rate=AsyncMock_borrow(max_borrowable=D("50")),  # 50 * 1 = 50U (>= 25U, < 1000U)
        )
        checker = PreTradeChecker(cfg, gw)
        with pytest.raises(PreTradeCheckError, match="Insufficient borrow quota"):
            await checker.verify_all(D("1"), queue_quota=False, allow_partial_borrow=False)
        await checker.verify_all(D("1"), queue_quota=False, allow_partial_borrow=True)

    asyncio.run(run())


def AsyncMock_health():
    async def _fn():
        return SimpleNamespace(margin_ratio=D("5"))

    return _fn


def AsyncMock_borrow(max_borrowable):
    async def _fn(ccy):
        return SimpleNamespace(annualized_apr_pct=D("5"), max_borrowable=max_borrowable)

    return _fn
