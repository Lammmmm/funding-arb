import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from funding_arb.core.enums import ArbDirection
from funding_arb.core.types import now_ms
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.okx_v2 import ladder
from funding_arb.risk.v2 import (
    PRESETS,
    SCENARIOS,
    Coin,
    Evaluator,
    Frame,
    RiskPolicy,
    Tier,
    static_reference,
)
from funding_arb.server.risk_monitor import plan_batch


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


def evaluate(f=None, p=None):
    return Evaluator(
        f or frame(), "BTC", ArbDirection.NEGATIVE, p or RiskPolicy(concentration_pct=100)
    )


def test_screenshot_static_reference_and_official_mm():
    r = static_reference(
        D("1001.26"), D("789.40"), D("211.86"), D("11.3771"), D("3947.03"), D(3), D(3), RiskPolicy()
    )
    assert abs(r["reduction_floor"] - 5511) < 1 and int(r["reduction_floor"] / 1000) == 5
    assert abs(r["opening_floor"] - 3641) < 2
    assert r["available"].quantize(D(".01")) == D("242.70")
    assert r["initial"].quantize(D(".01")) == D("92.51")
    assert int(r["initial"] / 1000) == 0
    assert abs(evaluate().project(D(0)).mm - frame().mm) < D("1e-23")


@pytest.mark.parametrize(
    ("mm", "level"),
    [("5", "normal"), ("4", "cautious"), ("3", "warning"), ("2", "reduce"), ("1.99", "emergency")],
)
def test_levels(mm, level):
    assert RiskPolicy().level(D(mm)) == level


@pytest.mark.parametrize(
    "params",
    [
        {"reduce": "2.99"},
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


def test_concentration_no_bootstrap_or_dilution_bypass():
    f = frame()
    assert evaluate(f, RiskPolicy()).report(D(0), f.ts_ms)["max_open"] == 0
    f = replace(f, coins=(*f.coins, coin("SOL", "0")), borrow_cap=D(100))
    r = Evaluator(f, "SOL", ArbDirection.NEGATIVE, RiskPolicy()).report(D(80), f.ts_ms)
    assert r["max_open"] == 0 and r["minimum_open"] > 100
    f = replace(f, coins=(coin("BTC", "0"),))
    assert evaluate(f, RiskPolicy()).report(D(1), f.ts_ms)["constraints"]["concentration"] == 0


def test_independent_limits_and_reasons():
    f = frame()
    for changed in (
        replace(f, borrow_cap=D(0)),
        replace(f, book_cap=D(0)),
        replace(f, imr=f.equity * D(".85")),
        replace(f, mm=D("3.99")),
        replace(f, issues=("unconfirmed order",)),
    ):
        r = evaluate(changed).report(D(1), f.ts_ms)
        assert r["max_open"] == 0 and r["reasons"]
    assert evaluate(f).report(D(1), f.ts_ms + 20001)["max_open"] == 0
    cautious = replace(f, mm=D("4.9"))
    r = evaluate(cautious).report(D(0), cautious.ts_ms)
    assert r["max_open"] <= min(v for v in r["constraints"].values() if v is not None) / 2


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
    assert RiskLedger(db).observe(D("4.99"), ts + 1, ts + 1)
    rev = ledger.snapshot()["revision"]
    with pytest.raises(AdmissionDenied):
        ledger.claim("new", D(5), rev, ts + 1, ts + 1)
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
