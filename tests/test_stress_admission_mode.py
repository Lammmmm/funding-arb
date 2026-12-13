"""Portfolio stress can be advisory without disabling ordinary execution safeguards."""
import asyncio
from dataclasses import replace
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import ArbDirection, Environment, VenueId
from funding_arb.core.types import now_ms
from funding_arb.risk.admission import Simulation, assess
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.v2 import PRESETS, Coin, Evaluator, Frame, RiskPolicy, Tier
from funding_arb.server.app import create_app


def high_mm_frame():
    tiers = (Tier(D("100000"), D(".01"), D(".1"), D(10)),)
    target = Coin(
        "VVV", D(5), D(0), D(-5), D(100), D(100), ((D("Infinity"), D(0)),),
        tiers, tiers, D(10), D(10), D(".001"),
    )
    return Frame(
        equity=D(1000), available=D(900), imr=D(100), mmr=D(5), mm=D(100), ts_ms=now_ms(),
        coins=(target,), borrow_cap=D(0), book_cap=D(5000), exchange_cap=D(5000),
        free_cash=D(1000), step_usd=D(1), minimum_usd=D(5),
    )


def report(frame, hard_gate, amount=D(100), **kwargs):
    policy = RiskPolicy(concentration_pct=D(100), stress_hard_gate=hard_gate)
    return Evaluator(frame, "VVV", ArbDirection.POSITIVE, policy).report(amount, now_ms(), **kwargs)


def test_existing_policy_keeps_hard_stress_limits_by_default():
    default_policy = RiskPolicy()
    assert default_policy.stress_hard_gate is False
    assert all(not p.stress_hard_gate for p in PRESETS.values())
    explicit = RiskPolicy(stress_hard_gate=True).model_dump(mode="json")
    assert RiskPolicy.model_validate(explicit).stress_hard_gate is True


def test_high_current_mm_does_not_hide_advisory_stress_losses():
    f = high_mm_frame()
    strict, advisory = report(f, True), report(f, False)
    assert strict["current_mm"] == D(100)  # Official 10000% current MM.
    assert strict["max_open"] == 0 and strict["constraints"]["stress"] == 0
    assert advisory["max_open"] >= D(100) and advisory["projected_mm"] > D("3.4")
    assert advisory["constraints"]["stress"] is None and not advisory["reasons"]
    assert advisory["stress_reference_capacity_usd"] == 0
    assert advisory["stress"] == strict["stress"]
    assert advisory["stress_alerts"] and any(a["equity"] <= 0 for a in advisory["stress_alerts"])
    for key in strict["constraints"]:
        if key != "stress":
            assert advisory["constraints"][key] == strict["constraints"][key]


@pytest.mark.parametrize("change", [
    {"mm": D("4.9")}, {"available": D(0)},
    {"exchange_cap": D(0)}, {"free_cash": D(0)},
])
def test_ordinary_safeguards_still_block_advisory_mode(change):
    r = report(replace(high_mm_frame(), **change), False)
    assert r["max_open"] == 0


def test_zero_book_cap_bounds_immediate_batch_not_total_capacity():
    r = report(replace(high_mm_frame(), book_cap=D(0)), False)
    assert r["max_open"] > 0
    assert r["immediate_batch_cap_usd"] == 0


def test_advisory_mode_keeps_concurrent_reservations_and_disables_single_leg_total_cap():
    f = high_mm_frame()
    r = report(f, False, other_reserved_usd=D(5000))
    assert r["max_open"] == 0 and r["bottleneck"] == "reserved"
    assert r["constraints"]["single_leg"] is None


def test_live_admission_uses_saved_mode_and_retains_snapshot_lock(monkeypatch, tmp_path):
    async def run():
        f = high_mm_frame()
        monkeypatch.setattr("funding_arb.risk.admission.read_frame", AsyncMock(return_value=(f, D(1))))
        ledger = RiskLedger(tmp_path / "risk.sqlite3")
        ledger.save(RiskPolicy(concentration_pct=D(100), stress_hard_gate=True))
        request = Simulation(symbol="VVV", direction="positive", amount_usdt=D(100))
        with pytest.raises(AdmissionDenied):
            await assess(object(), ledger, request, D(20), owner="live-vvv", slice_base=D(1))
        ledger.save(RiskPolicy(concentration_pct=D(100), stress_hard_gate=False))
        try:
            result = await assess(SimpleNamespace(), ledger, request, D(20), owner="live-vvv",
                                  slice_base=D(1), remaining_base=D(1), allow_partial=True)
            assert result["admitted_open_usdt"] == D(100)
            assert result["approved_base"] == D(1)
            assert ledger.has_owner("live-vvv")
            assert result["stress_alerts"]
        finally:
            ledger.unlock_executor()
    asyncio.run(run())


def test_policy_api_round_trips_explicit_boolean_mode(tmp_path):
    app = create_app(
        venues=[VenueId.OKX], server_envs={VenueId.OKX: Environment.LIVE},
        db_path=tmp_path / "state.sqlite3", dashboard_token="test",
        credentials_provider=lambda: ExchangeCredentials("", "", simulated=False),
    )
    client = TestClient(app)
    client.headers["X-Dashboard-Token"] = "test"
    path = "/api/risk/v2/policy?venue=okx"
    original = client.get(path).json()["policy"]
    assert original["stress_hard_gate"] is False
    proposed = {**original, "stress_hard_gate": True}
    assert client.put(path, json=proposed).status_code == 200
    saved = client.get(path).json()["policy"]
    assert saved == proposed
