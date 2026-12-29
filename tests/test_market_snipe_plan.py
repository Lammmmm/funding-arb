"""Market-snipe plans are public-data-only estimates, never execution permissions."""

from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient
from test_market_snipe import finish_task
from test_market_snipe_latency import real_pipeline

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, OrderSide, VenueId
from funding_arb.core.snipe_batches import BatchLimits
from funding_arb.server.app import create_app


def expand(plan):
    return [D(item["amount_usdt"]) for item in plan["segments"] for _ in range(item["count"])]


@pytest.mark.parametrize(
    "target,cap,expected,balanced",
    [
        ("4000", "1200", [500, 1000, 1200, 650, 650], True),
        ("5000", "1200", [500, 1000, 1200, 1200, 1100], False),
        ("1800", "1200", [500, 1000, 300], False),
        ("1600", "1200", [500, 550, 550], True),
        ("550", "1200", [500, 50], False),
        ("250", "1200", [250], False),
        ("910", "300", [300, 300, 155, 155], True),
        ("7500", "9000", [500, 1000, 2000, 4000], False),
        ("8000", "9000", [500, 1000, 2000, 4000, 500], False),
    ],
)
def test_growth_and_tail(target, cap, expected, balanced):
    plan = BatchLimits(D(cap)).plan(D(target))
    assert expand(plan) == expected
    assert plan["batch_count"] == len(expected)
    assert plan["tail_balanced"] is balanced
    assert not plan["residual_usdt"]


def test_plan_preserves_step_and_exact_total_without_enumerating_orders():
    limits = BatchLimits(D("1199.8350"), D("0.2637"), D("0.2637"))
    plan = limits.plan(D("4000"))
    assert expand(plan)[-2:] == [D("650.0205"), D("650.1445")]
    assert sum(expand(plan)) == 4000
    dust = limits.plan(D("500.01"))
    assert expand(dust) == [500] and dust["residual_usdt"] == D(".01")
    huge = BatchLimits(D(".1")).plan(D("100000000"))
    assert huge["batch_count"] == 1000000000 and len(huge["segments"]) == 1


def test_compressed_plan_matches_repeated_execution_sizing():
    for cap in map(D, ["199", "250", "500", "700", "1200", "7999.99"]):
        limits = BatchLimits(cap)
        for total in range(1, 12000, 43):
            remaining = D(total)
            desired = D("500")
            actual = []
            while remaining > 0:
                budget = limits.next_budget(remaining, desired)
                assert 0 < budget <= min(cap, remaining, desired)
                remaining -= budget
                desired = budget * 2
                actual.append(budget)
            assert expand(limits.plan(D(total))) == actual


@pytest.mark.asyncio
async def test_balanced_burst_uses_same_plan_without_extra_reads(tmp_path, monkeypatch):
    engine, gw, t, calls = await real_pipeline(tmp_path, monkeypatch, "4000")
    get, send = gw.http.get, gw.place_order
    reads = []

    async def limited(path, params=None, auth=False):
        rows = await get(path, params, auth)
        if path.endswith("public/instruments") and params.get("instType") == "SPOT":
            rows[0]["maxMktAmt"] = "1200"
        return rows

    async def observed(req, **kwargs):
        if req.side == OrderSide.SELL:
            reads.append(len(calls))
        return await send(req, **kwargs)

    gw.http.get, gw.place_order = limited, observed
    try:
        preview = await engine.risk.preview(t, gw)
        assert expand(preview["batch_plan"]) == [500, 1000, 1200, 650, 650]
        assert not gw.requests and engine.risk.order_size_cap_usdt(t) is None
        calls.clear()
        await engine.control(t.task_id, "start")
        snap = await finish_task(engine, t)
        assert snap["status"] == "completed", snap["failure_reason"]
        actual = [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL]
        assert actual == expand(BatchLimits(D(1200)).plan(D(4000)))
        assert len(set(reads)) == 1 and reads[0] > 0
        assert gw.spot + gw.perp == 0 and not t.pending
    finally:
        await engine.shutdown()


def test_authenticated_public_plan_has_no_account_or_task_side_effects(tmp_path):
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.LIVE},
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        db_path=tmp_path / "state.sqlite3",
        dashboard_token="test-token",
    )
    calls = []
    swap_cap = "500"
    state = "live"

    async def get(path, params, auth):
        assert auth is False
        calls.append(path)
        symbol = params["instId"]
        if path == "/api/v5/market/index-tickers":
            return [dict(instId=symbol, idxPx="1" if symbol == "USDT-USD" else "100")]
        assert path == "/api/v5/public/instruments"
        row = dict(instId=symbol, tickSz=".01", lotSz="1", minSz="1", state=state,
                   maxLmtSz="10000", maxMktSz="1000000")
        if params["instType"] == "SWAP":
            row.update(ctType="linear", ctValCcy="SOL", ctVal=".1", maxMktSz=swap_cap)
        else:
            row.update(maxMktAmt="1200", lotSz=".01", minSz=".01")
        return [row]

    with TestClient(app) as client:
        rt = app.state.runtimes[VenueId.OKX]
        rt.portfolio._get_market_gateway = AsyncMock(return_value=SimpleNamespace(http=SimpleNamespace(get=get)))
        rt.portfolio._get_gateway = AsyncMock(side_effect=AssertionError("private gateway"))
        ledger = rt.risk_gate.v2_risk_ledger
        before = ledger.snapshot()
        url = "/api/v2/market-snipe/plan"
        params = dict(ccy="SOL", target_notional_usdt="4000")
        assert client.get(url, params=params).status_code == 401
        client.headers.update({"X-Dashboard-Token": "test-token"})
        for invalid in ("0", "-1", "NaN", "Infinity", "100000001"):
            assert client.get(url, params=dict(params, target_notional_usdt=invalid)).status_code == 422
        assert not calls
        plan = client.get(url, params=params).json()
        assert expand(plan) == [500] * 7 + [250, 125, 62, 63]
        assert D(plan["order_cap_usdt"]) == 1200 and plan["batch_count"] == 11
        assert D(plan["residual_usdt"]) == 0 and plan["next_batch_usdt"] == "500"
        assert len(calls) == 4
        swap_cap = "88"
        refreshed = client.get(url, params=dict(params, refresh="true")).json()
        assert D(refreshed["order_cap_usdt"]) == 880
        state = "suspend"
        assert client.get(url, params=dict(params, refresh="true")).status_code == 422
        assert client.get(url, params=params).status_code == 422
        assert ledger.snapshot() == before and not rt.market_snipe.tasks
        rt.portfolio._get_gateway.assert_not_called()


@pytest.mark.parametrize("cap, minimum, target", [
    (None, 0, 5000), (1200, 10, 20000), (88, 10, 5000), (300, 10, 100000000), (500, 10, 520),
    (500, 10, 505), (500, 10, 7), (30, 10, 200),
])
def test_limit_plan_is_one_market_order_and_then_everything_else(cap, minimum, target):
    limits = BatchLimits(D(cap) if cap else None, D(1), D(minimum))
    plan = limits.plan_limits(D(target))
    sizes = [(s["amount_usdt"], s["count"]) for s in plan["segments"]]
    assert sum((a * n for a, n in sizes), D(0)) + plan["residual_usdt"] == target
    assert 0 <= plan["residual_usdt"] < minimum or not minimum and not plan["residual_usdt"]
    assert plan["batch_count"] == sum(n for _, n in sizes) and len(sizes) < 60
    assert all(0 < a <= (cap or target) for a, _ in sizes)
    assert not sizes or sizes[0][0] == min(500, cap or 500, target) == plan["next_batch_usdt"]
    with pytest.raises(ValueError):
        BatchLimits(D(0)).plan_limits(D(500))
