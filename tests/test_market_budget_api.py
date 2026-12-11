"""Execution previews never create claims or orders; unsafe owners stay reserved."""

from decimal import Decimal
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, VenueId
from funding_arb.core.types import now_ms
from funding_arb.server.app import create_app


def test_task_risk_preview_and_reservation_reconcile_api(tmp_path):
    app = create_app(
        venues=[VenueId.OKX],
        server_envs={VenueId.OKX: Environment.LIVE},
        credentials_provider=lambda: ExchangeCredentials("", "", "", simulated=False),
        db_path=tmp_path / "state.sqlite3",
        dashboard_token="test-token",
    )
    auth = {"X-Dashboard-Token": "test-token"}
    with TestClient(app) as client:
        assert client.get("/api/v2/market-snipe/tasks/mstestape/risk").status_code == 401
        assert client.post("/api/risk/v2/reconcile-reservations").status_code == 401
        assert (
            client.get("/api/v2/market-snipe/tasks/missing/risk", headers=auth).status_code == 404
        )
        assert (
            client.post(
                "/api/v2/market-snipe/tasks",
                headers=auth,
                json=dict(
                    task_id="mstestape",
                    ccy="APE",
                    target_notional_usdt="5000",
                    max_slippage_bps="100",
                ),
            ).status_code
            == 201
        )
        rt = app.state.runtimes[VenueId.OKX]
        gateway = object()
        rt.portfolio._get_gateway = AsyncMock(return_value=gateway)
        result = dict(valid=True, allowed=True, task_id="mstestape", requested_usdt=Decimal("5000"))
        rt.market_snipe.risk.preview = AsyncMock(return_value=result)
        ledger = rt.risk_gate.v2_risk_ledger
        stamp = now_ms()
        ledger.claim(
            "unresolved-owner",
            Decimal("200"),
            ledger.snapshot()["revision"],
            stamp,
            stamp,
            symbol="UMA",
        )
        before = ledger.snapshot()
        response = client.get("/api/v2/market-snipe/tasks/mstestape/risk", headers=auth)
        assert response.json()["requested_usdt"] == "5000"
        assert ledger.snapshot() == before
        assert rt.market_snipe.risk.preview.call_args.args == (
            rt.market_snipe.tasks["mstestape"],
            gateway,
        )
        task = client.get("/api/v2/market-snipe/tasks", headers=auth).json()[0]
        assert task["control"] == "pause" and task["attempts"] == 0
        # Missing ownership evidence is never an excuse to erase a reservation.
        reconciled = client.post("/api/risk/v2/reconcile-reservations", headers=auth).json()
        assert not reconciled["released"]
        assert reconciled["retained"][0]["owner"] == "unresolved-owner"
