"""Two-stage preset premium close: Stage-1 REST watch -> Stage-2 close task."""

from decimal import Decimal as D
import sqlite3
import time

import pytest
from fastapi.testclient import TestClient
from test_one_click_close import _FakeCloseTestGateway

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegType,
    TaskState,
    VenueId,
)
from funding_arb.core.types import OrderBookSnapshot, PriceLevel, now_ms
from funding_arb.server.app import create_app

WATCH_URL = "/api/portfolio/premium-watches?venue=okx&auto_cleanup=true"
CLOSE_URL = "/api/portfolio/close-now?venue=okx&auto_cleanup=true"
PAIR = dict(
    spot_symbol="STRK-USDT",
    perp_symbol="STRK-USDT-SWAP",
    direction="negative",
    notional_usdt="280",
)
CLOSE_PAIR = dict(PAIR, target_base_qty="5000")


def _build_app(db_path, gateway_cls=_FakeCloseTestGateway):
    app = create_app(
        venue=VenueId.OKX,
        db_path=db_path,
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=gateway_cls,
        portfolio_gateway_factory=gateway_cls,
        dashboard_token="",
    )
    return app


def _until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    pytest.fail("expected watch/task transition did not occur")


@pytest.fixture
def dashboard(tmp_path):
    db = tmp_path / "watch.sqlite"
    app = _build_app(db)
    with TestClient(app) as client:
        app.state.premium_watcher.poll_interval_sec = 0.05
        yield client, app.state.supervisor, app.state.premium_watcher, db


def test_stage1_watch_waits_without_creating_task_or_audit(dashboard):
    client, sup, watcher, db = dashboard
    for invalid in ("", "-100", "NaN", "1e-9", False):
        assert client.post(WATCH_URL, json=dict(PAIR, close_premium_pct=invalid)).status_code == 422

    # _FakeCloseTestGateway default spot bid=0.0558 (maker BUY), perp bid=0.0557 => ~ -0.179211%
    res = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.2"))
    assert res.status_code == 200, res.text
    w = res.json()
    assert w["status"] == "watching"
    assert w["auto_cleanup"] is True
    assert w["triggered_task_id"] is None
    assert w["current_premium_pct"] is not None
    assert D(w["current_premium_pct"]) < D("0.2")
    assert "可执行溢价" in w["reason"]

    # Stage 1 creates NO execution tasks and NO close_audits rows.
    assert client.get("/api/tasks").json() == []
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0
        assert conn.execute("SELECT COUNT(*) FROM close_audits").fetchone()[0] == 0

    # Duplicate watch is rejected.
    dup = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.3"))
    assert dup.status_code == 409

    # Edit while still unmet persists in SQLite and stays watching.
    edit = client.patch(
        f"/api/portfolio/premium-watches/{w['watch_id']}?venue=okx",
        json={"close_premium_pct": "0.1"},
    )
    assert edit.status_code == 200, edit.text
    assert edit.json()["status"] == "watching"
    assert edit.json()["close_premium_pct"] == "0.1"
    with sqlite3.connect(db) as conn:
        saved = conn.execute(
            "SELECT close_premium_pct, status FROM premium_close_watches WHERE watch_id=?",
            (w["watch_id"],),
        ).fetchone()
    assert saved == ("0.1", "watching")
    assert client.get("/api/tasks").json() == []

    # Cancel watch cleanly.
    cancelled = client.delete(f"/api/portfolio/premium-watches/{w['watch_id']}?venue=okx")
    assert cancelled.status_code == 200, cancelled.text
    assert cancelled.json()["status"] == "cancelled"
    assert client.get("/api/portfolio/premium-watches?venue=okx").json() == []
    assert watcher.find_active_watch("STRK-USDT", "STRK-USDT-SWAP", ArbDirection.NEGATIVE) is None


def test_stage1_triggers_stage2_automatically_on_edit_and_never_double_triggers(dashboard):
    client, sup, watcher, db = dashboard
    res = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.2"))
    assert res.status_code == 200, res.text
    wid = res.json()["watch_id"]
    assert client.get("/api/tasks").json() == []

    # Lowering target to -0.6% satisfies executable premium (~ -0.179%) immediately.
    edit = client.patch(
        f"/api/portfolio/premium-watches/{wid}?venue=okx",
        json={"close_premium_pct": "-0.6"},
    )
    assert edit.status_code == 200, edit.text
    body = edit.json()
    assert body["status"] == "triggered"
    tid = body["triggered_task_id"]
    assert tid is not None

    tasks = client.get("/api/tasks").json()
    assert len(tasks) == 1
    assert tasks[0]["task_id"] == tid
    assert tasks[0]["close_premium_pct"] == "-0.6"
    assert tasks[0]["close_verification"]["auto_cleanup"] is True

    # Cannot cancel or edit an already-triggered watch.
    assert client.delete(f"/api/portfolio/premium-watches/{wid}?venue=okx").status_code == 409
    assert (
        client.patch(
            f"/api/portfolio/premium-watches/{wid}?venue=okx",
            json={"close_premium_pct": "-1"},
        ).status_code
        == 409
    )
    # One-click takeover using a triggered watch_id is rejected.
    assert (
        client.post(CLOSE_URL, json=dict(CLOSE_PAIR, replace_premium_watch_id=wid)).status_code == 409
    )
    assert client.post(f"/api/tasks/{tid}/stop").status_code == 200


def test_stage1_triggers_on_book_improvement_and_positive_direction(tmp_path):
    state = {"perp_ask": D("0.0563"), "perp_bid": D("0.0557")}

    class _DynamicBookGateway(_FakeCloseTestGateway):
        async def get_net_position_base(self, symbol, inst_type):
            return D("-5000") if inst_type == InstrumentType.PERP else D("5000")

        async def get_orderbook(self, symbol, inst_type, depth=5):
            if inst_type == InstrumentType.PERP:
                return OrderBookSnapshot(
                    venue=VenueId.OKX,
                    symbol=symbol,
                    bids=(PriceLevel(state["perp_bid"], D("50000")),),
                    asks=(PriceLevel(state["perp_ask"], D("50000")),),
                    ts_ms=now_ms(),
                )
            return await super().get_orderbook(symbol, inst_type, depth=depth)

    db = tmp_path / "pos_watch.sqlite"
    with TestClient(_build_app(db, _DynamicBookGateway)) as client:
        client.app.state.premium_watcher.poll_interval_sec = 0.05
        # Positive close: spot maker SELL at 0.0560, perp ask 0.0563 => premium ~ +0.5357% > 0.1%
        res = client.post(
            WATCH_URL,
            json=dict(
                spot_symbol="STRK-USDT",
                perp_symbol="STRK-USDT-SWAP",
                direction="positive",
                notional_usdt="280",
                close_premium_pct="0.1",
            ),
        )
        assert res.status_code == 200, res.text
        wid = res.json()["watch_id"]
        assert res.json()["status"] == "watching"
        assert client.get("/api/tasks").json() == []

        # Perp ask drops to 0.0559 (matching inside-spread maker SELL 0.0559) => premium = 0% <= 0.1%
        state["perp_ask"] = D("0.0559")
        _until(lambda: len(client.get("/api/tasks").json()) == 1)
        inactive = client.get("/api/portfolio/premium-watches?venue=okx&include_inactive=true").json()
        assert inactive[0]["watch_id"] == wid
        assert inactive[0]["status"] == "triggered"
        tid = inactive[0]["triggered_task_id"]
        assert client.post(f"/api/tasks/{tid}/stop").status_code == 200


def test_one_click_takeover_and_no_position_rejection(dashboard, monkeypatch):
    client, sup, watcher, _ = dashboard
    res = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.2"))
    assert res.status_code == 200, res.text
    wid = res.json()["watch_id"]

    # Plain one-click close without replace_premium_watch_id is rejected while watching.
    assert client.post(CLOSE_URL, json=CLOSE_PAIR).status_code == 409
    # Explicit takeover cancels watch atomically and starts Stage-2 one-click close.
    takeover = client.post(CLOSE_URL, json=dict(CLOSE_PAIR, replace_premium_watch_id=wid))
    assert takeover.status_code == 200, takeover.text
    tid = takeover.json()["task_id"]
    assert takeover.json()["close_premium_pct"] is None
    assert client.get("/api/portfolio/premium-watches?venue=okx").json() == []
    inactive = client.get("/api/portfolio/premium-watches?venue=okx&include_inactive=true").json()
    assert inactive[0]["status"] == "cancelled"
    assert inactive[0]["stop_reason"] == "replaced_by_one_click_close"
    assert client.post(f"/api/tasks/{tid}/stop").status_code == 200

    # Zero paired capacity rejects watch creation with 400.
    async def flat(self, symbol, inst_type):
        return D("0")

    monkeypatch.setattr(_FakeCloseTestGateway, "get_net_position_base", flat)
    empty = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.2"))
    assert empty.status_code == 400


def test_watch_auto_cancels_if_capacity_drops_to_zero_before_trigger(tmp_path):
    pos = {"qty": D("5000")}
    perp = {"bid": D("0.0557")}

    class _VanishGateway(_FakeCloseTestGateway):
        async def get_net_position_base(self, symbol, inst_type):
            return pos["qty"] if inst_type == InstrumentType.PERP else -pos["qty"]

        async def get_orderbook(self, symbol, inst_type, depth=5):
            if inst_type == InstrumentType.PERP:
                return OrderBookSnapshot(
                    venue=VenueId.OKX,
                    symbol=symbol,
                    bids=(PriceLevel(perp["bid"], D("50000")),),
                    asks=(PriceLevel(perp["bid"] + D("0.0002"), D("50000")),),
                    ts_ms=now_ms(),
                )
            return await super().get_orderbook(symbol, inst_type, depth=depth)

    with TestClient(_build_app(tmp_path / "vanish.sqlite", _VanishGateway)) as client:
        client.app.state.premium_watcher.poll_interval_sec = 0.05
        res = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.2"))
        wid = res.json()["watch_id"]
        assert res.json()["status"] == "watching"

        pos["qty"] = D("0")
        perp["bid"] = D("0.0562")
        client.app.state.premium_watcher._wake_event.set()
        _until(lambda: client.get("/api/portfolio/premium-watches?venue=okx").json() == [])
        inactive = client.get("/api/portfolio/premium-watches?venue=okx&include_inactive=true").json()
        assert inactive[0]["watch_id"] == wid
        assert inactive[0]["status"] == "cancelled"
        assert "无对应可配对仓位" in inactive[0]["stop_reason"]
        assert client.get("/api/tasks").json() == []


def test_watch_survives_restart_without_false_close_audit(tmp_path):
    db = tmp_path / "restart.sqlite"
    perp = {"bid": D("0.0557")}

    class _RestartGateway(_FakeCloseTestGateway):
        async def get_orderbook(self, symbol, inst_type, depth=5):
            if inst_type == InstrumentType.PERP:
                return OrderBookSnapshot(
                    venue=VenueId.OKX,
                    symbol=symbol,
                    bids=(PriceLevel(perp["bid"], D("50000")),),
                    asks=(PriceLevel(perp["bid"] + D("0.0002"), D("50000")),),
                    ts_ms=now_ms(),
                )
            return await super().get_orderbook(symbol, inst_type, depth=depth)

    with TestClient(_build_app(db, _RestartGateway)) as client:
        res = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.2"))
        wid = res.json()["watch_id"]
        assert res.json()["status"] == "watching"

    with TestClient(_build_app(db, _RestartGateway)) as client:
        client.app.state.premium_watcher.poll_interval_sec = 0.05
        watches = client.get("/api/portfolio/premium-watches?venue=okx").json()
        assert len(watches) == 1 and watches[0]["watch_id"] == wid
        assert client.get("/api/tasks").json() == []
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT COUNT(*) FROM close_audits").fetchone()[0] == 0

        perp["bid"] = D("0.0562")
        client.app.state.premium_watcher._wake_event.set()
        _until(lambda: len(client.get("/api/tasks").json()) == 1)
        tid = client.get("/api/tasks").json()[0]["task_id"]
        assert client.post(f"/api/tasks/{tid}/stop").status_code == 200


def test_dashboard_ws_includes_premium_watches(dashboard):
    client, _, _, _ = dashboard
    res = client.post(WATCH_URL, json=dict(PAIR, close_premium_pct="0.2"))
    assert res.status_code == 200
    wid = res.json()["watch_id"]
    with client.websocket_connect("/ws/dashboard?venue=okx") as ws:
        frame = ws.receive_json()
        assert frame["type"] == "dashboard_snapshot"
        assert "premium_watches" in frame
        assert [w["watch_id"] for w in frame["premium_watches"]] == [wid]


def test_resume_close_task_resets_stale_interrupted_close_audit(dashboard):
    client, sup, _, _ = dashboard
    from funding_arb.config.schema import AppConfig, QuotingConfig, SystemConfig, TaskTargetConfig

    async def seed():
        cfg = AppConfig(
            system=SystemConfig(env=Environment.DEMO),
            task=TaskTargetConfig(
                task_id="okx-strk-neg-close-stale1",
                symbol_base="STRK",
                spot_symbol="STRK-USDT",
                perp_symbol="STRK-USDT-SWAP",
                direction=ArbDirection.NEGATIVE,
                action=ArbAction.CLOSE,
                target_base_qty=D("5000"),
            ),
            quoting=QuotingConfig(close_premium_pct=D("0.5")),
        )
        await sup.state_store.save_task_config(
            cfg.task.task_id,
            cfg.model_dump_json(),
            state=TaskState.HALTED,
            venue=VenueId.OKX,
            spot_symbol="STRK-USDT",
            perp_symbol="STRK-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            maker_leg=LegType.SPOT,
        )
        await sup.state_store.save_task_baseline(
            cfg.task.task_id,
            venue=VenueId.OKX,
            spot_symbol="STRK-USDT",
            perp_symbol="STRK-USDT-SWAP",
            direction=ArbDirection.NEGATIVE,
            action=ArbAction.CLOSE,
            maker_leg=LegType.SPOT,
            baseline_spot_base=D("-5000"),
            baseline_perp_base=D("5000"),
        )
        await sup.state_store.save_close_audit(
            cfg.task.task_id,
            scope="portfolio",
            allocations={},
            result={"status": "interrupted", "auto_cleanup": True, "message": "旧中断误报"},
        )
        return cfg.task.task_id

    tid = client.portal.call(seed)
    resumed = client.post(f"/api/tasks/{tid}/resume?venue=okx")
    assert resumed.status_code == 200, resumed.text
    audit = resumed.json()["close_verification"]
    assert audit["status"] == "pending"
    assert audit["auto_cleanup"] is False
    assert client.post(f"/api/tasks/{tid}/stop?venue=okx").status_code == 200
