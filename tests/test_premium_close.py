"""Portfolio premium close, with local order books and simulated positions only."""

import asyncio
import json
import sqlite3
import time
from dataclasses import replace
from decimal import Decimal as D

import pytest
from fastapi.testclient import TestClient
from test_one_click_close import _FakeCloseTestGateway

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import Environment, InstrumentType, OrderSide, VenueId
from funding_arb.core.types import OrderBookSnapshot, PriceLevel
from funding_arb.server.app import create_app
from funding_arb.strategy.quoter import close_premium_block_reason

URL = "/api/portfolio/close-now?venue=okx&auto_cleanup=true"
PAIR = dict(
    spot_symbol="STRK-USDT",
    perp_symbol="STRK-USDT-SWAP",
    direction="negative",
    target_base_qty="5000",
    notional_usdt="280",
)


@pytest.mark.parametrize("side,target", [(OrderSide.BUY, "-0.30"), (OrderSide.SELL, "0.30")])
def test_premium_uses_full_perp_depth_and_spot_denominator(side, target):
    book = OrderBookSnapshot(
        venue=VenueId.OKX,
        symbol="STRK-USDT-SWAP",
        bids=(PriceLevel(D("99.9"), D(1)), PriceLevel(D("99.5"), D(2))),
        asks=(PriceLevel(D("100.1"), D(1)), PriceLevel(D("100.5"), D(2))),
    )

    def check(size):
        return close_premium_block_reason(
            spot_price=D(100),
            spot_side=side,
            perp_book=book,
            qty_base=D(size),
            target_pct=D(target),
        )

    assert check(1) is None
    assert check(2) is None  # exactly at the boundary
    assert check(3) is not None
    assert "深度不足" in check(4)


@pytest.fixture
def dashboard(tmp_path):
    db = tmp_path / "premium.sqlite"
    app = create_app(
        venue=VenueId.OKX,
        db_path=db,
        server_env=Environment.DEMO,
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        gateway_factory=_FakeCloseTestGateway,
        portfolio_gateway_factory=_FakeCloseTestGateway,
        dashboard_token="",
    )
    with TestClient(app) as client:
        yield client, app.state.supervisor, db


def until(predicate):
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    pytest.fail("expected task transition did not occur")


def start(client, sup, target):
    res = client.post(URL, json=dict(PAIR, close_premium_pct=target))
    assert res.status_code == 200, res.text
    tid = res.json()["task_id"]
    managed = sup._active_tasks[tid]
    until(lambda: managed.engine.last_quote_allowed is not None)
    return tid, managed


def execute(managed, coro):
    return asyncio.run_coroutine_threadsafe(coro, managed.runner.get_loop()).result(timeout=3)


def test_wait_edit_persist_cancel_and_duplicate_protection(dashboard):
    client, sup, db = dashboard
    for invalid in ("", "-100", "NaN", "1e-9", False):
        assert client.post(URL, json=dict(PAIR, close_premium_pct=invalid)).status_code == 422
    tid, managed = start(client, sup, "0")
    engine = managed.engine
    assert engine.fsm.state.value == "paused_basis"
    assert not engine.gateway.placed_orders
    assert client.post(URL, json=PAIR).status_code == 409
    assert client.post(URL, json=dict(PAIR, replace_premium_task_id="old")).status_code == 409
    assert client.post(f"/api/tasks/{tid}/market-hedge").status_code == 409
    edit = f"/api/tasks/{tid}/close-premium"
    assert client.patch(edit, json={"close_premium_pct": None}).status_code == 422
    r = client.patch(edit, json={"close_premium_pct": "-0.6"})
    assert r.status_code == 200, r.text
    assert r.json()["close_premium_pct"] == "-0.6"
    until(lambda: bool(engine.gateway.placed_orders))
    assert engine.gateway.placed_orders[0].side == OrderSide.BUY
    with sqlite3.connect(db) as conn:
        config, state = conn.execute(
            "SELECT config_json,state FROM tasks WHERE task_id=?", (tid,)
        ).fetchone()
        assert D(json.loads(config)["quoting"]["close_premium_pct"]) == D("-0.6")
        assert state == "running"
    assert client.patch(edit, json={"close_premium_pct": "0"}).status_code == 200
    until(lambda: engine.fsm.state.value == "paused_basis")
    assert all(o.status.is_terminal for o in engine.gateway._open_orders.values())
    stop = client.post(f"/api/tasks/{tid}/stop")
    assert stop.status_code == 200
    assert stop.json()["close_premium_pct"] == "0"
    assert not stop.json()["is_active"]
    assert client.patch(edit, json={"close_premium_pct": "-1"}).status_code == 409


def test_stale_empty_and_adverse_book_cancel_then_recover(dashboard):
    client, sup, _ = dashboard
    tid, managed = start(client, sup, "-0.6")
    engine = managed.engine
    gw = engine.gateway
    until(lambda: len(gw.placed_orders) == 1)
    book = engine.get_book_for_leg(engine.leg_plan.perp_leg)
    for i, adverse in enumerate(
        (
            replace(book, bids=()),
            replace(book, ts_ms=1),
            replace(book, bids=(PriceLevel(D("0.0554"), D(50000)),)),
            replace(book, bids=(PriceLevel(D("0.0557"), D(1)),)),
        )
    ):
        execute(managed, engine._on_orderbook(adverse))
        until(lambda: engine.fsm.state.value == "paused_basis")
        assert all(o.status.is_terminal for o in gw._open_orders.values())
        execute(managed, engine._on_orderbook(book))
        until(lambda expected=i + 2: len(gw.placed_orders) == expected)
    # The orderable exposure from a partial fill must still be hedged on cancellation.
    execute(managed, gw.emit_maker_fill(gw.placed_orders[-1].client_order_id, D("100")))
    execute(managed, engine._on_orderbook(replace(book, bids=())))
    assert client.post(f"/api/tasks/{tid}/stop").status_code == 200
    assert any(o.inst_type == InstrumentType.PERP and o.reduce_only for o in gw.placed_orders)


def test_one_click_replaces_only_explicit_premium_task(dashboard, monkeypatch):
    client, sup, _ = dashboard
    tid, managed = start(client, sup, "-0.6")
    until(lambda: bool(managed.engine.gateway.placed_orders))

    async def remaining(self, symbol, inst_type):
        return D("3750") if inst_type == InstrumentType.PERP else D("-3750")

    monkeypatch.setattr(_FakeCloseTestGateway, "get_net_position_base", remaining)
    result = client.post(URL, json=dict(PAIR, replace_premium_task_id=tid))
    assert result.status_code == 200, result.text
    assert result.json()["task_id"] != tid and result.json()["close_premium_pct"] is None
    assert result.json()["target_base_qty"] == "3750"
    assert managed.done and managed.stop_requested
    assert all(o.status.is_terminal for o in managed.engine.gateway._open_orders.values())
    assert client.post(URL, json=dict(PAIR, replace_premium_task_id=tid)).status_code == 409
    assert client.post(f"/api/tasks/{result.json()['task_id']}/stop").status_code == 200
    assert client.post(f"/api/tasks/{tid}/resume").status_code == 409


def test_positive_close_respects_zero_and_target_beyond_legacy_gate(dashboard, monkeypatch):
    client, sup, _ = dashboard

    async def positions(self, symbol, inst_type):
        return D("-5000") if inst_type == InstrumentType.PERP else D("5000")

    monkeypatch.setattr(_FakeCloseTestGateway, "get_net_position_base", positions)
    result = client.post(URL, json=dict(PAIR, direction="positive", close_premium_pct="-0.1"))
    assert result.status_code == 200, result.text
    tid = result.json()["task_id"]
    managed = sup._active_tasks[tid]
    engine = managed.engine
    until(lambda: engine.fsm.state.value == "paused_basis")
    assert not engine.gateway.placed_orders
    # Spot sells at .0559. Perp ask .0563 implies +0.71556%, outside the -50 bps default.
    book = engine.get_book_for_leg(engine.leg_plan.perp_leg)
    execute(
        managed, engine._on_orderbook(replace(book, asks=(PriceLevel(D(".0563"), D("50000")),)))
    )
    edit = f"/api/tasks/{tid}/close-premium"
    assert client.patch(edit, json={"close_premium_pct": "0"}).status_code == 200
    assert not engine.gateway.placed_orders
    assert client.patch(edit, json={"close_premium_pct": "0.72"}).status_code == 200
    until(lambda: bool(engine.gateway.placed_orders))
    assert engine.gateway.placed_orders[0].side == OrderSide.SELL
    assert client.post(f"/api/tasks/{tid}/stop").status_code == 200


def test_rechecks_book_after_persisting_maker_intent(dashboard, monkeypatch):
    client, sup, _ = dashboard
    tid, managed = start(client, sup, "0")
    engine = managed.engine
    register = engine._register_order_intent

    async def race(*args, **kwargs):
        rec = await register(*args, **kwargs)
        book = engine.get_book_for_leg(engine.leg_plan.perp_leg)
        engine._store_orderbook(replace(book, bids=()), fallback_inst_type=InstrumentType.PERP)
        return rec

    monkeypatch.setattr(engine, "_register_order_intent", race)
    assert (
        client.patch(
            f"/api/tasks/{tid}/close-premium", json={"close_premium_pct": "-1"}
        ).status_code
        == 200
    )
    until(lambda: bool(engine._owned_orders) and engine.fsm.state.value == "paused_basis")
    assert not engine.gateway.placed_orders
    assert not engine._unresolved_maker_cids()
    assert client.post(f"/api/tasks/{tid}/stop").status_code == 200
