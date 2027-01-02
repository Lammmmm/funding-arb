"""Nothing around the borrow task may work against a hedge that it is still buying."""

import asyncio
import json
from contextlib import asynccontextmanager
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from test_close_residual_safety import CREDS, _SpyNotifier, summary
from test_market_snipe_gateway_race import levels
from test_market_snipe_latency import real_pipeline
from test_okx_gateway_http import _make_gateway
from test_snipe_push import catch, new_task, stop_for_good, trade

from funding_arb.core.enums import (
    Environment, InstrumentType, LegType, OrderSide, OrderStatus, VenueId,
)
from funding_arb.core.exceptions import GatewayError, NetworkTransientError
from funding_arb.core.types import (
    AccountHealth, InstrumentMeta, OrderState, PerpPositionSnapshot, SpotBalanceSnapshot, now_ms,
)
from funding_arb.monitor.push_center import PushCenter
from funding_arb.server import app as server
from funding_arb.server.portfolio import OkxPortfolioService
from funding_arb.server.snipe_push import build_standstill_message

MINA = "MINA-USDT-SWAP"


async def until(condition, seconds=5):
    async with asyncio.timeout(seconds):
        while not condition():
            await asyncio.sleep(0.005)


@pytest.mark.asyncio
async def test_the_whole_book_survives_a_newer_update_of_the_stream():
    """MINA: the answer with all levels was thrown away for the five of the next update."""
    def forbidden(*args):
        raise AssertionError("no network in this test")

    gw = _make_gateway(forbidden)
    meta = InstrumentMeta(VenueId.OKX, MINA, InstrumentType.PERP, "MINA", "USDT",
                          D(".00001"), D(1), D(1), is_contract=True, contract_val=D(1))
    gw.get_instrument_meta = AsyncMock(return_value=meta)
    gw.ws.register_instrument_meta(meta)

    async def answer(path, params, **kwargs):
        stamp = now_ms()
        await gw.ws.handle_public_message(json.dumps({
            "arg": {"channel": "books5", "instId": MINA}, "data": [levels(D(40), 5, stamp)]}))
        return [levels(D("39.99"), int(params["sz"]), stamp - 30)]

    gw.http.get = answer
    assert len((await gw.get_orderbook(MINA, InstrumentType.PERP, depth=400)).asks) == 5
    whole = await gw.get_orderbook(MINA, InstrumentType.PERP, depth=400, whole=True)
    assert len(whole.asks) == 400 and whole.best_ask.price == D("40.00")
    # Everybody else keeps seeing the newest top of the book.
    assert gw.get_cached_orderbook(MINA, InstrumentType.PERP).best_ask.price == D("40.01")
    await gw.http.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure,never_sent", [
    (httpx.ConnectTimeout, True), (httpx.ConnectError, True), (httpx.PoolTimeout, True),
    (httpx.ReadTimeout, False), (httpx.WriteTimeout, False), (httpx.RemoteProtocolError, False),
])
async def test_only_a_failed_connection_proves_that_an_order_was_not_sent(failure, never_sent):
    def fail(request):
        raise failure("")

    gw = _make_gateway(fail)
    with pytest.raises(NetworkTransientError) as caught:
        await gw.http.post("/api/v5/trade/order", body={"instId": MINA})
    assert caught.value.never_sent is never_sent and caught.value.outcome_unknown
    assert failure.__name__ in str(caught.value)  # Timeouts carry no text of their own.
    await gw.http.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("asked", ["by the patrol", "by the owner"])
async def test_the_patrol_does_not_pause_a_task_that_only_waits_for_its_hedge(
        tmp_path, monkeypatch, asked):
    """It asked 327 times while MINA was open. A pause would end the task for good."""
    monkeypatch.setenv("FUNDING_ARB_OKX_RISK_DB", str(tmp_path / "risk.sqlite"))
    create, runtimes = server.create_app, []

    def capture(**kwargs):
        app = create(**kwargs)
        runtimes.append(app.state.runtimes[VenueId.OKX])
        return app

    monkeypatch.setattr(server, "create_app", capture)
    engine, gw, task, _ = await real_pipeline(tmp_path, monkeypatch, "1500")
    rt, held = runtimes[0], True
    await rt.store.initialize()
    patrol = rt.position_manager
    place = gw.place_order

    async def busy(req, **kwargs):
        if req.side == OrderSide.BUY and held:
            raise GatewayError("Funding fee is being settled", code="51030")
        return await place(req, **kwargs)

    async def balances():
        return AccountHealth(VenueId.OKX, D(100000), D(90000), D(1000), D(100)), {
            "SOL": SpotBalanceSnapshot(VenueId.OKX, "SOL", gw.spot, gw.spot, -gw.spot)}

    async def positions():
        return [PerpPositionSnapshot(VenueId.OKX, "SOL-USDT-SWAP", "SOL", "USDT", gw.perp,
                                     mark_price=D(100))] if gw.perp else []

    gw.place_order = busy
    gw.get_account_health_and_balances, gw.get_all_swap_positions = balances, positions
    gw.get_account_risk_state = AsyncMock(return_value={"atRisk": False})
    patrol.configure_runtime(gateway_provider=AsyncMock(return_value=gw),
                             realized_pnl_provider=AsyncMock(return_value={}),
                             alert_callback=AsyncMock())
    engine.confirmation_timeout_ms = 200
    try:
        await engine.control(task.task_id, "start")
        await until(lambda: task.hedge_tries > 1)
        assert rt.portfolio.hedges_by_itself("SOL") and not rt.portfolio.hedges_by_itself("BTC")
        if asked == "by the owner":
            await engine.stop_entries(ccy="SOL")
            assert task.control == "pause" and not task.keep_running
        else:
            (report,) = await patrol.run_patrol_once()
            assert report.exit_signal == "emergency_exposure" and "SOL" in patrol.unresolved_blocks()
            assert task.control == "run" and task.keep_running and not task.stop_reason
        held = False
        await until(lambda: gw.spot + gw.perp == 0 and not task.hedge_late)
        assert not rt.portfolio.hedges_by_itself("SOL")
        # The next look at the account lets the task go on.
        (report,) = await patrol.run_patrol_once()
        assert report.exit_signal is None and not patrol.unresolved_blocks()
        await asyncio.wait_for(task.runner, 6)
        assert gw.spot + gw.perp == 0 and not task.hedge_failed
        assert task.status == ("paused" if asked == "by the owner" else "completed")
    finally:
        held = False
        await engine.shutdown()
        await rt.store.close()


@pytest.mark.asyncio
async def test_the_phone_says_that_the_task_is_already_buying_the_hedge():
    spy, clock = _SpyNotifier(), [0.0]
    svc = OkxPortfolioService(
        env=Environment.DEMO, simulated=True, credentials_provider=lambda: CREDS,
        notifier=PushCenter(spy, clock=lambda: clock[0]))
    for busy, size in ((True, "-100"), (False, "0"), (False, "-100")):
        svc.hedges_by_itself = lambda ccy, busy=busy: busy and ccy == "VVV"
        svc.get_portfolio_snapshot = AsyncMock(return_value=summary(spot=size, perp="0"))
        for _ in range(6):
            await svc.check_exposure_and_alert_once()
            clock[0] += 15
    texts = [alert[1] for alert in spy.alerts]
    assert len(texts) == 3 and "已恢复" in spy.alerts[1][0]
    assert "正在自动补" in texts[0] and "不会买重" in texts[0]
    assert "用加仓拉平或减仓拉平处理" in texts[2]
    await svc.close()


def test_a_stopped_task_says_what_the_button_does_with_a_missing_hedge():
    task = new_task("MINA", "6000")
    catch(task, "4500", now_ms())
    stop_for_good(task, "永续对冲异常：保证金不足")
    assert "没对冲" not in build_standstill_message(task, "stopped")[1]
    trade(task, LegType.SPOT, "1500", "0.01", now_ms())
    title, text = build_standstill_message(task, "stopped")
    assert title == "⚠️ MINA 抢币已停下，不会自动继续"
    assert "还有 150,000 MINA 没对冲" in text and "不会买重" in text
    assert "没对冲" not in build_standstill_message(task, "interrupted")[1]


@pytest.mark.parametrize("case", [
    "bought", "only a part", "a fee in coins", "answer unclear", "fee unknown", "sold", "busy",
    "only a look"])
def test_levelling_on_the_page_tells_the_task_what_was_bought(tmp_path, case):
    """Otherwise it would buy the same hedge a moment later. MINA waited for an hour, and the
    owner could not know that levelling and going on with the task would have bought it twice."""
    from test_dual_leg_rebalance import ExchangeCredentials, TestClient, _perp_meta, _spot_meta

    steps, spot, perp = [], D("-165572"), D("165572" if case == "sold" else "151490")
    perp += 14080 if case == "sold" else 0
    coins = case in {"a fee in coins", "fee unknown"}

    class Gateway:
        async def get_account_health_and_balances(self):
            steps.append("read")
            health = SimpleNamespace(
                venue=VenueId.OKX, total_equity_usd=D(1000), adjusted_equity_usd=D(1000),
                available_margin_usd=D(738), initial_margin_usd=D(262),
                maintenance_margin_usd=D(83), margin_ratio=D(11))
            return health, {"WLFI": SpotBalanceSnapshot(
                venue=VenueId.OKX, ccy="WLFI", equity_base=spot, cash_balance_base=D(0),
                liability_base=-spot, equity_usd=spot * D("0.0073"))}

        async def get_all_swap_positions(self):
            return [PerpPositionSnapshot(
                venue=VenueId.OKX, symbol="WLFI-USDT-SWAP", base_ccy="WLFI", quote_ccy="USDT",
                position_base=perp, mark_price=D("0.0073"))]

        async def get_instrument_meta(self, symbol, kind):
            return _perp_meta(symbol) if kind == InstrumentType.PERP else _spot_meta(symbol, kind)

        async def place_order(self, req):
            steps.append("order")
            short = case == "only a part"
            return OrderState(
                req.client_order_id, "x1", VenueId.OKX, req.symbol, req.inst_type, req.side,
                req.order_type, None, req.qty_base, filled_qty_base=req.qty_base - 10 * short,
                avg_fill_price=D("0.0073"), fee_paid=D(14) if coins else D("0.05"),
                fee_ccy="" if case == "fee unknown" else "WLFI" if coins else "USDT",
                status=OrderStatus.CANCELED if short else
                OrderStatus.OPEN if case == "answer unclear" else OrderStatus.FILLED)

        async def get_order(self, *args, **kwargs):
            raise GatewayError("ReadTimeout")

    @asynccontextmanager
    async def levelling(ccy, *, unattended):
        assert not unattended  # The owner may also level while the task is busy.
        if case == "busy":
            raise ValueError("请过几秒再试")
        steps.append("hold " + ccy)

        async def count(leg, qty):
            steps.append((leg, qty))

        yield count
        steps.append("release")

    app = server.create_app(
        venues=[VenueId.OKX], server_envs={VenueId.OKX: Environment.DEMO},
        credentials_provider=lambda: ExchangeCredentials("k", "s", "p", simulated=True),
        db_path=tmp_path / "state.sqlite", dashboard_token="tok")
    with TestClient(app, headers={"X-Dashboard-Token": "tok"}) as client:
        rt = app.state.runtimes[VenueId.OKX]
        rt.portfolio._gateway = gw = Gateway()
        rt.portfolio._get_gateway = AsyncMock(return_value=gw)
        rt.position_manager.run_patrol_once = AsyncMock(return_value=[])
        rt.market_snipe.levelling = levelling
        steps.clear()
        reply = client.post("/api/portfolio/rebalance?venue=okx", json=dict(
            spot_symbol="WLFI-USDT", perp_symbol="WLFI-USDT-SWAP", direction="negative",
            mode="reduce" if coins or case == "sold" else "add", dry_run=case == "only a look"))
    assert reply.status_code == (400 if case == "busy" else 200), reply.text
    told = {"bought": (LegType.PERP, D(14080)), "only a part": (LegType.PERP, D(14070)),
            "a fee in coins": (LegType.SPOT, D(14068)), "answer unclear": (LegType.PERP, None),
            "fee unknown": (LegType.SPOT, None), "sold": (LegType.PERP, D(-14080))}
    assert [s for s in steps if s != "read"] == (
        ["hold WLFI", "order", told[case], "release"] if case in told else [])
    # The account is read only once nobody else can buy. So the amount is right.
    assert case in {"busy", "only a look"} or steps.index("hold WLFI") < steps.index("read")
