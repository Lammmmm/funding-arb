"""Regression tests for market-snipe bugs observed in production logs and DB history."""

import asyncio
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_market_snipe import busy_ticker, past_funding

from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError, StaleMarketDataError
from funding_arb.core.types import (
    FillEvent,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderState,
    PriceLevel,
    now_ms,
)
from funding_arb.execution.market_snipe import (
    MarketSnipeEngine,
    MarketSnipeRequest,
    MarketTask,
)
from funding_arb.risk.global_risk import (
    CapitalReservationManager,
    GlobalCapitalRiskGate,
    GlobalRiskConfig,
)
from funding_arb.risk.ledger import AdmissionDenied, RiskLedger
from funding_arb.risk.market_snipe import (
    FRAME_PRE_SEND_HEADROOM_MS,
    MarketSnipeRisk,
)
from funding_arb.risk.v2 import Coin, Frame, Tier
from funding_arb.storage.market_snipe import MarketSnipeStore


def _make_coin(symbol: str = "SOL") -> Coin:
    tiers = (Tier(D("100000"), D("0.01"), D("0.05"), D("10")),)
    return Coin(
        symbol=symbol,
        spot=D("0"),
        debt=D("0"),
        perp=D("0"),
        px=D("100"),
        mark=D("100"),
        discounts=((D("Infinity"), D("1")),),
        margin_tiers=tiers,
        perp_tiers=tiers,
        perp_lever=D("10"),
        spot_lever=D("10"),
        fee=D("0.0007"),
        borrow_apr=D("5"),
        funding_apr=D("-300"),
    )


def _make_frame(ts_ms: int, symbol: str = "SOL") -> Frame:
    return Frame(
        equity=D("100000"),
        available=D("90000"),
        imr=D("0"),
        mmr=D("0"),
        mm=None,
        ts_ms=ts_ms,
        coins=(_make_coin(symbol),),
        borrow_cap=D("50000"),
        book_cap=D("50000"),
        exchange_cap=D("50000"),
        free_cash=D("90000"),
        balance_ts=ts_ms,
        minimum_usd=D("1"),
        swap_max_size_usd=D("50000"),
        order_size_cap_usd=D("50000"),
    )


class _DummyGateway:
    def __init__(self, *, spot_lot: D = D("0.01"), perp_lot: D = D("1")):
        self.event_bus = AsyncEventBus()
        self.spot_lot = spot_lot
        self.perp_lot = perp_lot
        self.spot = D("0")
        self.perp = D("0")
        self.price = D("100")
        self.requests = []
        self.states = {}
        self.fills = {}
        self.get_borrow_rate_history = AsyncMock(return_value=[])
        self.get_funding_rate_history, self.get_ticker = past_funding, busy_ticker
        self.fail_spot_at = {}

    async def get_account_config(self, **kwargs):
        return SimpleNamespace(acct_lv="3", pos_mode="net_mode", auto_loan=True)

    async def list_usdt_margin_markets(self):
        return {"SOL-USDT"}

    async def get_instrument_meta(self, symbol, kind):
        lot = self.perp_lot if kind == InstrumentType.PERP else self.spot_lot
        return InstrumentMeta(
            VenueId.OKX,
            symbol,
            kind,
            "SOL",
            "USDT",
            lot,
            lot,
            lot,
            min_notional=D("1"),
        )

    async def subscribe_market_data(self, *args):
        pass

    async def subscribe_private_streams(self, *args):
        pass

    def get_cached_orderbook(self, symbol, kind, **kwargs):
        return OrderBookSnapshot(
            VenueId.OKX,
            symbol,
            (PriceLevel(self.price, D("1000000")),),
            (PriceLevel(self.price, D("1000000")),),
            inst_type=kind,
        )

    async def get_orderbook(self, symbol, kind, **kwargs):
        return self.get_cached_orderbook(symbol, kind)

    async def get_net_position_base(self, symbol, kind):
        return self.perp if kind == InstrumentType.PERP else self.spot

    async def place_order(self, req, *, pre_submit_check=None):
        if pre_submit_check:
            pre_submit_check()
        self.requests.append(req)
        n = sum(r.side == OrderSide.SELL for r in self.requests)
        if req.side == OrderSide.SELL and n in self.fail_spot_at:
            raise self.fail_spot_at[n]
        qty = (
            req.market_quote_notional_usdt / self.price
            if req.side == OrderSide.SELL
            else req.qty_base
        )
        state = OrderState(
            req.client_order_id,
            str(len(self.requests)),
            VenueId.OKX,
            req.symbol,
            req.inst_type,
            req.side,
            OrderType.MARKET,
            None,
            qty,
            filled_qty_base=qty,
            avg_fill_price=self.price,
            fee_paid=D("0"),
            fee_ccy="USDT",
            status=OrderStatus.FILLED,
        )
        self.states[req.client_order_id] = state
        if req.side == OrderSide.SELL:
            self.spot -= qty
            leg_type, leg_role = LegType.SPOT, LegRole.MAKER
        else:
            self.perp += qty
            leg_type, leg_role = LegType.PERP, LegRole.TAKER
        fill = FillEvent(
            f"f-{len(self.requests)}",
            req.client_order_id,
            state.exchange_order_id,
            VenueId.OKX,
            req.symbol,
            req.inst_type,
            leg_type,
            leg_role,
            req.side,
            self.price,
            qty,
            D("0"),
            "USDT",
            False,
        )
        self.fills[req.client_order_id] = [fill]
        await self.event_bus.publish(fill)
        await self.event_bus.publish(state)
        return state

    async def get_order(self, *args, client_order_id=None, **kwargs):
        return self.states[client_order_id]

    async def get_fills(self, *args, client_order_id=None, **kwargs):
        return self.fills.get(client_order_id, [])


def _make_risk(tmp_path):
    ledger = RiskLedger(tmp_path / "risk.sqlite3")
    reservations = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    gate = GlobalCapitalRiskGate(
        reservations=reservations,
        risk_config_provider=lambda: cfg,
        v2_risk_ledger=ledger,
    )
    risk = MarketSnipeRisk(
        gate=gate,
        reservations=reservations,
        risk_config_provider=lambda: cfg,
    )
    return risk, ledger, reservations, cfg


async def _wait_done(engine, task):
    if task.runner:
        await asyncio.wait_for(task.runner, timeout=5)
    await engine._audit.join()
    return task.snapshot()


@pytest.mark.asyncio
async def test_prepare_and_prepare_retry_refresh_frame_with_pre_send_headroom(tmp_path, monkeypatch):
    risk, _, _, _ = _make_risk(tmp_path)
    gw = _DummyGateway()
    store = MarketSnipeStore(tmp_path / "snipe.sqlite3")
    engine = MarketSnipeEngine(store=store, gateway_provider=AsyncMock(return_value=gw), risk=risk)
    await engine.initialize()
    try:
        t = MarketTask(MarketSnipeRequest(ccy="SOL", target_notional_usdt=D("500"), auto_fit_leverage=False))
        t.gw = gw
        risk.acquire_task(t)
        risk._fitted_tasks.add(t.task_id)

        reads = 0

        async def fake_read_frame(*args, **kwargs):
            nonlocal reads
            reads += 1
            return _make_frame(now_ms()), D("1")

        gw.get_funding_snapshot = AsyncMock(
            return_value=SimpleNamespace(funding_rate=D("-0.001"), interval_hours=4)
        )
        monkeypatch.setattr("funding_arb.risk.market_snipe.read_frame", fake_read_frame)

        # Case 1: prepare() refreshes when f.ts_ms is within headroom of 20s even if collected < 15s.
        now = now_ms()
        old_ts = now - (20000 - FRAME_PRE_SEND_HEADROOM_MS + 300)
        recent_collected = now - 5000
        risk._frames[t.task_id] = (_make_frame(old_ts), D("1"), D("0"), recent_collected, 0)
        await risk.prepare(t)
        assert reads == 1
        assert now_ms() - risk._frames[t.task_id][0].ts_ms < 1000

        # Case 2: prepare_retry(t, 500) refreshes when remaining_ms + headroom crosses 20s.
        now = now_ms()
        borderline_ts = now - (20000 - FRAME_PRE_SEND_HEADROOM_MS - 200)
        risk._frames[t.task_id] = (_make_frame(borderline_ts), D("1"), D("0"), now - 2000, 0)
        await risk.prepare_retry(t, 500)
        assert reads == 2
        assert now_ms() - risk._frames[t.task_id][0].ts_ms < 1000
    finally:
        risk.ledger.unlock_executor(t.task_id)
        await engine.shutdown()


@pytest.mark.asyncio
async def test_validate_entry_aged_frame_retries_via_stale_error_without_sending_or_pausing(
    tmp_path, monkeypatch
):
    risk, _, _, _ = _make_risk(tmp_path)
    gw = _DummyGateway()
    store = MarketSnipeStore(tmp_path / "snipe.sqlite3")
    engine = MarketSnipeEngine(store=store, gateway_provider=AsyncMock(return_value=gw), risk=risk)
    await engine.initialize()
    try:
        t = MarketTask(
            MarketSnipeRequest(
                ccy="SOL",
                target_notional_usdt=D("500"),
                retry_interval_ms=100,
                auto_fit_leverage=False,
            )
        )
        await engine.store.put("tasks", t.task_id, t.payload())
        engine.tasks[t.task_id] = t
        gw.get_funding_snapshot = AsyncMock(
            return_value=SimpleNamespace(funding_rate=D("-0.001"), interval_hours=4)
        )
        spot = gw.get_cached_orderbook(t.spot_symbol, InstrumentType.MARGIN)
        perp = gw.get_cached_orderbook(t.perp_symbol, InstrumentType.PERP)

        # Direct unit checks on validate_entry error classes.
        with pytest.raises(AdmissionDenied, match="缺失"):
            risk.validate_entry(t, spot, perp)
        risk._frames[t.task_id] = (_make_frame(now_ms() + 5000), D("1"), D("0"), now_ms(), 0)
        with pytest.raises(AdmissionDenied, match="时间异常"):
            risk.validate_entry(t, spot, perp)
        risk._frames[t.task_id] = (_make_frame(now_ms() - 20050), D("1"), D("0"), now_ms(), 0)
        with pytest.raises(StaleMarketDataError, match="已过期"):
            risk.validate_entry(t, spot, perp)
        risk._frames.pop(t.task_id, None)

        # End-to-end _run(): first frame expires right before validate_entry(), second succeeds.
        reads = 0
        aged_once = False

        async def fake_read_frame(*args, **kwargs):
            nonlocal reads
            reads += 1
            return _make_frame(now_ms()), D("1")

        monkeypatch.setattr("funding_arb.risk.market_snipe.read_frame", fake_read_frame)
        original_validate = risk.validate_entry

        def age_first_validate(task, sbook, pbook):
            nonlocal aged_once
            if not aged_once:
                aged_once = True
                f, usd, base, collected, rev = risk._frames[task.task_id]
                risk._frames[task.task_id] = (
                    _make_frame(now_ms() - 20500),
                    usd,
                    base,
                    collected,
                    rev,
                )
            return original_validate(task, sbook, pbook)

        risk.validate_entry = age_first_validate
        await engine.control(t.task_id, "start")
        snap = await _wait_done(engine, t)
        assert snap["status"] == "completed"
        assert aged_once and reads >= 2
        assert sum(r.side == OrderSide.SELL for r in gw.requests) == 1
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_stop_paused_task_with_sub_lot_dust_transitions_to_stopped_while_reconciling_stays_fenced(
    tmp_path,
):
    gw = _DummyGateway(spot_lot=D("0.01"), perp_lot=D("10"))
    store = MarketSnipeStore(tmp_path / "snipe.sqlite3")
    engine = MarketSnipeEngine(store=store, gateway_provider=AsyncMock(return_value=gw), risk=None)
    await engine.initialize()
    try:
        # Case A: paused task with sub-lot dust (< 10 SOL perp lot) transitions cleanly to stopped.
        req_dust = MarketSnipeRequest(ccy="SOL", target_notional_usdt=D("1000"), auto_fit_leverage=False)
        t_dust = MarketTask(req_dust)
        t_dust.status = "paused"
        t_dust.control = "pause"
        t_dust.perp_meta = await gw.get_instrument_meta(t_dust.perp_symbol, InstrumentType.PERP)
        t_dust.ref_price = D("100")
        t_dust.acc.record_fill(
            FillEvent(
                "s1",
                "c1",
                "e1",
                VenueId.OKX,
                t_dust.spot_symbol,
                InstrumentType.MARGIN,
                LegType.SPOT,
                LegRole.MAKER,
                OrderSide.SELL,
                D("100"),
                D("5.24"),
                D("0"),
                "USDT",
                False,
            )
        )
        t_dust.acc.record_fill(
            FillEvent(
                "h1",
                "c2",
                "e2",
                VenueId.OKX,
                t_dust.perp_symbol,
                InstrumentType.PERP,
                LegType.PERP,
                LegRole.TAKER,
                OrderSide.BUY,
                D("100"),
                D("5"),
                D("0"),
                "USDT",
                False,
            )
        )
        assert t_dust.acc.confirmed_net_exposure_base == D("-0.24")
        await engine.store.put("tasks", t_dust.task_id, t_dust.payload())
        engine.tasks[t_dust.task_id] = t_dust

        snap_dust = await engine.control(t_dust.task_id, "stop")
        assert snap_dust["status"] == "stopped"
        assert snap_dust["control"] == "stop"
        assert not engine.reconcile_blocked

        # Case B: paused task with executable exposure (>= 10 SOL) stays reconciling on stop.
        req_exec = MarketSnipeRequest(ccy="ETH", target_notional_usdt=D("5000"), auto_fit_leverage=False)
        t_exec = MarketTask(req_exec)
        t_exec.status = "paused"
        t_exec.control = "pause"
        t_exec.perp_meta = await gw.get_instrument_meta(t_exec.perp_symbol, InstrumentType.PERP)
        t_exec.ref_price = D("100")
        t_exec.acc.record_fill(
            FillEvent(
                "s2",
                "c3",
                "e3",
                VenueId.OKX,
                t_exec.spot_symbol,
                InstrumentType.MARGIN,
                LegType.SPOT,
                LegRole.MAKER,
                OrderSide.SELL,
                D("100"),
                D("15"),
                D("0"),
                "USDT",
                False,
            )
        )
        await engine.store.put("tasks", t_exec.task_id, t_exec.payload())
        engine.tasks[t_exec.task_id] = t_exec

        snap_exec = await engine.control(t_exec.task_id, "stop")
        assert snap_exec["status"] == "reconciling"
        assert engine.reconcile_blocked

        # Case C: already-reconciling task with sub-lot dust stays reconciling when stopped.
        req_rec = MarketSnipeRequest(ccy="BTC", target_notional_usdt=D("1000"), auto_fit_leverage=False)
        t_rec = MarketTask(req_rec)
        t_rec.status = "reconciling"
        t_rec.control = "pause"
        t_rec.perp_meta = await gw.get_instrument_meta(t_rec.perp_symbol, InstrumentType.PERP)
        t_rec.ref_price = D("100")
        t_rec.acc.record_fill(
            FillEvent(
                "s3",
                "c4",
                "e4",
                VenueId.OKX,
                t_rec.spot_symbol,
                InstrumentType.MARGIN,
                LegType.SPOT,
                LegRole.MAKER,
                OrderSide.SELL,
                D("100"),
                D("1.2"),
                D("0"),
                "USDT",
                False,
            )
        )
        t_rec.acc.record_fill(
            FillEvent(
                "h3",
                "c5",
                "e5",
                VenueId.OKX,
                t_rec.perp_symbol,
                InstrumentType.PERP,
                LegType.PERP,
                LegRole.TAKER,
                OrderSide.BUY,
                D("100"),
                D("1"),
                D("0"),
                "USDT",
                False,
            )
        )
        await engine.store.put("tasks", t_rec.task_id, t_rec.payload())
        engine.tasks[t_rec.task_id] = t_rec

        snap_rec = await engine.control(t_rec.task_id, "stop")
        assert snap_rec["status"] == "reconciling"
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_zero_order_restarted_task_can_be_stopped_without_blocking_others(tmp_path):
    gw = _DummyGateway()
    risk, ledger, _, _ = _make_risk(tmp_path)
    store = MarketSnipeStore(tmp_path / "snipe.sqlite3")
    engine = MarketSnipeEngine(store=store, gateway_provider=AsyncMock(return_value=gw), risk=risk)
    await engine.initialize()
    try:
        t = MarketTask(MarketSnipeRequest(ccy="SOL", target_notional_usdt=D("1000"), auto_fit_leverage=False))
        t.status = "paused"
        t.control = "pause"
        t.baseline_spot = D("0")
        t.baseline_perp = D("0")
        await engine.store.put("tasks", t.task_id, t.payload())
    finally:
        await engine.shutdown()

    restored = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "snipe.sqlite3"),
        gateway_provider=AsyncMock(return_value=gw),
        risk=risk,
    )
    await restored.initialize()
    try:
        rt = restored.tasks[t.task_id]
        assert rt.status == "reconciling"
        assert len(rt.orders) == 0
        assert not restored.reconcile_blocked

        risk.finish = AsyncMock(wraps=risk.finish)
        await restored.reconcile_inactive()
        risk.finish.assert_not_awaited()

        snap = await restored.control(t.task_id, "stop")
        assert snap["status"] == "stopped"
        assert snap["control"] == "stop"
        assert not restored.reconcile_blocked
        assert not ledger.has_owner(t.task_id)
    finally:
        await restored.shutdown()


@pytest.mark.asyncio
async def test_estimated_daily_net_usdt_uses_plain_decimal_never_scientific(tmp_path):
    risk, _, _, _ = _make_risk(tmp_path)
    t = MarketTask(MarketSnipeRequest(ccy="SOL", target_notional_usdt=D("1000"), auto_fit_leverage=False))
    t.rates["net_apr_pct"] = "197.9193623639706000"
    assert t.snapshot()["rates"]["estimated_daily_net_usdt"] == "0"

    # Also verify via MarketSnipeRisk._admit_with_frame.
    f = _make_frame(now_ms())
    t.gw = _DummyGateway()
    await risk.usual_borrow.ready(t.gw, t.ccy)
    await risk.past_market.ready(t.gw, t.perp_symbol)
    risk._frames[t.task_id] = (f, D("1"), D("0"), now_ms(), 0)
    await risk._admit_with_frame(
        t, f, D("1"), D("0"), D("500"), D("0"), D("100"), allow_tier_fit=False
    )
    assert t.rates["estimated_daily_net_usdt"] == "0"
    assert t.snapshot()["rates"]["estimated_daily_net_usdt"] == "0"

    # Non-zero hedged notional must also avoid scientific notation.
    t.acc.record_fill(
        FillEvent(
            "s1",
            "c1",
            "e1",
            VenueId.OKX,
            t.spot_symbol,
            InstrumentType.MARGIN,
            LegType.SPOT,
            LegRole.MAKER,
            OrderSide.SELL,
            D("100"),
            D("0.000001"),
            D("0"),
            "USDT",
            False,
        )
    )
    t.acc.record_fill(
        FillEvent(
            "h1",
            "c2",
            "e2",
            VenueId.OKX,
            t.perp_symbol,
            InstrumentType.PERP,
            LegType.PERP,
            LegRole.TAKER,
            OrderSide.BUY,
            D("100"),
            D("0.000001"),
            D("0"),
            "USDT",
            False,
        )
    )
    val = t.snapshot()["rates"]["estimated_daily_net_usdt"]
    assert "E" not in val and "e" not in val and D(val) > D("0")


@pytest.mark.asyncio
async def test_unsent_local_depth_wait_does_not_inflate_attempts_in_memory_or_after_restart(
    tmp_path, monkeypatch
):
    risk, _, _, _ = _make_risk(tmp_path)
    gw = _DummyGateway()
    gw.get_funding_snapshot = AsyncMock(
        return_value=SimpleNamespace(funding_rate=D("-0.001"), interval_hours=4)
    )
    monkeypatch.setattr(
        "funding_arb.risk.market_snipe.read_frame",
        AsyncMock(return_value=(_make_frame(now_ms()), D("1"))),
    )
    store = MarketSnipeStore(tmp_path / "snipe.sqlite3")
    engine = MarketSnipeEngine(store=store, gateway_provider=AsyncMock(return_value=gw), risk=risk)
    await engine.initialize()
    try:
        t = MarketTask(
            MarketSnipeRequest(
                ccy="SOL",
                target_notional_usdt=D("500"),
                retry_interval_ms=100,
                auto_fit_leverage=False,
            )
        )
        await engine.store.put("tasks", t.task_id, t.payload())
        engine.tasks[t.task_id] = t

        original_liquid = engine._liquid_books
        depth_waits = 0

        async def flaky_liquid(task, *, budget=None, hedge_qty=None):
            nonlocal depth_waits
            res = await original_liquid(task, budget=budget, hedge_qty=hedge_qty)
            if budget is not None and len(task.orders) > depth_waits and depth_waits < 2:
                depth_waits += 1
                raise GatewayError("spot depth shrunk pre-send", code="LOCAL_DEPTH_WAIT")
            return res

        engine._liquid_books = flaky_liquid
        await engine.control(t.task_id, "start")
        snap = await _wait_done(engine, t)
        assert snap["status"] == "completed"
        assert depth_waits == 2
        assert snap["attempts"] == 1
        assert snap["successes"] == 1
        assert len([o for o in t.orders.values() if o.error_code == "LOCAL_DEPTH_WAIT"]) == 2
    finally:
        await engine.shutdown()

    restarted = MarketSnipeEngine(
        store=MarketSnipeStore(tmp_path / "snipe.sqlite3"),
        gateway_provider=AsyncMock(return_value=gw),
        risk=risk,
    )
    await restarted.initialize()
    try:
        rt = restarted.tasks[t.task_id]
        assert rt.attempts == 1
        assert rt.successes == 1
    finally:
        await restarted.shutdown()
