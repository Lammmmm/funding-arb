"""Execution latency regressions, using fake exchange evidence and real SQLite only."""

import asyncio
from decimal import Decimal as D

import pytest

from funding_arb.core.enums import InstrumentType, OrderSide
from funding_arb.core.exceptions import NetworkTransientError
from funding_arb.gateways.okx.rate_limiter import (
    OkxRateLimiter, RateLimitRule, classify_okx_endpoint_bucket,
)
from test_market_snipe import finish_task, setup


@pytest.mark.asyncio
@pytest.mark.parametrize('late_timeout', [False, True])
async def test_terminal_ws_advances_burst_and_hedges_before_slow_http_ack(tmp_path, late_timeout):
    engine, gw, task, _ = await setup(tmp_path, '3500')
    original = gw.place_order
    release_ack = asyncio.Event()
    entered = []

    async def slow_ack(req, **kwargs):
        # The exchange accepts and publishes real fills while HTTP is delayed.
        state = await original(req, **kwargs)
        entered.append(req)
        await release_ack.wait()
        if late_timeout:
            raise NetworkTransientError('late acknowledgement timeout', outcome_unknown=True)
        return state

    gw.place_order = slow_ack
    try:
        await engine.control(task.task_id, 'start')
        snap = await finish_task(engine, task)
        assert not release_ack.is_set()
        assert snap['status'] == 'completed' and not task.hedge_failed
        assert [r.market_quote_notional_usdt for r in entered if r.side == OrderSide.SELL] == [D(500), D(1000), D(2000)]
        assert gw.spot + gw.perp == 0
        assert engine._pending_posts  # Still waiting for HTTP, never resubmit an ID.
        completed_control = task.control
        release_ack.set()
        await asyncio.gather(*tuple(engine._pending_posts))
        await engine._audit.join()
        assert task.status == 'completed' and task.control == completed_control and not task.hedge_failed
        rows = await engine.store.load()
        assert all(o['audited'] for o in rows['orders'])
        assert len({r.client_order_id for r in entered}) == len(entered)
        assert all(o['timings']['wire_send_ts_ms'] <= o['timings']['terminal_seen_ts_ms'] <= o['timings']['http_return_ts_ms'] for o in rows['orders'])
    finally:
        release_ack.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_open_ack_does_not_advance_ladder_or_count_notional(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '1500')
    gw.hold_spot.clear()
    try:
        await engine.control(task.task_id, 'start')
        for _ in range(100):
            if gw.requests:
                break
            await asyncio.sleep(.005)
        await asyncio.sleep(.05)
        assert len(gw.requests) == 1
        assert task.successes == 0 and task.hedged_notional == 0
        assert task.acc.gross_maker_filled_base == 0
        gw.hold_spot.set()
        assert (await finish_task(engine, task))['status'] == 'completed'
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_hedge_only_needs_perpetual_book(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    await engine._prepare(task)
    cached = gw.get_cached_orderbook
    reads = []

    def perp_only(symbol, kind, **kwargs):
        reads.append(kind)
        assert kind == InstrumentType.PERP, 'Spot lookup must not delay an established hedge'
        return cached(symbol, kind, **kwargs)

    gw.get_cached_orderbook = perp_only
    try:
        _, book, _ = await engine._liquid_books(task, hedge_qty=D(5))
        assert book.best_ask and reads == [InstrumentType.PERP]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_scanner_cannot_consume_book_quota_and_books_still_share_ip_limit():
    limiter = OkxRateLimiter(jitter_ratio=0)
    limiter._rules['public_market'] = RateLimitRule(1, 60)
    limiter._rules['orderbook_read'] = RateLimitRule(1, 60)
    await limiter.acquire('public_market', 'ip')
    bucket = classify_okx_endpoint_bucket('GET', '/api/v5/market/books?sz=400')
    assert bucket == 'orderbook_read'
    await asyncio.wait_for(limiter.acquire(bucket, 'ip'), timeout=.1)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(limiter.acquire(bucket, 'ip'), timeout=.02)
    assert classify_okx_endpoint_bucket('GET', '/api/v5/public/funding-rate') == 'public_market'


@pytest.mark.asyncio
async def test_audit_batches_real_trade_ids_and_late_snapshot_never_regresses(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    original_fill = gw._fill
    original_many = engine.store.put_many
    writes = []

    async def many_fills(req, state, qty, terminal):
        for i in range(100):
            # Exact finite decimals avoid accumulating division-rounding noise.
            piece = D('.001') if i < 99 else qty - state.filled_qty_base
            await original_fill(req, state, piece, i == 99)

    async def counted(records):
        writes.append(len(records))
        await original_many(records)

    gw._fill, engine.store.put_many = many_fills, counted
    try:
        await engine.control(task.task_id, 'start')
        assert (await finish_task(engine, task))['status'] == 'completed'
        for order in task.orders.values():
            stale = order.payload()
            stale['audited'] = False
            engine._queue('orders', task, stale, order.request.client_order_id)
        await engine._audit.join()
        rows = await engine.store.load()
        assert len(rows['fills']) == 200  # Duplicate WS deliveries deduplicate.
        assert all(o['audited'] for o in rows['orders'])
        assert max(writes) >= 100 and len(writes) < 30
        assert all(o.audited for o in task.orders.values())
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_terminal_event_schedules_audit_even_if_hedge_coroutine_has_not_resumed(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '500')
    original_confirm = engine._confirm
    hedge_confirm_wait = asyncio.Event()

    async def interrupted_hedge_confirm(t, order):
        if order.request.side == OrderSide.BUY:
            # The runner sees zero exposure and ends before this continuation.
            await hedge_confirm_wait.wait()
        return await original_confirm(t, order)

    engine._confirm = interrupted_hedge_confirm
    try:
        await engine.control(task.task_id, 'start')
        assert (await finish_task(engine, task))['status'] == 'completed'
        rows = await engine.store.load()
        assert len(rows['orders']) == 2 and len(rows['fills']) == 2
        assert all(o['audited'] for o in rows['orders'])
        assert all(o.audited for o in task.orders.values())
    finally:
        hedge_confirm_wait.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_real_risk_burst_3_batches_zero_rest_under_1s(tmp_path, monkeypatch):
    import time
    from dataclasses import replace
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from test_risk_v2 import coin, frame

    from funding_arb.core.types import now_ms
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )
    from funding_arb.risk.ledger import RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk
    from funding_arb.risk.v2 import Tier

    engine, gw, t, _ = await setup(tmp_path, '3500')
    t.request = t.request.model_copy(
        update={'max_unhedged_usdt': None, 'auto_fit_leverage': True}
    )
    ledger = RiskLedger(tmp_path / 'burst-risk.sqlite3')
    reservations = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)
    engine.risk = risk

    read_calls = 0

    async def slow_rest_frame(*args, **kwargs):
        nonlocal read_calls
        read_calls += 1
        await asyncio.sleep(0.30)  # 300ms OKX REST penalty if called during burst
        ts = now_ms()
        c = replace(
            coin('SOL', '0'),
            perp_lever=D('10'),
            spot_lever=D('10'),
            perp_tiers=(Tier(D('1000'), D('0.01'), D('0.05'), D('20')),),
            margin_tiers=(Tier(D('1000'), D('0.02'), D('0.10'), D('10')),),
            funding_apr=D('-300'),
            borrow_apr=D('5'),
        )
        return (
            replace(
                frame(),
                equity=D('100000'),
                available=D('95000'),
                imr=D('5000'),
                mmr=D('1000'),
                mm=D('100'),
                coins=(c,),
                ts_ms=ts,
                balance_ts=ts,
                borrow_cap=D('50000'),
                book_cap=D('5000'),
                exchange_cap=D('5000'),
                free_cash=D('95000'),
                minimum_usd=D('1'),
                swap_max_size_usd=D('5000'),
                order_size_cap_usd=D('5000'),
            ),
            D('1'),
        )

    monkeypatch.setattr('funding_arb.risk.market_snipe.read_frame', slow_rest_frame)
    gw.get_funding_snapshot = AsyncMock(
        return_value=SimpleNamespace(funding_rate=D('-0.001'), interval_hours=D('2'))
    )

    # Simulate slow HTTP ACK (WS pushes terminal fills early while HTTP POST returns 250ms later)
    orig_place = gw.place_order
    burst_reads_before_first_spot = None
    burst_start_t = None

    async def slow_ack_place(req, **kwargs):
        nonlocal burst_reads_before_first_spot, burst_start_t
        if req.side == OrderSide.SELL and burst_start_t is None:
            burst_reads_before_first_spot = read_calls
            burst_start_t = time.perf_counter()
        state = await orig_place(req, **kwargs)
        await asyncio.sleep(0.25)
        return state

    gw.place_order = slow_ack_place

    auth_latencies_ms = []
    orig_auth = risk.authorize

    async def timed_authorize(*args, **kwargs):
        t0 = time.perf_counter()
        try:
            return await orig_auth(*args, **kwargs)
        finally:
            auth_latencies_ms.append((time.perf_counter() - t0) * 1000.0)

    risk.authorize = timed_authorize

    try:
        await engine.control(t.task_id, 'start')
        snap = await finish_task(engine, t)
        burst_elapsed_s = time.perf_counter() - burst_start_t
        assert snap['status'] == 'completed', snap
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == [
            D('500'),
            D('1000'),
            D('2000'),
        ]
        assert read_calls == 1 and burst_reads_before_first_spot == 1
        assert len(auth_latencies_ms) == 3
        assert max(auth_latencies_ms) < 20.0, f'slow authorize: {auth_latencies_ms}'
        assert burst_elapsed_s < 1.0, f'3-batch burst too slow: {burst_elapsed_s:.3f}s'
        assert gw.spot + gw.perp == 0
        assert ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_real_risk_burst_stops_precisely_at_mm_500_floor(tmp_path, monkeypatch):
    import time
    from dataclasses import replace
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from test_risk_v2 import coin, frame

    from funding_arb.core.types import now_ms
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )
    from funding_arb.risk.ledger import RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk
    from funding_arb.risk.v2 import Tier

    engine, gw, t, _ = await setup(tmp_path, '3500')
    t.request = t.request.model_copy(
        update={'max_unhedged_usdt': None, 'auto_fit_leverage': False}
    )
    ledger = RiskLedger(tmp_path / 'mm-stop-risk.sqlite3')
    reservations = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)
    engine.risk = risk

    # equity=1000, mmr=135 -> MM floor 5.0 allows ~1625 USDT cumulative; 500 + 1000 = 1500 passes, +2000=3500 blocks
    read_calls = 0

    async def limited_frame(*args, **kwargs):
        nonlocal read_calls
        read_calls += 1
        ts = now_ms()
        c = replace(
            coin('SOL', '0'),
            perp_lever=D('10'),
            spot_lever=D('10'),
            perp_tiers=(Tier(D('1000'), D('0.02'), D('0.10'), D('10')),),
            margin_tiers=(Tier(D('1000'), D('0.02'), D('0.10'), D('10')),),
            funding_apr=D('-300'),
            borrow_apr=D('5'),
        )
        return (
            replace(
                frame(),
                equity=D('1000'),
                available=D('900'),
                imr=D('100'),
                mmr=D('135'),
                mm=D('1000') / D('135'),
                coins=(c,),
                ts_ms=ts,
                balance_ts=ts,
                borrow_cap=D('50000'),
                book_cap=D('5000'),
                exchange_cap=D('5000'),
                free_cash=D('900'),
                minimum_usd=D('1'),
                swap_max_size_usd=D('5000'),
                order_size_cap_usd=D('5000'),
            ),
            D('1'),
        )

    monkeypatch.setattr('funding_arb.risk.market_snipe.read_frame', limited_frame)
    gw.get_funding_snapshot = AsyncMock(
        return_value=SimpleNamespace(funding_rate=D('-0.001'), interval_hours=D('2'))
    )

    auth_latencies_ms = []
    orig_auth = risk.authorize

    async def timed_authorize(*args, **kwargs):
        t0 = time.perf_counter()
        try:
            return await orig_auth(*args, **kwargs)
        finally:
            auth_latencies_ms.append((time.perf_counter() - t0) * 1000.0)

    risk.authorize = timed_authorize

    try:
        await engine.control(t.task_id, 'start')
        snap = await finish_task(engine, t)
        assert snap['status'] == 'paused', snap
        assert 'MM' in (snap.get('failure_reason') or snap.get('error') or ''), snap
        assert read_calls == 1
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == [
            D('500'),
            D('1000'),
        ]
        assert max(auth_latencies_ms[:2]) < 20.0
        assert t.spot_notional == D('1500') and t.hedged_notional == D('1500')
        assert gw.spot + gw.perp == 0
        assert ledger.other_reserved_usd() == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_multi_coin_51008_retries_preserve_hot_frames_no_rest_storm(tmp_path, monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from test_risk_v2 import coin, frame

    from funding_arb.core.types import now_ms
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )
    from funding_arb.risk.ledger import RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk
    from funding_arb.risk.v2 import Tier

    ledger = RiskLedger(tmp_path / 'multi-51008.sqlite3')
    reservations = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)

    coins = tuple(
        replace(
            coin(sym, '0'),
            perp_lever=D('10'),
            spot_lever=D('10'),
            perp_tiers=(Tier(D('1000'), D('0.01'), D('0.05'), D('10')),),
            margin_tiers=(Tier(D('1000'), D('0.02'), D('0.10'), D('10')),),
            funding_apr=D('-300'),
            borrow_apr=D('5'),
        )
        for sym in ('BTC', 'ETH', 'SOL')
    )
    read_calls = 0

    async def read_once(*args, **kwargs):
        nonlocal read_calls
        read_calls += 1
        ts = now_ms()
        return (
            replace(
                frame(),
                equity=D('100000'),
                available=D('90000'),
                imr=D('1000'),
                mmr=D('200'),
                mm=D('500'),
                coins=coins,
                ts_ms=ts,
                balance_ts=ts,
                borrow_cap=D('50000'),
                book_cap=D('5000'),
                exchange_cap=D('5000'),
                free_cash=D('90000'),
                minimum_usd=D('1'),
                swap_max_size_usd=D('5000'),
                order_size_cap_usd=D('5000'),
            ),
            D('1'),
        )

    monkeypatch.setattr('funding_arb.risk.market_snipe.read_frame', read_once)

    class Stub:
        def __init__(self, tid: str, ccy: str) -> None:
            self.task_id = tid
            self.ccy = ccy
            self.spot_symbol = f'{ccy}-USDT'
            self.perp_symbol = f'{ccy}-USDT-SWAP'
            self.request = SimpleNamespace(
                target_notional_usdt=D('2000'),
                max_slippage_bps=D('20'),
                auto_fit_leverage=False,
            )
            self.status = 'waiting_inventory'
            self.control = 'run'
            self.spot_notional = D('0')
            self.hedged_notional = D('0')
            self.activity_version = 1
            self.pending = {}
            self.hedge_failed = False
            self.perp_meta = None
            self.ref_price = D('100')
            self.entry_fee_rate = D('0')
            self.rates = {}
            self.acc = SimpleNamespace(
                in_flight_hedge_qty_base=D('0'),
                confirmed_net_exposure_base=D('0'),
            )
            self.gw = SimpleNamespace(
                get_funding_snapshot=AsyncMock(
                    return_value=SimpleNamespace(funding_rate=D('-0.001'), interval_hours=D('2'))
                )
            )

        def set_phase(self, msg: str) -> None:
            self.rates['phase'] = msg

    tasks = [Stub('sn-btc', 'BTC'), Stub('sn-eth', 'ETH'), Stub('sn-sol', 'SOL')]
    for t in tasks:
        risk.acquire_task(t)
        await risk.prepare(t)

    assert read_calls == 3
    rev_initial = ledger.snapshot()['revision']

    # 4 consecutive 51008 unfilled rounds across all 3 coins within warm window -> ZERO extra read_frame!
    for _ in range(4):
        for t in tasks:
            await risk.prepare(t)
            await risk.authorize(t, D('500'), D('0'), D('100'), D('100'))
            await risk.release_unfilled_inflight(t)
        assert ledger.other_reserved_usd() == D('0')

    assert read_calls == 3
    assert ledger.snapshot()['revision'] == rev_initial
    for t in tasks:
        ledger.unlock_executor(t.task_id)


@pytest.mark.asyncio
async def test_sibling_sampling_waits_without_false_waiting_depth(tmp_path):
    import time

    from funding_arb.core.exceptions import StaleMarketDataError

    engine, _, task, risk = await setup(tmp_path, '500')
    task.request = task.request.model_copy(update={'retry_interval_ms': 1000})
    statuses = []
    orig_notify = engine._notify
    unfilled_calls = 0
    wait_entry_calls = 0
    validate_calls = 0
    sampling_owner = None

    def track_notify(t):
        statuses.append(t.status)
        orig_notify(t)

    async def release_unfilled(t):
        nonlocal unfilled_calls
        unfilled_calls += 1

    async def wait_entry(t):
        nonlocal wait_entry_calls
        wait_entry_calls += 1
        while sampling_owner is not None:
            await asyncio.sleep(0.01)

    async def release_sibling():
        nonlocal sampling_owner
        await asyncio.sleep(0.05)
        sampling_owner = None

    releaser = None

    def fake_validate(t, spot, perp):
        nonlocal validate_calls, sampling_owner, releaser
        validate_calls += 1
        if validate_calls == 1:
            sampling_owner = 'sibling-task'
            releaser = asyncio.create_task(release_sibling())
            raise StaleMarketDataError('其他循环任务正在启动采样，等待采样完成后自动继续')

    engine._notify = track_notify
    risk.release_unfilled_inflight = release_unfilled
    risk.wait_entry = wait_entry
    risk.validate_entry = fake_validate
    t0 = time.perf_counter()
    try:
        await engine.control(task.task_id, 'start')
        snap = await finish_task(engine, task)
        elapsed_s = time.perf_counter() - t0
        assert releaser is not None
        await releaser
        assert snap['status'] == 'completed'
        assert task.depth_wait_count == 0
        assert 'waiting_depth' not in statuses
        assert validate_calls >= 2
        assert unfilled_calls >= 1
        assert wait_entry_calls >= 2
        assert elapsed_s < 0.8, f'sibling sampling wait hit retry sleep penalty: {elapsed_s:.3f}s'
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_release_unfilled_and_settled_inflight_resets_ui_reserved_usdt(tmp_path, monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from test_risk_v2 import coin, frame

    from funding_arb.core.types import now_ms
    from funding_arb.risk.global_risk import (
        CapitalReservationManager,
        GlobalCapitalRiskGate,
        GlobalRiskConfig,
    )
    from funding_arb.risk.ledger import RiskLedger
    from funding_arb.risk.market_snipe import MarketSnipeRisk
    from funding_arb.risk.v2 import Tier

    ledger = RiskLedger(tmp_path / 'ui-reset-risk.sqlite3')
    reservations = CapitalReservationManager()
    cfg = GlobalRiskConfig()
    gate = GlobalCapitalRiskGate(
        reservations=reservations, risk_config_provider=lambda: cfg, v2_risk_ledger=ledger
    )
    risk = MarketSnipeRisk(gate=gate, reservations=reservations, risk_config_provider=lambda: cfg)

    async def read_once(*args, **kwargs):
        ts = now_ms()
        c = replace(
            coin('SOL', '0'),
            perp_lever=D('10'),
            spot_lever=D('10'),
            perp_tiers=(Tier(D('1000'), D('0.01'), D('0.05'), D('10')),),
            margin_tiers=(Tier(D('1000'), D('0.02'), D('0.10'), D('10')),),
            funding_apr=D('-300'),
            borrow_apr=D('5'),
        )
        return (
            replace(
                frame(),
                equity=D('100000'),
                available=D('90000'),
                imr=D('1000'),
                mmr=D('200'),
                mm=D('500'),
                coins=(c,),
                ts_ms=ts,
                balance_ts=ts,
                borrow_cap=D('50000'),
                book_cap=D('5000'),
                exchange_cap=D('5000'),
                free_cash=D('90000'),
                minimum_usd=D('1'),
                swap_max_size_usd=D('5000'),
                order_size_cap_usd=D('5000'),
            ),
            D('1'),
        )

    monkeypatch.setattr('funding_arb.risk.market_snipe.read_frame', read_once)

    task = SimpleNamespace(
        task_id='sn-ui-reset',
        ccy='SOL',
        spot_symbol='SOL-USDT',
        perp_symbol='SOL-USDT-SWAP',
        request=SimpleNamespace(
            target_notional_usdt=D('2000'),
            max_slippage_bps=D('20'),
            auto_fit_leverage=False,
        ),
        status='waiting_inventory',
        control='run',
        spot_notional=D('0'),
        hedged_notional=D('0'),
        activity_version=1,
        pending={},
        hedge_failed=False,
        perp_meta=None,
        ref_price=D('100'),
        entry_fee_rate=D('0'),
        rates={},
        acc=SimpleNamespace(
            in_flight_hedge_qty_base=D('0'),
            confirmed_net_exposure_base=D('0'),
        ),
        gw=SimpleNamespace(
            get_funding_snapshot=AsyncMock(
                return_value=SimpleNamespace(funding_rate=D('-0.001'), interval_hours=D('2'))
            )
        ),
        set_phase=lambda msg: None,
    )

    risk.acquire_task(task)
    await risk.prepare(task)
    await risk.authorize(task, D('500'), D('0'), D('100'), D('100'))
    assert task.rates['inflight_reserved_usdt'] == '500'
    rev_before = ledger.snapshot()['revision']

    await risk.release_unfilled_inflight(task)
    assert task.rates['inflight_reserved_usdt'] == '0'
    assert ledger.snapshot()['revision'] == rev_before
    assert ledger.other_reserved_usd() == D('0')

    await risk.authorize(task, D('500'), D('0'), D('100'), D('100'))
    assert task.rates['inflight_reserved_usdt'] == '500'

    await risk.release_inflight(task, positions_changed=True)
    assert task.rates['inflight_reserved_usdt'] == '0'
    assert ledger.other_reserved_usd() == D('0')
    ledger.unlock_executor(task.task_id)
