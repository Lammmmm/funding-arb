"""Execution latency regressions, using fake exchange evidence and real SQLite only."""

import asyncio
from decimal import Decimal as D

import pytest

from funding_arb.core.enums import InstrumentType, OrderSide
from funding_arb.core.exceptions import NetworkTransientError
from funding_arb.gateways.okx.rate_limiter import (
    OkxRateLimiter, RateLimitRule, classify_okx_endpoint_bucket,
)
from test_market_snipe import busy_ticker, finish_task, past_funding, setup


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
        async with asyncio.timeout(6):
            while t.status != 'waiting_margin':
                await asyncio.sleep(0.005)
        # About 32 U more would fit. That is not worth an order, so it waits for a higher MM.
        assert '到 MM 500% 只放得下约 32 U' in t.error and t.control == 'run', t.error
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
                min_net_apr_pct=D('0'), refuse_low_grades=False,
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
            self.entry_slippage_bps = D('20')
            self.refit_leverage = False
            self.rates = {}
            self.acc = SimpleNamespace(
                in_flight_hedge_qty_base=D('0'),
                confirmed_net_exposure_base=D('0'),
                gross_maker_filled_base=D('0'),
                gross_taker_filled_base=D('0'),
            )
            self.gw = SimpleNamespace(
                get_borrow_rate_history=AsyncMock(return_value=[]),
                get_funding_rate_history=past_funding,
                get_ticker=busy_ticker,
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
            min_net_apr_pct=D('0'), refuse_low_grades=False,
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
        entry_slippage_bps=D('20'),
        refit_leverage=False,
        rates={},
        acc=SimpleNamespace(
            in_flight_hedge_qty_base=D('0'),
            confirmed_net_exposure_base=D('0'),
            gross_maker_filled_base=D('0'),
            gross_taker_filled_base=D('0'),
        ),
        gw=SimpleNamespace(
            get_borrow_rate_history=AsyncMock(return_value=[]),
            get_funding_rate_history=past_funding,
            get_ticker=busy_ticker,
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


async def real_pipeline(tmp_path, monkeypatch, target='7500'):
    """Actual app blocked-provider closures, V2 adapter and two real SQLite stores.

    Only the exchange is simulated: read_frame parses full endpoint fixtures;
    OrderState/FillEvent carry native IDs and update both exchange positions.
    """
    from types import SimpleNamespace
    from test_market_snipe import FakeGateway
    from test_okx_v2_non_margin_coin import _gateway
    from funding_arb.config.loader import ExchangeCredentials
    from funding_arb.core.enums import Environment, VenueId
    from funding_arb.core.types import now_ms
    from funding_arb.execution.market_snipe import MarketSnipeRequest
    from funding_arb.risk.v2 import RiskPolicy
    from funding_arb.server.app import create_app

    app = create_app(
        venues=[VenueId.OKX], server_envs={VenueId.OKX: Environment.LIVE},
        db_path=tmp_path / 'app.sqlite', dashboard_token='offline-test',
        credentials_provider=lambda: ExchangeCredentials('', '', '', simulated=False),
    )
    rt = app.state.runtimes[VenueId.OKX]
    engine = rt.market_snipe
    engine.alert = engine.on_change = None
    engine.confirmation_timeout_ms = 2000
    engine.risk.ledger.save(RiskPolicy(concentration_pct=100))
    gw = FakeGateway()
    calls = []
    # The wrapper records each request exactly once; the reused raw fixture
    # has its own internal call list.
    raw = _gateway(['SOL'], []).http.get

    async def get(path, params=None, auth=False):
        params = params or {}
        p = path.removeprefix('/api/v5/')
        calls.append((p, dict(params)))
        if p == 'account/interest-limits':
            return [{'records': [{'ccy': 'SOL', 'rate': '0.000001',
                                  'loanQuota': '100000', 'usedLmt': '0',
                                  'surplusLmt': '100000'}]}]
        if p == 'account/leverage-info':
            return [{'lever': '10'}]
        if p == 'public/position-tiers':
            return [{'tier': '1', 'minSz': '0', 'maxSz': '1000000',
                     'mmr': '0.02', 'imr': '0.1', 'maxLever': '10'}]
        rows = await raw(path, params, auth)
        for row in rows:
            if 'ts' in row:
                row['ts'] = str(now_ms())
            if p == 'account/balance':
                row.update(uTime=str(now_ms()), adjEq='100000', availEq='100000')
                row['details'][0].update(cashBal='100000', availBal='100000')
            if p == 'market/index-tickers' and params['instId'] != 'USDT-USD':
                row['idxPx'] = '100'
            if p == 'public/mark-price':
                row['markPx'] = '100'
            if p == 'public/discount-rate-interest-free-quota':
                row['ccy'] = 'SOL'
            if p == 'public/instruments' and params.get('instType') == 'SWAP':
                row['ctValCcy'] = 'SOL'
            if p == 'public/funding-rate':
                row['fundingRate'] = '-0.001'
        return rows

    gw.http = SimpleNamespace(get=get)

    async def funding(*args):
        return SimpleNamespace(funding_rate=D('-0.001'), interval_hours=D('8'))

    gw.get_funding_snapshot = funding

    async def provider():
        return gw

    engine.gateway_provider = provider
    await engine.initialize()
    snap = await engine.create(MarketSnipeRequest(
        ccy='SOL', target_notional_usdt=D(target), auto_fit_leverage=False,
    ))
    return engine, gw, engine.tasks[snap['task_id']], calls


def add_rejected_history(task, count):
    import hashlib
    from dataclasses import replace
    from funding_arb.core.enums import OrderType, VenueId
    from funding_arb.core.types import OrderRequest
    from funding_arb.execution.market_snipe import MarketOrder
    req = OrderRequest('old', VenueId.OKX, task.spot_symbol, InstrumentType.MARGIN,
                       OrderSide.SELL, OrderType.MARKET, D('5'))
    prefix = 'ms' + hashlib.sha256(task.task_id.encode()).hexdigest()[:18] + 's'
    for n in range(count):
        order = MarketOrder(task.task_id, replace(req, client_order_id=f'{prefix}{n + 1:x}'),
                            D('500'), unknown=False, rejected=True)
        task.orders[order.request.client_order_id] = order
    task.sequence = max(task.sequence, count)
    if hasattr(task, 'rebuild_order_indexes'):
        task.rebuild_order_indexes()


@pytest.mark.asyncio
@pytest.mark.parametrize('history_count', [0, 150000, 500000])
async def test_production_blocked_chain_large_history_burst(tmp_path, monkeypatch, history_count):
    import gc
    import time
    from funding_arb.execution.market_snipe import MarketTask, MarketSnipeRequest
    gc.collect()
    engine, gw, task, calls = await real_pipeline(tmp_path, monkeypatch)
    old = MarketTask(MarketSnipeRequest(ccy='ETH', target_notional_usdt=D('500')))
    old.status = 'stopped'
    # Total history spans an inactive and a running task; avoid duplicating a
    # million heavyweight order objects on small CI/VPS machines.
    add_rejected_history(old, history_count // 2)
    engine.tasks[old.task_id] = old
    add_rejected_history(task, history_count - history_count // 2)
    if history_count == 150000:
        # Include the production-sized SQLite table and its real primary-key
        # index, not just an in-memory historical dictionary.
        for historical in (old, task):
            await engine.store.put('tasks', historical.task_id, historical.payload())
            rows = []
            for cid, order in historical.orders.items():
                rows.append(('orders', historical.task_id, order.payload(), cid))
                if len(rows) == 512:
                    await engine.store.put_many(rows)
                    rows.clear()
            if rows:
                await engine.store.put_many(rows)
    original_place = gw.place_order
    first_reads = None
    wire = []

    async def place(req, **kwargs):
        nonlocal first_reads
        if req.side == OrderSide.SELL:
            if first_reads is None:
                first_reads = len(calls)
            wire.append(time.monotonic_ns())
        return await original_place(req, **kwargs)

    gw.place_order = place
    try:
        await engine.control(task.task_id, 'start')
        snap = await finish_task(engine, task)
        assert snap['status'] == 'completed', snap
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == list(map(D, [500, 1000, 2000, 4000]))
        # Complete real read_frame runs only before the burst, not per batch.
        assert len(calls) == first_reads
        assert any(path.endswith('account/balance') for path, _ in calls)
        assert wire[-1] - wire[0] < 1_000_000_000
        entries = [o for o in task.orders.values() if not o.rejected and o.request.side == OrderSide.SELL]
        assert max(o.timings['burst_gap_ms'] for o in entries[1:]) < 50
        assert all(o.audited for o in entries)
        assert gw.spot + gw.perp == 0
        assert not engine.reconcile_blocked and not task.pending
        assert task.successes == 4
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize('interval_ms, misses', [(100, 100), (1000, 100)])
async def test_actual_inventory_deadlines_with_real_risk_and_sqlite(tmp_path, monkeypatch, interval_ms, misses):
    import time
    from funding_arb.core.exceptions import GatewayError
    engine, gw, task, calls = await real_pipeline(tmp_path, monkeypatch, '500')
    task.request = task.request.model_copy(update={'retry_interval_ms': interval_ms})
    gw.fail_spot_at = {n: GatewayError("platform's loan quota is insufficient", code='51008')
                       for n in range(1, misses + 1)}
    original = gw.place_order
    wire = []

    async def place(req, **kwargs):
        if req.side == OrderSide.SELL:
            wire.append(time.monotonic_ns())
        return await original(req, **kwargs)

    gw.place_order = place
    try:
        await engine.control(task.task_id, 'start')
        await asyncio.wait_for(task.runner, misses * interval_ms / 1000 + 30)
        assert task.status == 'completed', task.snapshot()
        intervals = [(b - a) / 1_000_000 for a, b in zip(wire, wire[1:])]
        assert len(intervals) == misses
        assert min(intervals) >= interval_ms - 1
        assert sorted(intervals)[len(intervals) // 2] < interval_ms + 30
        assert max(intervals) < interval_ms + 300
        assert len({r.client_order_id for r in gw.requests}) == len(gw.requests)
        assert all(r.market_quote_notional_usdt == 500 for r in gw.requests if r.side == OrderSide.SELL)
        balance_reads = sum(path.endswith('account/balance') for path, _ in calls)
        assert balance_reads >= (4 if interval_ms == 1000 else 2)
        assert balance_reads < 30  # Crosses 15s refreshes without a request storm.
        assert engine.risk.ledger.other_reserved_usd() == 0
        assert not task.pending and gw.spot + gw.perp == 0
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_ws_terminal_during_slow_rest_lookup_advances_immediately(tmp_path):
    engine, gw, task, _ = await setup(tmp_path, '1500')
    gw.hold_spot.clear()
    lookup_started, lookup_cancelled = asyncio.Event(), asyncio.Event()

    async def slow_lookup(*args, **kwargs):
        lookup_started.set()
        try:
            await asyncio.sleep(10)
        finally:
            lookup_cancelled.set()

    gw.get_order = slow_lookup
    try:
        await engine.control(task.task_id, 'start')
        await asyncio.wait_for(lookup_started.wait(), 1)
        gw.hold_spot.set()
        await asyncio.wait_for(task.runner, .5)
        assert task.status == 'completed' and lookup_cancelled.is_set()
        assert task.successes == 2 and not task.pending
    finally:
        gw.hold_spot.set()
        await engine.shutdown()


@pytest.mark.asyncio
async def test_depth_event_resumes_burst_without_inventory_sleep(tmp_path):
    import time
    from dataclasses import replace
    from funding_arb.core.types import OrderBookSnapshot, now_ms
    engine, gw, task, _ = await setup(tmp_path, '1500')
    task.request = task.request.model_copy(update={'retry_interval_ms': 1000})
    cached = gw.get_cached_orderbook
    ready = False

    def book(*args, **kwargs):
        b = cached(*args, **kwargs)
        return replace(b, ts_ms=now_ms() - 5000) if (
            args[1] == InstrumentType.MARGIN and task.successes and not ready
        ) else b

    gw.get_cached_orderbook = book
    try:
        await engine.control(task.task_id, 'start')
        async with asyncio.timeout(2):
            while task.status != 'waiting_depth':
                await asyncio.sleep(.001)
        assert task.next_batch == 1000
        started = time.monotonic_ns()
        ready = True
        fresh = cached(task.spot_symbol, InstrumentType.MARGIN)
        assert isinstance(fresh, OrderBookSnapshot)
        await gw.event_bus.publish(fresh)
        await asyncio.wait_for(task.runner, .4)
        assert (time.monotonic_ns() - started) / 1_000_000 < 250
        assert task.status == 'completed'
        assert [r.market_quote_notional_usdt for r in gw.requests if r.side == OrderSide.SELL] == [500, 1000]
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_order_indexes_track_unknown_rejection_audit_and_duplicate_terminal(tmp_path):
    from dataclasses import replace
    from funding_arb.core.enums import OrderStatus, OrderType, VenueId
    from funding_arb.core.types import OrderRequest, OrderState
    from funding_arb.execution.market_snipe import MarketOrder
    engine, _, task, _ = await setup(tmp_path)
    req = OrderRequest('ms' + '0' * 18 + 's1', VenueId.OKX, task.spot_symbol,
                       InstrumentType.MARGIN, OrderSide.SELL, OrderType.MARKET, D(5))
    order = MarketOrder(task.task_id, req, D(500))
    task.track_order(order)
    task.status = 'stopped'
    try:
        assert task.pending == [order] and engine.reconcile_blocked
        order.unknown, order.rejected = False, True
        assert not task.pending and not task.unaudited and not engine.reconcile_blocked
        order.rejected, order.unknown = False, True
        assert task.pending == [order] and engine.reconcile_blocked
        state = OrderState(req.client_order_id, 'native1', req.venue, req.symbol,
                           req.inst_type, req.side, req.order_type, None, D(5),
                           filled_qty_base=D(5), avg_fill_price=D(100), status=OrderStatus.FILLED)
        engine._account_order(task, order, state)
        engine._account_order(task, order, replace(state))
        assert task.successes == 1 and not task.pending and task.unaudited == [order]
        order.audited = True
        assert not task.unaudited
        task.rebuild_order_indexes()
        assert task.successes == 1 and not task.pending
    finally:
        # No exchange was involved; prevent a fake audit fetch in this unit case.
        while not engine._audit.empty():
            engine._audit.get_nowait()
            engine._audit.task_done()
        await engine.shutdown()


def test_filled_history_snapshot_and_hedge_lock_use_incremental_totals():
    from funding_arb.core.enums import LegRole, LegType, OrderStatus, OrderType, VenueId
    from funding_arb.core.types import FillEvent, OrderRequest, OrderState
    from funding_arb.execution.market_snipe import MarketOrder, MarketTask, MarketSnipeRequest

    class NoScan(dict):
        def values(self):
            raise AssertionError('Historical values scanned on live path')

        def items(self):
            raise AssertionError('Historical items scanned on live path')

    task = MarketTask(MarketSnipeRequest(ccy='SOL', target_notional_usdt=D('50000')))
    for n in range(2000):
        cid = f'hedge{n}'
        state = OrderState(cid, f'ex{n}', VenueId.OKX, task.perp_symbol,
                           InstrumentType.PERP, OrderSide.BUY, OrderType.MARKET,
                           None, D('.1'), filled_qty_base=D('.1'),
                           avg_fill_price=D(100), status=OrderStatus.FILLED)
        task.acc.apply_order_snapshot(state, leg_type=LegType.PERP, leg_role=LegRole.TAKER)
        req = OrderRequest(cid, VenueId.OKX, task.perp_symbol, InstrumentType.PERP,
                           OrderSide.BUY, OrderType.MARKET, D('.1'))
        task.track_order(MarketOrder(task.task_id, req, D(0), state=state,
                                     unknown=False, audited=True))
    task.orders = NoScan(task.orders)
    task.acc._orders = NoScan(task.acc._orders)
    assert task.snapshot()['perp_filled_base'] == '200.0'
    assert task.acc.taker_filled_notional_usdt == D(20000)
    task.acc.lock_in_flight_hedge('hedge1999', D('.2'))
    assert task.acc.in_flight_hedge_qty_base == D('.1')
    fill = FillEvent('native-fill', 'hedge1999', 'ex1999', VenueId.OKX,
                     task.perp_symbol, InstrumentType.PERP, LegType.PERP, LegRole.TAKER,
                     OrderSide.BUY, D(99), D('.1'), D('.001'), 'SOL', False)
    assert task.acc.record_fill(fill)
    assert not task.acc.record_fill(fill)
    # Native evidence replaces, rather than adds to, the prior REST watermark.
    assert task.acc.gross_taker_filled_base == D(200)
    assert task.acc.taker_filled_notional_usdt == D('19999.9')
    assert task.acc.total_fees_by_ccy == {'SOL': D('.001')}
    assert task.acc.confirmed_net_exposure_base == D('199.999')


@pytest.mark.asyncio
async def test_frequent_thin_book_events_reuse_recent_deep_rest(tmp_path):
    from dataclasses import replace
    from funding_arb.core.types import PriceLevel
    from funding_arb.execution.market_snipe import InsufficientDepth
    engine, gw, task, _ = await setup(tmp_path, '500')
    await engine._prepare(task)
    original = gw.get_cached_orderbook
    reads = []

    def thin(*args, **kwargs):
        book = original(*args, **kwargs)
        return replace(book, bids=(PriceLevel(D(100), D('.01')),),
                       asks=(PriceLevel(D(100), D('.01')),))

    async def deep(*args, **kwargs):
        reads.append(args[0])
        return thin(*args, **kwargs)

    gw.get_cached_orderbook, gw.get_orderbook = thin, deep
    try:
        for _ in range(30):
            await gw.event_bus.publish(thin(task.spot_symbol, InstrumentType.MARGIN))
            with pytest.raises(InsufficientDepth):
                await engine._liquid_books(task, budget=D(500))
        assert reads == [task.spot_symbol, task.perp_symbol]
        # Fresh sufficient WS depth remains usable immediately, despite the
        # short REST coalescing window for insufficient deep snapshots.
        gw.get_cached_orderbook = original
        await engine._liquid_books(task, budget=D(500))
        assert len(reads) == 2
    finally:
        await engine.shutdown()


@pytest.mark.asyncio
async def test_idle_account_refresh_is_prepared_inside_inventory_window(tmp_path, monkeypatch):
    from dataclasses import replace
    from funding_arb.core.types import now_ms
    engine, gw, task, calls = await real_pipeline(tmp_path, monkeypatch, '500')
    risk = engine.risk
    risk.acquire_task(task)
    try:
        await engine._prepare(task)
        await risk.prepare(task)
        f, usd, baseline, _, rev = risk._frames[task.task_id]
        old_stamp = now_ms() - 14500
        risk._frames[task.task_id] = (
            replace(f, ts_ms=old_stamp, balance_ts=old_stamp),
            usd, baseline, old_stamp, rev,
        )
        reads = len(calls)
        await risk.prepare_retry(task, 1000)
        assert len(calls) > reads
        assert now_ms() - risk._frames[task.task_id][0].ts_ms < 1000
        assert not gw.requests and not task.pending
        reads = len(calls)
        await risk.prepare(task)
        assert len(calls) == reads
        # A settled-frame baseline cannot be refreshed across actual burst fills.
        task.acc._maker_filled_notional_usdt = D(500)
        await risk.prepare_retry(task, 20000)
        assert len(calls) == reads
    finally:
        risk.ledger.unlock_executor(task.task_id)
        await engine.shutdown()
