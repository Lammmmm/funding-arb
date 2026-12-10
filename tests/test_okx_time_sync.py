"""Clock skew, refresh, concurrency and safe request replay regressions."""

import asyncio
import json
import time
from datetime import datetime
from unittest.mock import AsyncMock

import httpx
import pytest

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import GatewayError, NetworkTransientError
from funding_arb.gateways.okx.clock import OkxServerClock
from funding_arb.gateways.okx.http_client import OkxHttpClient, sign_okx_request
from funding_arb.gateways.okx.ws_manager import OkxWsManager

CREDS = ExchangeCredentials('test', 'secret', 'passphrase', simulated=False)


def envelope(data=None, code='0', msg=''):
    return httpx.Response(200, json={'code': code, 'msg': msg, 'data': data or []})


def signed_ms(request):
    return int(datetime.fromisoformat(request.headers['OK-ACCESS-TIMESTAMP'].replace('Z', '+00:00')).timestamp() * 1000)


def test_clock_midpoint_monotonic_anchor_and_both_formats(monkeypatch):
    mono = [1000]
    wall = [1796900000000]
    monkeypatch.setattr(time, 'monotonic_ns', lambda: mono[0] * 1000000)
    monkeypatch.setattr(time, 'time_ns', lambda: wall[0] * 1000000)
    clock = OkxServerClock()
    clock.update(wall[0] + 60000, 900, 1000)
    assert clock.offset_ms == 60050
    assert clock.rtt_ms == 100
    baseline = clock.now_ms()
    wall[0] -= 3600000
    mono[0] += 1234
    assert clock.now_ms() == baseline + 1234
    assert clock.ws_timestamp() == str(clock.now_ms() // 1000)
    assert clock.iso_timestamp().endswith('.284Z')


def test_first_auth_sync_shared_by_concurrent_requests_and_signature():
    seen = []
    server = time.time_ns() // 1000000 + 90000

    async def handler(req):
        seen.append(req)
        if req.url.path.endswith('/time'):
            assert 'OK-ACCESS-SIGN' not in req.headers
            assert '_' in req.url.params
            await asyncio.sleep(0.01)
            return envelope([{'ts': str(server)}])
        assert abs(signed_ms(req) - server) < 1000
        ts = req.headers['OK-ACCESS-TIMESTAMP']
        assert req.headers['OK-ACCESS-SIGN'] == sign_okx_request(
            ts, req.method, req.url.raw_path.decode(), req.content.decode(), 'secret',
        )
        return envelope([{'ok': True}])

    async def run():
        client = OkxHttpClient(CREDS, transport=httpx.MockTransport(handler))
        try:
            await asyncio.gather(*(client.get('/api/v5/account/balance', auth=True) for _ in range(8)))
            await client.post('/api/v5/trade/order', body={'sz': '1'})
        finally:
            await client.close()
    asyncio.run(run())
    assert sum(r.url.path.endswith('/time') for r in seen) == 1
    assert len(seen) == 10


@pytest.mark.parametrize('code,status', [('50102', 200), ('50112', 401)])
def test_explicit_timestamp_rejection_resyncs_once_and_preserves_body(code, status):
    syncs, orders = [], []
    server = time.time_ns() // 1000000

    def handler(req):
        if req.url.path.endswith('/time'):
            syncs.append(req)
            return envelope([{'ts': str(server + len(syncs) * 60000)}])
        orders.append(req)
        if len(orders) == 1:
            return httpx.Response(status, json={'code': code, 'msg': 'Timestamp request expired'})
        return envelope([{'ordId': '123'}])

    async def run():
        client = OkxHttpClient(CREDS, transport=httpx.MockTransport(handler))
        guard = []
        try:
            assert await client.post('/api/v5/trade/order', body={'clOrdId': 'same-id'},
                                     before_send=lambda: guard.append(1)) == [{'ordId': '123'}]
            assert len(guard) == 2
        finally:
            await client.close()
    asyncio.run(run())
    assert len(syncs) == len(orders) == 2
    assert orders[0].content == orders[1].content
    assert signed_ms(orders[1]) - signed_ms(orders[0]) >= 59000


def test_repeated_timestamp_rejection_is_bounded():
    calls = []

    def handler(req):
        calls.append(req.url.path)
        if req.url.path.endswith('/time'):
            return envelope([{'ts': str(time.time_ns() // 1000000)}])
        return envelope(code='50102')

    async def run():
        client = OkxHttpClient(CREDS, transport=httpx.MockTransport(handler))
        try:
            with pytest.raises(GatewayError) as exc:
                await client.post('/api/v5/trade/order', body={'sz': '1'})
            assert exc.value.code == '50102'
        finally:
            await client.close()
    asyncio.run(run())
    assert calls.count('/api/v5/trade/order') == 2
    assert calls.count('/api/v5/public/time') == 2


@pytest.mark.parametrize('failure', ['timeout', 'server', 'batch'])
def test_uncertain_write_or_batch_item_is_never_replayed(failure):
    writes = []

    def handler(req):
        if req.url.path.endswith('/time'):
            return envelope([{'ts': str(time.time_ns() // 1000000)}])
        writes.append(req)
        if failure == 'timeout':
            raise httpx.ReadTimeout('timeout')
        if failure == 'server':
            return httpx.Response(503)
        return envelope([{'sCode': '0', 'ordId': 'already-executed'}, {'sCode': '50102'}], code='1')

    async def run():
        client = OkxHttpClient(CREDS, transport=httpx.MockTransport(handler))
        try:
            with pytest.raises(GatewayError):
                await client.post('/api/v5/trade/batch-orders', body=[{'sz': '1'}, {'sz': '2'}])
        finally:
            await client.close()
    asyncio.run(run())
    assert len(writes) == 1


@pytest.mark.parametrize('bad_time', [[], [{'ts': 'bad'}], [{'ts': '-1'}]])
def test_failed_initial_sync_blocks_private_write(bad_time):
    calls = []

    def handler(req):
        calls.append(req.url.path)
        return envelope(bad_time)

    async def run():
        client = OkxHttpClient(CREDS, transport=httpx.MockTransport(handler))
        try:
            with pytest.raises(NetworkTransientError) as exc:
                await client.post('/api/v5/trade/order', body={'sz': '1'})
            assert not exc.value.outcome_unknown
        finally:
            await client.close()
    asyncio.run(run())
    assert calls == ['/api/v5/public/time']


def test_periodic_refresh_after_rate_limit_wait_and_paused_retry_guard():
    async def run():
        syncs = []
        posts = []
        monotonic = [100000]

        def handler(req):
            if req.url.path.endswith('/time'):
                syncs.append(1)
                return envelope([{'ts': str(time.time_ns() // 1000000 + len(syncs)*1000)}])
            posts.append(req)
            return envelope(code='50102') if len(posts) == 1 else envelope()

        client = OkxHttpClient(CREDS, transport=httpx.MockTransport(handler))
        client.clock.monotonic_ms = lambda: monotonic[0]
        try:
            await client.sync_time()
            await client.sync_time()
            assert len(syncs) == 1
            monotonic[0] += 60001
            await client.sync_time()
            assert len(syncs) == 2
            guard_calls = []

            def guard():
                guard_calls.append(1)
                if len(guard_calls) == 2:
                    raise RuntimeError('paused during resync')
            with pytest.raises(RuntimeError, match='paused'):
                await client.post('/api/v5/trade/order', body={'sz': '1'}, before_send=guard)
            assert len(posts) == 1
        finally:
            await client.close()
    asyncio.run(run())


def test_ws_login_uses_shared_clock_and_syncs_on_every_reconnect():
    async def run():
        clock = OkxServerClock()
        ms = clock.monotonic_ms()
        clock.update(time.time_ns() // 1000000 + 120000, ms, ms)
        sync = AsyncMock()
        manager = OkxWsManager(CREDS, AsyncEventBus(), timestamp_provider=clock.ws_timestamp, sync_time=sync)
        manager._running = True
        ws = AsyncMock()
        ws.recv.return_value = json.dumps({'event': 'login', 'code': '0'})
        await manager._authenticate_private(ws)
        await manager._authenticate_private(ws)
        assert sync.await_count == 2
        payload = json.loads(ws.send.call_args.args[0])['args'][0]
        assert payload['timestamp'] == clock.ws_timestamp()
        assert payload['sign'] == sign_okx_request(payload['timestamp'], 'GET', '/users/self/verify', '', 'secret')
    asyncio.run(run())
