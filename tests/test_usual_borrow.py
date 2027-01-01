"""The usual borrow rate is read in the background, so no entry ever waits for it."""
import asyncio
from decimal import Decimal as D
from types import SimpleNamespace

import pytest

from funding_arb.risk import usual_borrow
from funding_arb.risk.usual_borrow import UsualBorrow


@pytest.fixture
def clock(monkeypatch):
    now = {"t": 1000.0}
    monkeypatch.setattr(usual_borrow, "time", SimpleNamespace(monotonic=lambda: now["t"]))
    return now


def gateway(answers):
    calls = []

    async def history(ccy):
        calls.append(ccy)
        answer = answers[min(len(calls), len(answers)) - 1]
        if isinstance(answer, Exception):
            raise answer
        return answer

    return SimpleNamespace(get_borrow_rate_history=history), calls


async def settle(usual):
    await asyncio.gather(*usual._jobs.values())
    await asyncio.sleep(0)


@pytest.mark.asyncio
async def test_the_median_ignores_one_cheap_hour_and_one_read_serves_many_checks(clock):
    usual, (gw, calls) = UsualBorrow(), gateway([[D(64), *[D(305)] * 24], [D(70)] * 25])
    assert usual.get(gw, "ENJ") is None and usual.get(gw, "ENJ") is None
    await settle(usual)
    assert [usual.get(gw, "ENJ") for _ in range(50)] == [D(305)] * 50 and calls == ["ENJ"]
    clock["t"] += usual_borrow.RENEW_SEC
    assert usual.get(gw, "ENJ") == 305  # The old value serves while the new one is read.
    await settle(usual)
    assert usual.get(gw, "ENJ") == 70 and len(calls) == 2
    assert usual.get(gw, "ME") is None  # Each coin has its own record.
    await settle(usual)


@pytest.mark.asyncio
async def test_a_failed_read_keeps_the_last_value_for_some_hours(clock):
    usual, (gw, calls) = UsualBorrow(), gateway([[D(200)] * 25, RuntimeError("down")])
    usual.get(gw, "ENJ")
    await settle(usual)
    clock["t"] += usual_borrow.RENEW_SEC
    for _ in range(3):
        assert usual.get(gw, "ENJ") == 200
        await settle(usual)
    assert len(calls) == 2  # No storm of retries.
    clock["t"] += usual_borrow.RETRY_SEC
    usual.get(gw, "ENJ")
    await settle(usual)
    assert len(calls) == 3
    clock["t"] += usual_borrow.MAX_AGE_SEC
    assert usual.get(gw, "ENJ") is None
    await settle(usual)


@pytest.mark.asyncio
async def test_a_coin_without_a_record_counts_as_zero(clock):
    usual, (gw, _) = UsualBorrow(), gateway([[]])
    usual.get(gw, "NEW")
    await settle(usual)
    assert usual.get(gw, "NEW") == 0


@pytest.mark.asyncio
async def test_only_the_first_read_is_waited_for_and_not_for_long(monkeypatch):
    monkeypatch.setattr(usual_borrow, "FIRST_WAIT_SEC", 0.05)
    answered = asyncio.Event()

    async def history(ccy):
        await answered.wait()
        return [D(90)]

    usual, gw = UsualBorrow(), SimpleNamespace(get_borrow_rate_history=history)
    async with asyncio.timeout(1):
        await usual.ready(gw, "ENJ")
    assert usual.get(gw, "ENJ") is None
    answered.set()
    await usual.ready(gw, "ENJ")
    assert usual.get(gw, "ENJ") == 90
    answered.clear()
    monkeypatch.setattr(usual_borrow, "FIRST_WAIT_SEC", 60)
    usual._next_read.clear()
    async with asyncio.timeout(1):
        await usual.ready(gw, "ENJ")  # A renewal is under way, but a value is known.
    answered.set()
    await settle(usual)
