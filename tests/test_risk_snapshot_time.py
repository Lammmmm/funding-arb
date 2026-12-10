"""Time diagnostics distinguish stale market data from a clock ahead of the host."""

from dataclasses import replace
from decimal import Decimal

import pytest
from test_risk_v2 import evaluate, frame


@pytest.mark.parametrize('age,expected', [
    (20001, '风控快照已过期'), (-50, '风控快照时间领先本机 50 毫秒'),
    (0, None), (20000, None),
])
def test_snapshot_time_reason_preserves_twenty_second_guard(age, expected):
    snapshot = frame()
    now = snapshot.ts_ms
    result = evaluate(replace(snapshot, ts_ms=now-age)).report(Decimal('0'), now)
    time_reasons = [r for r in result['reasons'] if '风控快照' in r]
    if expected:
        assert len(time_reasons) == 1 and expected in time_reasons[0]
    else:
        assert not time_reasons
