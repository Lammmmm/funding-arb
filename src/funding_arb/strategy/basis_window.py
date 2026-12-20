"""Conditional signed spread changes from completed settlement windows only."""

from decimal import Decimal as D

from funding_arb.core.enums import ArbDirection

HOUR = 3_600_000
BAR = HOUR // 4
DAY = 24 * HOUR
LOOKBACK = 60 * DAY
WINDOW = 7 * DAY // BAR
MIN_SAMPLES = 20


def timing(pair: dict, now: int) -> tuple[int, int, int]:
    cut = now // BAR * BAR
    settle = pair.get("next_funding_ts_ms") or 0
    interval = D(pair.get("interval_hours") or "0") * HOUR
    if not (0 < settle - now <= interval <= DAY) or settle % BAR or interval % BAR:
        raise ValueError("等待有效结算时间")
    return cut, settle, int(interval)


def quantile(values, percentile):
    i, remainder = divmod((len(values) - 1) * percentile, 100)
    if not remainder:
        return values[i]
    return values[i] + (values[i + 1] - values[i]) * remainder / 100


def _bucket(rates, ts):
    if ts not in rates:
        return None
    previous = [rates.get(ts - k * BAR) for k in range(1, WINDOW + 1)]
    if None in previous:
        return None
    return D(sum(v <= rates[ts] for v in previous)) * 100 / WINDOW


def calibrate(spot, perp, settlements, direction, cut, settle, interval):
    """Candle keys are close times. Every historical rank excludes its own bar."""
    sign = 1 if direction == ArbDirection.NEGATIVE else -1
    spread = {
        t: perp[t] - spot[t]
        for t in spot.keys() & perp.keys()
        if t <= cut and spot[t] > 0 and perp[t] > 0
    }
    if cut not in spread:
        raise ValueError("等待最新双腿收盘价")
    raw = {t: v / spot[t] for t, v in spread.items()}
    smooth = {
        t: (raw[t] + raw[t - BAR] + raw[t - 2 * BAR] + raw[t - 3 * BAR]) / 4
        for t in raw
        if t - BAR in raw and t - 2 * BAR in raw and t - 3 * BAR in raw
    }
    times = sorted({t for t in settlements if t <= cut})
    if not times or times[-1] != settle - interval:
        raise ValueError("等待结算周期核实")
    changes = {}
    for prev, t in zip(times, times[1:], strict=False):
        if t <= cut - LOOKBACK or t - prev != interval or t + BAR > cut:
            continue
        start = t - (settle - cut)
        if start in spread and t + BAR in spread:
            changes[start] = sign * (spread[t + BAR] - spread[start]) / spot[start]
    result = {}
    for name, rates in (("smooth", smooth), ("raw", raw)):
        rank = _bucket(rates, cut)
        if rank is None:
            raise ValueError("近 7 天基差数据不完整")
        bucket = min(rank // 25, 3)
        values = sorted(
            change
            for t, change in changes.items()
            if (r := _bucket(rates, t)) is not None and min(r // 25, 3) == bucket
        )
        p = 75 if sign == 1 else 25
        threshold = quantile(sorted(rates[cut - k * BAR] for k in range(1, WINDOW + 1)), p)
        result[name] = dict(
            rank=rank,
            samples=len(values),
            threshold_pct=threshold * 100,
            favorable=(rank >= 75 if sign == 1 else rank <= 25),
            rates={str(i): quantile(values, i) for i in (25, 50, 75)}
            if len(values) >= MIN_SAMPLES
            else {},
        )
    return result
