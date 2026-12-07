"""Hedge execution latency, slippage, and single-leg quality tracker."""

from collections import deque
from decimal import Decimal
import math

from dataclasses import dataclass

from funding_arb.core.types import HedgeLatencySample, HedgeLatencySummary, now_ms

_ZERO = Decimal("0")
DEFAULT_HEDGE_TIMEOUT_MS = 3000
DEFAULT_P95_TARGET_MS = 1000


def _percentile(sorted_vals: list[int], pct: float) -> int | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    idx = max(0, min(len(sorted_vals) - 1, math.ceil((pct / 100.0) * len(sorted_vals)) - 1))
    return sorted_vals[idx]


class HedgeLatencyTracker:
    """
    Tracks Maker-fill -> Taker-submit -> Taker-terminal latency (P50/P95/P99),
    slippage bps, max unhedged exposure, single-leg failures, and >3000ms timeouts.
    """

    def __init__(self, *, max_samples: int = 500, timeout_ms: int = DEFAULT_HEDGE_TIMEOUT_MS) -> None:
        self._samples: deque[HedgeLatencySample] = deque(maxlen=max_samples)
        self._timeout_ms = timeout_ms
        self._max_unhedged_usdt = _ZERO
        self._single_leg_failures = 0
        self._timeout_breaches = 0

    def observe_unhedged_usdt(self, abs_unhedged_usdt: Decimal) -> None:
        if abs_unhedged_usdt > self._max_unhedged_usdt:
            self._max_unhedged_usdt = abs_unhedged_usdt

    def record_sample(
        self,
        *,
        task_id: str,
        symbol: str,
        maker_fill_ts_ms: int,
        taker_submit_ts_ms: int,
        taker_done_ts_ms: int | None,
        slippage_bps: Decimal = _ZERO,
        unhedged_usdt: Decimal = _ZERO,
        succeeded: bool = True,
    ) -> HedgeLatencySample:
        submit_ms = max(0, int(taker_submit_ts_ms - maker_fill_ts_ms))
        total_ms = (
            max(0, int(taker_done_ts_ms - maker_fill_ts_ms))
            if taker_done_ts_ms is not None
            else None
        )
        timed_out = (total_ms is not None and total_ms > self._timeout_ms) or (
            total_ms is None and submit_ms > self._timeout_ms
        )
        self.observe_unhedged_usdt(unhedged_usdt)
        if not succeeded:
            self._single_leg_failures += 1
        if timed_out:
            self._timeout_breaches += 1

        sample = HedgeLatencySample(
            task_id=task_id,
            symbol=symbol,
            maker_fill_ts_ms=maker_fill_ts_ms,
            taker_submit_ts_ms=taker_submit_ts_ms,
            taker_done_ts_ms=taker_done_ts_ms,
            submit_latency_ms=submit_ms,
            total_latency_ms=total_ms,
            slippage_bps=slippage_bps,
            unhedged_usdt=unhedged_usdt,
            succeeded=succeeded,
            timed_out=timed_out,
        )
        self._samples.append(sample)
        return sample

    def load_samples(self, samples: list[HedgeLatencySample]) -> None:
        for s in reversed(samples):
            self._samples.append(s)
            self.observe_unhedged_usdt(s.unhedged_usdt)
            if not s.succeeded:
                self._single_leg_failures += 1
            if s.timed_out:
                self._timeout_breaches += 1

    def recent_samples(self, limit: int = 50) -> list[HedgeLatencySample]:
        items = list(self._samples)
        return list(reversed(items[-limit:]))

    def summary(self) -> HedgeLatencySummary:
        samples = list(self._samples)
        submit_vals = sorted(s.submit_latency_ms for s in samples)
        total_vals = sorted(s.total_latency_ms for s in samples if s.total_latency_ms is not None)
        slips = [s.slippage_bps for s in samples if s.succeeded]
        avg_slip = (sum(slips, _ZERO) / Decimal(len(slips))) if slips else None
        return HedgeLatencySummary(
            sample_count=len(samples),
            p50_submit_ms=_percentile(submit_vals, 50),
            p95_submit_ms=_percentile(submit_vals, 95),
            p99_submit_ms=_percentile(submit_vals, 99),
            p50_total_ms=_percentile(total_vals, 50),
            p95_total_ms=_percentile(total_vals, 95),
            p99_total_ms=_percentile(total_vals, 99),
            avg_slippage_bps=avg_slip,
            max_unhedged_usdt=self._max_unhedged_usdt,
            single_leg_failure_count=self._single_leg_failures,
            timeout_breach_count=self._timeout_breaches,
        )


@dataclass(frozen=True, slots=True)
class SnipeLatencySample:
    """Single borrow-poll/API/discovery-to-order latency observation."""

    task_id: str
    ccy: str
    poll_interval_ms: int | None
    api_latency_ms: int
    discovery_to_submit_ms: int | None
    ts_ms: int


class SnipeLatencyTracker:
    """Records P50/P95/P99 polling interval, borrow-API latency, and discovery-to-submit latency."""

    def __init__(self, *, max_samples: int = 500) -> None:
        self._samples: deque[SnipeLatencySample] = deque(maxlen=max_samples)

    def record_poll(
        self,
        *,
        task_id: str,
        ccy: str,
        poll_interval_ms: int | None,
        api_latency_ms: int,
        discovery_to_submit_ms: int | None = None,
        ts_ms: int | None = None,
    ) -> SnipeLatencySample:
        sample = SnipeLatencySample(
            task_id=task_id,
            ccy=ccy.upper(),
            poll_interval_ms=max(0, int(poll_interval_ms)) if poll_interval_ms is not None else None,
            api_latency_ms=max(0, int(api_latency_ms)),
            discovery_to_submit_ms=(
                max(0, int(discovery_to_submit_ms))
                if discovery_to_submit_ms is not None
                else None
            ),
            ts_ms=ts_ms if ts_ms is not None else now_ms(),
        )
        self._samples.append(sample)
        return sample

    def summary(self) -> dict[str, int | None]:
        samples = list(self._samples)
        poll_vals = sorted(s.poll_interval_ms for s in samples if s.poll_interval_ms is not None)
        api_vals = sorted(s.api_latency_ms for s in samples)
        disc_vals = sorted(
            s.discovery_to_submit_ms for s in samples if s.discovery_to_submit_ms is not None
        )
        return {
            "sample_count": len(samples),
            "p50_poll_interval_ms": _percentile(poll_vals, 50),
            "p95_poll_interval_ms": _percentile(poll_vals, 95),
            "p99_poll_interval_ms": _percentile(poll_vals, 99),
            "p50_api_latency_ms": _percentile(api_vals, 50),
            "p95_api_latency_ms": _percentile(api_vals, 95),
            "p99_api_latency_ms": _percentile(api_vals, 99),
            "p50_discovery_to_submit_ms": _percentile(disc_vals, 50),
            "p95_discovery_to_submit_ms": _percentile(disc_vals, 95),
            "p99_discovery_to_submit_ms": _percentile(disc_vals, 99),
        }
