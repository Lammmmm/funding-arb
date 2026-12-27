"""Minutes of the hour in which borrowable quota has mostly been released.

2026-12-10 to 2026-12-27: 8 of 26 releases came in minutes 58 and 59, which held
3% of the attempts, mostly within ten seconds of :58:00 or :59:00.
"""

HOUR_MS = 3_600_000
WINDOW_START_MS = (57 * 60 + 58) * 1000
WINDOW_END_MS = (59 * 60 + 30) * 1000
PEAKS_MS = (58 * 60 * 1000, 59 * 60 * 1000)
FAST_RETRY_MS = 200
# Entries of every task share OKX's order quota with their hedges (30 per second
# locally), so all tasks together send at most ten entries per second.
FAST_RETRY_MS_PER_TASK = 100
SAMPLE_LEAD_MS = 8000
SAMPLE_MIN_LEAD_MS = 1500


def retry_delay_ms(base_ms: int, ts_ms: int, running_tasks: int) -> int:
    """Spacing until the next attempt; never slower than the task's own setting."""
    fast = min(base_ms, max(FAST_RETRY_MS, FAST_RETRY_MS_PER_TASK * running_tasks))
    offset = ts_ms % HOUR_MS
    if WINDOW_START_MS <= offset < WINDOW_END_MS:
        return fast
    # A long interval must not sleep through the start of the window.
    return max(fast, min(base_ms, (WINDOW_START_MS - offset) % HOUR_MS))


def sample_before_peak(ts_ms: int, sampled_ts_ms: int) -> bool:
    """Whether to renew an account sample now so that it does not expire at a peak."""
    offset = ts_ms % HOUR_MS
    for peak in PEAKS_MS:
        lead = peak - offset
        if SAMPLE_MIN_LEAD_MS <= lead <= SAMPLE_LEAD_MS:
            return sampled_ts_ms < ts_ms + lead - SAMPLE_LEAD_MS
    return False
