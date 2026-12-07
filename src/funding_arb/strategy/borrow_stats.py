"""Borrow Statistics Center: 24h/7d/30d polling-sample availability & snipe analytics."""

from decimal import Decimal
from typing import Any

from funding_arb.core.types import now_ms
from funding_arb.storage.state_store import SqliteStateStore

_ZERO = Decimal("0")
_PCT = Decimal("100")
_WINDOWS: tuple[tuple[str, int], ...] = (
    ("24h", 24 * 3600 * 1000),
    ("7d", 7 * 24 * 3600 * 1000),
    ("30d", 30 * 24 * 3600 * 1000),
)


async def compute_borrow_stats(
    store: SqliteStateStore,
    *,
    ccy: str | None = None,
    ref_ts_ms: int | None = None,
) -> list[dict[str, Any]]:
    """
    Aggregate historical borrow availability, quota releases, snipe success rates,
    borrow APR changes, and forced-repay/restriction events over 24h, 7d, and 30d.

    NOTE: Availability ratio and release duration are explicitly annotated as polling-sample
    estimates; they do not claim to observe instantaneous spikes between polling intervals.
    """
    now = ref_ts_ms if ref_ts_ms is not None else now_ms()
    since_30d = now - _WINDOWS[-1][1]
    obs = await store.query_borrow_observations(ccy=ccy, since_ts_ms=since_30d, limit=20000)
    events = await store.query_borrow_events(ccy=ccy, since_ts_ms=since_30d, limit=10000)
    snipe_tasks = await store.list_snipe_tasks(limit=500)

    ccys = sorted(
        {o["ccy"] for o in obs}
        | {e["ccy"] for e in events}
        | {t.ccy.upper() for t in snipe_tasks if not ccy or t.ccy.upper() == ccy.upper()}
    )

    out: list[dict[str, Any]] = []
    for c in ccys:
        c_obs = [o for o in obs if o["ccy"] == c]
        c_ev = [e for e in events if e["ccy"] == c]
        c_tasks = [t for t in snipe_tasks if t.ccy.upper() == c]

        windows_summary: dict[str, dict[str, Any]] = {}
        for w_name, span_ms in _WINDOWS:
            cutoff = now - span_ms
            w_obs = [o for o in c_obs if o["ts_ms"] >= cutoff]
            w_ev = [e for e in c_ev if e["ts_ms"] >= cutoff]

            sample_cnt = len(w_obs)
            avail_samples = [
                o for o in w_obs if o["avail_usdt"] is not None and o["avail_usdt"] > _ZERO
            ]
            avail_ratio_pct = (
                (Decimal(len(avail_samples)) / Decimal(sample_cnt)) * _PCT
                if sample_cnt > 0
                else None
            )

            # Estimate observed duration where quota remained > 0 across consecutive positive samples
            observed_avail_sec = 0.0
            for idx in range(1, len(w_obs)):
                prev_o = w_obs[idx - 1]
                cur_o = w_obs[idx]
                if (
                    prev_o["avail_usdt"] is not None
                    and prev_o["avail_usdt"] > _ZERO
                    and cur_o["avail_usdt"] is not None
                    and cur_o["avail_usdt"] > _ZERO
                ):
                    observed_avail_sec += max(0.0, (cur_o["ts_ms"] - prev_o["ts_ms"]) / 1000.0)

            releases = [e for e in w_ev if e["event_type"] == "quota_released"]
            release_sizes = [
                str(e["amount_usdt"]) for e in releases if e["amount_usdt"] is not None
            ]
            successes = [e for e in w_ev if e["event_type"] == "snipe_success"]
            misses = [e for e in w_ev if e["event_type"] == "snipe_missed"]
            attempts = len(successes) + len(misses)
            success_rate_pct = (
                (Decimal(len(successes)) / Decimal(attempts)) * _PCT
                if attempts > 0
                else None
            )
            avg_success_usdt = (
                sum((e["amount_usdt"] or _ZERO for e in successes), _ZERO)
                / Decimal(len(successes))
                if successes
                else None
            )

            aprs = [
                o["borrow_apr_pct"]
                for o in w_obs
                if o["rate_confirmed"] and o["borrow_apr_pct"] is not None
            ]
            apr_min = min(aprs) if aprs else None
            apr_max = max(aprs) if aprs else None
            apr_latest = aprs[-1] if aprs else None

            restriction_events = sum(
                1
                for e in w_ev
                if e["event_type"] in {"forced_repay", "restricted", "adl_warning"}
            )

            windows_summary[w_name] = {
                "sample_count": sample_cnt,
                "availability_ratio_pct": f"{avail_ratio_pct:.1f}" if avail_ratio_pct is not None else None,
                "release_count": len(releases),
                "release_sizes_usdt": release_sizes[-20:],
                "observed_available_duration_sec": round(observed_avail_sec, 1),
                "avg_success_borrow_usdt": f"{avg_success_usdt:.2f}" if avg_success_usdt is not None else None,
                "snipe_success_count": len(successes),
                "snipe_attempt_count": attempts,
                "snipe_success_rate_pct": f"{success_rate_pct:.1f}" if success_rate_pct is not None else None,
                "borrow_apr_min_pct": f"{apr_min:.2f}" if apr_min is not None else None,
                "borrow_apr_max_pct": f"{apr_max:.2f}" if apr_max is not None else None,
                "borrow_apr_latest_pct": f"{apr_latest:.2f}" if apr_latest is not None else None,
                "restriction_or_forced_repay_events": restriction_events,
            }

        wait_secs = [
            ((t.last_success_ts_ms or now) - t.created_ts_ms) / 1000.0
            for t in c_tasks
            if t.created_ts_ms > 0
        ]
        avg_wait_sec = round(sum(wait_secs) / len(wait_secs), 1) if wait_secs else None

        out.append(
            {
                "ccy": c,
                "avg_wait_sec": avg_wait_sec,
                "windows": windows_summary,
                "sample_disclaimer": "注：可用时间占比与释放时长基于系统轮询采样结果估算，不代表捕获两次轮询之间的全部瞬时额度波动。",
            }
        )
    return out
