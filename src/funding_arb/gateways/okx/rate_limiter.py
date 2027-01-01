"""Shared, endpoint-aware OKX V5 API rate limiter with jitter and exponential backoff."""

import asyncio
import hashlib
import random
import time
from collections import deque
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class RateLimitRule:
    """Sliding-window quota rule for an OKX endpoint bucket."""

    max_requests: int
    window_sec: float
    is_write: bool = False
    # Slots only a priority caller (snipe entry, hedge) may use on top of the
    # shared ones. Both kinds count in the same window.
    priority_extra: int = 0


# A little below the 300 of OKX, whose window does not start when ours does.
BATCH_ORDERS_PER_2_SEC = 280

OKX_RATE_LIMIT_RULES: dict[str, RateLimitRule] = {
    "max_loan": RateLimitRule(max_requests=20, window_sec=2.0, is_write=False),
    "spot_manual_borrow_repay": RateLimitRule(max_requests=1, window_sec=3.0, is_write=True),
    "spot_borrow_history": RateLimitRule(max_requests=5, window_sec=2.0, is_write=False),
    # The transfer bucket conservatively shares the exchange's per-currency quota across currencies.
    "asset_transfer": RateLimitRule(max_requests=2, window_sec=1.0, is_write=True),
    "asset_transfer_state": RateLimitRule(max_requests=10, window_sec=1.0, is_write=False),
    "interest_limits": RateLimitRule(max_requests=5, window_sec=2.0, is_write=False),
    "interest_rate": RateLimitRule(max_requests=5, window_sec=2.0, is_write=False),
    "max_avail_size": RateLimitRule(max_requests=20, window_sec=2.0, is_write=False),
    "precheck_delta_neutral": RateLimitRule(max_requests=1, window_sec=2.0, is_write=False),
    # Independent UID quotas: six concurrent algorithm checks must not queue
    # behind balance/position reads during a coherent admission sample.
    "algo_order_read": RateLimitRule(max_requests=20, window_sec=2.0, is_write=False),
    "open_order_read": RateLimitRule(max_requests=60, window_sec=2.0, is_write=False),
    # Balance and positions allow 10/2s each per UID. A sample reads both twice; those
    # slots stay free for it because snipe entries wait for the result.
    "account_read": RateLimitRule(
        max_requests=8, window_sec=2.0, is_write=False, priority_extra=2,
    ),
    "positions_read": RateLimitRule(
        max_requests=8, window_sec=2.0, is_write=False, priority_extra=2,
    ),
    "max_size": RateLimitRule(max_requests=10, window_sec=2.0, is_write=False),
    # History import only (5/2s per UID); it must never queue ahead of balance reads.
    "bills_archive": RateLimitRule(max_requests=4, window_sec=2.0, is_write=False),
    # Rule-data endpoints have independent, sometimes lower quotas than balance
    # reads. Separate them so a multi-currency preflight neither hits their
    # limits nor backs off every account read after one fee/tier rejection.
    "trade_fee": RateLimitRule(max_requests=4, window_sec=2.0, is_write=False),
    "leverage_info": RateLimitRule(max_requests=10, window_sec=2.0, is_write=False),
    "position_tiers": RateLimitRule(max_requests=5, window_sec=2.0, is_write=False),
    "discount_rate": RateLimitRule(max_requests=1, window_sec=2.0, is_write=False),
    # 5/2s per UID. A rejection here must not back off balance and position reads.
    "account_config": RateLimitRule(max_requests=4, window_sec=2.0, is_write=False),
    # 2/2s per IP, far below the other public endpoints. Sharing their bucket got it
    # rejected, and the back-off then stopped prices, funding and the clock.
    "loan_quota": RateLimitRule(max_requests=1, window_sec=1.2, is_write=False),
    # 6/s per IP, so a burst of 8 as elsewhere is refused. Only the scan reads it, and a
    # rejection must not back off prices.
    "lending_history": RateLimitRule(max_requests=5, window_sec=1.0, is_write=False),
    # 10/2s per IP. Every signed request, orders included, depends on this clock.
    "server_time": RateLimitRule(max_requests=8, window_sec=2.0, is_write=False),
    # OKX documents separate quotas for order details and recent fills (60/2s).
    # Keep the order quota UID-wide (stricter than UID+instrument) and independent
    # of account scans and fill audits so hedge confirmation cannot queue behind them.
    "order_read": RateLimitRule(max_requests=60, window_sec=2.0, is_write=False),
    "fills_read": RateLimitRule(max_requests=60, window_sec=2.0, is_write=False),
    # One account sample reads the funding rate of every held coin, which OKX limits
    # per instrument, plus a few whole lists. The extra slots cover one sample.
    "public_market": RateLimitRule(
        max_requests=20, window_sec=2.0, is_write=False, priority_extra=12,
    ),
    # 20/2s per IP. A sample reads the list, USDT-USD and then nearly every coin again,
    # because the list lags by up to 30 s: ten reads with eight coins.
    "index_read": RateLimitRule(
        max_requests=9, window_sec=2.0, is_write=False, priority_extra=10,
    ),
    # /market/books has its own 40/2s per-IP quota. Background readers keep our
    # conservative 20/2s ceiling; entries and hedges get 8 more. The remaining 12
    # belong to the paper observer, a separate process on the same address.
    "orderbook_read": RateLimitRule(
        max_requests=20, window_sec=2.0, is_write=False, priority_extra=8,
    ),
    # 60/2s per UID and instrument, each for new orders, cancels and price changes. All
    # three share one window per instrument here (`OkxHttpClient.quota_identity`).
    "trade_write": RateLimitRule(max_requests=60, window_sec=2.0, is_write=True),
    # OKX counts the orders of these requests: 300 per 2 s and instrument, apart from single
    # orders, so that taking quota and moving its price never use up the slots of a hedge.
    "batch_place": RateLimitRule(max_requests=BATCH_ORDERS_PER_2_SEC, window_sec=2.0, is_write=True),
    # Price changes are counted by order as well, 300 per 2 s, apart from new orders.
    "batch_amend": RateLimitRule(
        max_requests=BATCH_ORDERS_PER_2_SEC, window_sec=2.0, is_write=True,
    ),
    # 1/s per UID and tag. Apart from the orders, or a refusal here would hold back hedges.
    "cancel_all_after": RateLimitRule(max_requests=1, window_sec=1.1, is_write=True),
    "account_write": RateLimitRule(max_requests=5, window_sec=2.0, is_write=True),
}

DEFAULT_BACKOFF_LADDER_SEC: tuple[float, ...] = (5.0, 10.0, 30.0, 60.0)


def classify_okx_endpoint_bucket(method: str, path: str) -> str:
    """Map HTTP method + OKX V5 path to a dedicated read or write rate-limit bucket."""
    clean_path = path.split("?", 1)[0].strip().lower()
    m = method.strip().upper()
    if m == "POST":
        if clean_path == "/api/v5/account/spot-manual-borrow-repay":
            return "spot_manual_borrow_repay"
        if clean_path == "/api/v5/asset/transfer":
            return "asset_transfer"
        if clean_path == "/api/v5/account/position-builder":
            return "account_read"
        if clean_path == "/api/v5/trade/cancel-all-after":
            return "cancel_all_after"
        if clean_path == "/api/v5/trade/batch-orders":
            return "batch_place"
        if clean_path == "/api/v5/trade/amend-batch-orders":
            return "batch_amend"
        if clean_path.startswith("/api/v5/trade/"):
            return "trade_write"
        return "account_write"

    if m == "GET" and clean_path == "/api/v5/trade/order":
        return "order_read"
    if m == "GET" and clean_path == "/api/v5/market/books":
        return "orderbook_read"
    if m == "GET" and clean_path == "/api/v5/trade/fills":
        return "fills_read"
    if m == "GET":
        dedicated = {
            "/api/v5/trade/orders-algo-pending": "algo_order_read",
            "/api/v5/trade/orders-pending": "open_order_read",
            "/api/v5/account/bills-archive": "bills_archive",
            "/api/v5/account/trade-fee": "trade_fee",
            "/api/v5/account/leverage-info": "leverage_info",
            "/api/v5/public/position-tiers": "position_tiers",
            "/api/v5/public/discount-rate-interest-free-quota": "discount_rate",
            "/api/v5/account/config": "account_config",
            "/api/v5/account/max-size": "max_size",
            "/api/v5/account/positions": "positions_read",
            "/api/v5/market/index-tickers": "index_read",
            "/api/v5/public/interest-rate-loan-quota": "loan_quota",
            "/api/v5/public/time": "server_time",
            "/api/v5/finance/savings/lending-rate-history": "lending_history",
        }
        if clean_path in dedicated:
            return dedicated[clean_path]
    if clean_path == "/api/v5/account/max-loan":
        return "max_loan"
    if clean_path == "/api/v5/account/spot-borrow-repay-history":
        return "spot_borrow_history"
    if clean_path == "/api/v5/asset/transfer-state":
        return "asset_transfer_state"
    if clean_path == "/api/v5/account/interest-limits":
        return "interest_limits"
    if clean_path == "/api/v5/account/interest-rate":
        return "interest_rate"
    if clean_path == "/api/v5/account/max-avail-size":
        return "max_avail_size"
    if clean_path == "/api/v5/account/precheck-set-delta-neutral":
        return "precheck_delta_neutral"
    if clean_path.startswith("/api/v5/account/") or clean_path.startswith("/api/v5/trade/"):
        return "account_read"
    return "public_market"


def build_identity_key(*, auth: bool, api_key: str = "", uid: str = "") -> str:
    """Scope private endpoints by UID or API-key digest and public endpoints by IP."""
    if not auth:
        return "ip"
    clean_uid = uid.strip()
    if clean_uid:
        return f"uid:{clean_uid}"
    clean_key = api_key.strip()
    if clean_key:
        digest = hashlib.sha256(clean_key.encode("utf-8")).hexdigest()[:12]
        return f"key:{digest}"
    return "uid:anon"


class OkxRateLimiter:
    """
    Coordinates API budget across scanners, borrow pollers, and execution tasks.

    Separates read/query budgets from write/trade budgets, applies jitter to prevent
    synchronized bursts, and enforces the 5/10/30/60s backoff ladder upon 429/50011.
    """

    def __init__(
        self,
        *,
        rules: dict[str, RateLimitRule] | None = None,
        backoff_ladder_sec: tuple[float, ...] = DEFAULT_BACKOFF_LADDER_SEC,
        jitter_ratio: float = 0.15,
        clock: Any = None,
    ) -> None:
        self._rules = dict(rules or OKX_RATE_LIMIT_RULES)
        self._backoff_ladder = tuple(float(x) for x in backoff_ladder_sec) or DEFAULT_BACKOFF_LADDER_SEC
        self._jitter_ratio = max(0.0, float(jitter_ratio))
        self._clock = clock or time.monotonic
        self._lock = asyncio.Lock()
        self._windows: dict[tuple[str, str], deque[float]] = {}
        self._cooldown_until: dict[tuple[str, str], float] = {}
        self._rate_limit_strikes: dict[tuple[str, str], int] = {}
        self._uid_by_key: dict[str, str] = {}
        self._total_requests: int = 0
        self._total_throttled: int = 0
        self._total_rate_limit_hits: int = 0

    def update_backoff_ladder(self, ladder_sec: tuple[float, ...]) -> None:
        cleaned = tuple(max(0.5, float(x)) for x in ladder_sec)
        if cleaned:
            self._backoff_ladder = cleaned

    def learn_uid(self, api_key: str, uid: str) -> None:
        """OKX counts every connection of an account together, but not each asks for the UID."""
        self._uid_by_key[build_identity_key(auth=True, api_key=api_key)] = uid

    def uid_of(self, api_key: str) -> str:
        return self._uid_by_key.get(build_identity_key(auth=True, api_key=api_key), "")

    def _rule_for(self, bucket: str) -> RateLimitRule:
        return self._rules.get(bucket, self._rules["public_market"])

    async def acquire(
        self,
        bucket: str,
        identity_key: str = "ip",
        *,
        apply_jitter: bool = True,
        market_entry: bool = False,
        priority: bool = False,
        cost: int = 1,
    ) -> float:
        """
        Wait until `cost` slots in `(bucket, identity_key)` are free and return total waited seconds.
        """
        key = (bucket, identity_key)
        rule = self._rule_for(bucket)
        # Inventory probes share the normal write window. Leave its last 10%
        # available to hedges, close orders, cancels and amendments.
        limit = rule.max_requests
        if market_entry and bucket == "trade_write":
            limit = max(1, limit - max(1, limit // 10))
        if priority:
            limit += rule.priority_extra
        cost = min(cost, limit)
        waited = 0.0

        while True:
            sleep_for = 0.0
            async with self._lock:
                now = float(self._clock())
                cooldown = self._cooldown_until.get(key, 0.0)
                if cooldown > now:
                    sleep_for = cooldown - now
                else:
                    q = self._windows.setdefault(key, deque())
                    cutoff = now - rule.window_sec
                    while q and q[0] <= cutoff:
                        q.popleft()
                    if len(q) + cost <= limit:
                        q.extend([now] * cost)
                        self._total_requests += 1
                        return waited
                    last = q[len(q) + cost - limit - 1]  # The last one that has to expire.
                    sleep_for = max(0.01, (last + rule.window_sec) - now)
                self._total_throttled += 1

            if apply_jitter and self._jitter_ratio > 0.0:
                sleep_for += random.uniform(0.0, max(0.02, sleep_for * self._jitter_ratio))
            await asyncio.sleep(sleep_for)
            waited += sleep_for

    async def record_rate_limit(self, bucket: str, identity_key: str = "ip") -> float:
        """Apply escalating backoff (5s -> 10s -> 30s -> 60s) on OKX 429 / 50011."""
        key = (bucket, identity_key)
        async with self._lock:
            now = float(self._clock())
            strikes = self._rate_limit_strikes.get(key, 0) + 1
            self._rate_limit_strikes[key] = strikes
            self._total_rate_limit_hits += 1
            idx = min(strikes - 1, len(self._backoff_ladder) - 1)
            base_delay = self._backoff_ladder[idx]
            jitter = random.uniform(0.0, base_delay * self._jitter_ratio) if self._jitter_ratio > 0 else 0.0
            delay = base_delay + jitter
            self._cooldown_until[key] = max(self._cooldown_until.get(key, 0.0), now + delay)
            return delay

    async def record_success(self, bucket: str, identity_key: str = "ip") -> None:
        """Reset consecutive rate-limit strike counter after a clean response."""
        key = (bucket, identity_key)
        async with self._lock:
            self._rate_limit_strikes.pop(key, None)
            now = float(self._clock())
            if self._cooldown_until.get(key, 0.0) <= now:
                self._cooldown_until.pop(key, None)

    def current_cooldown_sec(self, bucket: str, identity_key: str = "ip") -> float:
        now = float(self._clock())
        rem = self._cooldown_until.get((bucket, identity_key), 0.0) - now
        return rem if rem > 0.0 else 0.0

    def snapshot(self) -> dict[str, Any]:
        """Return diagnostic rate-limiter metrics for UI and monitoring."""
        now = float(self._clock())
        active_cooldowns = {
            f"{bucket}:{ident}": round(until - now, 2)
            for (bucket, ident), until in self._cooldown_until.items()
            if until > now
        }
        return {
            "total_requests": self._total_requests,
            "total_throttled": self._total_throttled,
            "total_rate_limit_hits": self._total_rate_limit_hits,
            "active_cooldowns_sec": active_cooldowns,
            "backoff_ladder_sec": list(self._backoff_ladder),
        }
