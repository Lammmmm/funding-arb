"""Async HTTP client and HMAC-SHA256 signer for OKX V5 REST API."""

import base64
import asyncio
from collections.abc import Callable
from contextvars import ContextVar
from datetime import datetime, timezone
import hashlib
import hmac
import json
import time
from typing import Any
from urllib.parse import urlencode

import httpx
from loguru import logger

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.exceptions import (
    ConfigValidationError,
    GatewayError,
    InsufficientMarginError,
    NetworkTransientError,
    OrderNotFoundError,
    PermissionDeniedError,
    PostOnlyRejectedError,
    RateLimitError,
)
from funding_arb.gateways.okx.constants import (
    OKX_ERR_INSUFFICIENT_MARGIN_CODES,
    OKX_ERR_ORDER_NOT_FOUND_CODES,
    OKX_ERR_PERMISSION_DENIED_CODES,
    OKX_ERR_POST_ONLY_REJECTED,
    OKX_ERR_RATE_LIMIT,
    OKX_ERR_TRANSIENT_CODES,
    OKX_REST_URL,
)
from funding_arb.gateways.okx.clock import OkxServerClock
from funding_arb.gateways.okx.rate_limiter import (
    OkxRateLimiter,
    build_identity_key,
    classify_okx_endpoint_bucket,
)

# Optional, task-local counters for a market-snipe admission. Other callers pay
# only the context lookup and never share counters across concurrent tasks.
request_timings: ContextVar[dict[str, int] | None] = ContextVar('okx_request_timings', default=None)

# Set inside a snipe runner; its hedger and account sample inherit it. Their reads
# may use the slots that background readers must leave free.
priority_reads: ContextVar[bool] = ContextVar('okx_priority_reads', default=False)


def utc_iso_timestamp() -> str:
    """Return OKX V5 UTC ISO-8601 timestamp with millisecond precision."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def sign_okx_request(
    timestamp: str,
    method: str,
    request_path: str,
    body: str,
    api_secret: str,
) -> str:
    """Compute Base64(HMAC-SHA256(timestamp + method + request_path + body, api_secret))."""
    prehash = f"{timestamp}{method.upper()}{request_path}{body}"
    digest = hmac.new(
        api_secret.encode("utf-8"),
        prehash.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    return base64.b64encode(digest).decode("ascii")


def raise_for_okx_error(code: str, msg: str) -> None:
    """Map an OKX V5 error code into the hierarchical gateway exception tree."""
    text = f"OKX API error [{code}]: {msg}" if msg else f"OKX API error [{code}]"
    if code == OKX_ERR_RATE_LIMIT:
        raise RateLimitError(text, code=code)
    if code == OKX_ERR_POST_ONLY_REJECTED:
        raise PostOnlyRejectedError(text, code=code)
    if code in OKX_ERR_INSUFFICIENT_MARGIN_CODES:
        raise InsufficientMarginError(text, code=code)
    if code in OKX_ERR_ORDER_NOT_FOUND_CODES:
        raise OrderNotFoundError(text, code=code)
    if code in OKX_ERR_PERMISSION_DENIED_CODES:
        raise PermissionDeniedError(text, code=code)
    if code in OKX_ERR_TRANSIENT_CODES:
        raise NetworkTransientError(text, code=code, outcome_unknown=True)
    raise GatewayError(text, code=code, retryable=False, outcome_unknown=False)


class _TimestampRejected(GatewayError):
    """Top-level authentication rejection: no order or batch item was executed."""


class OkxHttpClient:
    """Async httpx wrapper implementing OKX V5 signing, demo-trading headers, and error mapping."""

    def __init__(
        self,
        credentials: ExchangeCredentials,
        *,
        base_url: str = OKX_REST_URL,
        timeout_sec: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
        timestamp_provider: Callable[[], str] | None = None,
        rate_limiter: OkxRateLimiter | None = None,
        uid: str = "",
        time_sync_interval_ms: int = 60_000,
    ) -> None:
        if not isinstance(credentials.simulated, bool):
            raise ConfigValidationError(
                f"credentials.simulated must be bool, got {credentials.simulated!r}"
            )
        self.credentials = credentials
        self.base_url = base_url.rstrip("/")
        self.timeout_sec = timeout_sec
        self._transport = transport
        self.clock = OkxServerClock()
        self._timestamp_provider = timestamp_provider or self.clock.iso_timestamp
        self._auto_sync_time = timestamp_provider is None
        self._time_sync_interval_ms = time_sync_interval_ms
        self._time_sync_lock = asyncio.Lock()
        self._time_sync_generation = 0
        self.rate_limiter = rate_limiter
        self._uid = uid
        self._main_uid = ""
        self._client: httpx.AsyncClient | None = None

    def set_uid(self, uid: str, *, main_uid: str = "") -> None:
        """Attach resolved OKX account UID so rate limiting scopes accurately."""
        self._uid = uid.strip()
        self._main_uid = main_uid.strip()
        if self._uid and self.rate_limiter is not None:
            self.rate_limiter.learn_uid(self.credentials.api_key, self._uid)

    def quota_identity(self, bucket: str, inst_id: str = "", *, auth: bool = True) -> str:
        """Whose quota a request uses up. That of single orders counts by instrument, too."""
        uid = (self._main_uid or self._uid) if bucket == "spot_manual_borrow_repay" else self._uid
        if not uid and self.rate_limiter is not None:
            uid = self.rate_limiter.uid_of(self.credentials.api_key)
        identity = build_identity_key(auth=auth, api_key=self.credentials.api_key, uid=uid)
        return f"{identity}|{inst_id}" if bucket == "trade_write" and inst_id else identity

    async def connect(self) -> None:
        """Initialize the underlying `httpx.AsyncClient` if not already open."""
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self.base_url,
                timeout=self.timeout_sec,
                transport=self._transport,
                # A new connection costs up to 70 ms. After httpx's default of 5 s the
                # orders of a burst had to open their own.
                limits=httpx.Limits(
                    max_connections=100, max_keepalive_connections=20, keepalive_expiry=30,
                ),
            )

    async def close(self) -> None:
        """Close the underlying `httpx.AsyncClient`."""
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def get(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        auth: bool = False,
        require_data_list: bool = False,
    ) -> list[dict[str, Any]]:
        """Execute a GET request against OKX V5."""
        return await self.request(
            "GET", path, params=params, auth=auth,
            **({"require_data_list": True} if require_data_list else {}),
        )

    async def post(
        self,
        path: str,
        *,
        body: Any = None,
        auth: bool = True,
        before_send: Callable[[], None] | None = None,
        item_results: bool = False,
    ) -> list[dict[str, Any]]:
        """Execute a POST request against OKX V5."""
        return await self.request(
            "POST", path, body=body, auth=auth,
            **({"before_send": before_send} if before_send else {}),
            **({"item_results": True} if item_results else {}),
        )

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any = None,
        auth: bool = False,
        before_send: Callable[[], None] | None = None,
        require_data_list: bool = False,
        item_results: bool = False,
    ) -> list[dict[str, Any]]:
        """Retry only explicit timestamp rejections once, never ambiguous writes."""
        try:
            return await self._request_once(
                method, path, params=params, body=body, auth=auth, before_send=before_send,
                require_data_list=require_data_list, item_results=item_results,
            )
        except _TimestampRejected as exc:
            if not auth or exc.code not in {"50102", "50112"} or not self._auto_sync_time:
                raise
            # OKX explicitly rejected authentication, so the operation did not execute.
            logger.warning("OKX timestamp rejected [{}]; resynchronizing server clock", exc.code)
            await self.sync_time(force=True, observed_generation=self._time_sync_generation)
            return await self._request_once(
                method, path, params=params, body=body, auth=auth, before_send=before_send,
                require_data_list=require_data_list, item_results=item_results,
            )

    async def sync_time(
        self, *, force: bool = False, observed_generation: int | None = None,
    ) -> None:
        """Synchronize before authentication and at most once per minute thereafter."""
        if not self._auto_sync_time:
            return
        async with self._time_sync_lock:
            if observed_generation is not None and observed_generation != self._time_sync_generation:
                return
            last_sync = self.clock.last_sync_ms
            if not force and last_sync is not None and (
                self.clock.monotonic_ms() - last_sync < self._time_sync_interval_ms
            ):
                return
            timing: list[int] = []
            try:
                # Prevent intermediary caches from replaying an old time sample.
                data = await self.request(
                    "GET", "/api/v5/public/time", params={"_": time.time_ns() // 1_000_000},
                    before_send=lambda: timing.append(self.clock.monotonic_ms()),
                )
                finished = self.clock.monotonic_ms()
                started = timing[0]
                if len(data) != 1 or not str(data[0].get("ts", "")).isdigit():
                    raise ValueError("invalid server timestamp")
                server_ms = int(data[0]["ts"])
                if server_ms <= 0 or not 0 <= finished - started <= 5000:
                    raise ValueError("invalid timestamp or time synchronization round trip exceeds 5s")
            except (GatewayError, ValueError, TypeError, KeyError) as exc:
                # No authenticated operation has been sent at this point.
                raise NetworkTransientError(
                    f"OKX server time synchronization failed: {exc}", outcome_unknown=False,
                ) from exc
            first_sync = last_sync is None
            self.clock.update(server_ms, started, finished)
            self._time_sync_generation += 1
            log = logger.warning if abs(self.clock.offset_ms) > 1000 else (
                logger.info if first_sync else logger.debug
            )
            log("OKX clock synchronized: offset={}ms rtt={}ms", self.clock.offset_ms, self.clock.rtt_ms)

    async def _request_once(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any = None,
        auth: bool = False,
        before_send: Callable[[], None] | None = None,
        require_data_list: bool = False,
        item_results: bool = False,
    ) -> list[dict[str, Any]]:
        """Send an HTTP request, sign if `auth=True`, validate OKX response envelope, and return `data`.

        With ``item_results`` the caller reads the ``sCode`` of every batch item itself.
        """
        metrics = request_timings.get()
        if metrics is not None and method.upper() == 'GET':
            metrics['rest_requests'] = metrics.get('rest_requests', 0) + 1
        if self._client is None:
            await self.connect()
        assert self._client is not None

        clean_params = (
            {k: str(v) for k, v in params.items() if v is not None} if params else None
        )
        request_path = path
        if clean_params:
            request_path = f"{path}?{urlencode(clean_params)}"

        body_str = json.dumps(body, separators=(",", ":")) if body is not None else ""
        bucket = classify_okx_endpoint_bucket(method, path)
        order = body[0] if isinstance(body, list) and body else body
        identity_key = self.quota_identity(
            bucket, str(order.get("instId") or "") if isinstance(order, dict) else "", auth=auth)
        limiter_started_ns = time.monotonic_ns()
        if self.rate_limiter is not None:
            if bucket in {"batch_place", "batch_amend"} and isinstance(body, list):
                await self.rate_limiter.acquire(bucket, identity_key, cost=len(body))
            elif bucket == "trade_write" and getattr(before_send, "market_entry", False) is True:
                await self.rate_limiter.acquire(bucket, identity_key, market_entry=True)
            elif priority_reads.get():
                await self.rate_limiter.acquire(bucket, identity_key, priority=True)
            else:
                await self.rate_limiter.acquire(bucket, identity_key)
        send_timings = getattr(before_send, 'timings', None)
        if send_timings is not None:
            send_timings['http_rate_limit_ms'] = (time.monotonic_ns() - limiter_started_ns) // 1_000_000

        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.credentials.simulated:
            headers["x-simulated-trading"] = "1"

        if auth:
            sync_started_ns = time.monotonic_ns()
            await self.sync_time()
            if send_timings is not None:
                send_timings['http_time_sync_ms'] = (time.monotonic_ns() - sync_started_ns) // 1_000_000
            ts = self._timestamp_provider()
            # Bound delayed processing of engine hedge requests after an HTTP timeout.
            if (path == "/api/v5/trade/order" and method.upper() == "POST" and isinstance(body, dict)
                    and str(body.get("clOrdId", "")).startswith("hdg")
                    and str(body.get("instId", "")).endswith("-SWAP") and body.get("ordType") == "market"):
                headers["expTime"] = str(self.clock.now_ms() + 5000)
            headers["OK-ACCESS-KEY"] = self.credentials.api_key
            headers["OK-ACCESS-SIGN"] = sign_okx_request(
                timestamp=ts,
                method=method,
                request_path=request_path,
                body=body_str,
                api_secret=self.credentials.api_secret,
            )
            headers["OK-ACCESS-TIMESTAMP"] = ts
            headers["OK-ACCESS-PASSPHRASE"] = self.credentials.passphrase

        # A market-entry task may have paused while this request waited for its
        # rate-limit slot. Abort locally before any bytes can leave this client.
        if before_send is not None:
            before_send()

        try:
            response = await self._client.request(
                method=method.upper(),
                url=request_path,
                headers=headers,
                content=body_str.encode("utf-8") if body_str else None,
            )
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            # Timeouts carry no text of their own.
            failure = NetworkTransientError(
                f"OKX HTTP transport error: {str(exc) or type(exc).__name__}", outcome_unknown=True)
            failure.never_sent = isinstance(
                exc, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout))
            raise failure from exc

        if response.status_code == 429:
            if self.rate_limiter is not None:
                await self.rate_limiter.record_rate_limit(bucket, identity_key)
            raise RateLimitError(
                f"OKX HTTP 429 rate limited: {response.text}",
                code=OKX_ERR_RATE_LIMIT,
            )
        if response.status_code >= 500:
            raise NetworkTransientError(
                f"OKX HTTP {response.status_code} server error: {response.text}",
                code=str(response.status_code),
                outcome_unknown=True,
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise GatewayError(
                f"OKX returned invalid JSON (HTTP {response.status_code}): {response.text}",
                code=str(response.status_code),
                outcome_unknown=(200 <= response.status_code < 300),
            ) from exc

        if not isinstance(payload, dict):
            raise GatewayError(
                f"Unexpected OKX JSON envelope type: {type(payload).__name__}",
                outcome_unknown=True,
            )

        # Only a top-level timestamp rejection is safe to replay. A batch item
        # error must never replay siblings that may already have succeeded.
        if str(payload.get("code")) in {"50102", "50112"}:
            code = str(payload["code"])
            raise _TimestampRejected(
                f"OKX API error [{code}]: {payload.get('msg', '')}", code=code,
            )

        if response.status_code >= 400:
            code = str(payload.get("code") or response.status_code)
            msg = str(payload.get("msg") or response.text)
            if code == OKX_ERR_RATE_LIMIT and self.rate_limiter is not None:
                await self.rate_limiter.record_rate_limit(bucket, identity_key)
            if code and code != "0":
                raise_for_okx_error(code, msg)
            if response.status_code in {401, 403}:
                raise PermissionDeniedError(msg, code=str(response.status_code))
            raise GatewayError(msg, code=str(response.status_code))

        top_code = str(payload.get("code", ""))
        top_msg = str(payload.get("msg", ""))
        data = payload.get("data")

        if (item_results and top_code in {"1", "2"} and isinstance(data, list) and data
                and all(isinstance(item, dict) and item.get("sCode") for item in data)):
            # All or some items failed. Each of them carries its own result.
            if self.rate_limiter is not None and any(
                str(item["sCode"]) == OKX_ERR_RATE_LIMIT for item in data
            ):
                await self.rate_limiter.record_rate_limit(bucket, identity_key)
            return data

        if top_code != "0":
            if top_code == OKX_ERR_RATE_LIMIT and self.rate_limiter is not None:
                await self.rate_limiter.record_rate_limit(bucket, identity_key)
            if isinstance(data, list) and data and isinstance(data[0], dict):
                s_code = str(data[0].get("sCode") or "")
                s_msg = str(data[0].get("sMsg") or top_msg)
                if s_code == OKX_ERR_RATE_LIMIT and self.rate_limiter is not None:
                    await self.rate_limiter.record_rate_limit(bucket, identity_key)
                if s_code and s_code != "0":
                    raise_for_okx_error(s_code, s_msg)
            raise_for_okx_error(top_code, top_msg)

        if self.rate_limiter is not None:
            await self.rate_limiter.record_success(bucket, identity_key)

        if data is None:
            if require_data_list:
                raise GatewayError("OKX reconciliation response missing an explicit data list")
            return []
        if not isinstance(data, list):
            raise GatewayError(f"Unexpected OKX `data` field type: {type(data).__name__}")
        return data
