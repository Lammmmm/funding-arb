"""Async HTTP client and HMAC-SHA256 signer for OKX V5 REST API."""

import base64
from collections.abc import Callable
from datetime import datetime, timezone
import hashlib
import hmac
import json
from typing import Any
from urllib.parse import urlencode

import httpx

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
from funding_arb.gateways.okx.rate_limiter import (
    OkxRateLimiter,
    build_identity_key,
    classify_okx_endpoint_bucket,
)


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
    ) -> None:
        if not isinstance(credentials.simulated, bool):
            raise ConfigValidationError(
                f"credentials.simulated must be bool, got {credentials.simulated!r}"
            )
        self.credentials = credentials
        self.base_url = base_url.rstrip("/")
        self.timeout_sec = timeout_sec
        self._transport = transport
        self._timestamp_provider = timestamp_provider or utc_iso_timestamp
        self.rate_limiter = rate_limiter
        self._uid = uid
        self._main_uid = ""
        self._client: httpx.AsyncClient | None = None

    def set_uid(self, uid: str, *, main_uid: str = "") -> None:
        """Attach resolved OKX account UID so rate limiting scopes accurately."""
        self._uid = uid.strip()
        self._main_uid = main_uid.strip()

    async def connect(self) -> None:
        """Initialize the underlying `httpx.AsyncClient` if not already open."""
        if self._client is None:
            self._client = httpx.AsyncClient(
                base_url=self.base_url,
                timeout=self.timeout_sec,
                transport=self._transport,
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
    ) -> list[dict[str, Any]]:
        """Execute a GET request against OKX V5."""
        return await self.request("GET", path, params=params, auth=auth)

    async def post(
        self,
        path: str,
        *,
        body: Any = None,
        auth: bool = True,
    ) -> list[dict[str, Any]]:
        """Execute a POST request against OKX V5."""
        return await self.request("POST", path, body=body, auth=auth)

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any = None,
        auth: bool = False,
    ) -> list[dict[str, Any]]:
        """Send an HTTP request, sign if `auth=True`, validate OKX response envelope, and return `data`."""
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
        uid = (self._main_uid or self._uid) if bucket == "spot_manual_borrow_repay" else self._uid
        identity_key = build_identity_key(auth=auth, api_key=self.credentials.api_key, uid=uid)
        if self.rate_limiter is not None:
            await self.rate_limiter.acquire(bucket, identity_key)

        headers: dict[str, str] = {"Content-Type": "application/json"}
        if self.credentials.simulated:
            headers["x-simulated-trading"] = "1"

        if auth:
            ts = self._timestamp_provider()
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

        try:
            response = await self._client.request(
                method=method.upper(),
                url=request_path,
                headers=headers,
                content=body_str.encode("utf-8") if body_str else None,
            )
        except (httpx.TimeoutException, httpx.RequestError) as exc:
            raise NetworkTransientError(
                f"OKX HTTP transport error: {exc}",
                outcome_unknown=True,
            ) from exc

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
            return []
        if not isinstance(data, list):
            raise GatewayError(f"Unexpected OKX `data` field type: {type(data).__name__}")
        return data
