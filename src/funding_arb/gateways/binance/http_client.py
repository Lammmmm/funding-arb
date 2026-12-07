"""Async HTTP client and HMAC-SHA256 signer for Binance Spot, USD-M Futures (FAPI), and PAPI."""

from collections.abc import Callable
import hashlib
import hmac
import time
from typing import Any
from urllib.parse import urlencode

import httpx

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import AccountMode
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
from funding_arb.gateways.binance.constants import (
    BINANCE_ERR_INSUFFICIENT_MARGIN_CODES,
    BINANCE_ERR_ORDER_NOT_FOUND_CODES,
    BINANCE_ERR_PERMISSION_DENIED_CODES,
    BINANCE_ERR_POST_ONLY_CODES,
    BINANCE_ERR_RATE_LIMIT_CODES,
    BINANCE_ERR_TRANSIENT_CODES,
    BINANCE_FAPI_REST_URL,
    BINANCE_FAPI_TESTNET_REST_URL,
    BINANCE_PAPI_REST_URL,
    BINANCE_SPOT_REST_URL,
    BINANCE_SPOT_TESTNET_REST_URL,
)


def default_ts_ms() -> int:
    return int(time.time() * 1000)


def sign_binance_query(query: str, api_secret: str) -> str:
    """Compute hex HMAC-SHA256 signature for Binance query/body string."""
    return hmac.new(
        api_secret.encode("utf-8"),
        query.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def raise_for_binance_error(code: int, msg: str, *, outcome_unknown: bool = False) -> None:
    """Map a Binance error code/message into the unified gateway exception hierarchy."""
    text = f"Binance API error [{code}]: {msg}" if msg else f"Binance API error [{code}]"
    lower_msg = (msg or "").lower()

    if code in BINANCE_ERR_RATE_LIMIT_CODES:
        raise RateLimitError(text, code=str(code))
    if code in BINANCE_ERR_POST_ONLY_CODES or (
        code == -2010 and ("immediately match" in lower_msg or "post only" in lower_msg)
    ):
        raise PostOnlyRejectedError(text, code=str(code))
    if code in BINANCE_ERR_INSUFFICIENT_MARGIN_CODES:
        raise InsufficientMarginError(text, code=str(code))
    if code in BINANCE_ERR_ORDER_NOT_FOUND_CODES:
        raise OrderNotFoundError(text, code=str(code))
    if code in BINANCE_ERR_PERMISSION_DENIED_CODES:
        raise PermissionDeniedError(text, code=str(code))
    if code in BINANCE_ERR_TRANSIENT_CODES:
        raise NetworkTransientError(text, code=str(code), outcome_unknown=outcome_unknown)
    raise GatewayError(
        text,
        code=str(code),
        retryable=False,
        outcome_unknown=outcome_unknown,
    )


class BinanceHttpClient:
    """Async httpx wrapper routing Spot / FAPI / PAPI / SAPI with HMAC-SHA256 signing."""

    def __init__(
        self,
        credentials: ExchangeCredentials,
        *,
        account_mode: AccountMode = AccountMode.PORTFOLIO_MARGIN,
        recv_window_ms: int = 5000,
        timeout_sec: float = 10.0,
        transport: httpx.AsyncBaseTransport | None = None,
        timestamp_provider: Callable[[], int] | None = None,
    ) -> None:
        if not isinstance(credentials.simulated, bool):
            raise ConfigValidationError(
                f"credentials.simulated must be bool, got {credentials.simulated!r}"
            )
        self.credentials = credentials
        self.account_mode = account_mode
        self.recv_window_ms = recv_window_ms
        self.timeout_sec = timeout_sec
        self._transport = transport
        self._timestamp_provider = timestamp_provider or default_ts_ms
        self._client: httpx.AsyncClient | None = None

    async def connect(self) -> None:
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=self.timeout_sec,
                transport=self._transport,
            )

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    def resolve_base_url(self, target: str, *, auth: bool) -> str:
        t = target.lower()
        if not auth:
            if t == "fapi":
                return BINANCE_FAPI_REST_URL
            if t == "papi":
                return BINANCE_PAPI_REST_URL
            return BINANCE_SPOT_REST_URL

        if self.credentials.simulated:
            if t in {"fapi", "papi"}:
                return BINANCE_FAPI_TESTNET_REST_URL
            return BINANCE_SPOT_TESTNET_REST_URL

        if t == "fapi":
            return BINANCE_FAPI_REST_URL
        if t == "papi":
            return BINANCE_PAPI_REST_URL
        return BINANCE_SPOT_REST_URL

    async def request(
        self,
        method: str,
        target: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        auth: bool = False,
        signed: bool | None = None,
    ) -> Any:
        if self._client is None:
            await self.connect()
        assert self._client is not None

        verb = method.upper()
        base_url = self.resolve_base_url(target, auth=auth).rstrip("/")
        url = f"{base_url}{path}"
        is_mutating = verb in {"POST", "PUT", "DELETE"}
        need_sig = auth if signed is None else signed

        headers: dict[str, str] = {}
        query_items: list[tuple[str, str]] = []
        if params:
            for k, v in params.items():
                if v is not None:
                    query_items.append((str(k), str(v)))

        if auth:
            if not self.credentials.api_key:
                raise ConfigValidationError(
                    "BINANCE_API_KEY is required for authenticated Binance requests."
                )
            headers["X-MBX-APIKEY"] = self.credentials.api_key
            if need_sig:
                if not self.credentials.api_secret:
                    raise ConfigValidationError(
                        "BINANCE_API_SECRET is required for signed Binance requests."
                    )
                query_items.append(("recvWindow", str(self.recv_window_ms)))
                query_items.append(("timestamp", str(self._timestamp_provider())))
                query_str = urlencode(query_items)
                sig = sign_binance_query(query_str, self.credentials.api_secret)
                query_items.append(("signature", sig))

        final_query = urlencode(query_items)
        full_url = f"{url}?{final_query}" if final_query else url

        try:
            resp = await self._client.request(verb, full_url, headers=headers)
        except httpx.TimeoutException as exc:
            raise NetworkTransientError(
                f"Binance HTTP timeout ({verb} {path}): {exc}",
                outcome_unknown=is_mutating,
            ) from exc
        except httpx.RequestError as exc:
            raise NetworkTransientError(
                f"Binance HTTP request error ({verb} {path}): {exc}",
                outcome_unknown=is_mutating,
            ) from exc

        if resp.status_code in {418, 429}:
            raise RateLimitError(
                f"Binance HTTP {resp.status_code} rate limit on {verb} {path}: {resp.text}",
                code=str(resp.status_code),
            )
        if resp.status_code >= 500:
            raise NetworkTransientError(
                f"Binance HTTP {resp.status_code} server error on {verb} {path}: {resp.text}",
                code=str(resp.status_code),
                outcome_unknown=is_mutating,
            )

        try:
            payload = resp.json()
        except ValueError as exc:
            if resp.status_code in {401, 403}:
                raise PermissionDeniedError(
                    f"Binance HTTP {resp.status_code} on {verb} {path}: {resp.text}",
                    code=str(resp.status_code),
                ) from exc
            if resp.status_code >= 400:
                raise GatewayError(
                    f"Binance HTTP {resp.status_code} on {verb} {path}: {resp.text}",
                    code=str(resp.status_code),
                ) from exc
            raise GatewayError(
                f"Binance invalid JSON response on {verb} {path}: {resp.text}"
            ) from exc

        if isinstance(payload, dict) and "code" in payload and int(payload["code"]) != 0:
            raise_for_binance_error(
                int(payload["code"]),
                str(payload.get("msg") or ""),
                outcome_unknown=False,
            )

        if resp.status_code in {401, 403}:
            raise PermissionDeniedError(
                f"Binance HTTP {resp.status_code} on {verb} {path}: {resp.text}",
                code=str(resp.status_code),
            )
        if resp.status_code >= 400:
            raise GatewayError(
                f"Binance HTTP {resp.status_code} on {verb} {path}: {resp.text}",
                code=str(resp.status_code),
            )
        return payload

    async def get(
        self,
        target: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        auth: bool = False,
        signed: bool | None = None,
    ) -> Any:
        return await self.request(
            "GET", target, path, params=params, auth=auth, signed=signed
        )

    async def post(
        self,
        target: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        auth: bool = True,
        signed: bool | None = None,
    ) -> Any:
        return await self.request(
            "POST", target, path, params=params, auth=auth, signed=signed
        )

    async def put(
        self,
        target: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        auth: bool = True,
        signed: bool | None = None,
    ) -> Any:
        return await self.request(
            "PUT", target, path, params=params, auth=auth, signed=signed
        )

    async def delete(
        self,
        target: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        auth: bool = True,
        signed: bool | None = None,
    ) -> Any:
        return await self.request(
            "DELETE", target, path, params=params, auth=auth, signed=signed
        )
