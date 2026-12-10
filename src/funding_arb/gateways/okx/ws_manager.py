"""OKX V5 WebSocket Manager (Public `books5` + Private `orders` channels)."""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
import json
import time
from typing import Any

from loguru import logger

try:
    from websockets.asyncio.client import connect as default_ws_connect
except ImportError:  # pragma: no cover - fallback for older websockets versions
    from websockets import connect as default_ws_connect  # type: ignore[assignment]

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import InstrumentType, LegRole, LegType, OrderType
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import ConfigValidationError, GatewayError
from funding_arb.core.types import InstrumentMeta
from funding_arb.gateways.okx.constants import (
    OKX_DEMO_WS_PRIVATE_URL,
    OKX_DEMO_WS_PUBLIC_URL,
    OKX_WS_PRIVATE_URL,
    OKX_WS_PUBLIC_URL,
)
from funding_arb.gateways.okx.http_client import sign_okx_request
from funding_arb.gateways.okx.mapper import (
    OKX_INST_TYPE_REVERSE_MAP,
    parse_okx_fill_event,
    parse_okx_order_state,
    parse_okx_orderbook,
)

SubKey = tuple[tuple[str, str], ...]


def _sub_key(arg: dict[str, str]) -> SubKey:
    return tuple(sorted((str(k), str(v)) for k, v in arg.items()))


def _arg_matches_key(ack_arg: dict[str, Any], key: SubKey) -> bool:
    return all(str(ack_arg.get(k, "")) == v for k, v in key)


class OkxWsManager:
    """
    Manages OKX V5 Public (`books5`) and Private (`orders`) WebSocket connections.

    Features:
    - Automatic live vs. demo endpoint selection based on `credentials.simulated`.
    - Private WS HMAC-SHA256 authentication (`/users/self/verify`).
    - Subscription confirmation synchronization (`subscribe_books` / `subscribe_orders` wait for server ack).
    - 20-second idle `"ping"` / `"pong"` application-level heartbeat.
    - Exponential backoff reconnection with automatic subscription replay.
    - Normalization of `books5` -> `OrderBookSnapshot` and `orders` -> `FillEvent` + `OrderState`.
    """

    def __init__(
        self,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        connect_fn: Callable[..., Any] | None = None,
        heartbeat_interval_sec: float = 20.0,
        pong_timeout_sec: float = 10.0,
        subscribe_timeout_sec: float = 10.0,
        reconnect_base_delay_sec: float = 1.0,
        reconnect_max_delay_sec: float = 30.0,
        meta_registry: dict[tuple[str, InstrumentType], InstrumentMeta] | None = None,
        on_disconnect: Callable[[bool], Any] | None = None,
        on_reconnect: Callable[[bool], Any] | None = None,
        timestamp_provider: Callable[[], str] | None = None,
        sync_time: Callable[..., Awaitable[None]] | None = None,
    ) -> None:
        if not isinstance(credentials.simulated, bool):
            raise ConfigValidationError(
                f"credentials.simulated must be bool, got {credentials.simulated!r}"
            )
        self.credentials = credentials
        self.event_bus = event_bus
        self._connect_fn = connect_fn or default_ws_connect
        self.heartbeat_interval_sec = heartbeat_interval_sec
        self.pong_timeout_sec = pong_timeout_sec
        self.subscribe_timeout_sec = subscribe_timeout_sec
        self.reconnect_base_delay_sec = reconnect_base_delay_sec
        self.reconnect_max_delay_sec = reconnect_max_delay_sec
        self._on_disconnect = on_disconnect
        self._on_reconnect = on_reconnect
        self._timestamp_provider = timestamp_provider or (lambda: str(time.time_ns() // 1_000_000_000))
        self._sync_time = sync_time

        self._running = False
        self._public_task: asyncio.Task[None] | None = None
        self._private_task: asyncio.Task[None] | None = None
        self._public_ws: Any = None
        self._private_ws: Any = None
        self._private_authed = False

        self._public_subs: list[dict[str, str]] = []
        self._private_subs: list[dict[str, str]] = []
        self._public_ack_events: dict[SubKey, asyncio.Event] = {}
        self._private_ack_events: dict[SubKey, asyncio.Event] = {}
        self._public_sub_errors: dict[SubKey, str] = {}
        self._private_sub_errors: dict[SubKey, str] = {}

        self._meta_by_key: dict[tuple[str, InstrumentType], InstrumentMeta] = {}
        self._meta_by_symbol: dict[str, InstrumentMeta] = {}
        if meta_registry:
            for meta in meta_registry.values():
                self.register_instrument_meta(meta)

        self._order_roles: dict[str, LegRole] = {}
        self._exchange_order_roles: dict[str, LegRole] = {}
        self._instrument_roles: dict[tuple[str, InstrumentType], LegRole] = {}
        self._on_account_push: Callable[[dict[str, Any]], Any] | None = None
        self._on_positions_push: Callable[[list[dict[str, Any]]], Any] | None = None

    def set_account_callbacks(
        self,
        *,
        on_account: Callable[[dict[str, Any]], Any] | None = None,
        on_positions: Callable[[list[dict[str, Any]]], Any] | None = None,
    ) -> None:
        self._on_account_push = on_account
        self._on_positions_push = on_positions

    @property
    def trading_streams_ready(self) -> bool:
        events = (*self._private_ack_events.values(), *self._public_ack_events.values())
        return bool(self._public_ws is not None and self._private_authed and events
                    and not self._private_sub_errors and not self._public_sub_errors
                    and all(event.is_set() for event in events))

    @property
    def public_url(self) -> str:
        return OKX_DEMO_WS_PUBLIC_URL if self.credentials.simulated else OKX_WS_PUBLIC_URL

    @property
    def private_url(self) -> str:
        return OKX_DEMO_WS_PRIVATE_URL if self.credentials.simulated else OKX_WS_PRIVATE_URL

    @property
    def is_public_connected(self) -> bool:
        return self._public_ws is not None

    @property
    def is_private_connected(self) -> bool:
        return self._private_ws is not None and self._private_authed

    def set_connection_callbacks(
        self,
        *,
        on_disconnect: Callable[[bool], Any] | None = None,
        on_reconnect: Callable[[bool], Any] | None = None,
    ) -> None:
        self._on_disconnect = on_disconnect
        self._on_reconnect = on_reconnect

    def register_instrument_meta(self, meta: InstrumentMeta) -> None:
        """Register normalized instrument metadata for WS message decoding."""
        self._meta_by_key[(meta.symbol, meta.inst_type)] = meta
        self._meta_by_symbol[meta.symbol] = meta

    def register_order_role(self, client_order_id: str, role: LegRole) -> None:
        """Associate a `client_order_id` with `MAKER` or `TAKER` for `FillEvent` tagging."""
        if client_order_id:
            self._order_roles[client_order_id] = role

    def register_exchange_order_role(self, exchange_order_id: str, role: LegRole) -> None:
        """Associate an `exchange_order_id` with `MAKER` or `TAKER` for `FillEvent` tagging."""
        if exchange_order_id:
            self._exchange_order_roles[exchange_order_id] = role

    def register_instrument_role(
        self, symbol: str, inst_type: InstrumentType, role: LegRole
    ) -> None:
        """Register default `LegRole` for an instrument when `clOrdId` is not pre-registered."""
        self._instrument_roles[(symbol, inst_type)] = role

    def build_ws_login_payload(self, timestamp: str | None = None) -> dict[str, Any]:
        """Build OKX V5 Private WS HMAC-SHA256 login frame."""
        ts = timestamp or self._timestamp_provider()
        sign = sign_okx_request(
            timestamp=ts,
            method="GET",
            request_path="/users/self/verify",
            body="",
            api_secret=self.credentials.api_secret,
        )
        return {
            "op": "login",
            "args": [
                {
                    "apiKey": self.credentials.api_key,
                    "passphrase": self.credentials.passphrase,
                    "timestamp": ts,
                    "sign": sign,
                }
            ],
        }

    async def start(self) -> None:
        """Start background Public and Private WS connection loops."""
        self._running = True
        self._ensure_public_task()
        self._ensure_private_task()

    async def stop(self) -> None:
        """Stop WS loops and close active sockets gracefully."""
        self._running = False
        self._private_authed = False

        for ws in (self._public_ws, self._private_ws):
            if ws is not None:
                with suppress(Exception):
                    await ws.close()

        for task in (self._public_task, self._private_task):
            if task is not None and not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

        self._public_task = None
        self._private_task = None
        self._public_ws = None
        self._private_ws = None

    async def subscribe_books(
        self,
        instruments: list[tuple[str, InstrumentType]],
        *,
        timeout_sec: float | None = None,
    ) -> None:
        """Subscribe to `books5` channel and await server confirmation."""
        if not instruments:
            return

        new_args: list[dict[str, str]] = []
        target_keys: list[SubKey] = []
        for symbol, _ in instruments:
            arg = {"channel": "books5", "instId": symbol}
            key = _sub_key(arg)
            target_keys.append(key)
            self._public_sub_errors.pop(key, None)
            if key not in self._public_ack_events:
                self._public_ack_events[key] = asyncio.Event()
            if arg not in self._public_subs:
                self._public_subs.append(arg)
                new_args.append(arg)

        self._running = True
        self._ensure_public_task()
        if new_args and self._public_ws is not None:
            with suppress(Exception):
                await self._public_ws.send(json.dumps({"op": "subscribe", "args": new_args}))

        await self._await_subscriptions(
            target_keys=target_keys,
            ack_events=self._public_ack_events,
            sub_errors=self._public_sub_errors,
            channel_label="public books5",
            timeout_sec=timeout_sec,
        )

    async def subscribe_orders(
        self,
        instruments: list[tuple[str, InstrumentType]],
        *,
        timeout_sec: float | None = None,
    ) -> None:
        """Subscribe to private `orders` channel, authenticate if needed, and await confirmation."""
        if not instruments:
            return

        new_args: list[dict[str, str]] = []
        target_keys: list[SubKey] = []
        for symbol, inst_type in instruments:
            okx_inst_type = (
                "SPOT"
                if inst_type == InstrumentType.SPOT
                else "MARGIN"
                if inst_type == InstrumentType.MARGIN
                else "SWAP"
            )
            arg = {"channel": "orders", "instType": okx_inst_type, "instId": symbol}
            key = _sub_key(arg)
            target_keys.append(key)
            self._private_sub_errors.pop(key, None)
            if key not in self._private_ack_events:
                self._private_ack_events[key] = asyncio.Event()
            if arg not in self._private_subs:
                self._private_subs.append(arg)
                new_args.append(arg)

        self._running = True
        self._ensure_private_task()
        if new_args and self._private_ws is not None and self._private_authed:
            with suppress(Exception):
                await self._private_ws.send(json.dumps({"op": "subscribe", "args": new_args}))

        await self._await_subscriptions(
            target_keys=target_keys,
            ack_events=self._private_ack_events,
            sub_errors=self._private_sub_errors,
            channel_label="private orders",
            timeout_sec=timeout_sec,
        )

    async def subscribe_account_and_positions(self, *, timeout_sec: float | None = None) -> None:
        """Subscribe to private `account` and `positions` (SWAP) channels."""
        args = [{"channel": "account"}, {"channel": "positions", "instType": "SWAP"}]
        new_args: list[dict[str, str]] = []
        target_keys: list[SubKey] = []
        for arg in args:
            key = _sub_key(arg)
            target_keys.append(key)
            self._private_sub_errors.pop(key, None)
            if key not in self._private_ack_events:
                self._private_ack_events[key] = asyncio.Event()
            if arg not in self._private_subs:
                self._private_subs.append(arg)
                new_args.append(arg)

        self._running = True
        self._ensure_private_task()
        if new_args and self._private_ws is not None and self._private_authed:
            with suppress(Exception):
                await self._private_ws.send(json.dumps({"op": "subscribe", "args": new_args}))

        await self._await_subscriptions(
            target_keys=target_keys,
            ack_events=self._private_ack_events,
            sub_errors=self._private_sub_errors,
            channel_label="private account/positions",
            timeout_sec=timeout_sec,
        )

    async def _await_subscriptions(
        self,
        *,
        target_keys: list[SubKey],
        ack_events: dict[SubKey, asyncio.Event],
        sub_errors: dict[SubKey, str],
        channel_label: str,
        timeout_sec: float | None,
    ) -> None:
        eff_timeout = self.subscribe_timeout_sec if timeout_sec is None else timeout_sec
        events = [ack_events[k] for k in target_keys]
        try:
            await asyncio.wait_for(
                asyncio.gather(*(ev.wait() for ev in events)),
                timeout=eff_timeout,
            )
        except asyncio.TimeoutError as exc:
            raise GatewayError(
                f"OKX {channel_label} WS subscribe confirmation timed out after {eff_timeout:.2f}s"
            ) from exc

        for key in target_keys:
            if key in sub_errors:
                raise GatewayError(f"OKX {channel_label} WS subscribe failed: {sub_errors[key]}")

    def _ensure_public_task(self) -> None:
        if self._public_task is None or self._public_task.done():
            self._public_task = asyncio.create_task(
                self._run_ws_loop(is_private=False), name="okx-ws-public"
            )

    def _ensure_private_task(self) -> None:
        if self._private_task is None or self._private_task.done():
            self._private_task = asyncio.create_task(
                self._run_ws_loop(is_private=True), name="okx-ws-private"
            )

    async def _run_ws_loop(self, *, is_private: bool) -> None:
        url = self.private_url if is_private else self.public_url
        label = "private" if is_private else "public"
        attempt = 0

        while self._running:
            try:
                async with self._connect_fn(url, ping_interval=None) as ws:
                    if is_private:
                        self._private_ws = ws
                        self._private_authed = False
                        try:
                            await self._authenticate_private(ws)
                        except GatewayError as auth_exc:
                            self._fail_pending_acks(
                                self._private_ack_events,
                                self._private_sub_errors,
                                str(auth_exc),
                            )
                            raise
                        self._private_authed = True
                        if self._private_subs:
                            if attempt > 0:
                                for ev in self._private_ack_events.values():
                                    ev.clear()
                            await ws.send(
                                json.dumps({"op": "subscribe", "args": list(self._private_subs)})
                            )
                    else:
                        self._public_ws = ws
                        if self._public_subs:
                            if attempt > 0:
                                for ev in self._public_ack_events.values():
                                    ev.clear()
                            await ws.send(
                                json.dumps({"op": "subscribe", "args": list(self._public_subs)})
                            )

                    was_reconnect = attempt > 0
                    attempt = 0
                    if was_reconnect and self._on_reconnect is not None:
                        with suppress(Exception):
                            res = self._on_reconnect(is_private)
                            if asyncio.iscoroutine(res):
                                await res
                    await self._recv_loop(ws, is_private=is_private)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._running:
                    break
                if self._on_disconnect is not None:
                    with suppress(Exception):
                        res = self._on_disconnect(is_private)
                        if asyncio.iscoroutine(res):
                            await res
                delay = min(
                    self.reconnect_base_delay_sec * (2**attempt),
                    self.reconnect_max_delay_sec,
                )
                attempt += 1
                logger.warning(
                    f"OKX {label} WS disconnected ({exc}); reconnecting in {delay:.2f}s"
                )
                await asyncio.sleep(delay)
            finally:
                if is_private:
                    self._private_ws = None
                    self._private_authed = False
                else:
                    self._public_ws = None

    async def _authenticate_private(self, ws: Any) -> None:
        if self._sync_time is not None:
            await self._sync_time(force=True)
        await ws.send(json.dumps(self.build_ws_login_payload()))
        deadline = time.monotonic() + self.pong_timeout_sec
        while self._running:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise GatewayError("OKX Private WS login timed out")
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            if text == "pong":
                continue
            payload = json.loads(text)
            if payload.get("event") == "login":
                if str(payload.get("code", "")) != "0":
                    raise GatewayError(
                        f"OKX Private WS login failed: {payload.get('msg', '')}",
                        code=str(payload.get("code", "")),
                    )
                return

    async def _recv_loop(self, ws: Any, *, is_private: bool) -> None:
        handler = self.handle_private_message if is_private else self.handle_public_message
        while self._running:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=self.heartbeat_interval_sec)
            except asyncio.TimeoutError:
                await ws.send("ping")
                await self._await_pong(ws, handler)
                continue

            text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            if text == "pong":
                continue
            await handler(text)

    async def _await_pong(
        self, ws: Any, handler: Callable[[str], Any]
    ) -> None:
        deadline = time.monotonic() + self.pong_timeout_sec
        while self._running:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise GatewayError("OKX WS heartbeat pong timeout")
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            text = raw.decode("utf-8") if isinstance(raw, bytes) else str(raw)
            if text == "pong":
                return
            await handler(text)

    def _ack_subscription(
        self,
        ack_arg: dict[str, Any],
        ack_events: dict[SubKey, asyncio.Event],
        sub_errors: dict[SubKey, str],
    ) -> None:
        for key, ev in ack_events.items():
            if _arg_matches_key(ack_arg, key):
                sub_errors.pop(key, None)
                ev.set()

    def _fail_pending_acks(
        self,
        ack_events: dict[SubKey, asyncio.Event],
        sub_errors: dict[SubKey, str],
        err_msg: str,
        ack_arg: dict[str, Any] | None = None,
    ) -> None:
        for key, ev in ack_events.items():
            if ack_arg:
                if _arg_matches_key(ack_arg, key):
                    sub_errors[key] = err_msg
                    ev.set()
            elif not ev.is_set():
                sub_errors[key] = err_msg
                ev.set()

    async def handle_public_message(self, raw_message: str) -> None:
        """Parse an OKX public WS frame and publish `OrderBookSnapshot` to `event_bus`."""
        if raw_message == "pong":
            return
        payload = json.loads(raw_message)
        event = payload.get("event")
        if event:
            if event == "subscribe":
                ack_arg = payload.get("arg") or {}
                self._ack_subscription(ack_arg, self._public_ack_events, self._public_sub_errors)
            elif event == "error":
                logger.warning(f"OKX public WS error event: {payload}")
                err_msg = f"[{payload.get('code', '')}] {payload.get('msg', 'subscribe error')}"
                ack_arg = payload.get("arg")
                self._fail_pending_acks(
                    self._public_ack_events,
                    self._public_sub_errors,
                    err_msg,
                    ack_arg if isinstance(ack_arg, dict) else None,
                )
            return

        arg = payload.get("arg") or {}
        channel = arg.get("channel")
        if channel != "books5":
            return

        symbol = str(arg.get("instId") or "")
        meta = self._resolve_meta(symbol, None)
        if meta is None:
            logger.warning(f"Ignoring books5 push for unregistered symbol {symbol}")
            return

        for item in payload.get("data", []):
            snapshot = parse_okx_orderbook(item, meta)
            await self.event_bus.publish(snapshot)

    async def handle_private_message(self, raw_message: str) -> None:
        """
        Parse an OKX private WS `orders` frame and publish `FillEvent` (first!) and `OrderState`.
        """
        if raw_message == "pong":
            return
        payload = json.loads(raw_message)
        event = payload.get("event")
        if event:
            if event == "subscribe":
                ack_arg = payload.get("arg") or {}
                self._ack_subscription(ack_arg, self._private_ack_events, self._private_sub_errors)
            elif event == "error":
                logger.warning(f"OKX private WS error event: {payload}")
                err_msg = f"[{payload.get('code', '')}] {payload.get('msg', 'subscribe error')}"
                ack_arg = payload.get("arg")
                self._fail_pending_acks(
                    self._private_ack_events,
                    self._private_sub_errors,
                    err_msg,
                    ack_arg if isinstance(ack_arg, dict) else None,
                )
            return

        arg = payload.get("arg") or {}
        channel = str(arg.get("channel") or "")
        if channel == "account":
            rows = payload.get("data") or []
            if rows and self._on_account_push is not None:
                res = self._on_account_push(rows[0])
                if asyncio.iscoroutine(res):
                    await res
            return
        if channel == "positions":
            rows = payload.get("data") or []
            if self._on_positions_push is not None:
                res = self._on_positions_push(rows)
                if asyncio.iscoroutine(res):
                    await res
            return
        if channel != "orders":
            return

        for item in payload.get("data", []):
            symbol = str(item.get("instId") or arg.get("instId") or "")
            raw_inst_type = str(item.get("instType") or arg.get("instType") or "").upper()
            inst_type = OKX_INST_TYPE_REVERSE_MAP.get(raw_inst_type)
            meta = self._resolve_meta(symbol, inst_type)
            if meta is None:
                logger.warning(
                    f"Ignoring private order push for unregistered {symbol} ({raw_inst_type})"
                )
                continue

            order_state = parse_okx_order_state(item, meta)
            leg_type = (
                LegType.PERP if meta.inst_type == InstrumentType.PERP else LegType.SPOT
            )
            leg_role = self._resolve_leg_role(
                item, order_state.client_order_id, meta, order_state.order_type
            )
            fill_event = parse_okx_fill_event(
                item,
                meta,
                leg_type=leg_type,
                leg_role=leg_role,
            )
            # CRITICAL ORDERING: Emit FillEvent BEFORE OrderState so ExposureAccumulator updates
            # before terminal OrderState releases any in-flight hedge lock.
            if fill_event is not None:
                await self.event_bus.publish(fill_event)
            await self.event_bus.publish(order_state)

    def _resolve_meta(
        self, symbol: str, inst_type: InstrumentType | None
    ) -> InstrumentMeta | None:
        if inst_type is not None:
            meta = self._meta_by_key.get((symbol, inst_type))
            if meta is not None:
                return meta
        return self._meta_by_symbol.get(symbol)

    def _resolve_leg_role(
        self,
        raw_item: dict[str, Any],
        client_order_id: str,
        meta: InstrumentMeta,
        order_type: OrderType,
    ) -> LegRole:
        if client_order_id and client_order_id in self._order_roles:
            return self._order_roles[client_order_id]
        exchange_order_id = str(raw_item.get("ordId") or "")
        if exchange_order_id and exchange_order_id in self._exchange_order_roles:
            return self._exchange_order_roles[exchange_order_id]

        tag = str(raw_item.get("tag") or "")
        if tag in {"arbtaker", "arb_taker"}:
            return LegRole.TAKER
        if tag in {"arbmaker", "arb_maker"}:
            return LegRole.MAKER

        if client_order_id.startswith("hdg"):
            return LegRole.TAKER
        if client_order_id.startswith("mkr"):
            return LegRole.MAKER

        inst_role = self._instrument_roles.get((meta.symbol, meta.inst_type))
        if inst_role is not None:
            return inst_role

        exec_type = str(raw_item.get("execType") or "")
        if exec_type == "M" or order_type == OrderType.POST_ONLY:
            return LegRole.MAKER
        if exec_type == "T" or order_type in {OrderType.MARKET, OrderType.IOC, OrderType.FOK}:
            return LegRole.TAKER
        return LegRole.MAKER
