"""Binance WebSocket & ListenKey Manager for Spot, USD-M Perp, and PAPI streams."""

import asyncio
from collections.abc import Callable
from contextlib import suppress
import json
from typing import Any

from loguru import logger

try:
    from websockets.asyncio.client import connect as default_ws_connect
except ImportError:  # pragma: no cover - fallback for older websockets versions
    from websockets import connect as default_ws_connect  # type: ignore[assignment]

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.core.enums import AccountMode, InstrumentType, LegRole, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import InstrumentMeta, OrderBookSnapshot, PriceLevel, now_ms
from funding_arb.gateways.binance.constants import (
    BINANCE_FAPI_TESTNET_WS_URL,
    BINANCE_FAPI_WS_URL,
    BINANCE_PAPI_WS_URL,
    BINANCE_SPOT_TESTNET_WS_URL,
    BINANCE_SPOT_WS_URL,
)
from funding_arb.gateways.binance.mapper import (
    _dec,
    parse_binance_ws_execution_report,
    parse_binance_ws_order_trade_update,
)


def _combined_stream_url(base_ws_url: str, streams: list[str]) -> str:
    root = base_ws_url.rstrip("/")
    if root.endswith("/ws"):
        root = root[:-3]
    return f"{root}/stream?streams={'/'.join(streams)}"


class BinanceWsManager:
    """
    Manages Binance Public depth5 streams (Spot + USD-M Perp) and User Data Streams
    with `listenKey` creation + 25-minute keepalive renewal.
    """

    def __init__(
        self,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        account_mode: AccountMode = AccountMode.PORTFOLIO_MARGIN,
        connect_fn: Callable[..., Any] | None = None,
        listen_key_renew_sec: float = 25 * 60.0,
        reconnect_base_delay_sec: float = 1.0,
        reconnect_max_delay_sec: float = 30.0,
    ) -> None:
        self.credentials = credentials
        self.event_bus = event_bus
        self.account_mode = account_mode
        self._connect_fn = connect_fn or default_ws_connect
        self.listen_key_renew_sec = listen_key_renew_sec
        self.reconnect_base_delay_sec = reconnect_base_delay_sec
        self.reconnect_max_delay_sec = reconnect_max_delay_sec

        self._running = False
        self._tasks: list[asyncio.Task[None]] = []
        self._meta_by_key: dict[tuple[str, InstrumentType], InstrumentMeta] = {}
        self._order_roles: dict[str, LegRole] = {}
        self._order_inst_types: dict[str, InstrumentType] = {}

    def register_instrument_meta(self, meta: InstrumentMeta) -> None:
        self._meta_by_key[(meta.symbol.upper(), meta.inst_type)] = meta

    def register_order_role(
        self,
        client_order_id: str,
        role: LegRole,
        inst_type: InstrumentType | None = None,
    ) -> None:
        if client_order_id:
            self._order_roles[client_order_id] = role
            if inst_type is not None:
                self._order_inst_types[client_order_id] = inst_type

    def _lookup_meta(self, symbol: str, inst_type: InstrumentType) -> InstrumentMeta | None:
        sym = symbol.upper()
        meta = self._meta_by_key.get((sym, inst_type))
        if meta is not None:
            return meta
        if inst_type == InstrumentType.MARGIN:
            return self._meta_by_key.get((sym, InstrumentType.SPOT))
        if inst_type == InstrumentType.SPOT:
            return self._meta_by_key.get((sym, InstrumentType.MARGIN))
        return None

    async def start(self) -> None:
        self._running = True

    async def stop(self) -> None:
        self._running = False
        for task in list(self._tasks):
            if not task.done():
                task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    async def handle_public_depth_message(
        self,
        payload: dict[str, Any],
        *,
        symbol: str,
        inst_type: InstrumentType,
    ) -> OrderBookSnapshot:
        """Normalize a Spot or USD-M Futures partial depth payload and publish onto `event_bus`."""
        data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        raw_bids = data.get("bids") if data.get("bids") is not None else data.get("b", [])
        raw_asks = data.get("asks") if data.get("asks") is not None else data.get("a", [])
        bids = tuple(PriceLevel(price=_dec(r[0]), qty_base=_dec(r[1])) for r in raw_bids)
        asks = tuple(PriceLevel(price=_dec(r[0]), qty_base=_dec(r[1])) for r in raw_asks)
        ts_raw = data.get("T") or data.get("E")
        ts_ms = int(ts_raw) if ts_raw not in (None, "") else now_ms()
        snap = OrderBookSnapshot(
            venue=VenueId.BINANCE,
            symbol=symbol.upper(),
            bids=bids,
            asks=asks,
            ts_ms=ts_ms,
            inst_type=inst_type,
        )
        await self.event_bus.publish(snap)
        return snap

    async def handle_private_message(self, payload: dict[str, Any]) -> None:
        """Dispatch `executionReport` and `ORDER_TRADE_UPDATE` WS events onto `event_bus`."""
        data = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        event_type = str(data.get("e") or "")

        if event_type == "executionReport":
            sym = str(data.get("s") or "").upper()
            cid = str(data.get("C") or data.get("c") or "")
            inst_type = self._order_inst_types.get(cid, InstrumentType.SPOT)
            meta = self._lookup_meta(sym, inst_type)
            if meta is None:
                return
            role = self._order_roles.get(cid, LegRole.MAKER)
            order_state, fill_event = parse_binance_ws_execution_report(
                data, meta, leg_role=role
            )
            await self.event_bus.publish(order_state)
            if fill_event is not None:
                await self.event_bus.publish(fill_event)
            return

        if event_type == "ORDER_TRADE_UPDATE":
            o = data.get("o") if isinstance(data.get("o"), dict) else data
            sym = str(o.get("s") or "").upper()
            cid = str(o.get("c") or "")
            meta = self._lookup_meta(sym, InstrumentType.PERP)
            if meta is None:
                return
            role = self._order_roles.get(cid, LegRole.TAKER)
            order_state, fill_event = parse_binance_ws_order_trade_update(
                data, meta, leg_role=role
            )
            await self.event_bus.publish(order_state)
            if fill_event is not None:
                await self.event_bus.publish(fill_event)

    async def subscribe_books(self, instruments: list[tuple[str, InstrumentType]]) -> None:
        self._running = True
        spot_syms = sorted({sym.upper() for sym, inst in instruments if inst != InstrumentType.PERP})
        perp_syms = sorted({sym.upper() for sym, inst in instruments if inst == InstrumentType.PERP})

        if spot_syms:
            base_url = (
                BINANCE_SPOT_TESTNET_WS_URL if self.credentials.simulated else BINANCE_SPOT_WS_URL
            )
            streams = [f"{s.lower()}@depth5@100ms" for s in spot_syms]
            url = _combined_stream_url(base_url, streams)
            self._tasks.append(
                asyncio.create_task(
                    self._run_depth_loop(url, InstrumentType.SPOT),
                    name="binance-spot-depth-ws",
                )
            )
        if perp_syms:
            base_url = (
                BINANCE_FAPI_TESTNET_WS_URL if self.credentials.simulated else BINANCE_FAPI_WS_URL
            )
            streams = [f"{s.lower()}@depth5@100ms" for s in perp_syms]
            url = _combined_stream_url(base_url, streams)
            self._tasks.append(
                asyncio.create_task(
                    self._run_depth_loop(url, InstrumentType.PERP),
                    name="binance-perp-depth-ws",
                )
            )

    async def subscribe_orders(
        self,
        instruments: list[tuple[str, InstrumentType]],
        *,
        http_client: Any = None,
    ) -> None:
        _ = instruments
        self._running = True
        if http_client is None:
            return

        if self.account_mode == AccountMode.PORTFOLIO_MARGIN and not self.credentials.simulated:
            self._tasks.append(
                asyncio.create_task(
                    self._run_user_stream_loop(
                        http_client=http_client,
                        target="papi",
                        listen_path="/papi/v1/listenKey",
                        ws_base=BINANCE_PAPI_WS_URL,
                    ),
                    name="binance-papi-user-ws",
                )
            )
            return

        spot_ws = (
            BINANCE_SPOT_TESTNET_WS_URL if self.credentials.simulated else BINANCE_SPOT_WS_URL
        )
        fapi_ws = (
            BINANCE_FAPI_TESTNET_WS_URL if self.credentials.simulated else BINANCE_FAPI_WS_URL
        )
        self._tasks.append(
            asyncio.create_task(
                self._run_user_stream_loop(
                    http_client=http_client,
                    target="spot",
                    listen_path="/api/v3/userDataStream",
                    ws_base=spot_ws,
                ),
                name="binance-spot-user-ws",
            )
        )
        self._tasks.append(
            asyncio.create_task(
                self._run_user_stream_loop(
                    http_client=http_client,
                    target="fapi",
                    listen_path="/fapi/v1/listenKey",
                    ws_base=fapi_ws,
                ),
                name="binance-fapi-user-ws",
            )
        )

    async def _run_depth_loop(self, url: str, inst_type: InstrumentType) -> None:
        delay = self.reconnect_base_delay_sec
        while self._running:
            try:
                async with self._connect_fn(url) as ws:
                    delay = self.reconnect_base_delay_sec
                    async for raw_msg in ws:
                        if not self._running:
                            break
                        payload = json.loads(raw_msg)
                        stream = str(payload.get("stream") or "")
                        sym = stream.split("@")[0].upper() if "@" in stream else str(payload.get("s") or "").upper()
                        if sym:
                            await self.handle_public_depth_message(
                                payload, symbol=sym, inst_type=inst_type
                            )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._running:
                    break
                logger.warning(f"Binance depth WS ({inst_type.value}) disconnected: {exc}")
                await asyncio.sleep(delay)
                delay = min(self.reconnect_max_delay_sec, delay * 2)

    async def _run_user_stream_loop(
        self,
        *,
        http_client: Any,
        target: str,
        listen_path: str,
        ws_base: str,
    ) -> None:
        delay = self.reconnect_base_delay_sec
        while self._running:
            keepalive_task: asyncio.Task[None] | None = None
            try:
                res = await http_client.post(target, listen_path, auth=True, signed=False)
                listen_key = str(res.get("listenKey") or "")
                if not listen_key:
                    raise RuntimeError(f"Empty listenKey from {target} {listen_path}")

                async def _renew(key: str = listen_key) -> None:
                    while self._running:
                        await asyncio.sleep(self.listen_key_renew_sec)
                        await http_client.put(
                            target,
                            listen_path,
                            params={"listenKey": key},
                            auth=True,
                            signed=False,
                        )

                keepalive_task = asyncio.create_task(_renew())
                ws_url = f"{ws_base.rstrip('/')}/{listen_key}"
                async with self._connect_fn(ws_url) as ws:
                    delay = self.reconnect_base_delay_sec
                    async for raw_msg in ws:
                        if not self._running:
                            break
                        await self.handle_private_message(json.loads(raw_msg))
            except asyncio.CancelledError:
                if keepalive_task is not None:
                    keepalive_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await keepalive_task
                raise
            except Exception as exc:
                if keepalive_task is not None:
                    keepalive_task.cancel()
                    with suppress(asyncio.CancelledError):
                        await keepalive_task
                if not self._running:
                    break
                logger.warning(f"Binance user WS ({target}) disconnected: {exc}")
                await asyncio.sleep(delay)
                delay = min(self.reconnect_max_delay_sec, delay * 2)
