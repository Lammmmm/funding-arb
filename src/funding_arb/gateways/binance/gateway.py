"""Binance Portfolio Margin (PAPI) & Classic Spot/USD-M Exchange Gateway."""

import asyncio
from contextlib import suppress
from decimal import Decimal
import time
from typing import Any

import httpx
from loguru import logger

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import (
    AccountMode,
    InstrumentType,
    LegRole,
    LegType,
    MarginMode,
    OrderSide,
    OrderStatus,
    OrderType,
    VenueId,
)
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.exceptions import (
    GatewayError,
    OrderNotFoundError,
    PreTradeCheckError,
)
from funding_arb.core.precision import base_qty_to_exchange_size, round_price_to_tick
from funding_arb.core.types import (
    AccountFeeRates,
    AccountHealth,
    AmendOrderRequest,
    BorrowRateSnapshot,
    CandleBar,
    FillEvent,
    FundingHistoryPoint,
    FundingSnapshot,
    InstrumentMeta,
    OrderBookSnapshot,
    OrderRequest,
    OrderState,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    TickerPriceSnapshot,
    extract_base_ccy,
    now_ms,
)
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.binance.constants import BINANCE_BAR_MAP
from funding_arb.gateways.binance.http_client import BinanceHttpClient
from funding_arb.gateways.binance.mapper import (
    build_binance_order_payload,
    parse_binance_classic_account_health,
    parse_binance_classic_balances,
    parse_binance_funding_history_point,
    parse_binance_funding_snapshot,
    parse_binance_instrument_meta,
    parse_binance_klines,
    parse_binance_order_state,
    parse_binance_orderbook,
    parse_binance_papi_account_health,
    parse_binance_papi_balances,
    parse_binance_rest_fill,
    parse_binance_ticker,
    parse_binance_trade_fee_rates,
    parse_binance_um_position,
)
from funding_arb.gateways.binance.ws_manager import BinanceWsManager


class BinanceExchangeGateway(BaseExchangeGateway):
    """
    Binance Gateway supporting:
    1. Portfolio Margin (`AccountMode.PORTFOLIO_MARGIN`, `/papi/v1/...`)
    2. Classic Split (`AccountMode.CLASSIC_SPLIT`, Spot/Cross-Margin + USD-M Futures)
    """

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        http_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.http = BinanceHttpClient(
            credentials=credentials,
            account_mode=config.account_mode,
            recv_window_ms=config.recv_window_ms,
            transport=http_transport,
        )
        self.ws = BinanceWsManager(
            credentials=credentials,
            event_bus=event_bus,
            account_mode=config.account_mode,
        )
        self._funding_interval_cache: dict[str, Decimal] = {}
        self._margin_markets_cache: tuple[float, set[str]] | None = None
        self._order_cache: dict[str, OrderState] = {}

    @property
    def _is_papi(self) -> bool:
        return self.config.account_mode == AccountMode.PORTFOLIO_MARGIN

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.BINANCE,
            supports_native_amend=True,
            supports_unified_margin=self._is_papi,
            supports_auto_borrow_repay=True,
            requires_internal_transfer=not self._is_papi,
        )

    async def connect(self) -> None:
        await self.http.connect()

    async def close(self) -> None:
        await self.ws.stop()
        await self.http.close()

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        sym = symbol.strip().upper()
        cache_key = (sym, inst_type)
        cached = self._meta_cache.get(cache_key)
        if cached is not None:
            return cached

        if inst_type == InstrumentType.PERP:
            data = await self.http.get("fapi", "/fapi/v1/exchangeInfo", auth=False)
            symbols = data.get("symbols", []) if isinstance(data, dict) else []
            for item in symbols:
                if str(item.get("symbol") or "").upper() == sym:
                    meta = parse_binance_instrument_meta(item, inst_type)
                    self._meta_cache[cache_key] = meta
                    self.ws.register_instrument_meta(meta)
                    return meta
            raise GatewayError(f"Binance USD-M Perp instrument not found: {sym}")

        data = await self.http.get(
            "spot",
            "/api/v3/exchangeInfo",
            params={"symbol": sym},
            auth=False,
        )
        symbols = data.get("symbols", []) if isinstance(data, dict) else []
        for item in symbols:
            if str(item.get("symbol") or "").upper() == sym:
                meta = parse_binance_instrument_meta(item, inst_type)
                self._meta_cache[cache_key] = meta
                self.ws.register_instrument_meta(meta)
                return meta
        raise GatewayError(f"Binance Spot instrument not found: {sym}")

    async def get_account_health(self) -> AccountHealth:
        if self._is_papi:
            raw = await self.http.get("papi", "/papi/v1/account", auth=True)
            return parse_binance_papi_account_health(raw)

        fapi_raw, spot_raw = await asyncio.gather(
            self.http.get("fapi", "/fapi/v2/account", auth=True),
            self.http.get("spot", "/api/v3/account", auth=True),
        )
        spot_usdt = Decimal("0")
        for b in spot_raw.get("balances", []):
            if str(b.get("asset") or "").upper() in {"USDT", "USDC", "FDUSD"}:
                spot_usdt += Decimal(str(b.get("free") or "0")) + Decimal(
                    str(b.get("locked") or "0")
                )
        return parse_binance_classic_account_health(fapi_raw, spot_usdt_equity=spot_usdt)

    async def get_account_health_and_balances(
        self,
    ) -> tuple[AccountHealth, dict[str, SpotBalanceSnapshot]]:
        if self._is_papi:
            acct_raw, bal_rows = await asyncio.gather(
                self.http.get("papi", "/papi/v1/account", auth=True),
                self.http.get("papi", "/papi/v1/balance", auth=True),
            )
            return parse_binance_papi_account_health(acct_raw), parse_binance_papi_balances(
                bal_rows if isinstance(bal_rows, list) else []
            )

        fapi_raw, spot_raw = await asyncio.gather(
            self.http.get("fapi", "/fapi/v2/account", auth=True),
            self.http.get("spot", "/api/v3/account", auth=True),
        )
        margin_raw: dict[str, Any] | None = None
        if not self.credentials.simulated:
            with suppress(Exception):
                margin_raw = await self.http.get(
                    "sapi", "/sapi/v1/margin/account", auth=True
                )
        balances = parse_binance_classic_balances(spot_raw, margin_raw)
        spot_usdt = sum(
            (b.equity_base for ccy, b in balances.items() if ccy in {"USDT", "USDC", "FDUSD"}),
            Decimal("0"),
        )
        return parse_binance_classic_account_health(
            fapi_raw, spot_usdt_equity=spot_usdt
        ), balances

    async def get_all_swap_positions(self) -> list[PerpPositionSnapshot]:
        if self._is_papi:
            rows = await self.http.get("papi", "/papi/v1/um/positionRisk", auth=True)
        else:
            rows = await self.http.get("fapi", "/fapi/v2/positionRisk", auth=True)

        non_zero = [
            r for r in (rows if isinstance(rows, list) else []) if Decimal(str(r.get("positionAmt") or "0")) != Decimal("0")
        ]
        positions: list[PerpPositionSnapshot] = []
        for row in non_zero:
            sym = str(row.get("symbol") or "").upper()
            if not sym.endswith("USDT"):
                continue
            meta = await self.get_instrument_meta(sym, InstrumentType.PERP)
            snap = parse_binance_um_position(row, meta)
            if snap is not None:
                positions.append(snap)
        return positions

    async def configure_account_for_arb(
        self,
        perp_symbol: str,
        leverage: int,
        margin_mode: MarginMode,
    ) -> None:
        sym = perp_symbol.strip().upper()
        if self._is_papi:
            pos_mode = await self.http.get(
                "papi", "/papi/v1/um/positionSide/dual", auth=True
            )
            if pos_mode.get("dualSidePosition") is True:
                try:
                    await self.http.post(
                        "papi",
                        "/papi/v1/um/positionSide/dual",
                        params={"dualSidePosition": "false"},
                        auth=True,
                    )
                except GatewayError as exc:
                    raise PreTradeCheckError(
                        f"Failed setting Binance PAPI one-way position mode: {exc}"
                    ) from exc
            await self.http.post(
                "papi",
                "/papi/v1/um/leverage",
                params={"symbol": sym, "leverage": str(leverage)},
                auth=True,
            )
            return

        pos_mode = await self.http.get("fapi", "/fapi/v1/positionSide/dual", auth=True)
        if pos_mode.get("dualSidePosition") is True:
            try:
                await self.http.post(
                    "fapi",
                    "/fapi/v1/positionSide/dual",
                    params={"dualSidePosition": "false"},
                    auth=True,
                )
            except GatewayError as exc:
                raise PreTradeCheckError(
                    f"Failed setting Binance FAPI one-way position mode: {exc}"
                ) from exc

        margin_str = "CROSSED" if margin_mode == MarginMode.CROSS else "ISOLATED"
        with suppress(GatewayError):
            await self.http.post(
                "fapi",
                "/fapi/v1/marginType",
                params={"symbol": sym, "marginType": margin_str},
                auth=True,
            )
        await self.http.post(
            "fapi",
            "/fapi/v1/leverage",
            params={"symbol": sym, "leverage": str(leverage)},
            auth=True,
        )

    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        sym = symbol.strip().upper()
        meta = await self.get_instrument_meta(sym, inst_type)
        if inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN}:
            _, balances = await self.get_account_health_and_balances()
            bal = balances.get(meta.base_ccy.upper())
            return bal.equity_base if bal is not None else Decimal("0")

        if self._is_papi:
            rows = await self.http.get(
                "papi",
                "/papi/v1/um/positionRisk",
                params={"symbol": sym},
                auth=True,
            )
        else:
            rows = await self.http.get(
                "fapi",
                "/fapi/v2/positionRisk",
                params={"symbol": sym},
                auth=True,
            )
        total = Decimal("0")
        for row in rows if isinstance(rows, list) else []:
            snap = parse_binance_um_position(row, meta)
            if snap is not None:
                total += snap.position_base
        return total

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        sym = symbol.strip().upper()
        meta = await self.get_instrument_meta(sym, inst_type)
        valid_limit = min((n for n in (5, 10, 20, 50, 100) if n >= depth), default=20)
        if inst_type == InstrumentType.PERP:
            raw = await self.http.get(
                "fapi",
                "/fapi/v1/depth",
                params={"symbol": sym, "limit": str(valid_limit)},
                auth=False,
            )
        else:
            raw = await self.http.get(
                "spot",
                "/api/v3/depth",
                params={"symbol": sym, "limit": str(valid_limit)},
                auth=False,
            )
        return parse_binance_orderbook(raw, meta)

    async def _load_funding_intervals(self) -> dict[str, Decimal]:
        if self._funding_interval_cache:
            return self._funding_interval_cache
        with suppress(GatewayError):
            rows = await self.http.get("fapi", "/fapi/v1/fundingInfo", auth=False)
            for row in rows if isinstance(rows, list) else []:
                sym = str(row.get("symbol") or "").upper()
                hrs = row.get("fundingIntervalHours")
                if sym and hrs not in (None, ""):
                    self._funding_interval_cache[sym] = Decimal(str(hrs))
        return self._funding_interval_cache

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        sym = perp_symbol.strip().upper()
        intervals, raw = await asyncio.gather(
            self._load_funding_intervals(),
            self.http.get(
                "fapi",
                "/fapi/v1/premiumIndex",
                params={"symbol": sym},
                auth=False,
            ),
        )
        interval = intervals.get(sym, Decimal("8"))
        row = raw[0] if isinstance(raw, list) and raw else raw
        if not isinstance(row, dict):
            raise GatewayError(f"Binance premiumIndex returned empty data for {sym}")
        return parse_binance_funding_snapshot(row, interval_hours=interval)

    async def get_all_funding_snapshots(
        self, symbols: list[str] | None = None
    ) -> dict[str, FundingSnapshot]:
        intervals, rows = await asyncio.gather(
            self._load_funding_intervals(),
            self.http.get("fapi", "/fapi/v1/premiumIndex", auth=False),
        )
        target_set = {s.upper() for s in symbols} if symbols else None
        out: dict[str, FundingSnapshot] = {}
        for row in rows if isinstance(rows, list) else []:
            sym = str(row.get("symbol") or "").upper()
            if not sym:
                continue
            if target_set is not None and sym not in target_set:
                continue
            out[sym] = parse_binance_funding_snapshot(
                row, interval_hours=intervals.get(sym, Decimal("8"))
            )
        return out

    async def list_usdt_swap_markets(self) -> list[dict[str, Any]]:
        """Fetch live USDT-margined perpetual symbols normalized with `instId` & `ctValCcy`."""
        data = await self.http.get("fapi", "/fapi/v1/exchangeInfo", auth=False)
        symbols = data.get("symbols", []) if isinstance(data, dict) else []
        out: list[dict[str, Any]] = []
        for item in symbols:
            if (
                str(item.get("contractType") or "").upper() == "PERPETUAL"
                and str(item.get("quoteAsset") or "").upper() == "USDT"
                and str(item.get("status") or "").upper() == "TRADING"
            ):
                sym = str(item["symbol"]).upper()
                base_ccy = str(item.get("baseAsset") or extract_base_ccy(sym)).upper()
                out.append({"instId": sym, "ctValCcy": base_ccy, **item})
        return out

    async def list_usdt_margin_markets(self) -> set[str]:
        """Fetch all live USDT spot pairs where Binance allows margin trading (`isMarginTradingAllowed`)."""
        now_mono = time.monotonic()
        if (
            self._margin_markets_cache is not None
            and (now_mono - self._margin_markets_cache[0]) < 300.0
        ):
            return set(self._margin_markets_cache[1])

        data = await self.http.get("spot", "/api/v3/exchangeInfo", auth=False)
        symbols = data.get("symbols", []) if isinstance(data, dict) else []
        pairs = {
            str(item.get("symbol") or "").upper()
            for item in symbols
            if str(item.get("quoteAsset") or "").upper() == "USDT"
            and str(item.get("status") or "").upper() == "TRADING"
            and item.get("isMarginTradingAllowed") is True
            and item.get("symbol")
        }
        self._margin_markets_cache = (now_mono, pairs)
        return set(pairs)

    async def get_margin_borrow_inventory(self) -> tuple[dict[str, Decimal], set[str] | None]:
        """
        Query Binance live platform cross-margin available borrow inventory (`/sapi/v1/margin/available-inventory`)
        and asset borrowability flags (`/sapi/v1/margin/allAssets`).
        """
        if (
            not (self.credentials.api_key and self.credentials.api_secret)
            or self.credentials.simulated
        ):
            return {}, None

        inv_coro = self.http.get(
            "sapi",
            "/sapi/v1/margin/available-inventory",
            params={"type": "MARGIN"},
            auth=True,
        )
        assets_coro = self.http.get(
            "sapi",
            "/sapi/v1/margin/allAssets",
            auth=True,
        )
        inv_res, assets_res = await asyncio.gather(
            inv_coro, assets_coro, return_exceptions=True
        )

        inventory: dict[str, Decimal] = {}
        if isinstance(inv_res, dict):
            raw_assets = inv_res.get("assets")
            if isinstance(raw_assets, dict):
                for asset_k, raw_amt in raw_assets.items():
                    ccy = str(asset_k or "").strip().upper()
                    if ccy:
                        inventory[ccy] = Decimal(str(raw_amt or "0"))

        borrowable_set: set[str] | None = None
        if isinstance(assets_res, list):
            borrowable_set = {
                str(row.get("assetName") or row.get("asset") or "").strip().upper()
                for row in assets_res
                if isinstance(row, dict)
                and row.get("isBorrowable") is True
                and (row.get("assetName") or row.get("asset"))
            }

        return inventory, borrowable_set

    async def get_tickers(
        self, inst_type: InstrumentType
    ) -> dict[str, TickerPriceSnapshot]:
        if inst_type == InstrumentType.PERP:
            book_rows, stat_rows = await asyncio.gather(
                self.http.get("fapi", "/fapi/v1/ticker/bookTicker", auth=False),
                self.http.get("fapi", "/fapi/v1/ticker/24hr", auth=False),
            )
            stats_by_sym = {
                str(r.get("symbol") or "").upper(): r
                for r in (stat_rows if isinstance(stat_rows, list) else [])
            }
            out: dict[str, TickerPriceSnapshot] = {}
            for row in book_rows if isinstance(book_rows, list) else []:
                sym = str(row.get("symbol") or "").upper()
                snap = parse_binance_ticker(row, stats_by_sym.get(sym))
                if snap is not None:
                    out[snap.symbol] = snap
            return out

        book_rows = await self.http.get(
            "spot", "/api/v3/ticker/bookTicker", auth=False
        )
        out = {}
        for row in book_rows if isinstance(book_rows, list) else []:
            snap = parse_binance_ticker(row, None)
            if snap is not None:
                out[snap.symbol] = snap
        return out

    async def get_ticker(
        self, symbol: str, inst_type: InstrumentType | None = None
    ) -> TickerPriceSnapshot | None:
        sym = symbol.strip().upper()
        if inst_type == InstrumentType.PERP:
            book_row = await self.http.get(
                "fapi", "/fapi/v1/ticker/bookTicker", params={"symbol": sym}, auth=False
            )
        else:
            book_row = await self.http.get(
                "spot", "/api/v3/ticker/bookTicker", params={"symbol": sym}, auth=False
            )
        if not isinstance(book_row, dict):
            return None
        return parse_binance_ticker(book_row)

    async def get_candles(
        self,
        symbol: str,
        *,
        bar: str = "1H",
        limit: int = 168,
        inst_type: InstrumentType | None = None,
    ) -> list[CandleBar]:
        sym = symbol.strip().upper()
        interval = BINANCE_BAR_MAP.get(bar, bar.lower())
        params = {"symbol": sym, "interval": interval, "limit": str(limit)}
        if inst_type == InstrumentType.PERP:
            rows = await self.http.get("fapi", "/fapi/v1/klines", params=params, auth=False)
        else:
            rows = await self.http.get("spot", "/api/v3/klines", params=params, auth=False)
        return parse_binance_klines(rows if isinstance(rows, list) else [])

    async def get_funding_rate_history(
        self,
        perp_symbol: str,
        *,
        since_ts_ms: int | None = None,
        limit_per_page: int = 1000,
        max_pages: int = 2,
    ) -> list[FundingHistoryPoint]:
        sym = perp_symbol.strip().upper()
        params: dict[str, Any] = {
            "symbol": sym,
            "limit": str(limit_per_page),
        }
        if since_ts_ms is not None:
            params["startTime"] = str(since_ts_ms)
        rows = await self.http.get(
            "fapi", "/fapi/v1/fundingRate", params=params, auth=False
        )
        by_ts: dict[int, FundingHistoryPoint] = {}
        for row in rows if isinstance(rows, list) else []:
            pt = parse_binance_funding_history_point(row)
            if pt is not None:
                by_ts[pt.funding_ts_ms] = pt
        ordered = [by_ts[ts] for ts in sorted(by_ts.keys())]
        if since_ts_ms is not None:
            ordered = [p for p in ordered if p.funding_ts_ms >= since_ts_ms]
        return ordered

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        asset = ccy.strip().upper()
        rows = await self.http.get(
            "sapi",
            "/sapi/v1/margin/next-hourly-interest-rate",
            params={"assets": asset, "isIsolated": "FALSE"},
            auth=True,
        )
        hourly = Decimal("0")
        for row in rows if isinstance(rows, list) else []:
            if str(row.get("asset") or "").upper() == asset:
                hourly = Decimal(str(row.get("nextHourlyInterestRate") or "0"))
                break
        max_borrowable = Decimal("0")
        with suppress(Exception):
            mb = await self.http.get(
                "papi" if self._is_papi else "sapi",
                "/papi/v1/margin/maxBorrowable" if self._is_papi else "/sapi/v1/margin/maxBorrowable",
                params={"asset": asset},
                auth=True,
            )
            max_borrowable = Decimal(str(mb.get("amount") or "0"))
        return BorrowRateSnapshot(
            venue=VenueId.BINANCE,
            ccy=asset,
            hourly_rate=hourly,
            max_borrowable=max_borrowable,
        )

    async def get_all_borrow_rates(
        self, assets: list[str] | None = None
    ) -> dict[str, BorrowRateSnapshot]:
        if not (self.credentials.api_key and self.credentials.api_secret):
            return {}
        if not assets:
            return {}
        out: dict[str, BorrowRateSnapshot] = {}
        unique_assets = sorted({a.strip().upper() for a in assets if a.strip()})
        for i in range(0, len(unique_assets), 20):
            chunk = unique_assets[i : i + 20]
            with suppress(Exception):
                rows = await self.http.get(
                    "sapi",
                    "/sapi/v1/margin/next-hourly-interest-rate",
                    params={"assets": ",".join(chunk), "isIsolated": "FALSE"},
                    auth=True,
                )
                for row in rows if isinstance(rows, list) else []:
                    ccy = str(row.get("asset") or "").upper()
                    if ccy:
                        out[ccy] = BorrowRateSnapshot(
                            venue=VenueId.BINANCE,
                            ccy=ccy,
                            hourly_rate=Decimal(str(row.get("nextHourlyInterestRate") or "0")),
                            max_borrowable=Decimal("0"),
                        )
        return out

    async def get_account_trade_fee_rates(self, symbol: str = "BTCUSDT") -> AccountFeeRates:
        sym = symbol.strip().upper()
        spot_coro = self.http.get(
            "sapi", "/sapi/v1/asset/tradeFee", params={"symbol": sym}, auth=True
        )
        swap_coro = self.http.get(
            "papi" if self._is_papi else "fapi",
            "/papi/v1/um/commissionRate" if self._is_papi else "/fapi/v1/commissionRate",
            params={"symbol": sym},
            auth=True,
        )
        spot_res, swap_res = await asyncio.gather(
            spot_coro, swap_coro, return_exceptions=True
        )
        spot_raw = (
            spot_res[0]
            if isinstance(spot_res, list) and spot_res
            else (spot_res if isinstance(spot_res, dict) else None)
        )
        swap_raw = (
            swap_res[0]
            if isinstance(swap_res, list) and swap_res
            else (swap_res if isinstance(swap_res, dict) else None)
        )
        return parse_binance_trade_fee_rates(spot_raw, swap_raw)

    def _order_route(self, inst_type: InstrumentType) -> tuple[str, str]:
        if inst_type == InstrumentType.PERP:
            if self._is_papi:
                return "papi", "/papi/v1/um/order"
            return "fapi", "/fapi/v1/order"
        if self._is_papi:
            return "papi", "/papi/v1/margin/order"
        if inst_type == InstrumentType.MARGIN:
            return "sapi", "/sapi/v1/margin/order"
        return "spot", "/api/v3/order"

    async def place_order(self, req: OrderRequest) -> OrderState:
        meta = await self.get_instrument_meta(req.symbol, req.inst_type)
        payload = build_binance_order_payload(
            req, meta, papi_margin_mode=self._is_papi
        )
        if req.tag in {"arbtaker", "arb_taker"}:
            self.ws.register_order_role(req.client_order_id, LegRole.TAKER, req.inst_type)
        elif req.tag in {"arbmaker", "arb_maker"}:
            self.ws.register_order_role(req.client_order_id, LegRole.MAKER, req.inst_type)

        target, path = self._order_route(req.inst_type)
        raw = await self.http.post(target, path, params=payload, auth=True)
        state = parse_binance_order_state(raw, meta)
        if not state.client_order_id:
            state.client_order_id = req.client_order_id
        self._order_cache[state.client_order_id] = state
        return state

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        meta = await self.get_instrument_meta(req.symbol, req.inst_type)
        if req.inst_type == InstrumentType.PERP:
            target = "papi" if self._is_papi else "fapi"
            path = "/papi/v1/um/order" if self._is_papi else "/fapi/v1/order"
            params: dict[str, Any] = {"symbol": meta.symbol}
            if req.exchange_order_id:
                params["orderId"] = req.exchange_order_id
            if req.client_order_id:
                params["origClientOrderId"] = req.client_order_id
            eff_side = req.side
            if eff_side is None and req.client_order_id and req.client_order_id in self._order_cache:
                eff_side = self._order_cache[req.client_order_id].side
            if eff_side is None:
                eff_side = OrderSide.BUY
            params["side"] = "BUY" if eff_side == OrderSide.BUY else "SELL"

            raw_qty = req.new_qty_base
            if raw_qty is None and req.client_order_id and req.client_order_id in self._order_cache:
                raw_qty = self._order_cache[req.client_order_id].qty_base
            if raw_qty is not None:
                aligned_qty, _ = base_qty_to_exchange_size(
                    raw_qty, meta, strict_min_check=True, ref_price=req.new_price
                )
                params["quantity"] = format(aligned_qty.normalize(), "f")
            if req.new_price is not None:
                aligned_px = round_price_to_tick(
                    req.new_price, meta.tick_size, eff_side, aggressive=False
                )
                params["price"] = format(aligned_px.normalize(), "f")
            raw = await self.http.put(target, path, params=params, auth=True)
            state = parse_binance_order_state(raw, meta)
            self._order_cache[state.client_order_id] = state
            return state

        # Spot/Margin fallback: query current order, cancel, and re-place with updated price/qty
        current = await self.get_order(
            req.symbol,
            req.inst_type,
            client_order_id=req.client_order_id,
            exchange_order_id=req.exchange_order_id,
        )
        await self.cancel_order(
            req.symbol,
            req.inst_type,
            client_order_id=req.client_order_id,
            exchange_order_id=req.exchange_order_id,
        )
        new_req = OrderRequest(
            client_order_id=req.client_order_id or current.client_order_id,
            venue=VenueId.BINANCE,
            symbol=meta.symbol,
            inst_type=req.inst_type,
            side=req.side or current.side,
            order_type=current.order_type,
            qty_base=req.new_qty_base or current.remaining_qty_base or current.qty_base,
            price=req.new_price or current.price,
            margin_mode=self.config.margin_mode,
        )
        return await self.place_order(new_req)

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        target, path = self._order_route(inst_type)
        params: dict[str, Any] = {"symbol": symbol.strip().upper()}
        if exchange_order_id:
            params["orderId"] = exchange_order_id
        if client_order_id:
            params["origClientOrderId"] = client_order_id
        try:
            await self.http.delete(target, path, params=params, auth=True)
            return True
        except OrderNotFoundError:
            return False

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        sym = symbol.strip().upper()
        open_orders = await self.get_open_orders(sym, inst_type)
        if not open_orders:
            return 0
        if inst_type == InstrumentType.PERP:
            target = "papi" if self._is_papi else "fapi"
            path = "/papi/v1/um/allOpenOrders" if self._is_papi else "/fapi/v1/allOpenOrders"
        elif self._is_papi:
            target, path = "papi", "/papi/v1/margin/allOpenOrders"
        elif inst_type == InstrumentType.MARGIN:
            target, path = "sapi", "/sapi/v1/margin/openOrders"
        else:
            target, path = "spot", "/api/v3/openOrders"
        await self.http.delete(target, path, params={"symbol": sym}, auth=True)
        return len(open_orders)

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        sym = symbol.strip().upper()
        meta = await self.get_instrument_meta(sym, inst_type)
        target, path = self._order_route(inst_type)
        params: dict[str, Any] = {"symbol": sym}
        if exchange_order_id:
            params["orderId"] = exchange_order_id
        if client_order_id:
            params["origClientOrderId"] = client_order_id
        raw = await self.http.get(target, path, params=params, auth=True)
        return parse_binance_order_state(raw, meta)

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        sym = symbol.strip().upper()
        meta = await self.get_instrument_meta(sym, inst_type)
        if inst_type == InstrumentType.PERP:
            target = "papi" if self._is_papi else "fapi"
            path = "/papi/v1/um/openOrders" if self._is_papi else "/fapi/v1/openOrders"
        elif self._is_papi:
            target, path = "papi", "/papi/v1/margin/openOrders"
        elif inst_type == InstrumentType.MARGIN:
            target, path = "sapi", "/sapi/v1/margin/openOrders"
        else:
            target, path = "spot", "/api/v3/openOrders"
        rows = await self.http.get(target, path, params={"symbol": sym}, auth=True)
        return [parse_binance_order_state(r, meta) for r in (rows if isinstance(rows, list) else [])]

    async def get_order_fills(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
        leg_type: LegType | None = None,
        leg_role: LegRole | None = None,
    ) -> list[FillEvent] | None:
        sym = symbol.strip().upper()
        if not exchange_order_id:
            return None
        meta = await self.get_instrument_meta(sym, inst_type)
        eff_leg_type = leg_type or (LegType.PERP if inst_type == InstrumentType.PERP else LegType.SPOT)
        eff_leg_role = leg_role or LegRole.MAKER
        params: dict[str, Any] = {"symbol": sym, "orderId": exchange_order_id}
        if inst_type == InstrumentType.PERP:
            target = "papi" if self._is_papi else "fapi"
            path = "/papi/v1/um/userTrades" if self._is_papi else "/fapi/v1/userTrades"
        elif self._is_papi:
            target, path = "papi", "/papi/v1/margin/myTrades"
        elif inst_type == InstrumentType.MARGIN:
            target, path = "sapi", "/sapi/v1/margin/myTrades"
        else:
            target, path = "spot", "/api/v3/myTrades"
        rows = await self.http.get(target, path, params=params, auth=True)
        fills: list[FillEvent] = []
        for row in rows if isinstance(rows, list) else []:
            ev = parse_binance_rest_fill(
                row,
                meta,
                leg_type=eff_leg_type,
                leg_role=eff_leg_role,
                default_client_order_id=client_order_id or "",
            )
            if ev is not None:
                fills.append(ev)
        return fills

    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        await self.ws.subscribe_books(instruments)

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        await self.ws.subscribe_orders(instruments, http_client=self.http)
