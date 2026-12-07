"""OKX V5 Unified Account Exchange Gateway implementation (Phase 1 primary target)."""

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
from funding_arb.core.precision import base_qty_to_exchange_size, exchange_size_to_base_qty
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
    now_ms,
)
from funding_arb.gateways.base import BaseExchangeGateway, GatewayCapabilities
from funding_arb.gateways.okx.constants import (
    OKX_ACCT_MULTI_CCY_MARGIN,
    OKX_ACCT_PORTFOLIO_MARGIN,
    OKX_ACCT_SINGLE_CCY_MARGIN,
    OKX_POS_MODE_MAP,
    OKX_REST_URL,
)
from funding_arb.gateways.okx.http_client import OkxHttpClient, raise_for_okx_error
from funding_arb.gateways.okx.mapper import (
    OKX_INST_TYPE_MAP,
    build_okx_amend_payload,
    build_okx_order_payload,
    parse_okx_account_health,
    parse_okx_balance_details,
    parse_okx_borrow_rate,
    parse_okx_candles,
    parse_okx_fill_event,
    parse_okx_funding_history_point,
    parse_okx_funding_snapshot,
    parse_okx_instrument_meta,
    parse_okx_order_state,
    parse_okx_orderbook,
    parse_okx_public_borrow_rates,
    parse_okx_swap_position,
    parse_okx_ticker,
    parse_okx_trade_fee_rates,
)
from funding_arb.gateways.okx.ws_manager import OkxWsManager


class OkxExchangeGateway(BaseExchangeGateway):
    """
    OKX V5 Unified Account Gateway.

    Supports:
    - Positive Arb: `SPOT` (or `MARGIN` cross) Buy + `SWAP` Short
    - Negative Arb: `MARGIN` (cross auto-borrow) Sell + `SWAP` Long
    - Native low-latency in-place order amendment (`POST /api/v5/trade/amend-order`)
    """

    def __init__(
        self,
        config: ExchangeConfig,
        credentials: ExchangeCredentials,
        event_bus: AsyncEventBus,
        *,
        http_transport: httpx.AsyncBaseTransport | None = None,
        base_url: str = OKX_REST_URL,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.http = OkxHttpClient(
            credentials=credentials,
            base_url=base_url,
            transport=http_transport,
        )
        self.ws = OkxWsManager(credentials=credentials, event_bus=event_bus)
        self._order_cache: dict[str, OrderState] = {}
        self._auto_loan_enabled: bool = False
        self._margin_markets_cache: tuple[float, set[str]] | None = None
        self.event_bus.subscribe(OrderState, self._on_ws_order_state)

    @property
    def capabilities(self) -> GatewayCapabilities:
        return GatewayCapabilities(
            venue=VenueId.OKX,
            supports_native_amend=True,
            supports_unified_margin=True,
            supports_auto_borrow_repay=True,
            requires_internal_transfer=False,
        )

    async def connect(self) -> None:
        """Initialize the async HTTP client."""
        await self.http.connect()

    async def close(self) -> None:
        """Gracefully close WS streams and HTTP sessions."""
        with suppress(Exception):
            self.event_bus.unsubscribe(OrderState, self._on_ws_order_state)
        await self.ws.stop()
        await self.http.close()

    async def get_instrument_meta(
        self, symbol: str, inst_type: InstrumentType
    ) -> InstrumentMeta:
        """Fetch and cache normalized instrument precision & contract multiplier metadata."""
        cache_key = (symbol, inst_type)
        cached = self._meta_cache.get(cache_key)
        if cached is not None:
            return cached

        okx_inst_type = OKX_INST_TYPE_MAP[inst_type]
        data = await self.http.get(
            "/api/v5/public/instruments",
            params={"instType": okx_inst_type, "instId": symbol},
            auth=False,
        )
        if not data:
            raise GatewayError(f"OKX instrument not found: {symbol} ({okx_inst_type})")

        meta = parse_okx_instrument_meta(data[0], inst_type)
        self._meta_cache[cache_key] = meta
        self.ws.register_instrument_meta(meta)
        return meta

    async def get_account_health(self) -> AccountHealth:
        """Query unified account equity, available margin, and maintenance margin ratio."""
        data = await self.http.get("/api/v5/account/balance", auth=True)
        if not data:
            raise GatewayError("OKX /api/v5/account/balance returned empty data")
        return parse_okx_account_health(data[0])

    async def get_account_health_and_balances(
        self,
    ) -> tuple[AccountHealth, dict[str, SpotBalanceSnapshot]]:
        """Query unified account health and all Spot/Margin currency balances in one call."""
        data = await self.http.get("/api/v5/account/balance", auth=True)
        if not data:
            raise GatewayError("OKX /api/v5/account/balance returned empty data")
        return parse_okx_account_health(data[0]), parse_okx_balance_details(data[0])

    async def get_all_swap_positions(self) -> list[PerpPositionSnapshot]:
        """Fetch all non-zero USDT SWAP positions normalized into base currency (`pos * ctVal`)."""
        data = await self.http.get(
            "/api/v5/account/positions",
            params={"instType": "SWAP"},
            auth=True,
        )
        rows_by_inst: dict[str, list[dict[str, Any]]] = {}
        for row in data:
            inst_id = str(row.get("instId") or "")
            if not inst_id or not inst_id.endswith("-USDT-SWAP"):
                continue
            rows_by_inst.setdefault(inst_id, []).append(row)

        positions: list[PerpPositionSnapshot] = []
        for inst_id, rows in rows_by_inst.items():
            meta = await self.get_instrument_meta(inst_id, InstrumentType.PERP)
            parsed_rows: list[PerpPositionSnapshot] = []
            for row in rows:
                snap = parse_okx_swap_position(row, meta)
                if snap is not None:
                    parsed_rows.append(snap)
            if not parsed_rows:
                continue
            if len(parsed_rows) == 1:
                positions.append(parsed_rows[0])
                continue

            net_base = sum((r.position_base for r in parsed_rows), Decimal("0"))
            if net_base == Decimal("0"):
                continue
            total_abs = sum((abs(r.position_base) for r in parsed_rows), Decimal("0"))
            avg_px = (
                sum((abs(r.position_base) * r.avg_price for r in parsed_rows), Decimal("0"))
                / total_abs
                if total_abs > Decimal("0")
                else Decimal("0")
            )
            mark_px = next(
                (r.mark_price for r in parsed_rows if r.mark_price > Decimal("0")),
                Decimal("0"),
            )
            total_upl = sum((r.unrealized_pnl_usd for r in parsed_rows), Decimal("0"))
            latest_ts = max(r.ts_ms for r in parsed_rows)
            notional_vals = [r.notional_usd for r in parsed_rows if r.notional_usd is not None]
            imr_vals = [r.initial_margin_usd for r in parsed_rows if r.initial_margin_usd is not None]
            mmr_vals = [r.maintenance_margin_usd for r in parsed_rows if r.maintenance_margin_usd is not None]
            liq_px = next((r.liquidation_price for r in parsed_rows if r.liquidation_price is not None), None)
            positions.append(
                PerpPositionSnapshot(
                    venue=VenueId.OKX,
                    symbol=meta.symbol,
                    base_ccy=meta.base_ccy.upper(),
                    quote_ccy=meta.quote_ccy.upper(),
                    position_base=net_base,
                    avg_price=avg_px,
                    mark_price=mark_px,
                    unrealized_pnl_usd=total_upl,
                    leverage=parsed_rows[0].leverage,
                    margin_mode=parsed_rows[0].margin_mode,
                    ts_ms=latest_ts,
                    notional_usd=sum(notional_vals, Decimal("0")) if notional_vals else None,
                    initial_margin_usd=sum(imr_vals, Decimal("0")) if imr_vals else None,
                    maintenance_margin_usd=sum(mmr_vals, Decimal("0")) if mmr_vals else None,
                    liquidation_price=liq_px,
                )
            )
        return positions

    async def configure_account_for_arb(
        self,
        perp_symbol: str,
        leverage: int,
        margin_mode: MarginMode,
        *,
        require_auto_loan: bool = False,
    ) -> None:
        """Verify unified account mode, set position mode (`net_mode`), and set perp leverage."""
        cfg_data = await self.http.get("/api/v5/account/config", auth=True)
        if not cfg_data:
            raise PreTradeCheckError("OKX /api/v5/account/config returned empty data")
        acct = cfg_data[0]

        acct_lv = str(acct.get("acctLv", ""))
        if self.config.account_mode in {
            AccountMode.UNIFIED_MULTI_CCY,
            AccountMode.PORTFOLIO_MARGIN,
        }:
            allowed_levels = {OKX_ACCT_MULTI_CCY_MARGIN, OKX_ACCT_PORTFOLIO_MARGIN}
        elif self.config.account_mode == AccountMode.UNIFIED_SINGLE_CCY:
            allowed_levels = {
                OKX_ACCT_SINGLE_CCY_MARGIN,
                OKX_ACCT_MULTI_CCY_MARGIN,
                OKX_ACCT_PORTFOLIO_MARGIN,
            }
        else:
            allowed_levels = {
                OKX_ACCT_SINGLE_CCY_MARGIN,
                OKX_ACCT_MULTI_CCY_MARGIN,
                OKX_ACCT_PORTFOLIO_MARGIN,
            }

        if acct_lv not in allowed_levels:
            raise PreTradeCheckError(
                f"OKX account level acctLv={acct_lv!r} incompatible with configured "
                f"account_mode={self.config.account_mode.value}"
            )

        desired_pos_mode = OKX_POS_MODE_MAP[self.config.pos_mode]
        current_pos_mode = str(acct.get("posMode", ""))
        if not self.credentials.simulated:
            if current_pos_mode != desired_pos_mode:
                raise PreTradeCheckError("Live OKX position mode does not match the configured mode")
            self._auto_loan_enabled = acct.get("autoLoan") is True
            if require_auto_loan and not self._auto_loan_enabled:
                raise PreTradeCheckError("Live OKX automatic borrowing is disabled")
            # The live projection reads each instrument's actual leverage.
            return
        if current_pos_mode != desired_pos_mode:
            try:
                await self.http.post(
                    "/api/v5/account/set-position-mode",
                    body={"posMode": desired_pos_mode},
                    auth=True,
                )
            except GatewayError as exc:
                raise PreTradeCheckError(
                    f"Failed to set OKX posMode={desired_pos_mode}: {exc}"
                ) from exc

        if acct.get("autoLoan") is True:
            self._auto_loan_enabled = True
        elif acct.get("autoLoan") is False:
            if require_auto_loan:
                await self._enable_auto_loan()
            else:
                logger.warning(
                    "OKX account autoLoan is disabled; negative funding arbitrage (margin borrow) "
                    "will automatically enable it or block startup."
                )

        mgn_mode = "cross" if margin_mode == MarginMode.CROSS else "isolated"
        await self.http.post(
            "/api/v5/account/set-leverage",
            body={
                "instId": perp_symbol,
                "lever": str(leverage),
                "mgnMode": mgn_mode,
            },
            auth=True,
        )

    async def ensure_auto_loan_enabled(self) -> None:
        """Ensure OKX unified account `autoLoan` is enabled before negative-arb borrowing."""
        if self._auto_loan_enabled:
            return
        cfg_data = await self.http.get("/api/v5/account/config", auth=True)
        if not cfg_data:
            raise PreTradeCheckError("OKX /api/v5/account/config returned empty data")
        if cfg_data[0].get("autoLoan") is True:
            self._auto_loan_enabled = True
            return
        await self._enable_auto_loan()

    async def _enable_auto_loan(self) -> None:
        if not self.credentials.simulated:
            raise PreTradeCheckError("Live OKX automatic borrowing is disabled")
        try:
            resp = await self.http.post(
                "/api/v5/account/set-auto-loan",
                body={"autoLoan": True},
                auth=True,
            )
        except GatewayError as exc:
            raise PreTradeCheckError(f"Failed to enable OKX autoLoan: {exc}") from exc

        if resp and resp[0].get("autoLoan") is False:
            raise PreTradeCheckError("OKX /api/v5/account/set-auto-loan returned autoLoan=false")
        self._auto_loan_enabled = True

    async def get_net_position_base(
        self, symbol: str, inst_type: InstrumentType
    ) -> Decimal:
        """Return signed net position in base currency (`+` long/inventory, `-` short/debt)."""
        meta = await self.get_instrument_meta(symbol, inst_type)
        if inst_type in {InstrumentType.SPOT, InstrumentType.MARGIN}:
            data = await self.http.get(
                "/api/v5/account/balance",
                params={"ccy": meta.base_ccy},
                auth=True,
            )
            if not data:
                return Decimal("0")
            for detail in data[0].get("details", []):
                if str(detail.get("ccy", "")).upper() == meta.base_ccy.upper():
                    if detail.get("eq") not in (None, ""):
                        return Decimal(str(detail["eq"]))
                    cash_bal = (
                        Decimal(str(detail["cashBal"]))
                        if detail.get("cashBal") not in (None, "")
                        else Decimal("0")
                    )
                    liab = (
                        abs(Decimal(str(detail["liab"])))
                        if detail.get("liab") not in (None, "")
                        else Decimal("0")
                    )
                    return cash_bal - liab
            return Decimal("0")

        data = await self.http.get(
            "/api/v5/account/positions",
            params={"instType": "SWAP", "instId": symbol},
            auth=True,
        )
        total_contracts = Decimal("0")
        for pos_row in data:
            pos_raw = pos_row.get("pos")
            if pos_raw in (None, ""):
                continue
            pos_val = Decimal(str(pos_raw))
            pos_side = str(pos_row.get("posSide", "net")).lower()
            if pos_side == "short" and pos_val > Decimal("0"):
                pos_val = -pos_val
            total_contracts += pos_val
        return exchange_size_to_base_qty(total_contracts, meta)

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5
    ) -> OrderBookSnapshot:
        """REST snapshot of top N order book levels normalized to base currency."""
        meta = await self.get_instrument_meta(symbol, inst_type)
        data = await self.http.get(
            "/api/v5/market/books",
            params={"instId": symbol, "sz": str(depth)},
            auth=False,
        )
        if not data:
            raise GatewayError(f"OKX /api/v5/market/books returned empty data for {symbol}")
        return parse_okx_orderbook(data[0], meta)

    async def get_funding_snapshot(self, perp_symbol: str) -> FundingSnapshot:
        """Fetch current & predicted funding rate and dynamic settlement interval."""
        data = await self.http.get(
            "/api/v5/public/funding-rate",
            params={"instId": perp_symbol},
            auth=False,
        )
        if not data:
            raise GatewayError(f"OKX funding-rate returned empty data for {perp_symbol}")
        return parse_okx_funding_snapshot(data[0])

    async def get_borrow_rate(self, ccy: str) -> BorrowRateSnapshot:
        """Fetch current hourly borrow interest rate & max borrowable quota for `ccy`."""
        data = await self.http.get(
            "/api/v5/account/interest-limits",
            params={"ccy": ccy.upper()},
            auth=True,
        )
        if not data:
            raise GatewayError(f"OKX interest-limits returned empty data for {ccy}")
        return parse_okx_borrow_rate(data[0], ccy)

    async def list_usdt_swap_markets(self) -> list[dict[str, Any]]:
        """Fetch all live USDT-margined perpetual swap instruments on OKX."""
        data = await self.http.get(
            "/api/v5/public/instruments",
            params={"instType": "SWAP"},
            auth=False,
        )
        return [
            item
            for item in data
            if str(item.get("settleCcy", "")).upper() == "USDT"
            and str(item.get("state", "live")).lower() == "live"
        ]

    async def list_usdt_margin_markets(self) -> set[str]:
        """Fetch all live USDT-quoted margin-borrowable spot pairs (e.g. `BTC-USDT`)."""
        now_mono = time.monotonic()
        if (
            self._margin_markets_cache is not None
            and (now_mono - self._margin_markets_cache[0]) < 300.0
        ):
            return set(self._margin_markets_cache[1])

        data = await self.http.get(
            "/api/v5/public/instruments",
            params={"instType": "MARGIN"},
            auth=False,
        )
        pairs = {
            str(item.get("instId") or "").upper()
            for item in (data or [])
            if str(item.get("quoteCcy") or "").upper() == "USDT"
            and str(item.get("state", "live")).lower() == "live"
            and item.get("instId")
        }
        self._margin_markets_cache = (now_mono, pairs)
        return set(pairs)

    async def get_max_borrowable_batch(
        self,
        spot_symbols: list[str],
        *,
        mgn_mode: str = "cross",
    ) -> dict[str, Decimal]:
        """
        Query OKX `/api/v5/account/max-loan` (`side == "sell"`) in chunks of 5 instruments
        to get real-time sell/borrowable base-coin capacity per USDT margin pair.
        """
        if not (
            self.credentials.api_key
            and self.credentials.api_secret
            and self.credentials.passphrase
        ):
            return {}

        cleaned = list(dict.fromkeys(s.strip().upper() for s in spot_symbols if s.strip()))
        if not cleaned:
            return {}

        out: dict[str, Decimal] = {}
        sem = asyncio.Semaphore(4)

        async def _fetch_chunk(chunk: list[str]) -> None:
            async with sem:
                try:
                    rows = await self.http.get(
                        "/api/v5/account/max-loan",
                        params={"instId": ",".join(chunk), "mgnMode": mgn_mode},
                        auth=True,
                    )
                except GatewayError:
                    rows = []
                    for sym in chunk:
                        with suppress(GatewayError):
                            single = await self.http.get(
                                "/api/v5/account/max-loan",
                                params={"instId": sym, "mgnMode": mgn_mode},
                                auth=True,
                            )
                            if single:
                                rows.extend(single)
                for row in rows or []:
                    if str(row.get("side") or "").lower() != "sell":
                        continue
                    inst_id = str(row.get("instId") or "").upper()
                    if inst_id:
                        out[inst_id] = Decimal(str(row.get("maxLoan") or "0"))

        chunks = [cleaned[i : i + 5] for i in range(0, len(cleaned), 5)]
        await asyncio.gather(*(_fetch_chunk(chunk) for chunk in chunks))
        return out

    async def get_tickers(
        self, inst_type: InstrumentType
    ) -> dict[str, TickerPriceSnapshot]:
        """Batch-fetch public tickers (`SPOT` or `SWAP`) normalized into `TickerPriceSnapshot`."""
        okx_inst_type = OKX_INST_TYPE_MAP[inst_type]
        data = await self.http.get(
            "/api/v5/market/tickers",
            params={"instType": okx_inst_type},
            auth=False,
        )
        tickers: dict[str, TickerPriceSnapshot] = {}
        for item in data:
            snap = parse_okx_ticker(item)
            if snap is not None:
                tickers[snap.symbol] = snap
        return tickers

    async def get_ticker(
        self, symbol: str, inst_type: InstrumentType | None = None
    ) -> TickerPriceSnapshot | None:
        """Fetch a single public ticker (`SPOT` or `SWAP`) by `instId`."""
        _ = inst_type
        data = await self.http.get(
            "/api/v5/market/ticker",
            params={"instId": symbol},
            auth=False,
        )
        if not data:
            return None
        return parse_okx_ticker(data[0])

    async def get_candles(
        self,
        symbol: str,
        *,
        bar: str = "1H",
        limit: int = 168,
        inst_type: InstrumentType | None = None,
    ) -> list[CandleBar]:
        """Fetch public OHLCV candles from `/api/v5/market/candles` sorted ascending by timestamp."""
        _ = inst_type
        data = await self.http.get(
            "/api/v5/market/candles",
            params={"instId": symbol, "bar": bar, "limit": str(limit)},
            auth=False,
        )
        return parse_okx_candles(data)

    async def get_swap_tickers_volume_usdt(self) -> dict[str, Decimal]:
        """Fetch 24h USDT quote volume for all OKX SWAP pairs using exact Decimal math."""
        tickers = await self.get_tickers(InstrumentType.PERP)
        return {sym: snap.volume_24h_usdt for sym, snap in tickers.items()}

    async def get_all_funding_snapshots(
        self, symbols: list[str] | None = None
    ) -> dict[str, FundingSnapshot]:
        """Batch-fetch funding rate snapshots, falling back to bounded per-symbol queries."""
        snapshots: dict[str, FundingSnapshot] = {}
        with suppress(GatewayError):
            data = await self.http.get(
                "/api/v5/public/funding-rate",
                params={"instId": "ANY"},
                auth=False,
            )
            for item in data:
                inst_id = str(item.get("instId") or "")
                if inst_id:
                    snapshots[inst_id] = parse_okx_funding_snapshot(item)

        if symbols:
            missing = [sym for sym in symbols if sym not in snapshots]
            if missing:
                sem = asyncio.Semaphore(10)

                async def _fetch_one(sym: str) -> None:
                    async with sem:
                        with suppress(GatewayError):
                            snapshots[sym] = await self.get_funding_snapshot(sym)

                await asyncio.gather(*(_fetch_one(sym) for sym in missing))

        return snapshots

    async def get_all_borrow_rates(self) -> dict[str, BorrowRateSnapshot]:
        """
        Fetch hourly borrow rates for all marginable currencies.
        Uses authenticated `/api/v5/account/interest-limits` when credentials are provided,
        and falls back to public `/api/v5/public/interest-rate-loan-quota`.
        """
        rates: dict[str, BorrowRateSnapshot] = {}
        if (
            self.credentials.api_key
            and self.credentials.api_secret
            and self.credentials.passphrase
        ):
            with suppress(Exception):
                data = await self.http.get("/api/v5/account/interest-limits", auth=True)
                if data:
                    for rec in data[0].get("records", []):
                        ccy = str(rec.get("ccy") or "").upper()
                        if ccy:
                            rates[ccy] = parse_okx_borrow_rate(rec, ccy)
                if rates:
                    return rates

        pub_data = await self.http.get(
            "/api/v5/public/interest-rate-loan-quota", auth=False
        )
        if not pub_data:
            return rates
        return parse_okx_public_borrow_rates(pub_data[0])

    async def get_funding_rate_history(
        self,
        perp_symbol: str,
        *,
        since_ts_ms: int | None = None,
        limit_per_page: int = 100,
        max_pages: int = 3,
    ) -> list[FundingHistoryPoint]:
        """
        Paginate `/api/v5/public/funding-rate-history` back to `since_ts_ms`
        (supporting 1h-interval contracts with up to 168 settlements per 7d).
        Returns points sorted ascending by `funding_ts_ms`.
        """
        by_ts: dict[int, FundingHistoryPoint] = {}
        after: str | None = None

        for _ in range(max(1, max_pages)):
            params: dict[str, Any] = {
                "instId": perp_symbol,
                "limit": str(limit_per_page),
            }
            if after is not None:
                params["after"] = after

            rows = await self.http.get(
                "/api/v5/public/funding-rate-history",
                params=params,
                auth=False,
            )
            if not rows:
                break

            oldest_ts: int | None = None
            for row in rows:
                pt = parse_okx_funding_history_point(row)
                if pt is None:
                    continue
                by_ts[pt.funding_ts_ms] = pt
                if oldest_ts is None or pt.funding_ts_ms < oldest_ts:
                    oldest_ts = pt.funding_ts_ms

            if oldest_ts is None or len(rows) < limit_per_page:
                break
            if since_ts_ms is not None and oldest_ts <= since_ts_ms:
                break
            next_after = str(oldest_ts)
            if next_after == after:
                break
            after = next_after

        ordered = [by_ts[ts] for ts in sorted(by_ts.keys())]
        if since_ts_ms is not None:
            ordered = [pt for pt in ordered if pt.funding_ts_ms >= since_ts_ms]
        return ordered

    async def get_account_trade_fee_rates(self) -> AccountFeeRates:
        """Query authenticated SPOT and USDT-SWAP trading fee tiers from OKX."""
        spot_data, swap_data = await asyncio.gather(
            self.http.get(
                "/api/v5/account/trade-fee",
                params={"instType": "SPOT"},
                auth=True,
            ),
            self.http.get(
                "/api/v5/account/trade-fee",
                params={"instType": "SWAP"},
                auth=True,
            ),
        )
        spot_raw = spot_data[0] if spot_data else None
        swap_raw = swap_data[0] if swap_data else None
        return parse_okx_trade_fee_rates(spot_raw, swap_raw)

    @staticmethod
    def _ensure_okx_item_ok(data: list[dict[str, Any]], context: str) -> dict[str, Any]:
        if not data:
            raise GatewayError(f"OKX {context} returned empty data")
        item = data[0]
        s_code = str(item.get("sCode") or "0")
        if s_code != "0":
            raise_for_okx_error(s_code, str(item.get("sMsg") or context))
        return item

    async def place_order(self, req: OrderRequest) -> OrderState:
        """Submit a new Maker or Taker order."""
        meta = await self.get_instrument_meta(req.symbol, req.inst_type)
        payload = build_okx_order_payload(req, meta)
        _, actual_base_qty = base_qty_to_exchange_size(
            req.qty_base, meta, strict_min_check=True, ref_price=req.price
        )
        if req.tag in {"arbtaker", "arb_taker"}:
            self.ws.register_order_role(req.client_order_id, LegRole.TAKER)
        elif req.tag in {"arbmaker", "arb_maker"}:
            self.ws.register_order_role(req.client_order_id, LegRole.MAKER)

        data = await self.http.post("/api/v5/trade/order", body=payload, auth=True)
        item = self._ensure_okx_item_ok(data, "place_order")

        placed_px = Decimal(payload["px"]) if "px" in payload else req.price
        ts = now_ms()
        ex_ord_id = str(item.get("ordId") or "")
        cl_ord_id = str(item.get("clOrdId") or req.client_order_id)
        if ex_ord_id and req.tag in {"arbtaker", "arb_taker"}:
            self.ws.register_exchange_order_role(ex_ord_id, LegRole.TAKER)
        elif ex_ord_id and req.tag in {"arbmaker", "arb_maker"}:
            self.ws.register_exchange_order_role(ex_ord_id, LegRole.MAKER)
        state = OrderState(
            client_order_id=cl_ord_id,
            exchange_order_id=ex_ord_id,
            venue=VenueId.OKX,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=placed_px,
            qty_base=actual_base_qty,
            status=OrderStatus.OPEN,
            created_ts_ms=ts,
            updated_ts_ms=ts,
        )
        self._cache_order(state)
        return state

    async def amend_order(self, req: AmendOrderRequest) -> OrderState:
        """Modify price and/or base quantity of an active order in place."""
        meta = await self.get_instrument_meta(req.symbol, req.inst_type)
        prev = (
            (self._order_cache.get(req.client_order_id) if req.client_order_id else None)
            or (self._order_cache.get(req.exchange_order_id) if req.exchange_order_id else None)
        )
        effective_side = req.side or (prev.side if prev else OrderSide.BUY)
        payload = build_okx_amend_payload(req, meta, side=effective_side)
        data = await self.http.post("/api/v5/trade/amend-order", body=payload, auth=True)
        item = self._ensure_okx_item_ok(data, "amend_order")

        cl_ord_id = str(item.get("clOrdId") or req.client_order_id or "")
        ex_ord_id = str(item.get("ordId") or req.exchange_order_id or "")
        latest = self._order_cache.get(cl_ord_id) or self._order_cache.get(ex_ord_id) or prev

        new_qty = latest.qty_base if latest is not None else (req.new_qty_base or Decimal("0"))
        if req.new_qty_base is not None:
            _, new_qty = base_qty_to_exchange_size(
                req.new_qty_base, meta, strict_min_check=True, ref_price=req.new_price
            )

        new_px = req.new_price if req.new_price is not None else (latest.price if latest else None)
        if new_px is not None:
            from funding_arb.core.precision import round_price_to_tick

            side_for_tick = req.side or (latest.side if latest else OrderSide.BUY)
            new_px = round_price_to_tick(new_px, meta.tick_size, side_for_tick, aggressive=False)
        state = OrderState(
            client_order_id=cl_ord_id,
            exchange_order_id=ex_ord_id,
            venue=VenueId.OKX,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=latest.side if latest else effective_side,
            order_type=latest.order_type if latest else OrderType.LIMIT,
            price=new_px,
            qty_base=new_qty,
            filled_qty_base=latest.filled_qty_base if latest else Decimal("0"),
            avg_fill_price=latest.avg_fill_price if latest else Decimal("0"),
            fee_paid=latest.fee_paid if latest else Decimal("0"),
            fee_ccy=latest.fee_ccy if latest else "",
            status=latest.status if latest else OrderStatus.OPEN,
            created_ts_ms=latest.created_ts_ms if latest else now_ms(),
            updated_ts_ms=now_ms(),
        )
        self._cache_order(state)
        return state

    async def cancel_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> bool:
        """Cancel an active order by client_order_id or exchange_order_id."""
        if not client_order_id and not exchange_order_id:
            raise ValueError("Either `client_order_id` or `exchange_order_id` is required")

        body: dict[str, Any] = {"instId": symbol}
        if exchange_order_id:
            body["ordId"] = exchange_order_id
        if client_order_id:
            body["clOrdId"] = client_order_id

        data = await self.http.post("/api/v5/trade/cancel-order", body=body, auth=True)
        self._ensure_okx_item_ok(data, "cancel_order")
        return True

    async def cancel_all_orders(self, symbol: str, inst_type: InstrumentType) -> int:
        """Cancel all open orders on the given instrument. Returns count canceled."""
        open_orders = await self.get_open_orders(symbol, inst_type)
        if not open_orders:
            return 0

        canceled = 0
        for idx in range(0, len(open_orders), 20):
            batch = open_orders[idx : idx + 20]
            payload = []
            for order in batch:
                entry: dict[str, str] = {"instId": symbol}
                if order.exchange_order_id:
                    entry["ordId"] = order.exchange_order_id
                elif order.client_order_id:
                    entry["clOrdId"] = order.client_order_id
                payload.append(entry)

            data = await self.http.post(
                "/api/v5/trade/cancel-batch-orders", body=payload, auth=True
            )
            for item in data:
                if str(item.get("sCode") or "0") == "0":
                    canceled += 1
        return canceled

    async def get_order(
        self,
        symbol: str,
        inst_type: InstrumentType,
        *,
        client_order_id: str | None = None,
        exchange_order_id: str | None = None,
    ) -> OrderState:
        """Query latest state of a specific order via REST."""
        if not client_order_id and not exchange_order_id:
            raise ValueError("Either `client_order_id` or `exchange_order_id` is required")

        meta = await self.get_instrument_meta(symbol, inst_type)
        params: dict[str, Any] = {"instId": symbol}
        if exchange_order_id:
            params["ordId"] = exchange_order_id
        if client_order_id:
            params["clOrdId"] = client_order_id

        data = await self.http.get("/api/v5/trade/order", params=params, auth=True)
        if not data:
            raise OrderNotFoundError(
                f"OKX order not found: {symbol} clOrdId={client_order_id} ordId={exchange_order_id}"
            )
        state = parse_okx_order_state(data[0], meta)
        self._cache_order(state)
        return state

    async def get_open_orders(
        self, symbol: str, inst_type: InstrumentType
    ) -> list[OrderState]:
        """List all currently open orders on the given instrument via REST."""
        meta = await self.get_instrument_meta(symbol, inst_type)
        okx_inst_type = OKX_INST_TYPE_MAP[inst_type]
        data = await self.http.get(
            "/api/v5/trade/orders-pending",
            params={"instType": okx_inst_type, "instId": symbol},
            auth=True,
        )
        states = [parse_okx_order_state(entry, meta) for entry in data]
        for state in states:
            self._cache_order(state)
        return states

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
        """Query OKX `/api/v5/trade/fills` for real per-trade fills of an order."""
        ord_id = exchange_order_id
        if not ord_id and client_order_id:
            cached = self._order_cache.get(client_order_id)
            if cached and cached.exchange_order_id:
                ord_id = cached.exchange_order_id
            else:
                try:
                    queried = await self.get_order(
                        symbol, inst_type, client_order_id=client_order_id
                    )
                    ord_id = queried.exchange_order_id
                except OrderNotFoundError:
                    return []
        if not ord_id:
            return []

        meta = await self.get_instrument_meta(symbol, inst_type)
        okx_inst_type = OKX_INST_TYPE_MAP[inst_type]
        data = await self.http.get(
            "/api/v5/trade/fills",
            params={
                "instType": okx_inst_type,
                "instId": symbol,
                "ordId": ord_id,
            },
            auth=True,
        )
        resolved_leg_type = leg_type or (
            LegType.PERP if inst_type == InstrumentType.PERP else LegType.SPOT
        )
        resolved_leg_role = leg_role or LegRole.MAKER
        fills: list[FillEvent] = []
        for entry in data:
            fill = parse_okx_fill_event(
                entry,
                meta,
                leg_type=resolved_leg_type,
                leg_role=resolved_leg_role,
                default_client_order_id=client_order_id or "",
            )
            if fill is not None:
                fills.append(fill)
        return fills

    async def subscribe_market_data(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        for symbol, inst_type in instruments:
            meta = await self.get_instrument_meta(symbol, inst_type)
            self.ws.register_instrument_meta(meta)
        await self.ws.subscribe_books(instruments)

    async def subscribe_private_streams(
        self, instruments: list[tuple[str, InstrumentType]]
    ) -> None:
        for symbol, inst_type in instruments:
            meta = await self.get_instrument_meta(symbol, inst_type)
            self.ws.register_instrument_meta(meta)
        await self.ws.subscribe_orders(instruments)

    async def _on_ws_order_state(self, order: OrderState) -> None:
        if order.venue != VenueId.OKX:
            return
        prev = (
            self._order_cache.get(order.client_order_id)
            or self._order_cache.get(order.exchange_order_id)
        )
        if prev is not None:
            if order.filled_qty_base < prev.filled_qty_base:
                order.filled_qty_base = prev.filled_qty_base
                order.avg_fill_price = prev.avg_fill_price
                order.fee_paid = prev.fee_paid
                order.fee_ccy = prev.fee_ccy
            if prev.created_ts_ms < order.created_ts_ms:
                order.created_ts_ms = prev.created_ts_ms
        self._cache_order(order)

    def _cache_order(self, state: OrderState) -> None:
        if state.client_order_id:
            self._order_cache[state.client_order_id] = state
        if state.exchange_order_id:
            self._order_cache[state.exchange_order_id] = state
