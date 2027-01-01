"""OKX V5 Unified Account Exchange Gateway implementation (Phase 1 primary target)."""

import asyncio
from collections.abc import Callable
from contextlib import suppress
from decimal import Decimal, InvalidOperation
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
    LeverageSetupError,
    OrderNotFoundError,
    PreTradeCheckError,
)
from funding_arb.core.precision import base_qty_to_exchange_size, exchange_size_to_base_qty
from funding_arb.core.types import (
    AccountFeeRates,
    AccountHealth,
    SpotCollateralInfo,
    AmendOrderRequest,
    BorrowRateSnapshot,
    CandleBar,
    FillEvent,
    FundingHistoryPoint,
    FundingSnapshot,
    InstrumentMeta,
    OkxAccountProfile,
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
    parse_okx_account_interest_rate_row,
    parse_okx_account_profile,
    parse_okx_balance_details,
    parse_okx_borrow_rate,
    parse_okx_candles,
    parse_okx_fill_event,
    parse_okx_funding_history_point,
    parse_okx_funding_snapshot,
    parse_okx_instrument_meta,
    parse_okx_interest_limit_record,
    parse_okx_order_state,
    parse_okx_orderbook,
    parse_okx_public_borrow_rates,
    parse_okx_public_loan_quota_full,
    parse_okx_swap_position,
    parse_okx_ticker,
    parse_okx_trade_fee_rates,
)
from funding_arb.gateways.okx.rate_limiter import OkxRateLimiter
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
        rate_limiter: OkxRateLimiter | None = None,
    ) -> None:
        super().__init__(config, credentials, event_bus)
        self.rate_limiter = rate_limiter
        self.http = OkxHttpClient(
            credentials=credentials,
            base_url=base_url,
            transport=http_transport,
            rate_limiter=rate_limiter,
        )
        self.ws = OkxWsManager(
            credentials=credentials, event_bus=event_bus,
            timestamp_provider=self.http.clock.ws_timestamp, sync_time=self.http.sync_time,
        )
        self._order_cache: dict[str, OrderState] = {}
        self._collateral_cache: tuple[float, dict[str, SpotCollateralInfo]] | None = None
        self._collateral_lock = asyncio.Lock()
        self._auto_loan_enabled: bool = False
        self._margin_markets_cache: tuple[float, set[str]] | None = None
        self._spot_markets_cache: tuple[float, dict[str, str]] | None = None
        self._account_profile_cache: tuple[float, OkxAccountProfile] | None = None
        self._book_cache: dict[tuple[str, InstrumentType], OrderBookSnapshot] = {}
        self._book_cache_is_ws: dict[tuple[str, InstrumentType], bool] = {}
        self._ws_health_cache: tuple[int, AccountHealth, dict[str, SpotBalanceSnapshot]] | None = None
        self.event_bus.subscribe(OrderState, self._on_ws_order_state)
        self.event_bus.subscribe(OrderBookSnapshot, self._on_ws_orderbook)
        self.ws.set_account_callbacks(on_account=self._on_ws_account_push)

    async def get_spot_collateral_info(self, assets: list[str]) -> dict[str, SpotCollateralInfo]:
        """Read public tiers and account collateral flags once for the whole scanner.

        An absent/malformed row or failed account lookup is unknown, never proof
        of eligibility. Explicit empty tiers mean zero collateral value (e.g. VVV).
        """
        async with self._collateral_lock:
            if self._collateral_cache and time.monotonic() - self._collateral_cache[0] < 30:
                cached = self._collateral_cache[1]
                return {ccy: cached.get(ccy, SpotCollateralInfo()) for ccy in assets}
            rows = await self.http.get("/api/v5/public/discount-rate-interest-free-quota")
            flags: dict[str, bool] = {}
            flags_ok = False
            if self.credentials.api_key and not self.credentials.simulated:
                try:
                    account_rows = await self.http.get("/api/v5/account/collateral-assets", auth=True)
                    flags = {
                        str(r["ccy"]).upper(): r["collateralEnabled"] for r in account_rows
                        if r.get("ccy") and isinstance(r.get("collateralEnabled"), bool)
                    }
                    flags_ok = True
                except GatewayError:
                    logger.warning("Scanner could not verify account collateral flags")
            info: dict[str, SpotCollateralInfo] = {}
            for row in rows:
                ccy = str(row.get("ccy") or "").upper()
                if not ccy:
                    continue
                tiers = row.get("details")
                rate: Decimal | None = None
                discounts = []
                if isinstance(tiers, list):
                    if not tiers:
                        rate = Decimal("0")
                    else:
                        try:
                            ordered = sorted(tiers, key=lambda t: int(t["tier"]))
                            rates = [Decimal(t["discountRate"]) for t in ordered]
                            if (Decimal(ordered[0]["minAmt"]) == 0
                                    and all(r.is_finite() and 0 <= r <= 1 for r in rates)):
                                edge = Decimal(0)
                                for band, discount in zip(ordered, rates):
                                    if Decimal(band["minAmt"]) != edge:
                                        raise ValueError("invalid collateral tiers")
                                    upper = Decimal(band["maxAmt"] or "Infinity")
                                    if upper <= edge:
                                        raise ValueError("invalid collateral ceiling")
                                    discounts.append((upper, discount))
                                    edge = upper
                                rate = rates[0]
                        except (KeyError, TypeError, ValueError, InvalidOperation):
                            pass
                if rate == 0:
                    value = SpotCollateralInfo(False, rate, "该币种抵押折算率为 0，不计入有效抵押")
                elif flags.get(ccy) is False:
                    value = SpotCollateralInfo(False, rate, "当前账户未开启该币种抵押")
                elif rate is not None and flags.get(ccy) is True:
                    reason = "当前账户已开启抵押；展示公开首档折算率，实际折算随持仓档位变化"
                    if row.get("colRes") == "2":
                        reason += "；平台新增抵押受限，可能影响新订单"
                    value = SpotCollateralInfo(True, rate, reason, tuple(discounts))
                else:
                    reason = "未核实该币种抵押阶梯" if rate is None else "未核实当前账户抵押开关"
                    value = SpotCollateralInfo(None, rate, reason)
                info[ccy] = value
            # Failed account reads are not cached as a verified account snapshot.
            if flags_ok or not self.credentials.api_key:
                self._collateral_cache = (time.monotonic(), info)
            return {ccy: info.get(ccy, SpotCollateralInfo()) for ccy in assets}

    def _cache_orderbook(
        self, snapshot: OrderBookSnapshot, *, is_ws: bool,
    ) -> OrderBookSnapshot:
        """Atomically choose a market-time winner, sharing SPOT/MARGIN aliases."""
        inst = snapshot.inst_type or (
            InstrumentType.PERP if snapshot.symbol.endswith("-SWAP") else InstrumentType.SPOT
        )
        if inst == InstrumentType.MARGIN:
            inst = InstrumentType.SPOT
        key = (snapshot.symbol.strip().upper(), inst)
        previous = self._book_cache.get(key)
        if previous is not None and (
            snapshot.ts_ms < previous.ts_ms
            or (snapshot.ts_ms == previous.ts_ms
                and self._book_cache_is_ws.get(key, False) and not is_ws)
        ):
            return previous
        # No await between ordering, source metadata and alias writes. REST
        # completion time never replaces the exchange snapshot timestamp.
        self._book_cache[key] = snapshot
        self._book_cache_is_ws[key] = is_ws
        if inst == InstrumentType.SPOT:
            self._book_cache[(key[0], InstrumentType.MARGIN)] = snapshot
        return snapshot

    async def _on_ws_orderbook(self, snapshot: OrderBookSnapshot) -> None:
        self._cache_orderbook(snapshot, is_ws=True)

    @staticmethod
    def _book_covers_latest(snapshot: OrderBookSnapshot, latest: OrderBookSnapshot) -> bool:
        # An older REST depth response may supplement unseen levels only if it
        # agrees with every currently visible price AND quantity on both sides.
        return (
            snapshot.symbol == latest.symbol and snapshot.venue == latest.venue
            and bool(latest.bids and latest.asks)
            and snapshot.bids[:len(latest.bids)] == latest.bids
            and snapshot.asks[:len(latest.asks)] == latest.asks
        )

    def _on_ws_account_push(self, raw_row: dict[str, Any]) -> None:
        with suppress(Exception):
            health = parse_okx_account_health(raw_row)
            balances = parse_okx_balance_details(raw_row)
            self._ws_health_cache = (now_ms(), health, balances)

    def get_cached_orderbook(
        self, symbol: str, inst_type: InstrumentType, *, max_age_ms: int = 5000
    ) -> OrderBookSnapshot | None:
        snap = self._book_cache.get((symbol.strip().upper(), inst_type))
        if snap is None and inst_type == InstrumentType.MARGIN:
            snap = self._book_cache.get((symbol.strip().upper(), InstrumentType.SPOT))
        if snap is None:
            return None
        if snap.ts_ms > 0 and (now_ms() - snap.ts_ms) > max_age_ms:
            return None
        return snap

    def get_ws_cached_account(
        self, *, max_age_ms: int = 10000
    ) -> tuple[AccountHealth, dict[str, SpotBalanceSnapshot]] | None:
        if self._ws_health_cache is None:
            return None
        ts, h, b = self._ws_health_cache
        if (now_ms() - ts) > max_age_ms:
            return None
        return h, b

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
        with suppress(Exception):
            self.event_bus.unsubscribe(OrderBookSnapshot, self._on_ws_orderbook)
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

    async def get_usdt_usd_rate(self) -> Decimal | None:
        """Query OKX public `USDT-USD` index price for USD -> USDT conversion."""
        data = await self.http.get(
            "/api/v5/market/index-tickers",
            params={"instId": "USDT-USD"},
            auth=False,
        )
        if not data or not isinstance(data[0], dict):
            return None
        raw_px = data[0].get("idxPx")
        if raw_px in (None, ""):
            return None
        try:
            rate = Decimal(str(raw_px))
        except (InvalidOperation, ValueError):
            return None
        if not rate.is_finite() or rate <= Decimal("0"):
            return None
        return rate

    async def get_asset_valuation_usdt(self) -> dict[str, Any] | None:
        """Query OKX `GET /api/v5/asset/asset-valuation?ccy=USDT` across account buckets."""
        data = await self.http.get(
            "/api/v5/asset/asset-valuation",
            params={"ccy": "USDT"},
            auth=True,
        )
        if not data or not isinstance(data[0], dict):
            return None
        return data[0]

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

    @staticmethod
    def _parse_leverage_dec(raw: Any, label: str, *, min_val: Decimal = Decimal("1")) -> Decimal:
        if raw in (None, ""):
            raise LeverageSetupError(f"{label}: 缺少有效的杠杆或阶梯数值")
        try:
            val = Decimal(str(raw).strip())
        except (InvalidOperation, ValueError) as exc:
            raise LeverageSetupError(f"{label}: 无效数值 {raw!r}") from exc
        if not val.is_finite() or val < min_val:
            raise LeverageSetupError(f"{label}: 数值 {val} 低于最小允许值 {min_val}")
        return val

    async def get_confirmed_cross_leverage(
        self,
        *,
        base_ccy: str,
        perp_symbol: str,
        include_margin: bool = True,
    ) -> dict[str, Decimal]:
        """Read-only confirmation of current OKX cross-margin perp & margin leverage."""
        ccy_u = base_ccy.strip().upper()
        perp_u = perp_symbol.strip().upper()
        if include_margin:
            perp_rows, margin_rows = await asyncio.gather(
                self.http.get(
                    "/api/v5/account/leverage-info",
                    params={"instId": perp_u, "mgnMode": "cross"},
                    auth=True,
                ),
                self.http.get(
                    "/api/v5/account/leverage-info",
                    params={"ccy": ccy_u, "mgnMode": "cross"},
                    auth=True,
                ),
            )
            if not perp_rows:
                raise LeverageSetupError(f"{perp_u}: 无法确认永续当前全仓杠杆 (leverage-info 为空)")
            if not margin_rows:
                raise LeverageSetupError(f"{ccy_u}: 无法确认借币当前全仓杠杆 (leverage-info 为空)")
            perp_lev = self._parse_leverage_dec(perp_rows[0].get("lever"), f"{perp_u} 永续杠杆")
            margin_lev = self._parse_leverage_dec(margin_rows[0].get("lever"), f"{ccy_u} 借币杠杆")
            return {"perp": perp_lev, "margin": margin_lev}

        perp_rows = await self.http.get(
            "/api/v5/account/leverage-info",
            params={"instId": perp_u, "mgnMode": "cross"},
            auth=True,
        )
        if not perp_rows:
            raise LeverageSetupError(f"{perp_u}: 无法确认永续当前全仓杠杆 (leverage-info 为空)")
        perp_lev = self._parse_leverage_dec(perp_rows[0].get("lever"), f"{perp_u} 永续杠杆")
        return {"perp": perp_lev}

    async def set_cross_leverage(
        self,
        *,
        base_ccy: str,
        perp_symbol: str,
        leg: str,
        leverage: Decimal,
        expected_current: Decimal | None = None,
        allow_increase: bool = True,
        allow_decrease: bool = True,
    ) -> Decimal:
        """Set and read-back confirm OKX cross-margin leverage for a single leg."""
        norm_leg = "borrow" if leg == "margin" else leg
        if norm_leg not in {"borrow", "perp"} or not leverage.is_finite() or leverage < 1:
            raise LeverageSetupError("无效的目标杠杆或交易腿")
        target_int = int(leverage)
        if Decimal(target_int) != leverage:
            raise LeverageSetupError(f"OKX 全仓杠杆必须为正整数: {leverage}")
        params = {"mgnMode": "cross"}
        params["ccy" if norm_leg == "borrow" else "instId"] = (
            base_ccy.upper() if norm_leg == "borrow" else perp_symbol.upper()
        )

        async def confirmed() -> Decimal:
            rows = await self.http.get("/api/v5/account/leverage-info", params=params, auth=True)
            if len(rows) != 1:
                raise LeverageSetupError("自动匹配杠杆时无法唯一确认当前设置")
            return self._parse_leverage_dec(rows[0].get("lever"), "自动匹配杠杆确认")

        current = await confirmed()
        if current == leverage:
            return current
        if expected_current is not None and current != expected_current:
            raise LeverageSetupError("杠杆已被其他操作修改，停止自动调整并等待重新评估")
        if leverage > current and not allow_increase:
            raise LeverageSetupError("当前模式禁止上调杠杆")
        if leverage < current and not allow_decrease:
            raise LeverageSetupError("当前模式禁止下调杠杆")
        await self.http.post(
            "/api/v5/account/set-leverage",
            body={**params, "lever": str(target_int)},
            auth=True,
        )
        actual = await confirmed()
        if actual != leverage:
            raise LeverageSetupError(f"杠杆调整未确认：期望 {leverage}x，实际 {actual}x")
        logger.info("OKX leverage set: {} {} {}x -> {}x",
                    base_ccy.upper(), norm_leg, current, actual)
        return actual

    async def reduce_cross_leverage(
        self, *, base_ccy: str, perp_symbol: str, leg: str,
        leverage: Decimal, expected_current: Decimal,
    ) -> Decimal:
        """Fit a larger quantity tier by lowering and verifying just one leg."""
        return await self.set_cross_leverage(
            base_ccy=base_ccy,
            perp_symbol=perp_symbol,
            leg=leg,
            leverage=leverage,
            expected_current=expected_current,
            allow_increase=False,
            allow_decrease=True,
        )

    async def ensure_open_cross_leverage(
        self,
        *,
        base_ccy: str,
        perp_symbol: str,
        target_perp_leverage: int = 10,
        target_margin_leverage: int = 10,
        include_margin: bool = True,
        planned_add_base_qty: Decimal = Decimal("0"),
        perp_contract_val: Decimal | None = None,
        read_only: bool = False,
    ) -> dict[str, Decimal]:
        """Set and confirm OKX cross-margin perp/margin leverages within tier & instrument ceilings."""
        ccy_u = base_ccy.strip().upper()
        perp_u = perp_symbol.strip().upper()
        inst_family = f"{ccy_u}-USDT"
        planned_add = max(Decimal("0"), planned_add_base_qty)

        def _pick_tier(
            rows: list[dict[str, Any]], qty: Decimal, label: str
        ) -> tuple[int, dict[str, Any]]:
            if not rows:
                raise LeverageSetupError(f"{label}: 缺少 OKX 保证金阶梯")
            try:
                sorted_rows = sorted(rows, key=lambda r: int(r["tier"]))
            except (KeyError, TypeError, ValueError) as exc:
                raise LeverageSetupError(f"{label}: OKX 保证金阶梯格式无效") from exc
            max_end = Decimal("0")
            for idx, r in enumerate(sorted_rows, start=1):
                tier_max_sz = self._parse_leverage_dec(
                    r.get("maxSz"), f"{label} 阶梯 maxSz", min_val=Decimal("0.00000001")
                )
                self._parse_leverage_dec(r.get("maxLever"), f"{label} 阶梯 maxLever")
                max_end = max(max_end, tier_max_sz)
                if qty <= tier_max_sz:
                    return idx, r
            raise LeverageSetupError(
                f"{label}: 预计仓位 {qty} 超过 OKX 最高风险阶梯上限 {max_end}"
            )

        bal_rows, pos_rows, perp_tiers, perp_inst_rows, perp_lev_rows = await asyncio.gather(
            self.http.get("/api/v5/account/balance", auth=True),
            self.http.get("/api/v5/account/positions", auth=True),
            self.http.get(
                "/api/v5/public/position-tiers",
                params={"instType": "SWAP", "tdMode": "cross", "instFamily": inst_family},
                auth=False,
            ),
            self.http.get(
                "/api/v5/public/instruments",
                params={"instType": "SWAP", "instId": perp_u},
                auth=False,
            ),
            self.http.get(
                "/api/v5/account/leverage-info",
                params={"instId": perp_u, "mgnMode": "cross"},
                auth=True,
            ),
        )
        if not perp_tiers:
            raise LeverageSetupError(f"{perp_u}: 缺少 OKX 永续保证金阶梯")
        if not perp_inst_rows:
            raise LeverageSetupError(f"{perp_u}: 缺少 OKX 永续交易对配置")
        inst_perp_max_lever = self._parse_leverage_dec(
            perp_inst_rows[0].get("lever"), f"{perp_u} 交易对最大杠杆"
        )

        current_perp_contracts = Decimal("0")
        for row in pos_rows:
            if str(row.get("instId") or "").upper() == perp_u and row.get("mgnMode") == "cross":
                pos_raw = row.get("pos")
                if pos_raw not in (None, ""):
                    try:
                        pos_dec = Decimal(str(pos_raw).strip())
                    except (InvalidOperation, ValueError) as exc:
                        raise LeverageSetupError(f"{perp_u}: 无效持仓数量 {pos_raw!r}") from exc
                    if not pos_dec.is_finite():
                        raise LeverageSetupError(f"{perp_u}: 非有限持仓数量 {pos_raw!r}")
                    current_perp_contracts += abs(pos_dec)

        planned_perp_contracts = Decimal("0")
        if planned_add > Decimal("0"):
            ct_val = perp_contract_val
            if ct_val is None:
                raw_ct = perp_inst_rows[0].get("ctVal")
                if raw_ct not in (None, ""):
                    ct_val = self._parse_leverage_dec(
                        raw_ct, f"{perp_u} 合约面值", min_val=Decimal("0.00000001")
                    )
                else:
                    meta = await self.get_instrument_meta(perp_u, InstrumentType.PERP)
                    ct_val = meta.contract_val
            if ct_val <= Decimal("0"):
                raise LeverageSetupError(f"{perp_u}: 无效合约面值 ctVal={ct_val}")
            planned_perp_contracts = planned_add / ct_val

        projected_perp_contracts = current_perp_contracts + planned_perp_contracts
        _, cur_p_tier = _pick_tier(perp_tiers, current_perp_contracts, perp_u)
        _, proj_p_tier = _pick_tier(perp_tiers, projected_perp_contracts, perp_u)
        tier_perp_max = min(
            int(self._parse_leverage_dec(cur_p_tier.get("maxLever"), f"{perp_u} 当前阶梯杠杆")),
            int(self._parse_leverage_dec(proj_p_tier.get("maxLever"), f"{perp_u} 成交后阶梯杠杆")),
        )
        safe_perp = min(
            max(1, int(target_perp_leverage)),
            max(1, tier_perp_max),
            max(1, int(inst_perp_max_lever)),
        )
        cur_perp = (
            self._parse_leverage_dec(perp_lev_rows[0].get("lever"), f"{perp_u} 当前杠杆")
            if perp_lev_rows and perp_lev_rows[0].get("lever") not in (None, "")
            else None
        )
        if read_only:
            if cur_perp is None or cur_perp > min(tier_perp_max, inst_perp_max_lever):
                raise LeverageSetupError(f"{perp_u}: 当前杠杆无法通过成交后阶梯复核")
            confirmed_perp = cur_perp
        elif cur_perp != Decimal(safe_perp):
            post_rows = await self.http.post(
                "/api/v5/account/set-leverage",
                body={"instId": perp_u, "lever": str(safe_perp), "mgnMode": "cross"},
                auth=True,
            )
            if (
                post_rows
                and isinstance(post_rows[0], dict)
                and post_rows[0].get("lever") not in (None, "")
            ):
                post_lev = self._parse_leverage_dec(
                    post_rows[0].get("lever"), f"{perp_u} 设置返回杠杆"
                )
                if post_lev != Decimal(safe_perp):
                    raise LeverageSetupError(
                        f"{perp_u}: 永续杠杆设置返回不匹配 (期望 {safe_perp}x, 返回 {post_lev}x)"
                    )
            verify_perp_rows = await self.http.get(
                "/api/v5/account/leverage-info",
                params={"instId": perp_u, "mgnMode": "cross"},
                auth=True,
            )
            if not verify_perp_rows:
                raise LeverageSetupError(f"{perp_u}: 永续杠杆设置后确认查询返回为空")
            confirmed_perp = self._parse_leverage_dec(
                verify_perp_rows[0].get("lever"), f"{perp_u} 确认杠杆"
            )
            if confirmed_perp != Decimal(safe_perp):
                raise LeverageSetupError(
                    f"{perp_u}: 永续杠杆设置后未确认 (期望 {safe_perp}x, 实际 {confirmed_perp}x)"
                )
            logger.info("OKX leverage set: {} perp {}x -> {}x", ccy_u, cur_perp, confirmed_perp)
        else:
            assert cur_perp is not None
            confirmed_perp = cur_perp

        if not include_margin:
            return {"perp": confirmed_perp}

        margin_tiers, margin_inst_rows, margin_lev_rows = await asyncio.gather(
            self.http.get(
                "/api/v5/public/position-tiers",
                params={"instType": "MARGIN", "tdMode": "cross", "ccy": ccy_u},
                auth=False,
            ),
            self.http.get(
                "/api/v5/public/instruments",
                params={"instType": "MARGIN", "instId": inst_family},
                auth=False,
            ),
            self.http.get(
                "/api/v5/account/leverage-info",
                params={"ccy": ccy_u, "mgnMode": "cross"},
                auth=True,
            ),
        )
        if not margin_tiers:
            raise LeverageSetupError(f"{ccy_u}: 缺少 OKX 借币保证金阶梯")
        if not margin_inst_rows:
            raise LeverageSetupError(f"{inst_family}: 缺少 OKX 杠杆交易对配置")
        inst_margin_max_lever = self._parse_leverage_dec(
            margin_inst_rows[0].get("lever"), f"{inst_family} 杠杆交易对最大杠杆"
        )

        current_debt_base = Decimal("0")
        if bal_rows:
            for det in bal_rows[0].get("details", []):
                if str(det.get("ccy") or "").upper() == ccy_u:
                    liab_raw = det.get("liab")
                    if liab_raw not in (None, ""):
                        try:
                            current_debt_base = abs(Decimal(str(liab_raw).strip()))
                        except (InvalidOperation, ValueError) as exc:
                            raise LeverageSetupError(f"{ccy_u}: 无效负债字段 {liab_raw!r}") from exc
                    break

        def _safe_margin_from_tier(tier_row: dict[str, Any]) -> int:
            m_max_dec = self._parse_leverage_dec(
                tier_row.get("maxLever"), f"{ccy_u} 借币阶梯 maxLever"
            )
            return max(1, int(m_max_dec))

        projected_debt_base = current_debt_base + planned_add
        _, cur_m_tier = _pick_tier(margin_tiers, current_debt_base, f"{ccy_u}-MARGIN")
        _, proj_m_tier = _pick_tier(margin_tiers, projected_debt_base, f"{ccy_u}-MARGIN")
        tier_safe_m = min(
            _safe_margin_from_tier(cur_m_tier),
            _safe_margin_from_tier(proj_m_tier),
        )
        safe_margin = min(
            max(1, int(target_margin_leverage)),
            tier_safe_m,
            max(1, int(inst_margin_max_lever)),
        )
        cur_margin = (
            self._parse_leverage_dec(margin_lev_rows[0].get("lever"), f"{ccy_u} 当前借币杠杆")
            if margin_lev_rows and margin_lev_rows[0].get("lever") not in (None, "")
            else None
        )
        if read_only:
            if cur_margin is None or cur_margin > min(inst_margin_max_lever, Decimal(cur_m_tier["maxLever"]), Decimal(proj_m_tier["maxLever"])):
                raise LeverageSetupError(f"{ccy_u}: 当前借币杠杆无法通过成交后阶梯复核")
            confirmed_margin = cur_margin
        elif cur_margin != Decimal(safe_margin):
            post_m_rows = await self.http.post(
                "/api/v5/account/set-leverage",
                body={"ccy": ccy_u, "lever": str(safe_margin), "mgnMode": "cross"},
                auth=True,
            )
            if (
                post_m_rows
                and isinstance(post_m_rows[0], dict)
                and post_m_rows[0].get("lever") not in (None, "")
            ):
                post_m_lev = self._parse_leverage_dec(
                    post_m_rows[0].get("lever"), f"{ccy_u} 借币杠杆设置返回"
                )
                if post_m_lev != Decimal(safe_margin):
                    raise LeverageSetupError(
                        f"{ccy_u}: 借币杠杆设置返回不匹配 (期望 {safe_margin}x, 返回 {post_m_lev}x)"
                    )
            verify_margin_rows = await self.http.get(
                "/api/v5/account/leverage-info",
                params={"ccy": ccy_u, "mgnMode": "cross"},
                auth=True,
            )
            if not verify_margin_rows:
                raise LeverageSetupError(f"{ccy_u}: 借币杠杆设置后确认查询返回为空")
            confirmed_margin = self._parse_leverage_dec(
                verify_margin_rows[0].get("lever"), f"{ccy_u} 确认借币杠杆"
            )
            if confirmed_margin != Decimal(safe_margin):
                raise LeverageSetupError(
                    f"{ccy_u}: 借币杠杆设置后未确认 (期望 {safe_margin}x, 实际 {confirmed_margin}x)"
                )
            logger.info("OKX leverage set: {} borrow {}x -> {}x",
                        ccy_u, cur_margin, confirmed_margin)
        else:
            assert cur_margin is not None
            confirmed_margin = cur_margin

        return {"perp": confirmed_perp, "margin": confirmed_margin}

    async def get_spot_equity_and_liability(
        self, symbol: str, inst_type: InstrumentType
    ) -> tuple[Decimal, Decimal]:
        """Return `(equity_base, abs_liability_base)` for a spot/margin currency."""
        meta = await self.get_instrument_meta(symbol, inst_type)
        data = await self.http.get(
            "/api/v5/account/balance",
            params={"ccy": meta.base_ccy},
            auth=True,
        )
        if not data:
            return Decimal("0"), Decimal("0")
        for detail in data[0].get("details", []):
            if str(detail.get("ccy", "")).upper() == meta.base_ccy.upper():
                liab = (
                    abs(Decimal(str(detail["liab"])))
                    if detail.get("liab") not in (None, "")
                    else Decimal("0")
                )
                if detail.get("eq") not in (None, ""):
                    eq = Decimal(str(detail["eq"]))
                else:
                    cash_bal = (
                        Decimal(str(detail["cashBal"]))
                        if detail.get("cashBal") not in (None, "")
                        else Decimal("0")
                    )
                    eq = cash_bal - liab
                return eq, liab
        return Decimal("0"), Decimal("0")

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

    async def get_account_sample_inputs(
        self, symbols: list[str], margin_currencies: list[str], borrow_currencies: list[str],
    ) -> dict[str, dict[str, dict[str, Any]]]:
        """Fresh bulk inputs for a multi-currency sample; never cache account data."""
        pairs = [f"{s}-USDT" for s in symbols]
        swaps = [f"{s}-SWAP" for s in pairs]

        def select(rows, key, required):
            selected = {}
            for value in required:
                matches = [row for row in rows if row.get(key) == value]
                if len(matches) != 1:
                    raise GatewayError(f"批量账户采样 {value}: {key} 记录缺失或重复")
                selected[value] = matches[0]
            return selected

        async def public_rows(path, params, required):
            rows = await self.http.get(path, params=params, auth=False)
            selected = select(rows, "instId", required)
            if path not in {"/api/v5/market/index-tickers", "/api/v5/public/mark-price"}:
                return selected

            def age(row):
                try:
                    return now_ms() - int(row["ts"])
                except (KeyError, TypeError, ValueError):
                    return None

            async def refresh(inst_id):
                previous = selected[inst_id]
                # The all-instrument index response can lag individual reads
                # by tens of seconds. Re-read only aged/invalid price rows.
                previous_age = age(previous)
                if previous_age is not None and 0 <= previous_age <= 5000:
                    return
                query = {"instId": inst_id}
                if "instType" in params:
                    query["instType"] = params["instType"]
                fresh = select(
                    await self.http.get(path, params=query, auth=False), "instId", [inst_id],
                )[inst_id]
                # Keep whole price/timestamp rows together. Neither request
                # completion time nor a successful GET renews exchange data.
                valid = [row for row in (previous, fresh)
                         if (value := age(row)) is not None and 0 <= value <= 20000]
                if not valid:
                    raise GatewayError(
                        f"{inst_id} 行情补查仍过期或时间异常（原数据年龄{previous_age}ms，"
                        f"补查数据年龄{age(fresh)}ms），未发送订单"
                    )
                selected[inst_id] = max(valid, key=lambda row: int(row["ts"]))

            jobs = [asyncio.create_task(refresh(inst_id)) for inst_id in required]
            try:
                await asyncio.gather(*jobs)
            except BaseException:
                for job in jobs:
                    job.cancel()
                await asyncio.gather(*jobs, return_exceptions=True)
                raise
            return selected

        async def leverage(key, required):
            result = {}
            # OKX accepts at most 20 instrument IDs or currencies per request.
            for offset in range(0, len(required), 20):
                chunk = required[offset:offset + 20]
                rows = await self.http.get(
                    "/api/v5/account/leverage-info",
                    params={key: ",".join(chunk), "mgnMode": "cross"}, auth=True,
                )
                selected = select(rows, key, chunk)
                if any(row.get("mgnMode") != "cross" for row in selected.values()):
                    raise GatewayError("批量账户采样杠杆模式冲突")
                result.update(selected)
            return result

        async def interest():
            if not borrow_currencies:
                return {}
            params = {"ccy": borrow_currencies[0]} if len(borrow_currencies) == 1 else None
            rows = await self.http.get("/api/v5/account/interest-limits", params=params, auth=True)
            if len(rows) != 1:
                raise GatewayError("批量账户采样借币限额记录不唯一")
            selected = select(rows[0].get("records", []), "ccy", borrow_currencies)
            return {ccy: {"records": [row]} for ccy, row in selected.items()}

        jobs = [asyncio.create_task(coro) for coro in (
            public_rows("/api/v5/market/index-tickers", {"quoteCcy": "USDT"}, pairs),
            public_rows("/api/v5/public/mark-price", {"instType": "SWAP"}, swaps),
            leverage("instId", swaps), leverage("ccy", margin_currencies), interest(),
            public_rows("/api/v5/public/instruments", {"instType": "SWAP"}, swaps),
        )]
        try:
            rows = await asyncio.gather(*jobs)
        except BaseException:
            for job in jobs:
                job.cancel()
            await asyncio.gather(*jobs, return_exceptions=True)
            raise
        groups = ("index", "mark", "swap_leverage", "margin_leverage", "interest", "swap_instruments")
        return dict(zip(groups, rows))

    async def get_orderbook(
        self, symbol: str, inst_type: InstrumentType, depth: int = 5, *, whole: bool = False,
    ) -> OrderBookSnapshot:
        """REST snapshot of top N order book levels normalized to base currency.

        An answer that disagrees with a newer five-level update is replaced by that update.
        With ``whole`` the caller gets every level as read, and combines the two itself.
        """
        meta = await self.get_instrument_meta(symbol, inst_type)
        data = await self.http.get(
            "/api/v5/market/books",
            params={"instId": symbol, "sz": str(depth)},
            auth=False,
        )
        if not data:
            raise GatewayError(f"OKX /api/v5/market/books returned empty data for {symbol}")
        snap = parse_okx_orderbook(data[0], meta)
        latest = self._cache_orderbook(snap, is_ws=False)
        if whole or latest is snap or self._book_covers_latest(snap, latest):
            # Keep the original timestamp: callers still enforce their own
            # freshness/depth limits on coherent supplemental REST snapshots.
            return snap
        return latest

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

    async def list_usdt_spot_markets(self) -> dict[str, str]:
        """Fetch all USDT-quoted spot instruments mapped to their state (e.g. `live`, `suspend`)."""
        now_mono = time.monotonic()
        if (
            self._spot_markets_cache is not None
            and (now_mono - self._spot_markets_cache[0]) < 300.0
        ):
            return dict(self._spot_markets_cache[1])

        data = await self.http.get(
            "/api/v5/public/instruments",
            params={"instType": "SPOT"},
            auth=False,
        )
        states: dict[str, str] = {}
        for item in data or []:
            inst_id = str(item.get("instId") or "").upper()
            if not inst_id or str(item.get("quoteCcy") or "").upper() != "USDT":
                continue
            states[inst_id] = str(item.get("state") or "live").lower()
        self._spot_markets_cache = (now_mono, states)
        return dict(states)

    async def get_account_config(self, *, force_refresh: bool = False) -> OkxAccountProfile:
        """Read-only fetch of `/api/v5/account/config` combined with `/api/v5/account/risk-state`."""
        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._account_profile_cache is not None
            and (now_mono - self._account_profile_cache[0]) < 30.0
        ):
            return self._account_profile_cache[1]

        cfg_data = await self.http.get("/api/v5/account/config", auth=True)
        if not cfg_data:
            raise GatewayError("OKX /api/v5/account/config returned empty data")
        acct = cfg_data[0]
        uid = str(acct.get("uid") or "")
        if uid:
            self.http.set_uid(uid, main_uid=str(acct.get("mainUid") or ""))

        risk_state: dict[str, Any] | None = None
        with suppress(GatewayError):
            risk_rows = await self.http.get("/api/v5/account/risk-state", auth=True)
            if risk_rows:
                risk_state = risk_rows[0]

        profile = parse_okx_account_profile(acct, risk_state=risk_state)
        self._account_profile_cache = (now_mono, profile)
        return profile

    async def get_account_instruments(self, inst_type: InstrumentType) -> list[dict[str, Any]]:
        """Query account-available instruments via `GET /api/v5/account/instruments`."""
        okx_inst_type = OKX_INST_TYPE_MAP[inst_type]
        return await self.http.get(
            "/api/v5/account/instruments",
            params={"instType": okx_inst_type},
            auth=True,
        )

    async def get_account_risk_state(self) -> dict[str, Any]:
        """Query `GET /api/v5/account/risk-state` (forced repayment / at-risk alert)."""
        rows = await self.http.get("/api/v5/account/risk-state", auth=True)
        return rows[0] if rows else {}

    async def get_account_position_risk(self, inst_type: str | None = None) -> list[dict[str, Any]]:
        """Query `GET /api/v5/account/account-position-risk`."""
        params = {"instType": inst_type} if inst_type else None
        return await self.http.get(
            "/api/v5/account/account-position-risk",
            params=params,
            auth=True,
        )

    async def simulate_position_margin(
        self,
        *,
        perp_symbol: str,
        spot_base_delta: Decimal,
        perp_base_delta: Decimal,
        base_ccy: str,
        quote_usdt_delta: Decimal = Decimal("0"),
    ) -> dict[str, Any]:
        """
        Query OKX official `POST /api/v5/account/position-builder` (with `inclRealPosAndEq=True`)
        to simulate post-trade equity, IMR, MMR, and margin ratio.
        Never fabricates simulated numbers if unsupported or missing fields.
        """
        if not (
            self.credentials.api_key
            and self.credentials.api_secret
            and self.credentials.passphrase
        ):
            return {"available": False, "reason": "credentials_missing"}
        try:
            perp_meta = await self.get_instrument_meta(perp_symbol, InstrumentType.PERP)
            contracts = (
                (perp_base_delta / perp_meta.contract_val).quantize(Decimal("1"))
                if perp_meta.contract_val > Decimal("0")
                else perp_base_delta
            )
            sim_pos: list[dict[str, str]] = []
            if contracts != Decimal("0"):
                sim_pos.append({"instId": perp_symbol, "pos": str(contracts)})
            sim_asset: list[dict[str, str]] = []
            if spot_base_delta != Decimal("0"):
                sim_asset.append({"ccy": base_ccy.strip().upper(), "amt": str(spot_base_delta)})
            if quote_usdt_delta != Decimal("0"):
                sim_asset.append({"ccy": "USDT", "amt": str(quote_usdt_delta)})

            rows = await self.http.post(
                "/api/v5/account/position-builder",
                body={
                    "inclRealPosAndEq": True,
                    "simPos": sim_pos,
                    "simAsset": sim_asset,
                },
                auth=True,
            )
            if not rows or not isinstance(rows[0], dict):
                return {"available": False, "reason": "empty_position_builder_response"}
            row = rows[0]
            eq_raw = row.get("eq") or row.get("adjEq")
            mmr_raw = row.get("mmr")
            imr_raw = row.get("imr")
            mr_raw = row.get("mgnRatio")
            proj_eq = Decimal(str(eq_raw)) if eq_raw not in (None, "") else None
            proj_mmr = Decimal(str(mmr_raw)) if mmr_raw not in (None, "") else None
            proj_imr = Decimal(str(imr_raw)) if imr_raw not in (None, "") else None
            proj_mr = Decimal(str(mr_raw)) if mr_raw not in (None, "") else None
            if proj_mr is None and proj_eq is not None and proj_mmr is not None and proj_mmr > Decimal("0"):
                proj_mr = proj_eq / proj_mmr
            if proj_mr is None and proj_mmr == Decimal("0"):
                return {"available": False, "reason": "zero_mmr_in_simulation"}
            if proj_mr is None:
                return {"available": False, "reason": "missing_mgnRatio_in_position_builder"}
            return {
                "available": True,
                "projected_equity_usd": proj_eq,
                "projected_mmr_usd": proj_mmr,
                "projected_imr_usd": proj_imr,
                "projected_margin_ratio": proj_mr,
                "raw": row,
            }
        except Exception as exc:
            return {"available": False, "reason": f"position_builder_unavailable: {exc}"}

    async def get_account_interest_limits(
        self, ccy: str | None = None
    ) -> dict[str, dict[str, Any]]:
        """
        Query `GET /api/v5/account/interest-limits` without fabricating `0%` on missing rates.
        Returns normalized dict keyed by uppercase currency code.
        """
        params = {"ccy": ccy.strip().upper()} if ccy and ccy.strip() else None
        data = await self.http.get("/api/v5/account/interest-limits", params=params, auth=True)
        out: dict[str, dict[str, Any]] = {}
        if not data:
            return out
        records = data[0].get("records") if isinstance(data[0], dict) and "records" in data[0] else data
        if isinstance(records, list):
            for rec in records:
                if not isinstance(rec, dict):
                    continue
                parsed = parse_okx_interest_limit_record(rec)
                if parsed["ccy"]:
                    out[parsed["ccy"]] = parsed
        return out

    async def get_account_interest_rates(self, ccy: str | None = None) -> dict[str, Decimal]:
        """Query `GET /api/v5/account/interest-rate` returning hourly borrow rates by currency."""
        params = {"ccy": ccy.strip().upper()} if ccy and ccy.strip() else None
        data = await self.http.get("/api/v5/account/interest-rate", params=params, auth=True)
        out: dict[str, Decimal] = {}
        for row in data or []:
            if not isinstance(row, dict):
                continue
            parsed = parse_okx_account_interest_rate_row(row)
            if parsed is not None:
                out[parsed[0]] = parsed[1]
        return out

    async def get_public_interest_rate_loan_quota(
        self, *, stgy_type: str | None = None
    ) -> dict[str, Any]:
        """Query `GET /api/v5/public/interest-rate-loan-quota` including `stgyType` config."""
        params = {"stgyType": stgy_type} if stgy_type is not None else None
        data = await self.http.get(
            "/api/v5/public/interest-rate-loan-quota",
            params=params,
            auth=False,
        )
        if not data:
            return {"basic": {}, "vip": [], "regular": [], "configCcyList": [], "config": []}
        return parse_okx_public_loan_quota_full(data[0])

    async def get_max_avail_size(
        self,
        symbol: str,
        *,
        td_mode: str = "cross",
        ccy: str | None = None,
    ) -> dict[str, Decimal]:
        """Query `GET /api/v5/account/max-avail-size` (`availBuy` and `availSell`)."""
        params: dict[str, Any] = {"instId": symbol, "tdMode": td_mode}
        if ccy:
            params["ccy"] = ccy
        rows = await self.http.get("/api/v5/account/max-avail-size", params=params, auth=True)
        if not rows:
            return {}
        row = rows[0]
        out: dict[str, Decimal] = {}
        for key in ("availBuy", "availSell"):
            val = row.get(key)
            if val not in (None, ""):
                out[key] = Decimal(str(val))
        return out

    async def get_max_loan_detailed(
        self,
        spot_symbols: list[str],
        *,
        mgn_mode: str = "cross",
    ) -> tuple[dict[str, Decimal], dict[str, str]]:
        """
        Query `/api/v5/account/max-loan` (`side == "sell"`) in chunks of 5 instruments,
        explicitly separating confirmed `0` quota from API errors (`errors_by_symbol`).
        """
        if not (
            self.credentials.api_key
            and self.credentials.api_secret
            and self.credentials.passphrase
        ):
            return {}, {s.strip().upper(): "credentials_missing" for s in spot_symbols if s.strip()}

        cleaned = list(dict.fromkeys(s.strip().upper() for s in spot_symbols if s.strip()))
        if not cleaned:
            return {}, {}

        loans: dict[str, Decimal] = {}
        errors: dict[str, str] = {}
        sem = asyncio.Semaphore(4)

        async def _fetch_chunk(chunk: list[str]) -> None:
            async with sem:
                try:
                    rows = await self.http.get(
                        "/api/v5/account/max-loan",
                        params={"instId": ",".join(chunk), "mgnMode": mgn_mode},
                        auth=True,
                    )
                    seen_sell: set[str] = set()
                    for row in rows or []:
                        if str(row.get("side") or "").lower() != "sell":
                            continue
                        inst_id = str(row.get("instId") or "").upper()
                        if inst_id:
                            seen_sell.add(inst_id)
                            raw_loan = row.get("maxLoan")
                            if raw_loan in (None, ""):
                                errors[inst_id] = "maxLoan_missing"
                            else:
                                try:
                                    value = Decimal(str(raw_loan))
                                    if not value.is_finite() or value < 0:
                                        raise ValueError("invalid maxLoan")
                                    loans[inst_id] = value
                                except (InvalidOperation, ValueError):
                                    errors[inst_id] = "maxLoan_invalid"
                    for sym in chunk:
                        if sym not in seen_sell and sym not in errors:
                            errors[sym] = "max_loan_sell_row_missing"
                except GatewayError as chunk_exc:
                    for sym in chunk:
                        try:
                            single = await self.http.get(
                                "/api/v5/account/max-loan",
                                params={"instId": sym, "mgnMode": mgn_mode},
                                auth=True,
                            )
                            matched = False
                            for row in single or []:
                                if str(row.get("side") or "").lower() != "sell":
                                    continue
                                inst_id = str(row.get("instId") or sym).upper()
                                raw_loan = row.get("maxLoan")
                                if raw_loan in (None, ""):
                                    errors[inst_id] = "maxLoan_missing"
                                else:
                                    try:
                                        value = Decimal(str(raw_loan))
                                        if not value.is_finite() or value < 0:
                                            raise ValueError("invalid maxLoan")
                                        loans[inst_id] = value
                                    except (InvalidOperation, ValueError):
                                        errors[inst_id] = "maxLoan_invalid"
                                matched = True
                            if not matched:
                                errors[sym] = "max_loan_sell_row_missing"
                        except GatewayError as exc:
                            errors[sym] = str(exc) or str(chunk_exc)

        chunks = [cleaned[i : i + 5] for i in range(0, len(cleaned), 5)]
        await asyncio.gather(*(_fetch_chunk(chunk) for chunk in chunks))
        return loans, errors

    async def get_interest_accrued(
        self, ccy: str | None = None, *, limit: int = 100
    ) -> list[dict[str, Any]]:
        """Query `GET /api/v5/account/interest-accrued` for real accrued interest charges."""
        params: dict[str, Any] = {"limit": str(limit)}
        if ccy:
            params["ccy"] = ccy.strip().upper()
        return await self.http.get("/api/v5/account/interest-accrued", params=params, auth=True)

    async def get_account_bills(
        self,
        bill_type: str | None = None,
        *,
        ccy: str | None = None,
        inst_type: str | None = None,
        after: str | None = None,
        begin: int | None = None,
        end: int | None = None,
        limit: int = 100,
        archive: bool = False,
    ) -> list[dict[str, Any]]:
        """Query `GET /api/v5/account/bills` (or `bills-archive` when `archive=True`)."""
        params: dict[str, Any] = {"limit": str(limit)}
        if bill_type:
            params["type"] = bill_type
        if ccy:
            params["ccy"] = ccy.strip().upper()
        if inst_type:
            params["instType"] = inst_type.strip().upper()
        if after:
            params["after"] = str(after)
        if begin is not None:
            params["begin"] = str(int(begin))
        if end is not None:
            params["end"] = str(int(end))
        path = "/api/v5/account/bills-archive" if archive else "/api/v5/account/bills"
        return await self.http.get(path, params=params, auth=True)

    async def precheck_delta_neutral(self, stgy_type: str = "1") -> dict[str, Any]:
        """Strictly read-only eligibility check via `GET /api/v5/account/precheck-set-delta-neutral`."""
        rows = await self.http.get(
            "/api/v5/account/precheck-set-delta-neutral",
            params={"stgyType": stgy_type},
            auth=True,
        )
        return rows[0] if rows else {}

    async def get_spot_manual_max_loan(self, ccy: str) -> Decimal | None:
        """Return the currency-level Spot manual borrowing quota in units of ccy."""
        symbol = ccy.strip().upper()
        rows = await self.http.get(
            "/api/v5/account/max-loan", params={"ccy": symbol, "mgnMode": "cross"}, auth=True
        )
        for row in rows:
            if isinstance(row, dict) and row.get("ccy") == symbol:
                try:
                    quota = Decimal(str(row.get("maxLoan")))
                except InvalidOperation:
                    continue
                if quota.is_finite() and quota >= 0:
                    return quota
        return None

    async def get_spot_manual_borrow_history(self, ccy: str) -> list[tuple[int, Decimal, Decimal]]:
        """Return manual borrow events as timestamp, amount and accumulated debt."""
        rows = await self.http.get(
            "/api/v5/account/spot-borrow-repay-history",
            params={"ccy": ccy, "type": "manual_borrow", "limit": "100"}, auth=True,
        )
        events = []
        for row in rows:
            if not isinstance(row, dict) or row.get("ccy") != ccy or row.get("type") != "manual_borrow":
                raise GatewayError("无法确认 OKX 手动借币记录的币种或类型")
            try:
                stamp = int(row["ts"])
                qty = Decimal(str(row["amt"]))
                debt = Decimal(str(row["accBorrowed"]))
            except (KeyError, ValueError, TypeError, InvalidOperation) as exc:
                raise GatewayError("OKX 手动借币记录字段无效") from exc
            if not qty.is_finite() or not debt.is_finite() or qty <= 0 or debt < 0 or stamp <= 0:
                raise GatewayError("OKX 手动借币记录数值无效")
            events.append((stamp, qty, debt))
        return events

    async def spot_manual_borrow_repay(
        self,
        ccy: str,
        side: str,
        amt: Decimal,
        *,
        authorized: bool = False,
    ) -> dict[str, Any]:
        """
        Execute `POST /api/v5/account/spot-manual-borrow-repay` ONLY when explicitly authorized
        AND account mode is Spot mode with manual borrowing enabled (`acctLv == "1"`).
        """
        if not authorized:
            raise PreTradeCheckError("Manual spot borrow/repay requires explicit authorization.")
        profile = await self.get_account_config()
        if not profile.spot_manual_borrow_supported:
            raise PreTradeCheckError(
                f"spot-manual-borrow-repay is not supported in OKX account mode {profile.account_mode_label} "
                f"(acctLv={profile.acct_lv!r}) unless Spot borrowing is enabled."
            )
        side_norm = side.strip().lower()
        if side_norm not in {"borrow", "repay"}:
            raise ValueError(f"side must be 'borrow' or 'repay', got {side!r}")
        if not amt.is_finite() or amt <= 0:
            raise ValueError("Manual spot borrow/repay amount must be positive and finite")
        rows = await self.http.post(
            "/api/v5/account/spot-manual-borrow-repay",
            body={
                "ccy": ccy.strip().upper(),
                "side": side_norm,
                "amt": format(amt, "f"),
            },
            auth=True,
        )
        if len(rows) != 1 or not isinstance(rows[0], dict):
            return {}
        row = rows[0]
        code = str(row.get("sCode") or "0")
        if code != "0":
            raise_for_okx_error(code, str(row.get("sMsg") or ""))
        return row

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
        loans, _ = await self.get_max_loan_detailed(spot_symbols, mgn_mode=mgn_mode)
        return loans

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
                    with suppress(GatewayError):  # One contract without a rate must not hide the rest.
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
        Never fabricates `0%` when `rate` is missing/empty.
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
                            with suppress(GatewayError):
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

    async def get_borrow_rate_history(self, ccy: str, *, hours: int = 25) -> list[Decimal]:
        """Public hourly borrow rates as annualised percent, newest first.

        Empty for a coin that OKX keeps no record of.
        """
        return [rate for _, rate in await self.get_borrow_rate_points(ccy, hours=hours)]

    async def get_borrow_rate_points(
        self, ccy: str, *, hours: int = 25
    ) -> list[tuple[int, Decimal]]:
        """The same rates with the start of the hour each one applied to."""
        try:
            rows = await self.http.get(
                "/api/v5/finance/savings/lending-rate-history",
                params={"ccy": ccy.upper(), "limit": str(hours)},
                auth=False,
            )
        except GatewayError as exc:
            if exc.code == "58003":  # Savings doesn't support this crypto.
                return []
            raise
        points = []
        for row in rows or []:
            with suppress(InvalidOperation, TypeError, ValueError):
                points.append((int(row.get("ts") or 0), Decimal(str(row.get("rate"))) * 100))
        return points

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

    async def _order_payload(self, req: OrderRequest) -> tuple[dict[str, Any], Decimal]:
        """The request body and the base quantity after rounding to whole lots."""
        meta = await self.get_instrument_meta(req.symbol, req.inst_type)
        spot_td_mode = "cash"
        needs_multi_ccy_cross_check = (
            (req.inst_type == InstrumentType.SPOT and not req.auto_borrow_repay)
            or (
                req.inst_type == InstrumentType.MARGIN
                and req.margin_mode == MarginMode.CROSS
                and req.order_type == OrderType.MARKET
                and req.market_quote_notional_usdt is None
            )
        )
        if needs_multi_ccy_cross_check:
            # Trade mode follows the account, not the availability of borrowing.
            # Multi-currency / Portfolio accounts require `cross` even for SPOT-only
            # coins (e.g. VVV). Missing MARGIN tiers do not make `cash` valid.
            # Cross-margin MARKET orders in Multi-currency / Portfolio accounts also
            # require `tgtCcy="base_ccy"` (without `ccy`) so BUY `sz` stays in base coins.
            profile = await self.get_account_config()
            if profile.acct_lv in {OKX_ACCT_MULTI_CCY_MARGIN, OKX_ACCT_PORTFOLIO_MARGIN}:
                spot_td_mode = "cross"
        payload = build_okx_order_payload(req, meta, spot_td_mode=spot_td_mode)
        _, actual_base_qty = base_qty_to_exchange_size(
            req.qty_base, meta, strict_min_check=True, ref_price=req.price
        )
        if req.tag in {"arbtaker", "arb_taker"}:
            self.ws.register_order_role(req.client_order_id, LegRole.TAKER)
        elif req.tag in {"arbmaker", "arb_maker"}:
            self.ws.register_order_role(req.client_order_id, LegRole.MAKER)
        return payload, actual_base_qty

    async def place_order(
        self, req: OrderRequest, *, pre_submit_check: Callable[[], None] | None = None,
    ) -> OrderState:
        """Submit a new Maker or Taker order."""
        payload, actual_base_qty = await self._order_payload(req)
        data = await self.http.post(
            "/api/v5/trade/order", body=payload, auth=True,
            **({"before_send": pre_submit_check} if pre_submit_check else {}),
        )
        item = self._ensure_okx_item_ok(data, "place_order")
        return self._accepted_order(req, payload, actual_base_qty, item)

    async def place_orders(
        self, reqs: list[OrderRequest], *, pre_submit_check: Callable[[], None] | None = None,
    ) -> list[OrderState | GatewayError]:
        """Submit up to 20 orders in one request. OKX takes them in turn, each on its own.

        Returns the state or the refusal of every order. (Only portfolio margin accounts
        have all of them refused together.)
        """
        prepared = [await self._order_payload(req) for req in reqs]
        data = await self.http.post(
            "/api/v5/trade/batch-orders", body=[payload for payload, _ in prepared], auth=True,
            item_results=True, **({"before_send": pre_submit_check} if pre_submit_check else {}),
        )
        if len(data) != len(reqs) or any(
            (item.get("clOrdId") or req.client_order_id) != req.client_order_id
            for req, item in zip(reqs, data, strict=True)
        ):
            raise GatewayError("OKX batch order response is incomplete", outcome_unknown=True)
        results: list[OrderState | GatewayError] = []
        for req, (payload, qty), item in zip(reqs, prepared, data, strict=True):
            try:
                item = self._ensure_okx_item_ok([item], "place_orders")
                results.append(self._accepted_order(req, payload, qty, item))
            except GatewayError as exc:
                results.append(exc)
        return results

    def _accepted_order(
        self, req: OrderRequest, payload: dict[str, Any], qty: Decimal, item: dict[str, Any],
    ) -> OrderState:
        placed_px = Decimal(payload["px"]) if "px" in payload else req.price
        ts = now_ms()
        ex_ord_id = str(item.get("ordId") or "")
        cl_ord_id = str(item.get("clOrdId") or req.client_order_id)
        if ex_ord_id and req.tag in {"arbtaker", "arb_taker"}:
            self.ws.register_exchange_order_role(ex_ord_id, LegRole.TAKER)
        elif ex_ord_id and req.tag in {"arbmaker", "arb_maker"}:
            self.ws.register_exchange_order_role(ex_ord_id, LegRole.MAKER)
        latest = self._order_cache.get(cl_ord_id) or self._order_cache.get(ex_ord_id)
        if latest is not None and (latest.status.is_terminal or latest.filled_qty_base > 0):
            # An acknowledgement is acceptance, not a newer execution snapshot.
            # A private WS fill may already have arrived while POST was awaiting its response.
            return latest
        state = OrderState(
            client_order_id=cl_ord_id,
            exchange_order_id=ex_ord_id,
            venue=VenueId.OKX,
            symbol=req.symbol,
            inst_type=req.inst_type,
            side=req.side,
            order_type=req.order_type,
            price=placed_px,
            qty_base=qty,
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
        if self.ws.is_private_connected and meta.inst_id_code is not None:
            ws_payload = {k: v for k, v in payload.items() if k != "instId"}
            ws_payload["instIdCode"] = meta.inst_id_code
            identity = self.http.quota_identity("trade_write", req.symbol)
            if self.rate_limiter is not None:
                await self.rate_limiter.acquire("trade_write", identity, apply_jitter=False)
            try:
                data = await self.ws.amend_order(ws_payload)
            except GatewayError as exc:
                if exc.code == "ws_not_ready" and not exc.outcome_unknown:
                    # The connection may have dropped while waiting for the shared quota.
                    data = await self.http.post("/api/v5/trade/amend-order", body=payload, auth=True)
                else:
                    if self.rate_limiter is not None and exc.code == "50011":
                        await self.rate_limiter.record_rate_limit("trade_write", identity)
                    # Never replay an ambiguous write: reconcile via the existing engine path.
                    raise
            if self.rate_limiter is not None:
                await self.rate_limiter.record_success("trade_write", identity)
        else:
            data = await self.http.post("/api/v5/trade/amend-order", body=payload, auth=True)
        item = self._ensure_okx_item_ok(data, "amend_order")
        return self._amended_order(req, meta, item, prev, effective_side)

    async def amend_orders(self, reqs: list[AmendOrderRequest]) -> list[OrderState | GatewayError]:
        """Move orders of one instrument together. Returns the state or the refusal of each."""
        results: list[OrderState | GatewayError] = []
        for start in range(0, len(reqs), 20):
            chunk = reqs[start : start + 20]
            try:
                results += await self._amend_chunk(chunk)
            except GatewayError as exc:
                results += [exc] * len(chunk)
        return results

    async def _amend_chunk(self, reqs: list[AmendOrderRequest]) -> list[OrderState | GatewayError]:
        meta = await self.get_instrument_meta(reqs[0].symbol, reqs[0].inst_type)
        previous = [
            self._order_cache.get(r.client_order_id) or self._order_cache.get(r.exchange_order_id)
            for r in reqs
        ]
        sides = [
            r.side or (prev.side if prev else OrderSide.BUY)
            for r, prev in zip(reqs, previous, strict=True)
        ]
        payloads = [
            build_okx_amend_payload(r, meta, side=side) for r, side in zip(reqs, sides, strict=True)
        ]
        data = None
        if self.ws.is_private_connected and meta.inst_id_code is not None:
            identity = self.http.quota_identity("batch_amend")
            if self.rate_limiter is not None:
                await self.rate_limiter.acquire(
                    "batch_amend", identity, apply_jitter=False, cost=len(reqs))
            try:
                data = await self.ws.amend_orders([
                    {**{k: v for k, v in p.items() if k != "instId"}, "instIdCode": meta.inst_id_code}
                    for p in payloads
                ])
            except GatewayError as exc:
                if exc.code != "ws_not_ready" or exc.outcome_unknown:
                    raise  # Never replay an ambiguous write.
            if self.rate_limiter is not None and any(
                str(item.get("sCode")) == "50011" for item in data or ()
            ):
                await self.rate_limiter.record_rate_limit("batch_amend", identity)
        if data is None:
            data = await self.http.post(
                "/api/v5/trade/amend-batch-orders", body=payloads, auth=True, item_results=True)
        if len(data) != len(reqs):
            raise GatewayError("OKX batch amend response is incomplete", outcome_unknown=True)
        results: list[OrderState | GatewayError] = []
        for req, item, prev, side in zip(reqs, data, previous, sides, strict=True):
            try:
                item = self._ensure_okx_item_ok([item], "amend_orders")
                results.append(self._amended_order(req, meta, item, prev, side))
            except GatewayError as exc:
                results.append(exc)
        return results

    def _amended_order(self, req, meta, item, prev, effective_side) -> OrderState:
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

    async def cancel_orders(self, symbol: str, client_order_ids: list[str]) -> None:
        """Ask to cancel these orders. An order that is already closed is no error."""
        for start in range(0, len(client_order_ids), 20):
            await self.http.post(
                "/api/v5/trade/cancel-batch-orders", auth=True, item_results=True,
                body=[{"instId": symbol, "clOrdId": cid}
                      for cid in client_order_ids[start : start + 20]],
            )

    async def cancel_all_after(self, timeout_sec: int, *, tag: str) -> None:
        """Dead man's switch: OKX cancels the orders with this tag unless renewed in time.

        0 disarms it, otherwise 10 to 120 seconds. One request per second and tag.
        """
        await self.http.post(
            "/api/v5/trade/cancel-all-after",
            body={"timeOut": str(timeout_sec), "tag": tag}, auth=True,
        )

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

    async def verify_absent_swap_hedge(
        self, order: OrderState, *, spot_symbol: str, expected_spot: Decimal, expected_perp: Decimal,
    ) -> bool:
        """Require independent, fresh exchange evidence before retiring an unacknowledged hedge."""
        symbol = order.symbol
        since = order.created_ts_ms - 1000
        # The fills endpoint is a recent-history window. Never infer absence outside it.
        if not 0 < now_ms() - since < 2 * 86_400_000:
            return False

        async def rows(path: str, **params: str) -> list[dict[str, Any]]:
            return await self.http.get("/api/v5/" + path, params=params, auth=True, require_data_list=True)

        for inst in (symbol, spot_symbol):
            if await rows("trade/orders-pending", instId=inst):
                return False
        # Any intervening swap activity, even from another client, needs reconciliation.
        for endpoint in ("trade/orders-history", "trade/fills"):
            if await rows(endpoint, instType="SWAP", instId=symbol, begin=str(since)):
                return False

        meta = await self.get_instrument_meta(symbol, InstrumentType.PERP)
        positions = await rows("account/positions", instId=symbol, instType="SWAP")
        contracts = Decimal("0")
        for position in positions:
            if position.get("instId") != symbol or position.get("posSide") != "net":
                return False
            contracts += Decimal(position["pos"])
        if exchange_size_to_base_qty(contracts, meta) != expected_perp:
            return False
        balances = await rows("account/balance", ccy=meta.base_ccy)
        if len(balances) != 1:
            return False
        coins = [r for r in balances[0]["details"] if r.get("ccy") == meta.base_ccy]
        if len(coins) != 1 or Decimal(coins[0]["eq"]) != expected_spot:
            return False
        # A successful empty response, a timeout and a temporary outage are NOT 51603.
        try:
            await rows("trade/order", instId=symbol, clOrdId=order.client_order_id)
        except OrderNotFoundError as exc:
            return exc.code == "51603"
        return False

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
        if inst_type == InstrumentType.MARGIN:
            # OKX Multi-Currency / Portfolio Margin accounts report cross-margin
            # spot orders under instType=SPOT rather than MARGIN.
            margin_rows, spot_rows = await asyncio.gather(
                self.http.get(
                    "/api/v5/trade/orders-pending",
                    params={"instType": "MARGIN", "instId": symbol},
                    auth=True,
                ),
                self.http.get(
                    "/api/v5/trade/orders-pending",
                    params={"instType": "SPOT", "instId": symbol},
                    auth=True,
                ),
            )
            data: list[dict[str, Any]] = []
            seen_keys: set[str] = set()
            for entry in (*margin_rows, *spot_rows):
                dedup_key = str(entry.get("ordId") or entry.get("clOrdId") or "")
                if dedup_key:
                    if dedup_key in seen_keys:
                        continue
                    seen_keys.add(dedup_key)
                data.append(entry)
        else:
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
        if not data and inst_type == InstrumentType.MARGIN:
            # Multi-currency cross spot auto-borrow orders are reported as SPOT
            # by OKX even though the strategy correctly models a margin leg.
            # Query only this exact order; genuine MARGIN fills are unchanged.
            data = await self.http.get(
                "/api/v5/trade/fills",
                params={"instType": "SPOT", "instId": symbol, "ordId": ord_id},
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
