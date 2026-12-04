"""OKX unified account health, paired arbitrage portfolio aggregation, scanner & risk patrol."""

import asyncio
import time
from collections.abc import Callable
from contextlib import suppress
from decimal import Decimal

from loguru import logger

from funding_arb.config.loader import ExchangeCredentials
from funding_arb.config.schema import ExchangeConfig
from funding_arb.core.enums import Environment, InstrumentType, VenueId
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import (
    AccountHealth,
    BorrowRateSnapshot,
    FundingSnapshot,
    PerpPositionSnapshot,
    SpotBalanceSnapshot,
    now_ms,
)
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.monitor.notifier import AlertSeverity, BaseNotifier, NoopNotifier
from funding_arb.server.schemas import (
    AccountHealthResponse,
    PortfolioPairResponse,
    PortfolioSummaryResponse,
    ScanOpportunityResponse,
    dec_to_str,
    quantize_str,
)
from funding_arb.strategy.scanner import scan_okx_funding_opportunities

_STABLECOINS = frozenset({"USDT", "USDC", "USD", "FDUSD", "TUSD", "DAI"})
_PCT_MULTIPLIER = Decimal("100")


def aggregate_arb_portfolio(
    *,
    env: Environment,
    simulated: bool,
    health: AccountHealth | None,
    balances: dict[str, SpotBalanceSnapshot],
    swap_positions: list[PerpPositionSnapshot],
    funding_map: dict[str, FundingSnapshot],
    borrow_map: dict[str, BorrowRateSnapshot],
    fallback_prices: dict[str, Decimal] | None = None,
    delta_warning_usdt: Decimal = Decimal("500"),
    credentials_configured: bool = True,
    risk_monitor_enabled: bool = False,
    warning: str | None = None,
    ts_ms: int | None = None,
) -> PortfolioSummaryResponse:
    """Pair OKX Spot/Margin balances with USDT SWAP positions and evaluate net delta & net APR."""
    pos_by_base: dict[str, PerpPositionSnapshot] = {}
    for pos in swap_positions:
        if pos.position_base != Decimal("0"):
            pos_by_base[pos.base_ccy.upper()] = pos

    target_bases: set[str] = set(pos_by_base.keys())
    for ccy, bal in balances.items():
        up_ccy = ccy.upper()
        if up_ccy in _STABLECOINS:
            continue
        if bal.liability_base > Decimal("0"):
            target_bases.add(up_ccy)

    pairs: list[PortfolioPairResponse] = []
    total_arb_notional = Decimal("0")
    total_net_delta_usdt = Decimal("0")
    total_abs_net_delta_usdt = Decimal("0")
    weighted_apr_numer = Decimal("0")
    weighted_apr_denom = Decimal("0")

    for base_ccy in sorted(target_bases):
        pos = pos_by_base.get(base_ccy)
        bal = balances.get(base_ccy)
        spot_symbol = f"{base_ccy}-USDT"
        perp_symbol = pos.symbol if pos is not None else f"{base_ccy}-USDT-SWAP"

        spot_base = bal.equity_base if bal is not None else Decimal("0")
        spot_cash_base = bal.cash_balance_base if bal is not None else Decimal("0")
        spot_liability_base = bal.liability_base if bal is not None else Decimal("0")
        spot_equity_usd = bal.equity_usd if bal is not None else Decimal("0")

        perp_base = pos.position_base if pos is not None else Decimal("0")
        perp_avg_price = pos.avg_price if pos is not None else Decimal("0")
        perp_upl = pos.unrealized_pnl_usd if pos is not None else Decimal("0")

        funding = funding_map.get(perp_symbol)
        borrow = borrow_map.get(base_ccy)

        mark_price = pos.mark_price if pos is not None else Decimal("0")
        if mark_price <= Decimal("0") and funding is not None:
            if funding.mark_price is not None and funding.mark_price > Decimal("0"):
                mark_price = funding.mark_price
            elif funding.index_price is not None and funding.index_price > Decimal("0"):
                mark_price = funding.index_price
        if mark_price <= Decimal("0") and fallback_prices:
            fb = fallback_prices.get(base_ccy)
            if fb is not None and fb > Decimal("0"):
                mark_price = fb
        if (
            mark_price <= Decimal("0")
            and spot_base != Decimal("0")
            and spot_equity_usd != Decimal("0")
        ):
            mark_price = abs(spot_equity_usd / spot_base)
        if mark_price <= Decimal("0") and perp_avg_price > Decimal("0"):
            mark_price = perp_avg_price

        net_delta_base = spot_base + perp_base
        net_delta_usdt = net_delta_base * mark_price
        abs_net_delta_usdt = abs(net_delta_usdt)
        delta_warning = abs_net_delta_usdt > delta_warning_usdt

        if perp_base < Decimal("0") or (perp_base == Decimal("0") and spot_base >= Decimal("0")):
            direction = "positive"
        else:
            direction = "negative"

        funding_rate_pct = funding.funding_rate * _PCT_MULTIPLIER if funding is not None else None
        predicted_rate_pct = (
            funding.predicted_rate * _PCT_MULTIPLIER
            if funding is not None and funding.predicted_rate is not None
            else None
        )

        if funding is not None:
            funding_apr = (
                funding.annualized_apr_pct
                if direction == "positive"
                else -funding.annualized_apr_pct
            )
        else:
            funding_apr = None

        if borrow is not None and (direction == "negative" or spot_liability_base > Decimal("0")):
            borrow_apr = borrow.annualized_apr_pct
        else:
            borrow_apr = Decimal("0")

        net_apr = (funding_apr - borrow_apr) if funding_apr is not None else None
        is_rate_inverted = net_apr is not None and net_apr < Decimal("0")

        max_leg_base = max(abs(spot_base), abs(perp_base))
        arb_notional = (
            max_leg_base * mark_price if mark_price > Decimal("0") else abs(spot_equity_usd)
        )
        if spot_base * perp_base < Decimal("0"):
            close_qty = min(abs(spot_base), abs(perp_base))
        else:
            close_qty = max_leg_base

        total_arb_notional += arb_notional
        total_net_delta_usdt += net_delta_usdt
        total_abs_net_delta_usdt += abs_net_delta_usdt
        if net_apr is not None and arb_notional > Decimal("0"):
            weighted_apr_numer += arb_notional * net_apr
            weighted_apr_denom += arb_notional

        pairs.append(
            PortfolioPairResponse(
                base_ccy=base_ccy,
                spot_symbol=spot_symbol,
                perp_symbol=perp_symbol,
                direction=direction,
                spot_base=dec_to_str(spot_base) or "0",
                spot_cash_base=dec_to_str(spot_cash_base) or "0",
                spot_liability_base=dec_to_str(spot_liability_base) or "0",
                spot_equity_usd=quantize_str(spot_equity_usd, 2) or "0.00",
                perp_base=dec_to_str(perp_base) or "0",
                perp_avg_price=dec_to_str(perp_avg_price) or "0",
                mark_price=dec_to_str(mark_price) or "0",
                perp_unrealized_pnl_usd=quantize_str(perp_upl, 2) or "0.00",
                net_delta_base=dec_to_str(net_delta_base) or "0",
                net_delta_usdt=quantize_str(net_delta_usdt, 2) or "0.00",
                abs_net_delta_usdt=quantize_str(abs_net_delta_usdt, 2) or "0.00",
                delta_warning=delta_warning,
                funding_rate=dec_to_str(funding.funding_rate) if funding is not None else None,
                funding_rate_pct=quantize_str(funding_rate_pct, 4),
                predicted_rate=(
                    dec_to_str(funding.predicted_rate)
                    if funding is not None and funding.predicted_rate is not None
                    else None
                ),
                predicted_rate_pct=quantize_str(predicted_rate_pct, 4),
                interval_hours=dec_to_str(funding.interval_hours) if funding is not None else None,
                next_funding_ts_ms=funding.next_funding_ts_ms if funding is not None else None,
                borrow_apr_pct=quantize_str(borrow_apr, 2) or "0.00",
                funding_apr_pct=quantize_str(funding_apr, 2),
                net_apr_pct=quantize_str(net_apr, 2),
                is_rate_inverted=is_rate_inverted,
                arb_notional_usdt=quantize_str(arb_notional, 2) or "0.00",
                recommended_close_qty_base=dec_to_str(close_qty) or "0",
            )
        )

    weighted_net_apr = (
        weighted_apr_numer / weighted_apr_denom if weighted_apr_denom > Decimal("0") else None
    )

    health_resp = (
        AccountHealthResponse(
            venue="okx",
            total_equity_usd=quantize_str(health.total_equity_usd, 2),
            available_margin_usd=quantize_str(health.available_margin_usd, 2),
            maintenance_margin_usd=quantize_str(health.maintenance_margin_usd, 2),
            margin_ratio=quantize_str(health.margin_ratio, 4)
            if health.margin_ratio is not None
            else None,
            credentials_configured=credentials_configured,
            ts_ms=health.ts_ms,
        )
        if health is not None
        else AccountHealthResponse(
            venue="okx",
            credentials_configured=credentials_configured,
            error=warning,
        )
    )

    return PortfolioSummaryResponse(
        venue="okx",
        env=env.value,
        simulated=simulated,
        account_health=health_resp,
        pairs=pairs,
        total_arb_notional_usdt=quantize_str(total_arb_notional, 2) or "0.00",
        total_net_delta_usdt=quantize_str(total_net_delta_usdt, 2) or "0.00",
        total_abs_net_delta_usdt=quantize_str(total_abs_net_delta_usdt, 2) or "0.00",
        weighted_net_apr_pct=quantize_str(weighted_net_apr, 2),
        risk_monitor_enabled=risk_monitor_enabled,
        ts_ms=ts_ms if ts_ms is not None else now_ms(),
        warning=warning,
    )


class OkxPortfolioService:
    """Read-only OKX account, portfolio pairing, scanner, and optional risk patrol service."""

    def __init__(
        self,
        *,
        env: Environment,
        simulated: bool,
        credentials_provider: Callable[[], ExchangeCredentials],
        notifier: BaseNotifier | None = None,
        gateway_factory: Callable[
            [ExchangeConfig, ExchangeCredentials, AsyncEventBus], OkxExchangeGateway
        ]
        | None = None,
        risk_alert_enabled: bool = False,
        risk_check_interval_sec: float = 60.0,
        min_margin_ratio_alert: Decimal = Decimal("1.60"),
        inverted_rate_checks_threshold: int = 3,
        alert_cooldown_sec: float = 900.0,
        cache_ttl_sec: float = 5.0,
    ) -> None:
        self.env = env
        self.simulated = simulated
        self._credentials_provider = credentials_provider
        self.notifier: BaseNotifier = notifier or NoopNotifier()
        self._gateway_factory = gateway_factory or (
            lambda cfg, creds, bus: OkxExchangeGateway(cfg, creds, bus)
        )
        self.risk_alert_enabled = risk_alert_enabled
        self.risk_check_interval_sec = risk_check_interval_sec
        self.min_margin_ratio_alert = min_margin_ratio_alert
        self.inverted_rate_checks_threshold = max(1, inverted_rate_checks_threshold)
        self.alert_cooldown_sec = alert_cooldown_sec
        self.cache_ttl_sec = cache_ttl_sec

        self._bus = AsyncEventBus()
        self._gateway: OkxExchangeGateway | None = None
        self._market_gateway: OkxExchangeGateway | None = None
        self._gateway_lock = asyncio.Lock()
        self._monitor_task: asyncio.Task[None] | None = None

        self._cached_portfolio: PortfolioSummaryResponse | None = None
        self._cached_portfolio_mono: float = 0.0
        self._cached_health: AccountHealthResponse | None = None
        self._cached_health_mono: float = 0.0

        self._inverted_streaks: dict[str, int] = {}
        self._last_alert_mono: dict[str, float] = {}

    def _has_credentials(self) -> bool:
        creds = self._credentials_provider()
        return bool(creds.api_key and creds.api_secret and creds.passphrase)

    async def _get_gateway(self) -> OkxExchangeGateway:
        if self._gateway is None:
            creds = self._credentials_provider()
            cfg = ExchangeConfig(venue=VenueId.OKX)
            self._gateway = self._gateway_factory(cfg, creds, self._bus)
            await self._gateway.connect()
        return self._gateway

    async def _get_market_gateway(self) -> OkxExchangeGateway:
        """Public live data never inherits trading keys or the simulated-trading header."""
        if self._market_gateway is None:
            gateway = self._gateway_factory(
                ExchangeConfig(venue=VenueId.OKX), ExchangeCredentials("", "", simulated=False),
                AsyncEventBus(),
            )
            await gateway.connect()
            self._market_gateway = gateway
        return self._market_gateway

    async def start(self) -> None:
        if self.risk_alert_enabled and (self._monitor_task is None or self._monitor_task.done()):
            self._monitor_task = asyncio.create_task(
                self._risk_monitor_loop(), name="okx-portfolio-risk-monitor"
            )

    async def close(self) -> None:
        if self._monitor_task is not None and not self._monitor_task.done():
            self._monitor_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._monitor_task
        self._monitor_task = None
        if self._gateway is not None:
            with suppress(Exception):
                await self._gateway.close()
            self._gateway = None
        if self._market_gateway is not None:
            await self._market_gateway.close()
            self._market_gateway = None

    def set_risk_monitor(self, enabled: bool) -> bool:
        self.risk_alert_enabled = enabled
        if enabled:
            if self._monitor_task is None or self._monitor_task.done():
                self._monitor_task = asyncio.create_task(
                    self._risk_monitor_loop(), name="okx-portfolio-risk-monitor"
                )
        elif self._monitor_task is not None and not self._monitor_task.done():
            self._monitor_task.cancel()
            self._monitor_task = None
        return self.risk_alert_enabled

    async def get_account_health(self, *, force_refresh: bool = False) -> AccountHealthResponse:
        if not self._has_credentials():
            return AccountHealthResponse(
                venue="okx",
                credentials_configured=False,
                error="OKX API credentials are not configured in .env",
            )
        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._cached_health is not None
            and (now_mono - self._cached_health_mono) < self.cache_ttl_sec
        ):
            return self._cached_health

        async with self._gateway_lock:
            gw = await self._get_gateway()
            try:
                health = await gw.get_account_health()
                resp = AccountHealthResponse(
                    venue="okx",
                    total_equity_usd=quantize_str(health.total_equity_usd, 2),
                    available_margin_usd=quantize_str(health.available_margin_usd, 2),
                    maintenance_margin_usd=quantize_str(health.maintenance_margin_usd, 2),
                    margin_ratio=(
                        quantize_str(health.margin_ratio, 4)
                        if health.margin_ratio is not None
                        else None
                    ),
                    credentials_configured=True,
                    ts_ms=health.ts_ms,
                )
            except Exception as exc:
                logger.warning(f"Failed fetching OKX account health: {exc}")
                resp = AccountHealthResponse(
                    venue="okx",
                    credentials_configured=True,
                    error=str(exc),
                )
            self._cached_health = resp
            self._cached_health_mono = time.monotonic()
            return resp

    async def get_portfolio_snapshot(
        self, *, force_refresh: bool = True
    ) -> PortfolioSummaryResponse:
        if not self._has_credentials():
            return aggregate_arb_portfolio(
                env=self.env,
                simulated=self.simulated,
                health=None,
                balances={},
                swap_positions=[],
                funding_map={},
                borrow_map={},
                credentials_configured=False,
                risk_monitor_enabled=self.risk_alert_enabled,
                warning="OKX API credentials are not configured in .env",
            )

        now_mono = time.monotonic()
        if (
            not force_refresh
            and self._cached_portfolio is not None
            and (now_mono - self._cached_portfolio_mono) < self.cache_ttl_sec
        ):
            return self._cached_portfolio

        async with self._gateway_lock:
            gw = await self._get_gateway()
            (health, balances), swap_positions = await asyncio.gather(
                gw.get_account_health_and_balances(),
                gw.get_all_swap_positions(),
            )

            target_bases: set[str] = {p.base_ccy.upper() for p in swap_positions}
            for ccy, bal in balances.items():
                up_ccy = ccy.upper()
                if up_ccy not in _STABLECOINS and bal.liability_base > Decimal("0"):
                    target_bases.add(up_ccy)

            perp_symbols = sorted(
                {p.symbol for p in swap_positions} | {f"{base}-USDT-SWAP" for base in target_bases}
            )
            funding_map: dict[str, FundingSnapshot] = {}
            borrow_map: dict[str, BorrowRateSnapshot] = {}
            fallback_prices: dict[str, Decimal] = {}

            if perp_symbols:
                market = await self._get_market_gateway()
                funding_map = await market.get_all_funding_snapshots(symbols=perp_symbols)
                borrow_map = await gw.get_all_borrow_rates()
                # Fill mark price fallbacks for spot-liability-only rows without SWAP position
                pos_bases = {p.base_ccy.upper() for p in swap_positions}
                for base in target_bases - pos_bases:
                    with suppress(Exception):
                        book = await gw.get_orderbook(f"{base}-USDT", InstrumentType.SPOT, depth=1)
                        if book.mid_price is not None:
                            fallback_prices[base] = book.mid_price

            summary = aggregate_arb_portfolio(
                env=self.env,
                simulated=self.simulated,
                health=health,
                balances=balances,
                swap_positions=swap_positions,
                funding_map=funding_map,
                borrow_map=borrow_map,
                fallback_prices=fallback_prices,
                credentials_configured=True,
                risk_monitor_enabled=self.risk_alert_enabled,
            )
            self._cached_portfolio = summary
            self._cached_portfolio_mono = time.monotonic()
            self._cached_health = summary.account_health
            self._cached_health_mono = self._cached_portfolio_mono
            return summary

    async def scan_opportunities(
        self,
        *,
        top: int = 15,
        min_volume: Decimal = Decimal("5000000"),
        direction: str = "all",
        fee_bps: Decimal = Decimal("12"),
        holding_days: Decimal = Decimal("7"),
    ) -> list[ScanOpportunityResponse]:
        async with self._gateway_lock:
            gw = await self._get_market_gateway()
            items = await scan_okx_funding_opportunities(
                gw,
                min_volume_24h_usdt=min_volume,
                direction_filter=direction,
                top_n=top,
                round_trip_fee_bps=fee_bps,
                holding_days_assumption=holding_days,
            )

        results: list[ScanOpportunityResponse] = []
        for idx, item in enumerate(items, start=1):
            rate_pct = item.funding_rate * _PCT_MULTIPLIER
            pred_pct = (
                item.predicted_rate * _PCT_MULTIPLIER if item.predicted_rate is not None else None
            )
            results.append(
                ScanOpportunityResponse(
                    rank=idx,
                    perp_symbol=item.symbol,
                    spot_symbol=f"{item.base_ccy}-USDT",
                    base_ccy=item.base_ccy,
                    direction=item.score.recommended_direction.value,
                    funding_rate=dec_to_str(item.funding_rate) or "0",
                    funding_rate_pct=quantize_str(rate_pct, 4) or "0.0000",
                    predicted_rate=dec_to_str(item.predicted_rate),
                    predicted_rate_pct=quantize_str(pred_pct, 4),
                    interval_hours=dec_to_str(item.interval_hours) or "8",
                    gross_funding_apr_pct=quantize_str(item.score.gross_funding_apr_pct, 2)
                    or "0.00",
                    borrow_cost_apr_pct=quantize_str(item.score.borrow_cost_apr_pct, 2) or "0.00",
                    net_apr_pct=quantize_str(item.score.net_apr_pct, 2) or "0.00",
                    breakeven_days=(
                        quantize_str(item.score.breakeven_days, 1)
                        if item.score.breakeven_days is not None
                        else None
                    ),
                    volume_24h_usdt=quantize_str(item.volume_24h_usdt, 0) or "0",
                )
            )
        return results

    async def check_risk_and_alert_once(self) -> None:
        """Inspect account margin ratio & funding inversion and emit alerts when needed."""
        if not self._has_credentials():
            return
        summary = await self.get_portfolio_snapshot(force_refresh=True)
        now_mono = time.monotonic()

        margin_str = summary.account_health.margin_ratio
        if margin_str is not None:
            margin_ratio = Decimal(margin_str)
            if margin_ratio < self.min_margin_ratio_alert:
                if self._can_alert("margin_ratio", now_mono):
                    await self.notifier.send_alert(
                        title="OKX Margin Ratio Alert",
                        message=(
                            f"Unified account margin_ratio={margin_ratio} < "
                            f"threshold={self.min_margin_ratio_alert} (env={self.env.value})"
                        ),
                        severity=AlertSeverity.CRITICAL,
                    )

        active_symbols: set[str] = set()
        for pair in summary.pairs:
            active_symbols.add(pair.perp_symbol)
            if pair.is_rate_inverted:
                streak = self._inverted_streaks.get(pair.perp_symbol, 0) + 1
                self._inverted_streaks[pair.perp_symbol] = streak
                if streak >= self.inverted_rate_checks_threshold:
                    alert_key = f"invert:{pair.perp_symbol}"
                    if self._can_alert(alert_key, now_mono):
                        await self.notifier.send_alert(
                            title="OKX Funding Rate Inversion Alert",
                            message=(
                                f"{pair.perp_symbol} ({pair.direction}) net APR inverted at "
                                f"{pair.net_apr_pct}% for {streak} consecutive checks."
                            ),
                            severity=AlertSeverity.WARNING,
                        )
            else:
                self._inverted_streaks.pop(pair.perp_symbol, None)

        for sym in list(self._inverted_streaks.keys()):
            if sym not in active_symbols:
                self._inverted_streaks.pop(sym, None)

    def _can_alert(self, key: str, now_mono: float) -> bool:
        prev = self._last_alert_mono.get(key)
        if prev is not None and (now_mono - prev) < self.alert_cooldown_sec:
            return False
        self._last_alert_mono[key] = now_mono
        return True

    async def _risk_monitor_loop(self) -> None:
        while True:
            try:
                await asyncio.sleep(self.risk_check_interval_sec)
                if self.risk_alert_enabled:
                    await self.check_risk_and_alert_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"Portfolio risk monitor cycle error: {exc}")
