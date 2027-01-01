"""The position table, kept current from WebSocket pushes instead of a full read per request.

A full REST read (every 15 s, by the exposure patrol) stays the reference. Between reads
the same aggregation runs again on whatever arrived since: account, positions, funding,
mark prices and best bid/ask. For each value the newer of the two sources wins, so if a
stream dies the table falls back to the last full read by itself. Display only: patrols,
risk checks and orders keep doing their own reads.
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import replace
from decimal import Decimal
import time
from typing import Any

from loguru import logger

from funding_arb.core.types import format_spot_symbol, now_ms
from funding_arb.gateways.okx.mapper import parse_okx_ticker
from funding_arb.server.portfolio import PortfolioInputs, aggregate_arb_portfolio
from funding_arb.server.schemas import (
    MarginTierFields,
    PairCarryResponse,
    PortfolioPairResponse,
    PortfolioSummaryResponse,
    quantize_str,
)
from funding_arb.strategy.premium import compute_premium_rate

_ZERO = Decimal("0")
STALE_MS = 45_000
UNWATCHED_REFRESH_SEC = 60.0
PATROL_LATE_SEC = 25.0
KEEP_MARGIN_SEC = 300.0
# A full read holds the CPU for up to 0.4 s. A pair usually appears while the coin
# sniper is still borrowing and hedging it, so let that finish first.
NEW_PAIR_WAIT_SEC = 3.0
NUDGE_MS = 10_000

# Need tier tables or account limits: refreshed with each full read, carried in between.
_MARGIN_FIELDS = (
    *MarginTierFields.model_fields, "maintenance_pct", "loan_mm_pct", "swap_mm_pct",
    "maintenance_usd", "maintenance_share_pct", "close_mm_pct", "close_mm_gain_pp",
    "close_mm_unbounded", "margin_note",
)
_BORROW_FIELDS = (
    "borrow_available_base", "borrow_available_usdt", "borrow_inventory_status",
    "borrow_inventory_note", "borrow_inventory_checked_ts_ms",
)
_SUMMARY_FIELDS = (
    "reverse_capacity", "capital_monitor", "basis_monitor", "external_alerts_configured",
)


def _key(pair: PortfolioPairResponse) -> tuple[str, str]:
    return pair.perp_symbol, pair.direction


def _copy(source: PortfolioPairResponse, target: PortfolioPairResponse, names: tuple) -> None:
    for name in names:
        setattr(target, name, getattr(source, name))


class PortfolioLive:
    def __init__(
        self,
        portfolio: Any,
        overview: Any,
        read: Callable[[bool], Awaitable[PortfolioSummaryResponse]],
        *,
        ledger: Any = None,
        auto_close: Any = None,
        ratings: Any = None,
        watched: Callable[[], bool] = lambda: True,
        clock: Callable[[], int] = now_ms,
    ) -> None:
        self.portfolio = portfolio
        self.overview = overview
        self.ledger = ledger
        self.auto_close = auto_close
        self.ratings = ratings
        self._read = read
        self._watched = watched
        self._clock = clock
        self.running = False
        self._lock = asyncio.Lock()
        self._base: PortfolioSummaryResponse | None = None
        self._base_mono = 0.0
        self._source_mono = 0.0
        self._tried_mono = float("-inf")
        self._new_pair_mono: float | None = None
        self._margins: dict[tuple[str, str], tuple[float, PortfolioPairResponse]] = {}
        self._tickers: dict[str, tuple[int, Decimal]] = {}
        self._ticker_tries: dict[str, float] = {}

    # --- full reads ---------------------------------------------------------------

    async def refresh(self, *, force: bool = False) -> None:
        async with self._lock:
            self._tried_mono = time.monotonic()
            # A copy: the patrol shares this object, and margins may be filled in below.
            base = (await self._read(force)).model_copy(deep=True)
            self._keep_known_margins(base)
            self._base, self._base_mono = base, time.monotonic()
            self._source_mono = self.portfolio._cached_portfolio_mono
            self._new_pair_mono = None

    def _keep_known_margins(self, base: PortfolioSummaryResponse) -> None:
        """One failed tier lookup should not blank columns that were just correct."""
        now = time.monotonic()
        known = {}
        for pair in base.pairs:
            if pair.maintenance_usd is not None:
                known[_key(pair)] = (now, pair.model_copy())
                continue
            seen, old = self._margins.get(_key(pair), (0.0, None))
            if old is None or now - seen > KEEP_MARGIN_SEC:
                continue
            size, before = Decimal(pair.perp_base), Decimal(old.perp_base)
            if abs(size - before) * 100 > abs(before):
                continue
            _copy(old, pair, _MARGIN_FIELDS)
            pair.margin_note = f"{(now - seen) / 60:.0f} 分钟前的结果，最近一次读取未完成"
            known[_key(pair)] = (seen, old)
        self._margins = known

    def _due(self) -> bool:
        now = time.monotonic()
        if self._base is None:
            return now - self._tried_mono > 5
        if self._new_pair_mono is not None:
            return now - self._new_pair_mono > NEW_PAIR_WAIT_SEC and now - self._tried_mono > 5
        source = self.portfolio._cached_portfolio_mono
        if source > self._source_mono:
            return self._watched() or now - self._base_mono > UNWATCHED_REFRESH_SEC
        # The patrol normally delivers every 15 s; stand in for it if it does not.
        return self._watched() and now - max(source, self._tried_mono) > PATROL_LATE_SEC

    async def run(self) -> None:
        self.running = True
        while True:
            try:
                await self._subscribe_tickers()
                if self._due():
                    await self.refresh(force=self._new_pair_mono is not None)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("持仓看板刷新失败，沿用上次数据并重试：{}", type(exc).__name__)
            await asyncio.sleep(1)

    # --- best bid/ask ---------------------------------------------------------------

    async def _subscribe_tickers(self) -> None:
        inputs = self.portfolio.live_inputs
        if inputs is None:
            return
        now = time.monotonic()
        wanted = [
            (format_spot_symbol(self.portfolio.venue, p.base_ccy), p.symbol)
            for p in self._account(inputs)[2]
            if p.symbol not in self._tickers
            and now - self._ticker_tries.get(p.symbol, float("-inf")) > 60
        ]
        if not wanted:
            return
        # The public-data connection: it carries no orders, so nothing here can affect trading.
        market = await self.portfolio._get_market_gateway()
        market.ws.set_market_callbacks(on_ticker=self._on_ticker)
        for symbols in wanted:
            self._ticker_tries[symbols[1]] = now
            with suppress(Exception):
                await market.ws.subscribe_tickers(list(symbols), timeout_sec=5)

    def _on_ticker(self, row: dict[str, Any]) -> None:
        snap = parse_okx_ticker(row)
        price = snap.ref_price if snap is not None else None
        if price is not None:
            self._tickers[snap.symbol] = (self._clock(), price)

    # --- live view --------------------------------------------------------------------

    def frame(self) -> dict[str, Any] | None:
        """What the dashboard socket sends: the table, or the reason it cannot be trusted."""
        age = self.age_ms
        if age is None:
            return None
        if age > STALE_MS:
            return {"error": f"账户数据已 {age // 1000} 秒没有更新"}
        view = self.view()
        return {**view.model_dump(exclude={"basis_monitor"}), "basis_monitor": view.basis_monitor}

    def fresh_view(self) -> PortfolioSummaryResponse | None:
        """The table, or None when its account data is too old to quote."""
        age = self.age_ms
        return self.view() if age is not None and age <= STALE_MS else None

    @property
    def age_ms(self) -> int | None:
        """Age of the newest account data, or None before the first read."""
        inputs = self.portfolio.live_inputs
        if inputs is None or self._base is None:
            return None
        return self._clock() - max(inputs.ts_ms, self.overview.seen_ms("account"))

    def health(self) -> Any | None:
        """The account's margin figures, or None when they are too old to act on."""
        age = self.age_ms
        if age is None or age > STALE_MS:
            return None
        return self._account(self.portfolio.live_inputs)[0]

    def _account(self, inputs: PortfolioInputs) -> tuple[Any, dict, list]:
        live = self.overview
        health, balances = inputs.health, inputs.balances
        if live.seen_ms("account") >= inputs.ts_ms and live.account[0] is not None:
            health, balances = live.account
        positions = {p.base_ccy.upper(): p for p in inputs.positions}
        for coin in {*positions, *live.positions}:
            if live.seen_ms("position", coin) >= inputs.ts_ms:
                if coin in live.positions:
                    positions[coin] = live.positions[coin]
                else:
                    positions.pop(coin, None)  # closed after the last full read
        out = []
        for position in positions.values():
            mark = live.mark_prices.get(position.symbol)
            if mark and live.seen_ms("mark", position.symbol) >= inputs.ts_ms:
                position = replace(position, mark_price=mark)
            out.append(position)
        return health, balances, out

    def _funding(self, inputs: PortfolioInputs, positions: list) -> dict:
        found = dict(inputs.funding)
        for symbol in {*found, *(p.symbol for p in positions)}:
            snap = self.overview.funding.get(symbol)
            if snap is not None and (
                symbol not in found
                or self.overview.seen_ms("funding", symbol) >= inputs.ts_ms
            ):
                found[symbol] = snap
        return found

    def _premium(self, inputs: PortfolioInputs, positions: list) -> dict:
        found = dict(inputs.premium)
        for position in positions:
            coin = position.base_ccy.upper()
            stats = found.get(coin)
            if stats is None:
                continue
            prices = []
            symbols = (format_spot_symbol(self.portfolio.venue, coin), position.symbol)
            for symbol, known in zip(symbols, (stats.spot_price, stats.perp_price), strict=True):
                seen, price = self._tickers.get(symbol, (0, None))
                prices.append(price if price is not None and seen >= inputs.ts_ms else known)
            found[coin] = replace(
                stats, spot_price=prices[0], perp_price=prices[1],
                current_premium_rate=compute_premium_rate(*prices),
            )
        return found

    def _carry(self, pair: PortfolioPairResponse) -> PairCarryResponse | None:
        if self.ledger is None:
            return None
        carry = self.ledger.open_positions.get(pair.base_ccy.upper())
        booked = carry.value(Decimal(pair.mark_price)) if carry is not None else None
        # A trade the bills do not show yet: ask for them now, keep the last figure meanwhile.
        behind = carry is None or carry.perp_base != Decimal(pair.perp_base)
        if behind and self._clock() - (self.ledger.synced_ts or 0) > NUDGE_MS:
            self.ledger.nudge()
        return PairCarryResponse(
            **{k: quantize_str(v, 4) for k, v in (booked or {}).items()},
            since_ts_ms=carry.since_ts if carry is not None else None,
            synced_ts_ms=self.ledger.synced_ts,
            complete=carry.complete if carry is not None else True,
            pending=behind or booked is None,
        )

    def view(self) -> PortfolioSummaryResponse | None:
        """The table as of now. Pure computation: no request is ever made here."""
        base, inputs = self._base, self.portfolio.live_inputs
        if base is None or inputs is None:
            return None
        service = self.portfolio
        health, balances, positions = self._account(inputs)
        coins = {p.base_ccy.upper() for p in positions}
        summary = aggregate_arb_portfolio(
            venue=service.venue,
            env=service.env,
            simulated=service.simulated,
            health=health,
            balances=balances,
            swap_positions=positions,
            funding_map=self._funding(inputs, positions),
            borrow_map={
                **{c: b for c, b in self.overview.borrow_rates.items() if c in coins},
                **inputs.borrow,
            },
            fallback_prices=inputs.fallback_prices,
            premium_map=self._premium(inputs, positions),
            risk_monitor_enabled=service.risk_alert_enabled,
            account_mode=service.account_mode,
            active_open_tasks_remaining_usdt=inputs.open_tasks_usdt,
            instrument_min_usdt_map=inputs.minimums,
        )
        service.apply_entry_basis(summary, inputs.entry_orders)

        known = {_key(p): p for p in base.pairs}
        equity, rate = health.adjusted_equity_usd, self.overview.usdt_usd_rate
        for pair in summary.pairs:
            before = known.get(_key(pair))
            if before is None:
                self._new_pair_mono = self._new_pair_mono or time.monotonic()
                pair.margin_note = "刚开仓，保证金正在核算"
            else:
                _copy(before, pair, (*_MARGIN_FIELDS, *_BORROW_FIELDS))
            income = pair.paired_annual_income_usdt
            if income is not None and equity and equity > _ZERO and rate:
                pair.combined_apr_pct = quantize_str(Decimal(income) * rate * 100 / equity, 3)
            elif before is not None:
                pair.combined_apr_pct = before.combined_apr_pct
            pair.carry = self._carry(pair)
            pair.auto_close = self.auto_close.state(pair) if self.auto_close is not None else None
            if self.ratings is not None:
                self.ratings.fill(pair)
        for name in _SUMMARY_FIELDS:
            setattr(summary, name, getattr(base, name))
        return summary
