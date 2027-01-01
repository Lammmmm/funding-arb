"""Keeps the grade of every held coin current for the position table.

Everything is read in the background and one request at a time, so neither the table nor
trading waits for it. Display only: nothing acts on a grade.
"""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from statistics import median
from typing import Any

from loguru import logger

from funding_arb.core.enums import InstrumentType
from funding_arb.core.types import AccountFeeRates, now_ms
from funding_arb.server.schemas import (
    PortfolioPairResponse, PortfolioSummaryResponse, quantize_str,
)
from funding_arb.strategy.hold_rating import (
    HOUR_MS, LOW, RUN_HOURS, SETTLEMENT_HOURS, GradeRuns, exit_advice, grade_runs, rate_holding,
)
from funding_arb.strategy.scan_rating import ScanRating, SettledFunding, settled_funding

RATE_SEC = 10
RENEW_SEC = 600
RETRY_SEC = 60
# Seven coins in one go were refused by OKX, and a refusal can also hold up the prices and
# funding rates that trading reads.
COIN_GAP_SEC = 1
# Past these ages a figure is left out rather than shown as current.
MAX_HISTORY_SEC = 3600
MAX_RATING_SEC = 120
DAY_POINTS = 25  # hourly borrow rates that make up the usual one
RECENT_HOURS = 3  # a basis profit has to have lasted this long


@dataclass(frozen=True, slots=True)
class _Market:
    """What changes slowly for all coins: 24h volume by contract, and the account's fees."""

    read_at: float
    volumes: dict[str, Decimal]
    fees: AccountFeeRates


@dataclass(frozen=True, slots=True)
class _Coin:
    read_at: float
    fees_bps: tuple[Decimal, Decimal]
    settled: SettledFunding | None
    usual_borrow: Decimal | None
    runs: GradeRuns
    recent_premium_bps: Decimal | None


@dataclass(frozen=True, slots=True)
class _Rated:
    at: float
    rating: ScanRating
    coin: _Coin


def _recent(premium: dict[int, Decimal], now: int) -> Decimal | None:
    """The usual premium of the last full hours, None if one of them is missing."""
    newest = max(premium, default=0)
    hours = [newest - i * HOUR_MS for i in range(RECENT_HOURS)]
    if now - newest >= 2 * HOUR_MS or not premium.keys() >= set(hours):
        return None
    return median(premium[hour] for hour in hours)


class HoldRatings:
    def __init__(self, portfolio: Any, *, clock: Callable[[], int] = now_ms) -> None:
        self.portfolio = portfolio
        self._clock = clock
        self._market: _Market | None = None
        self._coins: dict[str, _Coin] = {}
        self._next_read: dict[str, float] = {}
        self._rated: dict[str, _Rated] = {}

    async def run(self, view: Callable[[], PortfolioSummaryResponse | None]) -> None:
        while True:
            try:
                await self.refresh(view())
            except Exception as exc:
                logger.warning("持仓评级更新失败，稍后重试：{!r}", exc)
            await asyncio.sleep(RATE_SEC)

    def fill(self, pair: PortfolioPairResponse) -> None:
        """Put the last grade on a row of the table, and what to do about it. Never waits."""
        rated = self._rated.get(pair.perp_symbol)
        if rated is None or pair.direction != "negative" or time.monotonic() - rated.at > MAX_RATING_SEC:
            return
        rating, coin = rated.rating, rated.coin
        pair.rating = rating.grade
        pair.rating_profit_bps = quantize_str(rating.profit_bps, 1)
        pair.rating_notes = list(rating.notes)
        pair.rating_low_since_ts_ms = coin.runs.low if rating.grade == LOW else None
        gain = recent_gain = None
        if (pair.basis_pnl_scope in ("full", "partial") and pair.entry_premium_bps is not None
                and pair.premium_bps is not None):
            # Perp over spot: a reverse position sold the spot and wants it to get cheaper.
            entry = Decimal(pair.entry_premium_bps)
            gain = Decimal(pair.premium_bps) - entry
            recent_gain = None if coin.recent_premium_bps is None else coin.recent_premium_bps - entry
        advice = exit_advice(rating.grade, coin.runs, self._clock(),
                             gain_bps=gain, recent_gain_bps=recent_gain)
        pair.rating_advice = advice.action if advice else None
        pair.rating_advice_note = advice.note if advice else ""

    async def refresh(self, summary: PortfolioSummaryResponse | None) -> None:
        if summary is None:
            return
        # Keeping a positive position has not been studied, so those get no grade.
        pairs = [p for p in summary.pairs if p.direction == "negative"]
        held = {p.perp_symbol for p in pairs}
        for known in (self._coins, self._rated, self._next_read):
            for symbol in known.keys() - held - {"market"}:
                del known[symbol]  # read again at once if the coin is opened again
        for pair in pairs:
            await self._renew(pair)
            self._rate(pair)

    def _due(self, key: str) -> bool:
        """At most one try a minute while reads fail, one every ten minutes while they work."""
        now = time.monotonic()
        if now < self._next_read.get(key, 0.0):
            return False
        self._next_read[key] = now + RETRY_SEC
        return True

    async def _renew(self, pair: PortfolioPairResponse) -> None:
        try:
            if self._due("market"):
                market = await self.portfolio._get_market_gateway()
                volumes = await market.get_swap_tickers_volume_usdt()
                fees = await self.portfolio._get_effective_fee_rates(use_account_fees=True)
                self._market = _Market(time.monotonic(), volumes, fees)
                self._next_read["market"] = time.monotonic() + RENEW_SEC
            if self._market is not None and self._due(pair.perp_symbol):
                await asyncio.sleep(COIN_GAP_SEC)
                self._coins[pair.perp_symbol] = await self._read(pair, self._market.fees)
                self._next_read[pair.perp_symbol] = time.monotonic() + RENEW_SEC
        except Exception as exc:
            logger.warning("{} 的评级数据读取失败，沿用上次：{!r}", pair.base_ccy, exc)

    async def _read(self, pair: PortfolioPairResponse, fees: AccountFeeRates) -> _Coin:
        market = await self.portfolio._get_market_gateway()
        # Fees differ by group of coins. The scan page charges these too.
        spot_meta = await market.get_instrument_meta(pair.spot_symbol, InstrumentType.SPOT)
        swap_meta = await market.get_instrument_meta(pair.perp_symbol, InstrumentType.PERP)
        fees_bps = (
            dict(fees.spot_group_taker_bps).get(spot_meta.fee_group_id, fees.spot_taker_bps),
            dict(fees.swap_group_taker_bps).get(swap_meta.fee_group_id, fees.swap_taker_bps))
        now = self._clock()
        settlements = await market.get_funding_rate_history(
            pair.perp_symbol, since_ts_ms=now - SETTLEMENT_HOURS * HOUR_MS,
            limit_per_page=100, max_pages=2)
        borrow = dict(await market.get_borrow_rate_points(
            pair.base_ccy, hours=RUN_HOURS + 3))
        # A candle is named after the hour it starts in, and its close is the price an hour later.
        spot, perp = [
            {bar.ts_ms + HOUR_MS: bar.close for bar in await market.get_candles(
                symbol, bar="1H", limit=RUN_HOURS + 3) if bar.confirmed and bar.close > 0}
            for symbol in (pair.spot_symbol, pair.perp_symbol)]
        premium = {hour: (perp[hour] / spot[hour] - 1) * 10000 for hour in spot.keys() & perp.keys()}
        return _Coin(
            read_at=time.monotonic(), fees_bps=fees_bps,
            settled=settled_funding(settlements, now),
            usual_borrow=median(borrow[hour] for hour in sorted(borrow)[-DAY_POINTS:]) if borrow else None,
            runs=grade_runs(settlements, borrow, premium, fees_bps, now),
            recent_premium_bps=_recent(premium, now),
        )

    def _rate(self, pair: PortfolioPairResponse) -> None:
        now, market, coin = time.monotonic(), self._market, self._coins.get(pair.perp_symbol)
        self._rated.pop(pair.perp_symbol, None)
        if (market is None or coin is None or now - min(market.read_at, coin.read_at) > MAX_HISTORY_SEC
                or pair.funding_apr_pct is None or pair.premium_bps is None
                or pair.perp_symbol not in market.volumes):
            return
        rating = rate_holding(
            Decimal(pair.funding_apr_pct), Decimal(pair.borrow_apr_pct), Decimal(pair.premium_bps),
            coin.settled, coin.fees_bps, volume_usdt=market.volumes[pair.perp_symbol],
            usual_borrow_apr_pct=coin.usual_borrow,
        )
        if rating is not None:
            self._rated[pair.perp_symbol] = _Rated(now, rating, coin)
