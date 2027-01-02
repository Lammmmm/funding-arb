"""The grade of the scan page for a coin whose quota has to be caught, before every batch.

Of 25 real catches up to 2027-01-01, the 7 graded B or C made 12 USDT on 24,000, and only
because two of them paid well. Over 90 days of public data (160 coins) such entries made money
after three days in 11 to 18% of cases however wide the gap was, against 63% from A up. Catches
from A up made money only where the gap was wide when the order was sent. That is the task's
own minimum (`DEFAULT_MIN_BASIS_BPS`).

The gap at sending has mostly narrowed already, and the rule still takes 25 bps off it as the
page does. Otherwise the sniper would borrow coins that the page shows as B. On those catches
it changes the grade of two, a loss of 2 USDT and one that the minimum gap refuses anyway.
"""

import asyncio
from dataclasses import dataclass
from decimal import Decimal

from funding_arb.core.types import now_ms
from funding_arb.risk.usual_borrow import BackgroundRecord
from funding_arb.strategy.scan_ranking import expected_return
from funding_arb.strategy.scan_rating import (
    STEADY_MS, ScanRating, SettledFunding, rate_entry, settled_funding,
)

REFUSED_GRADES = frozenset({"B", "C"})
# Three days of one sign, and before them an 8-hour period that may be published late.
HISTORY_MS = STEADY_MS + 9 * 3600 * 1000


@dataclass(frozen=True, slots=True)
class PastTrading:
    settled: SettledFunding | None
    volume_usdt: Decimal


class PastMarket(BackgroundRecord):
    """Settled funding of the past three days and the volume of the past day, by contract."""

    name = "past-market"
    max_age_sec = 3600

    async def fetch(self, gateway, key: str) -> PastTrading:
        now = now_ms()
        points, ticker = await asyncio.gather(
            gateway.get_funding_rate_history(
                key, since_ts_ms=now - HISTORY_MS, limit_per_page=100, max_pages=1),
            gateway.get_ticker(key),
        )
        if ticker is None:
            raise ValueError("no ticker")
        return PastTrading(settled_funding(points, now), ticker.volume_24h_usdt)

    def good_for_sec(self, value: PastTrading) -> float:
        most = super().good_for_sec(value)
        return min(most, value.settled.good_for_sec(now_ms())) if value.settled else most


def grade_catch(
    funding_apr_pct: Decimal, borrow_apr_pct: Decimal, premium_bps: Decimal, past: PastTrading,
    usual_borrow_apr_pct: Decimal, fees_bps: tuple[Decimal, Decimal],
) -> ScanRating | None:
    """Funding is what the position receives, premium is perp over spot. None: not enough data."""
    expected = expected_return(
        funding_apr_pct, borrow_apr_pct, reverse=True,
        spot_fee_bps=fees_bps[0], swap_fee_bps=fees_bps[1],
        day_funding_apr_pct=-past.settled.day_apr_pct if past.settled else None,
    )
    return rate_entry(
        expected, past.settled, reverse=True,
        latest_net_apr_pct=funding_apr_pct - borrow_apr_pct, premium_bps=premium_bps,
        quota_ready=False, volume_usdt=past.volume_usdt,
        borrow_apr_pct=borrow_apr_pct, usual_borrow_apr_pct=usual_borrow_apr_pct,
    )
