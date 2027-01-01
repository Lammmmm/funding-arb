"""What a loan usually costs: the median of its hourly rates over the past day.

OKX sets the rate anew every hour, and it can drop for a single one. On 2027-01-01 ENJ cost
64% a year between 15:00 and 16:00, about 305% for a day before and 257% right after. A task
that compares funding with the rate of the moment starts to borrow in just such an hour.
"""

import asyncio
import time
from decimal import Decimal
from statistics import median

from loguru import logger

from funding_arb.gateways.okx.http_client import request_timings

RENEW_SEC = 600
RETRY_SEC = 5
# A new rate comes every hour, so an older median says little about the past day.
MAX_AGE_SEC = 6 * 3600
READ_TIMEOUT_SEC = 15
FIRST_WAIT_SEC = 3


class UsualBorrow:
    def __init__(self):
        self._known: dict[str, tuple[float, Decimal]] = {}
        self._next_read: dict[str, float] = {}
        self._jobs: dict[str, asyncio.Task] = {}

    def get(self, gateway, ccy: str) -> Decimal | None:
        """Annual percentage. Never waits: a read that is due runs in the background.

        None: not read yet. Zero: OKX keeps no record of this coin.
        """
        now = time.monotonic()
        if ccy not in self._jobs and now >= self._next_read.get(ccy, 0.0):
            self._next_read[ccy] = now + RETRY_SEC
            job = asyncio.create_task(self._read(gateway, ccy), name="usual-borrow-" + ccy)
            self._jobs[ccy] = job
            job.add_done_callback(lambda _: self._jobs.pop(ccy, None))
        read_at, rate = self._known.get(ccy, (0.0, None))
        return rate if rate is not None and now - read_at < MAX_AGE_SEC else None

    async def ready(self, gateway, ccy: str) -> None:
        """Wait for the first read of a coin, for a short time and only if none is known."""
        if self.get(gateway, ccy) is None and (job := self._jobs.get(ccy)):
            await asyncio.wait({job}, timeout=FIRST_WAIT_SEC)

    async def _read(self, gateway, ccy):
        request_timings.set(None)  # This request belongs to no batch.
        try:
            async with asyncio.timeout(READ_TIMEOUT_SEC):
                rates = await gateway.get_borrow_rate_history(ccy)
        except Exception as exc:
            logger.warning("Usual borrow rate of {} not read: {!r}", ccy, exc)
            return
        now = time.monotonic()
        self._known[ccy] = now, median(rates) if rates else Decimal(0)
        self._next_read[ccy] = now + RENEW_SEC
