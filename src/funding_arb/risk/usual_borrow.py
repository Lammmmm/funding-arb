"""What a loan usually costs: the median of its hourly rates over the past day.

OKX sets the rate anew every hour, and it can drop for a single one. On 2027-01-01 ENJ cost
64% a year between 15:00 and 16:00, about 305% for a day before and 257% right after. A task
that compares funding with the rate of the moment starts to borrow in just such an hour.
"""

import asyncio
import time
from decimal import Decimal
from statistics import median
from typing import Any

from loguru import logger

from funding_arb.gateways.okx.http_client import request_timings

RENEW_SEC = 600
RETRY_SEC = 5
# A new rate comes every hour, so an older median says little about the past day.
MAX_AGE_SEC = 6 * 3600
READ_TIMEOUT_SEC = 15
FIRST_WAIT_SEC = 3


class BackgroundRecord:
    """One slowly changing figure for each coin. Renewed in the background, so no entry waits."""

    name = "record"
    max_age_sec = MAX_AGE_SEC

    def __init__(self):
        self._known: dict[str, tuple[float, Any]] = {}
        self._next_read: dict[str, float] = {}
        self._jobs: dict[str, asyncio.Task] = {}

    async def fetch(self, gateway, key: str) -> Any:
        raise NotImplementedError

    def good_for_sec(self, value: Any) -> float:
        """How long until it is read again."""
        return RENEW_SEC

    def get(self, gateway, key: str) -> Any:
        """None: not read yet. Never waits: a read that is due runs in the background."""
        now = time.monotonic()
        if key not in self._jobs and now >= self._next_read.get(key, 0.0):
            self._next_read[key] = now + RETRY_SEC
            job = asyncio.create_task(self._read(gateway, key), name=f"{self.name}-{key}")
            self._jobs[key] = job
            job.add_done_callback(lambda _: self._jobs.pop(key, None))
        read_at, value = self._known.get(key, (0.0, None))
        return value if value is not None and now - read_at < self.max_age_sec else None

    async def ready(self, gateway, key: str) -> None:
        """Wait for the first read of a coin, for a short time and only if none is known."""
        if self.get(gateway, key) is None and (job := self._jobs.get(key)):
            await asyncio.wait({job}, timeout=FIRST_WAIT_SEC)

    async def _read(self, gateway, key):
        request_timings.set(None)  # This request belongs to no batch.
        try:
            async with asyncio.timeout(READ_TIMEOUT_SEC):
                value = await self.fetch(gateway, key)
        except Exception as exc:
            logger.warning("Background read {} of {} failed: {!r}", self.name, key, exc)
            return
        now = time.monotonic()
        self._known[key] = now, value
        self._next_read[key] = now + self.good_for_sec(value)


class UsualBorrow(BackgroundRecord):
    """Annual percentage by currency. Zero: OKX keeps no record of this coin."""

    name = "usual-borrow"

    async def fetch(self, gateway, key: str) -> Decimal:
        rates = await gateway.get_borrow_rate_history(key)
        return median(rates) if rates else Decimal(0)
