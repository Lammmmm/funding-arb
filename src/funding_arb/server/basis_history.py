"""Public OKX candles and settlement times for the standalone paper observer."""

import asyncio
import json
import logging
from decimal import Decimal as D
from pathlib import Path

from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.mapper import parse_okx_candles
from funding_arb.strategy.basis_window import BAR, DAY, calibrate, timing

LOG = logging.getLogger(__name__)


class WindowHistory:
    def __init__(self, market, folder: Path):
        self.market = market
        self.folder = folder
        self.slots = asyncio.Semaphore(1)
        self.jobs = {}

    async def candles(self, symbol, cut):
        path = self.folder / f"{symbol.encode().hex()}.json"
        start = cut - 68 * DAY
        try:
            data = {
                int(t): D(v)
                for t, v in json.loads(path.read_text()).items()
                if start <= int(t) <= cut
            }
        except (FileNotFoundError, ValueError, AttributeError, ArithmeticError):
            data = {}
        # Repair holes in the current rank window as well as the moving tail.
        overlap = max(data, default=start)
        if any(t not in data for t in range(cut - 8 * DAY, overlap, BAR)):
            overlap = start
        before = cut
        for _ in range(24):
            if before <= overlap:
                break
            await asyncio.sleep(0.2)
            rows = await self.market.http.get(
                "/api/v5/market/history-candles",
                params={"instId": symbol, "bar": "15m", "limit": "300", "after": str(before)},
                auth=False,
            )
            bars = parse_okx_candles(rows)
            if not bars:
                break
            for bar in bars:
                t = bar.ts_ms + BAR
                if bar.confirmed and bar.close > 0 and start <= t <= cut and t % BAR == 0:
                    data[t] = bar.close
            oldest = min(b.ts_ms for b in bars)
            if oldest >= before:
                break
            before = oldest
        if data:
            self.folder.mkdir(parents=True, exist_ok=True)
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(data, default=str))
            tmp.replace(path)
        return data

    async def load(self, symbol, swap, direction, cut, settle, interval):
        async with self.slots:
            try:
                spot = await self.candles(symbol, cut)
                perp = await self.candles(swap, cut)
                history = await self.market.get_funding_rate_history(
                    swap, since_ts_ms=cut - 62 * DAY, max_pages=16
                )
                times = [item.funding_ts_ms for item in history]
                stats = await asyncio.to_thread(
                    calibrate, spot, perp, times, direction, cut, settle, interval
                )
                return stats, "", 0
            except ValueError as exc:
                return None, str(exc), now_ms() + 30_000
            except Exception as exc:
                LOG.warning("%s history unavailable (%s)", swap, type(exc).__name__)
                return None, "历史行情暂不可用", now_ms() + 60_000

    def get(self, pair, direction):
        now = now_ms()
        key = (pair["spot_symbol"], pair["perp_symbol"], direction, *timing(pair, now))
        swap = key[1]
        previous, task = self.jobs.get(swap, (None, None))
        if task and not task.done():
            raise ValueError("同步历史结算样本中")
        if previous == key:
            stats, error, retry = task.result()
            if stats:
                return stats
            if now < retry:
                raise ValueError(error)
        self.jobs[swap] = key, asyncio.create_task(self.load(*key))
        raise ValueError("同步历史结算样本中")
