"""Read-only settlement replay independent of the current account and its open tasks."""

import asyncio
import json
import logging
from decimal import Decimal as D

from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.types import now_ms
from funding_arb.strategy.basis_review import comparison
from funding_arb.strategy.basis_take_profit import exit_quote
from funding_arb.strategy.basis_window import DAY

LOG = logging.getLogger(__name__)
MINUTE = 60_000


def _evaluate(log, group, quotes, funding, now):
    results = [
        (r["quote_ms"], comparison(r, quotes[r["qty_base"]], funding)["edge_usdt"])
        for r in log.decisions(group["id"])
    ]
    log.finish(group["id"], funding, results, now)


class Reviewer:
    def __init__(self, log, market):
        self.log = log
        self.market = market
        self.slots = asyncio.Semaphore(3)

    async def close(self, symbol, end, mark=False):
        path = (
            "/api/v5/market/history-mark-price-candles"
            if mark
            else "/api/v5/market/history-candles"
        )
        bars = await self.market.http.get(
            path,
            params={"instId": symbol, "bar": "1m", "after": str(end), "limit": "1"},
            auth=False,
        )
        # OKX mark bars have six fields, market bars have nine.
        if bars and len(bars[0]) == (6 if mark else 9):
            bar = bars[0]
            if int(bar[0]) == end - MINUTE and str(bar[-1]) == "1" and D(bar[4]) > 0:
                return D(bar[4])
        raise ValueError("等待对应分钟收盘价")

    async def settlement(self, swap, t):
        data = await self.market.http.get(
            "/api/v5/public/funding-rate-history",
            params={"instId": swap, "after": str(t + 1), "limit": "2"},
            auth=False,
        )
        rows = {int(r["fundingTime"]): r for r in data if r["instId"] == swap}
        rate = rows.get(t, {}).get("realizedRate")
        if rate in (None, "") or not any(ts < t for ts in rows):
            raise ValueError("等待已结算费率")
        mark = await self.close(swap, t, mark=True)
        return dict(rate=D(rate), mark=mark, previous_ms=max(ts for ts in rows if ts < t))

    async def endpoint(self, g, spot, swap, direction):
        due = g["due"]
        if now_ms() < due + MINUTE:
            meta = await self.market.get_instrument_meta(spot, InstrumentType.SPOT)
            a, b = await asyncio.gather(
                self.market.get_orderbook(spot, InstrumentType.SPOT, depth=5),
                self.market.get_orderbook(swap, InstrumentType.PERP, depth=100),
            )
            if min(a.ts_ms, b.ts_ms) < due or max(a.ts_ms, b.ts_ms) >= due + MINUTE:
                raise ValueError("等待终点盘口")
            now = now_ms()
            quotes = {}
            for size in g["sizes"]:
                q = D(size)
                _, px, value = exit_quote(direction, q, a, b, meta, now)
                quotes[size] = dict(
                    spot=px, perp=value / q, source="book", ts_ms=max(a.ts_ms, b.ts_ms)
                )
            return quotes
        # No live price substitute when recovering a missed deadline.
        s, p = await asyncio.gather(self.close(spot, due), self.close(swap, due))
        return {size: dict(spot=s, perp=p, source="bar", ts_ms=due) for size in g["sizes"]}

    async def review(self, g):
        async with self.slots:
            try:
                swap, side, _ = g["cycle"].split("/")
                if g["quotes"]:
                    quotes = json.loads(g["quotes"])
                else:
                    quotes = await self.endpoint(
                        g, swap.removesuffix("-SWAP"), swap, ArbDirection(side)
                    )
                    self.log.save_quotes(g["id"], quotes)
                funding = await self.settlement(swap, g["settle"])
                await asyncio.to_thread(_evaluate, self.log, g, quotes, funding, now_ms())
                return
            except ValueError as exc:
                issue = str(exc)
            except Exception as exc:
                LOG.warning("Paper review %s unavailable (%s)", g["id"], type(exc).__name__)
                issue = "等待复盘数据"
            now = now_ms()
            delay = (
                3000 if now < g["due"] + MINUTE else MINUTE if now < g["due"] + DAY else 60 * MINUTE
            )
            self.log.retry(g["id"], issue, now + delay)

    async def run(self):
        cleanup = 0
        while True:
            try:
                groups = self.log.due(now_ms())
                if groups:
                    await asyncio.gather(*(self.review(g) for g in groups))
                if now_ms() >= cleanup:
                    await asyncio.to_thread(self.log.trim, now_ms())
                    cleanup = now_ms() + 30 * MINUTE
            except Exception as exc:
                LOG.warning("Paper review unavailable (%s)", type(exc).__name__)
            await asyncio.sleep(3)


def report(log, now):
    groups = log.window(now)
    report = dict(
        records=sum(g["n"] for g in groups),
        next_ms=None,
        pending=0,
        waiting=0,
        pending_rows=[],
        latest=[
            {
                k: r.get(k)
                for k in (
                    "base_ccy",
                    "quote_ms",
                    "horizon_ms",
                    "hold_usdt",
                    "net_usdt",
                    "decision",
                    "signal",
                    "block",
                    "edge_usdt",
                )
            }
            for r in log.latest(now)
        ],
        first=[],
        signal=[],
    )
    # Summaries use just one fixed observation per round, separate from signal timing.
    for g in groups:
        if g["done"] is None:
            report["pending"] += 1
            if g["due"] <= now:
                report["waiting"] += 1
            elif report["next_ms"] is None or g["due"] < report["next_ms"]:
                report["next_ms"] = g["due"]
            if len(report["pending_rows"]) < 25:
                item = json.loads(g["first"])
                report["pending_rows"].append(
                    dict(
                        base_ccy=item["base_ccy"],
                        due=g["due"],
                        n=g["n"],
                        first_ms=g["first_ts"],
                        decision=item["decision"],
                        issue=g["issue"],
                        signal_ms=g["signal_ts"],
                    )
                )
            continue
        quotes, funding = json.loads(g["quotes"]), json.loads(g["funding"])
        for mode in ("first", "signal"):
            if g[mode]:
                row = json.loads(g[mode])
                result = comparison(row, quotes[row["qty_base"]], funding)
                report[mode].append(
                    dict(
                        **result,
                        **{
                            k: row.get(k)
                            for k in (
                                "base_ccy",
                                "quote_ms",
                                "horizon_ms",
                                "qty_base",
                                "hold_usdt",
                                "decision",
                                "interest_usdt",
                                "block",
                                "legacy",
                                "signal",
                            )
                        },
                    )
                )
    for mode in ("first", "signal"):
        rows = report[mode]
        report[mode] = dict(total=len(rows), rows=rows[:25], stats=[])
        for source in ("book", "bar"):
            chunk = [r for r in rows if r["source"] == source]
            if chunk:
                report[mode]["stats"].append(
                    dict(
                        source=source,
                        n=len(chunk),
                        hold=sum(r["edge_usdt"] > 0 for r in chunk),
                        exit=sum(r["edge_usdt"] < 0 for r in chunk),
                        avg=sum(r["edge_usdt"] for r in chunk) / len(chunk),
                    )
                )
    return report
