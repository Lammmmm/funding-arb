"""OKX paper take-profit observer. No credentials, trade calls or execution supervisor."""

import argparse
import asyncio
import json
import logging
from decimal import Decimal as D
from pathlib import Path

import httpx

from funding_arb.config import ExchangeConfig, ExchangeCredentials
from funding_arb.core.enums import ArbDirection, InstrumentType
from funding_arb.core.events import AsyncEventBus
from funding_arb.core.types import now_ms
from funding_arb.gateways.okx.gateway import OkxExchangeGateway
from funding_arb.server.portfolio import _market_open_records
from funding_arb.server.position_basis import position_basis_fields
from funding_arb.storage.basis_paper import read_snapshot, save_snapshot, snapshot_path
from funding_arb.storage.market_snipe import MarketSnipeStore
from funding_arb.storage.state_store import SqliteStateStore
from funding_arb.strategy.basis_take_profit import (
    HOUR,
    Entry,
    calibrate,
    daily_carry_rates,
    simulate,
)
from funding_arb.strategy.premium import build_aligned_premium_points
from funding_arb.strategy.quoter import PREMIUM_BOOK_MAX_AGE_MS

LOG = logging.getLogger(__name__)
STATE = Path("data/okx_state.sqlite3")
INTERVAL = 10


def audit_entry(pair: dict, orders: list, direction: ArbDirection) -> Entry:
    if (D(pair["perp_base"]) > 0) != (direction == ArbDirection.NEGATIVE):
        raise ValueError("持仓方向与双腿不一致")
    if any(r.submission_unknown or not r.order.status.is_terminal for r in orders):
        raise ValueError("存在待核实订单")
    fields = position_basis_fields(
        orders=orders,
        direction=direction,
        audit_fee_ccy=pair["base_ccy"],
        spot_qty=D(pair["spot_base"]),
        perp_qty=D(pair["perp_base"]),
        spot_price=D(pair["spot_price"]),
        perp_price=D(pair["perp_price"]),
    )
    if fields["basis_pnl_scope"] not in ("partial", "full"):
        raise ValueError(fields["basis_pnl_note"])
    return Entry(
        D(fields["basis_verified_qty_base"]),
        D(fields["basis_spot_open_price"]),
        D(fields["basis_perp_open_price"]),
        D(fields["open_fee_per_base"]),
    )


def blocked_pairs(tasks: list, captures: list) -> dict:
    blocked = {}
    for t in captures:
        if (
            t["has_unknown_orders"]
            or D(t["in_flight_hedge_base"])
            or t["status"] not in ("completed", "stopped", "draft")
        ):
            blocked[t["ccy"]] = "等待捕捉任务结束及对冲确认"
    for t in tasks:
        if t["is_active"] or D(t["in_flight_hedge_base"] or "0"):
            blocked[t["spot_symbol"].split("-")[0]] = (
                "手动平仓优先" if t["action"] == "close" else "等待开仓完成"
            )
    return blocked


class Observer:
    def __init__(self, client: httpx.AsyncClient, market: OkxExchangeGateway, state: Path):
        self.client = client
        self.market = market
        self.state = state
        self.capture = MarketSnipeStore(state.with_suffix(".market-snipe.sqlite3"))
        self.history = {}
        self.details = {}
        self.capture_orders = {}
        self.slots = asyncio.Semaphore(2)

    async def get(self, path, **params):
        if path not in {
            "/api/portfolio",
            "/api/tasks",
            "/api/v2/market-snipe/tasks",
            "/api/opportunity/detail",
        }:
            raise RuntimeError("模拟监控只允许读取看板")
        response = await self.client.get(path, params={"venue": "okx", **params})
        response.raise_for_status()
        return response.json()

    async def capture_records(self, ccy, version):
        cached = self.capture_orders.get(ccy)
        if not cached or cached[0] != version or now_ms() - cached[2] > HOUR:
            history = await self.capture.load_pair_history(ccy)
            _, orders, fills, _, incomplete = _market_open_records(history)
            if incomplete or set(fills) != {r.order.client_order_id for r in orders}:
                raise ValueError("捕捉任务成交明细不完整")
            for rec in orders:
                executions = fills[rec.order.client_order_id]
                currencies = {f.fee_ccy for f in executions}
                if len(currencies) != 1:
                    raise ValueError("同一订单手续费币种不一致")
                rec.order.fee_ccy = currencies.pop()
                rec.order.fee_paid = sum(f.fee for f in executions)
            self.capture_orders[ccy] = (version, orders, now_ms())
        return self.capture_orders[ccy][1]

    async def parameters(self, pair, direction):
        symbol, swap = pair["spot_symbol"], pair["perp_symbol"]
        key = (swap, direction)
        hour = now_ms() // HOUR
        if key not in self.history or self.history[key][0] != hour:
            a, b = await asyncio.gather(
                self.market.get_candles(symbol, bar="1H", limit=169),
                self.market.get_candles(swap, bar="1H", limit=169),
            )
            points = build_aligned_premium_points(
                [p for p in a if p.confirmed], [p for p in b if p.confirmed]
            )
            self.history[key] = (hour, calibrate(points, direction, now_ms()))
        detail = self.details.get(key)
        if (
            not detail
            or not 0 <= now_ms() - detail["ts_ms"] < 300_000
            or detail.get("next_funding_ts_ms") != pair["next_funding_ts_ms"]
            or detail["fee_source"] != "account"
        ):
            detail = await self.get(
                "/api/opportunity/detail",
                perp_symbol=swap,
                spot_symbol=symbol,
                direction=direction.value,
                maker_leg="spot",
            )
            if detail["direction"] != direction or detail["perp_symbol"] != swap:
                raise ValueError("费率方向不匹配")
            self.details[key] = detail
        return self.history[key][1], detail

    async def observe(self, pair, orders, tasks, captures, blocked, account_ts):
        ccy = pair["base_ccy"]
        symbol, swap = pair["spot_symbol"], pair["perp_symbol"]
        row = dict(
            base_ccy=ccy,
            direction=pair["direction"],
            signal=False,
            cycle=f"{swap}/{pair['direction']}/{pair['position_created_ts_ms']}",
        )
        try:
            if (
                pair["position_status"] != "paired"
                or not pair["position_created_ts_ms"]
                or D(pair["spot_base"]) * D(pair["perp_base"]) >= 0
            ):
                raise ValueError("等待配对持仓及开仓时间")
            direction = ArbDirection(pair["direction"])
            relevant = {
                t.task_id
                for t in tasks
                if t.direction == direction and t.spot_symbol == symbol and t.perp_symbol == swap
            }
            owned = {
                r.order.client_order_id: r
                for r in orders
                if r.task_id in relevant and r.order.symbol in (symbol, swap)
            }
            if direction == ArbDirection.NEGATIVE:
                version = tuple(
                    (t["task_id"], t["status"], t["spot_filled_base"], t["perp_filled_base"])
                    for t in captures
                    if t["ccy"] == ccy
                )
                if version:
                    records = await self.capture_records(ccy, version)
                    owned.update({r.order.client_order_id: r for r in records})
            # Ignore older position cycles. Spot maker may precede first perp fill.
            records = [
                r
                for r in owned.values()
                if r.order.updated_ts_ms >= pair["position_created_ts_ms"] - 60_000
            ]
            # Both legs must belong to this swap lifetime. A recent spot trade
            # alone cannot revive a fully closed previous cycle.
            if not any(
                r.order.inst_type == InstrumentType.PERP
                and r.order.filled_qty_base > 0
                and r.order.updated_ts_ms >= pair["position_created_ts_ms"]
                for r in records
            ):
                raise ValueError("缺少本轮永续成交")
            entry = audit_entry(pair, records, direction)
            row["paired_qty"] = min(abs(D(pair["spot_base"])), abs(D(pair["perp_base"])))
            row["qty_base"] = entry.qty
            async with self.slots:
                stats, detail = await self.parameters(pair, direction)
                row.update(stats)
                if detail["fee_source"] != "account":
                    raise ValueError("等待账户手续费")
                funding, borrow = daily_carry_rates(pair, detail, now_ms())
                meta = await self.market.get_instrument_meta(symbol, InstrumentType.SPOT)
                spot, perp = await asyncio.gather(
                    self.market.get_orderbook(symbol, InstrumentType.SPOT, depth=5),
                    self.market.get_orderbook(swap, InstrumentType.PERP, depth=100),
                )
            if not 0 <= now_ms() - account_ts < 30_000:
                raise ValueError("持仓快照过期")
            row.update(
                simulate(
                    direction=direction,
                    entry=entry,
                    stats=stats,
                    spot=spot,
                    perp=perp,
                    meta=meta,
                    maker_bps=D(detail["fee_rates_spot_maker_bps"]),
                    taker_bps=D(detail["fee_rates_swap_taker_bps"]),
                    funding=funding,
                    borrow=borrow,
                    now=now_ms(),
                )
            )
            reason = blocked.get(ccy) or ("敞口预警" if pair["delta_warning"] else "")
            row["signal"] = row["hit"] and not reason
            row["status"] = reason or ("模拟达标" if row["signal"] else "等待回归")
        except ValueError as exc:
            row["status"] = str(exc)
        except Exception as exc:
            LOG.warning("%s observation unavailable (%s)", ccy, type(exc).__name__)
            row["status"] = "数据暂不可用"
        return row

    async def poll(self):
        portfolio = await self.get("/api/portfolio", refresh="false")
        if portfolio["simulated"] or portfolio["venue"] != "okx":
            raise ValueError("账户环境不匹配")
        if not portfolio["pairs"]:
            return []
        active, captures = await asyncio.gather(
            self.get("/api/tasks"), self.get("/api/v2/market-snipe/tasks")
        )
        blocked = blocked_pairs(active, captures)
        store = SqliteStateStore.read_only(self.state)
        try:
            tasks = await store.list_task_records(limit=10001)
            orders = await store.load_all_managed_orders(
                symbols={p[k] for p in portfolio["pairs"] for k in ("spot_symbol", "perp_symbol")},
                limit=10001,
            )
            if max(len(orders), len(tasks)) >= 10001:
                raise ValueError("成交账本超出核实范围")
        finally:
            await store.close()
        rows = await asyncio.gather(
            *(
                self.observe(p, orders, tasks, captures, blocked, portfolio["ts_ms"])
                for p in portfolio["pairs"]
            )
        )
        # Recheck conflicts for a candidate after slow history loads, before recording a signal.
        if any(row["signal"] for row in rows):
            latest = blocked_pairs(
                await self.get("/api/tasks"), await self.get("/api/v2/market-snipe/tasks")
            )
            for row in rows:
                if row["signal"] and (
                    row["base_ccy"] in latest
                    or now_ms() - row["quote_ms"] > PREMIUM_BOOK_MAX_AGE_MS
                ):
                    row["signal"] = False
                    row["status"] = latest.get(row["base_ccy"], "等待双腿实时盘口")
        return rows


class PublicReadOnly(httpx.AsyncHTTPTransport):
    async def handle_async_request(self, request):
        if request.method != "GET" or request.url.path not in {
            "/api/v5/public/time",
            "/api/v5/public/instruments",
            "/api/v5/market/candles",
            "/api/v5/market/books",
        }:
            raise RuntimeError("模拟监控只允许公开行情查询")
        return await super().handle_async_request(request)


async def run():
    market = OkxExchangeGateway(
        ExchangeConfig(),
        ExchangeCredentials("", "", simulated=False),
        AsyncEventBus(),
        http_transport=PublicReadOnly(),
    )
    await market.connect()
    try:
        async with httpx.AsyncClient(
            base_url="http://127.0.0.1:8787", trust_env=False, timeout=15
        ) as client:
            observer = Observer(client, market, STATE)
            while True:
                start = now_ms()
                try:
                    rows = await asyncio.wait_for(observer.poll(), timeout=30)
                    save_snapshot(snapshot_path(STATE), rows)
                except Exception as exc:
                    LOG.warning("Paper observation failed (%s)", type(exc).__name__)
                    save_snapshot(snapshot_path(STATE), [], "等待重新核实持仓及行情")
                await asyncio.sleep(max(1, INTERVAL - (now_ms() - start) // 1000))
    finally:
        await market.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--status", action="store_true", help="只读取最新模拟状态")
    if parser.parse_args().status:
        print(json.dumps(read_snapshot(snapshot_path(STATE)), ensure_ascii=False, indent=2))
    else:
        asyncio.run(run())
