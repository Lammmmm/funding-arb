"""Record-only comparison of hypothetical entry gates on real market-snipe captures.

Reads confirmed snipe fills (SQLite read-only) and public OKX history. It has no
credentials, no order path and no influence on running tasks. Every capture is
re-derivable, so a missed run is filled in by the next one.
"""

import argparse
import json
import logging
import sqlite3
import time
from bisect import bisect_right
from contextlib import closing
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from statistics import mean, median

import httpx

from funding_arb.core.types import now_ms
from funding_arb.strategy.quoter import compute_effective_basis_bps

D = Decimal
ZERO = D(0)
BPS = D(10000)
MINUTE = 60_000
HOUR = 60 * MINUTE
YEAR_HOURS = D(8760)
SOURCE = Path("data/okx_state.market-snipe.sqlite3")
JOURNAL = Path("data/snipe-shadow/journal.sqlite3")
LOG = logging.getLogger(__name__)

HORIZONS = (1, 4, 24, 72)
RELEASE_GAP_MS = MINUTE  # fills closer than this belong to one quota release
EPISODE_GAP_MS = 3 * HOUR  # nearby releases share one market move, count them once
HEDGE_WINDOW_MS = 5 * MINUTE
MARK_HALF_WINDOW = 5  # minutes on each side, medians suppress stale last trades
EXIT_SLIPPAGE_BPS = D(3)

# Hypotheses under test. Fitted on captures before the journal started.
CARRY_REALIZATION = D("0.45")
TYPICAL_EXIT_BPS = D(20)
ROUND_TRIP_BPS = D(26)


@dataclass
class Release:
    ccy: str
    task_id: str
    ts_ms: int
    end_ms: int
    spot: list = field(default_factory=list)
    perp: list = field(default_factory=list)

    @property
    def key(self) -> str:
        return f"{self.task_id}:{self.ts_ms}"


def group_releases(fills: list[tuple[str, dict]]) -> list[Release]:
    """Cluster borrowed spot sales, then attach the hedges that followed each one."""
    spot = sorted(
        ((t, f) for t, f in fills if f["leg_type"] == "spot" and f["side"] == "sell"),
        key=lambda r: (r[0], r[1]["ts_ms"]),
    )
    out: list[Release] = []
    for task, f in spot:
        last = out[-1] if out else None
        if not last or last.task_id != task or f["ts_ms"] - last.end_ms > RELEASE_GAP_MS:
            last = Release(f["symbol"].split("-")[0], task, f["ts_ms"], f["ts_ms"])
            out.append(last)
        last.end_ms = f["ts_ms"]
        last.spot.append(f)
    by_task: dict[str, list[Release]] = {}
    for r in out:
        by_task.setdefault(r.task_id, []).append(r)
    for task, f in fills:
        if f["leg_type"] != "perp" or f["side"] != "buy":
            continue
        # Push timestamps of the two legs can differ slightly.
        near = [r for r in by_task.get(task, ()) if r.ts_ms - 2000 <= f["ts_ms"] <= r.end_ms + HEDGE_WINDOW_MS]
        if near:
            near[-1].perp.append(f)
    return sorted(out, key=lambda r: r.ts_ms)


def vwap(fills: list[dict]) -> tuple[Decimal, Decimal]:
    qty = sum((D(f["fill_qty_base"]) for f in fills), ZERO)
    quote = sum((D(f["fill_qty_base"]) * D(f["fill_price"]) for f in fills), ZERO)
    return (quote / qty if qty else ZERO), quote


def entry_facts(r: Release) -> dict | None:
    """Executed basis, never a quote. Positive means spot was sold above the perp buy."""
    if not r.spot or not r.perp:
        return None
    sold, amount = vwap(r.spot)
    bought, hedged = vwap(r.perp)
    if any(f["fee_ccy"] != "USDT" for f in (*r.spot, *r.perp)):
        return None
    fees = sum((abs(D(f["fee"])) / v for fs, v in ((r.spot, amount), (r.perp, hedged)) for f in fs), ZERO)
    return dict(
        amount=amount,
        hedged_ratio=hedged / amount,
        entry_bps=compute_effective_basis_bps(buy_leg_price=bought, sell_leg_price=sold),
        fee_bps=fees * BPS,
    )


def expected_bps(net_apr_pct: Decimal, entry_bps: Decimal, days: int) -> Decimal:
    carry = net_apr_pct * 100 * days / 365 * CARRY_REALIZATION
    return carry + entry_bps - TYPICAL_EXIT_BPS - ROUND_TRIP_BPS


def gates(net_apr_pct: Decimal, entry_bps: Decimal) -> dict[str, bool]:
    basis10, basis20 = entry_bps >= 10, entry_bps >= 20
    net2 = expected_bps(net_apr_pct, entry_bps, 2) > 0
    return {
        "基差≥10": basis10,
        "基差≥20": basis20,
        "预期净收益(1天)": expected_bps(net_apr_pct, entry_bps, 1) > 0,
        "预期净收益(2天)": net2,
        "基差≥10且预期(2天)": basis10 and net2,
    }


def funding_apr_pct(rates: list[tuple[int, Decimal]], ts: int) -> Decimal | None:
    """Reverse-side annualized APR of the latest settlement known at `ts`."""
    i = bisect_right([t for t, _ in rates], ts)
    if i < 2 or rates[i - 1][0] <= rates[i - 2][0]:
        return None
    hours = D(rates[i - 1][0] - rates[i - 2][0]) / HOUR
    return -rates[i - 1][1] * YEAR_HOURS / hours * 100


def rate_at(rates: list[tuple[int, Decimal]], ts: int) -> Decimal | None:
    i = bisect_right([t for t, _ in rates], ts)
    return rates[i - 1][1] if i and ts - rates[i - 1][0] <= 3 * HOUR else None


def carry_bps(funding, borrow, start: int, end: int) -> Decimal | None:
    """Realized funding less hourly interest. None while either history is incomplete."""
    hours = [r for t, r in borrow if start < t <= end]
    if len(hours) < (end - start) // HOUR - 1 or not hours:
        return None
    if not funding or funding[0][0] > start:
        return None
    paid = -sum((r for t, r in funding if start < t <= end), ZERO)
    interest = sum(hours, ZERO) / len(hours) * D(end - start) / HOUR / YEAR_HOURS
    return (paid - interest) * BPS


class PublicOkx:
    """Three public history endpoints, throttled far below the shared IP limits."""

    ALLOWED = frozenset({
        "/api/v5/public/funding-rate-history",
        "/api/v5/finance/savings/lending-rate-history",
        "/api/v5/market/history-candles",
    })

    def __init__(self, client: httpx.Client, gap: float = 0.35):
        self.client, self.gap = client, gap

    def get(self, path: str, **params) -> list:
        if path not in self.ALLOWED:
            raise RuntimeError("记录器只允许读取公开历史行情")
        for attempt in range(4):
            time.sleep(self.gap * (1 + 4 * attempt))
            response = self.client.get(path, params=params)
            if response.status_code == 429 or response.status_code >= 500:
                continue
            response.raise_for_status()
            body = response.json()
            if body.get("code") == "0":
                return body["data"]
            if body.get("code") != "50011":
                raise RuntimeError(f"OKX {body.get('code')}")
        raise RuntimeError("OKX 公开接口暂不可用")

    def _pages(self, path, key, since, **params):
        rows, after = [], None
        while True:
            page = self.get(path, limit=100, **params, **({"after": after} if after else {}))
            rows += page
            if len(page) < 100 or int(page[-1][key]) < since:
                return rows
            after = page[-1][key]

    def funding(self, ccy, since):
        rows = self._pages("/api/v5/public/funding-rate-history", "fundingTime", since,
                           instId=f"{ccy}-USDT-SWAP")
        return sorted((int(r["fundingTime"]), D(r["realizedRate"])) for r in rows)

    def borrow(self, ccy, since):
        rows = self._pages("/api/v5/finance/savings/lending-rate-history", "ts", since, ccy=ccy)
        return sorted((int(r["ts"]), D(r["rate"])) for r in rows)

    def mark_bps(self, ccy, ts) -> Decimal | None:
        """Median entry-signed basis of closed one-minute bars around `ts`."""
        closes = []
        for suffix in ("-USDT", "-USDT-SWAP"):
            rows = self.get(
                "/api/v5/market/history-candles", instId=ccy + suffix, bar="1m",
                after=ts + (MARK_HALF_WINDOW + 1) * MINUTE, limit=2 * MARK_HALF_WINDOW + 2,
            )
            closes.append({int(r[0]): D(r[4]) for r in rows if r[8] == "1"
                           and abs(int(r[0]) - ts) <= (MARK_HALF_WINDOW + 1) * MINUTE})
        spot, perp = closes
        both = spot.keys() & perp.keys()
        return median(compute_effective_basis_bps(buy_leg_price=perp[k], sell_leg_price=spot[k])
                      for k in both) if both else None


class Journal:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.execute("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS captures(key TEXT PRIMARY KEY, ts INTEGER, payload TEXT)")
        # Rows before this moment were used to choose the gates: never count them as evidence.
        self.db.execute("INSERT OR IGNORE INTO meta VALUES('started_ms',?)", (str(now_ms()),))
        self.db.commit()
        self.started_ms = int(self.db.execute("SELECT v FROM meta WHERE k='started_ms'").fetchone()[0])

    def rows(self) -> dict[str, dict]:
        return {k: json.loads(p) for k, p in self.db.execute("SELECT key,payload FROM captures ORDER BY ts")}

    def save(self, key: str, row: dict):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO captures VALUES(?,?,?)",
                            (key, row["ts_ms"], json.dumps(row, default=str, ensure_ascii=False)))

    def close(self):
        self.db.close()


def load_fills(path: Path) -> list[tuple[str, dict]]:
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        return [(t, json.loads(p)["fill"]) for t, p in db.execute("SELECT task_id,payload FROM market_snipe_fills")]


def pending(row: dict | None, ts: int, now: int) -> list[int]:
    # Wait past each horizon so the trailing bars and hourly rate are published.
    done = (row or {}).get("outcomes", {})
    return [h for h in HORIZONS if str(h) not in done and now >= ts + h * HOUR + 15 * MINUTE]


def update(journal: Journal, api: PublicOkx, fills, now: int) -> int:
    known, changed = journal.rows(), 0
    for r in group_releases(fills):
        # Hedges and late fills must settle before a capture is frozen.
        if now < r.end_ms + HEDGE_WINDOW_MS + MINUTE:
            continue
        row, due = known.get(r.key), pending(known.get(r.key), r.ts_ms, now)
        if row and not due:
            continue
        try:
            funding = api.funding(r.ccy, r.ts_ms - 2 * 24 * HOUR)
            borrow = api.borrow(r.ccy, r.ts_ms - 3 * HOUR)
            if not row:
                facts = entry_facts(r)
                gross, cost = funding_apr_pct(funding, r.ts_ms), rate_at(borrow, r.ts_ms)
                if not facts or gross is None or cost is None:
                    LOG.warning("跳过 %s：成交或费率尚不完整", r.key)
                    continue
                net = gross - cost * 100
                row = dict(ccy=r.ccy, ts_ms=r.ts_ms, **facts, funding_apr=gross, borrow_apr=cost * 100,
                           net_apr=net, gates=gates(net, facts["entry_bps"]), outcomes={})
            entry, fee = D(str(row["entry_bps"])), D(str(row["fee_bps"]))
            for h in due:
                end = r.ts_ms + h * HOUR
                carry, mark = carry_bps(funding, borrow, r.ts_ms, end), api.mark_bps(r.ccy, end)
                if carry is None or mark is None:
                    continue
                gain = entry - mark
                row["outcomes"][str(h)] = dict(
                    carry=carry, exit_basis=mark, basis_gain=gain,
                    net=carry + gain - 2 * fee - EXIT_SLIPPAGE_BPS,
                )
        except (httpx.HTTPError, RuntimeError, ArithmeticError, KeyError, ValueError) as exc:
            LOG.warning("%s 本轮未更新，下轮重试：%s", r.key, type(exc).__name__)
            continue
        journal.save(r.key, row)
        changed += 1
    return changed


def episodes(rows: list[dict]) -> list[dict]:
    """First capture of each market move. Later ones are not independent evidence."""
    out, last = [], {}
    for r in sorted(rows, key=lambda x: x["ts_ms"]):
        if r["ts_ms"] - last.get(r["ccy"], -EPISODE_GAP_MS) >= EPISODE_GAP_MS:
            out.append(r)
        last[r["ccy"]] = r["ts_ms"]
    return out


def summarize(rows: list[dict]) -> dict:
    base = episodes(rows)

    def stat(sub):
        res = dict(count=len(sub))
        for h in ("24", "72"):
            v = [float(r["outcomes"][h]["net"]) for r in sub if h in r["outcomes"]]
            res[h] = dict(n=len(v), mean=round(mean(v), 1), median=round(median(v), 1)) if v else None
        return res

    names = list(base[0]["gates"]) if base else []
    ratios = [float(r["outcomes"]["24"]["carry"]) / (float(r["net_apr"]) * 100 / 365)
              for r in base if "24" in r["outcomes"] and float(r["net_apr"]) > 20]
    return dict(
        all=stat(base),
        gates={g: dict(passed=stat([r for r in base if r["gates"][g]]),
                       rejected=stat([r for r in base if not r["gates"][g]])) for g in names},
        carry_realization=dict(n=len(ratios), median=round(median(ratios), 2)) if ratios else None,
    )


def render(rows: list[dict], started_ms: int) -> str:
    def cell(s):
        return " ".join(f"{h}h {s[h]['mean']:+.0f}/{s[h]['median']:+.0f}(n{s[h]['n']})" if s[h] else f"{h}h 待满"
                        for h in ("24", "72"))

    lines = ["每组为扣费后净收益 bps 均值/中位数；同币 3 小时内只算一段"]
    for title, sub in (("启用后新增（用于验证）", [r for r in rows if r["ts_ms"] >= started_ms]),
                       ("启用前历史（门槛由此选出，不能当验证）", [r for r in rows if r["ts_ms"] < started_ms])):
        s = summarize(sub)
        lines.append(f"\n== {title}：{s['all']['count']} 段 ==")
        if not sub:
            continue
        lines.append(f"全部照做        {cell(s['all'])}")
        for g, v in s["gates"].items():
            lines.append(f"{g}: 放行{v['passed']['count']} {cell(v['passed'])} | 拦下{v['rejected']['count']} {cell(v['rejected'])}")
        if s["carry_realization"]:
            c = s["carry_realization"]
            lines.append(f"24h 费率兑现系数中位数 {c['median']}（假设 {CARRY_REALIZATION}，n{c['n']}）")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--status", action="store_true", help="只显示对比结果，不联网")
    parser.add_argument("--detail", action="store_true", help="逐笔列出")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    if (args.status or args.detail) and not JOURNAL.is_file():
        raise SystemExit("还没有记录")
    journal = Journal(JOURNAL)
    try:
        if not (args.status or args.detail):
            with httpx.Client(base_url="https://www.okx.com", timeout=15,
                              headers={"User-Agent": "Mozilla/5.0"}) as client:
                LOG.info("更新 %d 笔", update(journal, PublicOkx(client), load_fills(SOURCE), now_ms()))
        rows = list(journal.rows().values())
        if args.detail:
            for r in rows:
                o = " ".join(f"{h}h{float(v['net']):+.0f}" for h, v in r["outcomes"].items())
                print(time.strftime("%m-%d %H:%M", time.gmtime(r["ts_ms"] / 1000)), r["ccy"],
                      f"{float(r['amount']):.0f}U 基差{float(r['entry_bps']):+.1f} 净年化{float(r['net_apr']):.0f}%",
                      "放行:" + ("、".join(g for g, v in r["gates"].items() if v) or "无"), "|", o)
        print(render(rows, journal.started_ms))
    finally:
        journal.close()


if __name__ == "__main__":
    main()
