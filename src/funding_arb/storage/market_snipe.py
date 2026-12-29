"""Durable market-sniping intents. SQLite work never runs on the trading event loop."""

import asyncio
import heapq
import json
import sqlite3
import threading
from contextlib import closing, contextmanager
from pathlib import Path


class MarketSnipeStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = threading.Lock()
        self._writer: sqlite3.Connection | None = None

    @contextmanager
    def _write_transaction(self):
        # to_thread may select a different worker for each intent. Serialize all
        # access including commit, rollback and close. Never share a transaction.
        with self._lock:
            if self._writer is None:
                db = sqlite3.connect(self.path, timeout=5, check_same_thread=False)
                try:
                    db.execute("PRAGMA synchronous=FULL")
                except BaseException:
                    db.close()
                    raise
                self._writer = db
            with self._writer as db:
                yield db

    def close_writer(self):
        with self._lock:
            if self._writer is not None:
                self._writer.close()
                self._writer = None

    async def initialize(self):
        await asyncio.to_thread(self._initialize)

    def _initialize(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS market_snipe_tasks(
                    task_id TEXT PRIMARY KEY, payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS market_snipe_orders(
                    task_id TEXT NOT NULL, client_id TEXT PRIMARY KEY, payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS market_snipe_fills(
                    task_id TEXT NOT NULL, fill_key TEXT PRIMARY KEY, payload TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS market_snipe_alerts(
                    task_id TEXT NOT NULL, milestone INTEGER NOT NULL, payload TEXT NOT NULL,
                    sent INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(task_id,milestone));
                CREATE TABLE IF NOT EXISTS market_snipe_lifecycle_alerts(
                    event_id TEXT PRIMARY KEY, task_id TEXT NOT NULL,
                    payload TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0);
                CREATE INDEX IF NOT EXISTS idx_market_snipe_orders_filled_task
                    ON market_snipe_orders(task_id)
                    WHERE json_extract(payload, '$.state') IS NOT NULL;
                CREATE INDEX IF NOT EXISTS idx_market_snipe_fills_task
                    ON market_snipe_fills(task_id);
            """)

    async def put(self, table: str, task_id: str, payload: dict, key: str | None = None):
        encoded = json.dumps(payload, default=str, ensure_ascii=False, separators=(",", ":"))
        await asyncio.to_thread(self._put, table, task_id, encoded, key)

    async def set_request(self, task_id: str, request: dict):
        """Change the parameters alone. The rest of the row may be newer than any copy here."""
        await asyncio.to_thread(self._set_request, task_id, json.dumps(request, ensure_ascii=False))

    def _set_request(self, task_id, encoded):
        with self._write_transaction() as db:
            changed = db.execute(
                "UPDATE market_snipe_tasks SET payload=json_set(payload,'$.request',json(?)) "
                "WHERE task_id=?", (encoded, task_id),
            ).rowcount
            if changed != 1:
                raise LookupError(f"market snipe task {task_id} is not stored")

    async def put_many(self, records):
        encoded = [(table, tid, json.dumps(payload, default=str, ensure_ascii=False, separators=(',', ':')), key)
                   for table, tid, payload, key in records]
        await asyncio.to_thread(self._put_many, encoded)

    async def save_intent(self, task_id, task_payload, order_payload, client_id):
        await self.save_intents(task_id, task_payload, {client_id: order_payload})

    async def save_intents(self, task_id, task_payload, orders):
        """Orders of one request, by client id, in one commit."""
        task, *encoded = [
            json.dumps(p, default=str, ensure_ascii=False, separators=(",", ":"))
            for p in (task_payload, *orders.values())
        ]
        rows = [(task_id, cid, payload) for cid, payload in zip(orders, encoded, strict=True)]
        await asyncio.to_thread(self._save_intents, task_id, task, rows)

    def _save_intents(self, task_id, task, rows):
        # Sequence and intent become durable with one commit, before the POST.
        with self._write_transaction() as db:
            db.execute(
                "INSERT OR REPLACE INTO market_snipe_tasks VALUES (?,?)", (task_id, task)
            )
            db.executemany("INSERT OR REPLACE INTO market_snipe_orders VALUES (?,?,?)", rows)

    def _put(self, table, task_id, encoded, key):
        self._put_many([(table, task_id, encoded, key)])

    def _put_many(self, records):
        tables = {
            "tasks": "market_snipe_tasks",
            "orders": "market_snipe_orders",
            "fills": "market_snipe_fills",
        }
        with self._write_transaction() as db:
            for table, task_id, encoded, key in records:
                name = tables[table]
                if table == "tasks":
                    db.execute(f"INSERT OR REPLACE INTO {name} VALUES (?,?)", (task_id, encoded))
                elif table == "orders":
                    db.execute(f"INSERT OR REPLACE INTO {name} VALUES (?,?,?)", (task_id, key, encoded))
                else:
                    db.execute(f"INSERT OR IGNORE INTO {name} VALUES (?,?,?)", (task_id, key, encoded))

    async def load(self, *, recovery=False):
        return await asyncio.to_thread(self._load, recovery)

    async def save_control_alert(self, task_id, task_payload, event_id, alert_payload):
        encoded_task = json.dumps(task_payload, default=str, ensure_ascii=False)
        encoded_alert = json.dumps(alert_payload, ensure_ascii=False)
        await asyncio.to_thread(
            self._save_control_alert, task_id, encoded_task, event_id, encoded_alert
        )

    def _save_control_alert(self, task_id, task_payload, event_id, alert_payload):
        # The accepted control and its notification survive the same commit.
        with self._write_transaction() as db:
            db.execute(
                "INSERT OR REPLACE INTO market_snipe_tasks VALUES (?,?)", (task_id, task_payload)
            )
            db.execute(
                "INSERT OR IGNORE INTO market_snipe_lifecycle_alerts VALUES (?,?,?,0)",
                (event_id, task_id, alert_payload),
            )

    async def pending_control_alerts(self):
        return await asyncio.to_thread(self._pending_control_alerts)

    def _pending_control_alerts(self):
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
            return [
                (r[0], json.loads(r[1]))
                for r in db.execute(
                    "SELECT event_id,payload FROM market_snipe_lifecycle_alerts WHERE sent=0 ORDER BY rowid LIMIT 100"
                )
            ]

    async def mark_control_alert_sent(self, event_id):
        await asyncio.to_thread(self._mark_control_alert_sent, event_id)

    def _mark_control_alert_sent(self, event_id):
        with self._write_transaction() as db:
            db.execute(
                "UPDATE market_snipe_lifecycle_alerts SET sent=1 WHERE event_id=?", (event_id,)
            )

    async def load_fills_since(
        self, since_ts_ms: int, *, limit: int = 10001, until_ts_ms: int | None = None
    ) -> list[dict]:
        """Read a bounded, timestamp-filtered audit for reporting off the trading loop."""
        return await asyncio.to_thread(self._load_fills_since, since_ts_ms, limit, until_ts_ms)

    def _load_fills_since(self, since_ts_ms: int, limit: int, until_ts_ms: int | None) -> list[dict]:
        with closing(sqlite3.connect(self.path, timeout=5)) as db:
            return [
                json.loads(row[0]) for row in db.execute(
                    "SELECT payload FROM market_snipe_fills "
                    "WHERE CAST(json_extract(payload, '$.fill.ts_ms') AS INTEGER)>=? "
                    "AND (? IS NULL OR CAST(json_extract(payload, '$.fill.ts_ms') AS INTEGER)<?) "
                    "ORDER BY CAST(json_extract(payload, '$.fill.ts_ms') AS INTEGER), rowid LIMIT ?",
                    (since_ts_ms, until_ts_ms, until_ts_ms, limit),
                )
            ]

    async def load_pair_history(self, ccy: str):
        """Read one pair's executions without scanning rejected intents or blocking the event loop."""
        return await asyncio.to_thread(self._load_pair_history, ccy.upper())

    def _load_pair_history(self, ccy):
        uri = self.path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
            # One snapshot keeps fill coverage and order snapshots consistent during live trading.
            db.execute("BEGIN")
            tasks = [
                json.loads(r[0])
                for r in db.execute(
                    "SELECT payload FROM market_snipe_tasks WHERE json_extract(payload,'$.request.ccy')=?",
                    (ccy,),
                )
            ]
            result = dict(tasks=tasks, orders=[], fills=[])
            for task in tasks:
                tid = task["task_id"]
                result["orders"].extend(
                    json.loads(r[0])
                    for r in db.execute(
                        "SELECT payload FROM market_snipe_orders WHERE task_id=? "
                        "AND json_extract(payload,'$.state') IS NOT NULL",
                        (tid,),
                    )
                )
                result["fills"].extend(
                    json.loads(r[0])
                    for r in db.execute(
                        "SELECT payload FROM market_snipe_fills WHERE task_id=?",
                        (tid,),
                    )
                )
            return result

    async def load_pairs_history(self, ccys: set[str] | list[str]) -> dict[str, dict]:
        """Batch-load audited executions for multiple coins in a single read-only snapshot."""
        clean_ccys = sorted({c.strip().upper() for c in ccys if c and c.strip()})
        if not clean_ccys:
            return {}
        return await asyncio.to_thread(self._load_pairs_history, clean_ccys)

    def _load_pairs_history(self, clean_ccys: list[str]) -> dict[str, dict]:
        if not self.path.exists():
            return {}
        uri = self.path.resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
            db.execute("BEGIN")
            ccy_ph = ", ".join("?" for _ in clean_ccys)
            tasks_rows = db.execute(
                f"SELECT payload FROM market_snipe_tasks "
                f"WHERE UPPER(json_extract(payload,'$.request.ccy')) IN ({ccy_ph})",
                tuple(clean_ccys),
            ).fetchall()
            grouped: dict[str, dict] = {}
            task_to_ccy: dict[str, str] = {}
            for (raw,) in tasks_rows:
                task = json.loads(raw)
                ccy = str(task.get("request", {}).get("ccy", "")).strip().upper()
                tid = str(task.get("task_id", ""))
                if not ccy or not tid:
                    continue
                bucket = grouped.setdefault(ccy, {"tasks": [], "orders": [], "fills": []})
                bucket["tasks"].append(task)
                task_to_ccy[tid] = ccy
            if not task_to_ccy:
                return grouped
            task_ids = list(task_to_ccy.keys())
            tid_ph = ", ".join("?" for _ in task_ids)
            for tid, raw in db.execute(
                f"SELECT task_id, payload FROM market_snipe_orders "
                f"WHERE task_id IN ({tid_ph}) AND json_extract(payload,'$.state') IS NOT NULL",
                tuple(task_ids),
            ):
                grouped[task_to_ccy[tid]]["orders"].append(json.loads(raw))
            for tid, raw in db.execute(
                f"SELECT task_id, payload FROM market_snipe_fills WHERE task_id IN ({tid_ph})",
                tuple(task_ids),
            ):
                grouped[task_to_ccy[tid]]["fills"].append(json.loads(raw))
            return grouped

    async def queue_progress_alert(self, task_id, milestone, payload):
        encoded = json.dumps(payload, ensure_ascii=False)
        return await asyncio.to_thread(self._queue_progress_alert, task_id, milestone, encoded)

    def _queue_progress_alert(self, task_id, milestone, encoded):
        with self._write_transaction() as db:
            db.execute(
                "INSERT OR IGNORE INTO market_snipe_alerts VALUES (?,?,?,0)",
                (task_id, milestone, encoded),
            )
            row = db.execute(
                "SELECT payload,sent FROM market_snipe_alerts WHERE task_id=? AND milestone=?",
                (task_id, milestone),
            ).fetchone()
            return json.loads(row[0]), bool(row[1])

    async def mark_progress_alert_sent(self, task_id, milestone):
        await asyncio.to_thread(self._mark_progress_alert_sent, task_id, milestone)

    def _mark_progress_alert_sent(self, task_id, milestone):
        with self._write_transaction() as db:
            db.execute(
                "UPDATE market_snipe_alerts SET sent=1 WHERE task_id=? AND milestone=?",
                (task_id, milestone),
            )

    def _load(self, recovery=False):
        with self._lock, closing(sqlite3.connect(self.path, timeout=5)) as db:
            db.execute("BEGIN")
            rows = {
                name: [
                    json.loads(r[0]) for r in db.execute(f"SELECT payload FROM market_snipe_{name}")
                ]
                for name in ("tasks", "fills")
            }
            rows["orders"] = []
            # Keep the full audit on disk. Hundreds of thousands of definitive
            # zero-fill rejections otherwise pin asyncio events and callbacks
            # in every generation of the trading process's garbage collector.
            filled = {r["fill"]["client_order_id"] for r in rows["fills"]} if recovery else set()
            recent = {}
            archived = {}
            for (payload,) in db.execute("SELECT payload FROM market_snipe_orders"):
                row = json.loads(payload)
                if (recovery and row.get("rejected") is True and row.get("unknown") is False
                        and row.get("state") is None and not row.get("reconciliation")
                        and row["request"]["side"] == "sell"
                        and row["request"]["client_order_id"] not in filled
                        and row.get("error_code", "51008") == "51008"
                        and "OKX API error [51008]" in row.get("error", "")):
                    tid = row["task_id"]
                    cid = row["request"]["client_order_id"]
                    seq = int(cid[21:], 16)
                    heap = recent.setdefault(tid, [])
                    heapq.heappush(heap, (row["sent_ts_ms"], seq, cid, row))
                    if len(heap) > 128:
                        _, older_seq, _, _ = heapq.heappop(heap)
                        count, largest = archived.get(tid, (0, 0))
                        archived[tid] = (count + 1, max(largest, older_seq))
                else:
                    rows["orders"].append(row)
            for heap in recent.values():
                rows["orders"].extend(item[-1] for item in sorted(heap))
            if recovery:
                rows["archived_rejections"] = archived
            rows["alerts"] = [
                dict(task_id=r[0], milestone=r[1], sent=bool(r[2]))
                for r in db.execute("SELECT task_id,milestone,sent FROM market_snipe_alerts")
            ]
            return rows
