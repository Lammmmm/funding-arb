"""Durable market-sniping intents. SQLite work never runs on the trading event loop."""

import asyncio
import json
import sqlite3
import threading
from pathlib import Path


class MarketSnipeStore:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = threading.Lock()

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
            """)

    async def put(self, table: str, task_id: str, payload: dict, key: str | None = None):
        encoded = json.dumps(payload, default=str, ensure_ascii=False, separators=(",", ":"))
        await asyncio.to_thread(self._put, table, task_id, encoded, key)

    async def save_intent(self, task_id, task_payload, order_payload, client_id):
        encoded = [
            json.dumps(p, default=str, ensure_ascii=False, separators=(",", ":"))
            for p in (task_payload, order_payload)
        ]
        await asyncio.to_thread(self._save_intent, task_id, encoded, client_id)

    def _save_intent(self, task_id, encoded, client_id):
        # Sequence and intent become durable with one commit, before the POST.
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
            db.execute(
                "INSERT OR REPLACE INTO market_snipe_tasks VALUES (?,?)", (task_id, encoded[0])
            )
            db.execute(
                "INSERT OR REPLACE INTO market_snipe_orders VALUES (?,?,?)",
                (task_id, client_id, encoded[1]),
            )

    def _put(self, table, task_id, encoded, key):
        tables = {
            "tasks": "market_snipe_tasks",
            "orders": "market_snipe_orders",
            "fills": "market_snipe_fills",
        }
        name = tables[table]
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
            if table == "tasks":
                db.execute(f"INSERT OR REPLACE INTO {name} VALUES (?,?)", (task_id, encoded))
            elif table == "orders":
                db.execute(f"INSERT OR REPLACE INTO {name} VALUES (?,?,?)", (task_id, key, encoded))
            else:
                db.execute(f"INSERT OR IGNORE INTO {name} VALUES (?,?,?)", (task_id, key, encoded))

    async def load(self):
        return await asyncio.to_thread(self._load)

    async def load_pair_history(self, ccy: str):
        """Read one pair's executions without scanning rejected intents or blocking the event loop."""
        return await asyncio.to_thread(self._load_pair_history, ccy.upper())

    def _load_pair_history(self, ccy):
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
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

    async def queue_progress_alert(self, task_id, milestone, payload):
        encoded = json.dumps(payload, ensure_ascii=False)
        return await asyncio.to_thread(self._queue_progress_alert, task_id, milestone, encoded)

    def _queue_progress_alert(self, task_id, milestone, encoded):
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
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
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
            db.execute(
                "UPDATE market_snipe_alerts SET sent=1 WHERE task_id=? AND milestone=?",
                (task_id, milestone),
            )

    def _load(self):
        with self._lock, sqlite3.connect(self.path, timeout=5) as db:
            rows = {
                name: [
                    json.loads(r[0]) for r in db.execute(f"SELECT payload FROM market_snipe_{name}")
                ]
                for name in ("tasks", "orders", "fills")
            }
            rows["alerts"] = [
                dict(task_id=r[0], milestone=r[1], sent=bool(r[2]))
                for r in db.execute("SELECT task_id,milestone,sent FROM market_snipe_alerts")
            ]
            return rows
