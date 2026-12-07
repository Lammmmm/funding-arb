"""Durable, account-wide admission and reduction state. One open task owns the budget at a time."""

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from funding_arb.risk.v2 import RiskPolicy


class AdmissionDenied(ValueError):
    pass


class RiskLedger:
    def __init__(self, path=None):
        self.path = Path(
            path
            or os.environ.get("FUNDING_ARB_OKX_RISK_DB")
            or Path.home() / ".funding-arb" / "okx-cross-risk.sqlite3"
        )
        self._execution_connection = None
        self._execution_owner = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.transaction() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS risk_state (
                id INTEGER PRIMARY KEY, policy TEXT NOT NULL, revision INTEGER NOT NULL,
                reducing INTEGER NOT NULL, observed INTEGER NOT NULL, owner TEXT,
                reserved_usd TEXT, level TEXT, released INTEGER NOT NULL)""")
            db.execute(
                "INSERT OR IGNORE INTO risk_state VALUES (1, ?, 0, 0, 0, NULL, NULL, NULL, 0)",
                (RiskPolicy().model_dump_json(),),
            )
            db.execute("""CREATE TABLE IF NOT EXISTS currency_observation (
                symbol TEXT PRIMARY KEY, apr TEXT NOT NULL, funding TEXT NOT NULL,
                price TEXT NOT NULL, ts INTEGER NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS reduction_batch (
                id INTEGER PRIMARY KEY CHECK(id=1), task TEXT NOT NULL, evidence TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS admission_retry (
                owner TEXT PRIMARY KEY, symbol TEXT UNIQUE, deadline INTEGER NOT NULL,
                attempts INTEGER NOT NULL, next_check INTEGER NOT NULL, reason TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS risk_events (
                name TEXT PRIMARY KEY, value TEXT NOT NULL, sent INTEGER NOT NULL)""")

    @contextmanager
    def transaction(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        try:
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    def lock_executor(self, owner):
        # A second process must not execute the same persisted task ID concurrently.
        # SQLite's OS lock dies with the process; the financial reservation survives.
        if self._execution_connection is not None:
            if self._execution_owner != owner:
                raise AdmissionDenied("任务执行锁已被占用")
            return
        db = sqlite3.connect(str(self.path) + ".executor", timeout=0)
        try:
            db.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            db.close()
            raise AdmissionDenied("其他执行进程正在使用该账户") from exc
        self._execution_connection = db
        self._execution_owner = owner

    def unlock_executor(self):
        if self._execution_connection is not None:
            self._execution_connection.close()
            self._execution_connection = None
            self._execution_owner = None

    def snapshot(self):
        with self.transaction() as db:
            row = dict(db.execute("SELECT * FROM risk_state").fetchone())
        row["policy"] = RiskPolicy.model_validate_json(row["policy"])
        return row

    def save(self, policy):
        with self.transaction() as db:
            db.execute(
                "UPDATE risk_state SET policy=?, revision=revision+1", (policy.model_dump_json(),)
            )

    def observe(self, mm, ts, now, *, verified_flat=False):
        if mm is None and not verified_flat or not 0 <= now - ts <= 20_000:
            raise AdmissionDenied("实时 MM 缺失或过期")
        with self.transaction() as db:
            row = db.execute("SELECT * FROM risk_state").fetchone()
            if ts < row["observed"]:
                raise AdmissionDenied("快照早于最近账户观察")
            policy = RiskPolicy.model_validate_json(row["policy"])
            was = bool(row["reducing"])
            reducing = mm is not None and (mm < policy.reduce or was and mm < policy.recovery)
            db.execute(
                "UPDATE risk_state SET reducing=?, observed=?, level=?, revision=revision+?",
                (
                    int(reducing),
                    ts,
                    policy.level(mm) if mm is not None else "normal",
                    int(was != reducing),
                ),
            )
            return reducing

    def claim(self, owner, amount, revision, stamp, now):
        with self.transaction() as db:
            row = db.execute("SELECT * FROM risk_state").fetchone()
            if (
                row["revision"] != revision
                or row["reducing"]
                or db.execute("SELECT 1 FROM reduction_batch").fetchone()
                or stamp <= row["released"]
                or not 0 <= now - stamp <= 20_000
            ):
                raise AdmissionDenied("账户风控状态已变化，请重新评估")
            if row["owner"] not in (None, owner):
                raise AdmissionDenied("其他任务已预占账户资金")
            db.execute("UPDATE risk_state SET owner=?, reserved_usd=?", (owner, str(amount)))

    def release(self, owner, reconciled_ts):
        with self.transaction() as db:
            db.execute(
                """UPDATE risk_state SET owner=NULL, reserved_usd=NULL, released=?,
                       revision=revision+1 WHERE owner=?""",
                (reconciled_ts, owner),
            )

    def sample_coin(self, symbol, apr, funding, price, ts):
        with self.transaction() as db:
            prev = db.execute(
                "SELECT * FROM currency_observation WHERE symbol=?", (symbol,)
            ).fetchone()
            if not prev or ts > prev["ts"]:
                db.execute(
                    "INSERT OR REPLACE INTO currency_observation VALUES(?,?,?,?,?)",
                    (symbol, str(apr), str(funding), str(price), ts),
                )
            return prev

    def batch(self):
        with self.transaction() as db:
            return db.execute("SELECT * FROM reduction_batch WHERE id=1").fetchone()

    def begin_batch(self, task, evidence, revision):
        with self.transaction() as db:
            state = db.execute("SELECT * FROM risk_state").fetchone()
            if not state["reducing"] or state["revision"] != revision or state["owner"]:
                return False
            return (
                db.execute(
                    "INSERT OR IGNORE INTO reduction_batch VALUES(1,?,?)", (task, evidence)
                ).rowcount
                == 1
            )

    def finish_batch(self, task):
        with self.transaction() as db:
            db.execute("DELETE FROM reduction_batch WHERE task=?", (task,))

    def retry(self, owner, symbol, reason, now):
        with self.transaction() as db:
            db.execute(
                "DELETE FROM admission_retry WHERE symbol=? AND owner<>? AND deadline<=?",
                (symbol, owner, now),
            )
            row = db.execute("SELECT * FROM admission_retry WHERE symbol=?", (symbol,)).fetchone()
            if row and row["owner"] != owner:
                return now + 60000
            deadline = row["deadline"] if row else now + 900000
            attempts = row["attempts"] + 1 if row else 1
            next_check = min(deadline, now + min(60000, 2000 * 2 ** min(attempts, 5)))
            db.execute(
                "INSERT OR REPLACE INTO admission_retry VALUES(?,?,?,?,?,?)",
                (owner, symbol, deadline, attempts, next_check, reason),
            )
            return next_check

    def waiting(self, owner):
        with self.transaction() as db:
            return db.execute("SELECT * FROM admission_retry WHERE owner=?", (owner,)).fetchone()

    def clear_wait(self, owner):
        with self.transaction() as db:
            db.execute("DELETE FROM admission_retry WHERE owner=?", (owner,))

    def retry_event(self, name, value, attempt):
        with self.transaction() as db:
            db.execute(
                "DELETE FROM risk_events WHERE name=? AND value=? AND sent=?",
                (name, value, attempt),
            )

    def event(self, name, value, now, *, urgent=False):
        with self.transaction() as db:
            prev = db.execute("SELECT value,sent FROM risk_events WHERE name=?", (name,)).fetchone()
            if prev and (prev["value"] == value or not urgent and now - prev["sent"] < 60_000):
                return False
            db.execute("INSERT OR REPLACE INTO risk_events VALUES(?,?,?)", (name, value, now))
            return bool(prev or value not in {"False", "normal", "recovered"})
