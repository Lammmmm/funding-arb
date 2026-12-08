"""Durable, account-wide admission and reduction state supporting multi-coin budgets."""

from decimal import Decimal
import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from funding_arb.risk.v2 import RiskPolicy


class AdmissionDenied(ValueError):
    pass


def _is_family_linked(
    row_owner: str,
    row_parent: str | None,
    *,
    owner: str | None,
    parent_snipe_task_id: str | None,
) -> bool:
    if owner is not None and row_owner == owner:
        return True
    if parent_snipe_task_id and row_owner == parent_snipe_task_id:
        return True
    if owner is not None and row_parent == owner:
        return True
    if parent_snipe_task_id and row_parent == parent_snipe_task_id:
        return True
    return False


def _dedup_reserved_total(rows) -> Decimal:
    groups: dict[str, Decimal] = {}
    for r in rows:
        grp = r["parent_snipe_task_id"] or r["owner"]
        amt = Decimal(str(r["reserved_usd"] or "0"))
        if grp not in groups or amt > groups[grp]:
            groups[grp] = amt
    return sum(groups.values(), Decimal("0"))


class RiskLedger:
    def __init__(self, path=None):
        self.path = Path(
            path
            or os.environ.get("FUNDING_ARB_OKX_RISK_DB")
            or Path.home() / ".funding-arb" / "okx-cross-risk.sqlite3"
        )
        self._execution_connections: dict[str, sqlite3.Connection] = {}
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
            db.execute("""CREATE TABLE IF NOT EXISTS task_reservations (
                owner TEXT PRIMARY KEY, parent_snipe_task_id TEXT,
                symbol TEXT NOT NULL DEFAULT '', reserved_usd TEXT NOT NULL,
                updated_ts INTEGER NOT NULL)""")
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
        if owner in self._execution_connections:
            return
        safe_owner = "".join(ch if ch.isalnum() or ch in ("-", "_") else "_" for ch in str(owner))
        db = sqlite3.connect(f"{self.path}.executor.{safe_owner}", timeout=0)
        try:
            db.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            db.close()
            raise AdmissionDenied("其他执行进程正在使用该任务执行锁") from exc
        self._execution_connections[owner] = db

    def unlock_executor(self, owner=None):
        if owner is None:
            for conn in self._execution_connections.values():
                conn.close()
            self._execution_connections.clear()
            return
        conn = self._execution_connections.pop(owner, None)
        if conn is not None:
            conn.close()

    def snapshot(self):
        with self.transaction() as db:
            row = dict(db.execute("SELECT * FROM risk_state").fetchone())
            res_rows = [
                dict(r)
                for r in db.execute(
                    "SELECT owner, parent_snipe_task_id, symbol, reserved_usd, updated_ts FROM task_reservations ORDER BY updated_ts"
                ).fetchall()
            ]
        row["policy"] = RiskPolicy.model_validate_json(row["policy"])
        row["reservations"] = res_rows
        total_res = _dedup_reserved_total(res_rows) if res_rows else Decimal(str(row["reserved_usd"] or "0"))
        row["total_reserved_usd"] = str(total_res)
        return row

    def has_owner(self, owner: str) -> bool:
        with self.transaction() as db:
            if db.execute("SELECT 1 FROM task_reservations WHERE owner=?", (owner,)).fetchone():
                return True
            row = db.execute("SELECT owner FROM risk_state").fetchone()
            return bool(row and row["owner"] == owner)

    def symbol_conflict(
        self, symbol: str, *, owner: str, parent_snipe_task_id: str | None = None
    ) -> str | None:
        sym = symbol.strip().upper()
        with self.transaction() as db:
            rows = db.execute("SELECT owner, parent_snipe_task_id, symbol FROM task_reservations").fetchall()
            if not rows:
                st = db.execute("SELECT owner FROM risk_state").fetchone()
                if st and st["owner"] and st["owner"] not in (owner, parent_snipe_task_id):
                    return "其他任务已预占账户资金"
                return None
            for r in rows:
                if _is_family_linked(
                    r["owner"],
                    r["parent_snipe_task_id"],
                    owner=owner,
                    parent_snipe_task_id=parent_snipe_task_id,
                ):
                    continue
                r_sym = str(r["symbol"] or "").strip().upper()
                if not sym or not r_sym:
                    return "其他任务已预占账户资金"
                if r_sym == sym:
                    return f"币种 {sym} 已被任务 {r['owner']} 预占"
            return None

    def other_reserved_usd(
        self, *, owner: str | None = None, parent_snipe_task_id: str | None = None
    ) -> Decimal:
        with self.transaction() as db:
            rows = db.execute("SELECT owner, parent_snipe_task_id, reserved_usd FROM task_reservations").fetchall()
            if not rows:
                st = db.execute("SELECT owner, reserved_usd FROM risk_state").fetchone()
                if (
                    st
                    and st["owner"]
                    and st["owner"] not in (owner, parent_snipe_task_id)
                    and st["reserved_usd"]
                ):
                    return Decimal(str(st["reserved_usd"]))
                return Decimal("0")
        filtered = [
            r
            for r in rows
            if not _is_family_linked(
                r["owner"],
                r["parent_snipe_task_id"],
                owner=owner,
                parent_snipe_task_id=parent_snipe_task_id,
            )
        ]
        return _dedup_reserved_total(filtered)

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

    def claim(
        self,
        owner,
        amount,
        revision,
        stamp,
        now,
        *,
        symbol: str = "",
        expected_other_reserved: Decimal | None = None,
        parent_snipe_task_id: str | None = None,
    ):
        sym = symbol.strip().upper()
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
            existing_rows = db.execute(
                "SELECT owner, parent_snipe_task_id, symbol, reserved_usd FROM task_reservations"
            ).fetchall()
            if not existing_rows and row["owner"] not in (None, owner):
                raise AdmissionDenied("其他任务已预占账户资金")
            if expected_other_reserved is not None:
                other = _dedup_reserved_total(r for r in existing_rows if not _is_family_linked(
                    r["owner"], r["parent_snipe_task_id"], owner=owner, parent_snipe_task_id=parent_snipe_task_id
                ))
                if other != expected_other_reserved:
                    raise AdmissionDenied("其他任务预占已变化，请按最新账户容量重算")
            for r in existing_rows:
                if _is_family_linked(
                    r["owner"],
                    r["parent_snipe_task_id"],
                    owner=owner,
                    parent_snipe_task_id=parent_snipe_task_id,
                ):
                    continue
                r_sym = str(r["symbol"] or "").strip().upper()
                if not sym or not r_sym:
                    raise AdmissionDenied("其他任务已预占账户资金")
                if r_sym == sym:
                    raise AdmissionDenied(f"币种 {sym} 已被任务 {r['owner']} 预占")
            db.execute(
                "INSERT OR REPLACE INTO task_reservations VALUES (?,?,?,?,?)",
                (owner, parent_snipe_task_id, sym, str(amount), now),
            )
            all_rows = db.execute(
                "SELECT owner, parent_snipe_task_id, reserved_usd FROM task_reservations ORDER BY updated_ts"
            ).fetchall()
            total_res = _dedup_reserved_total(all_rows)
            primary_owner = row["owner"] if row["owner"] in {r["owner"] for r in all_rows} else owner
            db.execute(
                "UPDATE risk_state SET owner=?, reserved_usd=?",
                (primary_owner, str(total_res)),
            )

    def release(self, owner, reconciled_ts):
        with self.transaction() as db:
            deleted = db.execute("DELETE FROM task_reservations WHERE owner=?", (owner,)).rowcount
            remaining = db.execute(
                "SELECT owner, parent_snipe_task_id, reserved_usd FROM task_reservations ORDER BY updated_ts"
            ).fetchall()
            if remaining:
                total_res = _dedup_reserved_total(remaining)
                db.execute(
                    """UPDATE risk_state SET owner=?, reserved_usd=?, released=?,
                           revision=revision+1""",
                    (remaining[0]["owner"], str(total_res), reconciled_ts),
                )
            elif deleted:
                db.execute(
                    """UPDATE risk_state SET owner=NULL, reserved_usd=NULL, released=?,
                           revision=revision+1""",
                    (reconciled_ts,),
                )
            else:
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
            has_res = db.execute("SELECT 1 FROM task_reservations").fetchone()
            if not state["reducing"] or state["revision"] != revision or state["owner"] or has_res:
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
