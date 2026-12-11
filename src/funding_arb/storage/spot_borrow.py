"""Local checkpoints for independent Spot borrowing, including unresolved submissions."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from decimal import Decimal, localcontext
from pathlib import Path
import sqlite3
from typing import Literal

from funding_arb.core.types import now_ms

from pydantic import BaseModel, Field


Control = Literal["run", "pause", "stop"]
BorrowMode = Literal["spot", "margin_transfer"]
TERMINAL = frozenset({"completed", "stopped", "failed"})


class BorrowAttempt(BaseModel):
    qty: Decimal
    sent_ts_ms: int
    prior_events: list[tuple[int, Decimal, Decimal]] = Field(default_factory=list)
    transfer_client_id: str | None = None
    cash_before: Decimal | None = None
    debt_before: Decimal | None = None
    outcome_unknown: bool | None = None


class SpotBorrowTask(BaseModel):
    task_id: str
    account: str
    ccy: str
    target: Decimal
    created_ts_ms: int
    next_ts_ms: int
    mode: BorrowMode = "spot"
    control: Control = "run"
    status: str = "waiting"
    borrowed: Decimal = Decimal("0")
    attempts: int = 0
    poll_count: int = 0
    last_checked_ts_ms: int = 0
    last_success_ts_ms: int = 0
    available_qty: Decimal | None = None
    error_code: str | None = None
    error: str | None = None
    hourly_rate: Decimal | None = None
    rate_ts_ms: int = 0
    network_failures: int = 0
    disabled: bool = False
    min_qty: Decimal | None = None
    batch_cap: Decimal | None = None
    pending: BorrowAttempt | None = None
    ended_ts_ms: int | None = None

    @property
    def remaining(self) -> Decimal:
        with localcontext(prec=80):
            return max(Decimal("0"), self.target - self.borrowed)

    def snapshot(self, now: int) -> dict:
        status = self.status
        if status not in TERMINAL and self.pending is None and self.control == "pause":
            status = "paused"
        daily_rate = self.hourly_rate * 24 if self.hourly_rate is not None else None
        return {
            "task_id": self.task_id, "ccy": self.ccy, "status": status, "mode": self.mode,
            "target": str(self.target), "borrowed": str(self.borrowed), "remaining": str(self.remaining),
            "poll_count": self.poll_count, "last_checked_ts_ms": self.last_checked_ts_ms or None,
            "last_success_ts_ms": self.last_success_ts_ms or None,
            "available_qty": format(self.available_qty, "f") if self.available_qty is not None else None,
            "can_resume": self.remaining > 0 and status != "completed" and (
                self.control != "run" or status in TERMINAL
            ),
            "loop_active": self.control == "run" and status not in TERMINAL,
            "pending_confirmation": self.pending is not None,
            "attempts": self.attempts, "elapsed_sec": ((self.ended_ts_ms or now) - self.created_ts_ms) // 1000,
            "next_retry_ts_ms": self.next_ts_ms if status not in (TERMINAL | {"paused"}) else None,
            "error_code": self.error_code, "error": self.error, "control": self.control,
            "hourly_rate_pct": str(self.hourly_rate * 100) if self.hourly_rate is not None else None,
            "estimated_daily_cost": format(self.borrowed * daily_rate, "f") if daily_rate is not None else None,
            "estimated_daily_target_cost": format(self.target * daily_rate, "f") if daily_rate is not None else None,
            "rate_ts_ms": self.rate_ts_ms or None,
        }


class SpotBorrowStore:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS borrow_tasks (
                    id TEXT PRIMARY KEY, account TEXT NOT NULL, ccy TEXT NOT NULL,
                    status TEXT NOT NULL, control TEXT NOT NULL DEFAULT 'run',
                    payload TEXT NOT NULL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS active_borrow_currency ON borrow_tasks(account, ccy)
                    WHERE status NOT IN ('completed', 'stopped', 'failed');
                CREATE TABLE IF NOT EXISTS borrow_write_budget (
                    master TEXT PRIMARY KEY, until_ms INTEGER NOT NULL
                );
            """)

    def create(self, task: SpotBorrowTask) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            try:
                db.execute("INSERT INTO borrow_tasks VALUES (?, ?, ?, ?, ?, ?)", (
                    task.task_id, task.account, task.ccy, task.status, task.control, task.model_dump_json()
                ))
            except sqlite3.IntegrityError as exc:
                raise ValueError(f"{task.ccy} 已有借币任务或待确认请求") from exc

    def list(self, account: str | None = None, *, active_only: bool = False) -> list[SpotBorrowTask]:
        sql = "SELECT payload, control FROM borrow_tasks WHERE (? IS NULL OR account = ?)"
        if active_only:
            sql += " AND status NOT IN ('completed', 'stopped', 'failed')"
        with closing(sqlite3.connect(self.path)) as db:
            return [SpotBorrowTask.model_validate_json(payload).model_copy(update={"control": control})
                    for payload, control in db.execute(sql, (account, account))]

    def get(self, task_id: str) -> SpotBorrowTask:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT payload, control FROM borrow_tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            raise KeyError(task_id)
        return SpotBorrowTask.model_validate_json(row[0]).model_copy(update={"control": row[1]})

    def save(self, task: SpotBorrowTask, *, require_running: bool = False) -> bool:
        sql = "UPDATE borrow_tasks SET status = ?, payload = ? WHERE id = ?"
        if require_running:
            sql += " AND control = 'run'"
        with closing(sqlite3.connect(self.path)) as db, db:
            return db.execute(sql, (task.status, task.model_dump_json(), task.task_id)).rowcount == 1

    def control(self, task_id: str, account: str, action: Control, *, now: int | None = None) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT payload, control FROM borrow_tasks WHERE id = ? AND account = ?",
                (task_id, account),
            ).fetchone()
            if row is None:
                raise KeyError("借币任务不存在")
            task = SpotBorrowTask.model_validate_json(row[0])
            task.control = row[1]
            if action == "run":
                if task.status == "completed" or task.remaining <= 0:
                    raise KeyError("借币目标已达成")
                # Resume the same target/checkpoint; unresolved submissions must survive.
                task.ended_ts_ms = None
                task.next_ts_ms = now if now is not None else now_ms()
                if task.pending is None:
                    task.status = "waiting"
                    task.error_code = task.error = None
                else:
                    task.status = "reconciling"
            elif task.status in TERMINAL or task.control == "stop":
                raise KeyError("借币任务已结束")
            task.control = action
            try:
                db.execute(
                    "UPDATE borrow_tasks SET control = ?, status = ?, payload = ? WHERE id = ?",
                    (action, task.status, task.model_dump_json(), task_id),
                )
            except sqlite3.IntegrityError as exc:
                raise ValueError(f"{task.ccy} 已有其他借币任务或待确认请求，不能重复启动") from exc

    def pause_if_running(self, task: SpotBorrowTask) -> bool:
        with closing(sqlite3.connect(self.path)) as db, db:
            return db.execute(
                "UPDATE borrow_tasks SET control = 'pause' WHERE id = ? AND control = 'run'",
                (task.task_id,),
            ).rowcount == 1

    def write_until(self, master: str, until_ms: int | None = None) -> int:
        with closing(sqlite3.connect(self.path)) as db, db:
            if until_ms is not None:
                db.execute("REPLACE INTO borrow_write_budget VALUES (?, ?)", (master, until_ms))
                return until_ms
            row = db.execute("SELECT until_ms FROM borrow_write_budget WHERE master = ?", (master,)).fetchone()
            return row[0] if row else 0

    @contextmanager
    def worker(self) -> Iterator[bool]:
        # The worker lock is separate so pause/stop can be recorded during an API call.
        with closing(sqlite3.connect(self.path.with_suffix(".worker.sqlite3"), timeout=0)) as db:
            try:
                db.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if getattr(exc, "sqlite_errorcode", None) != sqlite3.SQLITE_BUSY:
                    raise
                yield False
            else:
                yield True
