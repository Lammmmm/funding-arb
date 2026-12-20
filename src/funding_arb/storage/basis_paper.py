"""Paper monitoring snapshots and idempotent signals, isolated from trading storage."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from funding_arb.core.types import now_ms


def save_snapshot(
    path: Path, rows: list[dict], error: str = "", *, review: dict | None = None
) -> None:
    """One paper exit per position lifetime, even across restarts and signal flicker."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS snapshot(id INTEGER PRIMARY KEY, payload TEXT)")
        db.execute(
            "CREATE TABLE IF NOT EXISTS signals(cycle TEXT PRIMARY KEY, ts INTEGER, payload TEXT)"
        )
        for row in rows:
            if row.get("signal"):
                db.execute(
                    "INSERT OR IGNORE INTO signals VALUES(?,?,?)",
                    (row["cycle"], row["quote_ms"], json.dumps(row, default=str)),
                )
            hit = db.execute("SELECT ts FROM signals WHERE cycle=?", (row["cycle"],)).fetchone()
            row["first_signal_ms"] = hit[0] if hit else None
        payload = {"mode": "paper", "ts_ms": now_ms(), "rows": rows, "error": error}
        if review is not None:
            payload["review"] = review
        db.execute(
            "INSERT OR REPLACE INTO snapshot VALUES(1,?)", (json.dumps(payload, default=str),)
        )


def snapshot_path(state: Path) -> Path:
    return state.parent / "basis-paper" / state.name


def read_snapshot(path: Path) -> dict:
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            data = json.loads(db.execute("SELECT payload FROM snapshot WHERE id=1").fetchone()[0])
            data["recent"] = [
                json.loads(r[0])
                for r in db.execute("SELECT payload FROM signals ORDER BY ts DESC LIMIT 10")
            ]
        if 0 <= now_ms() - data["ts_ms"] < 45_000:
            return data
        error = "模拟监控数据已过期"
    except (sqlite3.Error, TypeError, ValueError):
        error = "未收到模拟监控快照"
    return {"mode": "paper", "error": error, "rows": [], "recent": []}
