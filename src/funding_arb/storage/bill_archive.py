"""Permanent local copy of OKX account bills. The exchange itself keeps about three months."""

from collections.abc import Iterable
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from typing import Any


def bill_coin(row: dict[str, Any]) -> str:
    """The coin a bill belongs to: the traded coin, not the settlement currency."""
    return (str(row.get("instId") or "").split("-")[0] or str(row.get("ccy") or "")).upper()


class BillArchive:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS bills (
                    account TEXT NOT NULL, bill_id TEXT NOT NULL, ts INTEGER NOT NULL,
                    coin TEXT NOT NULL, payload TEXT NOT NULL,
                    PRIMARY KEY (account, bill_id)
                );
                CREATE INDEX IF NOT EXISTS bills_by_coin ON bills(account, coin, ts);
                CREATE INDEX IF NOT EXISTS bills_by_time ON bills(account, ts);
                CREATE TABLE IF NOT EXISTS contract_values (
                    symbol TEXT PRIMARY KEY, value TEXT NOT NULL
                );
            """)

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path, timeout=10)

    def add(self, account: str, rows: Iterable[dict[str, Any]]) -> int:
        """All or nothing, so an interrupted read can never leave a hole in the middle."""
        with closing(self._connect()) as db, db:
            before = db.total_changes
            db.executemany(
                "INSERT OR IGNORE INTO bills VALUES (?, ?, ?, ?, ?)",
                (
                    (account, str(r["billId"]), int(r["ts"]), bill_coin(r),
                     json.dumps(r, separators=(",", ":")))
                    for r in rows
                ),
            )
            return db.total_changes - before

    def span(self, account: str) -> tuple[int, int] | None:
        with closing(self._connect()) as db:
            low, high = db.execute(
                "SELECT MIN(ts), MAX(ts) FROM bills WHERE account = ?", (account,)
            ).fetchone()
        return None if low is None else (low, high)

    def accounts(self) -> list[str]:
        with closing(self._connect()) as db:
            return [a for (a,) in db.execute("SELECT DISTINCT account FROM bills")]

    def counts(self, account: str) -> dict[str, int]:
        with closing(self._connect()) as db:
            return dict(db.execute(
                "SELECT coin, COUNT(*) FROM bills WHERE account = ? GROUP BY coin", (account,)
            ))

    def rows(self, account: str, coin: str) -> list[dict[str, Any]]:
        """Oldest first; bill ids grow with time and break ties inside one millisecond."""
        with closing(self._connect()) as db:
            found = db.execute(
                "SELECT payload FROM bills WHERE account = ? AND coin = ?"
                " ORDER BY ts, LENGTH(bill_id), bill_id",
                (account, coin),
            ).fetchall()
        return [json.loads(payload) for (payload,) in found]

    def since(self, account: str, ts: int) -> dict[str, list[dict[str, Any]]]:
        """Every coin's bills from `ts` on, oldest first."""
        with closing(self._connect()) as db:
            found = db.execute(
                "SELECT coin, payload FROM bills WHERE account = ? AND ts >= ?"
                " ORDER BY ts, LENGTH(bill_id), bill_id",
                (account, ts),
            ).fetchall()
        out: dict[str, list[dict[str, Any]]] = {}
        for coin, payload in found:
            out.setdefault(coin, []).append(json.loads(payload))
        return out

    def contract_values(self) -> dict[str, str]:
        with closing(self._connect()) as db:
            return dict(db.execute("SELECT symbol, value FROM contract_values"))

    def save_contract_value(self, symbol: str, value: str) -> None:
        with closing(self._connect()) as db, db:
            db.execute("INSERT OR REPLACE INTO contract_values VALUES (?, ?)", (symbol, value))
