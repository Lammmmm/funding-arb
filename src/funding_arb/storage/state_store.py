"""Local SQLite persistence store for crash recovery and trade execution audit logs."""

from abc import ABC, abstractmethod
import asyncio
from decimal import Decimal
from pathlib import Path
import sqlite3

from funding_arb.core.enums import (
    InstrumentType,
    LegRole,
    LegType,
    OrderSide,
    TaskState,
    VenueId,
)
from funding_arb.core.types import FillEvent, OrderState, now_ms
from funding_arb.execution.accumulator import ExposureAccumulator


class BaseStateStore(ABC):
    """Persistence contract for task checkpoints, orders, and deduplicated fills."""

    @abstractmethod
    async def initialize(self) -> None:
        """Create tables (`tasks`, `orders`, `fills`) if not present."""

    @abstractmethod
    async def save_task_state(self, task_id: str, state: TaskState, metadata_json: str = "{}") -> None:
        """Upsert task FSM checkpoint."""

    @abstractmethod
    async def save_order(self, task_id: str, order: OrderState) -> None:
        """Upsert order lifecycle state."""

    @abstractmethod
    async def save_fill(self, task_id: str, fill: FillEvent) -> None:
        """Persist `FillEvent` idempotently keyed by `(venue, fill_id)`."""

    @abstractmethod
    async def load_task_fills(self, task_id: str) -> list[FillEvent]:
        """Replay historical fills on process restart to reconstruct exact `ExposureAccumulator`."""


class SqliteStateStore(BaseStateStore):
    """SQLite WAL-mode state store persisting task checkpoints, orders, and exact Decimal fills."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._conn: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()

    async def initialize(self) -> None:
        """Create parent directories, enable WAL mode, and initialize tables."""
        async with self._lock:
            self._ensure_open()
            assert self._conn is not None
            self._conn.executescript(
                """
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=NORMAL;
                PRAGMA busy_timeout=5000;

                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    state TEXT NOT NULL,
                    metadata_json TEXT NOT NULL DEFAULT '{}',
                    updated_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS orders (
                    task_id TEXT NOT NULL,
                    client_order_id TEXT NOT NULL,
                    exchange_order_id TEXT NOT NULL,
                    venue TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    inst_type TEXT NOT NULL,
                    side TEXT NOT NULL,
                    order_type TEXT NOT NULL,
                    price TEXT,
                    qty_base TEXT NOT NULL,
                    filled_qty_base TEXT NOT NULL,
                    avg_fill_price TEXT NOT NULL,
                    fee_paid TEXT NOT NULL,
                    fee_ccy TEXT NOT NULL,
                    status TEXT NOT NULL,
                    created_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL,
                    PRIMARY KEY (task_id, client_order_id)
                );

                CREATE TABLE IF NOT EXISTS fills (
                    venue TEXT NOT NULL,
                    fill_id TEXT NOT NULL,
                    task_id TEXT NOT NULL,
                    client_order_id TEXT NOT NULL,
                    exchange_order_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    inst_type TEXT NOT NULL,
                    leg_type TEXT NOT NULL,
                    leg_role TEXT NOT NULL,
                    side TEXT NOT NULL,
                    fill_price TEXT NOT NULL,
                    fill_qty_base TEXT NOT NULL,
                    fee TEXT NOT NULL,
                    fee_ccy TEXT NOT NULL,
                    is_maker INTEGER NOT NULL,
                    ts_ms INTEGER NOT NULL,
                    PRIMARY KEY (venue, fill_id)
                );

                CREATE INDEX IF NOT EXISTS idx_fills_task_ts
                    ON fills (task_id, ts_ms ASC);
                """
            )
            self._conn.commit()

    async def close(self) -> None:
        """Close the SQLite connection cleanly."""
        async with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def save_task_state(
        self, task_id: str, state: TaskState, metadata_json: str = "{}"
    ) -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO tasks (task_id, state, metadata_json, updated_ts_ms)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    state = excluded.state,
                    metadata_json = excluded.metadata_json,
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (task_id, state.value, metadata_json, now_ms()),
            )
            conn.commit()

    async def load_task_state(self, task_id: str) -> tuple[TaskState, str] | None:
        """Load the latest persisted FSM state & metadata JSON for `task_id`."""
        async with self._lock:
            conn = self._require_conn()
            row = conn.execute(
                "SELECT state, metadata_json FROM tasks WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            if row is None:
                return None
            return TaskState(row[0]), str(row[1])

    async def save_order(self, task_id: str, order: OrderState) -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO orders (
                    task_id, client_order_id, exchange_order_id, venue, symbol,
                    inst_type, side, order_type, price, qty_base, filled_qty_base,
                    avg_fill_price, fee_paid, fee_ccy, status, created_ts_ms, updated_ts_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id, client_order_id) DO UPDATE SET
                    exchange_order_id = excluded.exchange_order_id,
                    price = excluded.price,
                    qty_base = excluded.qty_base,
                    filled_qty_base = excluded.filled_qty_base,
                    avg_fill_price = excluded.avg_fill_price,
                    fee_paid = excluded.fee_paid,
                    fee_ccy = excluded.fee_ccy,
                    status = excluded.status,
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (
                    task_id,
                    order.client_order_id,
                    order.exchange_order_id,
                    order.venue.value,
                    order.symbol,
                    order.inst_type.value,
                    order.side.value,
                    order.order_type.value,
                    str(order.price) if order.price is not None else None,
                    str(order.qty_base),
                    str(order.filled_qty_base),
                    str(order.avg_fill_price),
                    str(order.fee_paid),
                    order.fee_ccy,
                    order.status.value,
                    order.created_ts_ms,
                    order.updated_ts_ms,
                ),
            )
            conn.commit()

    async def save_fill(self, task_id: str, fill: FillEvent) -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT OR IGNORE INTO fills (
                    venue, fill_id, task_id, client_order_id, exchange_order_id,
                    symbol, inst_type, leg_type, leg_role, side,
                    fill_price, fill_qty_base, fee, fee_ccy, is_maker, ts_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    fill.venue.value,
                    fill.fill_id,
                    task_id,
                    fill.client_order_id,
                    fill.exchange_order_id,
                    fill.symbol,
                    fill.inst_type.value,
                    fill.leg_type.value,
                    fill.leg_role.value,
                    fill.side.value,
                    str(fill.fill_price),
                    str(fill.fill_qty_base),
                    str(fill.fee),
                    fill.fee_ccy,
                    1 if fill.is_maker else 0,
                    fill.ts_ms,
                ),
            )
            conn.commit()

    async def load_task_fills(self, task_id: str) -> list[FillEvent]:
        async with self._lock:
            conn = self._require_conn()
            rows = conn.execute(
                """
                SELECT venue, fill_id, client_order_id, exchange_order_id, symbol,
                       inst_type, leg_type, leg_role, side, fill_price, fill_qty_base,
                       fee, fee_ccy, is_maker, ts_ms
                FROM fills
                WHERE task_id = ?
                ORDER BY ts_ms ASC, rowid ASC
                """,
                (task_id,),
            ).fetchall()

            return [
                FillEvent(
                    fill_id=str(r[1]),
                    client_order_id=str(r[2]),
                    exchange_order_id=str(r[3]),
                    venue=VenueId(r[0]),
                    symbol=str(r[4]),
                    inst_type=InstrumentType(r[5]),
                    leg_type=LegType(r[6]),
                    leg_role=LegRole(r[7]),
                    side=OrderSide(r[8]),
                    fill_price=Decimal(str(r[9])),
                    fill_qty_base=Decimal(str(r[10])),
                    fee=Decimal(str(r[11])),
                    fee_ccy=str(r[12]),
                    is_maker=bool(r[13]),
                    ts_ms=int(r[14]),
                )
                for r in rows
            ]

    async def replay_into_accumulator(
        self, task_id: str, accumulator: ExposureAccumulator
    ) -> int:
        """Load persisted fills for `task_id` and replay them into `accumulator`."""
        fills = await self.load_task_fills(task_id)
        replayed = 0
        for fill in fills:
            if accumulator.record_fill(fill):
                replayed += 1
        return replayed

    def _ensure_open(self) -> None:
        if self._conn is None:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)

    def _require_conn(self) -> sqlite3.Connection:
        self._ensure_open()
        assert self._conn is not None
        return self._conn
