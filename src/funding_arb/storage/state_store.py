"""Local SQLite persistence store for crash recovery and trade execution audit logs."""

from abc import ABC, abstractmethod
import asyncio
from decimal import Decimal
from pathlib import Path
import sqlite3

from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    InstrumentType,
    LegRole,
    LegType,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    TaskState,
    VenueId,
)
from funding_arb.core.types import (
    FillEvent,
    OrderState,
    PersistedOrderRecord,
    TaskRecord,
    now_ms,
)
from funding_arb.execution.accumulator import ExposureAccumulator


class BaseStateStore(ABC):
    """Persistence contract for task checkpoints, orders, and deduplicated fills."""

    @abstractmethod
    async def initialize(self) -> None:
        """Create tables (`tasks`, `orders`, `fills`) if not present."""

    @abstractmethod
    async def save_task_state(
        self, task_id: str, state: TaskState, metadata_json: str | None = None
    ) -> None:
        """Upsert task FSM checkpoint."""

    @abstractmethod
    async def save_order(self, task_id: str, order: OrderState) -> None:
        """Upsert order lifecycle state."""

    @abstractmethod
    async def save_fill(self, task_id: str, fill: FillEvent) -> None:
        """Persist `FillEvent` idempotently keyed by `(venue, inst_type, symbol, fill_id)`."""

    @abstractmethod
    async def load_task_fills(self, task_id: str) -> list[FillEvent]:
        """Replay historical fills on process restart to reconstruct exact `ExposureAccumulator`."""

    async def load_task_state(self, task_id: str) -> tuple[TaskState, str] | None:
        return None

    async def load_task_record(self, task_id: str) -> TaskRecord | None:
        return None

    async def save_task_baseline(
        self,
        task_id: str,
        *,
        venue: VenueId,
        spot_symbol: str,
        perp_symbol: str,
        direction: ArbDirection,
        action: ArbAction,
        maker_leg: LegType,
        baseline_spot_base: Decimal,
        baseline_perp_base: Decimal,
        captured_ts_ms: int | None = None,
    ) -> None:
        return None

    async def save_order_record(self, record: PersistedOrderRecord) -> None:
        await self.save_order(record.task_id, record.order)

    async def load_task_orders(self, task_id: str) -> list[PersistedOrderRecord]:
        return []

    async def save_task_config(
        self,
        task_id: str,
        config_json: str,
        *,
        state: TaskState = TaskState.IDLE,
        venue: VenueId | None = None,
        spot_symbol: str = "",
        perp_symbol: str = "",
        direction: ArbDirection | None = None,
        action: ArbAction | None = None,
        maker_leg: LegType | None = None,
        source_open_task_id: str | None = None,
    ) -> None:
        return None

    async def list_task_records(self, limit: int = 200) -> list[TaskRecord]:
        return []


class SqliteStateStore(BaseStateStore):
    """SQLite WAL-mode state store persisting task checkpoints, orders, and exact Decimal fills."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._conn: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()

    async def initialize(self) -> None:
        """Create parent directories, enable WAL mode, initialize tables, and migrate legacy DBs."""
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
                    updated_ts_ms INTEGER NOT NULL,
                    venue TEXT,
                    spot_symbol TEXT,
                    perp_symbol TEXT,
                    direction TEXT,
                    action TEXT,
                    maker_leg TEXT,
                    baseline_spot_base TEXT,
                    baseline_perp_base TEXT,
                    baseline_captured_ts_ms INTEGER,
                    config_json TEXT NOT NULL DEFAULT ''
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
                    leg_type TEXT NOT NULL DEFAULT '',
                    leg_role TEXT NOT NULL DEFAULT '',
                    purpose TEXT NOT NULL DEFAULT '',
                    submission_unknown INTEGER NOT NULL DEFAULT 0,
                    not_found_count INTEGER NOT NULL DEFAULT 0,
                    last_query_ts_ms INTEGER NOT NULL DEFAULT 0,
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
                    PRIMARY KEY (venue, inst_type, symbol, fill_id)
                );

                CREATE INDEX IF NOT EXISTS idx_fills_task_ts
                    ON fills (task_id, ts_ms ASC);
                """
            )
            self._migrate_schema(self._conn)
            self._conn.commit()

    def _migrate_schema(self, conn: sqlite3.Connection) -> None:
        """Idempotently migrate legacy schema columns and fills primary key without data loss."""
        task_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(tasks)").fetchall()
        }
        task_additions = [
            ("venue", "TEXT"),
            ("spot_symbol", "TEXT"),
            ("perp_symbol", "TEXT"),
            ("direction", "TEXT"),
            ("action", "TEXT"),
            ("maker_leg", "TEXT"),
            ("baseline_spot_base", "TEXT"),
            ("baseline_perp_base", "TEXT"),
            ("baseline_captured_ts_ms", "INTEGER"),
            ("config_json", "TEXT NOT NULL DEFAULT ''"),
            ("source_open_task_id", "TEXT"),
        ]
        for col_name, col_def in task_additions:
            if col_name not in task_cols:
                conn.execute(f"ALTER TABLE tasks ADD COLUMN {col_name} {col_def}")

        conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_source ON tasks (source_open_task_id)")
        order_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(orders)").fetchall()
        }
        order_additions = [
            ("leg_type", "TEXT NOT NULL DEFAULT ''"),
            ("leg_role", "TEXT NOT NULL DEFAULT ''"),
            ("purpose", "TEXT NOT NULL DEFAULT ''"),
            ("submission_unknown", "INTEGER NOT NULL DEFAULT 0"),
            ("not_found_count", "INTEGER NOT NULL DEFAULT 0"),
            ("last_query_ts_ms", "INTEGER NOT NULL DEFAULT 0"),
        ]
        for col_name, col_def in order_additions:
            if col_name not in order_cols:
                conn.execute(f"ALTER TABLE orders ADD COLUMN {col_name} {col_def}")

        fills_info = conn.execute("PRAGMA table_info(fills)").fetchall()
        pk_cols = [
            row[1]
            for row in sorted(
                (r for r in fills_info if int(r[5]) > 0),
                key=lambda r: int(r[5]),
            )
        ]
        desired_pk = ["venue", "inst_type", "symbol", "fill_id"]
        if pk_cols != desired_pk:
            conn.executescript(
                """
                DROP TABLE IF EXISTS fills_migrated;
                CREATE TABLE fills_migrated (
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
                    PRIMARY KEY (venue, inst_type, symbol, fill_id)
                );
                INSERT OR IGNORE INTO fills_migrated (
                    venue, fill_id, task_id, client_order_id, exchange_order_id,
                    symbol, inst_type, leg_type, leg_role, side,
                    fill_price, fill_qty_base, fee, fee_ccy, is_maker, ts_ms
                )
                SELECT
                    venue, fill_id, task_id, client_order_id, exchange_order_id,
                    symbol, inst_type, leg_type, leg_role, side,
                    fill_price, fill_qty_base, fee, fee_ccy, is_maker, ts_ms
                FROM fills
                ORDER BY rowid ASC;
                DROP TABLE fills;
                ALTER TABLE fills_migrated RENAME TO fills;
                CREATE INDEX IF NOT EXISTS idx_fills_task_ts
                    ON fills (task_id, ts_ms ASC);
                """
            )

    async def close(self) -> None:
        """Close the SQLite connection cleanly."""
        async with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    async def save_task_state(
        self, task_id: str, state: TaskState, metadata_json: str | None = None
    ) -> None:
        async with self._lock:
            conn = self._require_conn()
            insert_meta = metadata_json if metadata_json is not None else "{}"
            conn.execute(
                """
                INSERT INTO tasks (task_id, state, metadata_json, updated_ts_ms)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    state = excluded.state,
                    metadata_json = CASE
                        WHEN ? IS NOT NULL THEN excluded.metadata_json
                        ELSE tasks.metadata_json
                    END,
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (task_id, state.value, insert_meta, now_ms(), metadata_json),
            )
            conn.commit()

    async def save_task_baseline(
        self,
        task_id: str,
        *,
        venue: VenueId,
        spot_symbol: str,
        perp_symbol: str,
        direction: ArbDirection,
        action: ArbAction,
        maker_leg: LegType,
        baseline_spot_base: Decimal,
        baseline_perp_base: Decimal,
        captured_ts_ms: int | None = None,
    ) -> None:
        """Persist pre-trade task identity and write-once dual-leg baselines."""
        ts = captured_ts_ms if captured_ts_ms is not None else now_ms()
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO tasks (
                    task_id, state, metadata_json, updated_ts_ms,
                    venue, spot_symbol, perp_symbol, direction, action, maker_leg,
                    baseline_spot_base, baseline_perp_base, baseline_captured_ts_ms
                )
                VALUES (?, ?, '{}', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    venue = COALESCE(tasks.venue, excluded.venue),
                    spot_symbol = COALESCE(NULLIF(tasks.spot_symbol, ''), excluded.spot_symbol),
                    perp_symbol = COALESCE(NULLIF(tasks.perp_symbol, ''), excluded.perp_symbol),
                    direction = COALESCE(tasks.direction, excluded.direction),
                    action = COALESCE(tasks.action, excluded.action),
                    maker_leg = COALESCE(tasks.maker_leg, excluded.maker_leg),
                    baseline_spot_base = COALESCE(tasks.baseline_spot_base, excluded.baseline_spot_base),
                    baseline_perp_base = COALESCE(tasks.baseline_perp_base, excluded.baseline_perp_base),
                    baseline_captured_ts_ms = COALESCE(
                        tasks.baseline_captured_ts_ms, excluded.baseline_captured_ts_ms
                    ),
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (
                    task_id,
                    TaskState.PRE_CHECKING.value,
                    ts,
                    venue.value,
                    spot_symbol,
                    perp_symbol,
                    direction.value,
                    action.value,
                    maker_leg.value,
                    str(baseline_spot_base),
                    str(baseline_perp_base),
                    ts,
                ),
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

    async def load_task_record(self, task_id: str) -> TaskRecord | None:
        """Load full persisted task record including identity and pre-trade baseline."""
        async with self._lock:
            conn = self._require_conn()
            row = conn.execute(
                """
                SELECT task_id, state, metadata_json, updated_ts_ms,
                       venue, spot_symbol, perp_symbol, direction, action, maker_leg,
                       baseline_spot_base, baseline_perp_base, baseline_captured_ts_ms,
                       config_json, source_open_task_id
                FROM tasks
                WHERE task_id = ?
                """,
                (task_id,),
            ).fetchone()
            if row is None:
                return None
            return self._row_to_task_record(row)

    @staticmethod
    def _row_to_task_record(row: tuple[object, ...]) -> TaskRecord:
        return TaskRecord(
            task_id=str(row[0]),
            state=TaskState(row[1]),
            metadata_json=str(row[2] or "{}"),
            updated_ts_ms=int(row[3]),  # type: ignore[arg-type]
            venue=VenueId(row[4]) if row[4] else None,  # type: ignore[arg-type]
            spot_symbol=str(row[5] or ""),
            perp_symbol=str(row[6] or ""),
            direction=ArbDirection(row[7]) if row[7] else None,  # type: ignore[arg-type]
            action=ArbAction(row[8]) if row[8] else None,  # type: ignore[arg-type]
            maker_leg=LegType(row[9]) if row[9] else None,  # type: ignore[arg-type]
            baseline_spot_base=Decimal(str(row[10])) if row[10] is not None else None,
            baseline_perp_base=Decimal(str(row[11])) if row[11] is not None else None,
            baseline_captured_ts_ms=int(row[12]) if row[12] is not None else None,  # type: ignore[arg-type]
            config_json=str(row[13] or ""),
            source_open_task_id=str(row[14]) if len(row) > 14 and row[14] else None,
        )

    async def save_task_config(
        self,
        task_id: str,
        config_json: str,
        *,
        state: TaskState = TaskState.IDLE,
        venue: VenueId | None = None,
        spot_symbol: str = "",
        perp_symbol: str = "",
        direction: ArbDirection | None = None,
        action: ArbAction | None = None,
        maker_leg: LegType | None = None,
        source_open_task_id: str | None = None,
    ) -> None:
        """Persist serialized task configuration & identity without overwriting baselines or active state."""
        ts = now_ms()
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO tasks (
                    task_id, state, metadata_json, updated_ts_ms,
                    venue, spot_symbol, perp_symbol, direction, action, maker_leg,
                    config_json, source_open_task_id
                )
                VALUES (?, ?, '{}', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    venue = COALESCE(tasks.venue, excluded.venue),
                    spot_symbol = COALESCE(NULLIF(tasks.spot_symbol, ''), excluded.spot_symbol),
                    perp_symbol = COALESCE(NULLIF(tasks.perp_symbol, ''), excluded.perp_symbol),
                    direction = COALESCE(tasks.direction, excluded.direction),
                    action = COALESCE(tasks.action, excluded.action),
                    maker_leg = COALESCE(tasks.maker_leg, excluded.maker_leg),
                    config_json = CASE
                        WHEN excluded.config_json != '' THEN excluded.config_json
                        ELSE tasks.config_json
                    END,
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (
                    task_id,
                    state.value,
                    ts,
                    venue.value if venue is not None else None,
                    spot_symbol,
                    perp_symbol,
                    direction.value if direction is not None else None,
                    action.value if action is not None else None,
                    maker_leg.value if maker_leg is not None else None,
                    config_json,
                    source_open_task_id,
                ),
            )
            conn.commit()

    async def list_task_records(self, limit: int = 200) -> list[TaskRecord]:
        """List persisted task records ordered by most recently updated first."""
        async with self._lock:
            conn = self._require_conn()
            rows = conn.execute(
                """
                SELECT task_id, state, metadata_json, updated_ts_ms,
                       venue, spot_symbol, perp_symbol, direction, action, maker_leg,
                       baseline_spot_base, baseline_perp_base, baseline_captured_ts_ms,
                       config_json, source_open_task_id
                FROM tasks
                ORDER BY updated_ts_ms DESC, rowid DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [self._row_to_task_record(r) for r in rows]

    async def linked_close_task_ids(self, task_id: str) -> list[str]:
        async with self._lock:
            rows = self._require_conn().execute(
                "SELECT task_id FROM tasks WHERE source_open_task_id = ?", (task_id,)
            ).fetchall()
            return [row[0] for row in rows]

    async def has_newer_linked_execution(self, task_id: str) -> bool:
        """Older close targets can be stale after a sibling starts trading."""
        async with self._lock:
            row = self._require_conn().execute(
                """
                SELECT 1 FROM tasks old JOIN tasks newer
                  ON newer.source_open_task_id = old.source_open_task_id
                WHERE old.task_id = ? AND newer.rowid > old.rowid
                  AND (EXISTS (SELECT 1 FROM fills WHERE task_id = newer.task_id)
                       OR EXISTS (SELECT 1 FROM orders WHERE task_id = newer.task_id))
                LIMIT 1
                """, (task_id,)
            ).fetchone()
            return row is not None

    async def find_unsettled_task(
        self, spot_symbol: str, perp_symbol: str, *, excluding: str
    ) -> str | None:
        """Read the durable pair reservation, including live orders on halted tasks."""
        terminal_orders = tuple(status.value for status in OrderStatus if status.is_terminal)
        placeholders = ", ".join("?" for _ in terminal_orders)
        async with self._lock:
            row = self._require_conn().execute(
                f"""
                SELECT t.task_id FROM tasks AS t
                WHERE (t.spot_symbol = ? OR t.perp_symbol = ?) AND t.task_id != ?
                  AND (t.state NOT IN (?, ?) OR EXISTS (
                      SELECT 1 FROM orders AS o WHERE o.task_id = t.task_id
                        AND (o.submission_unknown != 0 OR o.status NOT IN ({placeholders}))
                  ))
                ORDER BY t.updated_ts_ms, t.task_id LIMIT 1
                """,
                (spot_symbol, perp_symbol, excluding, TaskState.COMPLETED.value,
                 TaskState.HALTED.value, *terminal_orders),
            ).fetchone()
            return str(row[0]) if row else None

    def _upsert_order_locked(
        self,
        conn: sqlite3.Connection,
        *,
        task_id: str,
        order: OrderState,
        leg_type: str | None = None,
        leg_role: str | None = None,
        purpose: str | None = None,
        submission_unknown: bool | None = None,
        not_found_count: int | None = None,
        last_query_ts_ms: int | None = None,
    ) -> None:
        existing = conn.execute(
            """
            SELECT exchange_order_id, filled_qty_base, avg_fill_price, fee_paid, fee_ccy,
                   status, created_ts_ms, leg_type, leg_role, purpose,
                   submission_unknown, not_found_count, last_query_ts_ms
            FROM orders
            WHERE task_id = ? AND client_order_id = ?
            """,
            (task_id, order.client_order_id),
        ).fetchone()

        eff_ex_id = order.exchange_order_id
        eff_filled = order.filled_qty_base
        eff_avg_px = order.avg_fill_price
        eff_fee = order.fee_paid
        eff_fee_ccy = order.fee_ccy
        eff_status = order.status
        eff_created_ts = order.created_ts_ms
        eff_leg_type = leg_type or ""
        eff_leg_role = leg_role or ""
        eff_purpose = purpose or ""
        eff_unknown = bool(submission_unknown) if submission_unknown is not None else False
        eff_nf_count = int(not_found_count) if not_found_count is not None else 0
        eff_last_query = int(last_query_ts_ms) if last_query_ts_ms is not None else 0

        if existing is not None:
            prev_ex_id = str(existing[0] or "")
            prev_filled = Decimal(str(existing[1] or "0"))
            prev_avg_px = Decimal(str(existing[2] or "0"))
            prev_fee = Decimal(str(existing[3] or "0"))
            prev_fee_ccy = str(existing[4] or "")
            prev_status = OrderStatus(str(existing[5]))
            prev_created = int(existing[6])

            if not eff_ex_id:
                eff_ex_id = prev_ex_id
            if prev_filled > eff_filled:
                eff_filled = prev_filled
                eff_avg_px = prev_avg_px
                eff_fee = prev_fee
                eff_fee_ccy = prev_fee_ccy
            if prev_status.is_terminal and not eff_status.is_terminal:
                eff_status = prev_status
            if prev_created < eff_created_ts:
                eff_created_ts = prev_created

            if leg_type is None:
                eff_leg_type = str(existing[7] or "")
            elif not eff_leg_type:
                eff_leg_type = str(existing[7] or "")
            if leg_role is None:
                eff_leg_role = str(existing[8] or "")
            elif not eff_leg_role:
                eff_leg_role = str(existing[8] or "")
            if purpose is None:
                eff_purpose = str(existing[9] or "")
            elif not eff_purpose:
                eff_purpose = str(existing[9] or "")
            if submission_unknown is None:
                eff_unknown = bool(existing[10])
            if not_found_count is None:
                eff_nf_count = int(existing[11] or 0)
            if last_query_ts_ms is None:
                eff_last_query = int(existing[12] or 0)

        conn.execute(
            """
            INSERT INTO orders (
                task_id, client_order_id, exchange_order_id, venue, symbol,
                inst_type, side, order_type, price, qty_base, filled_qty_base,
                avg_fill_price, fee_paid, fee_ccy, status, created_ts_ms, updated_ts_ms,
                leg_type, leg_role, purpose, submission_unknown, not_found_count, last_query_ts_ms
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(task_id, client_order_id) DO UPDATE SET
                exchange_order_id = excluded.exchange_order_id,
                price = excluded.price,
                qty_base = excluded.qty_base,
                filled_qty_base = excluded.filled_qty_base,
                avg_fill_price = excluded.avg_fill_price,
                fee_paid = excluded.fee_paid,
                fee_ccy = excluded.fee_ccy,
                status = excluded.status,
                created_ts_ms = excluded.created_ts_ms,
                updated_ts_ms = excluded.updated_ts_ms,
                leg_type = excluded.leg_type,
                leg_role = excluded.leg_role,
                purpose = excluded.purpose,
                submission_unknown = excluded.submission_unknown,
                not_found_count = excluded.not_found_count,
                last_query_ts_ms = excluded.last_query_ts_ms
            """,
            (
                task_id,
                order.client_order_id,
                eff_ex_id,
                order.venue.value,
                order.symbol,
                order.inst_type.value,
                order.side.value,
                order.order_type.value,
                str(order.price) if order.price is not None else None,
                str(order.qty_base),
                str(eff_filled),
                str(eff_avg_px),
                str(eff_fee),
                eff_fee_ccy,
                eff_status.value,
                eff_created_ts,
                order.updated_ts_ms,
                eff_leg_type,
                eff_leg_role,
                eff_purpose,
                1 if eff_unknown else 0,
                eff_nf_count,
                eff_last_query,
            ),
        )

    async def save_order(self, task_id: str, order: OrderState) -> None:
        async with self._lock:
            conn = self._require_conn()
            self._upsert_order_locked(conn, task_id=task_id, order=order)
            conn.commit()

    async def save_order_record(self, record: PersistedOrderRecord) -> None:
        """Persist full order intent, ownership, and unknown-submission metadata."""
        async with self._lock:
            conn = self._require_conn()
            self._upsert_order_locked(
                conn,
                task_id=record.task_id,
                order=record.order,
                leg_type=record.leg_type.value,
                leg_role=record.leg_role.value,
                purpose=record.purpose.value,
                submission_unknown=record.submission_unknown,
                not_found_count=record.not_found_count,
                last_query_ts_ms=record.last_query_ts_ms,
            )
            conn.commit()

    async def load_task_orders(self, task_id: str) -> list[PersistedOrderRecord]:
        """Load all persisted orders and ownership records for `task_id`."""
        async with self._lock:
            conn = self._require_conn()
            rows = conn.execute(
                """
                SELECT client_order_id, exchange_order_id, venue, symbol, inst_type,
                       side, order_type, price, qty_base, filled_qty_base,
                       avg_fill_price, fee_paid, fee_ccy, status,
                       created_ts_ms, updated_ts_ms,
                       leg_type, leg_role, purpose,
                       submission_unknown, not_found_count, last_query_ts_ms
                FROM orders
                WHERE task_id = ?
                ORDER BY created_ts_ms ASC, rowid ASC
                """,
                (task_id,),
            ).fetchall()

            records: list[PersistedOrderRecord] = []
            for r in rows:
                inst_type = InstrumentType(str(r[4]))
                ord_type = OrderType(str(r[6]))
                leg_type = (
                    LegType(str(r[16]))
                    if r[16]
                    else (LegType.PERP if inst_type == InstrumentType.PERP else LegType.SPOT)
                )
                leg_role = (
                    LegRole(str(r[17]))
                    if r[17]
                    else (
                        LegRole.MAKER
                        if ord_type in {OrderType.POST_ONLY, OrderType.LIMIT}
                        else LegRole.TAKER
                    )
                )
                purpose = (
                    OrderPurpose(str(r[18]))
                    if r[18]
                    else (
                        OrderPurpose.MAKER if leg_role == LegRole.MAKER else OrderPurpose.TAKER
                    )
                )
                order = OrderState(
                    client_order_id=str(r[0]),
                    exchange_order_id=str(r[1]),
                    venue=VenueId(str(r[2])),
                    symbol=str(r[3]),
                    inst_type=inst_type,
                    side=OrderSide(str(r[5])),
                    order_type=ord_type,
                    price=Decimal(str(r[7])) if r[7] is not None else None,
                    qty_base=Decimal(str(r[8])),
                    filled_qty_base=Decimal(str(r[9])),
                    avg_fill_price=Decimal(str(r[10])),
                    fee_paid=Decimal(str(r[11])),
                    fee_ccy=str(r[12]),
                    status=OrderStatus(str(r[13])),
                    created_ts_ms=int(r[14]),
                    updated_ts_ms=int(r[15]),
                )
                records.append(
                    PersistedOrderRecord(
                        task_id=task_id,
                        order=order,
                        leg_type=leg_type,
                        leg_role=leg_role,
                        purpose=purpose,
                        submission_unknown=bool(r[19]),
                        not_found_count=int(r[20] or 0),
                        last_query_ts_ms=int(r[21] or 0),
                    )
                )
            return records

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
        """Load persisted fills and provisional order snapshots and replay into `accumulator`."""
        fills = await self.load_task_fills(task_id)
        orders = await self.load_task_orders(task_id)
        order_purpose_map = {
            (rec.order.client_order_id, rec.order.inst_type, rec.order.symbol): rec.purpose
            for rec in orders
        }
        replayed = 0
        for fill in fills:
            purpose = order_purpose_map.get(
                (fill.client_order_id, fill.inst_type, fill.symbol)
            )
            if purpose == OrderPurpose.UNWIND and hasattr(accumulator, "record_unwind_fill"):
                recorded = accumulator.record_unwind_fill(fill)
            else:
                recorded = accumulator.record_fill(fill)
            if recorded:
                replayed += 1

        if hasattr(accumulator, "apply_order_snapshot"):
            for rec in orders:
                if rec.order.filled_qty_base > Decimal("0"):
                    accumulator.apply_order_snapshot(
                        rec.order,
                        leg_type=rec.leg_type,
                        leg_role=rec.leg_role,
                        purpose=rec.purpose,
                    )
        return replayed

    def _ensure_open(self) -> None:
        if self._conn is None:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)

    def _require_conn(self) -> sqlite3.Connection:
        self._ensure_open()
        assert self._conn is not None
        return self._conn
