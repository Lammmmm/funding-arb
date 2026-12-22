"""Local SQLite persistence store for crash recovery and trade execution audit logs."""

from abc import ABC, abstractmethod
import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from decimal import Decimal
import json
from pathlib import Path
import sqlite3
from typing import TYPE_CHECKING

from funding_arb.core.enums import (
    ArbAction,
    ArbDirection,
    Environment,
    InstrumentType,
    LegRole,
    LegType,
    OrderPurpose,
    OrderSide,
    OrderStatus,
    OrderType,
    SnipeTaskState,
    TaskState,
    VenueId,
)
from funding_arb.core.types import (
    FillEvent,
    HedgeLatencySample,
    OrderState,
    PersistedOrderRecord,
    SnipeChildBatchRecord,
    SnipeTaskRecord,
    TaskRecord,
    now_ms,
)

if TYPE_CHECKING:
    from funding_arb.execution.accumulator import ExposureAccumulator


@dataclass(slots=True)
class PremiumCloseWatchRecord:
    """Durable Stage-1 preset premium close monitor record."""

    watch_id: str
    venue: VenueId
    env: Environment
    spot_symbol: str
    perp_symbol: str
    direction: ArbDirection
    close_premium_pct: Decimal
    auto_cleanup: bool = False
    notional_usdt: Decimal | None = None
    status: str = "watching"  # "watching" | "triggered" | "cancelled"
    triggered_task_id: str | None = None
    stop_reason: str = ""
    created_ts_ms: int = 0
    updated_ts_ms: int = 0
    triggered_ts_ms: int | None = None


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
        parent_snipe_task_id: str | None = None,
    ) -> None:
        return None

    async def list_task_records(self, limit: int = 200) -> list[TaskRecord]:
        return []


class SqliteStateStore(BaseStateStore):
    """SQLite WAL-mode state store persisting task checkpoints, orders, and exact Decimal fills."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._conn: sqlite3.Connection | None = None
        self._read_only = False
        self._snapshot_generation = 0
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
                    config_json TEXT NOT NULL DEFAULT '',
                    source_open_task_id TEXT,
                    parent_snipe_task_id TEXT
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

                CREATE TABLE IF NOT EXISTS snipe_tasks (
                    task_id TEXT PRIMARY KEY,
                    ccy TEXT NOT NULL,
                    spot_symbol TEXT NOT NULL,
                    perp_symbol TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    state TEXT NOT NULL,
                    target_notional_usdt TEXT NOT NULL,
                    completed_notional_usdt TEXT NOT NULL DEFAULT '0',
                    remaining_notional_usdt TEXT NOT NULL,
                    single_exec_max_usdt TEXT NOT NULL,
                    min_conservative_apr_pct TEXT NOT NULL,
                    priority_score TEXT NOT NULL DEFAULT '0',
                    query_count INTEGER NOT NULL DEFAULT 0,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    success_count INTEGER NOT NULL DEFAULT 0,
                    last_borrow_avail_base TEXT,
                    last_borrow_avail_usdt TEXT,
                    last_conservative_apr_pct TEXT,
                    last_success_ts_ms INTEGER,
                    last_failure_reason TEXT NOT NULL DEFAULT '',
                    created_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL,
                    next_poll_ts_ms INTEGER NOT NULL,
                    poll_interval_sec REAL NOT NULL DEFAULT 30.0,
                    is_high_priority INTEGER NOT NULL DEFAULT 0,
                    auto_execute_authorized INTEGER NOT NULL DEFAULT 0,
                    reserved_margin_usdt TEXT NOT NULL DEFAULT '0',
                    last_execution_task_id TEXT,
                    metadata_json TEXT NOT NULL DEFAULT '{}',
                    active_execution_task_id TEXT,
                    completed_base_qty TEXT NOT NULL DEFAULT '0',
                    unhedged_exposure_base TEXT NOT NULL DEFAULT '0',
                    state_version INTEGER NOT NULL DEFAULT 0
                );

                CREATE INDEX IF NOT EXISTS idx_snipe_tasks_ccy_state
                    ON snipe_tasks (ccy, state);

                CREATE TABLE IF NOT EXISTS snipe_child_batches (
                    exec_task_id TEXT PRIMARY KEY,
                    snipe_task_id TEXT NOT NULL,
                    ccy TEXT NOT NULL,
                    spot_symbol TEXT NOT NULL,
                    perp_symbol TEXT NOT NULL,
                    planned_notional_usdt TEXT NOT NULL,
                    reserved_usdt TEXT NOT NULL,
                    status TEXT NOT NULL,
                    baseline_spot_base TEXT,
                    baseline_perp_base TEXT,
                    baseline_liab_base TEXT,
                    hedged_base_qty TEXT NOT NULL DEFAULT '0',
                    hedged_notional_usdt TEXT NOT NULL DEFAULT '0',
                    unhedged_base_qty TEXT NOT NULL DEFAULT '0',
                    error_reason TEXT NOT NULL DEFAULT '',
                    created_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL,
                    settled_ts_ms INTEGER
                );

                CREATE INDEX IF NOT EXISTS idx_snipe_child_parent
                    ON snipe_child_batches (snipe_task_id, created_ts_ms DESC);

                CREATE TABLE IF NOT EXISTS borrow_observations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ccy TEXT NOT NULL,
                    spot_symbol TEXT NOT NULL,
                    status TEXT NOT NULL,
                    avail_base TEXT,
                    avail_usdt TEXT,
                    borrow_apr_pct TEXT,
                    rate_confirmed INTEGER NOT NULL DEFAULT 0,
                    conservative_apr_pct TEXT,
                    ts_ms INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_borrow_obs_ccy_ts
                    ON borrow_observations (ccy, ts_ms ASC);

                CREATE TABLE IF NOT EXISTS borrow_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ccy TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    amount_base TEXT,
                    amount_usdt TEXT,
                    detail TEXT NOT NULL DEFAULT '',
                    ts_ms INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_borrow_events_ccy_ts
                    ON borrow_events (ccy, ts_ms ASC);

                CREATE TABLE IF NOT EXISTS global_risk_config (
                    config_key TEXT PRIMARY KEY,
                    config_json TEXT NOT NULL,
                    updated_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS close_audits (
                    task_id TEXT PRIMARY KEY,
                    scope TEXT NOT NULL,
                    allocations_json TEXT NOT NULL DEFAULT '{}',
                    result_json TEXT NOT NULL DEFAULT '{"status":"pending"}',
                    updated_ts_ms INTEGER NOT NULL
                );

                CREATE TABLE IF NOT EXISTS hedge_metrics (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    maker_fill_ts_ms INTEGER NOT NULL,
                    taker_submit_ts_ms INTEGER NOT NULL,
                    taker_done_ts_ms INTEGER,
                    submit_latency_ms INTEGER NOT NULL,
                    total_latency_ms INTEGER,
                    slippage_bps TEXT NOT NULL,
                    unhedged_usdt TEXT NOT NULL,
                    succeeded INTEGER NOT NULL,
                    timed_out INTEGER NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_hedge_metrics_ts
                    ON hedge_metrics (taker_submit_ts_ms DESC);

                CREATE TABLE IF NOT EXISTS premium_close_watches (
                    watch_id TEXT PRIMARY KEY,
                    venue TEXT NOT NULL,
                    env TEXT NOT NULL,
                    spot_symbol TEXT NOT NULL,
                    perp_symbol TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    close_premium_pct TEXT NOT NULL,
                    auto_cleanup INTEGER NOT NULL DEFAULT 0,
                    notional_usdt TEXT,
                    status TEXT NOT NULL DEFAULT 'watching',
                    triggered_task_id TEXT,
                    stop_reason TEXT NOT NULL DEFAULT '',
                    created_ts_ms INTEGER NOT NULL,
                    updated_ts_ms INTEGER NOT NULL,
                    triggered_ts_ms INTEGER
                );

                CREATE INDEX IF NOT EXISTS idx_pcw_venue_env_status
                    ON premium_close_watches (venue, env, status, updated_ts_ms DESC);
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
            ("parent_snipe_task_id", "TEXT"),
        ]
        for col_name, col_def in task_additions:
            if col_name not in task_cols:
                conn.execute(f"ALTER TABLE tasks ADD COLUMN {col_name} {col_def}")

        conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_source ON tasks (source_open_task_id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_tasks_parent_snipe ON tasks (parent_snipe_task_id)")

        snipe_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(snipe_tasks)").fetchall()
        }
        snipe_additions = [
            ("active_execution_task_id", "TEXT"),
            ("completed_base_qty", "TEXT NOT NULL DEFAULT '0'"),
            ("unhedged_exposure_base", "TEXT NOT NULL DEFAULT '0'"),
            ("state_version", "INTEGER NOT NULL DEFAULT 0"),
        ]
        for col_name, col_def in snipe_additions:
            if col_name not in snipe_cols:
                conn.execute(f"ALTER TABLE snipe_tasks ADD COLUMN {col_name} {col_def}")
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

    async def correct_incomplete_completion(self, task_id: str, metadata_json: str) -> bool:
        """Correct legacy terminal labels without changing trade history or task chronology."""
        async with self._lock:
            conn = self._require_conn()
            changed = conn.execute(
                "UPDATE tasks SET state=?, metadata_json=? WHERE task_id=? AND state=?",
                (TaskState.HALTED.value, metadata_json, task_id, TaskState.COMPLETED.value),
            )
            conn.commit()
            return changed.rowcount > 0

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
                       config_json, source_open_task_id, parent_snipe_task_id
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
            parent_snipe_task_id=str(row[15]) if len(row) > 15 and row[15] else None,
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
        parent_snipe_task_id: str | None = None,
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
                    config_json, source_open_task_id, parent_snipe_task_id
                )
                VALUES (?, ?, '{}', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    venue = COALESCE(tasks.venue, excluded.venue),
                    spot_symbol = COALESCE(NULLIF(tasks.spot_symbol, ''), excluded.spot_symbol),
                    perp_symbol = COALESCE(NULLIF(tasks.perp_symbol, ''), excluded.perp_symbol),
                    direction = COALESCE(tasks.direction, excluded.direction),
                    action = COALESCE(tasks.action, excluded.action),
                    maker_leg = COALESCE(tasks.maker_leg, excluded.maker_leg),
                    parent_snipe_task_id = COALESCE(tasks.parent_snipe_task_id, excluded.parent_snipe_task_id),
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
                    parent_snipe_task_id,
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
                       config_json, source_open_task_id, parent_snipe_task_id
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

    async def save_close_audit(
        self, task_id: str, *, scope: str, allocations: dict[str, str],
        result: dict[str, object] | None = None,
    ) -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                "INSERT INTO close_audits VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(task_id) DO UPDATE SET result_json=excluded.result_json, "
                "updated_ts_ms=excluded.updated_ts_ms",
                (task_id, scope, json.dumps(allocations),
                 json.dumps(result or {"status": "pending"}, ensure_ascii=False), now_ms()),
            )
            conn.commit()

    async def load_close_audit(self, task_id: str) -> dict[str, object] | None:
        async with self._lock:
            row = self._require_conn().execute(
                "SELECT scope, allocations_json, result_json FROM close_audits WHERE task_id=?",
                (task_id,),
            ).fetchone()
            return {"scope": row[0], "allocations": json.loads(row[1]),
                    **json.loads(row[2])} if row else None

    async def portfolio_close_allocations(self, open_id: str) -> list[tuple[str, Decimal]]:
        async with self._lock:
            rows = self._require_conn().execute(
                "SELECT task_id, allocations_json FROM close_audits WHERE scope='portfolio'"
            ).fetchall()
            return [(tid, Decimal(a[open_id])) for tid, raw in rows
                    if open_id in (a := json.loads(raw))]

    async def pending_close_audit_ids(self) -> list[str]:
        async with self._lock:
            rows = self._require_conn().execute("SELECT task_id, result_json FROM close_audits").fetchall()
            return [tid for tid, raw in rows if json.loads(raw).get("status") == "pending"]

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

    async def snapshot_revision(self) -> tuple[int, int, int]:
        """Invalidate display snapshots on both local and external SQLite writes."""
        async with self._lock:
            conn = self._require_conn()
            return (self._snapshot_generation, conn.total_changes,
                    int(conn.execute("PRAGMA data_version").fetchone()[0]))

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
        self, task_id: str, accumulator: "ExposureAccumulator"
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

    async def upsert_snipe_task(self, rec: SnipeTaskRecord) -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO snipe_tasks (
                    task_id, ccy, spot_symbol, perp_symbol, direction, state,
                    target_notional_usdt, completed_notional_usdt, remaining_notional_usdt,
                    single_exec_max_usdt, min_conservative_apr_pct, priority_score,
                    query_count, attempt_count, success_count,
                    last_borrow_avail_base, last_borrow_avail_usdt, last_conservative_apr_pct,
                    last_success_ts_ms, last_failure_reason,
                    created_ts_ms, updated_ts_ms, next_poll_ts_ms,
                    poll_interval_sec, is_high_priority, auto_execute_authorized,
                    reserved_margin_usdt, last_execution_task_id, metadata_json,
                    active_execution_task_id, completed_base_qty, unhedged_exposure_base, state_version
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(task_id) DO UPDATE SET
                    state = excluded.state,
                    target_notional_usdt = excluded.target_notional_usdt,
                    completed_notional_usdt = excluded.completed_notional_usdt,
                    remaining_notional_usdt = excluded.remaining_notional_usdt,
                    single_exec_max_usdt = excluded.single_exec_max_usdt,
                    min_conservative_apr_pct = excluded.min_conservative_apr_pct,
                    priority_score = excluded.priority_score,
                    query_count = excluded.query_count,
                    attempt_count = excluded.attempt_count,
                    success_count = excluded.success_count,
                    last_borrow_avail_base = excluded.last_borrow_avail_base,
                    last_borrow_avail_usdt = excluded.last_borrow_avail_usdt,
                    last_conservative_apr_pct = excluded.last_conservative_apr_pct,
                    last_success_ts_ms = excluded.last_success_ts_ms,
                    last_failure_reason = excluded.last_failure_reason,
                    updated_ts_ms = excluded.updated_ts_ms,
                    next_poll_ts_ms = excluded.next_poll_ts_ms,
                    poll_interval_sec = excluded.poll_interval_sec,
                    is_high_priority = excluded.is_high_priority,
                    auto_execute_authorized = excluded.auto_execute_authorized,
                    reserved_margin_usdt = excluded.reserved_margin_usdt,
                    last_execution_task_id = excluded.last_execution_task_id,
                    metadata_json = excluded.metadata_json,
                    active_execution_task_id = excluded.active_execution_task_id,
                    completed_base_qty = excluded.completed_base_qty,
                    unhedged_exposure_base = excluded.unhedged_exposure_base,
                    state_version = excluded.state_version
                """,
                (
                    rec.task_id,
                    rec.ccy.upper(),
                    rec.spot_symbol.upper(),
                    rec.perp_symbol.upper(),
                    rec.direction.value,
                    rec.state.value,
                    str(rec.target_notional_usdt),
                    str(rec.completed_notional_usdt),
                    str(rec.remaining_notional_usdt),
                    str(rec.single_exec_max_usdt),
                    str(rec.min_conservative_apr_pct),
                    str(rec.priority_score),
                    rec.query_count,
                    rec.attempt_count,
                    rec.success_count,
                    str(rec.last_borrow_avail_base) if rec.last_borrow_avail_base is not None else None,
                    str(rec.last_borrow_avail_usdt) if rec.last_borrow_avail_usdt is not None else None,
                    str(rec.last_conservative_apr_pct) if rec.last_conservative_apr_pct is not None else None,
                    rec.last_success_ts_ms,
                    rec.last_failure_reason,
                    rec.created_ts_ms,
                    rec.updated_ts_ms,
                    rec.next_poll_ts_ms,
                    float(rec.poll_interval_sec),
                    1 if rec.is_high_priority else 0,
                    1 if rec.auto_execute_authorized else 0,
                    str(rec.reserved_margin_usdt),
                    rec.last_execution_task_id,
                    rec.metadata_json,
                    rec.active_execution_task_id,
                    str(rec.completed_base_qty),
                    str(rec.unhedged_exposure_base),
                    int(rec.state_version),
                ),
            )
            conn.commit()

    @staticmethod
    def _row_to_snipe_task(r: tuple) -> SnipeTaskRecord:
        return SnipeTaskRecord(
            task_id=str(r[0]),
            ccy=str(r[1]),
            spot_symbol=str(r[2]),
            perp_symbol=str(r[3]),
            direction=ArbDirection(str(r[4])),
            state=SnipeTaskState(str(r[5])),
            target_notional_usdt=Decimal(str(r[6])),
            completed_notional_usdt=Decimal(str(r[7])),
            remaining_notional_usdt=Decimal(str(r[8])),
            single_exec_max_usdt=Decimal(str(r[9])),
            min_conservative_apr_pct=Decimal(str(r[10])),
            priority_score=Decimal(str(r[11])),
            query_count=int(r[12]),
            attempt_count=int(r[13]),
            success_count=int(r[14]),
            last_borrow_avail_base=Decimal(str(r[15])) if r[15] not in (None, "") else None,
            last_borrow_avail_usdt=Decimal(str(r[16])) if r[16] not in (None, "") else None,
            last_conservative_apr_pct=Decimal(str(r[17])) if r[17] not in (None, "") else None,
            last_success_ts_ms=int(r[18]) if r[18] is not None else None,
            last_failure_reason=str(r[19] or ""),
            created_ts_ms=int(r[20]),
            updated_ts_ms=int(r[21]),
            next_poll_ts_ms=int(r[22]),
            poll_interval_sec=float(r[23]),
            is_high_priority=bool(r[24]),
            auto_execute_authorized=bool(r[25]),
            reserved_margin_usdt=Decimal(str(r[26] or "0")),
            last_execution_task_id=str(r[27]) if r[27] is not None else None,
            metadata_json=str(r[28] or "{}"),
            active_execution_task_id=str(r[29]) if len(r) > 29 and r[29] is not None else None,
            completed_base_qty=Decimal(str(r[30] or "0")) if len(r) > 30 else Decimal("0"),
            unhedged_exposure_base=Decimal(str(r[31] or "0")) if len(r) > 31 else Decimal("0"),
            state_version=int(r[32] or 0) if len(r) > 32 else 0,
        )

    async def load_snipe_task(self, task_id: str) -> SnipeTaskRecord | None:
        async with self._lock:
            conn = self._require_conn()
            row = conn.execute(
                """
                SELECT task_id, ccy, spot_symbol, perp_symbol, direction, state,
                       target_notional_usdt, completed_notional_usdt, remaining_notional_usdt,
                       single_exec_max_usdt, min_conservative_apr_pct, priority_score,
                       query_count, attempt_count, success_count,
                       last_borrow_avail_base, last_borrow_avail_usdt, last_conservative_apr_pct,
                       last_success_ts_ms, last_failure_reason,
                       created_ts_ms, updated_ts_ms, next_poll_ts_ms,
                       poll_interval_sec, is_high_priority, auto_execute_authorized,
                       reserved_margin_usdt, last_execution_task_id, metadata_json,
                       active_execution_task_id, completed_base_qty, unhedged_exposure_base, state_version
                FROM snipe_tasks
                WHERE task_id = ?
                """,
                (task_id,),
            ).fetchone()
            return self._row_to_snipe_task(row) if row is not None else None

    async def list_snipe_tasks(self, limit: int = 200) -> list[SnipeTaskRecord]:
        async with self._lock:
            conn = self._require_conn()
            rows = conn.execute(
                """
                SELECT task_id, ccy, spot_symbol, perp_symbol, direction, state,
                       target_notional_usdt, completed_notional_usdt, remaining_notional_usdt,
                       single_exec_max_usdt, min_conservative_apr_pct, priority_score,
                       query_count, attempt_count, success_count,
                       last_borrow_avail_base, last_borrow_avail_usdt, last_conservative_apr_pct,
                       last_success_ts_ms, last_failure_reason,
                       created_ts_ms, updated_ts_ms, next_poll_ts_ms,
                       poll_interval_sec, is_high_priority, auto_execute_authorized,
                       reserved_margin_usdt, last_execution_task_id, metadata_json,
                       active_execution_task_id, completed_base_qty, unhedged_exposure_base, state_version
                FROM snipe_tasks
                ORDER BY updated_ts_ms DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [self._row_to_snipe_task(r) for r in rows]

    async def upsert_snipe_child_batch(self, batch: SnipeChildBatchRecord) -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO snipe_child_batches (
                    exec_task_id, snipe_task_id, ccy, spot_symbol, perp_symbol,
                    planned_notional_usdt, reserved_usdt, status,
                    baseline_spot_base, baseline_perp_base, baseline_liab_base,
                    hedged_base_qty, hedged_notional_usdt, unhedged_base_qty,
                    error_reason, created_ts_ms, updated_ts_ms, settled_ts_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(exec_task_id) DO UPDATE SET
                    reserved_usdt = excluded.reserved_usdt,
                    status = excluded.status,
                    baseline_spot_base = COALESCE(snipe_child_batches.baseline_spot_base, excluded.baseline_spot_base),
                    baseline_perp_base = COALESCE(snipe_child_batches.baseline_perp_base, excluded.baseline_perp_base),
                    baseline_liab_base = COALESCE(snipe_child_batches.baseline_liab_base, excluded.baseline_liab_base),
                    hedged_base_qty = excluded.hedged_base_qty,
                    hedged_notional_usdt = excluded.hedged_notional_usdt,
                    unhedged_base_qty = excluded.unhedged_base_qty,
                    error_reason = excluded.error_reason,
                    updated_ts_ms = excluded.updated_ts_ms,
                    settled_ts_ms = excluded.settled_ts_ms
                """,
                (
                    batch.exec_task_id,
                    batch.snipe_task_id,
                    batch.ccy.upper(),
                    batch.spot_symbol.upper(),
                    batch.perp_symbol.upper(),
                    str(batch.planned_notional_usdt),
                    str(batch.reserved_usdt),
                    batch.status,
                    str(batch.baseline_spot_base) if batch.baseline_spot_base is not None else None,
                    str(batch.baseline_perp_base) if batch.baseline_perp_base is not None else None,
                    str(batch.baseline_liab_base) if batch.baseline_liab_base is not None else None,
                    str(batch.hedged_base_qty),
                    str(batch.hedged_notional_usdt),
                    str(batch.unhedged_base_qty),
                    batch.error_reason,
                    batch.created_ts_ms,
                    batch.updated_ts_ms,
                    batch.settled_ts_ms,
                ),
            )
            conn.commit()

    @staticmethod
    def _row_to_snipe_child_batch(r: tuple) -> SnipeChildBatchRecord:
        return SnipeChildBatchRecord(
            exec_task_id=str(r[0]),
            snipe_task_id=str(r[1]),
            ccy=str(r[2]),
            spot_symbol=str(r[3]),
            perp_symbol=str(r[4]),
            planned_notional_usdt=Decimal(str(r[5])),
            reserved_usdt=Decimal(str(r[6])),
            status=str(r[7]),
            baseline_spot_base=Decimal(str(r[8])) if r[8] not in (None, "") else None,
            baseline_perp_base=Decimal(str(r[9])) if r[9] not in (None, "") else None,
            baseline_liab_base=Decimal(str(r[10])) if r[10] not in (None, "") else None,
            hedged_base_qty=Decimal(str(r[11] or "0")),
            hedged_notional_usdt=Decimal(str(r[12] or "0")),
            unhedged_base_qty=Decimal(str(r[13] or "0")),
            error_reason=str(r[14] or ""),
            created_ts_ms=int(r[15]),
            updated_ts_ms=int(r[16]),
            settled_ts_ms=int(r[17]) if r[17] is not None else None,
        )

    async def load_snipe_child_batch(self, exec_task_id: str) -> SnipeChildBatchRecord | None:
        async with self._lock:
            conn = self._require_conn()
            row = conn.execute(
                """
                SELECT exec_task_id, snipe_task_id, ccy, spot_symbol, perp_symbol,
                       planned_notional_usdt, reserved_usdt, status,
                       baseline_spot_base, baseline_perp_base, baseline_liab_base,
                       hedged_base_qty, hedged_notional_usdt, unhedged_base_qty,
                       error_reason, created_ts_ms, updated_ts_ms, settled_ts_ms
                FROM snipe_child_batches
                WHERE exec_task_id = ?
                """,
                (exec_task_id,),
            ).fetchone()
            return self._row_to_snipe_child_batch(row) if row is not None else None

    async def list_snipe_child_batches(
        self,
        snipe_task_id: str | None = None,
        *,
        only_unsettled: bool = False,
        limit: int = 500,
    ) -> list[SnipeChildBatchRecord]:
        async with self._lock:
            conn = self._require_conn()
            clauses: list[str] = []
            params: list[object] = []
            if snipe_task_id:
                clauses.append("snipe_task_id = ?")
                params.append(snipe_task_id)
            if only_unsettled:
                clauses.append("settled_ts_ms IS NULL")
            where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
            params.append(limit)
            rows = conn.execute(
                f"""
                SELECT exec_task_id, snipe_task_id, ccy, spot_symbol, perp_symbol,
                       planned_notional_usdt, reserved_usdt, status,
                       baseline_spot_base, baseline_perp_base, baseline_liab_base,
                       hedged_base_qty, hedged_notional_usdt, unhedged_base_qty,
                       error_reason, created_ts_ms, updated_ts_ms, settled_ts_ms
                FROM snipe_child_batches
                {where_sql}
                ORDER BY created_ts_ms DESC
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            return [self._row_to_snipe_child_batch(r) for r in rows]

    async def first_fill_times(self, symbols: set[str]) -> dict[str, int]:
        """Batch execution timestamps for the read-only position ledger."""
        if not symbols:
            return {}
        async with self._lock:
            placeholders = ", ".join("?" for _ in symbols)
            rows = self._require_conn().execute(
                f"""SELECT client_order_id, MIN(ts_ms) FROM fills
                    WHERE symbol IN ({placeholders}) GROUP BY client_order_id""",
                tuple(symbols),
            ).fetchall()
            return {str(cid): int(ts) for cid, ts in rows}

    async def load_all_managed_orders(
        self, *, symbols: set[str] | None = None, limit: int = 2000
    ) -> list[PersistedOrderRecord]:
        """Load persisted order ownership rows across all strategy tasks (optionally filtered by symbol)."""
        async with self._lock:
            conn = self._require_conn()
            params: list[object] = []
            where_sql = ""
            if symbols:
                clean_syms = sorted({s.strip().upper() for s in symbols if s.strip()})
                if not clean_syms:
                    return []
                placeholders = ", ".join("?" for _ in clean_syms)
                where_sql = f"WHERE UPPER(symbol) IN ({placeholders})"
                params.extend(clean_syms)
            params.append(limit)
            rows = conn.execute(
                f"""
                SELECT task_id, client_order_id, exchange_order_id, venue, symbol, inst_type,
                       side, order_type, price, qty_base, filled_qty_base,
                       avg_fill_price, fee_paid, fee_ccy, status,
                       created_ts_ms, updated_ts_ms,
                       leg_type, leg_role, purpose,
                       submission_unknown, not_found_count, last_query_ts_ms
                FROM orders
                {where_sql}
                ORDER BY updated_ts_ms DESC, rowid DESC
                LIMIT ?
                """,
                tuple(params),
            ).fetchall()
            records: list[PersistedOrderRecord] = []
            for r in rows:
                inst_type = InstrumentType(str(r[5]))
                ord_type = OrderType(str(r[7]))
                leg_type = (
                    LegType(str(r[17]))
                    if r[17]
                    else (LegType.PERP if inst_type == InstrumentType.PERP else LegType.SPOT)
                )
                leg_role = (
                    LegRole(str(r[18]))
                    if r[18]
                    else (
                        LegRole.MAKER
                        if ord_type in {OrderType.POST_ONLY, OrderType.LIMIT}
                        else LegRole.TAKER
                    )
                )
                purpose = (
                    OrderPurpose(str(r[19]))
                    if r[19]
                    else (
                        OrderPurpose.MAKER if leg_role == LegRole.MAKER else OrderPurpose.TAKER
                    )
                )
                order = OrderState(
                    client_order_id=str(r[1]),
                    exchange_order_id=str(r[2]),
                    venue=VenueId(str(r[3])),
                    symbol=str(r[4]),
                    inst_type=inst_type,
                    side=OrderSide(str(r[6])),
                    order_type=ord_type,
                    price=Decimal(str(r[8])) if r[8] is not None else None,
                    qty_base=Decimal(str(r[9])),
                    filled_qty_base=Decimal(str(r[10])),
                    avg_fill_price=Decimal(str(r[11])),
                    fee_paid=Decimal(str(r[12])),
                    fee_ccy=str(r[13]),
                    status=OrderStatus(str(r[14])),
                    created_ts_ms=int(r[15]),
                    updated_ts_ms=int(r[16]),
                )
                records.append(
                    PersistedOrderRecord(
                        task_id=str(r[0]),
                        order=order,
                        leg_type=leg_type,
                        leg_role=leg_role,
                        purpose=purpose,
                        submission_unknown=bool(r[20]),
                        not_found_count=int(r[21] or 0),
                        last_query_ts_ms=int(r[22] or 0),
                    )
                )
            return records

    async def load_fills_since(
        self, since_ts_ms: int = 0, *, limit: int = 5000, until_ts_ms: int | None = None
    ) -> list[tuple[str, FillEvent]]:
        """Load persisted `(task_id, FillEvent)` rows at or after `since_ts_ms`."""
        async with self._lock:
            conn = self._require_conn()
            rows = conn.execute(
                """
                SELECT task_id, venue, fill_id, client_order_id, exchange_order_id, symbol,
                       inst_type, leg_type, leg_role, side, fill_price, fill_qty_base,
                       fee, fee_ccy, is_maker, ts_ms
                FROM fills
                WHERE ts_ms >= ? AND (? IS NULL OR ts_ms < ?)
                ORDER BY ts_ms ASC, rowid ASC
                LIMIT ?
                """,
                (since_ts_ms, until_ts_ms, until_ts_ms, limit),
            ).fetchall()
            return [
                (
                    str(r[0]),
                    FillEvent(
                        fill_id=str(r[2]),
                        client_order_id=str(r[3]),
                        exchange_order_id=str(r[4]),
                        venue=VenueId(r[1]),
                        symbol=str(r[5]),
                        inst_type=InstrumentType(r[6]),
                        leg_type=LegType(r[7]),
                        leg_role=LegRole(r[8]),
                        side=OrderSide(r[9]),
                        fill_price=Decimal(str(r[10])),
                        fill_qty_base=Decimal(str(r[11])),
                        fee=Decimal(str(r[12])),
                        fee_ccy=str(r[13]),
                        is_maker=bool(r[14]),
                        ts_ms=int(r[15]),
                    ),
                )
                for r in rows
            ]

    async def record_borrow_observation(
        self,
        *,
        ccy: str,
        spot_symbol: str,
        status: str,
        avail_base: Decimal | None,
        avail_usdt: Decimal | None,
        borrow_apr_pct: Decimal | None,
        rate_confirmed: bool,
        conservative_apr_pct: Decimal | None = None,
        ts_ms: int | None = None,
    ) -> None:
        ts = ts_ms if ts_ms is not None else now_ms()
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO borrow_observations (
                    ccy, spot_symbol, status, avail_base, avail_usdt,
                    borrow_apr_pct, rate_confirmed, conservative_apr_pct, ts_ms
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    ccy.upper(),
                    spot_symbol.upper(),
                    status,
                    str(avail_base) if avail_base is not None else None,
                    str(avail_usdt) if avail_usdt is not None else None,
                    str(borrow_apr_pct) if borrow_apr_pct is not None else None,
                    1 if rate_confirmed else 0,
                    str(conservative_apr_pct) if conservative_apr_pct is not None else None,
                    ts,
                ),
            )
            conn.commit()

    async def query_borrow_observations(
        self,
        *,
        ccy: str | None = None,
        since_ts_ms: int = 0,
        limit: int = 5000,
    ) -> list[dict]:
        async with self._lock:
            conn = self._require_conn()
            if ccy:
                rows = conn.execute(
                    """
                    SELECT ccy, spot_symbol, status, avail_base, avail_usdt,
                           borrow_apr_pct, rate_confirmed, conservative_apr_pct, ts_ms
                    FROM borrow_observations
                    WHERE ccy = ? AND ts_ms >= ?
                    ORDER BY ts_ms ASC
                    LIMIT ?
                    """,
                    (ccy.upper(), since_ts_ms, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT ccy, spot_symbol, status, avail_base, avail_usdt,
                           borrow_apr_pct, rate_confirmed, conservative_apr_pct, ts_ms
                    FROM borrow_observations
                    WHERE ts_ms >= ?
                    ORDER BY ts_ms ASC
                    LIMIT ?
                    """,
                    (since_ts_ms, limit),
                ).fetchall()
            return [
                {
                    "ccy": str(r[0]),
                    "spot_symbol": str(r[1]),
                    "status": str(r[2]),
                    "avail_base": Decimal(str(r[3])) if r[3] not in (None, "") else None,
                    "avail_usdt": Decimal(str(r[4])) if r[4] not in (None, "") else None,
                    "borrow_apr_pct": Decimal(str(r[5])) if r[5] not in (None, "") else None,
                    "rate_confirmed": bool(r[6]),
                    "conservative_apr_pct": Decimal(str(r[7])) if r[7] not in (None, "") else None,
                    "ts_ms": int(r[8]),
                }
                for r in rows
            ]

    async def record_borrow_event(
        self,
        *,
        ccy: str,
        event_type: str,
        amount_base: Decimal | None = None,
        amount_usdt: Decimal | None = None,
        detail: str = "",
        ts_ms: int | None = None,
    ) -> None:
        ts = ts_ms if ts_ms is not None else now_ms()
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO borrow_events (
                    ccy, event_type, amount_base, amount_usdt, detail, ts_ms
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    ccy.upper(),
                    event_type,
                    str(amount_base) if amount_base is not None else None,
                    str(amount_usdt) if amount_usdt is not None else None,
                    detail,
                    ts,
                ),
            )
            conn.commit()

    async def query_borrow_events(
        self,
        *,
        ccy: str | None = None,
        since_ts_ms: int = 0,
        limit: int = 2000,
    ) -> list[dict]:
        async with self._lock:
            conn = self._require_conn()
            if ccy:
                rows = conn.execute(
                    """
                    SELECT ccy, event_type, amount_base, amount_usdt, detail, ts_ms
                    FROM borrow_events
                    WHERE ccy = ? AND ts_ms >= ?
                    ORDER BY ts_ms ASC
                    LIMIT ?
                    """,
                    (ccy.upper(), since_ts_ms, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT ccy, event_type, amount_base, amount_usdt, detail, ts_ms
                    FROM borrow_events
                    WHERE ts_ms >= ?
                    ORDER BY ts_ms ASC
                    LIMIT ?
                    """,
                    (since_ts_ms, limit),
                ).fetchall()
            return [
                {
                    "ccy": str(r[0]),
                    "event_type": str(r[1]),
                    "amount_base": Decimal(str(r[2])) if r[2] not in (None, "") else None,
                    "amount_usdt": Decimal(str(r[3])) if r[3] not in (None, "") else None,
                    "detail": str(r[4] or ""),
                    "ts_ms": int(r[5]),
                }
                for r in rows
            ]

    async def save_global_risk_config(self, config_dict: dict, *, config_key: str = "default") -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO global_risk_config (config_key, config_json, updated_ts_ms)
                VALUES (?, ?, ?)
                ON CONFLICT(config_key) DO UPDATE SET
                    config_json = excluded.config_json,
                    updated_ts_ms = excluded.updated_ts_ms
                """,
                (config_key, json.dumps(config_dict, ensure_ascii=False), now_ms()),
            )
            conn.commit()

    async def load_global_risk_config(self, *, config_key: str = "default") -> dict | None:
        async with self._lock:
            conn = self._require_conn()
            row = conn.execute(
                "SELECT config_json FROM global_risk_config WHERE config_key = ?",
                (config_key,),
            ).fetchone()
            if row is None or not row[0]:
                return None
            return json.loads(str(row[0]))

    async def record_hedge_metric(self, sample: HedgeLatencySample) -> None:
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO hedge_metrics (
                    task_id, symbol, maker_fill_ts_ms, taker_submit_ts_ms, taker_done_ts_ms,
                    submit_latency_ms, total_latency_ms, slippage_bps, unhedged_usdt,
                    succeeded, timed_out
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    sample.task_id,
                    sample.symbol,
                    sample.maker_fill_ts_ms,
                    sample.taker_submit_ts_ms,
                    sample.taker_done_ts_ms,
                    sample.submit_latency_ms,
                    sample.total_latency_ms,
                    str(sample.slippage_bps),
                    str(sample.unhedged_usdt),
                    1 if sample.succeeded else 0,
                    1 if sample.timed_out else 0,
                ),
            )
            conn.commit()

    @staticmethod
    def _row_to_hedge_metric(r: tuple) -> HedgeLatencySample:
        return HedgeLatencySample(
            task_id=str(r[0]),
            symbol=str(r[1]),
            maker_fill_ts_ms=int(r[2]),
            taker_submit_ts_ms=int(r[3]),
            taker_done_ts_ms=int(r[4]) if r[4] is not None else None,
            submit_latency_ms=int(r[5]),
            total_latency_ms=int(r[6]) if r[6] is not None else None,
            slippage_bps=Decimal(str(r[7])),
            unhedged_usdt=Decimal(str(r[8])),
            succeeded=bool(r[9]),
            timed_out=bool(r[10]),
        )

    async def query_hedge_metrics(self, *, limit: int = 500) -> list[HedgeLatencySample]:
        async with self._lock:
            conn = self._require_conn()
            rows = conn.execute(
                """
                SELECT task_id, symbol, maker_fill_ts_ms, taker_submit_ts_ms, taker_done_ts_ms,
                       submit_latency_ms, total_latency_ms, slippage_bps, unhedged_usdt,
                       succeeded, timed_out
                FROM hedge_metrics
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [self._row_to_hedge_metric(r) for r in rows]

    async def query_hedge_metrics_for_symbol(
        self,
        symbol: str,
        *,
        since_ts_ms: int | None = None,
        limit: int = 300,
    ) -> list[HedgeLatencySample]:
        sym = symbol.strip().upper()
        if not sym:
            return []
        async with self._lock:
            conn = self._require_conn()
            if since_ts_ms is not None:
                rows = conn.execute(
                    """
                    SELECT task_id, symbol, maker_fill_ts_ms, taker_submit_ts_ms, taker_done_ts_ms,
                           submit_latency_ms, total_latency_ms, slippage_bps, unhedged_usdt,
                           succeeded, timed_out
                    FROM hedge_metrics
                    WHERE UPPER(symbol) = ? AND maker_fill_ts_ms >= ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (sym, int(since_ts_ms), int(limit)),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT task_id, symbol, maker_fill_ts_ms, taker_submit_ts_ms, taker_done_ts_ms,
                           submit_latency_ms, total_latency_ms, slippage_bps, unhedged_usdt,
                           succeeded, timed_out
                    FROM hedge_metrics
                    WHERE UPPER(symbol) = ?
                    ORDER BY id DESC
                    LIMIT ?
                    """,
                    (sym, int(limit)),
                ).fetchall()
            return [self._row_to_hedge_metric(r) for r in rows]

    @staticmethod
    def _row_to_premium_watch(row: tuple) -> PremiumCloseWatchRecord:
        return PremiumCloseWatchRecord(
            watch_id=str(row[0]),
            venue=VenueId(str(row[1])),
            env=Environment(str(row[2])),
            spot_symbol=str(row[3]),
            perp_symbol=str(row[4]),
            direction=ArbDirection(str(row[5])),
            close_premium_pct=Decimal(str(row[6])),
            auto_cleanup=bool(row[7]),
            notional_usdt=Decimal(str(row[8])) if row[8] not in (None, "") else None,
            status=str(row[9]),
            triggered_task_id=str(row[10]) if row[10] not in (None, "") else None,
            stop_reason=str(row[11] or ""),
            created_ts_ms=int(row[12]),
            updated_ts_ms=int(row[13]),
            triggered_ts_ms=int(row[14]) if row[14] is not None else None,
        )

    async def save_premium_close_watch(self, rec: PremiumCloseWatchRecord) -> None:
        ts = now_ms()
        created = rec.created_ts_ms or ts
        updated = rec.updated_ts_ms or ts
        async with self._lock:
            conn = self._require_conn()
            conn.execute(
                """
                INSERT INTO premium_close_watches (
                    watch_id, venue, env, spot_symbol, perp_symbol, direction,
                    close_premium_pct, auto_cleanup, notional_usdt, status,
                    triggered_task_id, stop_reason, created_ts_ms, updated_ts_ms,
                    triggered_ts_ms
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(watch_id) DO UPDATE SET
                    close_premium_pct=excluded.close_premium_pct,
                    auto_cleanup=excluded.auto_cleanup,
                    notional_usdt=excluded.notional_usdt,
                    status=excluded.status,
                    triggered_task_id=excluded.triggered_task_id,
                    stop_reason=excluded.stop_reason,
                    updated_ts_ms=excluded.updated_ts_ms,
                    triggered_ts_ms=excluded.triggered_ts_ms
                """,
                (
                    rec.watch_id,
                    rec.venue.value,
                    rec.env.value,
                    rec.spot_symbol,
                    rec.perp_symbol,
                    rec.direction.value,
                    str(rec.close_premium_pct),
                    1 if rec.auto_cleanup else 0,
                    str(rec.notional_usdt) if rec.notional_usdt is not None else None,
                    rec.status,
                    rec.triggered_task_id,
                    rec.stop_reason,
                    created,
                    updated,
                    rec.triggered_ts_ms,
                ),
            )
            conn.commit()

    async def load_premium_close_watch(self, watch_id: str) -> PremiumCloseWatchRecord | None:
        async with self._lock:
            row = self._require_conn().execute(
                """
                SELECT watch_id, venue, env, spot_symbol, perp_symbol, direction,
                       close_premium_pct, auto_cleanup, notional_usdt, status,
                       triggered_task_id, stop_reason, created_ts_ms, updated_ts_ms,
                       triggered_ts_ms
                FROM premium_close_watches
                WHERE watch_id = ?
                """,
                (watch_id,),
            ).fetchone()
            return self._row_to_premium_watch(row) if row is not None else None

    async def list_premium_close_watches(
        self,
        *,
        venue: VenueId | None = None,
        env: Environment | None = None,
        statuses: Sequence[str] | None = None,
    ) -> list[PremiumCloseWatchRecord]:
        clauses: list[str] = []
        params: list[object] = []
        if venue is not None:
            clauses.append("venue = ?")
            params.append(venue.value)
        if env is not None:
            clauses.append("env = ?")
            params.append(env.value)
        if statuses:
            placeholders = ", ".join("?" for _ in statuses)
            clauses.append(f"status IN ({placeholders})")
            params.extend(statuses)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        async with self._lock:
            rows = self._require_conn().execute(
                f"""
                SELECT watch_id, venue, env, spot_symbol, perp_symbol, direction,
                       close_premium_pct, auto_cleanup, notional_usdt, status,
                       triggered_task_id, stop_reason, created_ts_ms, updated_ts_ms,
                       triggered_ts_ms
                FROM premium_close_watches
                {where_sql}
                ORDER BY updated_ts_ms DESC, created_ts_ms DESC
                """,
                tuple(params),
            ).fetchall()
            return [self._row_to_premium_watch(r) for r in rows]

    async def update_premium_close_watch(
        self,
        watch_id: str,
        *,
        close_premium_pct: Decimal | None = None,
        status: str | None = None,
        triggered_task_id: str | None = None,
        stop_reason: str | None = None,
        triggered_ts_ms: int | None = None,
        notional_usdt: Decimal | None = None,
    ) -> PremiumCloseWatchRecord | None:
        sets: list[str] = ["updated_ts_ms = ?"]
        params: list[object] = [now_ms()]
        if close_premium_pct is not None:
            sets.append("close_premium_pct = ?")
            params.append(str(close_premium_pct))
        if status is not None:
            sets.append("status = ?")
            params.append(status)
        if triggered_task_id is not None:
            sets.append("triggered_task_id = ?")
            params.append(triggered_task_id)
        if stop_reason is not None:
            sets.append("stop_reason = ?")
            params.append(stop_reason)
        if triggered_ts_ms is not None:
            sets.append("triggered_ts_ms = ?")
            params.append(triggered_ts_ms)
        if notional_usdt is not None:
            sets.append("notional_usdt = ?")
            params.append(str(notional_usdt))
        params.append(watch_id)
        async with self._lock:
            conn = self._require_conn()
            cur = conn.execute(
                f"UPDATE premium_close_watches SET {', '.join(sets)} WHERE watch_id = ?",
                tuple(params),
            )
            if cur.rowcount == 0:
                return None
            conn.commit()
            row = conn.execute(
                """
                SELECT watch_id, venue, env, spot_symbol, perp_symbol, direction,
                       close_premium_pct, auto_cleanup, notional_usdt, status,
                       triggered_task_id, stop_reason, created_ts_ms, updated_ts_ms,
                       triggered_ts_ms
                FROM premium_close_watches
                WHERE watch_id = ?
                """,
                (watch_id,),
            ).fetchone()
            return self._row_to_premium_watch(row) if row is not None else None

    @classmethod
    def read_only(cls, path: Path) -> "SqliteStateStore":
        """Open an existing audit without migrations or write privileges."""
        store = cls(path)
        store._read_only = True
        store._ensure_open()
        return store

    def _ensure_open(self) -> None:
        if self._conn is None:
            if self._read_only:
                self._conn = sqlite3.connect(self.db_path.resolve().as_uri() + "?mode=ro", uri=True)
                return
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
            self._snapshot_generation += 1

    def _require_conn(self) -> sqlite3.Connection:
        self._ensure_open()
        assert self._conn is not None
        return self._conn
