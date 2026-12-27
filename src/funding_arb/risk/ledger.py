"""Durable, account-wide admission and reduction state supporting multi-coin budgets."""

from decimal import Decimal
import os
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path

from funding_arb.risk.v2 import RiskPolicy


class AdmissionDenied(ValueError):
    pass


class ReleasedFrame(AdmissionDenied):
    """Only the release watermark invalidated this still-timely admission."""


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


def _dedup_reservation_rows(rows) -> list:
    groups: dict[str, tuple[Decimal, object]] = {}
    for r in rows:
        grp = r["parent_snipe_task_id"] or r["owner"]
        amt = Decimal(str(r["reserved_usd"] or "0"))
        prev = groups.get(grp)
        if prev is None or amt > prev[0]:
            groups[grp] = (amt, r)
    return [pair[1] for pair in groups.values()]


def _dedup_reserved_total(rows) -> Decimal:
    return sum((Decimal(str(r["reserved_usd"] or "0")) for r in _dedup_reservation_rows(rows)), Decimal("0"))


def sample_predates_release(
    stamp: int, account_stamp: int | None, sampled_revision: int | None, revision: int, released: int
) -> bool:
    """Whether an account sample may still lack the positions of the latest settlement.

    Every settlement raises the revision, so an unchanged one proves that the whole
    sample was requested afterwards. Then the time of its balance decides: index prices
    often lag by seconds, and an older one says nothing about the positions. Without
    that proof even the oldest part of the sample must be newer than the settlement.
    """
    if sampled_revision is None or sampled_revision != revision:
        return stamp <= released
    return (account_stamp or stamp) < released


class RiskLedger:
    def __init__(self, path=None):
        self.path = Path(
            path
            or os.environ.get("FUNDING_ARB_OKX_RISK_DB")
            or Path.home() / ".funding-arb" / "okx-cross-risk.sqlite3"
        )
        self._execution_connections: dict[str, sqlite3.Connection] = {}
        self._executor_db: tuple[threading.Thread, sqlite3.Connection] | None = None
        self._policy_cache: tuple[str, RiskPolicy] | None = None
        self.path.parent.mkdir(parents=True, exist_ok=True)
        init_db = sqlite3.connect(self.path, timeout=5)
        try:
            init_db.execute("PRAGMA journal_mode=WAL")
            init_db.execute("PRAGMA synchronous=NORMAL")
        finally:
            init_db.close()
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
            db.execute("""CREATE TABLE IF NOT EXISTS task_reservation_margins (
                owner TEXT PRIMARY KEY,
                imr_usd TEXT NOT NULL,
                mmr_usd TEXT NOT NULL,
                cash_usd TEXT NOT NULL,
                fees_usd TEXT NOT NULL)""")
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
    def _connection(self):
        # Keep the WAL open during active execution. Reuse the handle only on
        # the executor thread, never a transaction, cursor, or cached risk result.
        pinned = self._executor_db
        if pinned and pinned[0] is threading.current_thread() and not pinned[1].in_transaction:
            db = pinned[1]
        else:
            db = sqlite3.connect(self.path, timeout=5)
            db.row_factory = sqlite3.Row
        try:
            yield db
        finally:
            if not pinned or db is not pinned[1]:
                db.close()
            elif db.in_transaction:
                db.rollback()

    @contextmanager
    def transaction(self):
        with self._connection() as db:
            db.execute("PRAGMA synchronous=NORMAL")
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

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
        else:
            conn = self._execution_connections.pop(owner, None)
            if conn is not None:
                conn.close()
        if not self._execution_connections and self._executor_db:
            self._executor_db[1].close()
            self._executor_db = None

    def snapshot(self):
        with self.transaction() as db:
            row = dict(db.execute("SELECT * FROM risk_state").fetchone())
            res_rows = [
                dict(r)
                for r in db.execute(
                    "SELECT r.owner, r.parent_snipe_task_id, r.symbol, r.reserved_usd, r.updated_ts, "
                    "COALESCE(m.imr_usd, '') AS reserved_imr_usd, "
                    "COALESCE(m.mmr_usd, '') AS reserved_mmr_usd, "
                    "COALESCE(m.cash_usd, '') AS reserved_cash_usd, "
                    "COALESCE(m.fees_usd, '') AS reserved_fees_usd "
                    "FROM task_reservations r "
                    "LEFT JOIN task_reservation_margins m ON r.owner = m.owner "
                    "ORDER BY r.updated_ts"
                ).fetchall()
            ]
        row["policy"] = self._parse_policy(row["policy"])
        row["reservations"] = res_rows
        total_res = _dedup_reserved_total(res_rows) if res_rows else Decimal(str(row["reserved_usd"] or "0"))
        row["total_reserved_usd"] = str(total_res)
        return row

    def _parse_policy(self, raw_json: str) -> RiskPolicy:
        cached = self._policy_cache
        if cached is not None and cached[0] == raw_json:
            return cached[1]
        parsed = RiskPolicy.model_validate_json(raw_json)
        self._policy_cache = (raw_json, parsed)
        return parsed

    def burst_read_context(
        self, owner: str, symbol: str, *, parent_snipe_task_id: str | None = None
    ) -> dict:
        """Read policy, revision, symbol conflict, and marginal reservations in one WAL snapshot."""
        sym = symbol.strip().upper()
        if self._execution_connections and self._executor_db is None:
            conn = sqlite3.connect(self.path, timeout=5)
            conn.row_factory = sqlite3.Row
            self._executor_db = threading.current_thread(), conn
        with self._connection() as db:
            db.execute("BEGIN")
            st = db.execute("SELECT policy, revision, released, owner, reserved_usd FROM risk_state").fetchone()
            rows = db.execute(
                "SELECT r.owner, r.parent_snipe_task_id, r.symbol, r.reserved_usd, "
                "COALESCE(m.imr_usd, '') AS reserved_imr_usd, "
                "COALESCE(m.mmr_usd, '') AS reserved_mmr_usd, "
                "COALESCE(m.cash_usd, '') AS reserved_cash_usd, "
                "COALESCE(m.fees_usd, '') AS reserved_fees_usd "
                "FROM task_reservations r "
                "LEFT JOIN task_reservation_margins m ON r.owner = m.owner "
                "ORDER BY r.updated_ts"
            ).fetchall()
            db.commit()

        policy = self._parse_policy(st["policy"])
        conflict: str | None = None
        zero = Decimal("0")
        if not rows:
            if st["owner"] and st["owner"] not in (owner, parent_snipe_task_id):
                conflict = "其他任务已预占账户资金"
            legacy = (
                Decimal(str(st["reserved_usd"]))
                if (st["owner"] and st["owner"] not in (owner, parent_snipe_task_id) and st["reserved_usd"])
                else zero
            )
            marginal = {
                "notional_usd": legacy,
                "imr_usd": zero,
                "mmr_usd": zero,
                "cash_usd": zero,
                "fees_usd": zero,
                "legacy_notional_usd": legacy,
            }
        else:
            filtered = []
            for r in rows:
                if _is_family_linked(
                    r["owner"], r["parent_snipe_task_id"], owner=owner, parent_snipe_task_id=parent_snipe_task_id
                ):
                    continue
                r_sym = str(r["symbol"] or "").strip().upper()
                if conflict is None:
                    if not sym or not r_sym:
                        conflict = "其他任务已预占账户资金"
                    elif r_sym == sym:
                        conflict = f"币种 {sym} 已被任务 {r['owner']} 预占"
                filtered.append(r)
            deduped = _dedup_reservation_rows(filtered)
            notional = imr = mmr = cash = fees = legacy_notional = zero
            for r in deduped:
                amt = Decimal(str(r["reserved_usd"] or "0"))
                notional += amt
                raw_imr = str(r["reserved_imr_usd"] or "").strip()
                raw_mmr = str(r["reserved_mmr_usd"] or "").strip()
                if raw_imr or raw_mmr:
                    imr += Decimal(raw_imr or "0")
                    mmr += Decimal(raw_mmr or "0")
                    cash += Decimal(str(r["reserved_cash_usd"] or "0"))
                    fees += Decimal(str(r["reserved_fees_usd"] or "0"))
                else:
                    legacy_notional += amt
            marginal = {
                "notional_usd": notional,
                "imr_usd": imr,
                "mmr_usd": mmr,
                "cash_usd": cash,
                "fees_usd": fees,
                "legacy_notional_usd": legacy_notional,
            }
        return {
            "policy": policy,
            "revision": int(st["revision"]),
            "released": int(st["released"]),
            "conflict": conflict,
            "other_marginal": marginal,
        }

    def fast_watermark(self) -> tuple[int, int]:
        """Read (revision, released) using a lock-free snapshot query in WAL mode."""
        with self._connection() as db:
            row = db.execute("SELECT revision, released FROM risk_state").fetchone()
            return (int(row[0]), int(row[1])) if row else (0, 0)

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

    def other_reserved_marginal(
        self, *, owner: str | None = None, parent_snipe_task_id: str | None = None
    ) -> dict[str, Decimal]:
        """Return deduplicated marginal IMR/MMR/cash/fees and legacy notional for other active owners."""
        zero = Decimal("0")
        with self.transaction() as db:
            rows = db.execute(
                "SELECT r.owner, r.parent_snipe_task_id, r.reserved_usd, "
                "COALESCE(m.imr_usd, '') AS reserved_imr_usd, "
                "COALESCE(m.mmr_usd, '') AS reserved_mmr_usd, "
                "COALESCE(m.cash_usd, '') AS reserved_cash_usd, "
                "COALESCE(m.fees_usd, '') AS reserved_fees_usd "
                "FROM task_reservations r "
                "LEFT JOIN task_reservation_margins m ON r.owner = m.owner"
            ).fetchall()
            if not rows:
                st = db.execute("SELECT owner, reserved_usd FROM risk_state").fetchone()
                if (
                    st
                    and st["owner"]
                    and st["owner"] not in (owner, parent_snipe_task_id)
                    and st["reserved_usd"]
                ):
                    legacy = Decimal(str(st["reserved_usd"]))
                    return {
                        "notional_usd": legacy,
                        "imr_usd": zero,
                        "mmr_usd": zero,
                        "cash_usd": zero,
                        "fees_usd": zero,
                        "legacy_notional_usd": legacy,
                    }
                return {
                    "notional_usd": zero,
                    "imr_usd": zero,
                    "mmr_usd": zero,
                    "cash_usd": zero,
                    "fees_usd": zero,
                    "legacy_notional_usd": zero,
                }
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
        deduped = _dedup_reservation_rows(filtered)
        notional = zero
        imr = zero
        mmr = zero
        cash = zero
        fees = zero
        legacy_notional = zero
        for r in deduped:
            amt = Decimal(str(r["reserved_usd"] or "0"))
            notional += amt
            raw_imr = str(r["reserved_imr_usd"] or "").strip()
            raw_mmr = str(r["reserved_mmr_usd"] or "").strip()
            if raw_imr or raw_mmr:
                imr += Decimal(raw_imr or "0")
                mmr += Decimal(raw_mmr or "0")
                cash += Decimal(str(r["reserved_cash_usd"] or "0"))
                fees += Decimal(str(r["reserved_fees_usd"] or "0"))
            else:
                legacy_notional += amt
        return {
            "notional_usd": notional,
            "imr_usd": imr,
            "mmr_usd": mmr,
            "cash_usd": cash,
            "fees_usd": fees,
            "legacy_notional_usd": legacy_notional,
        }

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
        imr_usd: Decimal | None = None,
        mmr_usd: Decimal | None = None,
        cash_usd: Decimal = Decimal("0"),
        fees_usd: Decimal = Decimal("0"),
        sampled_revision: int | None = None,
        account_stamp: int | None = None,
    ):
        sym = symbol.strip().upper()
        with self.transaction() as db:
            row = db.execute("SELECT * FROM risk_state").fetchone()
            stale_release = sample_predates_release(
                stamp, account_stamp, sampled_revision, row["revision"], row["released"]
            )
            if (
                row["revision"] != revision
                or db.execute("SELECT 1 FROM reduction_batch").fetchone()
                or not 0 <= now - stamp <= 20_000
            ):
                raise AdmissionDenied("账户风控状态已变化，请重新评估")
            if stale_release:
                if row["reducing"]:
                    raise AdmissionDenied("账户风控状态已变化，请重新评估")
                raise ReleasedFrame("账户风控状态已变化，请重新评估")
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
            if imr_usd is not None or mmr_usd is not None:
                db.execute(
                    "INSERT OR REPLACE INTO task_reservation_margins VALUES (?,?,?,?,?)",
                    (
                        owner,
                        str(imr_usd or Decimal("0")),
                        str(mmr_usd or Decimal("0")),
                        str(cash_usd),
                        str(fees_usd),
                    ),
                )
            else:
                db.execute("DELETE FROM task_reservation_margins WHERE owner=?", (owner,))
            all_rows = db.execute(
                "SELECT owner, parent_snipe_task_id, reserved_usd FROM task_reservations ORDER BY updated_ts"
            ).fetchall()
            total_res = _dedup_reserved_total(all_rows)
            primary_owner = row["owner"] if row["owner"] in {r["owner"] for r in all_rows} else owner
            db.execute(
                "UPDATE risk_state SET owner=?, reserved_usd=?",
                (primary_owner, str(total_res)),
            )

    def release(self, owner, reconciled_ts, *, positions_changed: bool = True):
        with self.transaction() as db:
            deleted = db.execute("DELETE FROM task_reservations WHERE owner=?", (owner,)).rowcount
            db.execute("DELETE FROM task_reservation_margins WHERE owner=?", (owner,))
            remaining = db.execute(
                "SELECT owner, parent_snipe_task_id, reserved_usd FROM task_reservations ORDER BY updated_ts"
            ).fetchall()
            if remaining:
                total_res = _dedup_reserved_total(remaining)
                if positions_changed:
                    db.execute(
                        """UPDATE risk_state SET owner=?, reserved_usd=?, released=?,
                               revision=revision+1""",
                        (remaining[0]["owner"], str(total_res), reconciled_ts),
                    )
                else:
                    db.execute(
                        """UPDATE risk_state SET owner=?, reserved_usd=?""",
                        (remaining[0]["owner"], str(total_res)),
                    )
            elif deleted:
                if positions_changed:
                    db.execute(
                        """UPDATE risk_state SET owner=NULL, reserved_usd=NULL, released=?,
                               revision=revision+1""",
                        (reconciled_ts,),
                    )
                else:
                    db.execute(
                        """UPDATE risk_state SET owner=NULL, reserved_usd=NULL""",
                    )
            else:
                if positions_changed:
                    db.execute(
                        """UPDATE risk_state SET owner=NULL, reserved_usd=NULL, released=?,
                               revision=revision+1 WHERE owner=?""",
                        (reconciled_ts, owner),
                    )
                else:
                    db.execute(
                        """UPDATE risk_state SET owner=NULL, reserved_usd=NULL WHERE owner=?""",
                        (owner,),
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
