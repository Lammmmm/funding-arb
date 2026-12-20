"""Append-only paper forecasts and one independent comparison per cycle/settlement."""

import json
import sqlite3
from contextlib import closing
from decimal import Decimal as D

DAY = 86_400_000
FIELDS = (
    "base_ccy direction quote_ms observed_ms settle_ms horizon_ms qty_base decision block signal "
    "net_usdt hold_usdt change_usdt carry_usdt funding_usdt interest_usdt interest_hours "
    "exit_spot exit_perp maker_bps taker_bps indicated_rate buffer_usdt current_pct"
).split()


def encode(data):
    return json.dumps(data, default=str, ensure_ascii=False, separators=(",", ":"))


class ReviewLog:
    def __init__(self, path):
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self.connect()) as db:
            db.executescript("""
                PRAGMA journal_mode=WAL;
                CREATE TABLE IF NOT EXISTS rounds(
                    id INTEGER PRIMARY KEY, cycle TEXT, settle INTEGER, due INTEGER,
                    first_ts INTEGER, signal_ts INTEGER, n INTEGER DEFAULT 0,
                    quotes TEXT, funding TEXT, done INTEGER, retry INTEGER DEFAULT 0,
                    issue TEXT DEFAULT '', UNIQUE(cycle,settle));
                CREATE INDEX IF NOT EXISTS pending ON rounds(done,due);
                CREATE TABLE IF NOT EXISTS decisions(
                    rid INTEGER, ts INTEGER, qty TEXT, payload TEXT, edge TEXT,
                    PRIMARY KEY(rid,ts)) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS latest ON decisions(ts);
            """)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=3)
        db.row_factory = sqlite3.Row
        return db

    def record(self, rows, legacy=False):
        with closing(self.connect()) as db, db:
            for r in rows:
                if r.get("hold_usdt") is None or not r.get("decision"):
                    continue
                t, s, d = r["quote_ms"], r["settle_ms"], r["horizon_ms"]
                if not 0 < t < s or d != s + 900_000:
                    continue
                item = {k: r[k] for k in FIELDS if k in r}
                if legacy:
                    # v2's noise_usdt was exactly two bp of the Maker notional.
                    spot = D(r["noise_usdt"]) * 5000 / D(r["qty_base"])
                    item.update(
                        legacy=True,
                        exit_spot=spot,
                        exit_perp=spot * (1 + D(r["current_pct"]) / 100),
                    )
                db.execute(
                    "INSERT OR IGNORE INTO rounds(cycle,settle,due,first_ts) VALUES(?,?,?,?)",
                    (r["cycle"], s, d, t),
                )
                group = db.execute(
                    "SELECT id,done FROM rounds WHERE cycle=? AND settle=?", (r["cycle"], s)
                ).fetchone()
                if group["done"]:
                    continue
                rid = group["id"]
                inserted = db.execute(
                    "INSERT OR IGNORE INTO decisions(rid,ts,qty,payload) VALUES(?,?,?,?)",
                    (rid, t, str(r["qty_base"]), encode(item)),
                ).rowcount
                if inserted:
                    db.execute(
                        """UPDATE rounds SET first_ts=min(first_ts,?),n=n+1,
                        signal_ts=CASE WHEN ? AND (signal_ts IS NULL OR signal_ts>?)
                        THEN ? ELSE signal_ts END WHERE id=?""",
                        (t, bool(r["signal"]), t, t, rid),
                    )

    def due(self, now):
        with closing(self.connect()) as db:
            groups = db.execute(
                """SELECT * FROM rounds WHERE due<=? AND done IS NULL
              AND retry<=? ORDER BY due DESC LIMIT 10""",
                (now, now),
            ).fetchall()
            return [
                dict(
                    g,
                    sizes=[
                        r[0]
                        for r in db.execute(
                            "SELECT DISTINCT qty FROM decisions WHERE rid=?", (g["id"],)
                        )
                    ],
                )
                for g in groups
            ]

    def save_quotes(self, rid, quotes):
        with closing(self.connect()) as db, db:
            db.execute(
                "UPDATE rounds SET quotes=coalesce(quotes,?) WHERE id=? AND done IS NULL",
                (encode(quotes), rid),
            )

    def retry(self, rid, issue, when):
        with closing(self.connect()) as db, db:
            db.execute(
                "UPDATE rounds SET issue=?,retry=? WHERE id=? AND done IS NULL", (issue, when, rid)
            )

    def decisions(self, rid):
        with closing(self.connect()) as db:
            return [
                json.loads(r[0])
                for r in db.execute("SELECT payload FROM decisions WHERE rid=? ORDER BY ts", (rid,))
            ]

    def finish(self, rid, funding, results, now):
        with closing(self.connect()) as db, db:
            updated = db.execute(
                """UPDATE rounds SET funding=?,done=?,issue='' WHERE id=?
                           AND done IS NULL AND quotes IS NOT NULL AND n=?""",
                (encode(funding), now, rid, len(results)),
            ).rowcount
            if updated:
                db.executemany(
                    "UPDATE decisions SET edge=? WHERE rid=? AND ts=?",
                    [(str(edge), rid, ts) for ts, edge in results],
                )

    def trim(self, now):
        # Keep the first decision and first valid signal for each round permanently.
        with closing(self.connect()) as db, db:
            db.execute(
                """DELETE FROM decisions WHERE (rid,ts) IN (
                SELECT rid,ts FROM rounds JOIN decisions ON id=rid
                WHERE done IS NOT NULL AND due<? AND ts!=first_ts AND ts!=ifnull(signal_ts,0)
                LIMIT 3000)""",
                (now - 30 * DAY,),
            )

    def latest(self, now):
        with closing(self.connect()) as db:
            rows = db.execute(
                """SELECT payload,edge FROM decisions
                WHERE ts>=? ORDER BY ts DESC LIMIT 25""",
                (now - 30 * DAY,),
            )
            return [dict(json.loads(r["payload"]), edge_usdt=r["edge"]) for r in rows]

    def window(self, now):
        with closing(self.connect()) as db:
            return db.execute(
                """SELECT r.*,a.payload AS first,b.payload AS signal
              FROM rounds r JOIN decisions a ON r.id=a.rid AND a.ts=r.first_ts
              LEFT JOIN decisions b ON r.id=b.rid AND b.ts=r.signal_ts
              WHERE r.due>=? OR r.done IS NULL ORDER BY r.due DESC,r.id""",
                (now - 30 * DAY,),
            ).fetchall()
