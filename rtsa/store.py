"""SQLite metrics store: the serving layer behind the dashboard.

Stands in for what would be DynamoDB or Timestream in AWS. Everything the
aggregation handler writes for one batch goes in one transaction, so a batch
that fails half-way leaves no trace and can simply be retried.

Exactly-once *effect* on top of at-least-once delivery comes from the
``processed_events`` table: an event id is inserted once, and only events
whose insert succeeded are counted.
"""
import sqlite3
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS processed_events (
    event_id    TEXT PRIMARY KEY,
    window_ms   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS window_metrics (
    window_ms   INTEGER NOT NULL,
    region      TEXT NOT NULL,
    page_views  INTEGER NOT NULL DEFAULT 0,
    add_to_cart INTEGER NOT NULL DEFAULT 0,
    checkouts   INTEGER NOT NULL DEFAULT 0,
    purchases   INTEGER NOT NULL DEFAULT 0,
    revenue     REAL    NOT NULL DEFAULT 0,
    late_events INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (window_ms, region)
);
CREATE TABLE IF NOT EXISTS window_users (
    window_ms   INTEGER NOT NULL,
    region      TEXT NOT NULL,
    user_id     TEXT NOT NULL,
    PRIMARY KEY (window_ms, region, user_id)
);
CREATE TABLE IF NOT EXISTS windows (
    window_ms   INTEGER PRIMARY KEY,
    is_final    INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS too_late (
    event_id    TEXT PRIMARY KEY,
    window_ms   INTEGER NOT NULL,
    epoch_ms    INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS state (
    key         TEXT PRIMARY KEY,
    value       INTEGER
);
CREATE TABLE IF NOT EXISTS alerts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    window_ms   INTEGER NOT NULL,
    metric      TEXT NOT NULL,
    value       REAL NOT NULL,
    baseline    REAL NOT NULL,
    zscore      REAL NOT NULL,
    UNIQUE (window_ms, metric)
);
CREATE TABLE IF NOT EXISTS dead_letters (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    reason      TEXT NOT NULL,
    source      TEXT,
    raw         TEXT
);
"""

COUNTERS = {"page_view": "page_views", "add_to_cart": "add_to_cart",
            "checkout": "checkouts", "purchase": "purchases"}


class MetricsStore:
    def __init__(self, path: str = ":memory:"):
        self.path = path
        self.conn = sqlite3.connect(path, check_same_thread=False, timeout=30, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        if path != ":memory:":
            self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.executescript(SCHEMA)

    @contextmanager
    def transaction(self):
        try:
            self.conn.execute("BEGIN")
            yield self.conn
        except BaseException:
            self.conn.rollback()
            raise
        else:
            self.conn.commit()

    # --- writes (called inside a transaction) -------------------------------

    @staticmethod
    def claim_event(conn, event_id: str, window_ms: int) -> bool:
        """True the first time an event id is seen, False for a duplicate."""
        cur = conn.execute("INSERT OR IGNORE INTO processed_events VALUES (?, ?)", (event_id, window_ms))
        return cur.rowcount == 1

    @staticmethod
    def add_to_window(conn, window_ms: int, region: str, event_type: str, amount: float,
                      user_id: str, late: bool) -> None:
        col = COUNTERS[event_type]
        conn.execute("INSERT OR IGNORE INTO windows (window_ms) VALUES (?)", (window_ms,))
        conn.execute(
            f"""INSERT INTO window_metrics (window_ms, region, {col}, revenue, late_events)
                VALUES (?, ?, 1, ?, ?)
                ON CONFLICT (window_ms, region) DO UPDATE SET
                    {col} = {col} + 1,
                    revenue = revenue + excluded.revenue,
                    late_events = late_events + excluded.late_events""",
            (window_ms, region, amount, int(late)))
        conn.execute("INSERT OR IGNORE INTO window_users VALUES (?, ?, ?)", (window_ms, region, user_id))

    @staticmethod
    def record_too_late(conn, event_id: str, window_ms: int, epoch_ms: int) -> None:
        conn.execute("INSERT OR IGNORE INTO too_late VALUES (?, ?, ?)", (event_id, window_ms, epoch_ms))

    @staticmethod
    def finalize_until(conn, watermark_ms: int, size_s: int) -> list:
        """Mark windows that ended at or before the watermark as final."""
        rows = conn.execute(
            "SELECT window_ms FROM windows WHERE is_final = 0 AND window_ms + ? <= ?",
            (size_s * 1000, watermark_ms)).fetchall()
        conn.execute("UPDATE windows SET is_final = 1 WHERE is_final = 0 AND window_ms + ? <= ?",
                     (size_s * 1000, watermark_ms))
        return [r[0] for r in rows]

    def add_dead_letter(self, reason: str, source: str, raw: str) -> None:
        with self.transaction() as conn:
            conn.execute("INSERT INTO dead_letters (reason, source, raw) VALUES (?, ?, ?)", (reason, source, raw))

    # --- state ---------------------------------------------------------------

    def get_state(self, key: str, conn=None):
        row = (conn or self.conn).execute("SELECT value FROM state WHERE key = ?", (key,)).fetchone()
        return row[0] if row else None

    @staticmethod
    def set_state(conn, key: str, value: int) -> None:
        conn.execute("INSERT INTO state VALUES (?, ?) ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                     (key, value))

    # --- reads ---------------------------------------------------------------

    def windows(self, limit: int = 30) -> list:
        """Per-window totals across regions, newest last."""
        rows = self.conn.execute(
            """SELECT w.window_ms, w.is_final,
                      SUM(m.page_views) AS page_views, SUM(m.add_to_cart) AS add_to_cart,
                      SUM(m.checkouts) AS checkouts, SUM(m.purchases) AS purchases,
                      ROUND(SUM(m.revenue), 2) AS revenue, SUM(m.late_events) AS late_events,
                      (SELECT COUNT(DISTINCT user_id) FROM window_users u
                        WHERE u.window_ms = w.window_ms) AS active_users
               FROM windows w JOIN window_metrics m USING (window_ms)
               GROUP BY w.window_ms ORDER BY w.window_ms DESC LIMIT ?""", (limit,)).fetchall()
        return [dict(r) for r in reversed(rows)]

    WINDOW_TOTALS = """SELECT window_ms, SUM(page_views) AS page_views, SUM(add_to_cart) AS add_to_cart,
                              SUM(checkouts) AS checkouts, SUM(purchases) AS purchases,
                              SUM(revenue) AS revenue, SUM(late_events) AS late_events
                       FROM window_metrics"""

    def window_totals(self, window_ms: int) -> dict:
        row = self.conn.execute(self.WINDOW_TOTALS + " WHERE window_ms = ? GROUP BY window_ms",
                                (window_ms,)).fetchone()
        return dict(row) if row else None

    def final_windows_before(self, window_ms: int, limit: int) -> list:
        rows = self.conn.execute(
            self.WINDOW_TOTALS + """ WHERE window_ms < ?
                AND window_ms IN (SELECT window_ms FROM windows WHERE is_final = 1)
                GROUP BY window_ms ORDER BY window_ms DESC LIMIT ?""", (window_ms, limit)).fetchall()
        return [dict(r) for r in rows]

    def add_alert(self, window_ms: int, metric: str, value: float, baseline: float, zscore: float) -> None:
        with self.transaction() as conn:
            conn.execute("INSERT OR IGNORE INTO alerts (window_ms, metric, value, baseline, zscore) "
                         "VALUES (?, ?, ?, ?, ?)", (window_ms, metric, value, baseline, zscore))

    def alerts(self, limit: int = 20) -> list:
        rows = self.conn.execute("SELECT * FROM alerts ORDER BY window_ms DESC, metric LIMIT ?", (limit,))
        return [dict(r) for r in rows]

    def by_region(self) -> list:
        rows = self.conn.execute(
            """SELECT region, SUM(page_views) AS page_views, SUM(purchases) AS purchases,
                      ROUND(SUM(revenue), 2) AS revenue
               FROM window_metrics GROUP BY region ORDER BY revenue DESC""").fetchall()
        return [dict(r) for r in rows]

    def totals(self) -> dict:
        row = self.conn.execute(
            """SELECT COALESCE(SUM(page_views), 0) AS page_views, COALESCE(SUM(add_to_cart), 0) AS add_to_cart,
                      COALESCE(SUM(checkouts), 0) AS checkouts, COALESCE(SUM(purchases), 0) AS purchases,
                      ROUND(COALESCE(SUM(revenue), 0), 2) AS revenue,
                      COALESCE(SUM(late_events), 0) AS late_events
               FROM window_metrics""").fetchone()
        out = dict(row)
        out["events"] = out["page_views"] + out["add_to_cart"] + out["checkouts"] + out["purchases"]
        out["too_late"] = self.conn.execute("SELECT COUNT(*) FROM too_late").fetchone()[0]
        out["dead_letters"] = self.conn.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]
        out["final_windows"] = self.conn.execute("SELECT COUNT(*) FROM windows WHERE is_final = 1").fetchone()[0]
        out["conversion_rate"] = round(out["purchases"] / out["page_views"], 4) if out["page_views"] else 0.0
        return out

    def dead_letter_reasons(self) -> dict:
        rows = self.conn.execute("SELECT reason, COUNT(*) FROM dead_letters GROUP BY reason ORDER BY 2 DESC")
        return {r[0]: r[1] for r in rows}

    def close(self) -> None:
        self.conn.close()
