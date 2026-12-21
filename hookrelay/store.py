import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    body BLOB NOT NULL,
    content_type TEXT,
    received_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS deliveries (
    id INTEGER PRIMARY KEY,
    event_id INTEGER NOT NULL REFERENCES events (id),
    url TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL,
    last_error TEXT
);

CREATE INDEX IF NOT EXISTS deliveries_due ON deliveries (status, next_attempt_at);
"""


def connect(path):
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    return db


def init(path):
    with connect(path) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)
    db.close()


def add_event(db, source, body, content_type, urls):
    now = time.time()
    with db:
        cur = db.execute(
            "INSERT INTO events (source, body, content_type, received_at) VALUES (?, ?, ?, ?)",
            (source, body, content_type, now),
        )
        db.executemany(
            "INSERT INTO deliveries (event_id, url, next_attempt_at) VALUES (?, ?, ?)",
            [(cur.lastrowid, url, now) for url in urls],
        )
    return cur.lastrowid


def get_event(db, event_id):
    return db.execute("SELECT * FROM events WHERE id = ?", (event_id,)).fetchone()


def claim(db, limit, lease=60):
    # Claiming pushes next_attempt_at forward instead of setting a 'sending' status,
    # so if a worker dies mid-batch its deliveries become due again after the lease.
    now = time.time()
    with db:
        return db.execute(
            """
            UPDATE deliveries SET next_attempt_at = ?
            WHERE id IN (
                SELECT id FROM deliveries
                WHERE status = 'pending' AND next_attempt_at <= ?
                ORDER BY next_attempt_at
                LIMIT ?
            )
            RETURNING id, event_id, url, attempts
            """,
            (now + lease, now, limit),
        ).fetchall()


def mark_delivered(db, delivery_id):
    with db:
        db.execute(
            "UPDATE deliveries SET status = 'delivered', attempts = attempts + 1, last_error = NULL"
            " WHERE id = ?",
            (delivery_id,),
        )


def mark_failed(db, delivery_id, error, retry_at):
    status = "pending" if retry_at else "failed"
    with db:
        db.execute(
            "UPDATE deliveries SET status = ?, attempts = attempts + 1, last_error = ?,"
            " next_attempt_at = COALESCE(?, next_attempt_at) WHERE id = ?",
            (status, error, retry_at, delivery_id),
        )


def list_deliveries(db, status=None, limit=100):
    q = (
        "SELECT d.id, d.event_id, e.source, d.url, d.status, d.attempts, d.next_attempt_at,"
        " d.last_error FROM deliveries d JOIN events e ON e.id = d.event_id"
    )
    args = []
    if status:
        q += " WHERE d.status = ?"
        args.append(status)
    q += " ORDER BY d.id DESC LIMIT ?"
    args.append(limit)
    return [dict(r) for r in db.execute(q, args)]


def requeue(db, delivery_id):
    with db:
        cur = db.execute(
            "UPDATE deliveries SET status = 'pending', attempts = 0, next_attempt_at = ?"
            " WHERE id = ? AND status = 'failed'",
            (time.time(), delivery_id),
        )
    return cur.rowcount == 1
