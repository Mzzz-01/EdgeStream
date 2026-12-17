"""Run-scoped durable effect and delivery audit for the reliability experiment."""

import sqlite3
from contextlib import closing


def open_sink(path):
    db = sqlite3.connect(path, timeout=10)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS effects (
            event_id INTEGER PRIMARY KEY, event_type TEXT NOT NULL, key TEXT NOT NULL,
            partition INTEGER NOT NULL, offset INTEGER NOT NULL, sent_ns INTEGER NOT NULL,
            observed_ns INTEGER NOT NULL, latency_ms REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS attempts (
            seq INTEGER PRIMARY KEY, event_id INTEGER NOT NULL, partition INTEGER NOT NULL,
            offset INTEGER NOT NULL, worker INTEGER NOT NULL, applied INTEGER NOT NULL,
            observed_ns INTEGER NOT NULL
        );
    """)
    return db


def record(db, row, worker):
    event_id, event_type, key, partition, offset, sent_ns, observed_ns, latency_ms = row
    with db:
        inserted = db.execute(
            "INSERT INTO effects VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING",
            row,
        ).rowcount
        if not inserted:
            before = db.execute(
                "SELECT event_type, key, partition, offset, sent_ns FROM effects WHERE event_id = ?",
                (event_id,),
            ).fetchone()
            if before != (event_type, key, partition, offset, sent_ns):
                raise ValueError(f"Conflicting record for event {event_id}")
        db.execute(
            "INSERT INTO attempts (event_id, partition, offset, worker, applied, observed_ns) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (event_id, partition, offset, worker, inserted, observed_ns),
        )


def read_rows(path, table):
    if table not in {"effects", "attempts"}:
        raise ValueError("Unknown sink table")
    order = "event_id" if table == "effects" else "seq"
    with closing(sqlite3.connect(path, timeout=10)) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY {order}")]
