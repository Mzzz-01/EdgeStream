"""Transactional partition progress for a single run-scoped SQLite sink."""


def prepare(db):
    db.execute("""CREATE TABLE IF NOT EXISTS frontier (
        topic TEXT NOT NULL, part INTEGER PRIMARY KEY,
        next_offset INTEGER NOT NULL CHECK(next_offset > 0))""")


def advance(db, topic, rows):
    """Reject gaps, duplicate owners and stale writers inside the effect transaction."""
    if not db.in_transaction:
        raise RuntimeError("Advance requires a write transaction")
    spans = {}
    for _, part, offset in rows:
        start, end = spans.get(part, (offset, offset))
        if offset != end:
            raise ValueError("Non-contiguous batch")
        spans[part] = start, offset + 1
    for part, (start, end) in spans.items():
        if start == 0:
            changed = db.execute("INSERT OR IGNORE INTO frontier VALUES(?,?,?)",
                                 (topic, part, end))
        else:
            changed = db.execute("UPDATE frontier SET next_offset=? "
                                 "WHERE topic=? AND part=? AND next_offset=?",
                                 (end, topic, part, start))
        if changed.rowcount != 1:
            raise ValueError("Stale or missing frontier")


def resume(db, topic, broker, end, width=4):
    """Check the entire unacknowledged interval before allowing a forward seek."""
    result = {}
    for part, offset in broker.items():
        record = db.execute("SELECT topic,next_offset FROM frontier WHERE part=?", (part,)).fetchone()
        if record and record[0] != topic:
            raise ValueError("Foreign topic")
        stop = record[1] if record else 0
        if not 0 <= offset <= stop <= end or stop - offset > 128:
            raise ValueError("Unsafe offset interval")
        for pos in range(offset, stop):
            if not db.execute("SELECT 1 FROM effects WHERE event_id=? AND partition=? AND offset=?",
                              (pos * width + part, part, pos)).fetchone():
                raise ValueError("Missing durable effect")
        result[part] = stop
    if sum(result[p] - broker[p] for p in broker) > 128:
        raise ValueError("Outstanding batch exceeds cap")
    return result
