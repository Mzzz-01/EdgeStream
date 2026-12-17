"""Measure Kafka group takeover with bounded batches and a shared durable sink."""
import argparse
import json
import multiprocessing as mp
import os
import time
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from . import __version__
from .frontier import advance, prepare, resume
from .sink import open_sink

PARTITIONS = 4
CRASH = 86


def budget(policy, remaining, last_ms):
    """Limit the replay window near drain and after slow commits."""
    if remaining < 1 or last_ms < 0:
        raise ValueError("Invalid controller input")
    if policy in ("adaptive", "checkpoint"):
        limit = 16 if last_ms >= 25 or remaining <= 64 else 128 if remaining >= 512 else 32
    else:
        limit = {"sync": 1, "batch": 64}[policy]
    return min(limit, remaining)


def persist(db, rows, worker, topic=None):
    """Persist each effect and its audit row in the same transaction."""
    with db:
        for event, part, offset in rows:
            if event != PARTITIONS * offset + part or not 0 <= part < PARTITIONS or offset < 0:
                raise ValueError("Event identity mismatch")
            inserted = db.execute(
                "INSERT INTO effects VALUES (?, 'sample', 'fixed', ?, ?, 0, 0, 0) "
                "ON CONFLICT(event_id) DO NOTHING", (event, part, offset)
            ).rowcount
            if not inserted:
                prior = db.execute("SELECT partition,offset FROM effects WHERE event_id=?", (event,)).fetchone()
                if prior != (part, offset):
                    raise ValueError("Inconsistent stored identity")
            db.execute("INSERT INTO attempts VALUES(NULL,?,?,?,?,?,?)",
                       (event, part, offset, worker, inserted, time.time_ns()))
        if topic is not None:
            advance(db, topic, rows)


def worker(index, address, topic, path, policy, cutoff, count, ready, start, done):
    client = Consumer({"bootstrap.servers": address, "group.id": topic,
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "auto.offset.reset": "earliest", "session.timeout.ms": 6000,
                       "heartbeat.interval.ms": 1000, "partition.assignment.strategy": "range"})
    owned = set()
    positions = {}
    with (path / f"worker-{index}.jsonl").open("w", buffering=1) as log:
        def emit(**fields):
            print(json.dumps(dict(ns=time.time_ns(), **fields)), file=log, flush=True)

        def assigned(c, parts):
            owned.clear()
            owned.update(p.partition for p in parts)
            positions.clear()
            positions.update((p.partition, max(0, p.offset)) for p in c.committed(parts, timeout=10))
            base = positions.copy()
            if policy == "checkpoint" and parts:
                positions.update(resume(db, topic, base, count // PARTITIONS))
                if positions != base:
                    targets = [TopicPartition(topic, p, o) for p, o in positions.items()]
                    c.assign(targets)
                    ack = c.commit(offsets=targets, asynchronous=False)
                    if len(ack) != len(targets) or any(x.error for x in ack):
                        raise RuntimeError("Recovery commit failed")
            emit(assigned=sorted(owned), offsets=positions, broker=base)
            if len(owned) == 2:
                ready[index].set()

        def revoked(c, parts):
            emit(revoked=sorted(owned))
            owned.clear()
            positions.clear()
            ready[index].clear()

        client.subscribe([topic], on_assign=assigned, on_revoke=revoked, on_lost=revoked)
        processed = 0
        previous = 0
        try:
            with closing(open_sink(path / "sink.db")) as db:
                if policy == "checkpoint":
                    prepare(db)
                while not done.is_set():
                    remaining = sum(count // PARTITIONS - x for x in positions.values())
                    if not remaining:
                        if len(owned) == PARTITIONS and index == 1 and start.is_set():
                            done.set()
                            return
                        msg = client.poll(.1)
                        messages = [] if msg is None else [msg]
                    else:
                        size = budget(policy, remaining, previous)
                        if index == 0:
                            size = min(size, cutoff - processed)
                        messages = client.consume(size, timeout=.15)
                    if not messages:
                        continue
                    if not start.is_set():
                        raise RuntimeError("Unexpected input before group formation")
                    rows = []
                    for msg in messages:
                        if msg.error():
                            raise RuntimeError(msg.error())
                        part, offset = msg.partition(), msg.offset()
                        if positions.get(part) != offset:
                            raise RuntimeError("Non-contiguous partition delivery")
                        rows.append((int(msg.value()), part, offset))
                        positions[part] += 1
                    persist(db, rows, index, topic if policy == "checkpoint" else None)
                    processed += len(rows)
                    if index == 0 and processed == cutoff:
                        emit(crash_after=processed, pending=len(rows), offsets=positions)
                        os._exit(CRASH)
                    before = time.perf_counter()
                    ack = client.commit(offsets=[TopicPartition(topic, p, o) for p,o in positions.items()],
                                        asynchronous=False)
                    previous = (time.perf_counter() - before) * 1000
                    if any(p.error for p in ack):
                        raise RuntimeError("Offset commit failed")
                    emit(batch=len(rows), commit_ms=previous, offsets=positions)
        finally:
            client.close()


def verify(path, count, committed):
    expected = {p: count // PARTITIONS for p in range(PARTITIONS)}
    if committed != expected:
        raise ValueError("Incomplete offsets")
    logs = [[json.loads(x) for x in (path / f"worker-{i}.jsonl").read_text().splitlines()]
            for i in (0, 1)]
    crash = logs[0][-1]
    takeover = next(x for x in logs[1] if len(x.get("assigned", [])) == PARTITIONS and x["ns"] > crash["ns"])
    with closing(open_sink(path / "sink.db")) as db:
        def scalar(query):
            return db.execute(query).fetchone()[0]
        if scalar("PRAGMA integrity_check") != "ok" or scalar("SELECT count(*) FROM effects") != count:
            raise ValueError("Incomplete effects")
        if scalar(f"SELECT count(*) FROM effects WHERE event_id<0 OR event_id>={count} "
                  "OR event_id!=offset*4+partition OR partition NOT BETWEEN 0 AND 3"):
            raise ValueError("Invalid effect")
        if scalar("SELECT count(*) FROM (SELECT event_id FROM attempts GROUP BY event_id "
                  "HAVING sum(applied)!=1 OR count(*)>2)") or scalar("SELECT sum(applied) FROM attempts") != count:
            raise ValueError("Invalid audit")
        if scalar("SELECT count(*) FROM attempts a LEFT JOIN effects e ON e.event_id=a.event_id "
                  "WHERE e.event_id IS NULL OR a.partition!=e.partition OR a.offset!=e.offset "
                  "OR applied NOT IN (0,1)"):
            raise ValueError("Audit identity mismatch")
        replay = scalar("SELECT count(*) FROM attempts WHERE applied=0 AND worker=1")
        skipped = sum(o - takeover["broker"][p] for p, o in takeover["offsets"].items())
        if skipped:
            for p, end in crash["offsets"].items():
                if takeover["offsets"][p] != end:
                    raise ValueError("Incorrect recovery point")
            if dict(db.execute("SELECT part,next_offset FROM frontier")) != expected:
                raise ValueError("Incomplete frontier")
        if replay + skipped != crash["pending"] or scalar("SELECT count(*) FROM attempts") != count + replay:
            raise ValueError("Replay mismatch")
        if scalar("SELECT count(*) FROM attempts WHERE worker=0") != crash["crash_after"]:
            raise ValueError("Unexpected crash position")
    return dict(events=count, replays=replay, skipped=skipped, recovery_commits=int(skipped > 0), extra_effects=0, committed=committed,
                takeover_ms=round((takeover["ns"]-crash["ns"])/1e6, 2),
                commits=sum("batch" in x for log in logs for x in log))


def trial(address, path, policy, cutoff, count):
    if count % PARTITIONS or not 0 < cutoff < count // 2:
        raise ValueError("Use four equal partitions and a cutoff below half the input")
    path.mkdir(parents=True)
    topic = "takeover-" + uuid4().hex
    config = {"bootstrap.servers": address}
    admin = AdminClient(config)
    admin.create_topics([NewTopic(topic, PARTITIONS, 1)])[topic].result(timeout=15)
    open_sink(path / "sink.db").close()
    ctx = mp.get_context("spawn")
    ready = [ctx.Event(), ctx.Event()]
    start, done = ctx.Event(), ctx.Event()
    children = [ctx.Process(target=worker, args=(i, address, topic, path, policy, cutoff,
                                                 count, ready, start, done)) for i in range(2)]
    try:
        for child in children:
            child.start()
        if not all(flag.wait(45) for flag in ready):
            raise TimeoutError("Group formation")
        producer = Producer({**config, "enable.idempotence": True})
        errors = []
        def delivered(err, msg):
            if err:
                errors.append(str(err))
        before = time.monotonic()
        start.set()
        for event in range(count):
            while True:
                try:
                    producer.produce(topic, str(event), partition=event % PARTITIONS, on_delivery=delivered)
                    break
                except BufferError:
                    producer.poll(.05)
            if event % 1000 == 0:
                producer.poll(0)
        if producer.flush(60) or errors:
            raise RuntimeError("Producer delivery failed")
        for child, code in zip(children, (CRASH, 0)):
            child.join(240)
            if child.exitcode != code:
                raise RuntimeError(f"Exit {child.exitcode}, expected {code}")
        elapsed = time.monotonic()-before
        reader = Consumer({**config, "group.id": topic, "enable.auto.commit": False})
        try:
            offsets = reader.committed([TopicPartition(topic,p) for p in range(4)], timeout=10)
        finally:
            reader.close()
        result = verify(path, count, {p.partition:p.offset for p in offsets})
        if json.loads((path / "worker-0.jsonl").read_text().splitlines()[-1])["crash_after"] != cutoff:
            raise RuntimeError("Exit position differs from plan")
        if (policy == "checkpoint") != bool(result["skipped"]) or (result["skipped"] and result["replays"]):
            raise RuntimeError("Unexpected recovery mode")
        result.update(version=__version__, policy=policy, cutoff=cutoff, seconds=round(elapsed, 3))
        (path / "summary.json").write_text(json.dumps(result, indent=2))
        print(result, flush=True)
    finally:
        done.set()
        for child in children:
            if child.is_alive():
                child.terminate()
                child.join(10)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--events", type=int, default=4096)
    parser.add_argument("--cutoff", type=int, default=166)
    parser.add_argument("--policy", choices=["sync","batch","adaptive","checkpoint"], default="adaptive")
    args = parser.parse_args()
    trial(args.broker, args.out, args.policy, args.cutoff, args.events)


if __name__ == "__main__":
    main()
