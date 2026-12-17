import argparse
import json
import os
import time
from contextlib import closing
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, TopicPartition

from .run import write_json
from .sink import open_sink, record

CRASH_CODE = 86
TRANSIENT = {KafkaError._ALL_BROKERS_DOWN, KafkaError._TRANSPORT,
             KafkaError._TIMED_OUT, KafkaError.NETWORK_EXCEPTION}


def worker(args):
    with closing(open_sink(args.folder / "sink.sqlite3")) as db:
        consumer = Consumer({
            "bootstrap.servers": args.broker, "group.id": args.group,
            "auto.offset.reset": "earliest", "enable.auto.commit": False,
            "enable.auto.offset.store": False, "session.timeout.ms": 6000,
            "socket.timeout.ms": 4000, "reconnect.backoff.ms": 100,
        })
        pending = 0
        completed = 0
        offset = 0
        commit_count = 0
        deadline = time.monotonic() + 55
        try:
            consumer.subscribe([args.topic])
            while time.monotonic() < deadline:
                msg = consumer.poll(0.15)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() in TRANSIENT:
                        continue
                    raise RuntimeError(str(msg.error()))
                data = json.loads(msg.value())
                now = time.monotonic_ns()
                offset = msg.offset() + 1
                record(db, (
                    data["event_id"], data["event_type"], msg.key().decode(),
                    msg.partition(), msg.offset(), data["sent_ns"], now,
                    round((now - data["sent_ns"]) / 1e6, 3),
                ), args.worker)
                pending += 1
                completed += 1
                at_checkpoint = args.checkpoint and offset == args.checkpoint
                if at_checkpoint:
                    write_json(args.folder / "checkpoint.json", {
                        "offset_after_effect": offset, "worker_pid": os.getpid(),
                        "event_id": data["event_id"], "ns": time.monotonic_ns(),
                    })
                    if args.fault == "crash":
                        os._exit(CRASH_CODE)
                    while not (args.folder / "commit-go").exists():
                        if time.monotonic() > deadline:
                            raise TimeoutError("Network checkpoint was not released")
                        time.sleep(.02)
                    write_json(args.folder / "commit-start.json", {"ns": time.monotonic_ns()})
                if pending >= args.batch or offset == args.count or at_checkpoint:
                    offsets = consumer.commit(
                        offsets=[TopicPartition(args.topic, 0, offset)], asynchronous=False,
                    )
                    if not offsets or any(item.error for item in offsets):
                        raise RuntimeError(f"Offset commit failed: {offsets}")
                    commit_count += 1
                    pending = 0
                    if at_checkpoint:
                        write_json(args.folder / "commit-end.json", {"ns": time.monotonic_ns()})
                if offset == args.count:
                    write_json(args.folder / f"worker-{args.worker}.json", {
                        "pid": os.getpid(), "completed": completed, "last_offset": offset,
                        "successful_commits": commit_count,
                    })
                    return
            raise TimeoutError(f"Consumer did not reach offset {args.count}. Last offset {offset}.")
        finally:
            consumer.close()


def main():
    parser = argparse.ArgumentParser(description="Run an isolated EdgeStream consumer process.")
    parser.add_argument("broker")
    parser.add_argument("topic")
    parser.add_argument("group")
    parser.add_argument("folder", type=Path)
    parser.add_argument("count", type=int)
    parser.add_argument("batch", type=int)
    parser.add_argument("worker", type=int)
    parser.add_argument("checkpoint", type=int)
    parser.add_argument("fault")
    worker(parser.parse_args())


if __name__ == "__main__":
    main()
