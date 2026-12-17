import argparse
import csv
import json
import math
import platform
import random
import threading
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from queue import Queue
from uuid import uuid4

from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition, libversion, version
from confluent_kafka.admin import AdminClient, NewTopic

from . import __version__

ASSETS = Path(__file__).resolve().parent / "assets"
PROFILES = {
    "light": (200, 200, 2, 1),
    "medium": (800, 800, 2, 1),
    "higher": (3000, 3000, 2, 1),
    "scaled": (3000, 3000, 4, 2),
    "restart": (800, 800, 2, 1),
    "soak": (30000, 500, 4, 2),
}


def write_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    for attempt in range(8):
        try:
            temporary.replace(path)
            return
        except PermissionError:
            if attempt == 7:
                raise
            time.sleep(.01 * (attempt + 1))


def percentile(values, fraction):
    if not values:
        return None
    return round(values[math.ceil(len(values) * fraction) - 1], 3)


class Run:
    def __init__(self, args):
        self.args = args
        self.scenario = args.scenario
        self.count, self.rate, self.partitions, self.workers = PROFILES[args.profile]
        self.config = json.loads((ASSETS / "examples" / f"{self.scenario}.json").read_text())
        self.random = random.Random(self.config["seed"])
        self.run_id = uuid4().hex[:12]
        self.topic = f"edgestream-{self.scenario}-{self.run_id}"
        self.group = f"lab-{self.run_id}"
        self.folder = args.out / self.run_id
        self.folder.mkdir(parents=True)
        self.connection = {"bootstrap.servers": args.broker}
        self.rows = []
        self.acks = []
        self.assignments = {}
        self.timeline = []
        self.events = []
        self.errors = Queue()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.threads = []
        self.started = time.monotonic()
        self.started_utc = datetime.now(timezone.utc).isoformat()
        self.outage_ms = None
        self.recovery_ms = None
        self.restart_at = None
        self.phase = "Initializing"
        self.last_sample = -1.0

    def elapsed(self):
        return time.monotonic() - self.started

    def event(self, message):
        self.events.append({"seconds":round(self.elapsed(), 3), "message":message})

    def snapshot(self, force=False):
        now = self.elapsed()
        if not force and now - self.last_sample < 0.1:
            return
        self.last_sample = now
        with self.lock:
            observed = len({row["event_id"] for row in self.rows})
            acknowledged = len(self.acks)
            assignments = dict(self.assignments)
            latencies = sorted(row["latency_ms"] for row in self.rows)
        self.timeline.append({
            "seconds": round(now, 3), "acknowledged": acknowledged, "observed": observed,
            "outstanding": max(0, acknowledged - observed), "p95_ms": percentile(latencies, .95),
        })
        write_json(self.folder / "status.json", dict(
            run_id=self.run_id, scenario=self.scenario, profile=self.args.profile,
            topic=self.topic, group=self.group, partitions=self.partitions,
            phase=self.phase, assignments=assignments, samples=self.timeline, events=self.events,
        ))

    def worker(self, index, ready):
        consumer = Consumer({
            **self.connection, "group.id": self.group,
            "auto.offset.reset": "earliest", "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        })

        def on_assign(_, partitions):
            with self.lock:
                self.assignments[str(index)] = [item.partition for item in partitions]
            ready.set()

        def on_revoke(_, partitions):
            with self.lock:
                self.assignments.pop(str(index), None)

        offsets = {}
        try:
            consumer.subscribe([self.topic], on_assign=on_assign, on_revoke=on_revoke,
                               on_lost=on_revoke)
            while not self.stop.is_set():
                message = consumer.poll(0.1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                event = json.loads(message.value())
                seen_ns = time.monotonic_ns()
                row = dict(event_id=event["event_id"], event_type=event["event_type"],
                           key=message.key().decode(), partition=message.partition(),
                           offset=message.offset(), worker=index, sent_ns=event["sent_ns"],
                           observed_ns=seen_ns,
                           latency_ms=round((seen_ns - event["sent_ns"]) / 1e6, 3))
                with self.lock:
                    self.rows.append(row)
                offsets[message.partition()] = message.offset() + 1
            if offsets:
                requested = [TopicPartition(self.topic, p, o) for p, o in offsets.items()]
                committed = consumer.commit(offsets=requested, asynchronous=False)
                if any(item.error for item in committed):
                    raise RuntimeError(f"Commit failed: {committed}")
        except Exception as error:
            self.errors.put(error)
        finally:
            consumer.close()

    def check_workers(self):
        if not self.errors.empty():
            raise RuntimeError("Consumer error") from self.errors.get()

    def start_workers(self):
        self.stop.clear()
        ready = [threading.Event() for _ in range(self.workers)]
        for index, signal in enumerate(ready, 1):
            thread = threading.Thread(target=self.worker, args=(index, signal), daemon=True)
            self.threads.append(thread)
            thread.start()
        deadline = time.monotonic() + 20
        while not all(signal.is_set() for signal in ready):
            self.check_workers()
            if time.monotonic() > deadline:
                raise TimeoutError("Consumer assignment timed out")
            self.snapshot()
            time.sleep(.025)
        self.snapshot(force=True)

    def stop_workers(self):
        self.stop.set()
        for thread in self.threads:
            thread.join(timeout=15)
        if any(thread.is_alive() for thread in self.threads):
            raise TimeoutError("Consumer shutdown timed out")
        self.threads.clear()
        self.check_workers()

    def produce(self, producer, first, last):
        start = time.monotonic()

        def acknowledged(event_id, error, message):
            if error:
                self.errors.put(RuntimeError(str(error)))
            else:
                with self.lock:
                    self.acks.append(dict(event_id=event_id,
                                          partition=message.partition(), offset=message.offset()))

        for index in range(first, last):
            remaining = start + (index - first) / self.rate - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
            key = f"{self.config['key_prefix']}-{self.random.randrange(self.config['key_count']):03d}"
            kind = self.random.choice(self.config["types"])
            data = json.dumps(dict(event_id=index, event_type=kind, sent_ns=time.monotonic_ns()))
            producer.produce(self.topic, key=key, value=data, on_delivery=partial(acknowledged, index))
            producer.poll(0)
            self.snapshot()
            self.check_workers()
        if producer.flush(10):
            raise TimeoutError("Kafka left messages unacknowledged")
        self.snapshot(force=True)
        self.check_workers()

    def wait_for(self, count):
        timeout = time.monotonic() + 20
        while True:
            self.check_workers()
            with self.lock:
                observed = len({row["event_id"] for row in self.rows})
            if observed >= count:
                return
            if time.monotonic() > timeout:
                raise TimeoutError(f"Received {observed} of {count} events")
            self.snapshot()
            time.sleep(.025)

    def final_offsets(self, admin):
        offsets = admin.list_consumer_group_offsets([
            ConsumerGroupTopicPartitions(self.group)
        ])[self.group].result(timeout=10).topic_partitions
        reader = Consumer({**self.connection, "group.id": f"{self.group}-audit"})
        try:
            result = []
            committed = {point.partition: point.offset for point in offsets if point.topic == self.topic}
            for index in range(self.partitions):
                _, end = reader.get_watermark_offsets(TopicPartition(self.topic, index), timeout=5)
                offset = committed.get(index)
                result.append(dict(partition=index, end_offset=end, committed_offset=offset,
                                   lag=end - (offset or 0)))
            return result
        finally:
            reader.close()

    def execute(self):
        admin = AdminClient(self.connection)
        producer = Producer({**self.connection, "enable.idempotence": True, "linger.ms": 5,
                             "message.timeout.ms": 10000})
        try:
            admin.create_topics([NewTopic(self.topic, self.partitions, 1)],
                                operation_timeout=10, request_timeout=15)[self.topic].result()
            self.start_workers()
            self.phase = "Streaming"
            self.event("Consumers assigned")
            start = time.monotonic()
            if self.args.profile == "restart":
                midpoint = self.count // 2
                self.produce(producer, 0, midpoint)
                self.wait_for(midpoint)
                self.stop_workers()
                stopped = time.monotonic()
                self.phase = "Consumers stopped"
                self.event("Consumers closed after committing the first half")
                self.produce(producer, midpoint, self.count)
                self.outage_ms = round((time.monotonic() - stopped) * 1000, 3)
                self.restart_at = time.monotonic()
                self.phase = "Rejoining group"
                self.event("Restart requested with the same group ID")
                self.start_workers()
            else:
                self.produce(producer, 0, self.count)
            self.wait_for(self.count)
            all_seen_ns = max(row["observed_ns"] for row in self.rows)
            delivery_time = all_seen_ns / 1e9 - start
            if self.restart_at is not None:
                self.recovery_ms = round((all_seen_ns / 1e9 - self.restart_at) * 1000, 3)
                self.event("All unique events observed after restart")
            self.stop_workers()
            partition_offsets = self.final_offsets(admin)
            latencies = sorted(row["latency_ms"] for row in self.rows)
            unique = {row["event_id"] for row in self.rows}
            missing = sorted(set(range(self.count)) - unique)
            duplicates = len(self.rows) - len(unique)
            ack_offsets = {(row["event_id"], row["partition"], row["offset"]) for row in self.acks}
            observed_offsets = {(row["event_id"], row["partition"], row["offset"]) for row in self.rows}
            passed = (len(self.acks) == self.count and not missing and not duplicates
                      and ack_offsets == observed_offsets and all(row["lag"] == 0 for row in partition_offsets))
            self.snapshot(force=True)
            summary = dict(
                run_id=self.run_id, version=__version__,
                started_utc=self.started_utc, platform=platform.platform(), python=platform.python_version(),
                kafka_client=version(), librdkafka=libversion()[0], scenario=self.scenario,
                profile=self.args.profile, seed=self.config["seed"], planned_events=self.count,
                offered_rate=self.rate, partition_count=self.partitions, consumer_count=self.workers,
                topic=self.topic, group=self.group, acknowledged=len(self.acks), unique_observed=len(unique),
                missing_ids=missing, duplicate_observations=duplicates, offsets_match=ack_offsets == observed_offsets,
                processed_per_second=round(len(unique) / delivery_time, 2),
                p50_ms=percentile(latencies, .50), p95_ms=percentile(latencies, .95),
                p99_ms=percentile(latencies, .99), max_outstanding=max(s["outstanding"] for s in self.timeline),
                planned_outage_ms=self.outage_ms, recovery_ms=self.recovery_ms,
                partitions=partition_offsets, result="pass" if passed else "fail",
            )
            for filename, rows in (("observed.csv", self.rows), ("acknowledged.csv", self.acks)):
                if rows:
                    with (self.folder / filename).open("w", newline="") as stream:
                        writer = csv.DictWriter(stream, rows[0])
                        writer.writeheader()
                        writer.writerows(rows)
            write_json(self.folder / "summary.json", summary)
            self.phase = "Complete" if passed else "Verification failed"
            self.snapshot(force=True)
            print(json.dumps(summary))
            return passed
        except Exception as error:
            self.phase = "Run failed"
            self.event(str(error))
            self.snapshot(force=True)
            raise
        finally:
            if self.threads:
                self.stop_workers()


def main():
    parser = argparse.ArgumentParser(description="Run a local EdgeStream experiment on Kafka.")
    parser.add_argument("scenario", choices=("advertising", "community"))
    parser.add_argument("profile", choices=PROFILES)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--out", type=Path, default=Path("runs"))
    return 0 if Run(parser.parse_args()).execute() else 1


if __name__ == "__main__":
    raise SystemExit(main())
