import argparse
import csv
import json
import platform
import random
import re
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, nullcontext
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from uuid import uuid4

from confluent_kafka import ConsumerGroupTopicPartitions, Producer, libversion, version
from confluent_kafka.admin import AdminClient, NewTopic

from .local_link import LocalLink
from .recovery_worker import CRASH_CODE
from . import __version__
from .run import ASSETS, percentile, write_json
from .sink import open_sink, read_rows

PROFILES = {
    "durable-sync": (1, "control"),
    "durable-batch": (32, "control"),
    "crash-sync": (1, "crash"),
    "crash-batch": (32, "crash"),
    "link-batch": (32, "link"),
}
CHECKPOINT = 70


def csv_write(path, rows):
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


class Recovery:
    def __init__(self, args):
        self.started = time.monotonic_ns()
        self.started_utc = datetime.now(timezone.utc).isoformat()
        self.args = args
        self.batch, self.fault = PROFILES[args.profile]
        self.run_id = uuid4().hex[:12]
        self.topic = f"edgestream-{args.scenario}-{self.run_id}"
        self.group = f"lab-{self.run_id}"
        self.folder = (args.out / self.run_id).resolve()
        self.folder.mkdir(parents=True)
        self.sink = self.folder / "sink.sqlite3"
        with closing(open_sink(self.sink)):
            pass
        self.settings = {"bootstrap.servers": args.broker, "socket.timeout.ms": 4000}
        self.samples = []
        self.events = []
        self.acks = []
        self.errors = []
        self.process = None
        self.fault_data = {}
        self.config = json.loads((ASSETS / "examples" / f"{self.args.scenario}.json").read_text())

    def elapsed(self):
        return round((time.monotonic_ns() - self.started) / 1e9, 3)

    def event(self, message):
        self.events.append({"seconds": self.elapsed(), "message": message})

    def snapshot(self, phase):
        with closing(sqlite3.connect(self.sink, timeout=5)) as db:
            seen = db.execute("SELECT count(*) FROM effects").fetchone()[0]
        self.samples.append({
            "seconds": self.elapsed(), "acknowledged": len(self.acks),
            "observed": seen, "outstanding": max(0, len(self.acks) - seen), "p95_ms": None,
        })
        write_json(self.folder / "status.json", {
            "run_id": self.run_id, "scenario": self.args.scenario, "profile": self.args.profile,
            "topic": self.topic, "group": self.group, "partitions": 1,
            "phase": phase, "assignments": {}, "samples": self.samples, "events": self.events,
        })

    def load(self, admin):
        admin.create_topics(
            [NewTopic(self.topic, 1, 1)], operation_timeout=10, request_timeout=12,
        )[self.topic].result()
        producer = Producer({**self.settings, "enable.idempotence": True, "message.timeout.ms": 10000})
        rng = random.Random(self.config["seed"])

        def on_delivery(event_id, error, msg):
            if error:
                self.errors.append(str(error))
            else:
                self.acks.append(dict(event_id=event_id, partition=msg.partition(), offset=msg.offset()))

        for event_id in range(self.args.events):
            key = f"{self.config['key_prefix']}-{rng.randrange(self.config['key_count']):03d}"
            payload = dict(event_id=event_id, event_type=rng.choice(self.config["types"]),
                           sent_ns=time.monotonic_ns())
            producer.produce(self.topic, key=key, value=json.dumps(payload),
                             on_delivery=partial(on_delivery, event_id))
            producer.poll(0)
        outstanding = producer.flush(15)
        if outstanding or self.errors or len(self.acks) != self.args.events:
            raise RuntimeError(f"Kafka did not acknowledge the full input: {self.errors}")
        csv_write(self.folder / "acknowledged.csv", self.acks)
        self.event(f"Kafka acknowledged {len(self.acks)} input events")

    def start_worker(self, index, checkpoint):
        args = [
            sys.executable, "-m", "edgestream.recovery_worker",
            self.args.broker, self.topic, self.group, str(self.folder),
            str(self.args.events), str(self.batch), str(index), str(checkpoint), self.fault,
        ]
        with (self.folder / f"worker-{index}.log").open("wb") as trace:
            self.process = subprocess.Popen(args, stdout=trace, stderr=subprocess.STDOUT)

    def monitor(self, phase, ready):
        deadline = time.monotonic() + 65
        while not ready():
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out while {phase.lower()}")
            self.snapshot(phase)
            time.sleep(.1)

    def require_exit(self, expected, phase):
        self.monitor(phase, lambda: self.process.poll() is not None)
        if self.process.returncode != expected:
            raise RuntimeError(f"Consumer exited with code {self.process.returncode}. See worker log.")

    def committed_offset(self, admin):
        state = admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(self.group)], request_timeout=8,
        )[self.group].result(timeout=9)
        offsets = [part.offset for part in state.topic_partitions
                   if part.topic == self.topic and part.partition == 0]
        return offsets[0] if offsets else 0

    def intercept_crash(self, admin):
        self.require_exit(CRASH_CODE, "Waiting for abrupt exit")
        committed = self.committed_offset(admin)
        checkpoint = json.loads((self.folder / "checkpoint.json").read_text())
        self.fault_data.update(checkpoint=checkpoint, committed_before_recovery=committed,
                               exit_code=self.process.returncode)
        if committed >= checkpoint["offset_after_effect"]:
            raise RuntimeError("The fault did not occur before the Kafka commit")
        self.event(f"Consumer exited with code {CRASH_CODE} after a durable write")
        self.event(f"Kafka still held committed offset {committed}")
        restart = time.monotonic_ns()
        self.start_worker(2, 0)
        self.fault_data["restart_requested_ns"] = restart
        self.event("Started a replacement consumer in the same group")
        self.require_exit(0, "Replaying uncommitted events")
        self.fault_data["replacement_pid"] = json.loads(
            (self.folder / "worker-2.json").read_text(),
        )["pid"]

    def inject_link_fault(self, admin, link):
        checkpoint = self.folder / "checkpoint.json"
        self.monitor("Waiting for link checkpoint", lambda: checkpoint.exists() or self.process.poll() is not None)
        if not checkpoint.exists():
            raise RuntimeError("Consumer closed before reaching the link checkpoint")
        committed = self.committed_offset(admin)
        self.fault_data.update(checkpoint=json.loads(checkpoint.read_text()),
                               committed_before_recovery=committed)
        link.pause()
        try:
            self.fault_data["link_down_ns"] = time.monotonic_ns()
            self.event("Closed the client's existing broker connections and paused new ones")
            (self.folder / "commit-go").touch()
            self.monitor("Broker link paused", lambda: (self.folder / "commit-start.json").exists())
            until = time.monotonic() + .8
            self.monitor("Commit waiting for broker", lambda: time.monotonic() >= until)
            if (self.folder / "commit-end.json").exists():
                raise RuntimeError("Commit succeeded while the link was paused")
        finally:
            link.resume()
            self.fault_data["link_up_ns"] = time.monotonic_ns()
        self.event("Restored the client-to-broker link")
        self.require_exit(0, "Waiting for reconnect and commit")
        self.fault_data.update(
            closed_connections=link.dropped, refused_connections=link.refused,
            commit_start_ns=json.loads((self.folder / "commit-start.json").read_text())["ns"],
            commit_end_ns=json.loads((self.folder / "commit-end.json").read_text())["ns"],
        )

    def finish(self, admin):
        effects = read_rows(self.sink, "effects")
        attempts = read_rows(self.sink, "attempts")
        acknowledged = {(r["event_id"], r["partition"], r["offset"]) for r in self.acks}
        observed = {(r["event_id"], r["partition"], r["offset"]) for r in effects}
        end = max(r["offset"] for r in self.acks) + 1
        offset = self.committed_offset(admin)
        replayed = sum(not r["applied"] for r in attempts)
        latencies = sorted(r["latency_ms"] for r in effects)
        recovery_ns = None
        success = offset == end and end == self.args.events and acknowledged == observed
        if self.fault == "crash":
            recovery_ns = max(a["observed_ns"] for a in attempts) - self.fault_data["restart_requested_ns"]
            success = (success and replayed ==
                       self.fault_data["checkpoint"]["offset_after_effect"] -
                       self.fault_data["committed_before_recovery"] and recovery_ns > 0)
        elif self.fault == "link":
            recovery_ns = self.fault_data["commit_end_ns"] - self.fault_data["link_up_ns"]
            success = success and self.fault_data["closed_connections"] > 0 and recovery_ns > 0 and replayed == 0
        else:
            success = success and replayed == 0
        csv_write(self.folder / "observed.csv", effects)
        csv_write(self.folder / "attempts.csv", attempts)
        self.event("Verified durable effects against Kafka acknowledgements" if success else "Effect or offset check failed")
        summary = {
            "run_id": self.run_id, "version": __version__,
            "started_utc": self.started_utc, "platform": platform.platform(), "python": platform.python_version(),
            "kafka_client": version(), "librdkafka": libversion()[0],
            "scenario": self.args.scenario, "profile": self.args.profile, "measurement": "preloaded_recovery",
            "seed": self.config["seed"], "topic": self.topic, "group": self.group, "planned_events": self.args.events,
            "acknowledged": len(self.acks), "unique_observed": len(effects),
            "delivery_attempts": len(attempts), "replayed": replayed, "offsets_match": acknowledged == observed,
            "commit_batch": self.batch, "p95_ms": percentile(latencies, .95), "p99_ms": percentile(latencies, .99),
            "recovery_ms": round(recovery_ns / 1e6, 3) if recovery_ns is not None else None,
            "fault_data": self.fault_data,
            "partitions": [dict(partition=0, end_offset=end, committed_offset=offset, lag=end-offset)],
            "result": "pass" if success else "fail",
        }
        write_json(self.folder / "summary.json", summary)
        self.snapshot("Complete" if success else "Verification failed")
        print(json.dumps(summary))
        return success

    def execute(self, link):
        admin = AdminClient(self.settings)
        self.snapshot("Preparing test topic")
        try:
            self.load(admin)
            self.start_worker(1, CHECKPOINT if self.fault != "control" else 0)
            if self.fault == "crash":
                self.intercept_crash(admin)
            elif self.fault == "link":
                self.inject_link_fault(admin, link)
                admin = AdminClient(self.settings)
            else:
                self.require_exit(0, "Applying events")
            return self.finish(admin)
        except Exception as error:
            self.event(str(error))
            self.snapshot("Run failed")
            raise
        finally:
            if self.process is not None and self.process.poll() is None:
                self.process.terminate()
                try:
                    self.process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait()


def main():
    parser = argparse.ArgumentParser(description="Validate a durable Kafka consumer on a local test broker.")
    parser.add_argument("scenario", choices=("advertising", "community"))
    parser.add_argument("profile", choices=PROFILES)
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--upstream-port", type=int, help="Loopback port of the isolated link-test broker.")
    parser.add_argument("--events", type=int, default=240)
    parser.add_argument("--out", type=Path, default=Path("runs"))
    args = parser.parse_args()
    address = re.fullmatch(r"127\.0\.0\.1:([0-9]{1,5})", args.broker)
    if address is None or not 1 <= int(address[1]) <= 65535:
        parser.error("Use the IPv4 loopback address of a local test broker.")
    if not CHECKPOINT < args.events <= 5000:
        parser.error(f"Use between {CHECKPOINT + 1} and 5000 events.")
    link = nullcontext()
    if args.profile == "link-batch":
        port = int(address[1])
        if args.upstream_port is None or not 1 <= args.upstream_port <= 65535 or args.upstream_port == port:
            parser.error("Supply a distinct local upstream broker port for the link test.")
        link = LocalLink(port, args.upstream_port)
    elif args.upstream_port is not None:
        parser.error("--upstream-port applies to the link-batch profile.")
    with link as forward:
        return 0 if Recovery(args).execute(forward) else 1


if __name__ == "__main__":
    raise SystemExit(main())
