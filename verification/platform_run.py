"""Verify an installed EdgeStream wheel in a fresh host broker and preserve evidence."""

import argparse
import base64
import hashlib
import json
import os
import platform
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from importlib.metadata import version
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen
from uuid import uuid4

from confluent_kafka import KafkaException, libversion
from confluent_kafka.admin import AdminClient

from smoke import fetch_kafka, java_prefix


def free_ports(count):
    from contextlib import ExitStack

    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for item in sockets:
            item.bind(("127.0.0.1", 0))
        return [item.getsockname()[1] for item in sockets]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=10)


@contextmanager
def broker(kafka, work, evidence, link=False):
    listener, controller, relay = free_ports(3)
    advertised = relay if link else listener
    endpoint = f"127.0.0.1:{advertised}"
    work.mkdir()
    config = work / "broker.properties"
    config.write_text(
        f"process.roles=broker,controller\nnode.id=1\n"
        f"controller.quorum.bootstrap.servers=127.0.0.1:{controller}\n"
        f"listeners=PLAINTEXT://127.0.0.1:{listener},CONTROLLER://127.0.0.1:{controller}\n"
        f"advertised.listeners=PLAINTEXT://{endpoint}\ncontroller.listener.names=CONTROLLER\n"
        "inter.broker.listener.name=PLAINTEXT\n"
        "offsets.topic.replication.factor=1\ntransaction.state.log.replication.factor=1\n"
        "transaction.state.log.min.isr=1\nlog.dirs=broker-data\n"
        "offsets.topic.num.partitions=5\n",
        encoding="ascii",
    )
    label = "link" if link else "direct"
    (evidence / f"{label}-broker.properties").write_bytes(config.read_bytes())
    command = java_prefix(kafka)
    cluster = base64.urlsafe_b64encode(uuid4().bytes).decode().rstrip("=")
    with (evidence / f"{label}-broker.log").open("wb") as log:
        subprocess.run(command + ["kafka.tools.StorageTool", "format", "--standalone",
                                  "-t", cluster, "-c", str(config)], cwd=work, check=True,
                       stdout=log, stderr=subprocess.STDOUT, timeout=50)
        server = subprocess.Popen(command + ["kafka.Kafka", str(config)], cwd=work,
                                  stdout=log, stderr=subprocess.STDOUT)
        try:
            admin = AdminClient({"bootstrap.servers":f"127.0.0.1:{listener}","log_level":0})
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline and server.poll() is None:
                try:
                    if admin.list_topics(timeout=1).brokers:
                        break
                except KafkaException:
                    time.sleep(.2)
            else:
                raise RuntimeError("Kafka did not start")
            yield endpoint, (["--upstream-port",str(listener)] if link else [])
        finally:
            stop(server)


def trial(work, evidence, endpoint, flags, scenario, profile, module):
    stamp = evidence / f"{scenario}-{profile}"
    args = [sys.executable,"-m",module,scenario,profile,"--broker",endpoint,
            "--out",str(evidence/"trials"),*flags]
    result = subprocess.run(args,cwd=work,capture_output=True,timeout=130)
    stamp.with_suffix(".stdout").write_bytes(result.stdout)
    stamp.with_suffix(".stderr").write_bytes(result.stderr)
    if result.returncode:
        raise RuntimeError(f"{scenario}/{profile} failed: {result.stderr[-2000:]!r}")
    row = json.loads(result.stdout)
    expected_replays = {"crash-sync":1,"crash-batch":6}.get(profile,0)
    count = row["planned_events"]
    if not (row["result"] == "pass" and row["unique_observed"] == count
            and row.get("replayed",0) == expected_replays and row["offsets_match"]
            and all(point["lag"] == 0 for point in row["partitions"])):
        raise RuntimeError(f"{scenario}/{profile} result mismatch: {row}")
    with (evidence/"runs.ndjson").open("a",encoding="utf-8") as out:
        out.write(json.dumps(row)+"\n")
    print(json.dumps(row),flush=True)
    return row


def dashboard(work, evidence, result):
    port, = free_ports(1)
    cmd = [sys.executable,"-m","edgestream.serve","--port",str(port),"--out",str(evidence/"trials")]
    with (evidence/"dashboard.log").open("wb") as log:
        server = subprocess.Popen(cmd,cwd=work,stdout=log,stderr=subprocess.STDOUT)
        try:
            root = f"http://127.0.0.1:{port}"
            deadline = time.monotonic()+15
            while time.monotonic()<deadline and server.poll() is None:
                try:
                    with urlopen(root+"/",timeout=1) as response:
                        body=response.read()
                    if b"Event stream monitor" in body:
                        break
                except URLError:
                    time.sleep(.15)
            else:
                raise RuntimeError("Dashboard did not start")
            base=f"/api/runs/{result['run_id']}/"
            for url in ("/screen.js","/screen.css","/api/runs",base+"summary.json",base+"attempts.csv"):
                with urlopen(root+url,timeout=5) as reply:
                    payload=reply.read()
                    if url.endswith("summary.json") and json.loads(payload)!=result:
                        raise RuntimeError("Dashboard returned a different experiment")
                    if url.endswith("attempts.csv") and len(payload.splitlines())!=result["delivery_attempts"]+1:
                        raise RuntimeError("Dashboard returned an incomplete CSV")
            (evidence/"dashboard.json").write_text(json.dumps(dict(result="pass",run_id=result["run_id"],
                checks=["HTML","JavaScript","CSS","run list","summary JSON","attempts CSV"])),encoding="utf-8")
        finally:
            stop(server)


def campaign(args, work):
    out=args.out.resolve()
    out.mkdir()
    java = subprocess.run(java_prefix(Path())[:1]+["-version"],check=True,capture_output=True,text=True)
    (out/"environment.json").write_text(json.dumps(dict(
        os=platform.system(), os_release=platform.release(), os_version=platform.version(),
        machine=platform.machine(), python=platform.python_version(), sqlite=sqlite3.sqlite_version,
        java=java.stderr.strip(), kafka="4.4.0", librdkafka=libversion()[0],
        wheel_version=version("edgestream-reliability-lab"), wheel_sha256=hashlib.sha256(args.wheel.read_bytes()).hexdigest(),
        runner_image=os.environ.get("ImageOS"), runner_image_version=os.environ.get("ImageVersion"),
        github_run=os.environ.get("GITHUB_RUN_ID"), source_sha=os.environ.get("GITHUB_SHA"),
    ),indent=2),encoding="utf-8")
    kafka=args.kafka_home.resolve() if args.kafka_home else fetch_kafka(work)
    with broker(kafka,work/"direct",out) as (endpoint,extra):
        for scenario in ("advertising","community"):
            for profile in ("light","soak"):
                if not args.quick or profile=="light":
                    trial(work,out,endpoint,extra,scenario,profile,"edgestream.run")
            for profile in ("durable-sync","durable-batch","crash-sync","crash-batch"):
                if not args.quick or profile=="crash-batch":
                    crash=trial(work,out,endpoint,extra,scenario,profile,"edgestream.recovery")
    with broker(kafka,work/"link",out,link=True) as (endpoint,extra):
        for scenario in ("advertising","community"):
            trial(work,out,endpoint,extra,scenario,"link-batch","edgestream.recovery")
    dashboard(work,out,crash)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--out",type=Path,required=True)
    parser.add_argument("--wheel",type=Path,required=True)
    parser.add_argument("--kafka-home",type=Path)
    parser.add_argument("--quick",action="store_true")
    args=parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="eds-") as folder:
        campaign(args,Path(folder).resolve())


if __name__=="__main__":
    main()
