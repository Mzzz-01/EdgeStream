"""Run installed-wheel smoke tests with a disposable Kafka broker and data directory."""

import argparse
import hashlib
import json
import os
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
from pathlib import Path
from urllib.request import urlretrieve
from uuid import uuid4

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient

KAFKA_NAME = "kafka_2.13-4.4.0"
KAFKA_SHA512 = (
    "f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18"
    "e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb"
)


def fetch_kafka(folder):
    archive = folder / f"{KAFKA_NAME}.tgz"
    urlretrieve(f"https://downloads.apache.org/kafka/4.4.0/{archive.name}", archive)
    with archive.open("rb") as source:
        if hashlib.file_digest(source, "sha512").hexdigest() != KAFKA_SHA512:
            raise ValueError("Kafka archive checksum mismatch")
    with tarfile.open(archive) as source:
        source.extractall(folder, filter="data")
    return folder / KAFKA_NAME


def ports():
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]


def java_prefix(kafka):
    if "JAVA_HOME" in os.environ:
        executable = str(Path(os.environ["JAVA_HOME"]) / "bin" / ("java.exe" if os.name == "nt" else "java"))
    else:
        executable = "java"
    return [executable, "-Xms128m", "-Xmx512m", "-cp", str(kafka / "libs" / "*")]


def check(kafka, work):
    from base64 import urlsafe_b64encode

    broker, controller = ports()
    address = f"127.0.0.1:{broker}"
    config = work / "broker.properties"
    config.write_text(
        f"process.roles=broker,controller\nnode.id=1\n"
        f"controller.quorum.bootstrap.servers=127.0.0.1:{controller}\n"
        f"listeners=PLAINTEXT://{address},CONTROLLER://127.0.0.1:{controller}\n"
        f"advertised.listeners=PLAINTEXT://{address}\ncontroller.listener.names=CONTROLLER\n"
        "inter.broker.listener.name=PLAINTEXT\n"
        "offsets.topic.replication.factor=1\ntransaction.state.log.replication.factor=1\n"
        "transaction.state.log.min.isr=1\nlog.dirs=broker-data\n"
        "offsets.topic.num.partitions=5\n",
        encoding="ascii",
    )
    command = java_prefix(kafka)
    cluster = urlsafe_b64encode(uuid4().bytes).decode().rstrip("=")
    subprocess.run(command + ["kafka.tools.StorageTool", "format", "--standalone",
                              "-t", cluster, "-c", str(config)], cwd=work, check=True, timeout=40)
    with (work / "broker.log").open("w") as log:
        server = subprocess.Popen(command + ["kafka.Kafka", str(config)], cwd=work,
                                  stdout=log, stderr=subprocess.STDOUT)
        try:
            admin = AdminClient({"bootstrap.servers":address, "log_level":0})
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline and server.poll() is None:
                try:
                    if admin.list_topics(timeout=1).brokers:
                        break
                except KafkaException:
                    time.sleep(.2)
            else:
                raise RuntimeError("Kafka did not start")
            cases = [("edgestream.run", "advertising", "light", 200, 0),
                     ("edgestream.recovery", "community", "crash-batch", 240, 6)]
            for module, scenario, profile, count, replay in cases:
                output = subprocess.check_output(
                    [sys.executable, "-m", module, scenario, profile, "--broker", address],
                    cwd=work, text=True, timeout=95,
                )
                result = json.loads(output)
                if not (result["result"] == "pass" and result["unique_observed"] == count
                        and result.get("replayed", 0) == replay):
                    raise RuntimeError(f"Unexpected result for {profile}: {result}")
                print(output.strip())
        except Exception:
            log.flush()
            print((work / "broker.log").read_text(errors="replace")[-4000:], file=sys.stderr)
            raise
        finally:
            server.terminate()
            try:
                server.wait(timeout=15)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--kafka-home", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="edgestream-ci-") as temp:
        folder = Path(temp).resolve()
        kafka = args.kafka_home.resolve() if args.kafka_home else fetch_kafka(folder)
        check(kafka, folder)


if __name__ == "__main__":
    main()
