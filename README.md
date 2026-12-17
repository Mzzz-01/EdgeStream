# EdgeStream Reliability Lab 0.4.0

## Cite this version

Zhu, Y. (2026). EdgeStream Reliability Lab: Verified Kafka Consumer Takeover (Version 0.4.0) [Computer software]. Zenodo. [10.5281/zenodo.25359181](https://doi.org/10.5281/zenodo.25359181)

The public MIT source snapshot excludes Git history and workflow files. Third-party notices remain in the archive.

## Consumer group takeover

Use Python 3.12 and Java 21. From the repository root in an activated virtual environment:

```sh
python -m pip install .
python -m unittest discover -s verification
python verification/campaign.py --out results
```

Choose a new output directory each time. Add `--large` to run two million-event cases (one million records each) first. Supply `--kafka-home PATH` to reuse a local Apache Kafka 4.4.0 distribution. Otherwise the script downloads and checks it. For a single trial against a disposable local broker:

```sh
python -m edgestream.takeover --broker 127.0.0.1:9092 --policy checkpoint --events 4096 --cutoff 101 --out single
```

The controller waits for two consumers to own two partitions each. Worker 0 exits after its specified number of durable writes, before the last Kafka commit. Worker 1 must acquire all four partitions and drain the group. Each trial creates a unique topic. Use a disposable broker. Inspect summary.json, worker logs and sink.db directly. The existing dashboard displays the original streaming and recovery profiles.

| Policy | Target records per commit |
| --- | --- |
| sync | 1 |
| batch | 64 |
| adaptive | 128 with at least 512 records remaining, 32 in the middle, 16 at 64 or fewer or after a commit of at least 25 ms |
| checkpoint | Same adaptive schedule plus a durable partition cursor and a checked seek on takeover |

Use `--repeat 3` on the campaign to run three paired trials per cutoff. Batch and sync controls run once. The checkpoint mode updates the partition cursor in the same SQLite transaction as the effects and attempt ledger. A new owner checks every identity between the broker position and the cursor before assigning offsets and committing recovery. A missing effect, stale writer or gap aborts the run. Each topic requires a fresh sink. Do not reuse this protocol for external side effects or an unshared database.

In summary.json, replays counts suppressed sink attempts and skipped counts verified positions bypassed on recovery. Add commits and recovery_commits for all successful offset calls. Takeover timing includes validation and recovery acknowledgement for checkpoint. A forward seek cannot establish that Kafka did no internal fetching.

Remaining work is calculated from the known synthetic partition lengths. Partial polls and the forced cutoff can shorten batches. A larger batch may reduce commits while increasing replay exposure. Compare actual counts across policies at the same cutoff. Takeover time runs from the pre-exit log to the survivor's full assignment after offset lookup. Total time includes publication, recovery and process shutdown.

The verifier checks committed offsets, SQLite integrity, event identity and one applied attempt per event. Synthetic integer IDs map to partition and offset within a fresh topic. The test uses one broker and shared local storage. It does not measure broker replication, long-term availability, or external side effects. Timing measurements depend on host scheduling and session timeout.


This local prototype uses Apache Kafka to run reproducible advertising and community event streams. Workloads are synthetic. The dashboard shows reported metrics from the broker-backed runs and offers JSON and CSV downloads.

## Run locally

Use Python 3.12 and Apache Kafka 4.4.0. For an existing local Kafka instance, pass its address in `--broker`. The included Compose configuration starts the official single-broker image on loopback.

```text
docker compose up -d
python -m venv .venv
```

Activate the virtual environment with `source .venv/bin/activate` on macOS or Linux, or run `.venv\Scripts\Activate.ps1` in PowerShell. Then install the pinned client and run a scenario.

```text
python -m pip install -r requirements.txt
python -m edgestream.run advertising light
python -m edgestream.run community restart
python -m edgestream.serve
```

Open http://127.0.0.1:8765 and select a run. Start the dashboard in a separate terminal to watch updated samples while a run is active. Add `--port` to the dashboard command if port 8765 is in use. Stop the dashboard with Ctrl+C. Use `docker compose down` when you no longer need the test broker. Keep Kafka and the dashboard on the local machine.

## Experiment profiles

| Profile | Events | Offered events/s | Partitions | Consumers | Condition |
| --- | ---: | ---: | ---: | ---: | --- |
| light | 200 | 200 | 2 | 1 | Steady stream |
| medium | 800 | 800 | 2 | 1 | Steady stream |
| higher | 3,000 | 3,000 | 2 | 1 | Steady stream |
| scaled | 3,000 | 3,000 | 4 | 2 | Changed topology |
| restart | 800 | 800 | 2 | 1 | Close the consumer after committing the first half, publish the second half, then rejoin and drain |

The restart profile measures graceful consumer restart. It keeps the broker running throughout. Both scenarios use the same processing structure and seeded synthetic event names and keys. Their results do not measure a real advertising auction, a notification delivery system or a production service.

Each experiment creates a distinct topic and group. When reusing a broker, topics persist according to that broker's storage policy. Run only against a test broker on which topic creation is authorized.

## Read the output

`runs/<run-id>/summary.json` records the scenario, environment, counts, nearest-rank p50/p95/p99, restart time and final Kafka offsets. `observed.csv` and `acknowledged.csv` allow readers to join records on event ID, partition and offset. `status.json` contains successive samples and state changes.

Latency starts just before submitting the event to the producer and ends at the first consumer poll that observes the record, measured using the same machine's monotonic clock. Throughput divides the observed unique count by elapsed time from the start of production until the last observation. The dashboard's sampled backlog is the acknowledgement count minus the count of unique observed event IDs, clamped at zero. Final partition lag instead comes from Kafka log-end offsets and committed group offsets. Restart recovery runs from the request to reopen the consumer to the last unique event observation.

The 0.3.0 verification used the official Kafka archive with Java 21 on Windows Server 2025 and Ubuntu 24.04 hosted runner VMs, with additional macOS arm64 confirmation. Docker Compose is an optional setup path. The edgestream/assets/notices directory records upstream terms. Kafka, Java and the Python dependency are obtained separately.

### Reproduce the verified macOS broker setup without Docker

Get the [Kafka 4.4.0 binary distribution](https://downloads.apache.org/kafka/4.4.0/) and a Java 21 runtime. Verify the archive against Apache's SHA-512 file. Work in a new directory and unpack the distribution there. Set `JAVA_HOME` to the Java installation; on macOS this is the JDK or JRE bundle's `Contents/Home` folder. In the commands below, replace the relative distribution path if needed.

```sh
KAFKA_DIST="$PWD/kafka_2.13-4.4.0"
sed -E 's/^listeners=.*/listeners=PLAINTEXT:\/\/127.0.0.1:19092,CONTROLLER:\/\/127.0.0.1:19093/;s/^advertised.listeners=.*/advertised.listeners=PLAINTEXT:\/\/127.0.0.1:19092/;s/localhost:9093/127.0.0.1:19093/g;s|^log.dirs=.*|log.dirs=kafka-data|' "$KAFKA_DIST/config/server.properties" > server.properties
"$KAFKA_DIST/bin/kafka-storage.sh" format --standalone -t "$("$KAFKA_DIST/bin/kafka-storage.sh" random-uuid)" -c "$PWD/server.properties"
"$KAFKA_DIST/bin/kafka-server-start.sh" "$PWD/server.properties"
```

Keep the broker running. From the EdgeStream directory in another terminal, activate the virtual environment and add `--broker 127.0.0.1:19092` to both example commands above. Format storage only for the new test directory. When reusing its data, restart the broker with the same configuration.

## Durable recovery experiments in 0.2.0

The new experiment records each effect and delivery attempt in the same local SQLite transaction. The effect table has one row per event ID. Kafka can deliver an uncommitted record again after a crash. When its stored payload and Kafka coordinates match, the consumer records the attempt without applying a second effect. An inconsistent record with the same ID causes the experiment to fail.

Run the controlled process-exit case on the same local test broker:

```text
python -m edgestream.recovery advertising crash-batch --broker 127.0.0.1:19092
python -m edgestream.recovery community crash-sync --broker 127.0.0.1:19092
python -m edgestream.serve
```

`durable-sync` commits each Kafka offset. `durable-batch` commits every 32 deliveries and at the end. Their corresponding crash cases deliberately exit the child process after writing the 70th effect and before committing offset 70. The parent records the committed offset, starts a new child with the same group ID and compares the durable effects against producer acknowledgements. Each run has a new topic, group and SQLite file.

`link-batch` uses a dedicated broker bound to loopback on port 19094. Configure that broker to advertise the relay endpoint 127.0.0.1:19095 and use a separate controller port and data directory. With the existing non-Docker instructions, change the Kafka listener to 19094, the advertised port to 19095, the controller port to 19096 in both controller settings, and the data directory to a new test path. Leave port 19095 free for the relay started by the command:

```text
python -m edgestream.recovery community link-batch --broker 127.0.0.1:19095 --upstream-port 19094
```

The relay closes the experiment's client-to-broker sockets and rejects new connections during the pause. The consumer attempts the checkpoint commit while the relay is paused. The measured link recovery ends when that commit succeeds after reconnect. Crash recovery instead ends when the replacement consumer applies the last event. The dashboard labels the cases separately. Their preloaded queue-to-effect latency includes queue time and group assignment. It has a different measurement window from streaming latency.

Compare `acknowledged.csv` and `observed.csv` by event ID, partition and offset. In `attempts.csv`, `applied=0` identifies a recognized replay. Crash results preserve the expected child exit code, committed offset before restart and replacement process ID. Limits include a single partition and one active durable consumer per run, local disk and an unchanged broker process.

For a longer streaming trial, run `python -m edgestream.run advertising soak --broker 127.0.0.1:19092`. The profile offers 30,000 records over about 60 seconds, with four partitions and two consumers. Streaming results and durable recovery results are separate measurements.

### Install the wheel

With the supplied wheel and Python 3.12, run `python -m pip install <wheel-file>` inside a virtual environment. The wheel includes the dashboard, both workloads and upstream notices. Kafka remains a separate installation. Use `edgestream-run`, `edgestream-recovery` and `edgestream-serve`, or the equivalent module commands shown above. Results default to the `runs` folder in the directory where a command runs.

The 0.3.0 portable campaign uses `verification/platform_run.py`. After wheel installation, pass `--wheel <wheel-file> --out <new-directory>` to verify the installed copy. A separate disposable broker is started for client-link interruption.
