# FleetStream Spark Kafka Smoke Test

This is a host-run PySpark Structured Streaming check. It reads Kafka's binary key and value, casts them to strings, keeps the source metadata, and prints a small number of unmodified payloads to Spark's console sink. It does not parse or validate telemetry JSON.

## Runtime and compatibility

- Apache Spark / PySpark: **4.3.0**.
- Spark's Scala binary version: **2.13**.
- Kafka connector: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0`, loaded through Spark's `spark.jars.packages` setting.
- Python: use **3.12** (Spark 4.3 supports Python 3.11+).
- Java: use **17 or 21**. Spark 4.3's supported Java versions are 17, 21, and 25. The inspected development machine has Java 22, which is outside that supported set; set `JAVA_HOME` to a JDK 17 or 21 before running.

Spark 4.3 is compiled for Scala 2.13, and its Kafka integration guide specifies the matching `_2.13` artifact at the same Spark version. See the [Spark 4.3 overview](https://spark.apache.org/docs/4.3.0/) and [Kafka integration guide](https://spark.apache.org/docs/4.3.0/streaming/structured-streaming-kafka-integration.html).

## Install

From the repository root, select installed Python 3.12 and a JDK 17 or 21. On macOS with Homebrew, for example:

```bash
brew install python@3.12 openjdk@21
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
python3.12 --version

python3.12 -m venv processing/.venv
source processing/.venv/bin/activate
python -m pip install --upgrade pip
python -m pip install -r processing/requirements.txt
```

PySpark and the Kafka connector JAR are pinned to Spark 4.3.0. The connector is resolved from Maven Central when the app starts, so first startup requires network access. `requirements.txt` pins PySpark; its package metadata selects its compatible Py4J dependency.

Run the fast unit tests without needing Java or PySpark installed:

```bash
python -m unittest discover -s processing/tests -v
```

## Run the smoke test

Start the existing KRaft broker from the repository root:

```bash
docker compose up -d kafka
docker compose ps
```

The host process connects to the Compose external listener at `localhost:9092`. Containers on the Compose network use `kafka:29092` instead.

Run the application with a new checkpoint location. The default is `earliest`, `maxOffsetsPerTrigger=15000`, local `local[4]`, and an AvailableNow trigger that terminates after currently available input is consumed:

```bash
source processing/.venv/bin/activate
python processing/kafka_smoke_test.py \
  --bootstrap-servers localhost:9092 \
  --topic fleetstream.telemetry.raw \
  --checkpoint-location "processing/.checkpoints/manual-$(date -u +%Y%m%dT%H%M%SZ)"
```

Output includes `vehicle_key`, the complete unmodified JSON `payload`, topic, partition, offset, and Kafka record timestamp. `--sample-rows` controls console display only; the summary on stderr reports total input records across unique completed micro-batch IDs. A non-empty checkpoint resumes prior offsets; `startingOffsets` applies only to a new checkpoint. Keep checkpoints when resuming, and choose a fresh path when intentionally rereading from earliest. The application does not remove or reset checkpoint data; Spark writes query progress to the selected checkpoint and resumes it when reused.

Optional continuous processing-time mode:

```bash
python processing/kafka_smoke_test.py \
  --trigger-mode processing-time \
  --processing-interval "5 seconds" \
  --checkpoint-location "processing/.checkpoints/continuous-run"
```

Press Ctrl-C to stop continuous mode. Spark's console sink is for development only: it is not a durable output and does not provide durable exactly-once delivery.

Useful flags: `--bootstrap-servers`, `--topic`, `--master`, `--checkpoint-location`, `--starting-offsets` (`earliest`, `latest`, or Kafka offsets JSON), `--max-offsets-per-trigger`, `--sample-rows`, `--trigger-mode`, and `--processing-interval`.

## Bounded 600-record integration check

This uses a fresh topic and run ID; it does not delete or reset existing Kafka data. Create a topic with the same local settings as the canonical topic:

```bash
STAMP="$(date -u +%Y%m%d%H%M%S)-$(uuidgen | tr -d '-')"
TOPIC="fleetstream.spark.smoke.$STAMP"
RUN_ID="spark-smoke-$STAMP"
CHECKPOINT="processing/.checkpoints/$RUN_ID"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "$TOPIC" --partitions 3 --replication-factor 1 \
  --config min.insync.replicas=1 --config retention.ms=604800000 \
  --config cleanup.policy=delete
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic "$TOPIC"
```

Publish the existing simulator workload (the Go CLI writes Kafka acknowledgments/stats to stderr):

```bash
go run ./cmd/simulator \
  -vehicles 10 -run-id "$RUN_ID" -duration 60s \
  -output kafka -kafka-mode async \
  -kafka-brokers localhost:9092 -kafka-topic "$TOPIC"
```

Run Spark with a new checkpoint. `total_input_records=600` in the final Spark summary is the bounded record-count check; do not use the console sample-row count as a total:

```bash
python processing/kafka_smoke_test.py \
  --bootstrap-servers localhost:9092 --topic "$TOPIC" \
  --starting-offsets earliest --max-offsets-per-trigger 15000 \
  --sample-rows 15 --trigger-mode available-now \
  --checkpoint-location "$CHECKPOINT"
```

The query should terminate with a summary similar to `Spark input summary: batches=1 total_input_records=600` (batch count can vary). Spark offset progress accounting deduplicates callback notifications by batch ID and waits for the query termination listener event before reporting. That terminal event also acts as a drain barrier for progress callbacks delivered asynchronously.

### Verify checkpoint resume and independent replay

With a topic that already contains the 600 test records, use these three runs to check resume behavior. Reusing a checkpoint resumes from its committed offsets; a separate checkpoint starts a new read at `earliest`.

```bash
CHECKPOINT="processing/.checkpoints/$RUN_ID"
REPLAY_CHECKPOINT="processing/.checkpoints/${RUN_ID}-replay"

# New checkpoint: reads all 600 retained records.
python processing/kafka_smoke_test.py \
  --bootstrap-servers localhost:9092 --topic "$TOPIC" \
  --starting-offsets earliest --trigger-mode available-now \
  --checkpoint-location "$CHECKPOINT"
# Expected: total_input_records=600

# Same checkpoint, no new Kafka records: succeeds with zero new input.
python processing/kafka_smoke_test.py \
  --bootstrap-servers localhost:9092 --topic "$TOPIC" \
  --starting-offsets earliest --trigger-mode available-now \
  --checkpoint-location "$CHECKPOINT"
# Expected: total_input_records=0

# Independent new checkpoint: rereads the retained records.
python processing/kafka_smoke_test.py \
  --bootstrap-servers localhost:9092 --topic "$TOPIC" \
  --starting-offsets earliest --trigger-mode available-now \
  --checkpoint-location "$REPLAY_CHECKPOINT"
# Expected: total_input_records=600
```

Run `python -m unittest discover -s processing/tests -v` to exercise the no-progress, delayed-listener, batch-counting, and failure-propagation regression cases.

## Troubleshooting

- **Java gateway / unsupported Java:** inspect `java -version` and `echo "$JAVA_HOME"`; select JDK 17 or 21 and rerun from the same shell.
- **Kafka source provider not found / Maven resolution failure:** confirm network access and that the versioned `spark-sql-kafka-0-10_2.13:4.3.0` artifact resolves; first startup downloads it into Spark's Ivy cache.
- **Connection refused:** run `docker compose ps` and inspect `docker compose logs kafka`; ensure host listener `localhost:9092` is reachable.
- **No rows:** verify topic and offsets. `startingOffsets` is ignored when the supplied checkpoint already has progress; use a new checkpoint path to replay from earliest.
- **Checkpoint error:** use a new path for a new query, or retain the original location to resume; do not manually edit checkpoint contents.

Local Spark output and checkpoint artifacts are ignored by Git. The Kafka topic and the simulator's deterministic payloads remain unchanged by this smoke test.
