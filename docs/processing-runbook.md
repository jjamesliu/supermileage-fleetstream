# FleetStream Spark Kafka Smoke Test

These host-run PySpark Structured Streaming applications consume Kafka locally. `kafka_smoke_test.py` displays raw payloads and Kafka metadata; `telemetry_stream.py` deserializes and classifies canonical events; `telemetry_dedup.py` filters invalid rows and performs stateful event-time deduplication.

## Runtime and compatibility

- Apache Spark / PySpark: **4.3.0**.
- Spark's Scala binary version: **2.13**.
- Kafka connector: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0`, loaded through Spark's `spark.jars.packages` setting.
- Python: use **3.12** (Spark 4.3 supports Python 3.11+).
- Java: use **17 or 21**. Spark 4.3's supported Java versions are 17, 21, and 25. Verify `java -version` reports a supported version before running.

Spark 4.3 is compiled for Scala 2.13, and its Kafka integration guide specifies the matching `_2.13` artifact at the same Spark version. See the [Spark 4.3 overview](https://spark.apache.org/docs/4.3.0/) and [Kafka integration guide](https://spark.apache.org/docs/4.3.0/streaming/structured-streaming-kafka-integration.html).

## Install

From the repository root, select installed Python 3.12 and a JDK 17 or 21. On macOS with Homebrew, for example:

```bash
brew install python@3.12 openjdk@21
export JAVA_HOME="/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
python3.12 --version

python3.12 -m venv processing/.venv
source processing/.venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"
python -m pip install --upgrade pip
python -m pip install -r processing/requirements.txt
```

PySpark and the Kafka connector JAR are pinned to Spark 4.3.0. The connector is resolved from Maven Central when the app starts, so first startup requires network access. `requirements.txt` pins PySpark; its package metadata selects its compatible Py4J dependency.

Run the unit and local Spark DataFrame tests from the repository root with the environment activated and Java selected:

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

## Telemetry deserialization and validation

### Modules and field mapping

- `processing/telemetry_schema.py` loads required fields, version, source enum, and string patterns from `schemas/telemetry_v1.schema.json`, and defines the explicit Spark `StructType`.
- `processing/telemetry_validation.py` uses Spark SQL `try_parse_json`, `json_object_keys`, `schema_of_variant`, `try_variant_get`, and `from_json` to classify each input row. It has no Python UDFs.
- `processing/telemetry_stream.py` reads Kafka, runs one classified streaming query, emits batch/execution summaries, and prints a bounded sample of invalid rows.

The event fields are flattened into their canonical names. `event_time` is Spark `TimestampType` interpreted in UTC; measurements are nullable `DoubleType`; identifiers/source are strings; and `schema_version` is `IntegerType`. Go uses `uint64` for `sequence_number`, while Spark `LongType` is signed. The implementation uses `DecimalType(20,0)`, which can represent the full uint64 range, and rejects values greater than `2^64-1`.

The classified result keeps all typed fields plus `payload`, `vehicle_key`, `topic`, `partition`, `offset`, and `kafka_timestamp`, followed by non-null `is_valid` and `validation_errors`. Explicitly null measurements are accepted. A missing nullable measurement is rejected because every schema field is required. Wrong JSON types are reported before parser coercion and their typed value is set to null; the original value remains in `payload`.

Validation error codes include `invalid_json`, `json_not_object`, `missing_required_field:<field>`, `unexpected_field:<field>`, `invalid_type:<field>`, `unsupported_schema_version`, `invalid_event_id`, `empty_identifier:<field>`, `invalid_event_time`, `unsupported_source`, `negative_sequence_number`, `sequence_number_out_of_range`, `non_finite:<field>`, `unrepresentable_number:<field>`, and `kafka_key_mismatch`. Valid rows have an empty error array. A malformed/non-object payload receives only its JSON-level rejection reason, avoiding secondary field errors.

### Run the validation query

Use a new checkpoint dedicated to this query; it has a unique `telemetry-validation-*` default and does not reuse the smoke-test checkpoint. The diagnostic sample limit is across the whole execution, not per micro-batch.

```bash
source processing/.venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"
python processing/telemetry_stream.py \
  --bootstrap-servers localhost:9092 \
  --topic fleetstream.telemetry.raw \
  --starting-offsets earliest \
  --max-offsets-per-trigger 15000 \
  --trigger-mode available-now \
  --sample-rows 10 \
  --checkpoint-location "processing/.checkpoints/telemetry-validation-$(date -u +%Y%m%dT%H%M%SZ)"
```

Each `telemetry_batch` line reports input, valid, invalid, and validation error-category counts. `telemetry_invalid_sample` lines include raw payload, Kafka metadata, and rejection codes. `telemetry_execution` reports deduplicated totals. Error-category totals can exceed invalid records because one record can have several errors. The app checks `input_records == valid_records + invalid_records` and cross-checks classified input against Spark query progress. Successful empty/resumed executions report zero. `foreachBatch` diagnostics are not durable and do not promise exactly-once external effects.

### Isolated integration experiments A, B, and C

These procedures create fresh test topics and new processing checkpoints. They never publish invalid data to `fleetstream.telemetry.raw` and never delete a topic, Kafka volume, or old checkpoint. Start the local broker first as shown above.

For **Experiment A**, create a fresh topic and publish 600 valid records:

```bash
STAMP="$(date -u +%Y%m%d%H%M%S)-$(uuidgen | tr -d '-')"
TOPIC_A="fleetstream.validation.a.$STAMP"
RUN_A="validation-a-$STAMP"
CHECKPOINT_A="processing/.checkpoints/$RUN_A"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create \
  --topic "$TOPIC_A" --partitions 3 --replication-factor 1 \
  --config min.insync.replicas=1 --config retention.ms=604800000 \
  --config cleanup.policy=delete
go run ./cmd/simulator -vehicles 10 -run-id "$RUN_A" -duration 60s \
  -output kafka -kafka-mode async -kafka-brokers localhost:9092 \
  -kafka-topic "$TOPIC_A"
python processing/telemetry_stream.py --topic "$TOPIC_A" \
  --starting-offsets earliest --trigger-mode available-now \
  --checkpoint-location "$CHECKPOINT_A"
```

Expected execution totals: `input_records=600`, `valid_records=600`, `invalid_records=0`.

For **Experiment B**, use another isolated topic, publish 600 valid simulator records, then append 10 invalid records:

```bash
TOPIC_B="fleetstream.validation.b.$STAMP"
RUN_B="validation-b-$STAMP"
CHECKPOINT_B="processing/.checkpoints/$RUN_B"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create \
  --topic "$TOPIC_B" --partitions 3 --replication-factor 1 \
  --config min.insync.replicas=1 --config retention.ms=604800000 \
  --config cleanup.policy=delete
go run ./cmd/simulator -vehicles 10 -run-id "$RUN_B" -duration 60s \
  -output kafka -kafka-mode async -kafka-brokers localhost:9092 \
  -kafka-topic "$TOPIC_B"
python3.12 - "$RUN_B" <<'PY' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC_B" \
  --property parse.key=true --property key.separator='|'
import json
import sys

run_id = sys.argv[1]
base = {
    "schema_version": 1,
    "event_id": "sha256:" + "0" * 64,
    "vehicle_id": "validation-invalid-vehicle",
    "run_id": run_id,
    "sequence_number": 1000,
    "event_time": "2026-12-13T12:00:00Z",
    "source": "synthetic",
    "speed_mps": 1.0,
    "acceleration_mps2": 0.0,
    "motor_rpm": 0.0,
    "voltage_v": 48.0,
    "current_a": 0.0,
    "power_w": 10.0,
    "motor_temp_c": None,
    "distance_m": 0.0,
}
messages = [
    ("bad-syntax-1", '{"schema_version":'),
    ("bad-syntax-2", "not-json"),
]
for index in range(2):
    event = dict(base, vehicle_id=f"missing-{index}", event_id="sha256:" + f"{index + 1:064x}")
    if index == 0:
        del event["motor_temp_c"]
    else:
        del event["run_id"]
    messages.append((event["vehicle_id"], json.dumps(event, separators=(",", ":"))))
for index, bad_value in enumerate(("12.5", True)):
    event = dict(base, vehicle_id=f"bad-type-{index}", event_id="sha256:" + f"{index + 3:064x}")
    event["speed_mps"] = bad_value
    messages.append((event["vehicle_id"], json.dumps(event, separators=(",", ":"))))
for index, timestamp in enumerate(("2026-02-30T12:00:00Z", "2026-12-13T04:00:00-08:00")):
    event = dict(base, vehicle_id=f"bad-time-{index}", event_id="sha256:" + f"{index + 5:064x}")
    event["event_time"] = timestamp
    messages.append((event["vehicle_id"], json.dumps(event, separators=(",", ":"))))
event = dict(base, vehicle_id="bad-version", event_id="sha256:" + f"{7:064x}")
event["schema_version"] = 2
messages.append((event["vehicle_id"], json.dumps(event, separators=(",", ":"))))
event = dict(base, vehicle_id="bad-key", event_id="sha256:" + f"{8:064x}")
messages.append(("wrong-kafka-key", json.dumps(event, separators=(",", ":"))))

for key, value in messages:
    print(f"{key}|{value}")
PY
python processing/telemetry_stream.py --topic "$TOPIC_B" \
  --starting-offsets earliest --trigger-mode available-now \
  --checkpoint-location "$CHECKPOINT_B" --sample-rows 10
```

Expected totals: `input_records=610`, `valid_records=600`, `invalid_records=10`. Review the bounded `telemetry_invalid_sample` diagnostics for original payloads, topic/partition/offset/timestamps, and rejection reasons.

For **Experiment C**, publish nothing and rerun B with its existing checkpoint:

```bash
python processing/telemetry_stream.py --topic "$TOPIC_B" \
  --starting-offsets earliest --trigger-mode available-now \
  --checkpoint-location "$CHECKPOINT_B" --sample-rows 10
```

Expected totals: `input_records=0`, `valid_records=0`, `invalid_records=0`, with exit status zero. `startingOffsets` only affects a new checkpoint. To replay retained topic data, use a separate checkpoint and `earliest`.

### Validation limitations

- This validates the v1 requirements, top-level additional-properties rule, value types, version, identifiers, event time, source enum, numeric finiteness, and Kafka key. It does not recompute the deterministic SHA-256 identity; it checks the schema's event ID pattern only.
- Spark `DoubleType` has finite binary floating-point precision. Very large values that cannot be represented as finite doubles are rejected. `TimestampType` stores microsecond precision, so the raw payload remains the provenance-preserving timestamp representation.
- JSON integer fields expressed as integral `BIGINT`, decimal values with at most 18 fractional digits that are mathematically integral, or exactly representable integral doubles up to `2^53` are accepted. Extremely high-precision decimals and larger doubles are rejected rather than silently rounded. The canonical Go producer emits integer tokens for `schema_version` and `sequence_number`.
- The diagnostic accumulator retains per-batch IDs for duplicate/retry accounting during a query run. A long-running processing-time query therefore uses memory proportional to its number of micro-batches.
- This is contract validation, not physical plausibility validation. It adds no vehicle-specific limits and does not deduplicate events or persist invalid records to a quarantine sink.

## Stateful telemetry deduplication

### Operator and metrics

`processing/telemetry_dedup.py` reuses the Kafka metadata projection and canonical validator. It filters invalid rows before calling `withWatermark("event_time", ...)` and `dropDuplicatesWithinWatermark(["event_id"])`. Spark owns the distributed state; there is no Python set or driver-side deduplication. Valid telemetry fields, the raw payload, and Kafka metadata are retained in emitted records.

Run with:

```bash
python processing/telemetry_dedup.py \
  --bootstrap-servers localhost:9092 \
  --topic "$TOPIC" \
  --starting-offsets earliest \
  --max-offsets-per-trigger 15000 \
  --trigger-mode available-now \
  --processing-interval "2 seconds" \
  --watermark-delay "2 minutes" \
  --shuffle-partitions 4 \
  --sample-rows 10 \
  --checkpoint-location "processing/.checkpoints/telemetry-dedup-$RUN_ID"
```

Every `telemetry_dedup_batch` diagnostic joins the `foreachBatch` unique output count to Spark's asynchronous progress event by batch ID. Repeated progress or output callbacks do not add the same batch to execution totals twice. A batch accounting mismatch fails the run. `telemetry_dedup_sample` output is globally bounded by `--sample-rows`. A successful run prints `telemetry_dedup_execution`; an empty resumed run reports zero input and output.

State metrics use Spark 4.3 `StreamingQueryProgress.stateOperators`: `numRowsTotal` is reported as the current row gauge, `memoryUsedBytes` as current state-store memory, and `numRowsUpdated`, `numRowsRemoved`, and `numRowsDroppedByWatermark` as per-trigger counts. The deduplication operator's custom metric `numDroppedDuplicateRows` is the duplicate-suppression count when Spark provides it. Missing metrics are JSON `null`; duplicates are never estimated as input minus output. Execution summaries sum per-trigger counters once per batch but use only the latest available state-size and memory gauges. [Spark's 4.3 deduplication API](https://spark.apache.org/docs/4.3.0/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.dropDuplicatesWithinWatermark.html) documents its watermark-scoped guarantee; [Spark's state progress API](https://spark.apache.org/docs/4.3.0/api/scala/org/apache/spark/sql/streaming/StateOperatorProgress.html) lists the state fields.

Watermarks advance from observed event times, not wall-clock time. Spark retains state to honor its documented bound on the time distance between the earliest and latest duplicate event; entries are not promised to expire exactly one watermark delay after arrival. Once state expires, the same ID can be emitted again. Records older than the effective watermark may be dropped, which is distinct from duplicate suppression. A repeated `event_id` with a different payload is silently treated as a duplicate by this operator; the current validator checks the event ID's shape but does not recompute its identity or detect payload conflicts.

Use a fresh checkpoint when changing stateful operator definitions or `--shuffle-partitions`. Never delete or overwrite a checkpoint to make an incompatible query start. Reusing the same checkpoint recovers source offsets and state. The diagnostic `foreachBatch` output is not durable exactly-once storage, and this bounded watermark design does not provide permanent event-ID deduplication or end-to-end exactly-once delivery.

### Stateful Kafka experiments A–E

Run these from the repository root with Kafka available. They use fresh topics and checkpoints. Keep `TOPIC_*` and `RUN_*` variables in the same shell for the experiments that share them. Do not use the primary raw telemetry topic for invalid test records.

Create a helper for isolated topics:

```bash
STAMP="$(date -u +%Y%m%d%H%M%S)-$(uuidgen | tr -d '-')"
new_topic() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create \
    --topic "$1" --partitions 3 --replication-factor 1 \
    --config min.insync.replicas=1 --config retention.ms=604800000 \
    --config cleanup.policy=delete
}
publish_run() {
  go run ./cmd/simulator -vehicles 10 -vehicle-prefix car \
    -run-id "$2" -start-time "$3" -duration 60s -telemetry-interval 1s \
    -output kafka -kafka-mode async -kafka-brokers localhost:9092 \
    -kafka-topic "$1"
}
run_dedup() {
  python processing/telemetry_dedup.py --bootstrap-servers localhost:9092 \
    --topic "$1" --starting-offsets earliest --trigger-mode available-now \
    --watermark-delay "2 minutes" --sample-rows 0 \
    --checkpoint-location "$2"
}
```

**A — unique workload.**

```bash
TOPIC_A="fleetstream.dedup.a.$STAMP"
RUN_A="dedup-a-$STAMP"
CHECKPOINT_A="processing/.checkpoints/$RUN_A"
new_topic "$TOPIC_A"
publish_run "$TOPIC_A" "$RUN_A" "2026-12-14T12:00:00Z"
run_dedup "$TOPIC_A" "$CHECKPOINT_A"
```

Expected: 600 source records, 600 unique valid output records, and 0 duplicate rows suppressed (when the Spark metric is available).

**B — same logical publication twice plus ten invalid records.** The fixed run ID, start time, vehicle prefix, and simulator settings make both payload runs repeat their event IDs. Append ten invalid records using the producer below. The diagnostics contain a bounded sample; set `--sample-rows 10` when running if you need to inspect all ten.

```bash
TOPIC_B="fleetstream.dedup.b.$STAMP"
RUN_B="dedup-b-$STAMP"
CHECKPOINT_B="processing/.checkpoints/$RUN_B"
START_B="2026-12-14T12:00:00Z"
new_topic "$TOPIC_B"
publish_run "$TOPIC_B" "$RUN_B" "$START_B"
publish_run "$TOPIC_B" "$RUN_B" "$START_B"
python3.12 - "$RUN_B" <<'PY' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC_B" \
  --property parse.key=true --property key.separator='|'
import hashlib
import json
import sys

run_id = sys.argv[1]
def identity(vehicle_id, run_id, sequence):
    parts = (vehicle_id, run_id, str(sequence))
    framed = b"".join(len(p).to_bytes(8, "big") + p for p in
                      (part.encode("utf-8") for part in parts))
    return "sha256:" + hashlib.sha256(framed).hexdigest()

base = {
    "schema_version": 1, "vehicle_id": "bad-test", "run_id": run_id,
    "sequence_number": 0, "event_time": "2026-12-14T12:00:00Z",
    "source": "synthetic", "speed_mps": 1.0, "acceleration_mps2": 0.0,
    "motor_rpm": 0.0, "voltage_v": 48.0, "current_a": 0.0,
    "power_w": 10.0, "motor_temp_c": None, "distance_m": 0.0,
}
records = [("syntax-1", '{"schema_version":'), ("syntax-2", "not-json")]
cases = []
for name in ("missing", "wrong-type", "bad-time", "bad-version", "bad-source", "bad-id", "negative-sequence", "wrong-key"):
    event = dict(base, vehicle_id=name)
    event["event_id"] = identity(name, run_id, 0)
    if name == "missing": event.pop("motor_temp_c")
    if name == "wrong-type": event["speed_mps"] = "1.0"
    if name == "bad-time": event["event_time"] = "not-a-time"
    if name == "bad-version": event["schema_version"] = 2
    if name == "bad-source": event["source"] = "unknown"
    if name == "bad-id": event["event_id"] = "bad-id"
    if name == "negative-sequence": event["sequence_number"] = -1
    key = "mismatched-key" if name == "wrong-key" else name
    cases.append((key, json.dumps(event, separators=(",", ":"))))
records.extend(cases)
for key, value in records:
    print(f"{key}|{value}")
PY
python processing/telemetry_stream.py --topic "$TOPIC_B" --starting-offsets earliest \
  --trigger-mode available-now --sample-rows 10 \
  --checkpoint-location "processing/.checkpoints/$RUN_B-validation"
run_dedup "$TOPIC_B" "$CHECKPOINT_B"
```

The independent validator should report 1,210 input, 1,200 valid, and 10 invalid. Deduplication should report 1,210 source input and 600 unique output; Spark's direct duplicate metric should report 600 if available.

**C — duplicates across micro-batches.** Publish the same run twice as in B to a fresh topic, but use a small offset cap so the two publications span multiple triggers:

```bash
TOPIC_C="fleetstream.dedup.c.$STAMP"
RUN_C="dedup-c-$STAMP"
new_topic "$TOPIC_C"
publish_run "$TOPIC_C" "$RUN_C" "2026-12-14T12:00:00Z"
publish_run "$TOPIC_C" "$RUN_C" "2026-12-14T12:00:00Z"
python processing/telemetry_dedup.py --topic "$TOPIC_C" \
  --starting-offsets earliest --max-offsets-per-trigger 200 \
  --trigger-mode available-now --watermark-delay "2 minutes" --sample-rows 0 \
  --checkpoint-location "processing/.checkpoints/$RUN_C"
```

Expected: 1,200 source rows across multiple batches and 600 unique output rows. Confirm batch IDs span more than one `telemetry_dedup_batch` line and the direct duplicate metric totals 600 when available.

**D — checkpoint state recovery.** The event times in this 60-second run remain within the two-minute watermark threshold during the immediate replay.

```bash
TOPIC_D="fleetstream.dedup.d.$STAMP"
RUN_D="dedup-d-$STAMP"
CHECKPOINT_D="processing/.checkpoints/$RUN_D"
new_topic "$TOPIC_D"
publish_run "$TOPIC_D" "$RUN_D" "2026-12-14T12:00:00Z"
run_dedup "$TOPIC_D" "$CHECKPOINT_D"   # 600 input, 600 unique
publish_run "$TOPIC_D" "$RUN_D" "2026-12-14T12:00:00Z"
run_dedup "$TOPIC_D" "$CHECKPOINT_D"   # 600 new input, 0 unique
run_dedup "$TOPIC_D" "$CHECKPOINT_D"   # 0 input, 0 unique
```

The second query recovers state and offsets from the same checkpoint. Do not change the state partition count or operator definition between these runs.

**E — watermark advancement, eviction, and late data.** This sends six controlled records for one Kafka key in order. IDs use the documented deterministic framed SHA-256 algorithm. A small offset cap gives Spark distinct triggers; the old timestamp is then beyond the observed watermark. The test topic and checkpoint are fresh.

```bash
TOPIC_E="fleetstream.dedup.e.$STAMP"
RUN_E="dedup-e-$STAMP"
new_topic "$TOPIC_E"
python3.12 - "$RUN_E" <<'PY' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC_E" \
  --property parse.key=true --property key.separator='|'
import hashlib, json, sys
run_id = sys.argv[1]
def eid(seq):
    parts = ("watermark-car", run_id, str(seq))
    frame = b"".join(len(p).to_bytes(8, "big") + p for p in
                     (part.encode("utf-8") for part in parts))
    return "sha256:" + hashlib.sha256(frame).hexdigest()
def record(seq, event_time):
    return {
        "schema_version": 1, "event_id": eid(seq), "vehicle_id": "watermark-car",
        "run_id": run_id, "sequence_number": seq, "event_time": event_time,
        "source": "synthetic", "speed_mps": 1.0, "acceleration_mps2": 0.0,
        "motor_rpm": 1.0, "voltage_v": 48.0, "current_a": 1.0,
        "power_w": 48.0, "motor_temp_c": None, "distance_m": float(seq),
    }
events = [
    record(0, "2026-12-14T12:00:00Z"),
    record(1, "2026-12-14T12:05:00Z"),
    record(2, "2026-12-14T12:00:00Z"),  # distinct ID, too late after advancement
    record(3, "2026-12-14T12:10:00Z"),
    record(0, "2026-12-14T12:00:00Z"),  # replayed ID, now late as well
    record(4, "2026-12-14T12:10:01Z"),
]
for item in events:
    print("watermark-car|" + json.dumps(item, separators=(",", ":")))
PY
python processing/telemetry_dedup.py --topic "$TOPIC_E" \
  --starting-offsets earliest --max-offsets-per-trigger 1 \
  --trigger-mode available-now --watermark-delay "10 seconds" --sample-rows 10 \
  --checkpoint-location "processing/.checkpoints/$RUN_E"
```

Inspect each batch's watermark, `state_rows_removed`, `rows_dropped_by_watermark`, and the direct duplicate metric. The distinct late ID should be counted as a watermark drop, while a duplicate can be counted as suppressed only if it reaches the duplicate check before being classified late. Do not expect state eviction at an exact two-minute wall-clock age: watermark movement is driven by observed event times and Spark's operator retention conditions.

These diagnostics demonstrate state behavior, not durable delivery. A repeated ID with changed payload remains an undetected conflict, and state expiration makes deduplication finite rather than permanent.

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

Run `python -m unittest discover -s processing/tests -v` with the venv and supported Java active. This runs the smoke/checkpoint accounting tests, telemetry schema tests, metrics tests, and local Spark DataFrame validation tests. Without a working local JVM, only the non-Spark test modules can run; the validation suite requires Spark to create local DataFrames.

## Troubleshooting

- **Java gateway / unsupported Java:** inspect `java -version` and `echo "$JAVA_HOME"`; select JDK 17 or 21 and rerun from the same shell.
- **Kafka source provider not found / Maven resolution failure:** confirm network access and that the versioned `spark-sql-kafka-0-10_2.13:4.3.0` artifact resolves; first startup downloads it into Spark's Ivy cache.
- **Connection refused:** run `docker compose ps` and inspect `docker compose logs kafka`; ensure host listener `localhost:9092` is reachable.
- **No rows:** verify topic and offsets. `startingOffsets` is ignored when the supplied checkpoint already has progress; use a new checkpoint path to replay from earliest.
- **Checkpoint error:** use a new path for a new query, or retain the original location to resume; do not manually edit checkpoint contents.

Local Spark output and checkpoint artifacts are ignored by Git. The Kafka topic and the simulator's deterministic payloads remain unchanged by this smoke test.

## Persistent Parquet storage (Phase 5.7.6)

`processing/telemetry_storage.py` runs one Structured Streaming query per invocation. Both modes consume Kafka independently and use the existing metadata projection and `classify_telemetry()` implementation. Curated mode additionally calls `build_deduplicated_stream()`; quarantine branches from validated classifications before watermarking. The two jobs have independent offsets/checkpoints and are not transactionally synchronized.

### Datasets

Curated output contains the 15 canonical fields, `vehicle_key`, `topic`, `partition`, `offset`, `kafka_timestamp`, and `event_date`. `event_date` is `to_date(event_time)` in the configured UTC Spark session. The sink partitions by this date. It excludes raw payload and validation-only fields. `sequence_number` remains `DecimalType(20,0)` and nullable measurements remain nullable.

Quarantine output contains decoded `payload`, the five Kafka provenance columns, `validation_errors` (array of strings), and `kafka_date` derived from Kafka's publication timestamp. It keeps every invalid source occurrence and does not deduplicate by event ID. A structurally valid event dropped later as too late by the curated watermark is not a validation failure, so it is not quarantined. Payload/key are Spark's decoded string representations; arbitrary binary Kafka values are not guaranteed to round-trip byte-for-byte. Null payloads and keys are preserved when supplied by Kafka.

### Run a storage query

Run from the repository root with the processing virtual environment, supported Java, and Kafka available. Each mode has a stable default output/checkpoint pair; an existing pair resumes from its checkpoint. Paths supplied relatively are resolved against the current working directory.

```bash
source processing/.venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"

# Persist valid, unique events. Curated defaults include a 2-minute watermark.
python processing/telemetry_storage.py --mode curated \
  --topic fleetstream.telemetry.raw \
  --output-path data/curated/telemetry \
  --checkpoint-location processing/.checkpoints/curated-telemetry \
  --trigger-mode available-now

# Persist invalid source records independently.
python processing/telemetry_storage.py --mode quarantine \
  --topic fleetstream.telemetry.raw \
  --output-path data/quarantine/telemetry \
  --checkpoint-location processing/.checkpoints/quarantine-telemetry \
  --trigger-mode available-now
```

Shared options include `--bootstrap-servers` (`localhost:9092`), `--topic` (`fleetstream.telemetry.raw`), `--master` (`local[4]`), `--starting-offsets` (`earliest`), `--max-offsets-per-trigger` (`15000`), `--trigger-mode` (`available-now` or `processing-time`), and `--processing-interval` (`2 seconds`). Storage options are required `--mode curated|quarantine`, `--output-path`, `--checkpoint-location`, and `--compression snappy|zstd|gzip|uncompressed` (default `snappy`). Curated-only state settings are `--watermark-delay` (`2 minutes`) and `--shuffle-partitions` (`4`); they do not affect quarantine. `startingOffsets` only applies to a new checkpoint, not resumed progress.

The default directory layout is:

```text
data/curated/telemetry/event_date=YYYY-MM-DD/...
data/quarantine/telemetry/kafka_date=YYYY-MM-DD/...
processing/.checkpoints/{curated-telemetry,quarantine-telemetry}/...
```

Outputs are append-only native Parquet streaming sinks. Storage diagnostics go to stderr and include unique observed batch IDs, source input count, processing duration where available, latest watermark/state gauges, and available cumulative state metrics. A native file sink may not report a reliable output-row count; it is represented as unavailable. Read the committed dataset to verify output counts. Diagnostic progress is not a substitute for durable data inspection.

### Inspect committed Parquet data

Use the sink root so Spark's file-sink metadata is honored:

```bash
python - <<'PY'
from pyspark.sql import SparkSession, functions as F
spark = (SparkSession.builder.master("local[2]")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
curated = spark.read.parquet("data/curated/telemetry")
curated.printSchema()
curated.select("event_id", "vehicle_id", "event_time", "power_w", "event_date").show(20, False)
curated.groupBy("vehicle_id").agg(F.avg("power_w").alias("average_power_w")).show()
print("rows", curated.count(), "distinct event IDs", curated.select("event_id").distinct().count())
curated.where(F.col("event_date") == "2026-12-13").explain(True)
quarantine = spark.read.parquet("data/quarantine/telemetry")
quarantine.select("payload", "topic", "partition", "offset", "validation_errors").show(20, False)
spark.stop()
PY
```

### Pairing, resume, and fresh experiments

The output and checkpoint are a persistent pair. A small sidecar named `.<output-name>.fleetstream-storage.json`, adjacent to the output directory, records the mode, source topic/brokers, resolved paths, partition column, compression, and curated state settings. Reusing the pair with mismatched settings is rejected. If a process stops after the sidecar is atomically created but before Spark starts, retry with the same configuration; the marker is not a transaction log and does not prove that a query ever committed data. If an existing output or checkpoint has no sidecar, the application refuses to guess how they correspond. Inspect them and select a verified pair or new paths. The application never deletes or overwrites output, manifests, or checkpoints.

For a separate replay, choose both a new output path and a new checkpoint path. Never point a fresh checkpoint at an already committed output directory. Output and checkpoint must be distinct and non-overlapping. Changing source identity, output path, partitioning, curated watermark, shuffle/state partition count, or stateful operator may require a new pair. Do not manually edit/delete `_spark_metadata`, checkpoint offsets/commits, or state-store contents.

For safe inspection, list metadata without modifying it:

```bash
find data/curated/telemetry -maxdepth 2 -type f | sort | head
find data/curated/telemetry/_spark_metadata -maxdepth 1 -type f | sort | tail
find processing/.checkpoints/curated-telemetry -maxdepth 2 -type f | sort | head
```

Spark checkpoints track source progress and state; `_spark_metadata` tracks committed file-sink output. A retry can leave uncommitted physical files, which is why reading through Spark at the sink root matters. Native file-sink behavior depends on intact metadata/checkpoints, recoverable Kafka source records, and filesystem guarantees. Curated and quarantine are independent queries, not an atomic two-sink transaction. Watermark deduplication is bounded rather than permanent. The local Kafka deployment has one broker and no broker-level redundancy. This configuration is not evidence of end-to-end exactly-once delivery or empirically demonstrated crash recovery.

### First live Kafka-to-Parquet experiment

Create a fresh topic, run ID, output paths, and checkpoints. The following example produces 600 events and stores them in curated Parquet:

```bash
STAMP="$(date -u +%Y%m%dT%H%M%SZ)-$(uuidgen | tr -d '-')"
TOPIC="fleetstream.storage.$STAMP"
RUN_ID="storage-$STAMP"
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic "$TOPIC" \
  --partitions 3 --replication-factor 1 \
  --config min.insync.replicas=1 --config retention.ms=604800000 \
  --config cleanup.policy=delete
go run ./cmd/simulator -vehicles 10 -run-id "$RUN_ID" -duration 60s \
  -output kafka -kafka-mode async -kafka-brokers localhost:9092 -kafka-topic "$TOPIC"
python processing/telemetry_storage.py --mode curated --topic "$TOPIC" \
  --starting-offsets earliest --trigger-mode available-now \
  --output-path "data/experiments/$STAMP/curated" \
  --checkpoint-location "processing/.checkpoints/experiments/$STAMP/curated"
```

Then verify committed rows and distinct event IDs by reading that output root with PySpark. Run quarantine separately with its own output/checkpoint pair if you also want rejected records. Do not reuse the curated pair for the quarantine query.
