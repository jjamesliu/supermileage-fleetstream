# Local Kafka

FleetStream's local Kafka environment is a single Apache Kafka **4.4.0** JVM broker/controller using KRaft, with no ZooKeeper. The official [`apache/kafka:4.4.0` image](https://hub.docker.com/r/apache/kafka/tags) is pinned to a stable release and publishes a `linux/arm64` image for Apple Silicon. See the [Apache Kafka Docker guide](https://kafka.apache.org/44/getting-started/docker/). The node ID and cluster ID are fixed so the named data volume can be reused across normal container restarts and recreations.

The broker uses local-development PLAINTEXT listeners. This setup is not suitable for an untrusted network or production deployment. One broker does not provide broker-level fault tolerance or replicated data.

## Start, readiness, and stop

From the repository root:

```sh
docker compose config --quiet
docker compose up -d kafka
docker compose ps
docker inspect --format '{{.State.Health.Status}}' fleetstream-kafka
```

The health check performs a Kafka broker API handshake, rather than only checking whether a TCP port is open. To inspect logs or check readiness from inside the container:

```sh
docker compose logs -f kafka
docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

Stop Kafka and retain its data with either command:

```sh
docker compose stop kafka
docker compose down
```

Starting it again with `docker compose up -d kafka` reuses the named volume. `docker compose up -d --force-recreate kafka` also recreates the container while retaining the volume.

## Listeners

| Client location | Bootstrap address | Use |
|---|---|---|
| Host machine | `localhost:9092` | Go CLI, local tools, host applications |
| Another container in this Compose project | `kafka:29092` | Containerized clients |
| Kafka controller quorum | `kafka:29093` | KRaft controller traffic only |

The host port is published only on `127.0.0.1`. Advertised listener addresses matter because Kafka clients reconnect to broker addresses returned in metadata: host clients need `localhost:9092`, while other Compose services need the Docker DNS name `kafka:29092`.

## Initialize and inspect the telemetry topic

After starting Kafka, run the initializer:

```sh
./scripts/init-kafka-topic.sh
```

It waits for a broker API response, then creates `fleetstream.telemetry.raw` if it is absent, with three partitions, replication factor one, minimum in-sync replicas one, seven-day retention, and `delete` cleanup. It describes the resulting topic and verifies those settings on every run. If the topic already exists with incompatible settings, the script exits with an error; it does not delete or recreate the topic.

Inspect the topic directly:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic fleetstream.telemetry.raw

docker compose exec -T kafka /opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name fleetstream.telemetry.raw \
  --describe
```

Automatic topic creation is disabled at the broker. Initialize the topic explicitly before publishing to it.

## Manually publish and consume

Run the producer and type one message per line; finish with Ctrl-D:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic fleetstream.telemetry.raw
```

Consume from the beginning in a second terminal:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fleetstream.telemetry.raw \
  --from-beginning
```

The console tools are included in the official Kafka image. Use `docker compose exec -T` when piping input or output so Compose does not allocate a TTY.

## Go fleet publisher

The simulator uses one franz-go v1.22.4 client per process and the existing serial `RunFleet` callback in either Kafka mode. Both modes use `vehicle_id` as the key, the full canonical JSON event as the value, and the producer publication time as the Kafka record timestamp. The simulated `event_time` remains unchanged in the payload. The synchronous mode calls `ProduceSync` for each event and remains the correctness/performance baseline.

```sh
go run ./cmd/simulator -output kafka -kafka-mode sync
```

Asynchronous mode calls franz-go's native `Produce` with a 5 ms linger, allowing its producer to batch records. A successful callback return means submitted for delivery; only franz-go's later delivery callback counts an acknowledgment or failure. There is no custom batching or application retry loop.

```sh
go run ./cmd/simulator \
  -output kafka -kafka-mode async \
  -kafka-brokers localhost:9092 \
  -kafka-topic fleetstream.telemetry.raw \
  -kafka-delivery-timeout 30s \
  -kafka-linger 5ms \
  -kafka-max-buffered-records 1024 \
  -kafka-shutdown-timeout 30s \
  -vehicles 10 -vehicle-prefix dev-car \
  -run-id local-async-check-001 -duration 60s -telemetry-interval 1s
```

`-output jsonl|kafka` defaults to `jsonl`. Other Kafka flags are `-kafka-mode sync|async` (default `sync`), `-kafka-brokers` (comma-separated), `-kafka-topic`, and `-kafka-delivery-timeout` (default `30s`; franz-go requires at least one second). Async-only settings are `-kafka-linger` (`5ms`), `-kafka-max-buffered-records` (`1024`), and `-kafka-shutdown-timeout` (`30s`). The CLI checks broker readiness with a deadline before fleet generation.

Async mode has two bounded buffers: the fleet's event channel (`-channel-capacity`, default 1,024) and franz-go's producer record buffer (`-kafka-max-buffered-records`, default 1,024). The single output callback submits records to the producer; if its buffer fills, franz-go applies backpressure to that callback, and the fleet channel then backpressures vehicle simulations. There is still one simulation goroutine per vehicle and no per-event goroutine.

At shutdown the CLI stops fleet generation/submission first. A successful run uses a fresh bounded shutdown context to wait for active submissions and flush the producer, then checks callback outcomes and requires the submitted and acknowledged totals to equal the expected sample count, with zero failures and pending records. Failed or interrupted runs cancel submissions and use franz-go's `AbortBufferedRecords` within the same shutdown deadline before closing the client. If that deadline expires, closing the client completes the callbacks that remain. The final stderr line reports `submitted`, `acknowledged`, `failed`, and `pending`. Intermediate statistics are approximate because counters are atomic but read independently; shutdown statistics are final after callbacks complete. Delivery/flush timeout does not prove a record was absent from Kafka: an in-flight request may have been accepted before its outcome became unknown.

Inspect keys and Kafka partition/offset metadata with the supported formatter options:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fleetstream.telemetry.raw \
  --from-beginning \
  --formatter-property print.key=true \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true
```

For a run-specific JSON payload count, use a dedicated fresh topic and consume its expected count with `--max-messages`. For full integration checks (schema, IDs, vehicle grouping, key, partition, and offset order), see the procedure below.

Neither mode provides end-to-end exactly-once delivery. Producer idempotency handles protocol-level retries in a producer session; it does not deduplicate independently replayed logical events or guarantee recovery after a producer process crash. The local broker is a single replica, so acknowledgments do not provide broker-level fault tolerance.

## Sync/async local integration procedure

Use a fresh topic for each mode and workload; do not clear existing telemetry. With Docker running, create the topic, run the simulator with a unique run ID, and consume the expected number of records with key, partition, and offset metadata:

```sh
RUN_SUFFIX="$(date -u +%Y%m%d%H%M%S)"
MODE=async                 # repeat with MODE=sync
VEHICLES=10                # repeat with 100 and 1000
EXPECTED=$((VEHICLES * 60))
RUN_ID="${MODE}-${VEHICLES}-${RUN_SUFFIX}"
TOPIC="fleetstream.${MODE}.${VEHICLES}.${RUN_SUFFIX}"

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic "$TOPIC" \
  --partitions 3 --replication-factor 1 \
  --config min.insync.replicas=1 \
  --config retention.ms=604800000 \
  --config cleanup.policy=delete

go run ./cmd/simulator \
  -output kafka -kafka-mode "$MODE" \
  -kafka-topic "$TOPIC" -run-id "$RUN_ID" \
  -vehicles "$VEHICLES" -vehicle-prefix "${MODE}-vehicle" \
  -duration 60s -physics-interval 100ms -telemetry-interval 1s \
  2> "/tmp/${RUN_ID}.stderr"

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC" \
  --from-beginning --max-messages "$EXPECTED" --timeout-ms 30000 \
  --formatter-property print.partition=true \
  --formatter-property print.offset=true \
  --formatter-property print.key=true \
  > "/tmp/${RUN_ID}.records"
```

Validate the consumed payloads and their in-file sequence order (install `jsonschema` for this check):

```sh
python3 -m pip install jsonschema
python3 - "$EXPECTED" "$VEHICLES" "$RUN_ID" "$MODE" "/tmp/${RUN_ID}.records" "/tmp/${RUN_ID}.stderr" <<'PY'
import collections, json, re, sys
from jsonschema import Draft202012Validator, FormatChecker

expected, vehicle_count = map(int, sys.argv[1:3])
run_id, mode = sys.argv[3:5]
schema = json.load(open("schemas/telemetry_v1.schema.json", encoding="utf-8"))
validator = Draft202012Validator(schema, format_checker=FormatChecker())
records = []
last_offsets = {}
for line in open(sys.argv[5], encoding="utf-8"):
    if not line.strip():
        continue
    partition_text, offset_text, key, payload = line.rstrip("\n").split("\t", 3)
    partition = int(partition_text.removeprefix("Partition:"))
    offset = int(offset_text.removeprefix("Offset:"))
    records.append((partition, offset, key, json.loads(payload)))
for _, _, _, event in records:
    validator.validate(event)
by_vehicle = collections.defaultdict(list)
vehicle_partitions = {}
for partition, offset, key, event in records:
    assert key == event["vehicle_id"], f"key mismatch at partition {partition} offset {offset}"
    assert event["run_id"] == run_id, f"unexpected run ID {event['run_id']}"
    assert offset > last_offsets.get(partition, -1), f"partition {partition} offsets are not increasing"
    last_offsets[partition] = offset
    if event["vehicle_id"] in vehicle_partitions:
        assert vehicle_partitions[event["vehicle_id"]] == partition, f"vehicle partition changed for {event['vehicle_id']}"
    vehicle_partitions[event["vehicle_id"]] = partition
    by_vehicle[event["vehicle_id"]].append(event)
assert len(records) == expected, f"expected {expected}, got {len(records)}"
assert len(by_vehicle) == vehicle_count, f"expected {vehicle_count} vehicles, got {len(by_vehicle)}"
assert len({event["event_id"] for _, _, _, event in records}) == len(records), "duplicate event IDs"
for vehicle, vehicle_events in by_vehicle.items():
    assert [e["sequence_number"] for e in vehicle_events] == list(range(60)), f"bad offset order for {vehicle}"
if mode == "async":
    summary = [line for line in open(sys.argv[6], encoding="utf-8") if line.startswith("Kafka delivery stats:")]
    assert summary, "missing async delivery summary"
    stats = dict((key, int(value)) for key, value in re.findall(r"(submitted|acknowledged|failed|pending)=(\d+)", summary[-1]))
    assert stats == {"submitted": expected, "acknowledged": expected, "failed": 0, "pending": 0}, f"unexpected async stats: {stats}"
    assert stats["acknowledged"] == len(records), "acknowledgments do not match consumed records"
print(f"{expected} schema-valid records; {len(by_vehicle)} vehicles; keys and partitions consistent; IDs unique; sequences ordered")
PY
```

The formatter emits `Partition:<n>`, `Offset:<n>`, the key, then JSON separated by tabs. The validation preserves consume order and does not sort sequence numbers. Each vehicle is pinned to one partition by key, so its observed sequence should progress in that partition's offset order. Compare the async stderr acknowledgment total with the consumed record count; both should equal 600, 6,000, or 60,000. Repeat with fresh suffixes for all six sync/async workloads.

## Separate smoke-test topic

Use a separate topic for manual smoke testing so test records do not pollute canonical telemetry:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic fleetstream.smoke.test \
  --partitions 1 \
  --replication-factor 1

printf 'smoke-one\nsmoke-two\n' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic fleetstream.smoke.test

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fleetstream.smoke.test \
  --from-beginning \
  --max-messages 2 \
  --timeout-ms 10000
```

The consumer should print `smoke-one` and `smoke-two`.

## Local verification sequence

These commands validate Compose, start the broker, initialize the canonical topic twice to exercise idempotence, and check the smoke records after container recreation:

```sh
docker compose config --quiet
docker compose up -d kafka
docker compose ps
docker inspect --format '{{.State.Health.Status}}' fleetstream-kafka

./scripts/init-kafka-topic.sh
./scripts/init-kafka-topic.sh

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe \
  --topic fleetstream.telemetry.raw
```

Then create `fleetstream.smoke.test` and publish the two smoke records using the commands above. Recreate only the container (do not use `-v`) and verify the records remain:

```sh
docker compose down
docker compose up -d kafka
./scripts/init-kafka-topic.sh

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fleetstream.smoke.test \
  --from-beginning \
  --max-messages 2 \
  --timeout-ms 10000
```

The last command should still print `smoke-one` and `smoke-two`.

## Persistent storage and reset

Kafka's log and KRaft metadata directories are under `/var/lib/kafka/data`, backed by the named Docker volume `fleetstream-kafka-data`. `docker compose down` removes the container and network but retains that volume and its records.

> **Data-loss warning:** the following command permanently deletes the local Kafka volume, including all topic data and KRaft metadata. Use it only when intentionally resetting the local cluster.

```sh
docker compose down -v
```

After a reset, start Kafka and initialize the telemetry topic again. The fixed cluster ID is reused with the newly empty volume.

## Limitations

- A single broker provides no broker-level fault tolerance; broker loss makes Kafka unavailable.
- PLAINTEXT has no authentication or encryption and is intended only for local development.
- Local Docker tests do not demonstrate multi-machine scalability or host-failure tolerance.
