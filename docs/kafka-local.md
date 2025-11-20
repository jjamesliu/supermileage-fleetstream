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

The simulator uses one franz-go client (`github.com/twmb/franz-go` v1.22.4) per process. The existing `RunFleet` API already delivers events serially to one callback; Kafka mode uses that callback to call `ProduceSync` for each event. It therefore waits for each broker acknowledgment before the callback accepts the next event. Vehicle simulations remain concurrent and the fleet's bounded event channel continues to provide backpressure.

Kafka records use `vehicle_id` as the key, which keeps a vehicle's records on one partition for a stable partition count. The record value is the complete canonical JSON event. Its Kafka record timestamp is the producer's publication time; the synthetic `event_time` remains unchanged in the JSON value.

```sh
go run ./cmd/simulator -output kafka
```

Useful Kafka flags are:

```text
-output jsonl|kafka                 (default: jsonl)
-kafka-brokers localhost:9092       (comma-separated bootstrap addresses)
-kafka-topic fleetstream.telemetry.raw
-kafka-delivery-timeout 30s
```

The producer enforces a minimum one-second delivery timeout because franz-go validates Kafka record delivery timeouts at that lower bound.

For example, send a small fleet to Kafka:

```sh
go run ./cmd/simulator \
  -output kafka \
  -vehicles 10 \
  -vehicle-prefix dev-car \
  -run-id local-kafka-check-001 \
  -duration 60s \
  -telemetry-interval 1s
```

The CLI checks broker connectivity with a deadline before starting simulations. Publishing errors flow through the existing fleet callback, cancel remaining producers, and return a nonzero process status. SIGINT and SIGTERM cancel the run; each publish also has the configured delivery timeout. `Close` is deferred so the shared client is closed on normal completion, error, or interruption. The callback is synchronous, so a slow broker applies backpressure to all vehicle producers.

Inspect a run with the Kafka console consumer (use your run ID to distinguish records):

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fleetstream.telemetry.raw \
  --from-beginning \
  --property print.key=true \
  --property key.separator='\t'
```

This is an acknowledged synchronous baseline, not end-to-end exactly-once delivery. franz-go's producer idempotency handles protocol-level retries within the producer session. It does not deduplicate independently replayed logical events, and it does not guarantee recovery of events after a producer process crash. A broker acknowledgment means the configured in-sync replicas acknowledged the write; this local single-broker configuration has only one replica and no broker-level fault tolerance.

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
