#!/usr/bin/env bash
set -euo pipefail

topic="fleetstream.telemetry.raw"
bootstrap_server="localhost:9092"
attempts=60

echo "Waiting for Kafka broker readiness..." >&2
ready=false
for ((attempt = 1; attempt <= attempts; attempt++)); do
  if docker compose exec -T kafka \
    /opt/kafka/bin/kafka-broker-api-versions.sh \
    --bootstrap-server "$bootstrap_server" >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 2
done

if [[ "$ready" != true ]]; then
  echo "Kafka did not become ready within $((attempts * 2)) seconds." >&2
  exit 1
fi

docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$bootstrap_server" \
  --create \
  --if-not-exists \
  --topic "$topic" \
  --partitions 3 \
  --replication-factor 1 \
  --config min.insync.replicas=1 \
  --config retention.ms=604800000 \
  --config cleanup.policy=delete

description="$(docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "$bootstrap_server" \
  --describe \
  --topic "$topic")"
summary="$(printf '%s\n' "$description" | awk -v topic="$topic" '$1 == "Topic:" && $2 == topic { print; exit }')"

if [[ -z "$summary" ]]; then
  echo "Could not find topic summary for $topic." >&2
  exit 1
fi

require_pattern() {
  local pattern="$1"
  local description_text="$2"
  if ! grep -Eq "$pattern" <<<"$summary"; then
    echo "Existing topic $topic has incompatible $description_text configuration." >&2
    echo "Observed: $summary" >&2
    exit 1
  fi
}

require_pattern '(^|[[:space:]])PartitionCount: 3([[:space:]]|$)' "partition count"
require_pattern '(^|[[:space:]])ReplicationFactor: 1([[:space:]]|$)' "replication factor"
require_pattern '(^|[,[:space:]])min\.insync\.replicas=1([,[:space:]]|$)' "minimum in-sync replicas"
require_pattern '(^|[,[:space:]])retention\.ms=604800000([,[:space:]]|$)' "retention"
require_pattern '(^|[,[:space:]])cleanup\.policy=delete(,[[:alnum:]_.-]+=|[[:space:]]|$)' "cleanup policy"

printf '%s\n' "$summary"
