# Kafka producer benchmark

`benchmarks/benchmark_kafka.py` compares FleetStream's current synchronous and asynchronous Go Kafka publishers against the same generated workload. Each trial gets a new topic and run ID, and the harness independently checks Kafka offsets and every consumed event. Results include the raw trial data, logs, environment details, and summaries.

## Prerequisites

- Go installed and available as `go`.
- Python 3.10 or newer (standard library only).
- Docker Compose v2 and the repository's Kafka service running.
- Enough local disk for Kafka's seven-day retention and benchmark result files.
- Do not run Spark consumers or other benchmark workloads during a measured session.

The configured local broker is Apache Kafka 4.4.0 in a single KRaft broker/controller container. It uses PLAINTEXT listeners, replication factor one, and a persistent named volume. It is suitable for local experiments, not broker-level fault-tolerance or production claims.

## Check Kafka and build

From the repository root:

```sh
docker compose config --quiet
docker compose up -d kafka
docker compose ps
docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

The benchmark builds the current simulator source once into its new session directory before any trial. Set `--prebuilt-binary --simulator-binary PATH` to use a specific prebuilt executable. Compilation is excluded from producer elapsed time. It does not alter `bin/simulator`.

## Smoke benchmark

This runs the requested 10-vehicle, 60-second workload with one measured trial per mode and no warmups:

```sh
python3 benchmarks/benchmark_kafka.py \
  --vehicles 10 --duration 60s --physics-interval 100ms --telemetry-interval 1s \
  --warmup-trials 0 --measured-trials 1 \
  --results-dir benchmarks/results
```

Each trial emits 600 records. A new topic is created for every mode/trial. No existing topic is deleted.

## Full benchmark

The default workload and trial counts are 1,000 vehicles, 60 seconds, one warmup and five measured trials per mode:

```sh
python3 benchmarks/benchmark_kafka.py \
  --vehicles 1000 --duration 60s --physics-interval 100ms --telemetry-interval 1s \
  --warmup-trials 1 --measured-trials 5 \
  --results-dir benchmarks/results --order-seed 42
```

This creates 12 sequential trial topics and produces 60,000 events per trial. The optional order seed makes the measured order reproducible. The scheduler counterbalances mode order across measured pairs; warmups are verified and excluded from summaries.

The main options can be listed with:

```sh
python3 benchmarks/benchmark_kafka.py --help
```

Timeouts are configurable with `--subprocess-timeout` (simulator) and `--kafka-timeout` (topic/consumer verification), in seconds. Producer settings, brokers, partition count, replication factor, minimum ISR, modes, and deterministic start time are also configurable. The workload validator enforces the Go simulator's requirement that duration and telemetry intervals be exact multiples of the physics interval.

## Timing and metrics

Producer elapsed time is measured with Python's `time.perf_counter()` around only the simulator process. It includes simulator startup, readiness check, event production, and async shutdown/flush. It excludes Go compilation, topic creation, Kafka verification, and result serialization. Consequently, it measures the end-to-end simulator/producer process, not only the franz-go call or Kafka broker service time.

The Go simulator samples at tick zero and then each telemetry interval while the tick is less than duration. Thus per-vehicle samples are `ceil(duration / telemetry_interval)` when both intervals satisfy simulator constraints.

On macOS, `/usr/bin/time -l` supplies user CPU, system CPU, and peak RSS. Linux uses GNU `/usr/bin/time -v` and converts its maximum RSS from KiB to bytes. Missing platform metrics remain JSON `null`. CPU utilization is `(user + system CPU seconds) / elapsed seconds`, relative to one logical CPU core; values can exceed 1 when the process uses multiple cores. CPU and RSS describe the simulator/producer process only, not Kafka or whole-system resource use.

Async producer submitted/acknowledged/failed/pending counters come from the producer's final delivery summary. Sync `Publish` waits for an acknowledgment before returning but does not expose counters. For a successful sync process, the harness records the expected submitted and acknowledged totals as inferred behavior; independent Kafka verification is the source of the actual record count. p50/p95/p99 delivery latency is not measured in this phase.

## Verification

The harness checks beginning/end offsets for every topic partition and requires their total range to equal the expected count. It then consumes the full range with a bounded timeout and checks record count, unique deterministic IDs, vehicle set, run ID, schema version, per-vehicle sequence range/order, Kafka key, and stable per-vehicle partition assignment. Kafka ordering is checked within each vehicle's partition; no global cross-partition order is assumed. Async producer totals must match the expected count with zero failures and pending records.

The console consumer stops after the expected count, avoiding an idle wait for an extra record. Beginning/end offsets are checked before and after consumption; this detects unexpected records and offset changes during verification. A trial that fails the process, producer-counter, or Kafka checks is retained and excluded from performance summaries. Any failed measured trial marks the session incomplete. No outliers are silently removed.

## Results

Every session gets a unique directory under `benchmarks/results/` containing:

- `environment.json`: OS, architecture, CPU, memory, language versions, Git state, binary SHA-256, and configured Kafka image/version information.
- `configuration.json`: workload, topic settings, producer settings, trial counts, and timeouts.
- `trials.json` and `trials.csv`: incrementally persisted individual trial outcomes, including failures and nullable unavailable measurements.
- `summary.json`: per-mode successful/failed trial counts, mean/median/sample deviation/min/max, resource summaries, median throughput speedup, and median elapsed-time reduction.
- `logs/`: stdout and stderr for each simulator process.

Inspect a session with standard tools:

```sh
cat benchmarks/results/benchmark-*/summary.json
python3 -m json.tool benchmarks/results/benchmark-*/environment.json
```

For research reporting, retain the raw trial files and state the host, workload, partition count, Kafka configuration, trial count, and whether competing workloads were stopped. The single-broker, replication-factor-one setup cannot establish replicated durability, broker-failure tolerance, or physical multi-machine scalability. Producer host metrics do not include broker resource use.

## Safe cleanup

Benchmark topics are named `fleetstream.bench.<session>.<trial>` and are never automatically removed. First inspect exact candidate names:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list | rg '^fleetstream\.bench\.'
```

Delete only explicitly selected benchmark topics after confirming that their results are no longer needed:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --delete --topic fleetstream.bench.SESSION.TRIAL
```

Benchmark output directories are ignored by Git but are retained locally. Remove a specific session directory manually only after preserving any results needed for analysis. Do not remove the shared Kafka volume as benchmark cleanup.
