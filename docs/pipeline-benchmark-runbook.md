# Sequential end-to-end pipeline benchmark

`benchmarks/benchmark_pipeline.py` measures a fixed sequential pipeline:

```text
Go simulator + async producer → Kafka → Spark Structured Streaming → curated Parquet
```

Each trial uses a fresh topic, run ID, output path, and checkpoint. Producer and Spark execute sequentially. Kafka offset verification and an independent Parquet read happen only after the measured Spark run completes.

## Prerequisites and Kafka readiness

- Go, Python 3.12, Java 17 or 21, Docker Compose v2.
- Install the pinned PySpark dependency using `processing/requirements.txt`.
- Do not run another Spark query or benchmark during a measured session.
- Keep enough disk for retained Kafka topics, per-trial Parquet outputs, checkpoints, logs, and the compiled simulator.

From the repository root:

```sh
docker compose config --quiet
docker compose up -d kafka
docker compose ps
docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092
```

Activate the processing environment so the Spark query, independent Parquet verifier, and Python workers use the same interpreter:

```sh
source processing/.venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"
```

The harness builds `cmd/simulator` once into the benchmark session directory, before any trial. An existing binary can be supplied with `--simulator-binary PATH`; the harness copies it into the session for reproducibility.

## Smoke benchmark

One measured 10-vehicle async pipeline trial, without warmup:

```sh
python benchmarks/benchmark_pipeline.py \
  --vehicle-counts 10 --warmup-trials 0 --measured-trials 1 \
  --results-dir benchmarks/pipeline-results
```

This workload emits 600 events. The benchmark creates one fresh topic, runs the producer, runs Spark AvailableNow, verifies Kafka offsets, then reads and verifies the committed Parquet sink.

## Full benchmark

The default experiment uses 10, 100, and 1,000 vehicles, one warmup and five measured trials per workload:

```sh
python benchmarks/benchmark_pipeline.py \
  --vehicle-counts 10 100 1000 \
  --warmup-trials 1 --measured-trials 5 --order-seed 42 \
  --results-dir benchmarks/pipeline-results
```

This is 18 sequential trials total: three warmups plus 15 measured trials. Each measured repetition interleaves the three workload sizes using a deterministic seeded order. Each vehicle emits 60 events, so the per-trial event counts are 600, 6,000, and 60,000. Warmups receive the same correctness checks but do not enter measured summaries.

Use `python benchmarks/benchmark_pipeline.py --help` for all overrides, including producer/Kafka settings, Spark configuration, workload intervals, timeouts, and the Spark Python executable. Spark subprocess timeout defaults to 300 seconds. `--vehicle-counts` must contain distinct positive integers. Duration and both intervals must satisfy the Go simulator's tick divisibility requirements.

## Timing boundaries and throughput definitions

- **Producer elapsed:** monotonic time around the Go process, including startup, Kafka readiness, event publishing, acknowledgment completion, and async shutdown. Go compilation and topic creation are excluded.
- **Producer throughput:** producer acknowledged events divided by producer elapsed seconds.
- **Spark subprocess elapsed:** monotonic time around `telemetry_storage.py`, including Python/JVM startup, query execution, and shutdown.
- **Spark query execution elapsed:** recorded in the storage process from the call to `StreamingQuery.start()` until the query has terminated and the progress listener's terminal event has been processed. It excludes SparkSession construction and shutdown.
- **Trigger duration sum:** sum of Spark's per-micro-batch `durationMs.triggerExecution` values. It is not treated as Spark startup time and is not subtracted from subprocess elapsed.
- **Downstream wall-clock throughput:** independently verified persisted records divided by Spark subprocess elapsed.
- **Spark query throughput:** independently verified persisted records divided by query execution elapsed when available.
- **Sequential end-to-end elapsed:** from immediately before producer launch to successful Spark subprocess completion. Topic creation and independent verification are excluded.
- **End-to-end throughput:** independently verified persisted records divided by sequential end-to-end elapsed.
- **Verification elapsed:** Kafka offset checks plus the separate metadata-aware Spark Parquet verification process; it is outside all measured pipeline intervals.
- **Total trial wall time:** topic creation through independent verification, excluding compilation and result-file serialization.

Simulated `event_time` is never used as real-world processing latency.

## Spark and storage metrics

The storage progress listener reports total Kafka source records, number of data-containing and empty/maintenance batches, each batch's input count and trigger duration, final watermark, final state row/memory gauges, peak observed state memory, and cumulative state rows updated/removed, duplicate rows suppressed, and late rows dropped. Batch counts are classified only when every observed input count is available. Missing values remain JSON `null`.

The native file sink does not provide a reliable output row count; the harness leaves that metric unavailable and independently reads the sink root with `spark.read.parquet(output_root)`, honoring `_spark_metadata`. It verifies exact records, IDs, vehicle identities, run IDs, sequence coverage, canonical and Kafka provenance fields, UTC date partitions, and unique topic/partition/offset occurrences. Committed Parquet file count and bytes come from active `add`/`delete` entries in Spark's file-sink metadata log, not arbitrary files in the output tree. Checkpoint and sink metadata bytes are reported separately.

The producer's user/system CPU and peak RSS reuse the platform's `/usr/bin/time` data where available. Spark Python driver, JVM, and combined process-tree CPU/RSS are reported as `null`; the harness does not make an unreliable process-tree estimate. State-store memory is a Spark state metric, not total Spark process memory.

## Results and interpretation

Each unique session under `benchmarks/pipeline-results/` contains:

- `configuration.json`, `environment.json`, `trials.json`, `trials.csv`, and `summary.json`.
- `logs/` with separate producer, Spark, and Parquet-verifier stdout/stderr logs per trial.
- `simulator` is the session-wide compiled executable; each trial has its own `trials/<trial-id>/curated/` and `trials/<trial-id>/checkpoint/` paths, recorded in its result row.

Trial results are rewritten atomically after each completed trial. Failed trials and warmup outcomes remain in raw results. Aggregates are grouped by vehicle count and include successful/failed measured counts plus mean, median, sample standard deviation, minimum, and maximum for applicable numeric metrics. Any failed trial, including a warmup, leaves the session marked incomplete; failed and warmup values are excluded from measured summaries.

Producer, downstream, query, and end-to-end throughput answer different questions and should be reported separately. The phase 5.8.2 producer result of 153,876 events/sec is a prior local observation; this phase measures the pipeline again and does not assume that value.

## Experimental limits

The local Compose setup is one Kafka 4.4.0 KRaft broker with replication factor one. It cannot establish replicated durability or broker-failure tolerance, and local Spark does not demonstrate multi-machine scalability. Spark driver/JVM process resource consumption is not measured in this phase. All trials use the same homogeneous synthetic vehicle model and fixed Spark/Kafka configuration.

## Safe cleanup

The harness never deletes Kafka topics, outputs, checkpoints, or logs. First inspect benchmark-owned topics:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list | rg '^fleetstream\.pipeline\.'
```

Delete only a specifically selected topic after preserving its trial results:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --delete --topic fleetstream.pipeline.SESSION.TRIAL
```

For output and checkpoint cleanup, inspect the exact paths in `trials.json` first. Remove only the selected benchmark session or trial directories after copying any needed results. Do not remove the shared Kafka volume as benchmark cleanup. If interrupted or timed out, the harness terminates the owned producer/Spark process group and keeps all artifacts for diagnosis.
