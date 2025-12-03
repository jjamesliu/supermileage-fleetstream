# Concurrent burst pipeline benchmark

`benchmarks/benchmark_concurrent.py` measures a burst of Go async producer traffic while the curated Spark Structured Streaming query is already running:

```text
Spark query ready → Go producer + Kafka → committed Spark batches → curated Parquet
```

The producer and streaming query overlap. Each trial gets a new Kafka topic, run ID, output directory, checkpoint, stop marker, and lag-sample file. The harness does not remove generated topics or data.

## Prerequisites and setup

- Go, Java 17 or 21, Docker Compose v2, and Python 3.12.
- Install the pinned packages in `processing/requirements.txt`.
- Start the repository Kafka service and avoid other Kafka/Spark benchmarks during this session.
- Ensure the processing virtual environment is active so Spark's driver and Python workers use the same interpreter:

```sh
docker compose config --quiet
docker compose up -d kafka
docker compose ps
docker compose exec -T kafka /opt/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server localhost:9092
source processing/.venv/bin/activate
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export PYSPARK_DRIVER_PYTHON="$VIRTUAL_ENV/bin/python"
```

The harness builds the simulator and a small franz-go offset sampler once per session, before trials. The offset sampler stays alive and reuses its Kafka client for repeated latest-offset requests; the Kafka CLI is used for each trial's initial and final independent offset checks.

## Smoke benchmark

One 10-vehicle measured trial, no warmup:

```sh
python benchmarks/benchmark_concurrent.py \
  --vehicle-counts 10 --warmup-trials 0 --measured-trials 1 \
  --results-dir benchmarks/concurrent-results
```

At the default 60-second duration and one-second telemetry interval, this emits 600 events. It still needs a running Kafka broker and Spark dependencies.

## Full benchmark

One warmup and five measured 1,000-vehicle trials:

```sh
python benchmarks/benchmark_concurrent.py \
  --vehicle-counts 1000 --warmup-trials 1 --measured-trials 5 \
  --order-seed 42 --lag-sample-interval 0.5 \
  --results-dir benchmarks/concurrent-results
```

That is six sequential trials, each with 60,000 events. Warmups undergo the same correctness checks but are excluded from summaries. For all CLI overrides, see `python benchmarks/benchmark_concurrent.py --help`.

## Readiness and offset completion

The storage process writes structured JSONL events to each trial's `logs/<trial-id>.spark-events.jsonl`. It emits `query_started` after `StreamingQuery.start()`; this event is diagnostic only. Readiness is emitted only after Spark reports a completed progress event containing initialized Kafka source end offsets while the query is active. An empty initial batch is sufficient, so Spark need not wait for producer records. Readiness therefore confirms that the query is active and has successfully initialized and polled the Kafka source. It does not claim every partition has fetched a record or that Spark has already processed workload data.

Each `batch_committed` event is produced from Spark's `onQueryProgress` callback. The callback's per-source `endOffset` is treated as the successfully completed batch boundary because Spark reports progress after batch execution and sink commit. Planned offsets are never used. Repeated events for the same batch are idempotent; conflicting repeats and regressing committed offsets fail the trial. The harness requires committed next offsets for every configured partition to reach the final Kafka next offsets observed after producer completion. It does not use Kafka consumer-group commits.

The persistent offset sampler sends Kafka ListOffsets requests for all configured partitions using one reused franz-go client. Lag is calculated per partition as latest Kafka next offset minus the latest successfully committed Spark next offset. A sample is marked invalid when an offset is missing, a committed offset exceeds Kafka's latest offset, Kafka latest offsets regress, or the sampler returns an error. Samples include the request window, monotonic timestamp, producer status, batch ID, and both offset maps. Partition snapshots are not atomic across broker leaders; a valid sample means it was complete and internally nonnegative/nonregressing, not a globally simultaneous Kafka snapshot. Peak lag is the peak observed sample, not a guaranteed true peak. Sampling every 500 ms adds small Kafka request and local coordination overhead; increase the interval if that overhead matters to the experiment.

Spark initialization and progress polling use bounded checks, not readiness sleeps. The harness stops sampling lag once it observes the target offsets committed and captures a final sample. A temporary zero lag while the producer is active does not finish a trial.

## Timing boundaries

- **Spark launch to readiness:** monotonic time from just before Spark process creation to when the harness reads the structured readiness event. This includes event polling resolution (up to about 50 ms) and Spark/Kafka initialization.
- **Producer elapsed:** monotonic time from just before producer process launch until the harness observes successful process exit. It includes simulator startup, async publishing, acknowledgments, shutdown, and process-exit observation.
- **Producer acknowledged throughput:** acknowledged producer events divided by producer elapsed time.
- **Producer launch to first nonempty commit:** producer launch to the Spark progress callback observation time for the first completed batch with input rows.
- **Producer launch to final commit:** producer launch to the callback timestamp for the first completed progress event that covers all final Kafka target offsets. If the commit happens before the producer exits, this time remains earlier than producer completion.
- **Producer completion to final commit:** nonnegative backlog drain duration; zero when the target was already committed by producer completion.
- **Effective concurrent throughput:** independently verified persisted rows divided by producer-launch-to-final-commit time. It excludes Spark startup, Spark shutdown, and independent verification.
- **Spark graceful shutdown:** time from writing the stop-file request to storage process exit. **Full Spark lifecycle** spans Spark process launch through exit and includes initialization, active query, and shutdown.
- **Verification and total trial duration:** independent offset and Parquet checks occur after Spark shutdown. Total trial duration includes topic setup through verification, but excludes compilation and results serialization.

The event callback and harness clocks both use the host monotonic performance clock. The completion observation is bounded by the progress callback and harness polling cadence; the JSONL timestamp records the callback time, while the lag CSV also records the harness sample window. Simulated event timestamps are not used to infer real-world latency. No per-event persistence latency is measured.

## Correctness and metrics

The run fails if producer delivery counts differ from the expected workload, final Kafka offset ranges do not contain exactly that workload, Spark source rows differ, Spark committed offsets do not reach all final targets, or independent Parquet verification fails. The independent verifier is reused from `benchmark_pipeline.py` and reads the curated root through Spark. It checks records, deterministic event IDs, run/vehicle identity, full sequence coverage, canonical columns, Kafka provenance, UTC event date, and unique topic/partition/offset occurrences.

Storage progress includes source rows, data/empty/maintenance batches, per-batch input and trigger duration, watermark, state row/memory gauges, peak observed state memory, and cumulative state updates/removals and duplicate/late drops. Sink file counts/bytes come from active Spark file-sink metadata entries. Checkpoint and sink metadata bytes remain separate. Producer CPU/RSS uses the shared platform `/usr/bin/time` parser. Spark driver/JVM total resource metrics remain unavailable; state-store memory is not total Spark process memory.

Each session contains `configuration.json`, `environment.json`, `trials.json`, `trials.csv`, `summary.json`, compiled binaries, and `logs/`. Each trial keeps producer/Spark/verifier logs, structured Spark events, batch progress JSON, and lag CSV. Results are saved after each trial. Failed and warmup trials remain in raw output; only successful measured trials enter aggregates. Any trial failure leaves the experiment incomplete.

## Limitations and cleanup

This is a single-host concurrent burst experiment, not a sustained-rate or distributed deployment test. Compose uses one Kafka broker with replication factor one; it cannot measure replicated durability or broker-failure tolerance. Lag observations are sampled and non-atomic across partitions, and there is no per-event persistence latency. Do not run concurrent benchmark sessions on the same host or broker.

The harness never deletes topics, output, checkpoints, logs, or binaries. Inspect explicitly named benchmark topics before cleanup:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --list | rg '^fleetstream\.pipeline\.'
```

Delete only a selected topic after preserving its results:

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --delete --topic fleetstream.pipeline.SESSION.TRIAL
```

Use the recorded paths in `trials.json` to select output/checkpoint directories. Interrupted sessions retain their artifacts for diagnosis. Never remove the shared Kafka volume as benchmark cleanup.
