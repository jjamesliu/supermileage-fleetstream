#!/usr/bin/env python3
"""Persist classified FleetStream telemetry to curated or quarantine Parquet."""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import threading
import time
import traceback
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, functions as F

if __package__:
    from processing.kafka_smoke_test import (
        KAFKA_CONNECTOR,
        ProgressAccumulator,
        await_successful_query,
        build_parser as build_kafka_parser,
        make_progress_listener,
        project_kafka_metadata,
        validate_args,
    )
    from processing.telemetry_dedup import (
        DEFAULT_SHUFFLE_PARTITIONS,
        DEFAULT_WATERMARK_DELAY,
        WATERMARK_PATTERN,
        build_deduplicated_stream,
        normalize_progress,
    )
    from processing.telemetry_schema import REQUIRED_FIELDS
    from processing.telemetry_validation import classify_telemetry
else:  # Running directly from processing/.
    from kafka_smoke_test import (
        KAFKA_CONNECTOR,
        ProgressAccumulator,
        await_successful_query,
        build_parser as build_kafka_parser,
        make_progress_listener,
        project_kafka_metadata,
        validate_args,
    )
    from telemetry_dedup import (
        DEFAULT_SHUFFLE_PARTITIONS,
        DEFAULT_WATERMARK_DELAY,
        WATERMARK_PATTERN,
        build_deduplicated_stream,
        normalize_progress,
    )
    from telemetry_schema import REQUIRED_FIELDS
    from telemetry_validation import classify_telemetry


DEFAULT_COMPRESSION = "snappy"
SUPPORTED_COMPRESSION = ("snappy", "zstd", "gzip", "uncompressed")
KAFKA_PROVENANCE_FIELDS = (
    "vehicle_key", "topic", "partition", "offset", "kafka_timestamp"
)
CURATED_COLUMNS = REQUIRED_FIELDS + KAFKA_PROVENANCE_FIELDS + ("event_date",)
QUARANTINE_COLUMNS = (
    "payload", *KAFKA_PROVENANCE_FIELDS, "validation_errors", "kafka_date"
)
MANIFEST_VERSION = 1
BENCHMARK_STOP_POLL_SECONDS = 0.2


def build_parser() -> argparse.ArgumentParser:
    """Build storage CLI options using the established Kafka argument conventions."""
    parser = build_kafka_parser()
    parser.description = __doc__
    parser.set_defaults(checkpoint_location=None, processing_interval="2 seconds")
    parser.add_argument("--mode", choices=("curated", "quarantine"), required=True)
    parser.add_argument("--output-path")
    parser.add_argument("--watermark-delay", default=DEFAULT_WATERMARK_DELAY)
    parser.add_argument("--shuffle-partitions", type=int, default=DEFAULT_SHUFFLE_PARTITIONS)
    parser.add_argument(
        "--compression", choices=SUPPORTED_COMPRESSION, default=DEFAULT_COMPRESSION
    )
    parser.add_argument("--run-id", help="optional benchmark run identifier for structured events")
    parser.add_argument("--benchmark-events-path", help="append structured query readiness and batch events")
    parser.add_argument("--benchmark-stop-file", help="stop an instrumented processing-time query when this file appears")
    return parser


def _mode_defaults(mode: str) -> tuple[str, str]:
    if mode == "curated":
        return "data/curated/telemetry", "processing/.checkpoints/curated-telemetry"
    if mode == "quarantine":
        return "data/quarantine/telemetry", "processing/.checkpoints/quarantine-telemetry"
    raise ValueError("--mode must be curated or quarantine")


def _resolved_path(value: str) -> Path:
    return Path(value).expanduser().resolve()


def validate_storage_args(args: argparse.Namespace) -> None:
    """Apply shared streaming validation and reject unsafe paths/settings."""
    output_default, checkpoint_default = _mode_defaults(args.mode)
    if args.output_path is None:
        args.output_path = output_default
    elif not args.output_path.strip():
        raise ValueError("--output-path must not be empty")
    if args.checkpoint_location is None:
        args.checkpoint_location = checkpoint_default
    args.output_path = str(_resolved_path(args.output_path))
    args.checkpoint_location = str(
        _resolved_path(args.checkpoint_location)
    )
    validate_args(args)
    if args.compression not in SUPPORTED_COMPRESSION:
        raise ValueError(f"unsupported Parquet compression codec: {args.compression}")
    if not WATERMARK_PATTERN.fullmatch(args.watermark_delay):
        raise ValueError("--watermark-delay must be a positive interval such as '2 minutes'")
    if args.shuffle_partitions <= 0:
        raise ValueError("--shuffle-partitions must be a positive integer")
    output = Path(args.output_path)
    checkpoint = Path(args.checkpoint_location)
    if output == checkpoint or output in checkpoint.parents or checkpoint in output.parents:
        raise ValueError("output and checkpoint directories must be distinct and non-overlapping")
    if args.benchmark_events_path and (not args.run_id or not args.benchmark_stop_file):
        raise ValueError("benchmark instrumentation requires --run-id and --benchmark-stop-file")


def build_storage_frame(
    classified: DataFrame, mode: str, watermark_delay: str = DEFAULT_WATERMARK_DELAY
) -> DataFrame:
    """Build the explicit curated or quarantine projection from classified rows."""
    if mode == "curated":
        unique = build_deduplicated_stream(classified, watermark_delay)
        return unique.select(
            *[F.col(name) for name in REQUIRED_FIELDS],
            *[F.col(name) for name in KAFKA_PROVENANCE_FIELDS],
            F.to_date(F.col("event_time")).alias("event_date"),
        )
    if mode == "quarantine":
        invalid = classified.filter(~F.col("is_valid"))
        return invalid.select(
            F.col("payload"),
            *[F.col(name) for name in KAFKA_PROVENANCE_FIELDS],
            F.col("validation_errors"),
            F.to_date(F.col("kafka_timestamp")).alias("kafka_date"),
        )
    raise ValueError("mode must be curated or quarantine")


def build_storage_stream(
    kafka_rows: DataFrame, mode: str, watermark_delay: str = DEFAULT_WATERMARK_DELAY
) -> DataFrame:
    """Project Kafka metadata, classify once, then build the selected storage stream."""
    classified = classify_telemetry(project_kafka_metadata(kafka_rows))
    return build_storage_frame(classified, mode, watermark_delay)


def _manifest_path(output_path: str) -> Path:
    output = Path(output_path)
    return output.parent / f".{output.name}.fleetstream-storage.json"


def _manifest_config(args: argparse.Namespace) -> dict[str, Any]:
    """Capture settings whose mismatch can invalidate storage/checkpoint reuse."""
    return {
        "manifest_version": MANIFEST_VERSION,
        "mode": args.mode,
        "bootstrap_servers": args.bootstrap_servers,
        "topic": args.topic,
        "output_path": args.output_path,
        "checkpoint_location": args.checkpoint_location,
        "partition_by": "event_date" if args.mode == "curated" else "kafka_date",
        "compression": args.compression,
        "watermark_delay": args.watermark_delay if args.mode == "curated" else None,
        "shuffle_partitions": args.shuffle_partitions if args.mode == "curated" else None,
    }

# potential limitation
def prepare_storage_pair(args: argparse.Namespace) -> Path:
    """Validate or create a sidecar pairing manifest without altering Spark data."""
    output = Path(args.output_path)
    checkpoint = Path(args.checkpoint_location)
    marker = _manifest_path(args.output_path)
    expected = _manifest_config(args)
    output_exists = output.exists()
    checkpoint_exists = checkpoint.exists()

    if marker.exists():
        try:
            existing = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"storage pair manifest is unreadable: {marker}") from exc
        if existing != expected:
            raise ValueError(
                "storage pair settings do not match the existing manifest; use the "
                "original output/checkpoint pair or choose fresh paths"
            )
        return marker

    has_committed_sink = (output / "_spark_metadata").exists()
    if output_exists or checkpoint_exists or has_committed_sink:
        raise ValueError(
            "output/checkpoint path already exists without a FleetStream pairing manifest; "
            "refusing potentially unsafe reuse. Inspect it and choose a verified pair or fresh paths"
        )

    marker.parent.mkdir(parents=True, exist_ok=True)
    temporary = marker.with_name(marker.name + f".{os.getpid()}.tmp") #concurrent writers
    try:
        temporary.write_text(json.dumps(expected, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        try:
            # Same-directory hard-link creation publishes the complete file
            # atomically without replacing a concurrently-created manifest.
            os.link(temporary, marker)
        except FileExistsError:
            try:
                existing = json.loads(marker.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise ValueError(f"storage pair manifest is unreadable: {marker}") from exc
            if existing != expected:
                raise ValueError(
                    "storage pair settings do not match the existing manifest; "
                    "use fresh output/checkpoint paths"
                )
    finally:
        if temporary.exists():
            temporary.unlink()
    return marker


class StorageProgress:
    """Keep each observed Spark batch once and provide execution-level diagnostics."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._batches: dict[int, dict[str, Any]] = {}

    def record(self, progress: Any) -> None:
        raw = progress.json if hasattr(progress, "json") else progress
        if isinstance(raw, str):
            raw = json.loads(raw)
        normalized = normalize_progress(raw)
        with self._lock:
            previous = self._batches.get(normalized["batch_id"])
            if previous is not None and previous != normalized:
                raise RuntimeError(
                    f"conflicting progress data for batch {normalized['batch_id']}"
                )
            self._batches.setdefault(normalized["batch_id"], normalized)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            batches = [self._batches[key] for key in sorted(self._batches)]
        source_counts = [batch["source_input_records"] for batch in batches]
        operators = [operator for batch in batches for operator in batch["state_operators"]]

        def sum_metric(name: str) -> int | None:
            values = [operator[name] for operator in operators]
            return sum(values) if values and all(value is not None for value in values) else None

        batch_metrics = []
        for batch in batches:
            state = batch["state_operators"]
            memory_values = [operator["state_memory_bytes"] for operator in state]
            row_values = [operator["state_rows_current"] for operator in state]
            batch_metrics.append({
                "batch_id": batch["batch_id"],
                "source_input_records": batch["source_input_records"],
                "trigger_execution_duration_ms": batch["processing_duration_ms"],
                "watermark": batch["watermark"],
                "state_rows_current": (
                    sum(row_values) if row_values and all(value is not None for value in row_values) else None
                ),
                "state_memory_bytes": (
                    sum(memory_values)
                    if memory_values and all(value is not None for value in memory_values)
                    else None
                ),
            })
        known_source_counts = [value for value in source_counts if value is not None]
        data_batches = (
            sum(value > 0 for value in source_counts)
            if source_counts and len(known_source_counts) == len(source_counts)
            else None
        )
        empty_batches = (
            sum(value == 0 for value in source_counts)
            if source_counts and len(known_source_counts) == len(source_counts)
            else None
        )
        observed_state_memory = [
            batch["state_memory_bytes"] for batch in batch_metrics
            if batch["state_memory_bytes"] is not None
        ]

        latest_operator_batch = next(
            (batch for batch in reversed(batches) if batch["state_operators"]), None
        )
        latest_operators = latest_operator_batch["state_operators"] if latest_operator_batch else []
        return {
            "observed_progress_batches": len(batches),
            "observed_batch_ids": [batch["batch_id"] for batch in batches],
            "data_containing_batches": data_batches,
            "empty_or_maintenance_batches": empty_batches,
            "batch_metrics": batch_metrics,
            "source_input_records": (
                sum(source_counts)
                if source_counts and all(value is not None for value in source_counts)
                else 0 if not source_counts else None
            ),
            "processing_duration_ms_total": (
                sum(batch["processing_duration_ms"] for batch in batches)
                if batches and all(batch["processing_duration_ms"] is not None for batch in batches)
                else None
            ),
            "watermark": next(
                (batch["watermark"] for batch in reversed(batches) if batch["watermark"]), None
            ),
            "state_metrics_as_of_batch_id": (
                latest_operator_batch["batch_id"] if latest_operator_batch else None
            ),
            "state_rows_current": (
                sum(op["state_rows_current"] for op in latest_operators)
                if latest_operators and all(op["state_rows_current"] is not None for op in latest_operators)
                else None
            ),
            "state_memory_bytes_current": (
                sum(op["state_memory_bytes"] for op in latest_operators)
                if latest_operators and all(op["state_memory_bytes"] is not None for op in latest_operators)
                else None
            ),
            "state_memory_bytes_peak_observed": max(observed_state_memory) if observed_state_memory else None,
            "state_rows_updated": sum_metric("state_rows_updated"),
            "state_rows_removed": sum_metric("state_rows_removed"),
            "rows_dropped_by_watermark": sum_metric("rows_dropped_by_watermark"),
            "duplicate_rows_suppressed": sum_metric("duplicate_rows_suppressed"),
            # Native file-sink output row counts are not consistently exposed by Spark.
            "sink_output_records": None,
        }


class BenchmarkEventWriter:
    """Append machine-readable readiness and committed-batch events."""

    def __init__(self, path: str | None, run_id: str | None) -> None:
        self.path = Path(path) if path else None
        self.run_id = run_id
        self._lock = threading.Lock()
        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)

    def write(self, event: str, **fields: Any) -> None:
        if self.path is None:
            return
        record = {"event": event, "run_id": self.run_id,
                  "observed_monotonic_seconds": time.perf_counter(), **fields}
        line = json.dumps(record, sort_keys=True, allow_nan=False) + "\n"
        with self._lock, self.path.open("a", encoding="utf-8") as handle:
            handle.write(line)
            handle.flush()


def _kafka_offsets_from_progress(progress: Any) -> dict[int, int]:
    """Read Kafka next offsets from a completed Spark progress event."""
    raw = progress.json if hasattr(progress, "json") else progress
    if isinstance(raw, str):
        raw = json.loads(raw)
    offsets: dict[int, int] = {}
    for source in raw.get("sources", []):
        if "kafka" not in str(source.get("description", "")).lower():
            continue
        end_offset = source.get("endOffset")
        if isinstance(end_offset, str):
            end_offset = json.loads(end_offset)
        if not isinstance(end_offset, dict):
            continue
        for partition_map in end_offset.values():
            if isinstance(partition_map, dict):
                for partition, offset in partition_map.items():
                    offsets[int(partition)] = int(offset)
    return offsets


def wait_for_benchmark_stop(query: Any, stop_file: Path,
                            events: BenchmarkEventWriter) -> None:
    """Poll for the stop marker using PySpark's timeout unit: seconds."""
    request_logged = False
    active_trigger_wait_logged = False
    while query.isActive:
        if stop_file.exists():
            if not request_logged:
                events.write("shutdown_request_received", query_id=str(query.id),
                             query_run_id=str(query.runId), stop_file=str(stop_file))
                request_logged = True
            status = query.status
            if status.get("isTriggerActive"):
                if not active_trigger_wait_logged:
                    events.write("shutdown_waiting_for_active_trigger", query_id=str(query.id),
                                 query_run_id=str(query.runId), query_status=status)
                    active_trigger_wait_logged = True
                # Let the current micro-batch finish before stopping. The
                # parent process enforces the overall graceful shutdown bound.
                query.awaitTermination(BENCHMARK_STOP_POLL_SECONDS)
                continue
            events.write("streaming_query_stop_initiated", query_id=str(query.id),
                         query_run_id=str(query.runId))
            query.stop()
            events.write("streaming_query_stop_completed", query_id=str(query.id),
                         query_run_id=str(query.runId), active=query.isActive)
            return
        # PySpark awaitTermination(timeout) expects seconds (not milliseconds).
        query.awaitTermination(BENCHMARK_STOP_POLL_SECONDS)
    raise RuntimeError("streaming query terminated before receiving the benchmark stop request")


def _shutdown_callback_server(gateway: Any, timeout_seconds: float | None = None) -> list[str]:
    """Close the Python callback listener and wait briefly for its owned threads."""
    server = getattr(gateway, "_callback_server", None)
    if server is None:
        return []
    if timeout_seconds is None:
        # Py4J's accept loop waits in select() for accept_timeout seconds. Its
        # shutdown() joins that thread, so allow that documented interval plus
        # a small scheduling margin instead of racing the accept-loop timeout.
        params = getattr(server, "callback_server_parameters", None)
        accept_timeout = float(getattr(params, "accept_timeout", 5.0) or 0.0)
        timeout_seconds = max(1.0, accept_timeout + 2.0)
    accept_thread = getattr(server, "thread", None)
    connection_threads = list(getattr(server, "connections", ()))
    connection_workers = [connection for connection in connection_threads
                          if callable(getattr(connection, "join", None))]

    def stop_callback_connections() -> None:
        # Py4J's CallbackConnection.close() closes its buffered input stream
        # before its socket. If its daemon reader is blocked in readline(),
        # closing that stream can wait forever on the reader's buffer lock.
        # Shutdown the sockets first so readers wake and release the stream.
        for connection in connection_threads:
            callback_socket = getattr(connection, "socket", None)
            if callback_socket is not None:
                try:
                    callback_socket.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    stop_callback_connections()
    deadline = time.monotonic() + timeout_seconds
    for connection in connection_workers:
        remaining = deadline - time.monotonic()
        if remaining > 0:
            connection.join(remaining)
    shutdown_thread = threading.Thread(
        target=gateway.shutdown_callback_server,
        name="fleetstream-py4j-callback-shutdown",
        daemon=True,
    )
    shutdown_thread.start()
    shutdown_thread.join(max(0.0, deadline - time.monotonic()))
    if shutdown_thread.is_alive():
        frame = sys._current_frames().get(shutdown_thread.ident)
        stack = "".join(traceback.format_stack(frame)) if frame is not None else "stack unavailable"
        return [f"{shutdown_thread.name} blocked in {stack.strip().splitlines()[-1]}"]
    for thread in ([accept_thread] if accept_thread is not None else []) + connection_workers:
        remaining = deadline - time.monotonic()
        if remaining > 0:
            thread.join(remaining)
    return [getattr(thread, "name", type(thread).__name__)
            for thread in connection_workers + ([accept_thread] if accept_thread else [])
            if thread.is_alive()]


def _cleanup_stage(events: BenchmarkEventWriter, name: str, action: Any) -> Exception | None:
    events.write(f"{name}_initiated")
    try:
        action()
    except Exception as exc:
        events.write(f"{name}_failed", error_type=type(exc).__name__, error=str(exc))
        print(f"{name} failed: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        return exc
    events.write(f"{name}_completed")
    return None


def _start_trigger(writer: Any, args: argparse.Namespace) -> Any:
    if args.trigger_mode == "available-now":
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=args.processing_interval)


def build_parquet_writer(frame: DataFrame, args: argparse.Namespace) -> Any:
    """Configure Spark's native append-only Parquet sink and its partition column."""
    partition_column = "event_date" if args.mode == "curated" else "kafka_date"
    return (
        frame.writeStream.format("parquet")
        .outputMode("append")
        .option("path", args.output_path)
        .option("checkpointLocation", args.checkpoint_location)
        .option("compression", args.compression)
        .partitionBy(partition_column)
    )


def run(args: argparse.Namespace) -> int:
    """Consume Kafka and persist one mode using the native Parquet file sink."""
    from pyspark.sql import SparkSession

    prepare_storage_pair(args)
    app_name = "FleetStreamTelemetryCurated" if args.mode == "curated" else "FleetStreamTelemetryQuarantine"
    builder = (
        SparkSession.builder.appName(app_name)
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", KAFKA_CONNECTOR)
    )
    if args.mode == "curated":
        builder = builder.config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
    spark = builder.getOrCreate()
    query = None
    progress = ProgressAccumulator()
    storage_progress = StorageProgress()
    benchmark_events = BenchmarkEventWriter(args.benchmark_events_path, args.run_id)
    instrumentation_state = {"ready": False}

    def record_progress(value: Any) -> None:
        storage_progress.record(value)
        offsets = _kafka_offsets_from_progress(value)
        raw = value.json if hasattr(value, "json") else value
        if isinstance(raw, str):
            raw = json.loads(raw)
        query_id = str(raw.get("id", ""))
        query_run_id = str(raw.get("runId", ""))
        batch_id = int(raw.get("batchId", -1))
        input_rows = int(raw.get("numInputRows", 0))
        benchmark_events.write(
            "batch_committed", query_id=query_id, query_run_id=query_run_id,
            batch_id=batch_id, input_rows=input_rows,
            source_committed_next_offsets={str(partition): offset
                                           for partition, offset in offsets.items()},
            offset_evidence="successful_query_progress_after_batch_completion",
            spark_progress=raw,
        )
        if args.benchmark_events_path and offsets and not instrumentation_state["ready"]:
            instrumentation_state["ready"] = True
            benchmark_events.write(
                "ready", query_id=query_id, query_run_id=query_run_id,
                source_initialized=True, active_query_progress=True,
                source_offsets={str(partition): offset for partition, offset in offsets.items()},
            )

    listener = make_progress_listener(progress, record_progress)
    spark.streams.addListener(listener)
    gateway = None
    try:
        kafka_rows = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .option("failOnDataLoss", "true")
            .load()
        )
        output = build_storage_stream(kafka_rows, args.mode, args.watermark_delay)
        writer = build_parquet_writer(output, args)
        query_execution_started = time.perf_counter()
        query = _start_trigger(writer, args).start()
        if args.benchmark_events_path:
            benchmark_events.write("query_started", query_id=str(query.id),
                                   query_run_id=str(query.runId), active=query.isActive)
            wait_for_benchmark_stop(query, Path(args.benchmark_stop_file), benchmark_events)
            benchmark_events.write("query_termination_wait_initiated", query_id=str(query.id),
                                   query_run_id=str(query.runId))
        batches, source_rows = await_successful_query(query, progress)
        if args.benchmark_events_path:
            benchmark_events.write("query_termination_wait_completed", query_id=str(query.id),
                                   query_run_id=str(query.runId))
        query_execution_elapsed_seconds = time.perf_counter() - query_execution_started
        execution = storage_progress.snapshot()
        if execution["source_input_records"] != source_rows:
            raise RuntimeError(
                "storage progress and query input counts disagree: "
                f"{execution['source_input_records']} != {source_rows}"
            )
        execution.update(
            mode=args.mode,
            topic=args.topic,
            output_path=args.output_path,
            checkpoint_path=args.checkpoint_location,
            compression=args.compression,
            trigger_mode=args.trigger_mode,
            progress_batches=batches,
            query_execution_elapsed_seconds=query_execution_elapsed_seconds,
        )
        print(f"telemetry_storage_execution {json.dumps(execution, sort_keys=True)}", file=sys.stderr)
        return 0
    except KeyboardInterrupt:
        print("Interrupted; stopping telemetry storage query.", file=sys.stderr)
        return 130
    finally:
        active_error = sys.exc_info()[1]
        cleanup_errors: list[str] = []
        if args.benchmark_events_path:
            from pyspark import SparkContext
            gateway = SparkContext._gateway
        if query is not None and query.isActive:
            error = _cleanup_stage(benchmark_events, "streaming_query_stop", query.stop)
            if error is not None:
                cleanup_errors.append(f"streaming_query_stop: {error}")
        error = _cleanup_stage(benchmark_events, "listener_removal",
                               lambda: spark.streams.removeListener(listener))
        if error is not None:
            cleanup_errors.append(f"listener_removal: {error}")
        error = _cleanup_stage(benchmark_events, "spark_session_stop", spark.stop)
        if error is not None:
            cleanup_errors.append(f"spark_session_stop: {error}")
        if gateway is not None:
            thread_errors: list[str] = []

            def shutdown_callback_threads() -> None:
                thread_errors.extend(_shutdown_callback_server(gateway))
                if thread_errors:
                    raise RuntimeError("callback server threads did not stop: " + ", ".join(thread_errors))

            error = _cleanup_stage(benchmark_events, "callback_server_shutdown",
                                   shutdown_callback_threads)
            if error is not None:
                cleanup_errors.append(f"callback_server_shutdown: {error}")
            benchmark_events.write("background_thread_cleanup_completed",
                                   completed=not thread_errors, remaining_threads=thread_errors)
            if thread_errors:
                cleanup_errors.append(f"background callback threads remain: {thread_errors}")
        else:
            benchmark_events.write("background_thread_cleanup_completed", completed=True,
                                   remaining_threads=[])
        benchmark_events.write("storage_shutdown_complete", completed=not cleanup_errors,
                               cleanup_errors=cleanup_errors)
        if cleanup_errors and active_error is None:
            raise RuntimeError("storage shutdown failed: " + "; ".join(cleanup_errors))


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        validate_storage_args(args)
        return run(args)
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"error: telemetry storage failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
