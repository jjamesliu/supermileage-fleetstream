#!/usr/bin/env python3
"""Deduplicate validated telemetry by event ID with Spark watermark state."""

from __future__ import annotations

import json
import re
import sys
import threading
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, functions as F

if __package__:
    from processing.kafka_smoke_test import (
        KAFKA_CONNECTOR,
        ProgressAccumulator,
        await_successful_query,
        build_parser as build_kafka_parser,
        default_checkpoint_location,
        make_progress_listener,
        project_kafka_metadata,
        validate_args,
    )
    from processing.telemetry_validation import classify_telemetry
else:  # Running this file directly from processing/.
    from kafka_smoke_test import (
        KAFKA_CONNECTOR,
        ProgressAccumulator,
        await_successful_query,
        build_parser as build_kafka_parser,
        default_checkpoint_location,
        make_progress_listener,
        project_kafka_metadata,
        validate_args,
    )
    from telemetry_validation import classify_telemetry


DEFAULT_WATERMARK_DELAY = "2 minutes"
DEFAULT_SHUFFLE_PARTITIONS = 4
WATERMARK_PATTERN = re.compile(
    r"\s*[1-9][0-9]*\s*(milliseconds?|seconds?|minutes?|hours?|days?)\s*",
    re.IGNORECASE,
)
STATE_FIELDS = (
    ("state_rows_current", "numRowsTotal"),
    ("state_rows_updated", "numRowsUpdated"),
    ("state_rows_removed", "numRowsRemoved"),
    ("rows_dropped_by_watermark", "numRowsDroppedByWatermark"),
    ("state_memory_bytes", "memoryUsedBytes"),
)


@dataclass(frozen=True)
class BatchOutput:
    unique_valid_output_records: int


@dataclass(frozen=True)
class BatchReport:
    batch_id: int
    source_input_records: int | None
    unique_valid_output_records: int
    watermark: str | None
    processing_duration_ms: int | None
    state_operators: tuple[dict[str, Any], ...]

    def as_dict(self) -> dict[str, Any]:
        available_duplicate_counts = [
            operator["duplicate_rows_suppressed"]
            for operator in self.state_operators
            if operator["duplicate_rows_suppressed"] is not None
        ]
        duplicates = (
            sum(available_duplicate_counts)
            if self.state_operators
            and len(available_duplicate_counts) == len(self.state_operators)
            else None
        )
        return {
            "batch_id": self.batch_id,
            "source_input_records": self.source_input_records,
            "unique_valid_output_records": self.unique_valid_output_records,
            "watermark": self.watermark,
            "processing_duration_ms": self.processing_duration_ms,
            "duplicate_rows_suppressed": duplicates,
            "state_operators": list(self.state_operators),
        }


def build_parser():
    """Reuse the Kafka CLI and add state retention and shuffle settings."""
    parser = build_kafka_parser()
    parser.description = __doc__
    parser.set_defaults(
        checkpoint_location=default_checkpoint_location("telemetry-dedup"),
        processing_interval="2 seconds",
    )
    parser.add_argument("--watermark-delay", default=DEFAULT_WATERMARK_DELAY)
    parser.add_argument(
        "--shuffle-partitions", type=int, default=DEFAULT_SHUFFLE_PARTITIONS
    )
    parser.epilog = (
        "Stateful query changes, especially shuffle partition count or operator "
        "definitions, may require a new checkpoint. Existing checkpoints are never reset."
    )
    return parser


def validate_dedup_args(args) -> None:
    """Validate shared Kafka options plus the watermark and shuffle settings."""
    validate_args(args)
    if not WATERMARK_PATTERN.fullmatch(args.watermark_delay):
        raise ValueError(
            "--watermark-delay must be a positive interval such as '2 minutes'"
        )
    if args.shuffle_partitions <= 0:
        raise ValueError("--shuffle-partitions must be a positive integer")


def build_deduplicated_stream(classified: DataFrame, watermark_delay: str) -> DataFrame:
    """Filter invalid events before applying event-time stateful deduplication."""
    return (
        classified.filter(F.col("is_valid"))
        .withWatermark("event_time", watermark_delay)
        .dropDuplicatesWithinWatermark(["event_id"])
    )


def _optional_int(value: Any) -> int | None:
    return int(value) if value is not None else None


def normalize_progress(progress: dict[str, Any]) -> dict[str, Any]:
    """Extract batch, watermark, duration, and available operator metrics."""
    batch_id = int(progress["batchId"])
    source_input = progress.get("numInputRows")
    if source_input is None:
        sources = progress.get("sources") or []
        source_values = [source.get("numInputRows") for source in sources]
        source_input = (
            sum(int(value) for value in source_values)
            if source_values and all(value is not None for value in source_values)
            else None
        )
    state_operators = []
    for operator in progress.get("stateOperators") or []:
        custom_metrics = operator.get("customMetrics") or {}
        normalized_operator = {
            "operator_name": operator.get("operatorName"),
            **{
                output_name: _optional_int(operator.get(source_name))
                for output_name, source_name in STATE_FIELDS
            },
            "duplicate_rows_suppressed": _optional_int(
                custom_metrics.get("numDroppedDuplicateRows")
            ),
            "custom_metrics": dict(custom_metrics),
        }
        state_operators.append(normalized_operator)
    durations = progress.get("durationMs") or {}
    event_time = progress.get("eventTime") or {}
    return {
        "batch_id": batch_id,
        "source_input_records": _optional_int(source_input),
        "watermark": event_time.get("watermark"),
        "processing_duration_ms": _optional_int(
            durations.get("triggerExecution")
        ),
        "state_operators": tuple(state_operators),
    }


class DedupExecutionMetrics:
    """Join asynchronous Spark progress and foreachBatch output by batch ID."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._outputs: dict[int, BatchOutput] = {}
        self._progress: dict[int, dict[str, Any]] = {}
        self._reports: dict[int, BatchReport] = {}

    def record_output(self, batch_id: int, output: BatchOutput) -> BatchReport | None:
        with self._lock:
            existing = self._outputs.get(batch_id)
            if existing is not None and existing != output:
                raise RuntimeError(f"conflicting output counts for batch {batch_id}")
            if existing is not None and batch_id in self._reports:
                return None
            self._outputs[batch_id] = output
            return self._complete_locked(batch_id)

    def record_progress(self, progress: dict[str, Any]) -> BatchReport | None:
        normalized = normalize_progress(progress)
        batch_id = normalized["batch_id"]
        with self._lock:
            existing = self._progress.get(batch_id)
            if existing is not None and existing != normalized:
                raise RuntimeError(f"conflicting progress metrics for batch {batch_id}")
            if existing is not None and batch_id in self._reports:
                return None
            self._progress[batch_id] = normalized
            return self._complete_locked(batch_id)

    def _complete_locked(self, batch_id: int) -> BatchReport | None:
        if batch_id in self._reports:
            return None
        output = self._outputs.get(batch_id)
        progress = self._progress.get(batch_id)
        if output is None or progress is None:
            return None
        report = BatchReport(
            batch_id=batch_id,
            source_input_records=progress["source_input_records"],
            unique_valid_output_records=output.unique_valid_output_records,
            watermark=progress["watermark"],
            processing_duration_ms=progress["processing_duration_ms"],
            state_operators=progress["state_operators"],
        )
        self._reports[batch_id] = report
        return report

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            unmatched_outputs = sorted(set(self._outputs) - set(self._progress))
            unmatched_progress = sorted(set(self._progress) - set(self._outputs))
            if unmatched_outputs or unmatched_progress:
                raise RuntimeError(
                    "dedup batch accounting is incomplete: "
                    f"outputs without progress={unmatched_outputs}, "
                    f"progress without outputs={unmatched_progress}"
                )
            reports = tuple(self._reports[key] for key in sorted(self._reports))

        source_values = [report.source_input_records for report in reports]
        state_metric_values = [
            report.as_dict()["duplicate_rows_suppressed"] for report in reports
        ]
        flattened_operators = [
            operator for report in reports for operator in report.state_operators
        ]

        def sum_state_metric(name: str) -> int | None:
            if not reports or any(not report.state_operators for report in reports):
                return None
            values = [operator[name] for operator in flattened_operators]
            return sum(values) if values and all(value is not None for value in values) else None

        latest_with_state = next(
            (report for report in reversed(reports) if report.state_operators), None
        )
        latest_watermark = next(
            (report.watermark for report in reversed(reports) if report.watermark), None
        )
        return {
            "batches": len(reports),
            "source_input_records": (
                sum(source_values)
                if source_values and all(value is not None for value in source_values)
                else 0 if not source_values else None
            ),
            "unique_valid_output_records": sum(
                report.unique_valid_output_records for report in reports
            ),
            "duplicate_rows_suppressed": (
                sum(state_metric_values)
                if state_metric_values and all(value is not None for value in state_metric_values)
                else None
            ),
            "watermark": latest_watermark,
            "state_metrics_as_of_batch_id": (
                latest_with_state.batch_id if latest_with_state else None
            ),
            "state_rows_current": (
                sum(op["state_rows_current"] for op in latest_with_state.state_operators)
                if latest_with_state
                and all(op["state_rows_current"] is not None for op in latest_with_state.state_operators)
                else None
            ),
            "state_memory_bytes_current": (
                sum(op["state_memory_bytes"] for op in latest_with_state.state_operators)
                if latest_with_state
                and all(op["state_memory_bytes"] is not None for op in latest_with_state.state_operators)
                else None
            ),
            "state_rows_updated": sum_state_metric("state_rows_updated"),
            "state_rows_removed": sum_state_metric("state_rows_removed"),
            "rows_dropped_by_watermark": sum_state_metric("rows_dropped_by_watermark"),
        }


class DiagnosticSampleBudget:
    """Bound the number of unique output examples printed for one execution."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._used = 0

    def remaining(self) -> int:
        return self._limit - self._used

    def consume(self, count: int) -> None:
        if count < 0 or self._used + count > self._limit:
            raise RuntimeError("dedup diagnostic sample budget was exceeded")
        self._used += count


def _print_batch_report(report: BatchReport) -> None:
    print(f"telemetry_dedup_batch {json.dumps(report.as_dict(), sort_keys=True)}", file=sys.stderr)


def run(args) -> int:
    """Run one Kafka deduplication query and emit bounded JSON diagnostics."""
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("FleetStreamTelemetryDeduplication")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .config("spark.jars.packages", KAFKA_CONNECTOR)
        .getOrCreate()
    )
    query = None
    progress = ProgressAccumulator()
    metrics = DedupExecutionMetrics()
    sample_budget = DiagnosticSampleBudget(args.sample_rows)

    def record_progress(progress_event: dict[str, Any]) -> None:
        report = metrics.record_progress(progress_event)
        if report is not None:
            _print_batch_report(report)

    listener = make_progress_listener(progress, record_progress)
    spark.streams.addListener(listener)

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        cached = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            unique_count = cached.count()  # Fully consumes stateful output.
            report = metrics.record_output(
                batch_id, BatchOutput(unique_valid_output_records=int(unique_count))
            )
            if report is not None:
                _print_batch_report(report)

            sample_limit = sample_budget.remaining()
            if sample_limit:
                samples = (
                    cached.limit(sample_limit)
                    .select(
                        "event_id", "vehicle_id", "run_id", "sequence_number",
                        "event_time", "payload", "vehicle_key", "topic",
                        "partition", "offset", "kafka_timestamp",
                    )
                    .toJSON()
                    .collect()
                )
                sample_budget.consume(len(samples))
                for sample in samples:
                    print(f"telemetry_dedup_sample {sample}", file=sys.stderr)
        finally:
            cached.unpersist()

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
        classified = classify_telemetry(project_kafka_metadata(kafka_rows))
        unique_events = build_deduplicated_stream(classified, args.watermark_delay)
        writer = (
            unique_events.writeStream.foreachBatch(process_batch)
            .outputMode("append")
            .option("checkpointLocation", args.checkpoint_location)
        )
        trigger = (
            writer.trigger(availableNow=True)
            if args.trigger_mode == "available-now"
            else writer.trigger(processingTime=args.processing_interval)
        )
        query = trigger.start()
        progress_batches, progress_input = await_successful_query(query, progress)
        execution = metrics.snapshot()
        if execution["source_input_records"] != progress_input:
            raise RuntimeError(
                "dedup progress and query input counts disagree: "
                f"{execution['source_input_records']} != {progress_input}"
            )
        execution["progress_batches"] = progress_batches
        print(f"telemetry_dedup_execution {json.dumps(execution, sort_keys=True)}", file=sys.stderr)
        return 0
    except KeyboardInterrupt:
        print("Interrupted; stopping telemetry deduplication query.", file=sys.stderr)
        return 130
    finally:
        try:
            if query is not None and query.isActive:
                query.stop()
        finally:
            try:
                spark.streams.removeListener(listener)
            finally:
                spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        validate_dedup_args(args)
        return run(args)
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"error: telemetry deduplication failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
