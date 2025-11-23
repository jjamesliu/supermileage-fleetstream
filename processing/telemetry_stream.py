#!/usr/bin/env python3
"""Classify Kafka telemetry events and print bounded validation diagnostics."""

from __future__ import annotations

import json
import sys
import threading
from dataclasses import dataclass
from typing import Any

from pyspark.sql import DataFrame, functions as F

if __package__:
    from processing.kafka_smoke_test import (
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
        ProgressAccumulator,
        await_successful_query,
        build_parser as build_kafka_parser,
        default_checkpoint_location,
        make_progress_listener,
        project_kafka_metadata,
        validate_args,
    )
    from telemetry_validation import classify_telemetry


@dataclass(frozen=True)
class BatchMetrics:
    input_records: int
    valid_records: int
    invalid_records: int
    error_counts: tuple[tuple[str, int], ...]


class ExecutionMetrics:
    """Track per-batch classification totals without counting retried batch IDs twice."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._batches: dict[int, BatchMetrics] = {}

    def record_batch(self, batch_id: int, metrics: BatchMetrics) -> bool:
        if metrics.input_records != metrics.valid_records + metrics.invalid_records:
            raise RuntimeError(
                f"batch {batch_id} violates input = valid + invalid: "
                f"{metrics.input_records} != {metrics.valid_records} + "
                f"{metrics.invalid_records}"
            )
        with self._lock:
            existing = self._batches.get(batch_id)
            if existing is not None:
                if existing != metrics:
                    raise RuntimeError(
                        f"conflicting telemetry metrics for repeated Spark batch {batch_id}"
                    )
                return False
            self._batches[batch_id] = metrics
            return True

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            batches = tuple(self._batches.values())
        error_counts: dict[str, int] = {}
        for batch in batches:
            for error_code, count in batch.error_counts:
                error_counts[error_code] = error_counts.get(error_code, 0) + count
        input_records = sum(batch.input_records for batch in batches)
        valid_records = sum(batch.valid_records for batch in batches)
        invalid_records = sum(batch.invalid_records for batch in batches)
        if input_records != valid_records + invalid_records:
            raise RuntimeError("execution metrics violate input = valid + invalid")
        return {
            "batches": len(batches),
            "input_records": input_records,
            "valid_records": valid_records,
            "invalid_records": invalid_records,
            "validation_error_counts": dict(sorted(error_counts.items())),
        }


class DiagnosticSampleBudget:
    """Enforce a total invalid-record sample limit across the whole query execution."""

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._used = 0
        self._lock = threading.Lock()

    def remaining(self) -> int:
        with self._lock:
            return self._limit - self._used

    def consume(self, count: int) -> None:
        with self._lock:
            if count < 0 or self._used + count > self._limit:
                raise RuntimeError("diagnostic sample budget was exceeded")
            self._used += count


def build_parser():
    """Reuse the Kafka/trigger arguments from the smoke test and add validation help."""
    parser = build_kafka_parser()
    parser.description = __doc__
    parser.set_defaults(
        checkpoint_location=default_checkpoint_location("telemetry-validation")
    )
    parser.epilog = (
        "--sample-rows caps invalid diagnostic samples across the entire query run. "
        "The default checkpoint is separate from the Kafka smoke-test checkpoint."
    )
    return parser


def _batch_metrics(frame: DataFrame) -> BatchMetrics:
    """Compute counts and validation error categories from one cached micro-batch."""
    aggregate = frame.agg(
        F.count(F.lit(1)).alias("input_records"),
        F.sum(F.when(F.col("is_valid"), 1).otherwise(0)).alias("valid_records"),
        F.sum(F.when(~F.col("is_valid"), 1).otherwise(0)).alias("invalid_records"),
    ).first()
    errors = (
        frame.select(F.explode("validation_errors").alias("validation_error"))
        .groupBy(F.split("validation_error", ":").getItem(0).alias("error_code"))
        .count()
        .collect()
    )
    return BatchMetrics(
        input_records=int(aggregate.input_records or 0),
        valid_records=int(aggregate.valid_records or 0),
        invalid_records=int(aggregate.invalid_records or 0),
        error_counts=tuple(sorted((row.error_code, int(row["count"])) for row in errors)),
    )


def run(args) -> int:
    """Run one classified Kafka query and report per-batch and total diagnostics."""
    from pyspark import StorageLevel
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("FleetStreamTelemetryValidation")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0")
        .getOrCreate()
    )
    query = None
    progress = ProgressAccumulator()
    listener = make_progress_listener(progress)
    metrics = ExecutionMetrics()
    sample_budget = DiagnosticSampleBudget(args.sample_rows)
    spark.streams.addListener(listener)

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        cached = batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            batch_metrics = _batch_metrics(cached)
            first_delivery = metrics.record_batch(batch_id, batch_metrics)
            if not first_delivery:
                return

            batch_summary = {
                "batch_id": batch_id,
                "input_records": batch_metrics.input_records,
                "valid_records": batch_metrics.valid_records,
                "invalid_records": batch_metrics.invalid_records,
                "validation_error_counts": dict(batch_metrics.error_counts),
            }
            print(f"telemetry_batch {json.dumps(batch_summary, sort_keys=True)}", file=sys.stderr)

            sample_limit = sample_budget.remaining()
            if sample_limit:
                samples = (
                    cached.filter(~F.col("is_valid"))
                    .limit(sample_limit)
                    .select(
                        "payload", "vehicle_key", "topic", "partition", "offset",
                        "kafka_timestamp", "validation_errors",
                    )
                    .toJSON()
                    .collect()
                )
                sample_budget.consume(len(samples))
                for sample in samples:
                    print(f"telemetry_invalid_sample {sample}", file=sys.stderr)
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
        writer = (
            classified.writeStream.foreachBatch(process_batch)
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
        if execution["input_records"] != progress_input:
            raise RuntimeError(
                "telemetry diagnostics and Spark query progress disagree on input count: "
                f"{execution['input_records']} != {progress_input}"
            )
        execution["progress_batches"] = progress_batches
        print(f"telemetry_execution {json.dumps(execution, sort_keys=True)}", file=sys.stderr)
        return 0
    except KeyboardInterrupt:
        print("Interrupted; stopping telemetry validation query.", file=sys.stderr)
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
        validate_args(args)
        return run(args)
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        print(f"error: telemetry validation failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

