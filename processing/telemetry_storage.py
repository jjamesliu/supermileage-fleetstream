#!/usr/bin/env python3
"""Persist classified FleetStream telemetry to curated or quarantine Parquet."""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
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

        latest_operator_batch = next(
            (batch for batch in reversed(batches) if batch["state_operators"]), None
        )
        latest_operators = latest_operator_batch["state_operators"] if latest_operator_batch else []
        return {
            "observed_progress_batches": len(batches),
            "observed_batch_ids": [batch["batch_id"] for batch in batches],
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
            "state_rows_updated": sum_metric("state_rows_updated"),
            "state_rows_removed": sum_metric("state_rows_removed"),
            "rows_dropped_by_watermark": sum_metric("rows_dropped_by_watermark"),
            "duplicate_rows_suppressed": sum_metric("duplicate_rows_suppressed"),
            # Native file-sink output row counts are not consistently exposed by Spark.
            "sink_output_records": None,
        }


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
    listener = make_progress_listener(progress, storage_progress.record)
    spark.streams.addListener(listener)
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
        query = _start_trigger(writer, args).start()
        batches, source_rows = await_successful_query(query, progress)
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
        )
        print(f"telemetry_storage_execution {json.dumps(execution, sort_keys=True)}", file=sys.stderr)
        return 0
    except KeyboardInterrupt:
        print("Interrupted; stopping telemetry storage query.", file=sys.stderr)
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
