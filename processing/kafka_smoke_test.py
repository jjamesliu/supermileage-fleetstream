#!/usr/bin/env python3
"""Read Kafka records with Spark Structured Streaming and show their metadata."""

from __future__ import annotations

import argparse
import json
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any


SPARK_VERSION = "4.3.0"
SCALA_BINARY_VERSION = "2.13"
KAFKA_CONNECTOR = (
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_BINARY_VERSION}:"
    f"{SPARK_VERSION}"
)
DEFAULT_TOPIC = "fleetstream.telemetry.raw"


def default_checkpoint_location() -> str:
    """Return a new checkpoint path so a default run starts from its chosen offsets."""
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime()) + f"-{time.time_ns()}"
    return str(Path(__file__).resolve().parent / ".checkpoints" / f"kafka-smoke-{stamp}")


def build_parser() -> argparse.ArgumentParser:
    """Define the small set of connection, output, and trigger options."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--master", default="local[4]", help="Spark master URL")
    parser.add_argument("--checkpoint-location", default=default_checkpoint_location())
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=15_000)
    parser.add_argument("--sample-rows", type=int, default=20)
    parser.add_argument(
        "--trigger-mode", choices=("available-now", "processing-time"),
        default="available-now",
    )
    parser.add_argument(
        "--processing-interval", default="5 seconds",
        help='Spark interval such as "5 seconds" (processing-time mode only)',
    )
    return parser


def validate_args(args: argparse.Namespace) -> None:
    """Reject incomplete connection settings and invalid trigger/rate values."""
    for name in ("bootstrap_servers", "topic", "master", "checkpoint_location"):
        if not getattr(args, name, "").strip():
            raise ValueError(f"--{name.replace('_', '-')} must not be empty")
    if args.max_offsets_per_trigger <= 0:
        raise ValueError("--max-offsets-per-trigger must be a positive integer")
    if args.sample_rows < 0:
        raise ValueError("--sample-rows must be zero or greater")
    offsets = args.starting_offsets.strip()
    if offsets not in {"earliest", "latest"}:
        try:
            parsed_offsets = json.loads(offsets)
        except json.JSONDecodeError as exc:
            raise ValueError(
                "--starting-offsets must be earliest, latest, or a valid Kafka offsets JSON object"
            ) from exc
        if not isinstance(parsed_offsets, dict):
            raise ValueError("--starting-offsets JSON must be an object")
    if args.trigger_mode == "processing-time":
        match = re.fullmatch(
            r"\s*([1-9][0-9]*)\s*(milliseconds?|seconds?|minutes?|hours?)\s*",
            args.processing_interval,
            re.IGNORECASE,
        )
        if not match:
            raise ValueError(
                "--processing-interval must be a positive interval such as '5 seconds'"
            )


def project_kafka_metadata(frame: Any) -> Any:
    """Cast Kafka's binary key/value and retain readable source metadata."""
    return frame.selectExpr(
        "CAST(key AS STRING) AS vehicle_key",
        "CAST(value AS STRING) AS payload",
        "topic",
        "partition",
        "offset",
        "timestamp AS kafka_timestamp",
    )


class ProgressAccumulator:
    """Accumulate input rows once per micro-batch, tolerating duplicate callbacks."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._batch_rows: dict[int, int] = {}

    def record(self, batch_id: int, input_rows: int) -> None:
        with self._lock:
            self._batch_rows.setdefault(batch_id, input_rows)

    def snapshot(self) -> tuple[int, int]:
        with self._lock:
            return len(self._batch_rows), sum(self._batch_rows.values())

    def wait_for(self, batch_id: int, timeout: float = 10.0) -> bool:
        """Wait for the listener to report a known final batch after query completion."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if batch_id in self._batch_rows:
                    return True
            time.sleep(0.01)
        return False


def _progress_value(progress: Any, name: str) -> int:
    """Read a progress property from either PySpark's object or JSON mapping."""
    if isinstance(progress, dict):
        return int(progress[name])
    return int(getattr(progress, name))


def run(args: argparse.Namespace) -> int:
    """Start Spark, consume Kafka, show records, and report counted input rows."""
    try:
        from pyspark.sql import SparkSession
        from pyspark.sql.streaming import StreamingQueryListener
    except ImportError as exc:
        raise RuntimeError(
            "PySpark is missing. Activate processing/.venv and install "
            "processing/requirements.txt."
        ) from exc

    spark = (
        SparkSession.builder.appName("FleetStreamKafkaSmokeTest")
        .master(args.master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", KAFKA_CONNECTOR)
        .getOrCreate()
    )
    query = None
    accumulator = ProgressAccumulator()

    class Listener(StreamingQueryListener):
        def onQueryStarted(self, event: Any) -> None:
            pass

        def onQueryProgress(self, event: Any) -> None:
            progress = event.progress
            accumulator.record(
                _progress_value(progress, "batchId"),
                _progress_value(progress, "numInputRows"),
            )

        def onQueryIdle(self, event: Any) -> None:
            pass

        def onQueryTerminated(self, event: Any) -> None:
            pass

    listener = Listener()
    spark.streams.addListener(listener)
    try:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
            .option("failOnDataLoss", "true")
            .load()
        )
        projected = project_kafka_metadata(source)
        writer = (
            projected.writeStream.format("console")
            .outputMode("append")
            .option("truncate", "false")
            .option("numRows", str(args.sample_rows))
            .option("checkpointLocation", args.checkpoint_location)
        )
        trigger = (
            writer.trigger(availableNow=True)
            if args.trigger_mode == "available-now"
            else writer.trigger(processingTime=args.processing_interval)
        )
        query = trigger.start()
        query.awaitTermination()

        last_progress = query.lastProgress
        if last_progress is not None:
            last_batch_id = _progress_value(last_progress, "batchId")
            if not accumulator.wait_for(last_batch_id):
                raise RuntimeError(
                    f"Timed out waiting for Spark progress callback for batch {last_batch_id}"
                )
        batches, rows = accumulator.snapshot()
        print(
            f"Spark input summary: batches={batches} total_input_records={rows}",
            file=sys.stderr,
        )
        return 0
    except KeyboardInterrupt:
        print("Interrupted; stopping Spark query.", file=sys.stderr)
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
        print(f"error: Spark smoke test failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
