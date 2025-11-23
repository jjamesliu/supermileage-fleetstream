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
from typing import Any, Callable


SPARK_VERSION = "4.3.0"
SCALA_BINARY_VERSION = "2.13"
KAFKA_CONNECTOR = (
    f"org.apache.spark:spark-sql-kafka-0-10_{SCALA_BINARY_VERSION}:"
    f"{SPARK_VERSION}"
)
DEFAULT_TOPIC = "fleetstream.telemetry.raw"
LISTENER_TERMINATION_TIMEOUT_SECONDS = 10.0


def default_checkpoint_location(prefix: str = "kafka-smoke") -> str:
    """Return a new checkpoint path so a default run starts from its chosen offsets."""
    stamp = time.strftime("%Y%m%dT%H%M%S", time.gmtime()) + f"-{time.time_ns()}"
    return str(Path(__file__).resolve().parent / ".checkpoints" / f"{prefix}-{stamp}")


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
    """Accumulate per-batch input and wait for the query listener's terminal event."""

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._batch_rows: dict[int, int] = {}
        self._termination_errors: dict[str, str | None] = {}
        self._accounting_error: str | None = None

    def record(self, batch_id: int, input_rows: int) -> None:
        with self._condition:
            if batch_id < 0 or input_rows < 0:
                self._accounting_error = (
                    f"invalid Spark progress values: batch_id={batch_id}, "
                    f"input_rows={input_rows}"
                )
            elif batch_id in self._batch_rows and self._batch_rows[batch_id] != input_rows:
                self._accounting_error = (
                    f"conflicting progress values for Spark batch {batch_id}: "
                    f"{self._batch_rows[batch_id]} and {input_rows} input rows"
                )
            else:
                # Spark may deliver the same progress notification more than once.
                self._batch_rows.setdefault(batch_id, input_rows)
            self._condition.notify_all()

    def mark_terminated(self, run_id: str, exception: str | None) -> None:
        """Record this query run's terminal event, including a reported failure."""
        with self._condition:
            self._termination_errors[run_id] = exception
            self._condition.notify_all()

    def mark_accounting_error(self, error: Exception) -> None:
        """Preserve callback parsing/recording failures for the main query thread."""
        with self._condition:
            self._accounting_error = str(error)
            self._condition.notify_all()

    def wait_for_termination(
        self,
        run_id: str,
        timeout: float = LISTENER_TERMINATION_TIMEOUT_SECONDS,
    ) -> tuple[bool, str | None]:
        """Wait for the terminal event, which follows this run's progress callbacks."""
        deadline = time.monotonic() + timeout
        with self._condition:
            while run_id not in self._termination_errors and self._accounting_error is None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False, None
                self._condition.wait(remaining)
            if self._accounting_error is not None:
                raise RuntimeError(f"Spark progress accounting failed: {self._accounting_error}")
            return True, self._termination_errors[run_id]

    def snapshot(self) -> tuple[int, int]:
        with self._condition:
            if self._accounting_error is not None:
                raise RuntimeError(f"Spark progress accounting failed: {self._accounting_error}")
            return len(self._batch_rows), sum(self._batch_rows.values())


def _progress_value(progress: Any, name: str) -> int:
    """Read a progress property from either PySpark's object or JSON mapping."""
    if isinstance(progress, dict):
        return int(progress[name])
    return int(getattr(progress, name))


def make_progress_listener(
    accumulator: ProgressAccumulator,
    progress_callback: Callable[[Any], None] | None = None,
) -> Any:
    """Create the Spark listener shared by the smoke and validation applications."""
    from pyspark.sql.streaming import StreamingQueryListener

    class Listener(StreamingQueryListener):
        def onQueryStarted(self, event: Any) -> None:
            pass

        def onQueryProgress(self, event: Any) -> None:
            try:
                progress = event.progress
                accumulator.record(
                    _progress_value(progress, "batchId"),
                    _progress_value(progress, "numInputRows"),
                )
                if progress_callback is not None:
                    progress_callback(progress)
            except Exception as exc:
                accumulator.mark_accounting_error(exc)

        def onQueryIdle(self, event: Any) -> None:
            pass

        def onQueryTerminated(self, event: Any) -> None:
            try:
                accumulator.mark_terminated(str(event.runId), event.exception)
            except Exception as exc:
                accumulator.mark_accounting_error(exc)

    return Listener()


def await_successful_query(query: Any, progress: ProgressAccumulator) -> tuple[int, int]:
    """Propagate query errors, then drain listener notifications before summarizing."""
    # Spark's lastProgress can refer to progress recovered from an existing checkpoint.
    # A successful no-input run need not publish a new progress callback at all.
    query.awaitTermination()
    terminated, exception = progress.wait_for_termination(str(query.runId))
    if not terminated:
        raise RuntimeError(
            "Spark query terminated, but its progress listener did not deliver the "
            f"termination event for run {query.runId}"
        )
    if exception:
        raise RuntimeError(f"Spark query terminated with an error: {exception}")
    return progress.snapshot()


def run(args: argparse.Namespace) -> int:
    """Start Spark, consume Kafka, show records, and report counted input rows."""
    try:
        from pyspark.sql import SparkSession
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
    listener = make_progress_listener(accumulator)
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
        batches, rows = await_successful_query(query, accumulator)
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
