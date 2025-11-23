import hashlib
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from processing.kafka_smoke_test import ProgressAccumulator, await_successful_query, make_progress_listener
from processing.telemetry_dedup import (
    BatchOutput,
    DedupExecutionMetrics,
    DiagnosticSampleBudget,
    build_deduplicated_stream,
    build_parser,
    normalize_progress,
    validate_dedup_args,
)
from processing.telemetry_validation import classify_telemetry


def canonical_event_id(sequence_number: int) -> str:
    parts = ("vehicle-1", "dedup-test", str(sequence_number))
    framed = b"".join(
        len(encoded).to_bytes(8, "big") + encoded
        for encoded in (part.encode("utf-8") for part in parts)
    )
    return "sha256:" + hashlib.sha256(framed).hexdigest()


def event(seed: str, event_time: str, *, source: str = "synthetic") -> dict:
    sequence_number = ord(seed) - ord("a")
    return {
        "schema_version": 1,
        "event_id": canonical_event_id(sequence_number),
        "vehicle_id": "vehicle-1",
        "run_id": "dedup-test",
        "sequence_number": sequence_number,
        "event_time": event_time,
        "source": source,
        "speed_mps": 8.0,
        "acceleration_mps2": 0.0,
        "motor_rpm": 170.0,
        "voltage_v": 48.0,
        "current_a": 1.0,
        "power_w": 48.0,
        "motor_temp_c": None,
        "distance_m": 1.0,
    }


class TelemetryDedupArgumentTests(unittest.TestCase):
    def test_defaults_and_unique_checkpoint(self):
        args = build_parser().parse_args([])
        second_args = build_parser().parse_args([])
        self.assertEqual(args.bootstrap_servers, "localhost:9092")
        self.assertEqual(args.master, "local[4]")
        self.assertEqual(args.starting_offsets, "earliest")
        self.assertEqual(args.max_offsets_per_trigger, 15_000)
        self.assertEqual(args.trigger_mode, "available-now")
        self.assertEqual(args.processing_interval, "2 seconds")
        self.assertEqual(args.watermark_delay, "2 minutes")
        self.assertEqual(args.shuffle_partitions, 4)
        self.assertIn("telemetry-dedup", args.checkpoint_location)
        self.assertNotEqual(args.checkpoint_location, second_args.checkpoint_location)
        validate_dedup_args(args)

    def test_rejects_invalid_watermark_and_shuffle_configuration(self):
        args = build_parser().parse_args(["--watermark-delay", "0 seconds"])
        with self.assertRaisesRegex(ValueError, "watermark-delay"):
            validate_dedup_args(args)
        args = build_parser().parse_args(["--shuffle-partitions", "0"])
        with self.assertRaisesRegex(ValueError, "shuffle-partitions"):
            validate_dedup_args(args)


class DedupProgressMetricTests(unittest.TestCase):
    def test_reports_supported_state_metrics_and_direct_duplicate_count(self):
        progress = {
            "batchId": 3,
            "numInputRows": 7,
            "durationMs": {"triggerExecution": 51},
            "eventTime": {"watermark": "2026-01-01T00:00:00.000Z"},
            "stateOperators": [
                {
                    "operatorName": "dedupeWithinWatermark",
                    "numRowsTotal": 4,
                    "numRowsUpdated": 3,
                    "numRowsRemoved": 1,
                    "numRowsDroppedByWatermark": 2,
                    "memoryUsedBytes": 4096,
                    "customMetrics": {"numDroppedDuplicateRows": 5},
                }
            ],
        }
        normalized = normalize_progress(progress)
        self.assertEqual(normalized["source_input_records"], 7)
        self.assertEqual(normalized["watermark"], "2026-01-01T00:00:00.000Z")
        operator = normalized["state_operators"][0]
        self.assertEqual(operator["state_rows_current"], 4)
        self.assertEqual(operator["state_rows_updated"], 3)
        self.assertEqual(operator["state_rows_removed"], 1)
        self.assertEqual(operator["rows_dropped_by_watermark"], 2)
        self.assertEqual(operator["state_memory_bytes"], 4096)
        self.assertEqual(operator["duplicate_rows_suppressed"], 5)

    def test_missing_optional_state_metrics_remain_null(self):
        normalized = normalize_progress(
            {"batchId": 0, "numInputRows": 0, "stateOperators": [{}]}
        )
        operator = normalized["state_operators"][0]
        self.assertIsNone(operator["state_rows_current"])
        self.assertIsNone(operator["duplicate_rows_suppressed"])

    def test_repeated_progress_and_output_callbacks_count_one_batch_once(self):
        metrics = DedupExecutionMetrics()
        progress = {
            "batchId": 1,
            "numInputRows": 5,
            "eventTime": {"watermark": "2026-01-01T00:00:00.000Z"},
            "stateOperators": [
                {
                    "operatorName": "dedupeWithinWatermark",
                    "numRowsTotal": 2,
                    "numRowsUpdated": 2,
                    "numRowsRemoved": 0,
                    "numRowsDroppedByWatermark": 0,
                    "memoryUsedBytes": 128,
                    "customMetrics": {"numDroppedDuplicateRows": 3},
                }
            ],
        }
        self.assertIsNone(metrics.record_progress(progress))
        report = metrics.record_output(1, BatchOutput(2))
        self.assertEqual(report.as_dict()["duplicate_rows_suppressed"], 3)
        self.assertIsNone(metrics.record_progress(progress))
        self.assertIsNone(metrics.record_output(1, BatchOutput(2)))
        snapshot = metrics.snapshot()
        self.assertEqual(snapshot["batches"], 1)
        self.assertEqual(snapshot["source_input_records"], 5)
        self.assertEqual(snapshot["unique_valid_output_records"], 2)
        self.assertEqual(snapshot["duplicate_rows_suppressed"], 3)
        self.assertEqual(snapshot["state_rows_current"], 2)

    def test_duplicate_count_is_unavailable_when_spark_does_not_report_it(self):
        metrics = DedupExecutionMetrics()
        progress = {
            "batchId": 0,
            "numInputRows": 1,
            "stateOperators": [{"numRowsTotal": 1}],
        }
        metrics.record_output(0, BatchOutput(1))
        metrics.record_progress(progress)
        self.assertIsNone(metrics.snapshot()["duplicate_rows_suppressed"])

    def test_execution_totals_sum_counters_but_keep_latest_state_gauges(self):
        metrics = DedupExecutionMetrics()
        for batch_id, state_rows, updated, duplicates in ((0, 8, 8, 2), (1, 3, 1, 4)):
            metrics.record_progress(
                {
                    "batchId": batch_id,
                    "numInputRows": 10,
                    "stateOperators": [
                        {
                            "operatorName": "dedupeWithinWatermark",
                            "numRowsTotal": state_rows,
                            "numRowsUpdated": updated,
                            "numRowsRemoved": 0,
                            "numRowsDroppedByWatermark": 0,
                            "memoryUsedBytes": state_rows * 100,
                            "customMetrics": {"numDroppedDuplicateRows": duplicates},
                        }
                    ],
                }
            )
            metrics.record_output(batch_id, BatchOutput(6))
        result = metrics.snapshot()
        self.assertEqual(result["source_input_records"], 20)
        self.assertEqual(result["unique_valid_output_records"], 12)
        self.assertEqual(result["duplicate_rows_suppressed"], 6)
        self.assertEqual(result["state_rows_updated"], 9)
        self.assertEqual(result["state_rows_current"], 3)
        self.assertEqual(result["state_memory_bytes_current"], 300)

    def test_output_is_required_for_every_progress_batch_and_vice_versa(self):
        metrics = DedupExecutionMetrics()
        metrics.record_progress({"batchId": 2, "numInputRows": 0})
        with self.assertRaisesRegex(RuntimeError, "accounting is incomplete"):
            metrics.snapshot()

    def test_diagnostic_sampling_is_bounded(self):
        budget = DiagnosticSampleBudget(2)
        self.assertEqual(budget.remaining(), 2)
        budget.consume(2)
        self.assertEqual(budget.remaining(), 0)
        with self.assertRaisesRegex(RuntimeError, "budget was exceeded"):
            budget.consume(1)


class TelemetryDedupStreamingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("FleetStreamTelemetryDedupTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="fleetstream-dedup-")
        self.root = Path(self.temp.name)
        self.input_dir = self.root / "input"
        self.checkpoint = self.root / "checkpoint"
        self.input_dir.mkdir()

    def tearDown(self):
        self.temp.cleanup()

    def write_batch(self, filename: str, events: list[dict]) -> None:
        path = self.input_dir / filename
        path.write_text(
            "".join(json.dumps(value, separators=(",", ":")) + "\n" for value in events),
            encoding="utf-8",
        )

    def run_query(self, checkpoint: Path | None = None, delay: str = "2 minutes"):
        source = (
            self.spark.readStream.format("text")
            .option("maxFilesPerTrigger", 1)
            .load(str(self.input_dir))
        )
        kafka_shape = source.select(
            F.lit("vehicle-1").alias("vehicle_key"),
            F.col("value").alias("payload"),
            F.lit("file-test").alias("topic"),
            F.lit(0).cast("int").alias("partition"),
            F.lit(0).cast("long").alias("offset"),
            F.lit(None).cast("timestamp").alias("kafka_timestamp"),
        )
        unique = build_deduplicated_stream(classify_telemetry(kafka_shape), delay)
        emitted: list[dict] = []
        progress_records: list[dict] = []
        progress = ProgressAccumulator()

        def capture_progress(record):
            normalized = normalize_progress(record)
            normalized["max_event_time"] = (record.get("eventTime") or {}).get("max")
            progress_records.append(normalized)

        listener = make_progress_listener(
            progress, capture_progress
        )
        self.spark.streams.addListener(listener)

        def collect_batch(batch_df, _batch_id):
            emitted.extend(row.asDict(recursive=True) for row in batch_df.collect())

        query = None
        try:
            query = (
                unique.writeStream.foreachBatch(collect_batch)
                .outputMode("append")
                .option("checkpointLocation", str(checkpoint or self.checkpoint))
                .trigger(availableNow=True)
                .start()
            )
            batches, input_rows = await_successful_query(query, progress)
            return emitted, batches, input_rows, progress_records
        finally:
            if query is not None and query.isActive:
                query.stop()
            self.spark.streams.removeListener(listener)

    def test_unique_events_and_within_and_cross_batch_duplicates(self):
        duplicate = event("a", "2026-01-01T00:00:00Z")
        same_measurements_new_id = event("b", "2026-01-01T00:00:00Z")
        invalid_reservation = event("c", "2026-01-01T00:00:00Z", source="invalid")
        self.write_batch(
            "batch-1.txt",
            [duplicate, duplicate, same_measurements_new_id, invalid_reservation],
        )
        self.write_batch(
            "batch-2.txt",
            [duplicate, event("c", "2026-01-01T00:00:00Z"), event("d", "2026-01-01T00:00:00Z")],
        )

        emitted, batches, input_rows, _ = self.run_query()
        ids = [row["event_id"] for row in emitted]
        self.assertGreaterEqual(batches, 2)
        self.assertEqual(input_rows, 7)
        self.assertCountEqual(
            ids,
            [canonical_event_id(ord(seed) - ord("a")) for seed in ("a", "b", "c", "d")],
        )

    def test_checkpoint_recovers_deduplication_state_and_empty_resume_succeeds(self):
        first = event("e", "2026-01-01T00:00:00Z")
        self.write_batch("first.txt", [first])
        first_output, _, _, _ = self.run_query()
        self.assertEqual(len(first_output), 1)

        self.write_batch("second.txt", [first])
        second_output, _, second_input, _ = self.run_query()
        self.assertEqual(second_input, 1)
        self.assertEqual(second_output, [])

        empty_output, _, empty_input, _ = self.run_query()
        self.assertEqual(empty_input, 0)
        self.assertEqual(empty_output, [])

    @staticmethod
    def _instant_epoch(value: str) -> float:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.replace(tzinfo=timezone.utc).timestamp()

    def _watermark_epoch(self, progress_records: list[dict]) -> float | None:
        watermarks = [record["watermark"] for record in progress_records if record["watermark"]]
        return self._instant_epoch(watermarks[-1]) if watermarks else None

    def _max_event_epoch(self, progress_records: list[dict]) -> float | None:
        event_times = [record["max_event_time"] for record in progress_records
                       if record.get("max_event_time")]
        return self._instant_epoch(event_times[-1]) if event_times else None

    @staticmethod
    def _all_state_operators(progress_records: list[dict]) -> list[dict]:
        return [
            operator
            for record in progress_records
            for operator in record["state_operators"]
        ]

    def test_watermark_advances_from_observed_event_times(self):
        # Release one file only after the prior AvailableNow query has committed.
        # This makes each event's arrival stage explicit; pre-staging all files
        # only proves a total batch count, not which event saw which watermark.
        base_time = "2026-01-01T00:00:00Z"
        self.write_batch("batch-0.txt", [event("f", base_time)])
        _, _, first_input, first_progress = self.run_query(delay="10 seconds")
        self.assertEqual(first_input, 1)
        first_watermark = self._watermark_epoch(first_progress)
        self.assertIsNotNone(first_watermark, first_progress)
        base_epoch = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
        self.assertEqual(self._max_event_epoch(first_progress), base_epoch)

        seen_watermarks = [first_watermark]
        observed_watermark = first_watermark
        for index, seed in enumerate(("g", "h", "i"), start=1):
            observed_time = f"2026-01-01T01:00:0{index}Z"
            self.write_batch(
                f"batch-{index}.txt",
                [event(seed, observed_time)],
            )
            _, _, stage_input, stage_progress = self.run_query(delay="10 seconds")
            self.assertEqual(stage_input, 1)
            observed_watermark = self._watermark_epoch(stage_progress)
            self.assertEqual(self._max_event_epoch(stage_progress), self._instant_epoch(observed_time))
            if observed_watermark is not None:
                seen_watermarks.append(observed_watermark)
            if observed_watermark is not None and observed_watermark > base_epoch:
                break

        self.assertGreaterEqual(len(seen_watermarks), 2)
        self.assertEqual(seen_watermarks, sorted(seen_watermarks))
        self.assertGreater(observed_watermark, base_epoch)

    def test_late_record_is_dropped_only_after_progress_reports_advanced_watermark(self):
        late_time = "2026-01-01T00:00:00Z"
        late_epoch = datetime(2026, 1, 1, tzinfo=timezone.utc).timestamp()
        self.write_batch("batch-0.txt", [event("f", late_time)])
        self.run_query(delay="10 seconds")

        watermark_advanced = False
        for index, seed in enumerate(("g", "h", "i", "j"), start=1):
            self.write_batch(
                f"batch-{index}.txt",
                [event(seed, f"2026-01-01T01:00:0{index}Z")],
            )
            _, _, stage_input, stage_progress = self.run_query(delay="10 seconds")
            self.assertEqual(stage_input, 1)
            self.assertEqual(
                self._max_event_epoch(stage_progress),
                self._instant_epoch(f"2026-01-01T01:00:0{index}Z"),
            )
            observed_watermark = self._watermark_epoch(stage_progress)
            if observed_watermark is not None and observed_watermark > late_epoch:
                watermark_advanced = True
                break

        self.assertTrue(watermark_advanced, "Spark progress never showed a watermark past late_time")

        late_event = event("k", late_time)
        self.write_batch("late-record.txt", [late_event])
        late_output, _, late_input, late_progress = self.run_query(delay="10 seconds")
        self.assertEqual(late_input, 1)
        self.assertEqual(self._max_event_epoch(late_progress), late_epoch)
        self.assertGreater(self._watermark_epoch(late_progress), late_epoch)
        self.assertNotIn(late_event["event_id"], [row["event_id"] for row in late_output])
        late_state = self._all_state_operators(late_progress)
        self.assertTrue(
            any(
                metric is not None and metric > 0
                for metric in (op["rows_dropped_by_watermark"] for op in late_state)
            ),
            late_state,
        )

    def test_state_expiration_is_confirmed_by_rows_removed_metric(self):
        self.write_batch("batch-0.txt", [event("f", "2026-01-01T00:00:00Z")])
        self.run_query(delay="10 seconds")

        removed_rows = 0
        all_progress = []
        for index, seed in enumerate(("g", "h", "i", "j"), start=1):
            self.write_batch(
                f"batch-{index}.txt",
                [event(seed, f"2026-01-01T01:00:0{index}Z")],
            )
            _, _, stage_input, stage_progress = self.run_query(delay="10 seconds")
            self.assertEqual(stage_input, 1)
            all_progress.extend(stage_progress)
            removed_rows += sum(
                op["state_rows_removed"] or 0
                for op in self._all_state_operators(stage_progress)
            )
            if removed_rows:
                break

        self.assertGreater(removed_rows, 0, self._all_state_operators(all_progress))


if __name__ == "__main__":
    unittest.main()
