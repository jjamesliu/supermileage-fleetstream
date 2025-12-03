import json
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType, TimestampType

from processing.telemetry_storage import (
    CURATED_COLUMNS,
    QUARANTINE_COLUMNS,
    StorageProgress,
    build_parser,
    build_parquet_writer,
    build_storage_frame,
    prepare_storage_pair,
    validate_storage_args,
    wait_for_benchmark_stop,
    BenchmarkEventWriter,
    _shutdown_callback_server,
)
from processing.kafka_smoke_test import project_kafka_metadata
from processing.telemetry_validation import classify_telemetry


def canonical_event(event_id="sha256:" + "a" * 64, event_time="2026-12-13T23:59:59Z"):
    return {
        "schema_version": 1,
        "event_id": event_id,
        "vehicle_id": "vehicle-1",
        "run_id": "storage-test",
        "sequence_number": 7,
        "event_time": event_time,
        "source": "synthetic",
        "speed_mps": 2.5,
        "acceleration_mps2": 0.0,
        "motor_rpm": 50.0,
        "voltage_v": 48.0,
        "current_a": 1.0,
        "power_w": 48.0,
        "motor_temp_c": None,
        "distance_m": 3.0,
    }


class TelemetryStorageConfigurationTests(unittest.TestCase):
    def test_mode_defaults_and_supported_compression(self):
        curated = build_parser().parse_args(["--mode", "curated"])
        validate_storage_args(curated)
        self.assertTrue(curated.output_path.endswith("/data/curated/telemetry"))
        self.assertTrue(curated.checkpoint_location.endswith("/processing/.checkpoints/curated-telemetry"))
        self.assertEqual(curated.compression, "snappy")

        quarantine = build_parser().parse_args(["--mode", "quarantine"])
        validate_storage_args(quarantine)
        self.assertTrue(quarantine.output_path.endswith("/data/quarantine/telemetry"))
        self.assertTrue(quarantine.checkpoint_location.endswith("/processing/.checkpoints/quarantine-telemetry"))

        for codec in ("snappy", "zstd", "gzip", "uncompressed"):
            args = build_parser().parse_args(["--mode", "curated", "--compression", codec])
            validate_storage_args(args)

    def test_rejects_path_overlap_and_invalid_shared_values(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            args = build_parser().parse_args([
                "--mode", "curated", "--output-path", str(root / "data"),
                "--checkpoint-location", str(root / "data" / "checkpoint"),
            ])
            with self.assertRaisesRegex(ValueError, "non-overlapping"):
                validate_storage_args(args)

        args = build_parser().parse_args(["--mode", "quarantine", "--max-offsets-per-trigger", "0"])
        with self.assertRaisesRegex(ValueError, "max-offsets-per-trigger"):
            validate_storage_args(args)

        args = build_parser().parse_args(["--mode", "curated", "--shuffle-partitions", "0"])
        with self.assertRaisesRegex(ValueError, "shuffle-partitions"):
            validate_storage_args(args)

        args = build_parser().parse_args(["--mode", "curated", "--watermark-delay", "0 seconds"])
        with self.assertRaisesRegex(ValueError, "watermark-delay"):
            validate_storage_args(args)

        args = build_parser().parse_args(["--mode", "curated", "--output-path", ""])
        with self.assertRaisesRegex(ValueError, "output-path"):
            validate_storage_args(args)

    def test_manifest_pairs_paths_and_rejects_mismatch_or_unpaired_existing_data(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output, checkpoint = root / "out", root / "checkpoint"
            args = build_parser().parse_args([
                "--mode", "quarantine", "--output-path", str(output),
                "--checkpoint-location", str(checkpoint),
            ])
            validate_storage_args(args)
            manifest = prepare_storage_pair(args)
            self.assertTrue(manifest.exists())
            self.assertEqual(prepare_storage_pair(args), manifest)

            changed = build_parser().parse_args([
                "--mode", "quarantine", "--topic", "other.topic",
                "--output-path", str(output), "--checkpoint-location", str(checkpoint),
            ])
            validate_storage_args(changed)
            with self.assertRaisesRegex(ValueError, "do not match"):
                prepare_storage_pair(changed)

            unpaired = build_parser().parse_args([
                "--mode", "curated", "--output-path", str(root / "old-output"),
                "--checkpoint-location", str(root / "old-checkpoint"),
            ])
            validate_storage_args(unpaired)
            Path(unpaired.checkpoint_location).mkdir()
            with self.assertRaisesRegex(ValueError, "without a FleetStream pairing manifest"):
                prepare_storage_pair(unpaired)


class StorageProgressTests(unittest.TestCase):
    def test_callback_shutdown_wait_allows_py4j_accept_timeout(self):
        import threading

        order = []

        class ConnectionSocket:
            def shutdown(self, how):
                order.append(("socket_shutdown", how))

        class Connection:
            socket = ConnectionSocket()

            def join(self, timeout):
                order.append(("connection_join", timeout))

            def is_alive(self):
                return False

        class Server:
            callback_server_parameters = type("Params", (), {"accept_timeout": 0.01})()
            thread = None
            connections = (Connection(),)

        class Gateway:
            _callback_server = Server()

            def __init__(self):
                self.called = threading.Event()

            def shutdown_callback_server(self):
                order.append(("server_shutdown", None))
                self.called.set()

        gateway = Gateway()
        self.assertEqual(_shutdown_callback_server(gateway), [])
        self.assertTrue(gateway.called.is_set())
        self.assertEqual(order[0][0], "socket_shutdown")
        self.assertLess(order.index(("connection_join", order[1][1])),
                        order.index(("server_shutdown", None)))

    def test_benchmark_stop_poll_uses_seconds_and_stops_active_query(self):
        class FakeQuery:
            id = "query-1"
            runId = "run-1"
            isActive = True
            status = {"isTriggerActive": False}

            def __init__(self, stop_file):
                self.stop_file = stop_file
                self.timeouts = []

            def awaitTermination(self, timeout):
                self.timeouts.append(timeout)
                self.stop_file.touch()

            def stop(self):
                self.isActive = False

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            events_path = root / "events.jsonl"
            query = FakeQuery(root / "stop")
            wait_for_benchmark_stop(query, root / "stop", BenchmarkEventWriter(str(events_path), "run-1"))
            events = [json.loads(line)["event"] for line in events_path.read_text().splitlines()]
        self.assertEqual(query.timeouts, [0.2])
        self.assertEqual(events, ["shutdown_request_received", "streaming_query_stop_initiated",
                                  "streaming_query_stop_completed"])

    def test_benchmark_stop_rejects_query_termination_before_request(self):
        class FakeQuery:
            id = "query-1"
            runId = "run-1"
            isActive = False

        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(RuntimeError, "terminated before receiving"):
                wait_for_benchmark_stop(FakeQuery(), Path(directory) / "stop",
                                        BenchmarkEventWriter(None, "run-1"))

    def test_benchmark_stop_waits_for_active_trigger_before_query_stop(self):
        class FakeQuery:
            id = "query-1"
            runId = "run-1"
            isActive = True

            def __init__(self, stop_file):
                self.stop_file = stop_file
                self.trigger_active = True
                self.stop_called = False

            @property
            def status(self):
                return {"isTriggerActive": self.trigger_active}

            def awaitTermination(self, timeout):
                self.assert_poll_timeout(timeout)
                self.trigger_active = False

            def assert_poll_timeout(self, timeout):
                if timeout != 0.2:
                    raise AssertionError(f"unexpected await timeout {timeout}")

            def stop(self):
                self.stop_called = True
                self.isActive = False

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stop_file = root / "stop"
            stop_file.touch()
            events_path = root / "events.jsonl"
            query = FakeQuery(stop_file)
            wait_for_benchmark_stop(query, stop_file, BenchmarkEventWriter(str(events_path), "run-1"))
            events = [json.loads(line)["event"] for line in events_path.read_text().splitlines()]
        self.assertTrue(query.stop_called)
        self.assertEqual(events, ["shutdown_request_received", "shutdown_waiting_for_active_trigger",
                                  "streaming_query_stop_initiated", "streaming_query_stop_completed"])

    def test_benchmark_kafka_offsets_accept_empty_initial_progress(self):
        from processing.telemetry_storage import _kafka_offsets_from_progress

        progress = {"sources": [{
            "description": "KafkaV2[Subscribe[topic-a]]",
            "endOffset": '{"topic-a":{"0":0,"1":0,"2":0}}',
        }]}
        self.assertEqual(_kafka_offsets_from_progress(progress), {0: 0, 1: 0, 2: 0})

    def test_benchmark_offset_extraction_ignores_missing_non_kafka_offsets(self):
        from processing.telemetry_storage import _kafka_offsets_from_progress

        self.assertEqual(_kafka_offsets_from_progress({"sources": [
            {"description": "KafkaV2[topic-a]", "endOffset": None},
            {"description": "rate source", "endOffset": '{"0":7}'},
        ]}), {})

    def test_progress_is_deduplicated_and_gauges_are_not_summed(self):
        metrics = StorageProgress()
        first = {
            "batchId": 0, "numInputRows": 10,
            "durationMs": {"triggerExecution": 20},
            "eventTime": {"watermark": "2026-01-01T00:00:00.000Z"},
            "stateOperators": [{"numRowsTotal": 8, "numRowsUpdated": 8,
                                "numRowsRemoved": 0, "numRowsDroppedByWatermark": 0,
                                "memoryUsedBytes": 100, "customMetrics": {"numDroppedDuplicateRows": 2}}],
        }
        second = {
            "batchId": 1, "numInputRows": 5,
            "durationMs": {"triggerExecution": 30},
            "eventTime": {"watermark": "2026-01-01T00:01:00.000Z"},
            "stateOperators": [{"numRowsTotal": 3, "numRowsUpdated": 1,
                                "numRowsRemoved": 5, "numRowsDroppedByWatermark": 1,
                                "memoryUsedBytes": 80, "customMetrics": {"numDroppedDuplicateRows": 1}}],
        }
        metrics.record(first)
        metrics.record(first)
        metrics.record(second)
        result = metrics.snapshot()
        self.assertEqual(result["observed_batch_ids"], [0, 1])
        self.assertEqual(result["source_input_records"], 15)
        self.assertEqual(result["data_containing_batches"], 2)
        self.assertEqual(result["empty_or_maintenance_batches"], 0)
        self.assertEqual(result["batch_metrics"][0]["trigger_execution_duration_ms"], 20)
        self.assertEqual(result["state_memory_bytes_peak_observed"], 100)
        self.assertEqual(result["state_rows_current"], 3)
        self.assertEqual(result["state_rows_removed"], 5)
        self.assertEqual(result["duplicate_rows_suppressed"], 3)
        self.assertIsNone(result["sink_output_records"])

    def test_optional_state_metrics_remain_null(self):
        metrics = StorageProgress()
        metrics.record({"batchId": 0, "numInputRows": 0})
        result = metrics.snapshot()
        self.assertIsNone(result["state_rows_current"])
        self.assertIsNone(result["state_rows_removed"])
        self.assertEqual(result["source_input_records"], 0)
        self.assertEqual(result["data_containing_batches"], 0)
        self.assertEqual(result["empty_or_maintenance_batches"], 1)
        self.assertIsNone(result["state_memory_bytes_peak_observed"])

    def test_batch_classification_remains_null_when_source_counts_are_missing(self):
        metrics = StorageProgress()
        metrics.record({"batchId": 0, "durationMs": {"triggerExecution": 10}})
        result = metrics.snapshot()
        self.assertIsNone(result["data_containing_batches"])
        self.assertIsNone(result["empty_or_maintenance_batches"])


class TelemetryStorageSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("FleetStreamTelemetryStorageTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        if cls.spark.conf.get("spark.sql.session.timeZone") != "UTC":
            raise AssertionError("storage Spark tests require UTC session timezone")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="fleetstream-storage-")
        self.root = Path(self.temp.name)
        self.input_path = self.root / "input"
        self.input_path.mkdir()

    def tearDown(self):
        self.temp.cleanup()

    def _write_events(self, events):
        for index, event in enumerate(events):
            self._write_event(index, event)

    def _write_event(self, index, event):
        source_record = {
            "key": "vehicle-1",
            "value": json.dumps(event, separators=(",", ":")),
            "topic": "test.topic",
            "partition": 0,
            "offset": index,
            "timestamp": "2026-12-14T00:00:01Z",
        }
        (self.input_path / f"event-{index:03}.json").write_text(
            json.dumps(source_record, separators=(",", ":")) + "\n", encoding="utf-8"
        )

    def _classified_stream(self):
        source_schema = StructType([
            StructField("key", StringType(), True),
            StructField("value", StringType(), True),
            StructField("topic", StringType(), True),
            StructField("partition", IntegerType(), True),
            StructField("offset", LongType(), True),
            StructField("timestamp", TimestampType(), True),
        ])
        source = (
            self.spark.readStream.format("json")
            .schema(source_schema)
            .option("maxFilesPerTrigger", 1)
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
            .load(str(self.input_path))
        )
        return classify_telemetry(project_kafka_metadata(source))

    def _run_sink(self, frame, mode, output, checkpoint):
        args = build_parser().parse_args([
            "--mode", mode, "--output-path", str(output),
            "--checkpoint-location", str(checkpoint),
        ])
        validate_storage_args(args)
        prepare_storage_pair(args)
        query = build_parquet_writer(frame, args).trigger(availableNow=True).start()
        query.awaitTermination()
        self.assertIsNone(query.exception())

    def test_projections_preserve_contract_nulls_and_quarantine_occurrences(self):
        valid = canonical_event()
        next_day = canonical_event("sha256:" + "b" * 64, "2026-12-14T00:00:01Z")
        invalid = canonical_event("sha256:" + "c" * 64)
        invalid.pop("speed_mps")
        self._write_events([valid, valid, next_day, invalid, invalid])
        classified = self._classified_stream()

        curated = build_storage_frame(classified, "curated", "2 minutes")
        quarantine = build_storage_frame(classified, "quarantine")
        self.assertEqual(tuple(curated.columns), CURATED_COLUMNS)
        self.assertEqual(tuple(quarantine.columns), QUARANTINE_COLUMNS)
        self.assertNotIn("payload", curated.columns)
        self.assertNotIn("is_valid", curated.columns)
        self.assertNotIn("validation_errors", curated.columns)
        self.assertEqual(str(curated.schema["sequence_number"].dataType), "DecimalType(20,0)")
        self.assertTrue(curated.schema["motor_temp_c"].nullable)
        self.assertIn("validation_errors", quarantine.columns)

        curated_output, curated_checkpoint = self.root / "curated", self.root / "curated-checkpoint"
        quarantine_output, quarantine_checkpoint = self.root / "quarantine", self.root / "quarantine-checkpoint"
        self._run_sink(curated, "curated", curated_output, curated_checkpoint)
        self._run_sink(quarantine, "quarantine", quarantine_output, quarantine_checkpoint)

        self.assertTrue((curated_output / "_spark_metadata").exists())
        saved = self.spark.read.parquet(str(curated_output))
        self.assertEqual(saved.count(), 2)
        self.assertEqual(saved.select("event_id").distinct().count(), 2)
        self.assertEqual(saved.filter(F.col("event_date") == "2026-12-13").count(), 1)
        self.assertEqual(saved.filter(F.col("event_date") == "2026-12-14").count(), 1)
        self.assertEqual(saved.filter(F.col("motor_temp_c").isNull()).count(), 2)
        self.assertEqual(saved.schema["sequence_number"].dataType.simpleString(), "decimal(20,0)")

        quarantined = self.spark.read.parquet(str(quarantine_output))
        self.assertEqual(quarantined.count(), 2)
        self.assertEqual(quarantined.select("offset").distinct().count(), 2)
        row = quarantined.first()
        self.assertIn("missing_required_field:speed_mps", row.validation_errors)
        self.assertEqual(row.payload, json.dumps(invalid, separators=(",", ":")))
        self.assertEqual(row.topic, "test.topic")
        self.assertEqual(row.kafka_date.isoformat(), "2026-12-14")

        # Recover dedupe state and suppress a replay arriving at a new source offset.
        self._write_event(5, valid)
        self._run_sink(curated, "curated", curated_output, curated_checkpoint)
        self.assertEqual(self.spark.read.parquet(str(curated_output)).count(), 2)

        # Reusing a completed pair with no new source records is safe as well.
        self._run_sink(curated, "curated", curated_output, curated_checkpoint)
        self.assertEqual(self.spark.read.parquet(str(curated_output)).count(), 2)

    def test_quarantine_preserves_null_payload_and_key(self):
        from pyspark.sql.types import BinaryType

        schema = StructType([
            StructField("key", BinaryType(), True),
            StructField("value", BinaryType(), True),
            StructField("topic", StringType(), False),
            StructField("partition", IntegerType(), False),
            StructField("offset", LongType(), False),
            StructField("timestamp", TimestampType(), True),
        ])
        kafka = self.spark.createDataFrame(
            [(None, None, "test.topic", 0, 1, datetime(2026, 12, 14, 0, 0, 1))],
            schema,
        )
        classified = classify_telemetry(project_kafka_metadata(kafka))
        quarantine = build_storage_frame(classified, "quarantine")
        row = quarantine.first()
        self.assertIsNone(row.payload)
        self.assertIsNone(row.vehicle_key)
        self.assertEqual(row.validation_errors, ["invalid_json"])
        self.assertEqual(row.kafka_date.isoformat(), "2026-12-14")


if __name__ == "__main__":
    unittest.main()
