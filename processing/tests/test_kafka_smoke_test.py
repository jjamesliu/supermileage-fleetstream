import contextlib
import io
import threading
import unittest

from processing.kafka_smoke_test import (
    ProgressAccumulator,
    await_successful_query,
    build_parser,
    project_kafka_metadata,
    validate_args,
)


class KafkaSmokeArgumentTests(unittest.TestCase):
    def test_defaults_are_bounded_and_available_now(self):
        args = build_parser().parse_args([])
        validate_args(args)
        self.assertEqual(args.bootstrap_servers, "localhost:9092")
        self.assertEqual(args.trigger_mode, "available-now")
        self.assertEqual(args.max_offsets_per_trigger, 15_000)

    def test_valid_explicit_offset_json(self):
        args = build_parser().parse_args(["--starting-offsets", '{"topic":{"0":0}}'])
        validate_args(args)

    def test_rejects_bad_values(self):
        for option, value in (
            ("--max-offsets-per-trigger", "0"),
            ("--sample-rows", "-1"),
            ("--starting-offsets", "somewhere"),
            ("--trigger-mode", "continuous"),
        ):
            with self.subTest(option=option):
                with contextlib.redirect_stderr(io.StringIO()):
                    with self.assertRaises((SystemExit, ValueError)):
                        args = build_parser().parse_args([option, value])
                        validate_args(args)

    def test_processing_time_requires_positive_interval(self):
        args = build_parser().parse_args(
            ["--trigger-mode", "processing-time", "--processing-interval", "0 seconds"]
        )
        with self.assertRaises(ValueError):
            validate_args(args)


class KafkaProjectionTests(unittest.TestCase):
    def test_projection_casts_payload_and_keeps_metadata(self):
        class FakeFrame:
            expressions = None

            def selectExpr(self, *expressions):
                self.expressions = expressions
                return self

        frame = FakeFrame()
        self.assertIs(project_kafka_metadata(frame), frame)
        self.assertEqual(
            frame.expressions,
            (
                "CAST(key AS STRING) AS vehicle_key",
                "CAST(value AS STRING) AS payload",
                "topic",
                "partition",
                "offset",
                "timestamp AS kafka_timestamp",
            ),
        )


class ProgressAccumulatorTests(unittest.TestCase):
    def test_successful_termination_without_progress_reports_zero(self):
        progress = ProgressAccumulator()
        progress.mark_terminated("run-1", None)
        self.assertEqual(await_successful_query(FakeQuery("run-1"), progress), (0, 0))

    def test_zero_input_batch_is_counted_as_zero(self):
        progress = ProgressAccumulator()
        progress.record(0, 0)
        progress.mark_terminated("run-1", None)
        self.assertEqual(await_successful_query(FakeQuery("run-1"), progress), (1, 0))

    def test_waits_for_delayed_progress_before_reporting(self):
        progress = ProgressAccumulator()
        query = FakeQuery("run-1")
        finished = threading.Event()
        result = []

        def wait_for_query():
            result.append(await_successful_query(query, progress))
            finished.set()

        thread = threading.Thread(target=wait_for_query)
        thread.start()
        self.assertTrue(query.await_returned.wait(timeout=1))
        self.assertFalse(finished.is_set())

        # Spark's listener can deliver progress asynchronously after query completion.
        progress.record(0, 600)
        progress.mark_terminated("run-1", None)
        self.assertTrue(finished.wait(timeout=1))
        thread.join(timeout=1)
        self.assertFalse(thread.is_alive())
        self.assertEqual(result, [(1, 600)])

    def test_multiple_batches_and_duplicate_callbacks_count_once(self):
        progress = ProgressAccumulator()
        progress.record(0, 250)
        progress.record(1, 200)
        progress.record(1, 200)
        progress.record(2, 150)
        progress.mark_terminated("run-1", None)
        self.assertEqual(await_successful_query(FakeQuery("run-1"), progress), (3, 600))

    def test_conflicting_duplicate_batch_is_an_accounting_error(self):
        progress = ProgressAccumulator()
        progress.record(0, 10)
        progress.record(0, 11)
        progress.mark_terminated("run-1", None)
        with self.assertRaisesRegex(RuntimeError, "conflicting progress values"):
            await_successful_query(FakeQuery("run-1"), progress)

    def test_genuine_query_failure_is_preserved(self):
        progress = ProgressAccumulator()
        failure = RuntimeError("Kafka source failed")
        with self.assertRaises(RuntimeError) as raised:
            await_successful_query(FakeQuery("run-1", failure), progress)
        self.assertIs(raised.exception, failure)

    def test_listener_reported_query_failure_is_not_reported_as_success(self):
        progress = ProgressAccumulator()
        progress.mark_terminated("run-1", "Kafka source failed")
        with self.assertRaisesRegex(RuntimeError, "terminated with an error"):
            await_successful_query(FakeQuery("run-1"), progress)


class FakeQuery:
    def __init__(self, run_id, failure=None):
        self.runId = run_id
        self.failure = failure
        self.await_returned = threading.Event()

    def awaitTermination(self):
        self.await_returned.set()
        if self.failure is not None:
            raise self.failure


if __name__ == "__main__":
    unittest.main()
