import contextlib
import io
import unittest

from processing.kafka_smoke_test import (
    ProgressAccumulator,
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
    def test_progress_is_counted_once_per_batch(self):
        progress = ProgressAccumulator()
        progress.record(0, 15)
        progress.record(0, 15)
        progress.record(1, 8)
        self.assertEqual(progress.snapshot(), (2, 23))


if __name__ == "__main__":
    unittest.main()
