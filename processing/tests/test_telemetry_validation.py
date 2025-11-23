import json
import unittest
from datetime import datetime, timezone
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from processing.telemetry_schema import REQUIRED_FIELDS, UINT64_MAX
from processing.telemetry_validation import classify_telemetry


INPUT_SCHEMA = StructType(
    [
        StructField("vehicle_key", StringType(), True),
        StructField("payload", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", LongType(), True),
        StructField("offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
    ]
)


def valid_event():
    return {
        "schema_version": 1,
        "event_id": "sha256:" + "a" * 64,
        "vehicle_id": "vehicle-1",
        "run_id": "run-1",
        "sequence_number": 0,
        "event_time": "2026-12-13T12:00:00Z",
        "source": "synthetic",
        "speed_mps": 12.5,
        "acceleration_mps2": 0.3,
        "motor_rpm": 262.0,
        "voltage_v": 48.0,
        "current_a": 8.25,
        "power_w": 396.0,
        "motor_temp_c": None,
        "distance_m": 125.0,
    }


class TelemetryValidationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("FleetStreamTelemetryValidationTests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def classify_payload(self, payload, key="vehicle-1"):
        row = (key, payload, "test.topic", 1, 7, datetime(2026, 12, 13, 12, 0, 1))
        source = self.spark.createDataFrame([row], INPUT_SCHEMA)
        return classify_telemetry(source).first()

    def classify_event(self, event, key="vehicle-1"):
        return self.classify_payload(json.dumps(event, separators=(",", ":")), key)

    def error_set(self, row):
        return set(row.validation_errors)

    def test_valid_canonical_event_and_metadata_are_preserved(self):
        payload = json.dumps(valid_event(), separators=(",", ":"))
        row = self.classify_payload(payload)
        self.assertTrue(row.is_valid)
        self.assertEqual(row.validation_errors, [])
        self.assertEqual(row.payload, payload)
        self.assertEqual(row.vehicle_key, "vehicle-1")
        self.assertEqual((row.topic, row.partition, row.offset), ("test.topic", 1, 7))
        self.assertEqual(row.speed_mps, 12.5)
        event_time_epoch_micros = (
            datetime(2026, 12, 13, 12, 0, tzinfo=timezone.utc).timestamp()
            * 1_000_000
        )
        # PySpark may return a timezone-naive local datetime for TimestampType;
        # compare the Spark instant in UTC epoch units instead of that display.
        from pyspark.sql import functions as F

        source = self.spark.createDataFrame(
            [("vehicle-1", row.payload, "test.topic", 1, 7, None)], INPUT_SCHEMA
        )
        spark_epoch_micros = classify_telemetry(source).select(
            F.unix_micros("event_time")
        ).first()[0]
        self.assertEqual(spark_epoch_micros, int(event_time_epoch_micros))
        self.assertEqual(tuple(row.asDict().keys()), tuple(
            name for name in REQUIRED_FIELDS
        ) + ("topic", "partition", "offset", "kafka_timestamp", "vehicle_key",
            "payload", "is_valid", "validation_errors"))

    def test_explicit_null_measurement_is_valid_and_remains_null(self):
        event = valid_event()
        event["motor_temp_c"] = None
        row = self.classify_event(event)
        self.assertTrue(row.is_valid)
        self.assertIsNone(row.motor_temp_c)

    def test_missing_required_nullable_measurement_is_rejected_as_missing(self):
        event = valid_event()
        del event["motor_temp_c"]
        errors = self.error_set(self.classify_event(event))
        self.assertIn("missing_required_field:motor_temp_c", errors)
        self.assertNotIn("invalid_type:motor_temp_c", errors)

    def test_missing_identifier_is_rejected_without_secondary_errors(self):
        event = valid_event()
        del event["vehicle_id"]
        errors = self.error_set(self.classify_event(event))
        self.assertIn("missing_required_field:vehicle_id", errors)
        self.assertNotIn("kafka_key_mismatch", errors)

    def test_unexpected_fields_are_rejected(self):
        event = valid_event()
        event["extra"] = "unexpected"
        self.assertIn("unexpected_field:extra", self.error_set(self.classify_event(event)))

    def test_malformed_json_has_no_misleading_field_errors(self):
        row = self.classify_payload('{"schema_version":')
        self.assertEqual(self.error_set(row), {"invalid_json"})

    def test_non_object_json_is_distinguished_from_malformed_json(self):
        row = self.classify_payload("[1,2,3]")
        self.assertEqual(self.error_set(row), {"json_not_object"})

    def test_numeric_strings_are_invalid_and_not_coerced_into_typed_measurements(self):
        event = valid_event()
        event["speed_mps"] = "12.5"
        row = self.classify_event(event)
        self.assertIn("invalid_type:speed_mps", self.error_set(row))
        self.assertIsNone(row.speed_mps)

    def test_unsupported_schema_version(self):
        event = valid_event()
        event["schema_version"] = 2
        self.assertIn("unsupported_schema_version", self.error_set(self.classify_event(event)))

    def test_mathematically_integral_json_numbers_are_accepted(self):
        event = valid_event()
        event["schema_version"] = 1.0
        event["sequence_number"] = 3.0
        self.assertTrue(self.classify_event(event).is_valid)

    def test_fractional_sequence_number_is_rejected(self):
        event = valid_event()
        event["sequence_number"] = 1.5
        self.assertIn("invalid_type:sequence_number", self.error_set(self.classify_event(event)))

    def test_non_decimal_variant_types_and_empty_scale_matches_are_safe(self):
        # For BOOLEAN, STRING, VOID, OBJECT, and ARRAY, regexp_extract has no
        # decimal scale to return. Under ANSI mode, casting that empty string
        # to INT used to abort the entire Spark action.
        cases = (
            ("schema_version", True),
            ("schema_version", "1"),
            ("schema_version", None),
            ("schema_version", {"nested": 1}),
            ("schema_version", [1]),
            ("sequence_number", True),
            ("sequence_number", "0"),
            ("sequence_number", None),
            ("sequence_number", {"nested": 0}),
            ("sequence_number", [0]),
        )
        rows = []
        expected_errors = {}
        for index, (field_name, value) in enumerate(cases):
            event = valid_event()
            event[field_name] = value
            payload = json.dumps(event, separators=(",", ":"))
            rows.append(
                (
                    "vehicle-1",
                    payload,
                    "test.topic",
                    0,
                    index,
                    None,
                )
            )
            expected_errors[payload] = f"invalid_type:{field_name}"

        # Keep a valid row in the same DataFrame to prove a bad Variant type
        # does not poison sibling records or prevent one-row/one-result output.
        valid_payload = json.dumps(valid_event(), separators=(",", ":"))
        rows.append(
            (
                "vehicle-1",
                valid_payload,
                "test.topic",
                0,
                len(rows),
                None,
            )
        )
        expected_errors[valid_payload] = None
        classified = classify_telemetry(
            self.spark.createDataFrame(rows, INPUT_SCHEMA)
        ).collect()

        self.assertEqual(len(classified), len(rows))
        self.assertEqual(sum(row.is_valid for row in classified), 1)
        for row in classified:
            expected_error = expected_errors[row.payload]
            if expected_error is None:
                self.assertTrue(row.is_valid)
                self.assertEqual(row.validation_errors, [])
            else:
                self.assertFalse(row.is_valid)
                self.assertIn(expected_error, row.validation_errors)

    def test_invalid_event_id_and_empty_identifiers(self):
        event = valid_event()
        event["event_id"] = "not-a-sha256-id"
        event["run_id"] = ""
        errors = self.error_set(self.classify_event(event))
        self.assertIn("invalid_event_id", errors)
        self.assertIn("empty_identifier:run_id", errors)

    def test_negative_and_uint64_out_of_range_sequence_numbers(self):
        negative = valid_event()
        negative["sequence_number"] = -1
        self.assertIn("negative_sequence_number", self.error_set(self.classify_event(negative)))

        too_large = valid_event()
        too_large["sequence_number"] = UINT64_MAX + 1
        self.assertIn("sequence_number_out_of_range", self.error_set(self.classify_event(too_large)))

    def test_unsigned_sequence_values_above_signed_long_are_preserved(self):
        for sequence in (2**63 + 10, UINT64_MAX):
            with self.subTest(sequence=sequence):
                event = valid_event()
                event["sequence_number"] = sequence
                row = self.classify_event(event)
                self.assertTrue(row.is_valid)
                self.assertEqual(row.sequence_number, Decimal(sequence))

    def test_sequence_integer_boundaries_and_large_floating_values(self):
        accepted = (
            2**63 - 1,
            2**63,
            UINT64_MAX,
            float(2**53),
        )
        for sequence in accepted:
            with self.subTest(sequence=sequence):
                event = valid_event()
                event["sequence_number"] = sequence
                row = self.classify_event(event)
                self.assertTrue(row.is_valid, row.validation_errors)

        rejected_integers = (UINT64_MAX + 1,)
        for sequence in rejected_integers:
            with self.subTest(sequence=sequence):
                event = valid_event()
                event["sequence_number"] = sequence
                row = self.classify_event(event)
                self.assertFalse(row.is_valid)
                self.assertIn("sequence_number_out_of_range", row.validation_errors)

        for sequence in (float(2**63), 1e100, 1e308):
            with self.subTest(sequence=sequence):
                event = valid_event()
                event["sequence_number"] = sequence
                row = self.classify_event(event)
                self.assertFalse(row.is_valid)
                self.assertIn("invalid_type:sequence_number", row.validation_errors)

    def test_invalid_and_non_utc_timestamps(self):
        for timestamp in ("2026-02-30T12:00:00Z", "2026-12-13T12:00:00-08:00"):
            with self.subTest(timestamp=timestamp):
                event = valid_event()
                event["event_time"] = timestamp
                self.assertIn("invalid_event_time", self.error_set(self.classify_event(event)))

    def test_unsupported_source(self):
        event = valid_event()
        event["source"] = "invented_source"
        self.assertIn("unsupported_source", self.error_set(self.classify_event(event)))

    def test_non_finite_measurement_is_rejected(self):
        payload = json.dumps(valid_event(), separators=(",", ":"))
        payload = payload.replace('"speed_mps":12.5', '"speed_mps":1e309')
        errors = self.error_set(self.classify_payload(payload))
        self.assertTrue(
            {"non_finite:speed_mps", "unrepresentable_number:speed_mps"} & errors,
            errors,
        )

    def test_kafka_key_mismatch(self):
        row = self.classify_event(valid_event(), key="other-vehicle")
        self.assertIn("kafka_key_mismatch", self.error_set(row))

    def test_null_kafka_key_is_a_mismatch(self):
        row = self.classify_event(valid_event(), key=None)
        self.assertIn("kafka_key_mismatch", self.error_set(row))

    def test_multiple_applicable_violations_are_collected_once(self):
        event = valid_event()
        event.update({"schema_version": 3, "source": "bad", "event_id": "bad"})
        row = self.classify_event(event, key="other-vehicle")
        errors = self.error_set(row)
        self.assertTrue(
            {"unsupported_schema_version", "unsupported_source", "invalid_event_id",
             "kafka_key_mismatch"}.issubset(errors)
        )

    def test_input_is_classified_exactly_once(self):
        good = json.dumps(valid_event())
        bad = '{"bad"'
        rows = [
            ("vehicle-1", good, "test.topic", 0, 0, None),
            ("vehicle-1", bad, "test.topic", 0, 1, None),
        ]
        result = classify_telemetry(self.spark.createDataFrame(rows, INPUT_SCHEMA))
        classified = result.collect()
        self.assertEqual(len(classified), 2)
        self.assertEqual(sum(1 for row in classified if row.is_valid), 1)
        self.assertEqual(sum(1 for row in classified if not row.is_valid), 1)
        self.assertTrue(all(row.is_valid is not None for row in classified))
        self.assertTrue(all(row.validation_errors is not None for row in classified))


if __name__ == "__main__":
    unittest.main()
