import json
import unittest
from pathlib import Path

from pyspark.sql.types import DecimalType, DoubleType, IntegerType, TimestampType

from processing.telemetry_schema import (
    CANONICAL_SCHEMA_DOCUMENT,
    REQUIRED_FIELDS,
    SUPPORTED_SOURCES,
    TELEMETRY_STRUCT_SCHEMA,
    UINT64_MAX,
)


class TelemetrySchemaTests(unittest.TestCase):
    def test_explicit_spark_fields_match_canonical_required_fields(self):
        self.assertEqual(tuple(TELEMETRY_STRUCT_SCHEMA.fieldNames()), REQUIRED_FIELDS)
        self.assertEqual(tuple(CANONICAL_SCHEMA_DOCUMENT["required"]), REQUIRED_FIELDS)

    def test_spark_types_match_contract_and_preserve_unsigned_sequence_range(self):
        self.assertIsInstance(TELEMETRY_STRUCT_SCHEMA["schema_version"].dataType, IntegerType)
        self.assertIsInstance(TELEMETRY_STRUCT_SCHEMA["event_time"].dataType, TimestampType)
        self.assertEqual(TELEMETRY_STRUCT_SCHEMA["sequence_number"].dataType, DecimalType(20, 0))
        self.assertGreater(UINT64_MAX, 2**63 - 1)
        self.assertEqual(UINT64_MAX, 2**64 - 1)
        for name in (
            "speed_mps", "acceleration_mps2", "motor_rpm", "voltage_v",
            "current_a", "power_w", "motor_temp_c", "distance_m",
        ):
            self.assertIsInstance(TELEMETRY_STRUCT_SCHEMA[name].dataType, DoubleType)
            self.assertTrue(TELEMETRY_STRUCT_SCHEMA[name].nullable)

    def test_schema_metadata_is_loaded_from_the_canonical_document(self):
        path = Path(__file__).resolve().parents[2] / "schemas" / "telemetry_v1.schema.json"
        with path.open(encoding="utf-8") as schema_file:
            canonical = json.load(schema_file)
        self.assertEqual(REQUIRED_FIELDS, tuple(canonical["required"]))
        self.assertEqual(SUPPORTED_SOURCES, tuple(canonical["properties"]["source"]["enum"]))


if __name__ == "__main__":
    unittest.main()
