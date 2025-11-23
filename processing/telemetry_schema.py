"""Canonical FleetStream telemetry schema and contract metadata for Spark."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


CANONICAL_SCHEMA_PATH = (
    Path(__file__).resolve().parents[1] / "schemas" / "telemetry_v1.schema.json"
)
with CANONICAL_SCHEMA_PATH.open(encoding="utf-8") as schema_file:
    CANONICAL_SCHEMA_DOCUMENT = json.load(schema_file)

TELEMETRY_PROPERTIES = CANONICAL_SCHEMA_DOCUMENT["properties"]
REQUIRED_FIELDS = tuple(CANONICAL_SCHEMA_DOCUMENT["required"])
SUPPORTED_SOURCES = tuple(TELEMETRY_PROPERTIES["source"]["enum"])
SUPPORTED_SCHEMA_VERSION = TELEMETRY_PROPERTIES["schema_version"]["const"]
EVENT_ID_PATTERN = TELEMETRY_PROPERTIES["event_id"]["pattern"]
EVENT_TIME_PATTERN = TELEMETRY_PROPERTIES["event_time"]["pattern"]

MEASUREMENT_FIELDS = (
    "speed_mps",
    "acceleration_mps2",
    "motor_rpm",
    "voltage_v",
    "current_a",
    "power_w",
    "motor_temp_c",
    "distance_m",
)

# Go encodes sequence_number as uint64. Decimal(20, 0) covers its full range;
# Spark LongType is signed and would overflow above 2**63 - 1.
UINT64_MAX = 18_446_744_073_709_551_615

TELEMETRY_STRUCT_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType(), nullable=True),
        StructField("event_id", StringType(), nullable=True),
        StructField("vehicle_id", StringType(), nullable=True),
        StructField("run_id", StringType(), nullable=True),
        StructField("sequence_number", DecimalType(20, 0), nullable=True),
        StructField("event_time", TimestampType(), nullable=True),
        StructField("source", StringType(), nullable=True),
        *[StructField(name, DoubleType(), nullable=True) for name in MEASUREMENT_FIELDS],
    ]
)

