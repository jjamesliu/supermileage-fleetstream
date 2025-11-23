"""Native Spark SQL deserialization and v1 telemetry contract validation."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, Column, functions as F

if __package__:
    from processing.telemetry_schema import (
        EVENT_ID_PATTERN,
        EVENT_TIME_PATTERN,
        MEASUREMENT_FIELDS,
        REQUIRED_FIELDS,
        SUPPORTED_SCHEMA_VERSION,
        SUPPORTED_SOURCES,
        TELEMETRY_STRUCT_SCHEMA,
        UINT64_MAX,
    )
else:  # Running this file beside telemetry_stream.py as a script.
    from telemetry_schema import (
        EVENT_ID_PATTERN,
        EVENT_TIME_PATTERN,
        MEASUREMENT_FIELDS,
        REQUIRED_FIELDS,
        SUPPORTED_SCHEMA_VERSION,
        SUPPORTED_SOURCES,
        TELEMETRY_STRUCT_SCHEMA,
        UINT64_MAX,
    )


KAFKA_METADATA_FIELDS = (
    "vehicle_key",
    "topic",
    "partition",
    "offset",
    "kafka_timestamp",
)
UTC_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss[.SSSSSSSSS]'Z'"
NUMBER_VARIANT_TYPE = r"^(BIGINT|DOUBLE|DECIMAL\([0-9]+,\s*[0-9]+\))$"


def _field_type_schema(field_name: str) -> Column:
    """Return Spark Variant's JSON value type for one top-level field."""
    value = F.try_variant_get(
        F.col("_json_variant"), f"$.{field_name}", "VARIANT"
    )
    return F.schema_of_variant(value)


def _integer_type(field_name: str) -> Column:
    schema = F.col(f"_type_{field_name}")
    decimal_schema = schema.rlike(r"^DECIMAL\([0-9]+,\s*[0-9]+\)$")
    # regexp_extract returns "" when a Variant value is not DECIMAL. A regular
    # cast to INT raises under Spark ANSI mode, even though decimal_schema is
    # false. try_cast keeps those non-decimal rows safely non-matching.
    decimal_scale = F.regexp_extract(
        schema, r"^DECIMAL\([0-9]+,\s*([0-9]+)\)$", 1
    ).try_cast("int")
    decimal_value = F.try_variant_get(
        F.col("_json_variant"), f"$.{field_name}", "DECIMAL(38,18)"
    )
    double_value = F.try_variant_get(
        F.col("_json_variant"), f"$.{field_name}", "DOUBLE"
    )
    decimal_remainder = decimal_value % F.lit(1).cast("DECIMAL(1,0)")
    decimal_is_integer = (
        decimal_schema
        & (decimal_scale <= 18)
        & decimal_value.isNotNull()
        & (decimal_remainder == F.lit(0))
    )
    # Keep unsafe or imprecise doubles out of the arithmetic expression. In
    # particular, floor(double) may internally convert through a signed long
    # and overflow for values that otherwise fit the canonical uint64 range.
    safe_double = F.when(
        (schema == "DOUBLE")
        & double_value.isNotNull()
        & (F.abs(double_value) <= F.lit(9_007_199_254_740_992.0)),
        double_value,
    )
    double_is_integer = safe_double.isNotNull() & ((safe_double % F.lit(1.0)) == 0.0)
    return (schema == "BIGINT") | decimal_is_integer | double_is_integer


def _string_type(field_name: str) -> Column:
    return F.col(f"_type_{field_name}") == F.lit("STRING")


def _number_type(field_name: str) -> Column:
    return F.col(f"_type_{field_name}").rlike(NUMBER_VARIANT_TYPE)


def _present(field_name: str) -> Column:
    return F.array_contains(F.col("_object_keys"), field_name)


def _error_when(condition: Column, code: str) -> Column:
    return F.when(condition, F.lit(code))


def _is_numeric_type(schema_column: Column) -> Column:
    return schema_column.rlike(NUMBER_VARIANT_TYPE)


def _typed_field(field_name: str, valid_json_type: Column) -> Column:
    """Keep the parsed value only if its original JSON value had the right type."""
    parsed_value = F.col("_typed_event").getField(field_name)
    spark_type = TELEMETRY_STRUCT_SCHEMA[field_name].dataType
    return F.when(
        _present(field_name) & valid_json_type,
        parsed_value,
    ).otherwise(F.lit(None).cast(spark_type)).alias(field_name)


def classify_telemetry(kafka_rows: DataFrame) -> DataFrame:
    """Deserialize Kafka rows and return exactly one valid/invalid classification each.

    The input must contain vehicle_key, payload, topic, partition, offset, and
    kafka_timestamp, as produced by kafka_smoke_test.project_kafka_metadata().
    All inspection and validation uses Spark SQL expressions; there are no UDFs.
    """
    missing_metadata = set(KAFKA_METADATA_FIELDS) - set(kafka_rows.columns)
    if missing_metadata:
        raise ValueError(f"Kafka input is missing metadata columns: {sorted(missing_metadata)}")

    staged = (
        kafka_rows.withColumn("_json_variant", F.try_parse_json("payload"))
        .withColumn("_object_keys", F.json_object_keys("payload"))
        .withColumn(
            "_typed_event",
            F.from_json(
                "payload",
                TELEMETRY_STRUCT_SCHEMA,
                {"mode": "PERMISSIVE", "timestampFormat": UTC_TIMESTAMP_FORMAT},
            ),
        )
    )
    for field_name in REQUIRED_FIELDS:
        staged = staged.withColumn(f"_type_{field_name}", _field_type_schema(field_name))

    valid_json = F.col("_json_variant").isNotNull()
    is_object = valid_json & F.col("_object_keys").isNotNull()
    measurement_type_checks = {name: _number_type(name) | (F.col(f"_type_{name}") == "VOID")
                               for name in MEASUREMENT_FIELDS}
    integer_type_checks = {
        "schema_version": _integer_type("schema_version"),
        "sequence_number": _integer_type("sequence_number"),
    }
    string_type_checks = {
        name: _string_type(name)
        for name in ("event_id", "vehicle_id", "run_id", "event_time", "source")
    }

    errors: list[Column] = [
        _error_when(~valid_json, "invalid_json"),
        _error_when(valid_json & F.col("_object_keys").isNull(), "json_not_object"),
    ]

    for field_name in REQUIRED_FIELDS:
        errors.append(
            _error_when(
                is_object & ~_present(field_name),
                f"missing_required_field:{field_name}",
            )
        )

    expected_fields = F.array(*[F.lit(name) for name in REQUIRED_FIELDS])
    unexpected_fields = F.array_sort(F.array_except(F.col("_object_keys"), expected_fields))
    errors.append(
        _error_when(
            is_object & (F.size(unexpected_fields) > 0),
            F.concat(F.lit("unexpected_field:"), F.array_join(unexpected_fields, ",")),
        )
    )

    for field_name, valid_type in {**string_type_checks, **integer_type_checks,
                                   **measurement_type_checks}.items():
        errors.append(
            _error_when(
                is_object & _present(field_name) & ~valid_type,
                f"invalid_type:{field_name}",
            )
        )

    typed = F.col("_typed_event")
    schema_version_number = F.try_variant_get(
        "_json_variant", "$.schema_version", "DECIMAL(38,18)"
    )
    sequence_number = F.try_variant_get(
        "_json_variant", "$.sequence_number", "DECIMAL(38,18)"
    )
    uint64_max_decimal = F.lit(str(UINT64_MAX)).cast("DECIMAL(38,0)")
    errors.extend(
        [
            _error_when(
                is_object
                & _present("schema_version")
                & integer_type_checks["schema_version"]
                & (
                    schema_version_number.isNull()
                    | (schema_version_number != F.lit(SUPPORTED_SCHEMA_VERSION))
                ),
                "unsupported_schema_version",
            ),
            _error_when(
                is_object
                & _present("sequence_number")
                & integer_type_checks["sequence_number"]
                & (sequence_number < F.lit(0)),
                "negative_sequence_number",
            ),
            _error_when(
                is_object
                & _present("sequence_number")
                & integer_type_checks["sequence_number"]
                & (sequence_number.isNull() | (sequence_number > uint64_max_decimal)),
                "sequence_number_out_of_range",
            ),
            _error_when(
                is_object
                & _present("event_id")
                & string_type_checks["event_id"]
                & typed.getField("event_id").isNotNull()
                & ~typed.getField("event_id").rlike(EVENT_ID_PATTERN),
                "invalid_event_id",
            ),
            _error_when(
                is_object
                & _present("vehicle_id")
                & string_type_checks["vehicle_id"]
                & (typed.getField("vehicle_id") == ""),
                "empty_identifier:vehicle_id",
            ),
            _error_when(
                is_object
                & _present("run_id")
                & string_type_checks["run_id"]
                & (typed.getField("run_id") == ""),
                "empty_identifier:run_id",
            ),
            _error_when(
                is_object
                & _present("event_time")
                & string_type_checks["event_time"]
                & F.try_variant_get("_json_variant", "$.event_time", "STRING").isNotNull()
                & (
                    ~F.try_variant_get("_json_variant", "$.event_time", "STRING").rlike(
                        EVENT_TIME_PATTERN
                    )
                    | F.try_to_timestamp(
                        F.try_variant_get("_json_variant", "$.event_time", "STRING"),
                        F.lit(UTC_TIMESTAMP_FORMAT),
                    ).isNull()
                    | typed.getField("event_time").isNull()
                ),
                "invalid_event_time",
            ),
            _error_when(
                is_object
                & _present("source")
                & string_type_checks["source"]
                & ~typed.getField("source").isin(*SUPPORTED_SOURCES),
                "unsupported_source",
            ),
            _error_when(
                is_object
                & _present("vehicle_id")
                & string_type_checks["vehicle_id"]
                & typed.getField("vehicle_id").isNotNull()
                & (
                    F.col("vehicle_key").isNull()
                    | (F.col("vehicle_key") != typed.getField("vehicle_id"))
                ),
                "kafka_key_mismatch",
            ),
        ]
    )

    for field_name in MEASUREMENT_FIELDS:
        field_schema = F.col(f"_type_{field_name}")
        parsed_value = typed.getField(field_name)
        numeric_value = _is_numeric_type(field_schema)
        non_finite = F.isnan(parsed_value) | (F.abs(parsed_value) == F.lit(float("inf")))
        errors.append(
            _error_when(
                is_object & _present(field_name) & numeric_value & non_finite,
                f"non_finite:{field_name}",
            )
        )
        errors.append(
            _error_when(
                is_object
                & _present(field_name)
                & numeric_value
                & (field_schema != "VOID")
                & parsed_value.isNull(),
                f"unrepresentable_number:{field_name}",
            )
        )

    error_array = F.filter(F.array(*errors), lambda error: error.isNotNull())
    classified = staged.withColumn("validation_errors", error_array).withColumn(
        "is_valid", F.size("validation_errors") == 0
    )

    output_columns: list[Column] = [
        _typed_field("schema_version", integer_type_checks["schema_version"]),
        _typed_field("event_id", string_type_checks["event_id"]),
        _typed_field("vehicle_id", string_type_checks["vehicle_id"]),
        _typed_field("run_id", string_type_checks["run_id"]),
        _typed_field("sequence_number", integer_type_checks["sequence_number"]),
        _typed_field("event_time", string_type_checks["event_time"]),
        _typed_field("source", string_type_checks["source"]),
        *[_typed_field(name, measurement_type_checks[name]) for name in MEASUREMENT_FIELDS],
        *[F.col(name) for name in KAFKA_METADATA_FIELDS if name != "vehicle_key"],
        F.col("vehicle_key"),
        F.col("payload"),
        F.col("is_valid").cast("boolean").alias("is_valid"),
        F.col("validation_errors"),
    ]
    return classified.select(*output_columns)

