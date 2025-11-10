# FleetStream canonical telemetry event, version 1

## Purpose

This document defines the canonical event shape used when producing or curating FleetStream telemetry. It keeps a small, stable metadata envelope and SI-oriented measurements. It does not define a simulator, transport, storage format, or vehicle safety limits.

The machine-readable contract is [`schemas/telemetry_v1.schema.json`](../schemas/telemetry_v1.schema.json). A valid synthetic example is [`examples/telemetry_event.json`](../examples/telemetry_event.json).

## Event fields

All 15 fields are required. Measurement values may be JSON numbers or `null`; `null` means unavailable, unmeasured, or not safely convertible. It is not zero. The schema rejects extra properties so a changed contract is explicit.

| Field | Meaning and unit |
|---|---|
| `schema_version` | Integer schema version; v1 is `1`. |
| `event_id` | Stable deterministic identifier derived from vehicle, run, and sequence. |
| `vehicle_id` | Stable identity for a physical or configured synthetic vehicle. |
| `run_id` | Stable identity for one test, replay, simulation, or synthetic run. |
| `sequence_number` | Nonnegative integer event order within a run. The producer must use a consistent sequence convention. |
| `event_time` | UTC event occurrence time in ISO 8601/RFC 3339 form ending with `Z`. |
| `source` | One of `synthetic`, `tamu_recorded`, `ucla_simulated`, or `ucla_recorded`. |
| `speed_mps` | Longitudinal speed, metres per second. |
| `acceleration_mps2` | Longitudinal acceleration, metres per second squared; signed. |
| `motor_rpm` | Motor rotational speed, revolutions per minute. |
| `voltage_v` | Voltage at the configured electrical measurement point, volts. |
| `current_a` | Current at that measurement point, amperes. Canonical positive means draw from the source into the load; negative may represent regeneration if verified. |
| `power_w` | Electrical power at the same measurement point, watts. Canonical positive means consumption and negative may represent regeneration if verified. |
| `motor_temp_c` | Motor temperature, degrees Celsius. Sensor location should be recorded in source-side lineage when known. |
| `distance_m` | Cumulative distance within the run, metres. |

The schema checks types, required keys, the version and source enumerations, nonnegative sequence values, and UTC timestamp shape. It deliberately does not set vehicle-specific ranges or cross-sensor equations.

## Event identity and deduplication

Compute `event_id` as follows:

1. Take `vehicle_id` and `run_id` exactly as provided and `sequence_number` in canonical base-10 notation with no leading zeroes except `0`.
2. Encode each string as UTF-8. For each of the three components in that order, prepend its byte length as an unsigned 8-byte big-endian integer.
3. Concatenate the framed components, calculate SHA-256, and encode the digest as 64 lowercase hexadecimal characters prefixed by `sha256:`.

This framing avoids delimiter ambiguity and produces the same ID for the same `(vehicle_id, run_id, sequence_number)` tuple. The JSON Schema can check the ID's shape but cannot recompute it; producers/consumers perform that semantic check. Treat repeated IDs as duplicate deliveries and make writes idempotent on `event_id`. If the same identity arrives with a different payload, report a conflict rather than silently choosing one. This event-level identity is separate from source-file deduplication: equal source files can be detected by content hashes, while semantically identical files with different serialization need a future ETL policy.

A minimal implementation of the identity rule uses only the Python standard library:

```python
import hashlib

def event_id_for(vehicle_id: str, run_id: str, sequence_number: int) -> str:
    parts = (vehicle_id, run_id, str(sequence_number))
    framed = b"".join(
        len(encoded).to_bytes(8, "big") + encoded
        for encoded in (part.encode("utf-8") for part in parts)
    )
    return "sha256:" + hashlib.sha256(framed).hexdigest()
```

## Event time, processing time, and replay

`event_time` is when the measurement/event occurred, not when FleetStream processed it. Processing time is assigned by a consumer or storage system and belongs in processing metadata, not in this v1 event. Historical replay must preserve the original event time; replaying an event later must not replace it with the replay clock.

TAMU `Time` is a relative numeric field and its unit and absolute run-start anchor are not verified in the available logs. Do not fabricate a UTC timestamp from it. A TAMU event can receive a truthful `event_time` only when an independently supported UTC run-start anchor and conversion are available. Otherwise, retain it in the raw zone until that metadata is resolved.

## Provenance and source-specific conversion

`source` identifies the broad provenance class, not the complete lineage. Retain source path, source content hash, source row index, original field names/values, conversion policy version, and sensor/calibration metadata in an associated raw record or dataset manifest. Do not overload `vehicle_id`, `run_id`, or `event_id` with provenance details.

TAMU channel names include `Speed`, `RPM`, `Volts`, `Amps`, `PowerInst`, `Throttle`, `Duty`, and `Ticks`, but the repository does not verify their physical units or calibration. Do **not** map TAMU values into the canonical SI fields based on names or plausible ranges alone. Until an explicit, reviewed conversion policy exists, set the corresponding canonical measurement to `null` and preserve the original value and provenance separately. In particular, the dashboard's `174280` ticks-per-mile constant is source-code behavior, not independently verified calibration.

The UCLA simulation output contains fields such as `v_mps`, `a_mps2`, `x_m`, `power_W`, and force fields with units encoded in names/comments. It is simulated model output, not recorded UCLA sensor data. Its parameters (for example, the straight-flat runner's `m=136.1`, `Crr=0.014`, `eta=0.85`, and `Pmax=1200 W`) are model inputs/assumptions, not verified UCLA vehicle specifications. Preserve `source="ucla_simulated"`; do not describe these as measurements from a UCLA vehicle. `ucla_recorded` is reserved for future verified UCLA recordings.

The example event is synthetic and illustrates the contract only; its values are not vehicle specifications.

## Structural, semantic, and physical validation

Keep three checks distinct:

1. **Structural validation:** validate each JSON event against the v1 JSON Schema. This checks required fields, types, nullability, enum values, timestamp syntax, and rejects extra keys.
2. **Semantic validation:** verify the event ID from its identity tuple; verify source/run/vehicle provenance; check sequence behavior within a run; and ensure timestamps and conversions are supported by source metadata. These checks depend on context and are not expressible in this schema alone.
3. **Physical consistency checks:** assess relationships such as `power_w` versus `voltage_v * current_a` only when the readings share a verified measurement point, sign convention, and time basis. Check counter/distance monotonicity and motion relationships as diagnostics. Thresholds must be source- and vehicle-specific, supported by evidence, and must not be represented as certified safety limits.

No undocumented TAMU unit conversion or unverified UCLA operating limit is encoded here.

## Versioning

`schema_version` is `1` in this contract. Because v1 requires every field and disallows additional properties, adding/removing fields or changing a field's meaning/unit requires a new versioned schema and explicit migration/consumer support. Consumers should reject or quarantine unsupported versions rather than guessing. A future compatibility policy can be reviewed before v2; do not silently reinterpret v1 data.
