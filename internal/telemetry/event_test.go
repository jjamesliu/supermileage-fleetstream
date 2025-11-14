package telemetry

import (
	"encoding/json"
	"os"
	"testing"
	"time"
)

func TestDeterministicEventID(t *testing.T) {
	first, err := DeterministicEventID("vehicle-1", "run-1", 42)
	if err != nil {
		t.Fatal(err)
	}
	second, err := DeterministicEventID("vehicle-1", "run-1", 42)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("same identity produced different IDs: %q != %q", first, second)
	}
}

func TestDeterministicEventIDDifferentTuples(t *testing.T) {
	base, err := DeterministicEventID("vehicle-1", "run-1", 42)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		vehicleID string
		runID     string
		sequence  uint64
	}{
		{"vehicle-2", "run-1", 42},
		{"vehicle-1", "run-2", 42},
		{"vehicle-1", "run-1", 43},
	}
	for _, testCase := range cases {
		got, err := DeterministicEventID(testCase.vehicleID, testCase.runID, testCase.sequence)
		if err != nil {
			t.Fatal(err)
		}
		if got == base {
			t.Errorf("different tuple (%q, %q, %d) produced same ID", testCase.vehicleID, testCase.runID, testCase.sequence)
		}
	}
}

func TestDeterministicEventIDMatchesExample(t *testing.T) {
	data, err := os.ReadFile("../../examples/telemetry_event.json")
	if err != nil {
		t.Fatal(err)
	}
	var event TelemetryEvent
	if err := json.Unmarshal(data, &event); err != nil {
		t.Fatal(err)
	}

	want, err := DeterministicEventID(event.VehicleID, event.RunID, event.SequenceNumber)
	if err != nil {
		t.Fatal(err)
	}
	if event.EventID != want {
		t.Fatalf("example event_id = %q, want %q", event.EventID, want)
	}
}

func TestJSONHasAllSchemaFieldsAndUTCEventTime(t *testing.T) {
	localTime := time.Date(2026, time.December, 10, 12, 0, 0, 0, time.FixedZone("UTC-8", -8*60*60))
	event := TelemetryEvent{
		SchemaVersion:  1,
		EventID:        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
		VehicleID:      "vehicle-1",
		RunID:          "run-1",
		SequenceNumber: 0,
		EventTime:      localTime,
		Source:         SourceSynthetic,
	}

	encoded, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}
	wantFields := []string{
		"schema_version", "event_id", "vehicle_id", "run_id", "sequence_number",
		"event_time", "source", "speed_mps", "acceleration_mps2", "motor_rpm",
		"voltage_v", "current_a", "power_w", "motor_temp_c", "distance_m",
	}
	if len(fields) != len(wantFields) {
		t.Fatalf("got %d JSON fields, want %d", len(fields), len(wantFields))
	}
	for _, field := range wantFields {
		if _, ok := fields[field]; !ok {
			t.Errorf("missing JSON field %q", field)
		}
	}
	for _, field := range []string{
		"speed_mps", "acceleration_mps2", "motor_rpm", "voltage_v",
		"current_a", "power_w", "motor_temp_c", "distance_m",
	} {
		if string(fields[field]) != "null" {
			t.Errorf("nil measurement %q serialized as %s, want null", field, fields[field])
		}
	}

	var got struct {
		EventTime string `json:"event_time"`
	}
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	if got.EventTime != "2026-12-10T20:00:00Z" {
		t.Errorf("event_time = %q, want UTC Z timestamp", got.EventTime)
	}
}
