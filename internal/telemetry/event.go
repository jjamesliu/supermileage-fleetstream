// Package telemetry contains FleetStream's canonical telemetry event types.
package telemetry

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"
	"unicode/utf8"
)

// Source identifies the broad provenance class of a telemetry event.
type Source string

const (
	SourceSynthetic     Source = "synthetic"
	SourceTAMURecorded  Source = "tamu_recorded"
	SourceUCLASimulated Source = "ucla_simulated"
	SourceUCLARecorded  Source = "ucla_recorded"
)

// TelemetryEvent matches schemas/telemetry_v1.schema.json.
// Measurement pointers are intentionally not tagged with omitempty so nil
// values are serialized as explicit JSON nulls.
type TelemetryEvent struct {
	SchemaVersion    int       `json:"schema_version"`
	EventID          string    `json:"event_id"`
	VehicleID        string    `json:"vehicle_id"`
	RunID            string    `json:"run_id"`
	SequenceNumber   uint64    `json:"sequence_number"`
	EventTime        time.Time `json:"event_time"`
	Source           Source    `json:"source"`
	SpeedMPS         *float64  `json:"speed_mps"`
	AccelerationMPS2 *float64  `json:"acceleration_mps2"`
	MotorRPM         *float64  `json:"motor_rpm"`
	VoltageV         *float64  `json:"voltage_v"`
	CurrentA         *float64  `json:"current_a"`
	PowerW           *float64  `json:"power_w"`
	MotorTempC       *float64  `json:"motor_temp_c"`
	DistanceM        *float64  `json:"distance_m"`
}

// MarshalJSON serializes event_time in UTC so it matches the v1 Z-suffix
// timestamp requirement, regardless of the time zone carried by EventTime.
func (event TelemetryEvent) MarshalJSON() ([]byte, error) {
	type eventJSON TelemetryEvent
	event.EventTime = event.EventTime.UTC()
	return json.Marshal(eventJSON(event))
}

// DeterministicEventID returns the canonical v1 ID for an identity tuple.
// Each UTF-8 string component is prefixed by its unsigned 8-byte big-endian
// byte length. Sequence numbers use canonical base-10 notation.
func DeterministicEventID(vehicleID, runID string, sequenceNumber uint64) (string, error) {
	if vehicleID == "" || runID == "" {
		return "", errors.New("vehicleID and runID must be non-empty")
	}
	if !utf8.ValidString(vehicleID) || !utf8.ValidString(runID) {
		return "", errors.New("vehicleID and runID must contain valid UTF-8")
	}

	hash := sha256.New()
	writeFramedComponent(hash, []byte(vehicleID))
	writeFramedComponent(hash, []byte(runID))
	writeFramedComponent(hash, []byte(strconv.FormatUint(sequenceNumber, 10)))

	return fmt.Sprintf("sha256:%x", hash.Sum(nil)), nil
}

func writeFramedComponent(hash interface{ Write([]byte) (int, error) }, component []byte) {
	var length [8]byte
	binary.BigEndian.PutUint64(length[:], uint64(len(component)))
	_, _ = hash.Write(length[:])
	_, _ = hash.Write(component)
}
