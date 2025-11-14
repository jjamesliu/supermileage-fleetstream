package main

import (
	"encoding/json"
	"fmt"
	"os"
	"time"

	"fleetstream/internal/simulator"
	"fleetstream/internal/telemetry"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	eventTime := time.Now().UTC()
	config := simulator.SimulatorConfig{
		VehicleID: "fleetstream-demo-vehicle",
		RunID:     "demo-" + eventTime.Format("20060102T150405.000000000Z"),
	}
	state := simulator.VehicleState{
		SequenceNumber: 0,
		EventTime:      eventTime,
	}
	eventID, err := telemetry.DeterministicEventID(
		config.VehicleID,
		config.RunID,
		state.SequenceNumber,
	)
	if err != nil {
		return err
	}

	voltage := 48.0
	current := 8.25
	power := voltage * current
	speed := 12.5
	acceleration := 0.3
	motorRPM := 262.0
	distance := 0.0

	event := telemetry.TelemetryEvent{
		SchemaVersion:    1,
		EventID:          eventID,
		VehicleID:        config.VehicleID,
		RunID:            config.RunID,
		SequenceNumber:   state.SequenceNumber,
		EventTime:        state.EventTime,
		Source:           telemetry.SourceSynthetic,
		SpeedMPS:         &speed,
		AccelerationMPS2: &acceleration,
		MotorRPM:         &motorRPM,
		VoltageV:         &voltage,
		CurrentA:         &current,
		PowerW:           &power,
		MotorTempC:       nil,
		DistanceM:        &distance,
	}

	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(event)
}
