package simulator

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"fleetstream/internal/telemetry"
)

func TestRunFleetSingleVehicleCompatibility(t *testing.T) {
	fleetCfg := testFleetConfig(1, 3*time.Second)
	fleetCfg.RunConfig.VehicleID = "explicit-single-vehicle"
	fleetEvents := collectFleetEvents(t, context.Background(), fleetCfg)

	var singleEvents []telemetry.TelemetryEvent
	if err := Run(fleetCfg.RunConfig, func(event telemetry.TelemetryEvent) error {
		singleEvents = append(singleEvents, event)
		return nil
	}); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(fleetEvents) != len(singleEvents) {
		t.Fatalf("RunFleet event count = %d, Run event count = %d", len(fleetEvents), len(singleEvents))
	}
	for i := range fleetEvents {
		if fleetEvents[i].VehicleID != "explicit-single-vehicle" {
			t.Errorf("vehicle ID = %q, want explicit ID", fleetEvents[i].VehicleID)
		}
		fleetJSON, _ := json.Marshal(fleetEvents[i])
		singleJSON, _ := json.Marshal(singleEvents[i])
		if !bytes.Equal(fleetJSON, singleJSON) {
			t.Errorf("fleet event %d differs from single-vehicle Run output", i)
		}
	}
}

func TestRunFleetMultipleVehiclesIDsEventsAndOrdering(t *testing.T) {
	cfg := testFleetConfig(3, 4*time.Second)
	events := collectFleetEvents(t, context.Background(), cfg)
	if want := 12; len(events) != want {
		t.Fatalf("event count = %d, want %d", len(events), want)
	}

	perVehicle := groupFleetEvents(events)
	if len(perVehicle) != cfg.VehicleCount {
		t.Fatalf("unique vehicle count = %d, want %d", len(perVehicle), cfg.VehicleCount)
	}
	for index := 1; index <= cfg.VehicleCount; index++ {
		vehicleID := fmt.Sprintf("%s-%04d", cfg.VehicleIDPrefix, index)
		vehicleEvents := perVehicle[vehicleID]
		if len(vehicleEvents) != 4 {
			t.Fatalf("%s event count = %d, want 4", vehicleID, len(vehicleEvents))
		}
		for sequence, event := range vehicleEvents {
			if event.SequenceNumber != uint64(sequence) {
				t.Errorf("%s sequence = %d, want %d", vehicleID, event.SequenceNumber, sequence)
			}
			wantTime := cfg.StartTime.Add(time.Duration(sequence) * cfg.TelemetryInterval)
			if !event.EventTime.Equal(wantTime) {
				t.Errorf("%s event %d time = %s, want %s", vehicleID, sequence, event.EventTime, wantTime)
			}
			wantID, err := telemetry.DeterministicEventID(vehicleID, cfg.RunID, uint64(sequence))
			if err != nil {
				t.Fatal(err)
			}
			if event.EventID != wantID {
				t.Errorf("%s event %d ID = %q, want %q", vehicleID, sequence, event.EventID, wantID)
			}
		}
	}

	ids := make(map[string]struct{}, len(events))
	for _, event := range events {
		if _, exists := ids[event.EventID]; exists {
			t.Errorf("duplicate event ID %q across fleet", event.EventID)
		}
		ids[event.EventID] = struct{}{}
	}
}

func TestRunFleetDeterministicIndependentOfGlobalOrdering(t *testing.T) {
	cfg := testFleetConfig(5, 5*time.Second)
	first := groupFleetEvents(collectFleetEvents(t, context.Background(), cfg))
	second := groupFleetEvents(collectFleetEvents(t, context.Background(), cfg))
	if len(first) != len(second) {
		t.Fatalf("vehicle groups differ: %d and %d", len(first), len(second))
	}
	for vehicleID, firstEvents := range first {
		secondEvents := second[vehicleID]
		if len(firstEvents) != len(secondEvents) {
			t.Fatalf("%s event counts differ: %d and %d", vehicleID, len(firstEvents), len(secondEvents))
		}
		for index := range firstEvents {
			firstJSON, err := json.Marshal(firstEvents[index])
			if err != nil {
				t.Fatal(err)
			}
			secondJSON, err := json.Marshal(secondEvents[index])
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(firstJSON, secondJSON) {
				t.Errorf("%s event %d differs across identical fleet runs", vehicleID, index)
			}
		}
	}
}

func TestRunFleetVehicleStatesAreIndependentAndCallbackIsSerial(t *testing.T) {
	cfg := testFleetConfig(8, 4*time.Second)
	var active atomic.Int32
	var maxActive atomic.Int32
	var callbackCalls atomic.Int32
	if err := RunFleet(context.Background(), cfg, func(telemetry.TelemetryEvent) error {
		current := active.Add(1)
		for previous := maxActive.Load(); current > previous && !maxActive.CompareAndSwap(previous, current); previous = maxActive.Load() {
		}
		callbackCalls.Add(1)
		active.Add(-1)
		return nil
	}); err != nil {
		t.Fatalf("RunFleet() error = %v", err)
	}
	if maxActive.Load() != 1 {
		t.Errorf("maximum simultaneous callback invocations = %d, want 1", maxActive.Load())
	}
	if callbackCalls.Load() != int32(cfg.VehicleCount*4) {
		t.Errorf("callback calls = %d, want %d", callbackCalls.Load(), cfg.VehicleCount*4)
	}

	perVehicle := groupFleetEvents(collectFleetEvents(t, context.Background(), cfg))
	for sequence := 0; sequence < 4; sequence++ {
		var reference *telemetry.TelemetryEvent
		for _, vehicleEvents := range perVehicle {
			event := vehicleEvents[sequence]
			if reference == nil {
				reference = &event
				continue
			}
			assertNear(t, "independent vehicle speed", *event.SpeedMPS, *reference.SpeedMPS)
			assertNear(t, "independent vehicle distance", *event.DistanceM, *reference.DistanceM)
		}
	}
}

func TestRunFleetCompletesWithChannelCapacityOne(t *testing.T) {
	cfg := testFleetConfig(10, 3*time.Second)
	cfg.ChannelCapacity = 1
	if got, want := len(collectFleetEvents(t, context.Background(), cfg)), cfg.VehicleCount*3; got != want {
		t.Fatalf("event count with capacity one = %d, want %d", got, want)
	}
}

func TestRunFleetRejectsInvalidConfiguration(t *testing.T) {
	base := testFleetConfig(2, time.Second)
	badCount := base
	badCount.VehicleCount = 0
	badCapacity := base
	badCapacity.ChannelCapacity = 0
	noPrefix := base
	noPrefix.VehicleIDPrefix = ""
	noRunID := base
	noRunID.RunID = ""
	badPrefixUTF8 := base
	badPrefixUTF8.VehicleIDPrefix = string([]byte{0xff})
	badSimulation := base
	badSimulation.Duration = 0

	tests := []struct {
		name string
		cfg  FleetConfig
	}{
		{"zero vehicle count", badCount},
		{"zero channel capacity", badCapacity},
		{"missing multi-vehicle prefix", noPrefix},
		{"empty run ID", noRunID},
		{"invalid prefix encoding", badPrefixUTF8},
		{"invalid simulation parameters", badSimulation},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			called := false
			err := RunFleet(context.Background(), test.cfg, func(telemetry.TelemetryEvent) error {
				called = true
				return nil
			})
			if err == nil {
				t.Fatal("RunFleet() error = nil, want invalid configuration error")
			}
			if called {
				t.Error("callback invoked for invalid configuration")
			}
		})
	}
	if err := RunFleet(context.Background(), base, nil); err == nil {
		t.Error("RunFleet() with nil callback returned nil error")
	}
}

func TestRunFleetPropagatesOutputCallbackError(t *testing.T) {
	cfg := testFleetConfig(10, 5*time.Second)
	cfg.ChannelCapacity = 1
	wantErr := errors.New("writer failed")
	var calls atomic.Int32
	err := runFleetWithTimeout(t, context.Background(), cfg, func(telemetry.TelemetryEvent) error {
		calls.Add(1)
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("RunFleet() error = %v, want callback error", err)
	}
	if calls.Load() != 1 {
		t.Errorf("callback invoked %d times after failure, want 1", calls.Load())
	}
}

func TestRunFleetPropagatesVehicleSimulationError(t *testing.T) {
	cfg := testFleetConfig(3, time.Second)
	cfg.Vehicle.MassKg = math.SmallestNonzeroFloat64
	cfg.Vehicle.MaxMotorPowerW = 1
	cfg.Vehicle.DrivetrainEfficiency = 1
	cfg.Vehicle.RollingResistance = 0
	cfg.Vehicle.DragConstant = 0
	cfg.Vehicle.MaxDriveForceN = 1
	var calls atomic.Int32
	err := runFleetWithTimeout(t, context.Background(), cfg, func(telemetry.TelemetryEvent) error {
		calls.Add(1)
		return nil
	})
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte("physics")) {
		t.Fatalf("RunFleet() error = %v, want vehicle physics error", err)
	}
	if calls.Load() > int32(cfg.VehicleCount) {
		t.Errorf("callback invoked %d times after producer failure", calls.Load())
	}
}

func TestRunFleetCallerCancellation(t *testing.T) {
	cfg := testFleetConfig(20, 10*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	var callbackCalls atomic.Int32
	err := runFleetWithTimeout(t, ctx, cfg, func(telemetry.TelemetryEvent) error {
		if callbackCalls.Add(1) == 1 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunFleet() error = %v, want context.Canceled", err)
	}
	if callbackCalls.Load() != 1 {
		t.Errorf("callback calls after caller cancellation = %d, want 1", callbackCalls.Load())
	}
}

func TestSendFleetEventCancellationWithFullChannel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan telemetry.TelemetryEvent, 1)
	events <- telemetry.TelemetryEvent{}
	cancel()
	if err := sendFleetEvent(ctx, events, telemetry.TelemetryEvent{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("sendFleetEvent() error = %v, want context.Canceled when channel is full", err)
	}
}

func TestRunFleetCoordinatedShutdownWithBlockedCallback(t *testing.T) {
	cfg := testFleetConfig(20, 20*time.Second)
	cfg.TelemetryInterval = cfg.PhysicsInterval
	cfg.ChannelCapacity = 1
	callbackEntered := make(chan struct{})
	releaseCallback := make(chan struct{})
	callbackErr := errors.New("stop output")
	done := make(chan error, 1)
	go func() {
		done <- RunFleet(context.Background(), cfg, func(telemetry.TelemetryEvent) error {
			select {
			case <-callbackEntered:
			default:
				close(callbackEntered)
			}
			<-releaseCallback
			return callbackErr
		})
	}()
	select {
	case <-callbackEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("output callback was not entered")
	}
	close(releaseCallback)
	select {
	case err := <-done:
		if !errors.Is(err, callbackErr) {
			t.Fatalf("RunFleet() error = %v, want callback error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunFleet() did not coordinate producer shutdown")
	}
}

func TestRunFleetCanceledBeforeStart(t *testing.T) {
	cfg := testFleetConfig(3, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var calls atomic.Int32
	err := runFleetWithTimeout(t, ctx, cfg, func(telemetry.TelemetryEvent) error {
		calls.Add(1)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunFleet() error = %v, want context.Canceled", err)
	}
	if calls.Load() != 0 {
		t.Errorf("callback calls = %d for pre-canceled context, want 0", calls.Load())
	}
}

func testFleetConfig(vehicleCount int, duration time.Duration) FleetConfig {
	cfg := DefaultFleetConfig()
	cfg.VehicleCount = vehicleCount
	cfg.VehicleIDPrefix = "test-vehicle"
	cfg.ChannelCapacity = 16
	cfg.RunConfig.Duration = duration
	return cfg
}

func collectFleetEvents(t *testing.T, ctx context.Context, cfg FleetConfig) []telemetry.TelemetryEvent {
	t.Helper()
	events := make([]telemetry.TelemetryEvent, 0)
	err := runFleetWithTimeout(t, ctx, cfg, func(event telemetry.TelemetryEvent) error {
		events = append(events, event)
		return nil
	})
	if err != nil {
		t.Fatalf("RunFleet() error = %v", err)
	}
	return events
}

func runFleetWithTimeout(
	t *testing.T,
	ctx context.Context,
	cfg FleetConfig,
	emit func(telemetry.TelemetryEvent) error,
) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- RunFleet(ctx, cfg, emit) }()
	select {
	case err := <-done:
		return err
	case <-time.After(3 * time.Second):
		t.Fatal("RunFleet() timed out; possible goroutine leak or deadlock")
		return nil
	}
}

func groupFleetEvents(events []telemetry.TelemetryEvent) map[string][]telemetry.TelemetryEvent {
	grouped := make(map[string][]telemetry.TelemetryEvent)
	for _, event := range events {
		grouped[event.VehicleID] = append(grouped[event.VehicleID], event)
	}
	return grouped
}
