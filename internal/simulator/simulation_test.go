package simulator

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"
	"time"

	"fleetstream/internal/telemetry"
)

func TestRunProducesExpectedEventsAndTiming(t *testing.T) {
	cfg := DefaultRunConfig()
	events := collectEvents(t, cfg)
	if len(events) != 60 {
		t.Fatalf("event count = %d, want 60", len(events))
	}
	start := cfg.StartTime.UTC()
	for i, event := range events {
		if event.SequenceNumber != uint64(i) {
			t.Errorf("event %d sequence = %d, want %d", i, event.SequenceNumber, i)
		}
		wantTime := start.Add(time.Duration(i) * cfg.TelemetryInterval)
		if !event.EventTime.Equal(wantTime) {
			t.Errorf("event %d time = %s, want %s", i, event.EventTime, wantTime)
		}
		if i > 0 && event.EventTime.Sub(events[i-1].EventTime) != cfg.TelemetryInterval {
			t.Errorf("event %d spacing = %s, want %s", i, event.EventTime.Sub(events[i-1].EventTime), cfg.TelemetryInterval)
		}
		wantID, err := telemetry.DeterministicEventID(cfg.VehicleID, cfg.RunID, uint64(i))
		if err != nil {
			t.Fatal(err)
		}
		if event.EventID != wantID {
			t.Errorf("event %d ID = %q, want %q", i, event.EventID, wantID)
		}
	}
	if !events[0].EventTime.Equal(start) {
		t.Errorf("first event time = %s, want initial time %s", events[0].EventTime, start)
	}
	if !events[len(events)-1].EventTime.Equal(start.Add(59 * time.Second)) {
		t.Errorf("last event time = %s, want start + 59 seconds", events[len(events)-1].EventTime)
	}
}

func TestRunProducesCanonicalMeasurementsAndApproachesTarget(t *testing.T) {
	cfg := DefaultRunConfig()
	events := collectEvents(t, cfg)
	first := events[0]
	last := events[len(events)-1]

	if first.Source != telemetry.SourceSynthetic || first.SchemaVersion != 1 {
		t.Errorf("first event source/version = %q/%d, want synthetic/1", first.Source, first.SchemaVersion)
	}
	if first.MotorTempC != nil {
		t.Errorf("motor temperature = %v, want null", *first.MotorTempC)
	}
	for name, value := range map[string]*float64{
		"speed": first.SpeedMPS, "acceleration": first.AccelerationMPS2,
		"motor RPM": first.MotorRPM, "voltage": first.VoltageV,
		"current": first.CurrentA, "power": first.PowerW, "distance": first.DistanceM,
	} {
		if value == nil {
			t.Errorf("first event %s is null, want numeric value", name)
		}
	}
	assertNear(t, "initial speed", *first.SpeedMPS, 0)
	assertNear(t, "initial acceleration", *first.AccelerationMPS2, 0)
	assertNear(t, "initial motor RPM", *first.MotorRPM, 0)
	assertNear(t, "initial distance", *first.DistanceM, 0)
	assertNear(t, "initial auxiliary power", *first.PowerW, cfg.Electrical.AuxiliaryPowerW)

	previousDistance := -1.0
	for i, event := range events {
		if event.SpeedMPS == nil || event.DistanceM == nil || event.VoltageV == nil ||
			event.CurrentA == nil || event.PowerW == nil || event.MotorRPM == nil {
			t.Fatalf("event %d has an unavailable required measurement", i)
		}
		if *event.SpeedMPS < 0 {
			t.Errorf("event %d speed = %v, want nonnegative", i, *event.SpeedMPS)
		}
		if *event.DistanceM < previousDistance {
			t.Errorf("event %d distance = %v, below previous %v", i, *event.DistanceM, previousDistance)
		}
		previousDistance = *event.DistanceM
		assertNear(t, "electrical power = voltage * current", *event.PowerW, (*event.VoltageV)*(*event.CurrentA))
		wantRPM := 60 * *event.SpeedMPS * cfg.Electrical.GearRatio /
			(2 * 3.141592653589793 * cfg.Electrical.WheelRadiusM)
		assertNear(t, "motor RPM from speed and gearing", *event.MotorRPM, wantRPM)
		if event.MotorTempC != nil {
			t.Errorf("event %d motor temperature = %v, want null", i, *event.MotorTempC)
		}
	}
	if *first.AccelerationMPS2 != 0 || *events[1].AccelerationMPS2 <= 0 {
		t.Errorf("acceleration samples do not reflect initialization and preceding step: first=%v second=%v", *first.AccelerationMPS2, *events[1].AccelerationMPS2)
	}
	if math.Abs(*last.SpeedMPS-cfg.Controller.TargetSpeedMPS) > 0.1 {
		t.Errorf("final sampled speed = %.6f m/s, want within 0.1 m/s of target %.2f m/s", *last.SpeedMPS, cfg.Controller.TargetSpeedMPS)
	}
}

func TestRunInitialVelocityProducesConsistentTimeZeroTelemetry(t *testing.T) {
	cfg := DefaultRunConfig()
	cfg.Duration = 2 * time.Second
	cfg.InitialSpeedMPS = 3.25
	events := collectEvents(t, cfg)
	first := events[0]
	assertNear(t, "time-zero speed", *first.SpeedMPS, cfg.InitialSpeedMPS)
	assertNear(t, "time-zero acceleration", *first.AccelerationMPS2, 0)
	assertNear(t, "time-zero distance", *first.DistanceM, 0)
	wantRPM := 60 * cfg.InitialSpeedMPS * cfg.Electrical.GearRatio /
		(2 * math.Pi * cfg.Electrical.WheelRadiusM)
	assertNear(t, "time-zero motor RPM", *first.MotorRPM, wantRPM)
	if *first.PowerW <= cfg.Electrical.AuxiliaryPowerW {
		t.Errorf("time-zero power = %v, want propulsion plus auxiliary power at nonzero speed", *first.PowerW)
	}
	if *events[1].DistanceM <= 0 {
		t.Errorf("distance after first physics interval = %v, want positive", *events[1].DistanceM)
	}
}

func TestRunIsDeterministicAndIdentityUsesVehicleAndRun(t *testing.T) {
	cfg := DefaultRunConfig()
	first := collectEvents(t, cfg)
	second := collectEvents(t, cfg)
	if len(first) != len(second) {
		t.Fatalf("event counts differ: %d and %d", len(first), len(second))
	}
	for i := range first {
		firstJSON, err := json.Marshal(first[i])
		if err != nil {
			t.Fatal(err)
		}
		secondJSON, err := json.Marshal(second[i])
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(firstJSON, secondJSON) {
			t.Errorf("event %d differs for identical configurations", i)
		}
	}

	otherVehicle := cfg
	otherVehicle.VehicleID = "different-vehicle"
	otherRun := cfg
	otherRun.RunID = "different-run"
	if collectEvents(t, otherVehicle)[0].EventID == first[0].EventID {
		t.Error("different vehicle ID produced the same event ID")
	}
	if collectEvents(t, otherRun)[0].EventID == first[0].EventID {
		t.Error("different run ID produced the same event ID")
	}
}

func TestRunPropagatesCallbackErrorImmediately(t *testing.T) {
	cfg := DefaultRunConfig()
	wantErr := errors.New("consumer stopped")
	callCount := 0
	err := Run(cfg, func(telemetry.TelemetryEvent) error {
		callCount++
		if callCount == 3 {
			return wantErr
		}
		return nil
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Run() error = %v, want wrapped callback error", err)
	}
	if callCount != 3 {
		t.Errorf("callback called %d times after error, want exactly 3", callCount)
	}
}

func TestRunRejectsInvalidConfiguration(t *testing.T) {
	base := DefaultRunConfig()
	nonUTC := base
	nonUTC.StartTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.FixedZone("UTC-8", -8*60*60))
	badDurationMultiple := base
	badDurationMultiple.Duration = time.Second + time.Millisecond
	badTelemetryMultiple := base
	badTelemetryMultiple.TelemetryInterval = 250 * time.Millisecond
	badPhysicsInterval := base
	badPhysicsInterval.PhysicsInterval = 0
	noVehicleID := base
	noVehicleID.VehicleID = ""
	badController := base
	badController.Controller.TargetSpeedMPS = 0
	badElectrical := base
	badElectrical.Electrical.NominalVoltageV = 0
	negativeInitialSpeed := base
	negativeInitialSpeed.InitialSpeedMPS = -0.1
	nanInitialSpeed := base
	nanInitialSpeed.InitialSpeedMPS = math.NaN()

	tests := []struct {
		name string
		cfg  RunConfig
	}{
		{"zero duration", func() RunConfig { c := base; c.Duration = 0; return c }()},
		{"negative duration", func() RunConfig { c := base; c.Duration = -time.Second; return c }()},
		{"nonpositive physics interval", badPhysicsInterval},
		{"nonpositive telemetry interval", func() RunConfig { c := base; c.TelemetryInterval = 0; return c }()},
		{"duration not physics multiple", badDurationMultiple},
		{"telemetry interval not physics multiple", badTelemetryMultiple},
		{"non-UTC start time", nonUTC},
		{"zero start time", func() RunConfig { c := base; c.StartTime = time.Time{}; return c }()},
		{"empty vehicle ID", noVehicleID},
		{"empty run ID", func() RunConfig { c := base; c.RunID = ""; return c }()},
		{"invalid controller", badController},
		{"invalid electrical config", badElectrical},
		{"negative initial speed", negativeInitialSpeed},
		{"nonfinite initial speed", nanInitialSpeed},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := Run(test.cfg, func(telemetry.TelemetryEvent) error { return nil }); err == nil {
				t.Fatal("Run() error = nil, want invalid configuration error")
			}
		})
	}
	if err := Run(base, nil); err == nil {
		t.Error("Run() with nil callback returned nil error")
	}
}

func collectEvents(t *testing.T, cfg RunConfig) []telemetry.TelemetryEvent {
	t.Helper()
	events := make([]telemetry.TelemetryEvent, 0)
	if err := Run(cfg, func(event telemetry.TelemetryEvent) error {
		events = append(events, event)
		return nil
	}); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	return events
}
