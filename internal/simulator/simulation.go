package simulator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"fleetstream/internal/telemetry"
)

// RunConfig describes one deterministic, single-vehicle simulation.
type RunConfig struct {
	VehicleID         string
	RunID             string
	StartTime         time.Time
	Duration          time.Duration
	PhysicsInterval   time.Duration
	TelemetryInterval time.Duration
	InitialSpeedMPS   float64
	Vehicle           VehicleConfig
	Electrical        ElectricalConfig
	Controller        CruiseController
}

// DefaultRunConfig provides explicit reproducible defaults. Use a distinct
// RunID for each logically distinct run; repeating the same identity tuple
// intentionally repeats deterministic event IDs.
func DefaultRunConfig() RunConfig {
	return RunConfig{
		VehicleID:         "fleetstream-demo-vehicle",
		RunID:             "fleetstream-demo-run",
		StartTime:         time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		Duration:          60 * time.Second,
		PhysicsInterval:   100 * time.Millisecond,
		TelemetryInterval: time.Second,
		Vehicle:           DefaultVehicleConfig(),
		Electrical:        DefaultElectricalConfig(),
		Controller:        DefaultCruiseController(),
	}
}

// Run executes the simulation over the half-open interval [0, Duration),
// streaming each telemetry event to emit without retaining prior events.
// Initial speed is the state at time zero; initial acceleration is zero because
// no preceding physics step exists. RPM and electrical measurements at time
// zero are derived from that speed and the controller's initial command.
// Later sampled acceleration describes the preceding physics step. Event
// timestamps derive only from StartTime and integer physics ticks.
func Run(cfg RunConfig, emit func(telemetry.TelemetryEvent) error) error {
	return RunContext(context.Background(), cfg, emit)
}

// RunContext is Run with cooperative cancellation checked before every
// physics tick. An arbitrary emit callback that blocks indefinitely cannot
// be interrupted unless that callback supports cancellation itself.
func RunContext(ctx context.Context, cfg RunConfig, emit func(telemetry.TelemetryEvent) error) error {
	if ctx == nil {
		return errors.New("simulation context must not be nil")
	}
	if emit == nil {
		return errors.New("event callback must not be nil")
	}
	if err := validateRunConfig(cfg); err != nil {
		return err
	}

	physicsTicks := int64(cfg.Duration / cfg.PhysicsInterval)
	sampleEveryTicks := int64(cfg.TelemetryInterval / cfg.PhysicsInterval)
	state := VehicleState{SpeedMPS: cfg.InitialSpeedMPS, EventTime: cfg.StartTime.UTC()}
	var sequenceNumber uint64

	for tick := int64(0); tick < physicsTicks; tick++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		control, err := cfg.Controller.Control(cfg.Vehicle, state)
		if err != nil {
			return fmt.Errorf("calculate control at physics tick %d: %w", tick, err)
		}

		if tick%sampleEveryTicks == 0 {
			measurements, err := GenerateElectricalMeasurements(cfg.Vehicle, cfg.Electrical, state, control)
			if err != nil {
				return fmt.Errorf("calculate electrical measurements at physics tick %d: %w", tick, err)
			}
			eventTime := cfg.StartTime.UTC().Add(time.Duration(tick) * cfg.PhysicsInterval)
			event, err := buildTelemetryEvent(cfg, state, measurements, eventTime, sequenceNumber)
			if err != nil {
				return fmt.Errorf("build telemetry event at physics tick %d: %w", tick, err)
			}
			if err := emit(event); err != nil {
				return fmt.Errorf("emit telemetry event %d: %w", sequenceNumber, err)
			}
			sequenceNumber++
		}

		state, err = Step(cfg.Vehicle, state, control, cfg.PhysicsInterval.Seconds())
		if err != nil {
			return fmt.Errorf("advance physics at tick %d: %w", tick, err)
		}
	}
	return nil
}

func validateRunConfig(cfg RunConfig) error {
	if cfg.VehicleID == "" || cfg.RunID == "" {
		return errors.New("vehicle ID and run ID must be nonempty")
	}
	if cfg.StartTime.IsZero() {
		return errors.New("simulation start time must be set")
	}
	_, offset := cfg.StartTime.Zone()
	if offset != 0 {
		return errors.New("simulation start time must be UTC")
	}
	if cfg.StartTime.Year() < 1 || cfg.StartTime.Year() > 9999 {
		return errors.New("simulation start time must have a four-digit year")
	}
	if cfg.Duration <= 0 || cfg.PhysicsInterval <= 0 || cfg.TelemetryInterval <= 0 {
		return errors.New("duration and sampling intervals must be positive")
	}
	if !isFinite(cfg.InitialSpeedMPS) || cfg.InitialSpeedMPS < 0 {
		return errors.New("initial speed must be finite and nonnegative")
	}
	if cfg.Duration%cfg.PhysicsInterval != 0 {
		return errors.New("duration must be an exact multiple of the physics interval")
	}
	if cfg.TelemetryInterval%cfg.PhysicsInterval != 0 {
		return errors.New("telemetry interval must be an exact multiple of the physics interval")
	}
	if err := validateVehicleConfig(cfg.Vehicle); err != nil {
		return fmt.Errorf("invalid vehicle configuration: %w", err)
	}
	if err := validateElectricalConfig(cfg.Electrical); err != nil {
		return fmt.Errorf("invalid electrical configuration: %w", err)
	}
	if cfg.Vehicle.DrivetrainEfficiency <= 0 {
		return errors.New("drivetrain efficiency must be positive for electrical measurements")
	}
	if _, err := cfg.Controller.Control(cfg.Vehicle, VehicleState{}); err != nil {
		return fmt.Errorf("invalid cruise controller configuration: %w", err)
	}
	if _, err := telemetry.DeterministicEventID(cfg.VehicleID, cfg.RunID, 0); err != nil {
		return fmt.Errorf("invalid event identity configuration: %w", err)
	}
	physicsTicks := cfg.Duration / cfg.PhysicsInterval
	sampleEveryTicks := cfg.TelemetryInterval / cfg.PhysicsInterval
	lastSampleTick := ((physicsTicks - 1) / sampleEveryTicks) * sampleEveryTicks
	lastSampleTime := cfg.StartTime.UTC().Add(lastSampleTick * cfg.PhysicsInterval)
	if lastSampleTime.Year() < 1 || lastSampleTime.Year() > 9999 {
		return errors.New("simulation event timestamps must have a four-digit year")
	}
	return nil
}

func buildTelemetryEvent(
	cfg RunConfig,
	state VehicleState,
	measurements ElectricalMeasurements,
	eventTime time.Time,
	sequenceNumber uint64,
) (telemetry.TelemetryEvent, error) {
	eventID, err := telemetry.DeterministicEventID(cfg.VehicleID, cfg.RunID, sequenceNumber)
	if err != nil {
		return telemetry.TelemetryEvent{}, err
	}

	speed := state.SpeedMPS
	acceleration := state.AccelerationMPS2
	motorRPM := measurements.MotorRPM
	voltage := measurements.VoltageV
	current := measurements.CurrentA
	power := measurements.ElectricalPowerW
	distance := state.DistanceM
	return telemetry.TelemetryEvent{
		SchemaVersion:    1,
		EventID:          eventID,
		VehicleID:        cfg.VehicleID,
		RunID:            cfg.RunID,
		SequenceNumber:   sequenceNumber,
		EventTime:        eventTime,
		Source:           telemetry.SourceSynthetic,
		SpeedMPS:         &speed,
		AccelerationMPS2: &acceleration,
		MotorRPM:         &motorRPM,
		VoltageV:         &voltage,
		CurrentA:         &current,
		PowerW:           &power,
		MotorTempC:       nil,
		DistanceM:        &distance,
	}, nil
}
