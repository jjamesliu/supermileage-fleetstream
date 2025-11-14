package simulator

import (
	"math"
	"testing"
	"time"
)

func TestStepMotion(t *testing.T) {
	baseConfig := VehicleConfig{
		MassKg:               10,
		MaxMotorPowerW:       1000,
		DrivetrainEfficiency: 1,
		RollingResistance:    0.01,
		DragConstant:         0.2,
		MaxDriveForceN:       20,
		MaxBrakeForceN:       30,
	}
	baseState := VehicleState{DistanceM: 4, ElapsedTimeS: 2}

	tests := []struct {
		name      string
		state     VehicleState
		control   ControlInput
		dt        float64
		wantSpeed float64
		wantAccel float64
		wantDist  float64
		wantTime  float64
	}{
		{
			name:      "stationary with zero throttle",
			state:     baseState,
			control:   ControlInput{},
			dt:        1,
			wantSpeed: 0,
			wantAccel: 0,
			wantDist:  4,
			wantTime:  3,
		},
		{
			name:      "acceleration from rest",
			state:     baseState,
			control:   ControlInput{Throttle: 1},
			dt:        1,
			wantSpeed: 1.9019,
			wantAccel: 1.9019,
			wantDist:  4.95095,
			wantTime:  3,
		},
		{
			name:      "acceleration while moving",
			state:     VehicleState{SpeedMPS: 5, DistanceM: 4, ElapsedTimeS: 2},
			control:   ControlInput{Throttle: 1},
			dt:        1,
			wantSpeed: 6.4019,
			wantAccel: 1.4019,
			wantDist:  9.70095,
			wantTime:  3,
		},
		{
			name:      "zero throttle coasting and deceleration",
			state:     VehicleState{SpeedMPS: 10, DistanceM: 4, ElapsedTimeS: 2},
			control:   ControlInput{},
			dt:        1,
			wantSpeed: 7.9019,
			wantAccel: -2.0981,
			wantDist:  12.95095,
			wantTime:  3,
		},
		{
			name:      "braking while moving",
			state:     VehicleState{SpeedMPS: 10, DistanceM: 4, ElapsedTimeS: 2},
			control:   ControlInput{Brake: 0.5},
			dt:        1,
			wantSpeed: 6.4019,
			wantAccel: -3.5981,
			wantDist:  12.20095,
			wantTime:  3,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := Step(baseConfig, test.state, test.control, test.dt)
			if err != nil {
				t.Fatalf("Step() error = %v", err)
			}
			assertNear(t, "speed", got.SpeedMPS, test.wantSpeed)
			assertNear(t, "acceleration", got.AccelerationMPS2, test.wantAccel)
			assertNear(t, "distance", got.DistanceM, test.wantDist)
			assertNear(t, "elapsed time", got.ElapsedTimeS, test.wantTime)
		})
	}
}

func TestStepBrakingToStop(t *testing.T) {
	cfg := VehicleConfig{MassKg: 10, MaxBrakeForceN: 30}
	state := VehicleState{SpeedMPS: 1, DistanceM: 2, ElapsedTimeS: 5}
	got, err := Step(cfg, state, ControlInput{Brake: 1}, 1)
	if err != nil {
		t.Fatalf("Step() error = %v", err)
	}

	deceleration := (rollingResistance(cfg) + brakeForce(cfg, 1)) / cfg.MassKg
	stoppingTime := state.SpeedMPS / deceleration
	wantDistance := state.DistanceM + state.SpeedMPS*stoppingTime - 0.5*deceleration*stoppingTime*stoppingTime
	assertNear(t, "speed", got.SpeedMPS, 0)
	assertNear(t, "distance", got.DistanceM, wantDistance)
	assertNear(t, "effective acceleration", got.AccelerationMPS2, -state.SpeedMPS)
	assertNear(t, "elapsed time", got.ElapsedTimeS, 6)
	if got.DistanceM < state.DistanceM {
		t.Fatalf("distance moved backward: got %v, started at %v", got.DistanceM, state.DistanceM)
	}
}

func TestForceFunctions(t *testing.T) {
	cfg := VehicleConfig{
		MassKg:               10,
		MaxMotorPowerW:       1000,
		DrivetrainEfficiency: 0.5,
		RollingResistance:    0.01,
		DragConstant:         0.2,
		MaxDriveForceN:       20,
		MaxBrakeForceN:       30,
	}

	tests := []struct {
		name string
		got  float64
		want float64
	}{
		{"zero-throttle drive", driveForce(cfg, 5, 0), 0},
		{"drive force cap at low speed", driveForce(cfg, 1, 1), 20},
		{"power-limited drive force", driveForce(cfg, 50, 1), 10},
		{"rolling resistance", rollingResistance(cfg), 0.981},
		{"quadratic drag", dragForce(cfg, 10), 20},
		{"fourfold drag at double speed", dragForce(cfg, 20), 4 * dragForce(cfg, 10)},
		{"braking force", brakeForce(cfg, 0.5), 15},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) { assertNear(t, "force", test.got, test.want) })
	}
}

func TestDriveForceIsZeroWithoutAvailableMotorPower(t *testing.T) {
	tests := []struct {
		name string
		cfg  VehicleConfig
	}{
		{"zero motor power", VehicleConfig{MaxMotorPowerW: 0, DrivetrainEfficiency: 0.85, MaxDriveForceN: 200}},
		{"zero drivetrain efficiency", VehicleConfig{MaxMotorPowerW: 1200, DrivetrainEfficiency: 0, MaxDriveForceN: 200}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertNear(t, "drive force at rest", driveForce(test.cfg, 0, 1), 0)
			assertNear(t, "drive force while moving", driveForce(test.cfg, 5, 1), 0)
		})
	}
}

func TestStepPreservesTelemetryIdentity(t *testing.T) {
	eventTime := time.Date(2026, time.December, 11, 8, 30, 0, 123, time.FixedZone("PST", -8*60*60))
	state := VehicleState{SequenceNumber: 42, EventTime: eventTime}
	got, err := Step(DefaultVehicleConfig(), state, ControlInput{Throttle: 0.2}, 0.1)
	if err != nil {
		t.Fatalf("Step() error = %v", err)
	}
	if got.SequenceNumber != state.SequenceNumber {
		t.Errorf("SequenceNumber = %d, want %d", got.SequenceNumber, state.SequenceNumber)
	}
	if !got.EventTime.Equal(state.EventTime) || got.EventTime.Location() != state.EventTime.Location() {
		t.Errorf("EventTime changed: got %v (%v), want %v (%v)", got.EventTime, got.EventTime.Location(), state.EventTime, state.EventTime.Location())
	}
}

func TestStepIsDeterministic(t *testing.T) {
	cfg := DefaultVehicleConfig()
	state := VehicleState{SpeedMPS: 3, DistanceM: 10, ElapsedTimeS: 1}
	control := ControlInput{Throttle: 0.4, Brake: 0.1}
	first, err := Step(cfg, state, control, 0.25)
	if err != nil {
		t.Fatalf("first Step() error = %v", err)
	}
	second, err := Step(cfg, state, control, 0.25)
	if err != nil {
		t.Fatalf("second Step() error = %v", err)
	}
	if first != second {
		t.Errorf("identical inputs produced different results: first=%+v second=%+v", first, second)
	}
}

func TestStepRejectsInvalidInputs(t *testing.T) {
	validConfig := VehicleConfig{MassKg: 10}
	validState := VehicleState{}
	validControl := ControlInput{}
	validDT := 1.0

	tests := []struct {
		name    string
		cfg     VehicleConfig
		state   VehicleState
		control ControlInput
		dt      float64
	}{
		{"zero mass", VehicleConfig{}, validState, validControl, validDT},
		{"negative power", VehicleConfig{MassKg: 10, MaxMotorPowerW: -1}, validState, validControl, validDT},
		{"efficiency above one", VehicleConfig{MassKg: 10, DrivetrainEfficiency: 1.1}, validState, validControl, validDT},
		{"negative rolling resistance", VehicleConfig{MassKg: 10, RollingResistance: -0.1}, validState, validControl, validDT},
		{"negative drag", VehicleConfig{MassKg: 10, DragConstant: -1}, validState, validControl, validDT},
		{"negative force limit", VehicleConfig{MassKg: 10, MaxDriveForceN: -1}, validState, validControl, validDT},
		{"NaN configuration", VehicleConfig{MassKg: math.NaN()}, validState, validControl, validDT},
		{"infinite configuration", VehicleConfig{MassKg: 10, DragConstant: math.Inf(1)}, validState, validControl, validDT},
		{"negative throttle", validConfig, validState, ControlInput{Throttle: -0.1}, validDT},
		{"throttle above one", validConfig, validState, ControlInput{Throttle: 1.1}, validDT},
		{"NaN brake", validConfig, validState, ControlInput{Brake: math.NaN()}, validDT},
		{"negative speed", validConfig, VehicleState{SpeedMPS: -1}, validControl, validDT},
		{"negative distance", validConfig, VehicleState{DistanceM: -1}, validControl, validDT},
		{"negative elapsed time", validConfig, VehicleState{ElapsedTimeS: -1}, validControl, validDT},
		{"nonfinite state acceleration", validConfig, VehicleState{AccelerationMPS2: math.Inf(1)}, validControl, validDT},
		{"zero dt", validConfig, validState, validControl, 0},
		{"negative dt", validConfig, validState, validControl, -1},
		{"NaN dt", validConfig, validState, validControl, math.NaN()},
		{"infinite dt", validConfig, validState, validControl, math.Inf(1)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Step(test.cfg, test.state, test.control, test.dt); err == nil {
				t.Fatal("Step() error = nil, want an error")
			}
		})
	}
}

func TestStepRejectsNonfiniteResult(t *testing.T) {
	cfg := VehicleConfig{
		MassKg:               math.SmallestNonzeroFloat64,
		MaxMotorPowerW:       math.MaxFloat64,
		DrivetrainEfficiency: 1,
		MaxDriveForceN:       math.MaxFloat64,
	}
	if _, err := Step(cfg, VehicleState{}, ControlInput{Throttle: 1}, 1); err == nil {
		t.Fatal("Step() error = nil, want error for nonfinite result")
	}
}

func assertNear(t *testing.T, name string, got, want float64) {
	t.Helper()
	const tolerance = 1e-9
	if math.Abs(got-want) > tolerance {
		t.Errorf("%s = %.12g, want %.12g (tolerance %.1g)", name, got, want, tolerance)
	}
}
