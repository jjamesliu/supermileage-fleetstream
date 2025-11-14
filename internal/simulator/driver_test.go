package simulator

import (
	"math"
	"testing"
)

func TestCruiseControllerThrottle(t *testing.T) {
	cfg := DefaultVehicleConfig()
	controller := DefaultCruiseController()
	base := steadyThrottle(cfg, controller.TargetSpeedMPS)

	tests := []struct {
		name          string
		speed         float64
		wantThrottle  float64
		wantAboveZero bool
	}{
		{"acceleration from rest", 0, 1, true},
		{"throttle decreases approaching target", 7, base + controller.ProportionalGain, true},
		{"nonzero maintenance throttle at target", 8, base, true},
		{"throttle reduced above target", 8.1, base - controller.ProportionalGain*0.1, true},
		{"throttle saturates at zero above target", 20, 0, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			input, err := controller.Control(cfg, VehicleState{SpeedMPS: test.speed})
			if err != nil {
				t.Fatalf("Control() error = %v", err)
			}
			assertNear(t, "throttle", input.Throttle, test.wantThrottle)
			assertNear(t, "brake", input.Brake, 0)
			if test.wantAboveZero && input.Throttle <= 0 {
				t.Errorf("throttle = %v, want positive", input.Throttle)
			}
		})
	}
}

func TestCruiseControllerThrottleFallsAsSpeedApproachesTarget(t *testing.T) {
	cfg := DefaultVehicleConfig()
	controller := DefaultCruiseController()
	slower, err := controller.Control(cfg, VehicleState{SpeedMPS: 6})
	if err != nil {
		t.Fatalf("Control() at 6 m/s: %v", err)
	}
	closer, err := controller.Control(cfg, VehicleState{SpeedMPS: 7})
	if err != nil {
		t.Fatalf("Control() at 7 m/s: %v", err)
	}
	if closer.Throttle >= slower.Throttle {
		t.Errorf("throttle at 7 m/s = %v, want less than throttle at 6 m/s = %v", closer.Throttle, slower.Throttle)
	}
}

func TestCruiseControllerDeterministicAndDoesNotMutateState(t *testing.T) {
	cfg := DefaultVehicleConfig()
	controller := DefaultCruiseController()
	state := VehicleState{SpeedMPS: 3, DistanceM: 25, ElapsedTimeS: 4, SequenceNumber: 9}
	first, err := controller.Control(cfg, state)
	if err != nil {
		t.Fatalf("first Control() error = %v", err)
	}
	second, err := controller.Control(cfg, state)
	if err != nil {
		t.Fatalf("second Control() error = %v", err)
	}
	if first != second {
		t.Errorf("identical inputs produced different controls: first=%+v second=%+v", first, second)
	}
	if state != (VehicleState{SpeedMPS: 3, DistanceM: 25, ElapsedTimeS: 4, SequenceNumber: 9}) {
		t.Errorf("controller mutated state: %+v", state)
	}
}

func TestCruiseControllerRejectsInvalidInputs(t *testing.T) {
	validConfig := DefaultVehicleConfig()
	validState := VehicleState{}
	validController := DefaultCruiseController()

	tests := []struct {
		name       string
		cfg        VehicleConfig
		state      VehicleState
		controller CruiseController
	}{
		{"zero target", validConfig, validState, CruiseController{TargetSpeedMPS: 0, ProportionalGain: 0.5}},
		{"negative target", validConfig, validState, CruiseController{TargetSpeedMPS: -1, ProportionalGain: 0.5}},
		{"NaN target", validConfig, validState, CruiseController{TargetSpeedMPS: math.NaN(), ProportionalGain: 0.5}},
		{"infinite gain", validConfig, validState, CruiseController{TargetSpeedMPS: 8, ProportionalGain: math.Inf(1)}},
		{"negative gain", validConfig, validState, CruiseController{TargetSpeedMPS: 8, ProportionalGain: -0.1}},
		{"invalid vehicle config", VehicleConfig{}, validState, validController},
		{"invalid vehicle state", validConfig, VehicleState{SpeedMPS: -1}, validController},
		{"no motor power", VehicleConfig{MassKg: 10, MaxMotorPowerW: 0, DrivetrainEfficiency: 1, MaxDriveForceN: 10}, validState, validController},
		{"zero drivetrain efficiency", VehicleConfig{MassKg: 10, MaxMotorPowerW: 100, DrivetrainEfficiency: 0, MaxDriveForceN: 10}, validState, validController},
		{"no drive force", VehicleConfig{MassKg: 10, MaxMotorPowerW: 100, DrivetrainEfficiency: 1, MaxDriveForceN: 0}, validState, validController},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := test.controller.Control(test.cfg, test.state); err == nil {
				t.Fatal("Control() error = nil, want an error")
			}
		})
	}
}

func TestCruiseControllerApproachesTargetWithStep(t *testing.T) {
	cfg := DefaultVehicleConfig()
	controller := DefaultCruiseController()
	state := VehicleState{}
	const dt = 0.1
	lastSecondMaxError := 0.0

	for i := 0; i < 1000; i++ {
		control, err := controller.Control(cfg, state)
		if err != nil {
			t.Fatalf("Control() at step %d: %v", i, err)
		}
		state, err = Step(cfg, state, control, dt)
		if err != nil {
			t.Fatalf("Step() at step %d: %v", i, err)
		}
		if i >= 990 {
			error := math.Abs(state.SpeedMPS - controller.TargetSpeedMPS)
			if error > lastSecondMaxError {
				lastSecondMaxError = error
			}
		}
	}

	if lastSecondMaxError > 0.1 {
		t.Errorf("max speed error during final second = %.6f m/s, want at most 0.1 m/s", lastSecondMaxError)
	}
	if state.DistanceM < 0 {
		t.Errorf("distance = %v, want nonnegative", state.DistanceM)
	}
	assertNear(t, "elapsed time", state.ElapsedTimeS, 100)
}

func steadyThrottle(cfg VehicleConfig, targetSpeed float64) float64 {
	resistance := rollingResistance(cfg) + dragForce(cfg, targetSpeed)
	powerLimited := resistance * targetSpeed / (cfg.DrivetrainEfficiency * cfg.MaxMotorPowerW)
	forceLimited := resistance / cfg.MaxDriveForceN
	return math.Max(powerLimited, forceLimited)
}
