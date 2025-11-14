package simulator

import (
	"errors"
	"fmt"
	"math"
)

const gravityMPS2 = 9.81

// Step advances a vehicle by dt seconds using a constant net force over the
// step. Distance uses trapezoidal velocity integration; if the vehicle stops
// before the step ends, integration ends at the stopping time. ElapsedTimeS
// advances by the full dt. Telemetry identity fields are preserved unchanged.
func Step(cfg VehicleConfig, state VehicleState, control ControlInput, dt float64) (VehicleState, error) {
	if err := validateVehicleConfig(cfg); err != nil {
		return VehicleState{}, err
	}
	if err := validateVehicleState(state); err != nil {
		return VehicleState{}, err
	}
	if !isFinite(control.Throttle) || control.Throttle < 0 || control.Throttle > 1 {
		return VehicleState{}, errors.New("throttle must be finite and in [0, 1]")
	}
	if !isFinite(control.Brake) || control.Brake < 0 || control.Brake > 1 {
		return VehicleState{}, errors.New("brake must be finite and in [0, 1]")
	}
	if !isFinite(dt) || dt <= 0 {
		return VehicleState{}, errors.New("dt must be finite and positive")
	}

	drive := driveForce(cfg, state.SpeedMPS, control.Throttle)
	rolling := rollingResistance(cfg)
	drag := dragForce(cfg, state.SpeedMPS)
	braking := brakeForce(cfg, control.Brake)
	netForce := drive - rolling - drag - braking
	acceleration := netForce / cfg.MassKg
	if !isFinite(drive) || !isFinite(rolling) || !isFinite(drag) || !isFinite(braking) ||
		!isFinite(netForce) || !isFinite(acceleration) {
		return VehicleState{}, errors.New("force calculation produced a nonfinite result")
	}

	initialSpeed := state.SpeedMPS
	proposedSpeed := initialSpeed + acceleration*dt
	if !isFinite(proposedSpeed) {
		return VehicleState{}, errors.New("speed calculation produced a nonfinite result")
	}

	newSpeed := proposedSpeed
	distanceDelta := 0.0
	if proposedSpeed < 0 {
		// A negative proposed speed means deceleration reaches zero during this
		// step. Keep the vehicle stopped for the remainder of the interval.
		stoppingTime := initialSpeed / -acceleration
		if !isFinite(stoppingTime) || stoppingTime < 0 {
			return VehicleState{}, errors.New("stopping time calculation produced an invalid result")
		}
		distanceDelta = 0.5 * initialSpeed * stoppingTime
		newSpeed = 0
	} else {
		distanceDelta = 0.5 * (initialSpeed + newSpeed) * dt
	}

	if !isFinite(distanceDelta) || distanceDelta < 0 {
		return VehicleState{}, errors.New("distance calculation produced an invalid result")
	}
	newDistance := state.DistanceM + distanceDelta
	newElapsedTime := state.ElapsedTimeS + dt
	effectiveAcceleration := (newSpeed - initialSpeed) / dt
	if !isFinite(newDistance) || !isFinite(newElapsedTime) || !isFinite(effectiveAcceleration) {
		return VehicleState{}, errors.New("state update produced a nonfinite result")
	}

	state.SpeedMPS = newSpeed
	state.AccelerationMPS2 = effectiveAcceleration
	state.DistanceM = newDistance
	state.ElapsedTimeS = newElapsedTime
	return state, nil
}

func driveForce(cfg VehicleConfig, speed, throttle float64) float64 {
	if throttle == 0 {
		return 0
	}
	if cfg.MaxMotorPowerW == 0 || cfg.DrivetrainEfficiency == 0 {
		return 0
	}
	forceCap := throttle * cfg.MaxDriveForceN
	if speed == 0 {
		return forceCap
	}
	wheelPower := throttle * cfg.MaxMotorPowerW * cfg.DrivetrainEfficiency
	powerLimitedForce := wheelPower / speed
	return math.Min(powerLimitedForce, forceCap)
}

func rollingResistance(cfg VehicleConfig) float64 {
	return cfg.RollingResistance * cfg.MassKg * gravityMPS2
}

func dragForce(cfg VehicleConfig, speed float64) float64 {
	return cfg.DragConstant * speed * speed
}

func brakeForce(cfg VehicleConfig, brake float64) float64 {
	return brake * cfg.MaxBrakeForceN
}

func validateVehicleConfig(cfg VehicleConfig) error {
	values := []struct {
		name  string
		value float64
	}{
		{"mass", cfg.MassKg},
		{"maximum motor power", cfg.MaxMotorPowerW},
		{"drivetrain efficiency", cfg.DrivetrainEfficiency},
		{"rolling resistance", cfg.RollingResistance},
		{"drag constant", cfg.DragConstant},
		{"maximum drive force", cfg.MaxDriveForceN},
		{"maximum brake force", cfg.MaxBrakeForceN},
	}
	for _, item := range values {
		if !isFinite(item.value) {
			return fmt.Errorf("%s must be finite", item.name)
		}
	}
	if cfg.MassKg <= 0 {
		return errors.New("mass must be positive")
	}
	if cfg.MaxMotorPowerW < 0 || cfg.RollingResistance < 0 || cfg.DragConstant < 0 ||
		cfg.MaxDriveForceN < 0 || cfg.MaxBrakeForceN < 0 {
		return errors.New("power, resistance, drag, and force limits must be nonnegative")
	}
	if cfg.DrivetrainEfficiency < 0 || cfg.DrivetrainEfficiency > 1 {
		return errors.New("drivetrain efficiency must be in [0, 1]")
	}
	return nil
}

func validateVehicleState(state VehicleState) error {
	values := []struct {
		name  string
		value float64
	}{
		{"speed", state.SpeedMPS},
		{"acceleration", state.AccelerationMPS2},
		{"distance", state.DistanceM},
		{"elapsed time", state.ElapsedTimeS},
	}
	for _, item := range values {
		if !isFinite(item.value) {
			return fmt.Errorf("state %s must be finite", item.name)
		}
	}
	if state.SpeedMPS < 0 || state.DistanceM < 0 || state.ElapsedTimeS < 0 {
		return errors.New("state speed, distance, and elapsed time must be nonnegative")
	}
	return nil
}

func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
