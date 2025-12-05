package simulator

import (
	"errors"
	"math"
)

// CruiseController applies proportional speed-error control around the
// throttle needed to balance modeled resistance at the target speed.
type CruiseController struct {
	TargetSpeedMPS   float64 `json:"target_speed_mps"`
	ProportionalGain float64 `json:"proportional_gain"`
}

// DefaultCruiseController returns the provisional 8 m/s cruise target and a
// proportional gain of 0.5 throttle units per (m/s) of speed error.
func DefaultCruiseController() CruiseController {
	return CruiseController{
		TargetSpeedMPS:   8,
		ProportionalGain: 0.5,
	}
}

// Control calculates throttle for steady cruising. It does not mutate state;
// callers pass the returned input to Step. The controller has no braking
// strategy yet and always returns zero brake.
func (controller CruiseController) Control(cfg VehicleConfig, state VehicleState) (ControlInput, error) {
	if err := validateVehicleConfig(cfg); err != nil {
		return ControlInput{}, err
	}
	if err := validateVehicleState(state); err != nil {
		return ControlInput{}, err
	}
	if !isFinite(controller.TargetSpeedMPS) || controller.TargetSpeedMPS <= 0 {
		return ControlInput{}, errors.New("target speed must be finite and positive")
	}
	if !isFinite(controller.ProportionalGain) || controller.ProportionalGain < 0 {
		return ControlInput{}, errors.New("proportional gain must be finite and nonnegative")
	}
	if cfg.MaxMotorPowerW == 0 || cfg.DrivetrainEfficiency == 0 || cfg.MaxDriveForceN == 0 {
		return ControlInput{}, errors.New("cruise control requires positive motor power, drivetrain efficiency, and maximum drive force")
	}

	target := controller.TargetSpeedMPS
	resistance := rollingResistance(cfg) + dragForce(cfg, target)
	if !isFinite(resistance) {
		return ControlInput{}, errors.New("target-speed resistance is nonfinite")
	}
	powerCapacity := cfg.DrivetrainEfficiency * cfg.MaxMotorPowerW
	if !isFinite(powerCapacity) || powerCapacity <= 0 {
		return ControlInput{}, errors.New("available motor power must be finite and positive")
	}
	powerLimitedThrottle := resistance * target / powerCapacity
	forceLimitedThrottle := resistance / cfg.MaxDriveForceN
	baseThrottle := math.Max(powerLimitedThrottle, forceLimitedThrottle)
	speedError := target - state.SpeedMPS
	throttle := baseThrottle + controller.ProportionalGain*speedError
	if !isFinite(powerLimitedThrottle) || !isFinite(forceLimitedThrottle) || !isFinite(baseThrottle) ||
		!isFinite(speedError) || !isFinite(throttle) {
		return ControlInput{}, errors.New("cruise control calculation produced a nonfinite value")
	}
	if throttle < 0 {
		throttle = 0
	} else if throttle > 1 {
		throttle = 1
	}

	return ControlInput{Throttle: throttle, Brake: 0}, nil
}
