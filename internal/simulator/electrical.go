package simulator

import (
	"errors"
	"math"
)

// ElectricalMeasurements contains deterministic motor and electrical values
// calculated for one supplied state and control input. Motor temperature is
// intentionally not modeled.
type ElectricalMeasurements struct {
	MotorRPM              float64
	WheelPowerW           float64
	MechanicalMotorPowerW float64
	ElectricalPowerW      float64
	VoltageV              float64
	CurrentA              float64
}

// GenerateElectricalMeasurements estimates motor and electrical telemetry
// from a vehicle state and control input. It does not mutate state or create a
// canonical telemetry event. The model assumes constant voltage and motor
// efficiency, a fixed gear ratio without slip, and no regenerative braking,
// battery discharge, or thermal behavior. At rest, tractive force can be
// nonzero while mechanical power is zero; only the fixed auxiliary load then
// contributes electrical consumption.
func GenerateElectricalMeasurements(
	vehicleCfg VehicleConfig,
	electricalCfg ElectricalConfig,
	state VehicleState,
	control ControlInput,
) (ElectricalMeasurements, error) {
	if err := validateVehicleConfig(vehicleCfg); err != nil {
		return ElectricalMeasurements{}, err
	}
	if err := validateVehicleState(state); err != nil {
		return ElectricalMeasurements{}, err
	}
	if !isFinite(control.Throttle) || control.Throttle < 0 || control.Throttle > 1 {
		return ElectricalMeasurements{}, errors.New("throttle must be finite and in [0, 1]")
	}
	if !isFinite(control.Brake) || control.Brake < 0 || control.Brake > 1 {
		return ElectricalMeasurements{}, errors.New("brake must be finite and in [0, 1]")
	}
	if err := validateElectricalConfig(electricalCfg); err != nil {
		return ElectricalMeasurements{}, err
	}
	if vehicleCfg.DrivetrainEfficiency <= 0 {
		return ElectricalMeasurements{}, errors.New("drivetrain efficiency must be positive for electrical power calculation")
	}

	force := driveForce(vehicleCfg, state.SpeedMPS, control.Throttle)
	wheelPower := force * state.SpeedMPS
	mechanicalMotorPower := wheelPower / vehicleCfg.DrivetrainEfficiency
	electricalPower := mechanicalMotorPower/electricalCfg.MotorEfficiency + electricalCfg.AuxiliaryPowerW
	voltage := electricalCfg.NominalVoltageV
	current := electricalPower / voltage
	motorRPM := 60 * state.SpeedMPS * electricalCfg.GearRatio /
		(2 * math.Pi * electricalCfg.WheelRadiusM)

	values := []float64{force, wheelPower, mechanicalMotorPower, electricalPower, voltage, current, motorRPM}
	for _, value := range values {
		if !isFinite(value) {
			return ElectricalMeasurements{}, errors.New("electrical measurement calculation produced a nonfinite value")
		}
	}
	return ElectricalMeasurements{
		MotorRPM:              motorRPM,
		WheelPowerW:           wheelPower,
		MechanicalMotorPowerW: mechanicalMotorPower,
		ElectricalPowerW:      electricalPower,
		VoltageV:              voltage,
		CurrentA:              current,
	}, nil
}

func validateElectricalConfig(cfg ElectricalConfig) error {
	values := []float64{
		cfg.NominalVoltageV,
		cfg.MotorEfficiency,
		cfg.WheelRadiusM,
		cfg.GearRatio,
		cfg.AuxiliaryPowerW,
	}
	for _, value := range values {
		if !isFinite(value) {
			return errors.New("electrical configuration values must be finite")
		}
	}
	if cfg.NominalVoltageV <= 0 {
		return errors.New("nominal voltage must be positive")
	}
	if cfg.MotorEfficiency <= 0 || cfg.MotorEfficiency > 1 {
		return errors.New("motor efficiency must be in (0, 1]")
	}
	if cfg.WheelRadiusM <= 0 {
		return errors.New("wheel radius must be positive")
	}
	if cfg.GearRatio <= 0 {
		return errors.New("gear ratio must be positive")
	}
	if cfg.AuxiliaryPowerW < 0 {
		return errors.New("auxiliary power must be nonnegative")
	}
	return nil
}
