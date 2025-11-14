// Package simulator contains configuration, state, control, longitudinal
// physics, and deterministic single-vehicle simulation primitives.
package simulator

import "time"

// SimulatorConfig identifies a synthetic vehicle run.
type SimulatorConfig struct {
	VehicleID string
	RunID     string
}

// VehicleConfig contains provisional longitudinal model parameters. These
// values are assumptions for simulation, not verified UCLA vehicle
// specifications. See DefaultVehicleConfig for the provenance of each value.
type VehicleConfig struct {
	MassKg               float64
	MaxMotorPowerW       float64
	DrivetrainEfficiency float64
	RollingResistance    float64
	DragConstant         float64
	MaxDriveForceN       float64
	MaxBrakeForceN       float64
}

// ElectricalConfig contains provisional electrical and drivetrain conversion
// parameters. DefaultElectricalConfig values are FleetStream assumptions
// because the UCLA references do not document these vehicle specifications.
type ElectricalConfig struct {
	NominalVoltageV float64
	MotorEfficiency float64
	WheelRadiusM    float64
	GearRatio       float64
	AuxiliaryPowerW float64
}

// DefaultElectricalConfig returns FleetStream's provisional electrical model
// assumptions; these are not verified UCLA vehicle specifications.
func DefaultElectricalConfig() ElectricalConfig {
	return ElectricalConfig{
		NominalVoltageV: 48,
		MotorEfficiency: 0.90,
		WheelRadiusM:    0.25,
		GearRatio:       3,
		AuxiliaryPowerW: 10,
	}
}

// DefaultVehicleConfig returns provisional parameters for initial model work.
// Most values follow UCLA simulation inputs; the drive-force cap is a
// FleetStream assumption. The drag constant is derived by UCLA's
// straight_flat_power model from its stated 160 W at 19 mph calibration point
// and assumed Crr=0.008. It is not a verified vehicle specification.
func DefaultVehicleConfig() VehicleConfig {
	return VehicleConfig{
		MassKg:               136.1,          // UCLA runner input: 136.078 kg, rounded.
		MaxMotorPowerW:       1200,           // UCLA basic straight-run model assumption.
		DrivetrainEfficiency: 0.85,           // UCLA model assumption.
		RollingResistance:    0.008,          // UCLA runner explicitly assumes Crr=0.008.
		DragConstant:         0.113078862444, // UCLA-derived k_drag, in kg/m.
		MaxDriveForceN:       200,            // FleetStream provisional assumption; UCLA runner has no cap.
		MaxBrakeForceN:       300,            // FleetStream provisional assumption (UCLA runner uses 400 N).
	}
}

// VehicleState tracks longitudinal motion and event ordering/time for a run.
type VehicleState struct {
	SpeedMPS         float64
	AccelerationMPS2 float64
	DistanceM        float64
	ElapsedTimeS     float64

	SequenceNumber uint64
	EventTime      time.Time
}

// ControlInput contains normalized driver commands. Throttle and Brake are
// expected to be in the inclusive range [0, 1]; physics and measurement
// functions validate this range and return an error for out-of-range inputs.
type ControlInput struct {
	Throttle float64
	Brake    float64
}
