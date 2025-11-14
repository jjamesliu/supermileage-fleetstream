package simulator

import (
	"math"
	"testing"
)

func TestElectricalMeasurementsStationaryAndZeroThrottle(t *testing.T) {
	cfg := DefaultVehicleConfig()
	electricalCfg := DefaultElectricalConfig()

	tests := []struct {
		name    string
		control ControlInput
	}{
		{"stationary with throttle", ControlInput{Throttle: 1}},
		{"zero throttle while moving", ControlInput{}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			state := VehicleState{}
			if test.name == "zero throttle while moving" {
				state.SpeedMPS = 5
			}
			measurements, err := GenerateElectricalMeasurements(cfg, electricalCfg, state, test.control)
			if err != nil {
				t.Fatalf("GenerateElectricalMeasurements() error = %v", err)
			}
			assertNear(t, "motor RPM", measurements.MotorRPM, 60*state.SpeedMPS*electricalCfg.GearRatio/(2*math.Pi*electricalCfg.WheelRadiusM))
			assertNear(t, "wheel power", measurements.WheelPowerW, 0)
			assertNear(t, "mechanical motor power", measurements.MechanicalMotorPowerW, 0)
			assertNear(t, "electrical power", measurements.ElectricalPowerW, electricalCfg.AuxiliaryPowerW)
			assertNear(t, "voltage", measurements.VoltageV, electricalCfg.NominalVoltageV)
			assertNear(t, "current", measurements.CurrentA, electricalCfg.AuxiliaryPowerW/electricalCfg.NominalVoltageV)
		})
	}
}

func TestElectricalMeasurementsSpeedRPMIsLinear(t *testing.T) {
	cfg := DefaultVehicleConfig()
	elec := DefaultElectricalConfig()
	first, err := GenerateElectricalMeasurements(cfg, elec, VehicleState{SpeedMPS: 4}, ControlInput{})
	if err != nil {
		t.Fatalf("first measurement error = %v", err)
	}
	second, err := GenerateElectricalMeasurements(cfg, elec, VehicleState{SpeedMPS: 8}, ControlInput{})
	if err != nil {
		t.Fatalf("second measurement error = %v", err)
	}
	assertNear(t, "RPM ratio", second.MotorRPM/first.MotorRPM, 2)
}

func TestElectricalMeasurementsForceAndPowerLimits(t *testing.T) {
	vehicleCfg := DefaultVehicleConfig()
	electricalCfg := DefaultElectricalConfig()
	control := ControlInput{Throttle: 0.5}

	tests := []struct {
		name           string
		speed          float64
		wantForce      float64
		wantWheelPower float64
	}{
		{"force limited", 1, 100, 100},
		{"power limited", 10, 51, 510},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			measurements, err := GenerateElectricalMeasurements(vehicleCfg, electricalCfg, VehicleState{SpeedMPS: test.speed}, control)
			if err != nil {
				t.Fatalf("GenerateElectricalMeasurements() error = %v", err)
			}
			assertNear(t, "wheel power", measurements.WheelPowerW, test.wantWheelPower)
			assertNear(t, "actual mechanical motor power", measurements.MechanicalMotorPowerW, test.wantWheelPower/vehicleCfg.DrivetrainEfficiency)
			assertNear(t, "electrical power", measurements.ElectricalPowerW, measurements.MechanicalMotorPowerW/electricalCfg.MotorEfficiency+electricalCfg.AuxiliaryPowerW)
			assertNear(t, "voltage-current power", measurements.VoltageV*measurements.CurrentA, measurements.ElectricalPowerW)
			if force := driveForce(vehicleCfg, test.speed, control.Throttle); math.Abs(force-test.wantForce) > 1e-9 {
				t.Errorf("drive force = %v, want %v", force, test.wantForce)
			}
		})
	}
}

func TestElectricalMeasurementsZeroMotorPowerHasNoDriveAtRest(t *testing.T) {
	vehicleCfg := DefaultVehicleConfig()
	vehicleCfg.MaxMotorPowerW = 0
	measurements, err := GenerateElectricalMeasurements(vehicleCfg, DefaultElectricalConfig(), VehicleState{}, ControlInput{Throttle: 1})
	if err != nil {
		t.Fatalf("GenerateElectricalMeasurements() error = %v", err)
	}
	assertNear(t, "wheel power", measurements.WheelPowerW, 0)
	assertNear(t, "mechanical motor power", measurements.MechanicalMotorPowerW, 0)
	assertNear(t, "electrical power", measurements.ElectricalPowerW, DefaultElectricalConfig().AuxiliaryPowerW)
}

func TestElectricalMeasurementsDeterministicAndDoesNotMutateState(t *testing.T) {
	vehicleCfg := DefaultVehicleConfig()
	electricalCfg := DefaultElectricalConfig()
	state := VehicleState{SpeedMPS: 6, DistanceM: 20, ElapsedTimeS: 3, SequenceNumber: 7}
	control := ControlInput{Throttle: 0.4, Brake: 0.2}
	first, err := GenerateElectricalMeasurements(vehicleCfg, electricalCfg, state, control)
	if err != nil {
		t.Fatalf("first measurement error = %v", err)
	}
	second, err := GenerateElectricalMeasurements(vehicleCfg, electricalCfg, state, control)
	if err != nil {
		t.Fatalf("second measurement error = %v", err)
	}
	if first != second {
		t.Errorf("identical inputs produced different measurements: first=%+v second=%+v", first, second)
	}
	if state != (VehicleState{SpeedMPS: 6, DistanceM: 20, ElapsedTimeS: 3, SequenceNumber: 7}) {
		t.Errorf("measurement generation mutated state: %+v", state)
	}
}

func TestElectricalMeasurementsRejectInvalidInputs(t *testing.T) {
	validVehicle := DefaultVehicleConfig()
	validElectrical := DefaultElectricalConfig()
	validState := VehicleState{SpeedMPS: 1}
	validControl := ControlInput{Throttle: 0.5}

	tests := []struct {
		name       string
		vehicle    VehicleConfig
		electrical ElectricalConfig
		state      VehicleState
		control    ControlInput
	}{
		{"nonpositive voltage", validVehicle, ElectricalConfig{MotorEfficiency: 0.9, WheelRadiusM: 0.25, GearRatio: 3}, validState, validControl},
		{"zero motor efficiency", validVehicle, ElectricalConfig{NominalVoltageV: 48, WheelRadiusM: 0.25, GearRatio: 3}, validState, validControl},
		{"motor efficiency above one", validVehicle, ElectricalConfig{NominalVoltageV: 48, MotorEfficiency: 1.1, WheelRadiusM: 0.25, GearRatio: 3}, validState, validControl},
		{"nonpositive wheel radius", validVehicle, ElectricalConfig{NominalVoltageV: 48, MotorEfficiency: 0.9, GearRatio: 3}, validState, validControl},
		{"nonpositive gear ratio", validVehicle, ElectricalConfig{NominalVoltageV: 48, MotorEfficiency: 0.9, WheelRadiusM: 0.25}, validState, validControl},
		{"negative auxiliary power", validVehicle, ElectricalConfig{NominalVoltageV: 48, MotorEfficiency: 0.9, WheelRadiusM: 0.25, GearRatio: 3, AuxiliaryPowerW: -1}, validState, validControl},
		{"nonfinite electrical config", validVehicle, ElectricalConfig{NominalVoltageV: math.Inf(1), MotorEfficiency: 0.9, WheelRadiusM: 0.25, GearRatio: 3}, validState, validControl},
		{"zero drivetrain efficiency", VehicleConfig{MassKg: 10, MaxMotorPowerW: 1, DrivetrainEfficiency: 0, MaxDriveForceN: 1}, validElectrical, validState, validControl},
		{"invalid vehicle config", VehicleConfig{}, validElectrical, validState, validControl},
		{"invalid state", validVehicle, validElectrical, VehicleState{SpeedMPS: -1}, validControl},
		{"invalid throttle", validVehicle, validElectrical, validState, ControlInput{Throttle: 1.1}},
		{"invalid brake", validVehicle, validElectrical, validState, ControlInput{Brake: math.NaN()}},
		{"nonfinite result", validVehicle, validElectrical, VehicleState{SpeedMPS: math.MaxFloat64}, validControl},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if _, err := GenerateElectricalMeasurements(test.vehicle, test.electrical, test.state, test.control); err == nil {
				t.Fatal("GenerateElectricalMeasurements() error = nil, want an error")
			}
		})
	}
}
