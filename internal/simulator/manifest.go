package simulator

import (
	"fmt"
	"time"
)

// ConfigurationManifest describes the complete resolved inputs that produced
// one fleet run. It is intentionally separate from telemetry events so static
// model parameters are not repeated for every sample.
type ConfigurationManifest struct {
	ManifestVersion     int               `json:"manifest_version"`
	RunID               string            `json:"run_id"`
	FleetMode           string            `json:"fleet_mode"`
	Seed                int64             `json:"seed"`
	ParameterProvenance string            `json:"parameter_provenance"`
	SimulationStart     time.Time         `json:"simulation_start_time"`
	Duration            string            `json:"duration"`
	PhysicsInterval     string            `json:"physics_interval"`
	TelemetryInterval   string            `json:"telemetry_interval"`
	Vehicles            []VehicleManifest `json:"vehicles"`
}

// VehicleManifest makes the configuration join key explicit alongside every
// physical, electrical, initial-condition, and controller input.
type VehicleManifest struct {
	RunID             string            `json:"run_id"`
	VehicleID         string            `json:"vehicle_id"`
	Vehicle           VehicleConfig     `json:"vehicle"`
	Electrical        ElectricalConfig  `json:"electrical"`
	InitialConditions InitialConditions `json:"initial_conditions"`
	Controller        CruiseController  `json:"controller"`
}

// InitialConditions describes the physically initialized state at simulation
// time zero. Acceleration is zero because no physics step has elapsed, and
// cumulative distance starts at zero for every vehicle.
type InitialConditions struct {
	SpeedMPS         float64 `json:"speed_mps"`
	AccelerationMPS2 float64 `json:"acceleration_mps2"`
	DistanceM        float64 `json:"distance_m"`
}

// BuildConfigurationManifest creates a versioned manifest from the same
// resolved per-vehicle configs used by RunFleet.
func BuildConfigurationManifest(cfg FleetConfig) (ConfigurationManifest, error) {
	runs, err := ResolveFleetRunConfigs(cfg)
	if err != nil {
		return ConfigurationManifest{}, err
	}
	mode := cfg.FleetMode
	if mode == "" {
		mode = FleetModeHomogeneous
	}
	manifest := ConfigurationManifest{
		ManifestVersion:     1,
		RunID:               cfg.RunID,
		FleetMode:           mode,
		Seed:                cfg.Seed,
		ParameterProvenance: "FleetStream provisional experimental inputs; not verified UCLA Supermileage vehicle specifications.",
		SimulationStart:     cfg.StartTime.UTC(),
		Duration:            cfg.Duration.String(),
		PhysicsInterval:     cfg.PhysicsInterval.String(),
		TelemetryInterval:   cfg.TelemetryInterval.String(),
		Vehicles:            make([]VehicleManifest, len(runs)),
	}
	for i, run := range runs {
		manifest.Vehicles[i] = VehicleManifest{
			RunID:             run.RunID,
			VehicleID:         run.VehicleID,
			Vehicle:           run.Vehicle,
			Electrical:        run.Electrical,
			InitialConditions: InitialConditions{SpeedMPS: run.InitialSpeedMPS},
			Controller:        run.Controller,
		}
	}
	if manifest.RunID == "" {
		return ConfigurationManifest{}, fmt.Errorf("manifest run ID must not be empty")
	}
	return manifest, nil
}
