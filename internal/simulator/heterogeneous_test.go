package simulator

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"fleetstream/internal/telemetry"
)

func TestHeterogeneousFleetConfigurationsAreSeededAndIdentityStable(t *testing.T) {
	cfg := testFleetConfig(12, 5*time.Second)
	cfg.FleetMode = FleetModeHeterogeneous
	cfg.Seed = 8128
	firstConfigs, err := ResolveFleetRunConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	secondConfigs, err := ResolveFleetRunConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(firstConfigs, secondConfigs) {
		t.Fatal("same seed and vehicle identities produced different configurations")
	}
	for i := range firstConfigs {
		for j := 0; j < i; j++ {
			if reflect.DeepEqual(firstConfigs[j], firstConfigs[i]) {
				t.Errorf("vehicle configurations %q and %q are identical", firstConfigs[j].VehicleID, firstConfigs[i].VehicleID)
			}
		}
	}

	changedSeed := cfg
	changedSeed.Seed++
	thirdConfigs, err := ResolveFleetRunConfigs(changedSeed)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(firstConfigs, thirdConfigs) {
		t.Fatal("different seed produced identical fleet configurations")
	}
}

func TestHeterogeneousParametersStayWithinProvisionalRanges(t *testing.T) {
	cfg := testFleetConfig(100, time.Second)
	cfg.FleetMode = FleetModeHeterogeneous
	cfg.Seed = 42
	runs, err := ResolveFleetRunConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, run := range runs {
		checkRange(t, run.VehicleID+" mass", run.Vehicle.MassKg, 120, 150)
		checkRange(t, run.VehicleID+" motor power", run.Vehicle.MaxMotorPowerW, 1000, 1400)
		checkRange(t, run.VehicleID+" rolling resistance", run.Vehicle.RollingResistance, 0.005, 0.012)
		checkRange(t, run.VehicleID+" drag", run.Vehicle.DragConstant, 0.09, 0.14)
		checkRange(t, run.VehicleID+" drivetrain efficiency", run.Vehicle.DrivetrainEfficiency, 0.80, 0.95)
		checkRange(t, run.VehicleID+" wheel radius", run.Electrical.WheelRadiusM, 0.22, 0.28)
		checkRange(t, run.VehicleID+" gear ratio", run.Electrical.GearRatio, 2.5, 3.5)
		checkRange(t, run.VehicleID+" initial speed", run.InitialSpeedMPS, 0, 4)
		checkRange(t, run.VehicleID+" target speed", run.Controller.TargetSpeedMPS, 6, 10)
		if run.Vehicle.MaxDriveForceN != DefaultVehicleConfig().MaxDriveForceN ||
			run.Vehicle.MaxBrakeForceN != DefaultVehicleConfig().MaxBrakeForceN ||
			run.Electrical.MotorEfficiency != DefaultElectricalConfig().MotorEfficiency ||
			run.Controller.ProportionalGain != DefaultCruiseController().ProportionalGain {
			t.Errorf("%s changed a parameter outside the experimental ranges", run.VehicleID)
		}
	}
}

func TestHeterogeneousFleetTelemetryIsReproducibleAndVaried(t *testing.T) {
	cfg := testFleetConfig(8, 5*time.Second)
	cfg.FleetMode = FleetModeHeterogeneous
	cfg.Seed = 2026
	first := groupFleetEvents(collectFleetEvents(t, context.Background(), cfg))
	second := groupFleetEvents(collectFleetEvents(t, context.Background(), cfg))
	if len(first) != cfg.VehicleCount || len(second) != cfg.VehicleCount {
		t.Fatalf("vehicle groups = %d/%d, want %d", len(first), len(second), cfg.VehicleCount)
	}
	profiles := make(map[string]struct{})
	for vehicleID, events := range first {
		if len(events) != 5 {
			t.Fatalf("%s event count = %d, want 5", vehicleID, len(events))
		}
		var profile bytes.Buffer
		for i, event := range events {
			if event.SequenceNumber != uint64(i) {
				t.Errorf("%s sequence[%d] = %d, want %d", vehicleID, i, event.SequenceNumber, i)
			}
			wantID, err := telemetry.DeterministicEventID(vehicleID, cfg.RunID, uint64(i))
			if err != nil {
				t.Fatal(err)
			}
			if event.EventID != wantID {
				t.Errorf("%s sequence %d ID = %q, want %q", vehicleID, i, event.EventID, wantID)
			}
			data, _ := json.Marshal(event)
			if !bytes.Equal(data, mustMarshal(t, second[vehicleID][i])) {
				t.Errorf("%s event %d changed between same-seed executions", vehicleID, i)
			}
			profile.WriteString(string(mustMarshal(t, []float64{*event.SpeedMPS, *event.AccelerationMPS2, *event.MotorRPM, *event.PowerW, *event.DistanceM})))
		}
		profiles[profile.String()] = struct{}{}
	}
	if len(profiles) < 2 {
		t.Fatal("heterogeneous fleet produced identical dynamics for every vehicle")
	}
}

func TestHomogeneousFleetResolvesExistingSharedParameters(t *testing.T) {
	cfg := testFleetConfig(4, 3*time.Second)
	runs, err := ResolveFleetRunConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i, run := range runs {
		if run.Vehicle != cfg.Vehicle || run.Electrical != cfg.Electrical ||
			run.Controller != cfg.Controller || run.InitialSpeedMPS != cfg.InitialSpeedMPS {
			t.Errorf("homogeneous vehicle %d differs from shared configuration", i)
		}
	}
}

func TestConfigurationManifestDescribesResolvedFleet(t *testing.T) {
	cfg := testFleetConfig(3, 7*time.Second)
	cfg.FleetMode = FleetModeHeterogeneous
	cfg.Seed = 991
	manifest, err := BuildConfigurationManifest(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.ManifestVersion != 1 || manifest.RunID != cfg.RunID || manifest.FleetMode != FleetModeHeterogeneous || manifest.Seed != cfg.Seed {
		t.Fatalf("manifest metadata = %+v", manifest)
	}
	if manifest.ParameterProvenance == "" {
		t.Fatal("manifest does not describe provisional parameter provenance")
	}
	if manifest.Duration != "7s" || manifest.PhysicsInterval != cfg.PhysicsInterval.String() || manifest.TelemetryInterval != cfg.TelemetryInterval.String() {
		t.Fatalf("manifest timing fields do not match config: %+v", manifest)
	}
	runs, err := ResolveFleetRunConfigs(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Vehicles) != len(runs) {
		t.Fatalf("manifest vehicles = %d, want %d", len(manifest.Vehicles), len(runs))
	}
	for i, vehicle := range manifest.Vehicles {
		if vehicle.RunID != runs[i].RunID || vehicle.VehicleID != runs[i].VehicleID ||
			vehicle.Vehicle != runs[i].Vehicle || vehicle.Electrical != runs[i].Electrical ||
			vehicle.InitialConditions.SpeedMPS != runs[i].InitialSpeedMPS || vehicle.InitialConditions.AccelerationMPS2 != 0 ||
			vehicle.InitialConditions.DistanceM != 0 || vehicle.Controller != runs[i].Controller {
			t.Errorf("manifest vehicle %d does not match resolved run config", i)
		}
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var decoded ConfigurationManifest
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(manifest, decoded) {
		t.Fatal("manifest JSON round trip changed values")
	}
}

func checkRange(t *testing.T, name string, value, minimum, maximum float64) {
	t.Helper()
	if value < minimum || value > maximum {
		t.Errorf("%s = %v, want range [%v, %v]", name, value, minimum, maximum)
	}
}

func mustMarshal(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
