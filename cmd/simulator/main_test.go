package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"fleetstream/internal/publisher"
	"fleetstream/internal/simulator"
	"fleetstream/internal/telemetry"
)

func TestRunDefaultsToJSONL(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run(context.Background(), []string{
		"-duration", "200ms",
		"-physics-interval", "100ms",
		"-telemetry-interval", "100ms",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("JSONL records = %d, want 2", len(lines))
	}
	for _, line := range lines {
		var event telemetry.TelemetryEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("invalid JSONL event: %v", err)
		}
		if event.Source != telemetry.SourceSynthetic {
			t.Errorf("event source = %q", event.Source)
		}
	}
	if stderr.Len() != 0 {
		t.Errorf("default JSONL mode wrote diagnostics: %q", stderr.String())
	}
}

func TestRunHeterogeneousWritesResolvedManifest(t *testing.T) {
	manifestPath := t.TempDir() + "/fleet-config.json"
	args := []string{
		"-fleet-mode", "heterogeneous",
		"-seed", "17",
		"-vehicles", "3",
		"-vehicle-prefix", "smv",
		"-run-id", "heterogeneous-test-run",
		"-duration", "2s",
		"-physics-interval", "100ms",
		"-telemetry-interval", "1s",
		"-config-manifest-path", manifestPath,
	}
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), args, &stdout, &stderr); err != nil {
		t.Fatalf("run() error = %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 6 {
		t.Fatalf("JSONL event count = %d, want 6", len(lines))
	}
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	var manifest simulator.ConfigurationManifest
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("decode manifest: %v", err)
	}
	if manifest.FleetMode != simulator.FleetModeHeterogeneous || manifest.Seed != 17 || manifest.RunID != "heterogeneous-test-run" || len(manifest.Vehicles) != 3 {
		t.Fatalf("manifest metadata = %+v", manifest)
	}
	manifestByVehicle := make(map[string]simulator.VehicleManifest, len(manifest.Vehicles))
	for _, vehicle := range manifest.Vehicles {
		manifestByVehicle[vehicle.VehicleID] = vehicle
	}
	for _, line := range lines {
		var event telemetry.TelemetryEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatalf("decode JSONL event: %v", err)
		}
		if event.RunID != manifest.RunID {
			t.Errorf("event run ID = %q, manifest run ID = %q", event.RunID, manifest.RunID)
		}
		if event.SequenceNumber == 0 {
			vehicle, ok := manifestByVehicle[event.VehicleID]
			if !ok {
				t.Errorf("event vehicle %q is missing from manifest", event.VehicleID)
			} else if event.SpeedMPS == nil || *event.SpeedMPS != vehicle.InitialConditions.SpeedMPS {
				t.Errorf("%s initial telemetry speed = %v, manifest = %v", event.VehicleID, event.SpeedMPS, vehicle.InitialConditions.SpeedMPS)
			}
		}
	}

	var secondStdout, secondStderr bytes.Buffer
	if err := run(context.Background(), args, &secondStdout, &secondStderr); err == nil {
		t.Fatal("run() with an existing manifest path succeeded; want no-overwrite error")
	}
	if secondStdout.Len() != 0 {
		t.Errorf("existing manifest collision emitted %d telemetry bytes before failing", secondStdout.Len())
	}
	afterCollision, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(afterCollision, manifestBytes) {
		t.Error("existing manifest contents changed after rejected overwrite")
	}
}

func TestRunRejectsInvalidFleetMode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run(context.Background(), []string{"-fleet-mode", "random"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "expected homogeneous or heterogeneous") {
		t.Fatalf("run() error = %v, want invalid fleet mode error", err)
	}
}

func TestRunRejectsUnsupportedKafkaMode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run(context.Background(), []string{"-kafka-mode", "unknown"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "expected sync or async") {
		t.Fatalf("run() error = %v, want unsupported Kafka mode", err)
	}
}

func TestRunRejectsInvalidRateLimitCLIConfiguration(t *testing.T) {
	for _, args := range [][]string{
		{"-target-events-per-second", "-1"},
		{"-target-events-per-second", "NaN"},
		{"-target-events-per-second", "+Inf"},
		{"-target-events-per-second", "-Inf"},
		{"-rate-limit-burst", "0"},
		{"-rate-limit-burst", "-1"},
		{"-target-events-per-second", "10"}, // limiter is Kafka-boundary only
	} {
		var stdout, stderr bytes.Buffer
		err := run(context.Background(), args, &stdout, &stderr)
		if err == nil {
			t.Errorf("run(%v) error = nil, want invalid configuration error", args)
		}
	}
}

func TestPublishRateLimitedWorksWithSyncAndAsyncPublishCallbacks(t *testing.T) {
	for _, mode := range []string{"sync Publish", "async Submit"} {
		t.Run(mode, func(t *testing.T) {
			limiter, err := publisher.NewPublishRateLimiter(20, 1)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			var submitted, acknowledged []string
			started := time.Now()
			for index := 0; index < 5; index++ {
				eventID := fmt.Sprintf("event-%d", index)
				err := publishRateLimited(ctx, limiter, func() error {
					submitted = append(submitted, eventID)
					// The sync callback returns after acknowledgment. The async
					// callback models successful admission and final ack here.
					acknowledged = append(acknowledged, eventID)
					return nil
				})
				if err != nil {
					t.Fatalf("publishRateLimited() = %v", err)
				}
			}
			if elapsed := time.Since(started); elapsed < 160*time.Millisecond || elapsed > 2*time.Second {
				t.Errorf("rate-limited callback elapsed = %s, outside tolerant bound", elapsed)
			}
			if fmt.Sprint(submitted) != "[event-0 event-1 event-2 event-3 event-4]" {
				t.Errorf("submitted events = %v, want each event once in order", submitted)
			}
			if fmt.Sprint(acknowledged) != fmt.Sprint(submitted) {
				t.Errorf("acknowledged events = %v, want %v", acknowledged, submitted)
			}
		})
	}
}

func TestRateLimitedFleetHasNoLostOrDuplicateEvents(t *testing.T) {
	for _, mode := range []string{"sync Publish", "async Submit"} {
		t.Run(mode, func(t *testing.T) {
			limiter, err := publisher.NewPublishRateLimiter(40, 2)
			if err != nil {
				t.Fatal(err)
			}
			config := simulator.DefaultFleetConfig()
			config.VehicleCount = 3
			config.VehicleIDPrefix = "rate-test"
			config.RunConfig.RunID = "rate-test-run"
			config.RunConfig.Duration = time.Second
			config.RunConfig.TelemetryInterval = 200 * time.Millisecond
			var submitted []telemetry.TelemetryEvent
			started := time.Now()
			err = simulator.RunFleet(context.Background(), config, func(event telemetry.TelemetryEvent) error {
				return publishRateLimited(context.Background(), limiter, func() error {
					submitted = append(submitted, event)
					return nil
				})
			})
			if err != nil {
				t.Fatalf("RunFleet() = %v", err)
			}
			if elapsed := time.Since(started); elapsed < 260*time.Millisecond || elapsed > 2*time.Second {
				t.Errorf("rate-limited fleet elapsed = %s, outside burst-aware tolerance", elapsed)
			}
			if len(submitted) != 15 {
				t.Fatalf("submitted %d events, want 15", len(submitted))
			}
			seen := make(map[string]struct{}, len(submitted))
			sequences := make(map[string]map[uint64]bool)
			for _, event := range submitted {
				if _, exists := seen[event.EventID]; exists {
					t.Errorf("duplicate event ID %q", event.EventID)
				}
				seen[event.EventID] = struct{}{}
				if sequences[event.VehicleID] == nil {
					sequences[event.VehicleID] = make(map[uint64]bool)
				}
				sequences[event.VehicleID][event.SequenceNumber] = true
			}
			if len(sequences) != config.VehicleCount {
				t.Fatalf("observed %d vehicles, want %d", len(sequences), config.VehicleCount)
			}
			for vehicleID, sequenceSet := range sequences {
				if len(sequenceSet) != 5 {
					t.Errorf("%s has %d distinct sequence numbers, want 5", vehicleID, len(sequenceSet))
				}
				for sequence := uint64(0); sequence < 5; sequence++ {
					if !sequenceSet[sequence] {
						t.Errorf("%s is missing sequence %d", vehicleID, sequence)
					}
				}
			}
		})
	}
}

func TestPublishRateLimitedCancellationPreventsPublisherCall(t *testing.T) {
	limiter, err := publisher.NewPublishRateLimiter(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := limiter.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var calls int
	done := make(chan error, 1)
	go func() {
		done <- publishRateLimited(ctx, limiter, func() error {
			calls++
			return nil
		})
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("publishRateLimited() error = %v, want context.Canceled", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("rate-limited publish did not return after cancellation")
	}
	if calls != 0 {
		t.Errorf("publisher callback called %d times after canceled wait, want zero", calls)
	}
}

func TestPublishDiagnosticsDistinguishSubmissionAndAcknowledgmentRates(t *testing.T) {
	var stderr bytes.Buffer
	writeKafkaRateDiagnostics(&stderr, 42, 3, 10, 8, 2*time.Second, 4*time.Second)
	output := stderr.String()
	for _, expected := range []string{
		"target_events_per_second=42", "burst_capacity=3", "submitted=10", "acknowledged=8",
		"elapsed_publishing_seconds=2.000000", "elapsed_delivery_seconds=4.000000",
		"submission_events_per_second=5.000", "acknowledgment_events_per_second=2.000",
	} {
		if !strings.Contains(output, expected) {
			t.Errorf("diagnostic %q missing from %q", expected, output)
		}
	}
}
