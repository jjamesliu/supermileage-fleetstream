package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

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

func TestRunRejectsUnsupportedKafkaMode(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run(context.Background(), []string{"-kafka-mode", "unknown"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "expected sync or async") {
		t.Fatalf("run() error = %v, want unsupported Kafka mode", err)
	}
}
