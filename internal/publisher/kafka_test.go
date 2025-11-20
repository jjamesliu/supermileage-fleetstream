package publisher

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"fleetstream/internal/telemetry"
)

func TestBuildRecordUsesVehicleKeyAndCanonicalPayload(t *testing.T) {
	event := publisherTestEvent()
	record, err := buildRecord("fleetstream.test", event)
	if err != nil {
		t.Fatalf("buildRecord() error = %v", err)
	}
	if record.Topic != "fleetstream.test" {
		t.Errorf("topic = %q, want fleetstream.test", record.Topic)
	}
	if string(record.Key) != event.VehicleID {
		t.Errorf("key = %q, want vehicle ID %q", record.Key, event.VehicleID)
	}
	wantPayload, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if string(record.Value) != string(wantPayload) {
		t.Fatalf("payload = %s, want canonical JSON %s", record.Value, wantPayload)
	}
	var decoded map[string]json.RawMessage
	if err := json.Unmarshal(record.Value, &decoded); err != nil {
		t.Fatalf("record value is not JSON: %v", err)
	}
	if len(decoded) != 15 {
		t.Errorf("canonical payload has %d fields, want 15", len(decoded))
	}
	if string(decoded["motor_temp_c"]) != "null" {
		t.Errorf("motor_temp_c = %s, want null", decoded["motor_temp_c"])
	}
	if record.Timestamp.IsZero() || record.Timestamp.Equal(event.EventTime) {
		t.Errorf("Kafka timestamp %s should be set independently of synthetic event_time %s", record.Timestamp, event.EventTime)
	}
}

func TestNewKafkaPublisherRejectsInvalidConfiguration(t *testing.T) {
	valid := KafkaConfig{
		BootstrapBrokers: []string{"localhost:9092"},
		Topic:            "fleetstream.test",
		DeliveryTimeout:  time.Second,
	}
	tests := []struct {
		name string
		edit func(*KafkaConfig)
	}{
		{name: "no brokers", edit: func(cfg *KafkaConfig) { cfg.BootstrapBrokers = nil }},
		{name: "empty broker", edit: func(cfg *KafkaConfig) { cfg.BootstrapBrokers = []string{""} }},
		{name: "bad broker address", edit: func(cfg *KafkaConfig) { cfg.BootstrapBrokers = []string{"localhost"} }},
		{name: "bad broker port", edit: func(cfg *KafkaConfig) { cfg.BootstrapBrokers = []string{"localhost:abc"} }},
		{name: "empty topic", edit: func(cfg *KafkaConfig) { cfg.Topic = " " }},
		{name: "topic whitespace", edit: func(cfg *KafkaConfig) { cfg.Topic = "bad topic" }},
		{name: "subsecond timeout", edit: func(cfg *KafkaConfig) { cfg.DeliveryTimeout = 500 * time.Millisecond }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := valid
			test.edit(&cfg)
			if client, err := NewKafkaPublisher(cfg); err == nil {
				client.Close()
				t.Fatal("NewKafkaPublisher() error = nil, want validation error")
			}
		})
	}
}

func TestBuildRecordReturnsJSONSerializationError(t *testing.T) {
	event := publisherTestEvent()
	event.EventTime = time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC)
	if _, err := buildRecord("fleetstream.test", event); err == nil {
		t.Fatal("buildRecord() error = nil, want invalid timestamp serialization error")
	}
}

func TestKafkaPublisherCanceledContextAndLifecycle(t *testing.T) {
	client, err := NewKafkaPublisher(KafkaConfig{
		BootstrapBrokers: []string{"127.0.0.1:1"},
		Topic:            "fleetstream.test",
		DeliveryTimeout:  time.Second,
	})
	if err != nil {
		t.Fatalf("NewKafkaPublisher() error = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = client.Publish(ctx, publisherTestEvent())
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Errorf("Publish(canceled context) error = %v, want context.Canceled", err)
	} else if !strings.Contains(err.Error(), "publish telemetry event") {
		t.Errorf("Publish error lacks event context: %v", err)
	}

	client.Close()
	client.Close() // Close is deliberately idempotent.
	if err := client.Publish(context.Background(), publisherTestEvent()); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Errorf("Publish after Close() error = %v, want closed publisher error", err)
	}
}

func TestKafkaPublisherUnavailableBrokerRespectsDeadline(t *testing.T) {
	client, err := NewKafkaPublisher(KafkaConfig{
		BootstrapBrokers: []string{"127.0.0.1:1"},
		Topic:            "fleetstream.test",
		DeliveryTimeout:  time.Second,
	})
	if err != nil {
		t.Fatalf("NewKafkaPublisher() error = %v", err)
	}
	defer client.Close()

	started := time.Now()
	err = client.Publish(context.Background(), publisherTestEvent())
	if err == nil {
		t.Fatal("Publish() against unavailable broker succeeded")
	}
	if elapsed := time.Since(started); elapsed > 4*time.Second {
		t.Errorf("unavailable broker publish took %s, expected bounded failure", elapsed)
	}
}

func publisherTestEvent() telemetry.TelemetryEvent {
	speed := 0.0
	return telemetry.TelemetryEvent{
		SchemaVersion:    1,
		EventID:          "sha256:test-event",
		VehicleID:        "vehicle-1",
		RunID:            "run-1",
		SequenceNumber:   0,
		EventTime:        time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC),
		Source:           telemetry.SourceSynthetic,
		SpeedMPS:         &speed,
		AccelerationMPS2: &speed,
		MotorRPM:         &speed,
		VoltageV:         &speed,
		CurrentA:         &speed,
		PowerW:           &speed,
		MotorTempC:       nil,
		DistanceM:        &speed,
	}
}
