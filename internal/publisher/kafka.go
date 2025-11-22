// Package publisher adapts canonical telemetry events to Kafka records.
package publisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"fleetstream/internal/telemetry"

	"github.com/twmb/franz-go/pkg/kgo"
)

const maxBufferedRecords = 1024

// KafkaConfig controls one shared synchronous producer.
type KafkaConfig struct {
	BootstrapBrokers []string
	Topic            string
	DeliveryTimeout  time.Duration
}

// KafkaPublisher publishes one canonical event and waits for its Kafka ack.
// It is intended to be shared by the serial RunFleet output callback.
type KafkaPublisher struct {
	client  *kgo.Client
	topic   string
	timeout time.Duration

	mu     sync.RWMutex
	closed bool
}

// NewKafkaPublisher validates configuration and creates a single franz-go
// client. franz-go enables idempotent writes by default; requiring all ISR
// acknowledgments is also required for that producer mode.
func NewKafkaPublisher(cfg KafkaConfig) (*KafkaPublisher, error) {
	client, err := newKafkaClient(cfg, maxBufferedRecords, 0)
	if err != nil {
		return nil, err
	}
	return &KafkaPublisher{client: client, topic: cfg.Topic, timeout: cfg.DeliveryTimeout}, nil
}

func validateKafkaConfig(cfg KafkaConfig) ([]string, error) {
	if len(cfg.BootstrapBrokers) == 0 {
		return nil, errors.New("at least one Kafka bootstrap broker is required")
	}
	brokers := make([]string, 0, len(cfg.BootstrapBrokers))
	for _, broker := range cfg.BootstrapBrokers {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return nil, errors.New("Kafka bootstrap brokers must not be empty")
		}
		host, port, err := net.SplitHostPort(broker)
		if err != nil {
			return nil, fmt.Errorf("invalid Kafka bootstrap broker %q: %w", broker, err)
		}
		portNumber, err := strconv.Atoi(port)
		if host == "" || strings.ContainsAny(host, " \t\r\n") || err != nil || portNumber < 1 || portNumber > 65535 {
			return nil, fmt.Errorf("invalid Kafka bootstrap broker %q: expected host and port 1-65535", broker)
		}
		brokers = append(brokers, broker)
	}
	if strings.TrimSpace(cfg.Topic) == "" || strings.ContainsAny(cfg.Topic, " \t\r\n") {
		return nil, errors.New("Kafka topic must be nonempty and contain no whitespace")
	}
	if cfg.DeliveryTimeout < time.Second {
		return nil, errors.New("Kafka delivery timeout must be at least one second")
	}
	return brokers, nil
}

func newKafkaClient(cfg KafkaConfig, bufferedRecords int, linger time.Duration) (*kgo.Client, error) {
	brokers, err := validateKafkaConfig(cfg)
	if err != nil {
		return nil, err
	}
	if bufferedRecords <= 0 {
		return nil, errors.New("Kafka maximum buffered records must be positive")
	}
	if linger < 0 {
		return nil, errors.New("Kafka producer linger must not be negative")
	}
	opts := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.MaxBufferedRecords(bufferedRecords),
		kgo.RecordDeliveryTimeout(cfg.DeliveryTimeout),
		kgo.ProducerLinger(linger),
	}
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka producer: %w", err)
	}
	return client, nil
}

// CheckReady verifies that a broker can be reached before fleet generation
// begins. The caller supplies a deadline so readiness checking is bounded.
func (p *KafkaPublisher) CheckReady(ctx context.Context) error {
	if ctx == nil {
		return errors.New("Kafka readiness context must not be nil")
	}
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return errors.New("Kafka publisher is closed")
	}
	if err := p.client.Ping(ctx); err != nil {
		return fmt.Errorf("check Kafka readiness: %w", err)
	}
	return nil
}

// Publish serializes the complete event and waits for Kafka's acknowledgment.
// Its record timestamp is local publication time; event_time remains in JSON.
func (p *KafkaPublisher) Publish(ctx context.Context, event telemetry.TelemetryEvent) error {
	if ctx == nil {
		return errors.New("Kafka publish context must not be nil")
	}
	record, err := buildRecord(p.topic, event)
	if err != nil {
		return fmt.Errorf("serialize telemetry event %q: %w", event.EventID, err)
	}
	produceCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return errors.New("Kafka publisher is closed")
	}
	if err := p.client.ProduceSync(produceCtx, record).FirstErr(); err != nil {
		return fmt.Errorf("publish telemetry event %q to topic %q: %w", event.EventID, p.topic, err)
	}
	return nil
}

// Close releases the shared Kafka client. It is safe to call more than once.
func (p *KafkaPublisher) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return
	}
	p.closed = true
	p.client.Close()
}

func buildRecord(topic string, event telemetry.TelemetryEvent) (*kgo.Record, error) {
	value, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{
		Topic:     topic,
		Key:       []byte(event.VehicleID),
		Value:     value,
		Timestamp: time.Now(),
	}, nil
}
