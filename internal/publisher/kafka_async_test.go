package publisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestValidateAsyncKafkaConfig(t *testing.T) {
	base := DefaultAsyncKafkaConfig(KafkaConfig{
		BootstrapBrokers: []string{"localhost:9092"},
		Topic:            "fleetstream.test",
		DeliveryTimeout:  time.Second,
	})
	tests := []struct {
		name string
		edit func(*AsyncKafkaConfig)
	}{
		{name: "negative linger", edit: func(cfg *AsyncKafkaConfig) { cfg.Linger = -time.Millisecond }},
		{name: "zero record buffer", edit: func(cfg *AsyncKafkaConfig) { cfg.MaxBufferedRecords = 0 }},
		{name: "zero shutdown timeout", edit: func(cfg *AsyncKafkaConfig) { cfg.ShutdownTimeout = 0 }},
		{name: "invalid broker config", edit: func(cfg *AsyncKafkaConfig) { cfg.BootstrapBrokers = nil }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := base
			test.edit(&cfg)
			if err := validateAsyncKafkaConfig(cfg); err == nil {
				t.Fatal("validateAsyncKafkaConfig() error = nil")
			}
		})
	}
	if base.Linger != 5*time.Millisecond || base.MaxBufferedRecords != 1024 || base.ShutdownTimeout != 30*time.Second {
		t.Fatalf("async defaults = %+v", base)
	}
}

func TestNewAsyncKafkaPublisherUsesValidFranzConfig(t *testing.T) {
	cfg := DefaultAsyncKafkaConfig(KafkaConfig{
		BootstrapBrokers: []string{"localhost:9092"},
		Topic:            "fleetstream.test",
		DeliveryTimeout:  time.Second,
	})
	publisher, err := NewAsyncKafkaPublisher(context.Background(), cfg)
	if err != nil {
		t.Fatalf("NewAsyncKafkaPublisher() error = %v", err)
	}
	stats, err := publisher.Shutdown(nil)
	if err != nil || stats != (DeliveryStats{}) {
		t.Fatalf("empty publisher Shutdown() = (%+v, %v)", stats, err)
	}
}

func TestAsyncKafkaPublisherSuccessfulDeliveryAndFinalStats(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	client.flushFn = func(context.Context) error {
		client.resolvePending(nil)
		return nil
	}
	for range 3 {
		if err := publisher.Submit(publisherTestEvent()); err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
	}
	stats, err := publisher.Shutdown(nil)
	if err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
	if stats != (DeliveryStats{Submitted: 3, Acknowledged: 3}) {
		t.Fatalf("final stats = %+v, want 3 acknowledged", stats)
	}
	if client.flushCalls != 1 || client.closeCalls != 1 {
		t.Fatalf("flush calls = %d, close calls = %d", client.flushCalls, client.closeCalls)
	}
}

func TestAsyncKafkaCallbackMayRunBeforeProduceReturns(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	client.produceFn = func(record *kgo.Record, promise func(*kgo.Record, error)) {
		promise(record, nil)
		if stats := publisher.Stats(); stats != (DeliveryStats{Submitted: 1, Acknowledged: 1}) {
			t.Errorf("stats from inside Produce callback = %+v", stats)
		}
	}
	if err := publisher.Submit(publisherTestEvent()); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	stats, err := publisher.Shutdown(nil)
	if err != nil || stats.Acknowledged != 1 || stats.Pending != 0 {
		t.Fatalf("Shutdown() = (%+v, %v)", stats, err)
	}
}

func TestAsyncKafkaImmediateCallbackFailureIsAccounted(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	client.produceFn = func(record *kgo.Record, promise func(*kgo.Record, error)) {
		promise(record, errors.New("immediate producer rejection"))
		if stats := publisher.Stats(); stats != (DeliveryStats{Submitted: 1, Failed: 1}) {
			t.Errorf("stats inside immediate error callback = %+v", stats)
		}
	}
	err := publisher.Submit(publisherTestEvent())
	if err == nil || !strings.Contains(err.Error(), "immediate producer rejection") {
		t.Fatalf("Submit() error = %v, want immediate producer error", err)
	}
	stats, shutdownErr := publisher.Shutdown(err)
	if shutdownErr == nil || stats != (DeliveryStats{Submitted: 1, Failed: 1}) {
		t.Fatalf("Shutdown() = (%+v, %v)", stats, shutdownErr)
	}
}

func TestAsyncKafkaPublisherBuildsCanonicalKeyedRecord(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	event := publisherTestEvent()
	client.produceFn = func(record *kgo.Record, promise func(*kgo.Record, error)) {
		if record.Topic != "fleetstream.test" {
			t.Errorf("record topic = %q", record.Topic)
		}
		if string(record.Key) != event.VehicleID {
			t.Errorf("record key = %q, want %q", record.Key, event.VehicleID)
		}
		want, _ := json.Marshal(event)
		if string(record.Value) != string(want) {
			t.Errorf("record payload differs from canonical event: %s", record.Value)
		}
		if record.Timestamp.IsZero() || record.Timestamp.Equal(event.EventTime) {
			t.Errorf("record timestamp %s did not use publication time", record.Timestamp)
		}
		promise(record, nil)
	}
	if err := publisher.Submit(event); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if _, err := publisher.Shutdown(nil); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
}

func TestAsyncKafkaFailureAccountingAndFirstError(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	if err := publisher.Submit(publisherTestEvent()); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if err := publisher.Submit(publisherTestEvent()); err != nil {
		t.Fatalf("second Submit() error = %v", err)
	}
	client.resolvePending(errors.New("first broker rejection"))
	client.resolvePending(errors.New("second broker rejection"))
	if err := publisher.Context().Err(); !errors.Is(err, context.Canceled) {
		t.Errorf("publisher context error = %v, want cancellation", err)
	}
	first := publisher.Err()
	if first == nil || !strings.Contains(first.Error(), "first broker rejection") || !strings.Contains(first.Error(), "sha256:test-event") || !strings.Contains(first.Error(), "fleetstream.test") {
		t.Fatalf("first delivery error = %v", first)
	}
	stats, err := publisher.Shutdown(context.Canceled)
	if err == nil || !strings.Contains(err.Error(), "first broker rejection") {
		t.Errorf("Shutdown error = %v, want original delivery error", err)
	}
	if stats != (DeliveryStats{Submitted: 2, Failed: 2}) {
		t.Errorf("final stats = %+v, want 2 failed", stats)
	}
	if err := publisher.Submit(publisherTestEvent()); err == nil {
		t.Error("Submit after failure/shutdown succeeded")
	}
	if got := publisher.Stats().Submitted; got != 2 {
		t.Errorf("submitted after rejected call = %d, want 2", got)
	}
}

func TestAsyncKafkaConcurrentCallbackAccounting(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	client.produceFn = func(record *kgo.Record, promise func(*kgo.Record, error)) {
		promise(record, nil)
	}
	const records = 128
	var submits sync.WaitGroup
	for range records {
		submits.Add(1)
		go func() {
			defer submits.Done()
			if err := publisher.Submit(publisherTestEvent()); err != nil {
				t.Errorf("Submit() error = %v", err)
			}
		}()
	}
	submits.Wait()
	stats, err := publisher.Shutdown(nil)
	if err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
	if stats != (DeliveryStats{Submitted: records, Acknowledged: records}) {
		t.Fatalf("final stats = %+v, want %d acknowledged", stats, records)
	}
}

func TestAsyncKafkaSerializationFailureIsNotSubmitted(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	event := publisherTestEvent()
	event.EventTime = time.Date(10000, time.January, 1, 0, 0, 0, 0, time.UTC)
	if err := publisher.Submit(event); err == nil || !strings.Contains(err.Error(), "serialize") {
		t.Fatalf("Submit() error = %v, want serialization error", err)
	}
	if stats := publisher.Stats(); stats != (DeliveryStats{}) {
		t.Errorf("serialization failure changed delivery stats: %+v", stats)
	}
	_, _ = publisher.Shutdown(nil)
}

func TestAsyncKafkaSubmissionAfterShutdownIsRejected(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	client.flushFn = func(context.Context) error { return nil }
	if _, err := publisher.Shutdown(nil); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}
	if err := publisher.Submit(publisherTestEvent()); err == nil {
		t.Fatal("Submit() after shutdown succeeded")
	}
	if stats := publisher.Stats(); stats.Submitted != 0 {
		t.Errorf("submitted count after rejected call = %d", stats.Submitted)
	}
	publisher.Close()
	if client.closeCalls != 1 {
		t.Errorf("close calls after idempotent Close = %d, want 1", client.closeCalls)
	}
}

func TestAsyncKafkaFlushTimeoutHasBoundedCleanup(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	publisher.shutdownTimeout = 20 * time.Millisecond
	if err := publisher.Submit(publisherTestEvent()); err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	client.flushFn = func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}
	client.abortFn = func(context.Context) error {
		client.resolvePending(errors.New("record aborted during cleanup"))
		return nil
	}
	started := time.Now()
	stats, err := publisher.Shutdown(nil)
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown() error = %v, want bounded flush deadline", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Errorf("bounded cleanup took %s", elapsed)
	}
	if stats != (DeliveryStats{Submitted: 1, Failed: 1}) {
		t.Errorf("final stats = %+v", stats)
	}
}

func TestAsyncKafkaConcurrentShutdownAndSubmissions(t *testing.T) {
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(context.Background(), client)
	client.produceFn = func(record *kgo.Record, promise func(*kgo.Record, error)) {
		promise(record, nil)
	}
	var workers sync.WaitGroup
	for i := range 8 {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			for j := range 20 {
				event := publisherTestEvent()
				event.EventID = fmt.Sprintf("event-%d-%d", i, j)
				_ = publisher.Submit(event)
			}
		}(i)
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		_, _ = publisher.Shutdown(nil)
	}()
	workers.Wait()
	select {
	case <-shutdownDone:
	case <-time.After(time.Second):
		t.Fatal("concurrent shutdown did not complete")
	}
	stats := publisher.Stats()
	if stats.Pending != 0 || stats.Submitted != stats.Acknowledged+stats.Failed {
		t.Errorf("inconsistent final stats: %+v", stats)
	}
}

func TestAsyncKafkaParentCancellationPropagates(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	client := &fakeAsyncKafkaClient{}
	publisher := newTestAsyncPublisher(parent, client)
	cancel()
	if err := publisher.Context().Err(); !errors.Is(err, context.Canceled) {
		t.Fatalf("publisher context error = %v, want cancellation", err)
	}
	if err := publisher.Submit(publisherTestEvent()); err == nil {
		t.Fatal("Submit() after parent cancellation succeeded")
	}
	_, err := publisher.Shutdown(context.Canceled)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Shutdown() error = %v, want context cancellation", err)
	}
}

func newTestAsyncPublisher(parent context.Context, client *fakeAsyncKafkaClient) *AsyncKafkaPublisher {
	cfg := DefaultAsyncKafkaConfig(KafkaConfig{Topic: "fleetstream.test"})
	cfg.ShutdownTimeout = time.Second
	return newAsyncKafkaPublisher(parent, cfg, client)
}

type pendingFakeRecord struct {
	record  *kgo.Record
	promise func(*kgo.Record, error)
}

type fakeAsyncKafkaClient struct {
	mu sync.Mutex

	produceFn func(*kgo.Record, func(*kgo.Record, error))
	flushFn   func(context.Context) error
	abortFn   func(context.Context) error
	pending   []pendingFakeRecord

	flushCalls int
	closeCalls int
}

func (c *fakeAsyncKafkaClient) Ping(context.Context) error { return nil }

func (c *fakeAsyncKafkaClient) Produce(_ context.Context, record *kgo.Record, promise func(*kgo.Record, error)) {
	if c.produceFn != nil {
		c.produceFn(record, promise)
		return
	}
	c.mu.Lock()
	c.pending = append(c.pending, pendingFakeRecord{record: record, promise: promise})
	c.mu.Unlock()
}

func (c *fakeAsyncKafkaClient) Flush(ctx context.Context) error {
	c.mu.Lock()
	c.flushCalls++
	fn := c.flushFn
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	c.resolvePending(nil)
	return nil
}

func (c *fakeAsyncKafkaClient) AbortBufferedRecords(ctx context.Context) error {
	c.mu.Lock()
	fn := c.abortFn
	c.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	c.resolvePending(errors.New("fake record aborted"))
	return nil
}

func (c *fakeAsyncKafkaClient) Close() {
	c.mu.Lock()
	c.closeCalls++
	c.mu.Unlock()
	c.resolvePending(errors.New("fake client closed"))
}

func (c *fakeAsyncKafkaClient) resolvePending(err error) {
	c.mu.Lock()
	pending := c.pending
	c.pending = nil
	c.mu.Unlock()
	for _, item := range pending {
		item.promise(item.record, err)
	}
}
