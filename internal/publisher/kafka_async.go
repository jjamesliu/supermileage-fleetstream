package publisher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"fleetstream/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	defaultAsyncLinger       = 5 * time.Millisecond
	defaultAsyncShutdownTime = 30 * time.Second
)

// AsyncKafkaConfig adds franz-go batching and bounded lifecycle settings to
// the shared broker/topic/delivery configuration.
type AsyncKafkaConfig struct {
	KafkaConfig
	Linger             time.Duration
	MaxBufferedRecords int
	ShutdownTimeout    time.Duration
}

// DefaultAsyncKafkaConfig fills the initial asynchronous producer defaults.
func DefaultAsyncKafkaConfig(kafka KafkaConfig) AsyncKafkaConfig {
	return AsyncKafkaConfig{
		KafkaConfig:        kafka,
		Linger:             defaultAsyncLinger,
		MaxBufferedRecords: maxBufferedRecords,
		ShutdownTimeout:    defaultAsyncShutdownTime,
	}
}

// DeliveryStats summarizes records handed to franz-go and their delivery
// callback outcomes. Intermediate Stats calls load independent atomic
// counters and are therefore approximate; Shutdown returns a final snapshot.
type DeliveryStats struct {
	Submitted    uint64
	Acknowledged uint64
	Failed       uint64
	Pending      uint64
}

type asyncKafkaClient interface {
	Ping(context.Context) error
	Produce(context.Context, *kgo.Record, func(*kgo.Record, error))
	Flush(context.Context) error
	AbortBufferedRecords(context.Context) error
	Close()
}

// AsyncKafkaPublisher is a single shared franz-go producer. Submit is called
// by the existing serial fleet callback; franz-go owns batching and callback
// dispatch. No goroutine or per-record context is created per event.
type AsyncKafkaPublisher struct {
	client          asyncKafkaClient
	topic           string
	shutdownTimeout time.Duration

	parent context.Context
	ctx    context.Context
	cancel context.CancelFunc

	stateMu          sync.Mutex
	accepting        bool
	activeSubmitters int
	stateChanged     chan struct{}

	submitted    atomic.Uint64
	acknowledged atomic.Uint64
	failed       atomic.Uint64
	callbacks    sync.WaitGroup

	errOnce  sync.Once
	errMu    sync.RWMutex
	firstErr error

	shutdownMu sync.Mutex
	shutdown   bool
	finalStats DeliveryStats
	finalErr   error
}

// NewAsyncKafkaPublisher constructs one producer and derives a context that
// is canceled by either the caller or the first terminal delivery error.
func NewAsyncKafkaPublisher(parent context.Context, cfg AsyncKafkaConfig) (*AsyncKafkaPublisher, error) {
	if parent == nil {
		return nil, errors.New("async Kafka parent context must not be nil")
	}
	if err := validateAsyncKafkaConfig(cfg); err != nil {
		return nil, err
	}
	client, err := newKafkaClient(cfg.KafkaConfig, cfg.MaxBufferedRecords, cfg.Linger)
	if err != nil {
		return nil, err
	}
	return newAsyncKafkaPublisher(parent, cfg, client), nil
}

func validateAsyncKafkaConfig(cfg AsyncKafkaConfig) error {
	if _, err := validateKafkaConfig(cfg.KafkaConfig); err != nil {
		return err
	}
	if cfg.Linger < 0 {
		return errors.New("Kafka producer linger must not be negative")
	}
	if cfg.MaxBufferedRecords <= 0 {
		return errors.New("Kafka maximum buffered records must be positive")
	}
	if cfg.ShutdownTimeout <= 0 {
		return errors.New("Kafka shutdown timeout must be positive")
	}
	return nil
}

func newAsyncKafkaPublisher(parent context.Context, cfg AsyncKafkaConfig, client asyncKafkaClient) *AsyncKafkaPublisher {
	ctx, cancel := context.WithCancel(parent)
	return &AsyncKafkaPublisher{
		client:          client,
		topic:           cfg.Topic,
		shutdownTimeout: cfg.ShutdownTimeout,
		parent:          parent,
		ctx:             ctx,
		cancel:          cancel,
		accepting:       true,
		stateChanged:    make(chan struct{}),
	}
}

// Context returns the fleet execution context. An asynchronous delivery
// failure cancels it, allowing RunFleet to stop generating new events.
func (p *AsyncKafkaPublisher) Context() context.Context { return p.ctx }

// CheckReady verifies broker connectivity before generation begins. Callers
// should pass a context with a deadline.
func (p *AsyncKafkaPublisher) CheckReady(ctx context.Context) error {
	if ctx == nil {
		return errors.New("Kafka readiness context must not be nil")
	}
	p.stateMu.Lock()
	accepting := p.accepting
	p.stateMu.Unlock()
	if !accepting {
		return errors.New("async Kafka publisher is shutting down")
	}
	if err := p.client.Ping(ctx); err != nil {
		return fmt.Errorf("check Kafka readiness: %w", err)
	}
	return nil
}

// Submit serializes and hands an event to franz-go. A nil return means the
// record was accepted for a delivery attempt, not that Kafka acknowledged it.
// Serialization and admission failures are returned without changing delivery
// counters. A delivery callback may run before this method returns.
func (p *AsyncKafkaPublisher) Submit(event telemetry.TelemetryEvent) error {
	record, err := buildRecord(p.topic, event)
	if err != nil {
		return fmt.Errorf("serialize telemetry event %q: %w", event.EventID, err)
	}

	p.stateMu.Lock()
	if !p.accepting {
		p.stateMu.Unlock()
		if err := p.Err(); err != nil {
			return err
		}
		return errors.New("async Kafka publisher is shutting down")
	}
	if err := p.Err(); err != nil {
		p.stateMu.Unlock()
		return err
	}
	if err := p.ctx.Err(); err != nil {
		p.stateMu.Unlock()
		return fmt.Errorf("async Kafka submission canceled: %w", err)
	}
	// Add and account before Produce: franz-go is permitted to call the
	// promise synchronously for a record rejected before buffering.
	p.submitted.Add(1)
	p.callbacks.Add(1)
	p.activeSubmitters++
	p.stateMu.Unlock()

	var outcome sync.Once
	p.client.Produce(p.ctx, record, func(_ *kgo.Record, produceErr error) {
		outcome.Do(func() {
			if produceErr != nil {
				p.failed.Add(1)
				p.recordError(fmt.Errorf("deliver telemetry event %q to topic %q: %w", event.EventID, p.topic, produceErr))
			} else {
				p.acknowledged.Add(1)
			}
			p.callbacks.Done()
		})
	})

	p.stateMu.Lock()
	p.activeSubmitters--
	p.signalStateLocked()
	p.stateMu.Unlock()

	// Surface synchronous pre-buffer callback failures immediately. Later
	// failures cancel Context and are returned by Err/Shutdown.
	return p.Err()
}

// Err returns the first asynchronous delivery failure, if one has occurred.
func (p *AsyncKafkaPublisher) Err() error {
	p.errMu.RLock()
	defer p.errMu.RUnlock()
	return p.firstErr
}

func (p *AsyncKafkaPublisher) recordError(err error) {
	p.errOnce.Do(func() {
		p.errMu.Lock()
		p.firstErr = err
		p.errMu.Unlock()
		p.cancel()
	})
}

// Stats returns an approximate in-flight snapshot. Pending is derived from
// Submitted - Acknowledged - Failed and is exact after Shutdown completes.
func (p *AsyncKafkaPublisher) Stats() DeliveryStats {
	submitted := p.submitted.Load()
	acknowledged := p.acknowledged.Load()
	failed := p.failed.Load()
	settled := acknowledged + failed
	pending := uint64(0)
	if submitted > settled {
		pending = submitted - settled
	}
	return DeliveryStats{
		Submitted:    submitted,
		Acknowledged: acknowledged,
		Failed:       failed,
		Pending:      pending,
	}
}

// Shutdown stops admissions, flushes successful runs, or cancels and aborts
// failed/interrupted runs. Cleanup uses fresh background deadlines rather than
// the possibly canceled simulation context. It is safe to call repeatedly.
func (p *AsyncKafkaPublisher) Shutdown(runErr error) (DeliveryStats, error) {
	p.shutdownMu.Lock()
	defer p.shutdownMu.Unlock()
	if p.shutdown {
		return p.finalStats, p.finalErr
	}

	p.stateMu.Lock()
	p.accepting = false
	p.signalStateLocked()
	p.stateMu.Unlock()

	primaryErr := runErr
	if primaryErr == nil {
		primaryErr = p.Err()
	}
	if primaryErr == nil {
		primaryErr = p.parent.Err()
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), p.shutdownTimeout)
	defer cancelShutdown()
	if primaryErr == nil {
		err := p.waitForSubmitters(shutdownCtx)
		if err == nil {
			err = p.client.Flush(shutdownCtx)
		}
		if err != nil {
			primaryErr = fmt.Errorf("flush async Kafka publisher: %w", err)
		}
	}

	if primaryErr != nil {
		p.cancel()
		if err := p.waitForSubmitters(shutdownCtx); err != nil && !errors.Is(primaryErr, context.Canceled) {
			primaryErr = errors.Join(primaryErr, fmt.Errorf("wait for Kafka submissions to stop: %w", err))
		}
		if err := p.client.AbortBufferedRecords(shutdownCtx); err != nil && !errors.Is(primaryErr, context.Canceled) {
			primaryErr = errors.Join(primaryErr, fmt.Errorf("abort buffered Kafka records: %w", err))
		}
	}

	// franz-go Close fails any remaining buffered records through their promise
	// callbacks. Our callbacks never block, so waiting here reconciles every
	// submitted count before the final snapshot.
	p.client.Close()
	p.callbacks.Wait()
	p.cancel()

	stats := p.Stats()
	if primaryErr == nil {
		if err := p.Err(); err != nil {
			primaryErr = err
		} else if err := p.parent.Err(); err != nil {
			primaryErr = err
		} else if stats.Pending != 0 || stats.Submitted != stats.Acknowledged+stats.Failed {
			primaryErr = fmt.Errorf("async Kafka delivery accounting incomplete: %+v", stats)
		} else if stats.Failed != 0 {
			primaryErr = fmt.Errorf("async Kafka reported %d failed records", stats.Failed)
		}
	} else if errors.Is(primaryErr, context.Canceled) {
		if err := p.Err(); err != nil {
			primaryErr = err
		}
	}

	p.shutdown = true
	p.finalStats = stats
	p.finalErr = primaryErr
	return stats, primaryErr
}

// Close performs a bounded graceful flush when Shutdown has not already run.
// Call Shutdown explicitly when the caller needs its final statistics/error.
func (p *AsyncKafkaPublisher) Close() { _, _ = p.Shutdown(nil) }

func (p *AsyncKafkaPublisher) waitForSubmitters(ctx context.Context) error {
	for {
		p.stateMu.Lock()
		if p.activeSubmitters == 0 {
			p.stateMu.Unlock()
			return nil
		}
		changed := p.stateChanged
		p.stateMu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func (p *AsyncKafkaPublisher) signalStateLocked() {
	close(p.stateChanged)
	p.stateChanged = make(chan struct{})
}
