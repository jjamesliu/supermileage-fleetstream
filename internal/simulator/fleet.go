package simulator

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"fleetstream/internal/telemetry"
)

const defaultFleetChannelCapacity = 1024

// FleetConfig reuses one RunConfig for every vehicle and adds fleet-level
// concurrency settings. For multiple vehicles, IDs use the form
// VehicleIDPrefix-0001, VehicleIDPrefix-0002, and so on. A one-vehicle fleet
// preserves RunConfig.VehicleID exactly.
type FleetConfig struct {
	RunConfig
	VehicleCount    int
	VehicleIDPrefix string
	ChannelCapacity int
}

// DefaultFleetConfig returns the deterministic single-vehicle defaults with
// a bounded event channel sized for modest producer/consumer imbalance.
func DefaultFleetConfig() FleetConfig {
	return FleetConfig{
		RunConfig:       DefaultRunConfig(),
		VehicleCount:    1,
		VehicleIDPrefix: "fleetstream-demo-vehicle",
		ChannelCapacity: defaultFleetChannelCapacity,
	}
}

// RunFleet runs one independent simulation goroutine per vehicle and delivers
// events to emit serially through one consumer. The bounded channel applies
// backpressure instead of buffering the full dataset. Cancellation cannot
// interrupt an emit callback that blocks indefinitely unless that callback
// supports cancellation itself. Events buffered during a failed run may be
// discarded; this API does not provide durable delivery.
func RunFleet(ctx context.Context, cfg FleetConfig, emit func(telemetry.TelemetryEvent) error) error {
	if ctx == nil {
		return errors.New("fleet context must not be nil")
	}
	if emit == nil {
		return errors.New("event callback must not be nil")
	}
	if err := validateFleetConfig(cfg); err != nil {
		return err
	}

	fleetCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	events := make(chan telemetry.TelemetryEvent, cfg.ChannelCapacity)

	var producers sync.WaitGroup
	var errorMu sync.Mutex
	var firstError error
	recordError := func(err error) {
		if err == nil {
			return
		}
		errorMu.Lock()
		if firstError == nil {
			firstError = err
		}
		errorMu.Unlock()
		cancel()
	}
	getError := func() error {
		errorMu.Lock()
		defer errorMu.Unlock()
		return firstError
	}

	producers.Add(cfg.VehicleCount)
	for vehicleIndex := 0; vehicleIndex < cfg.VehicleCount; vehicleIndex++ {
		runConfig := cfg.RunConfig
		runConfig.VehicleID = fleetVehicleID(cfg, vehicleIndex)
		go func(runConfig RunConfig) {
			defer producers.Done()
			err := RunContext(fleetCtx, runConfig, func(event telemetry.TelemetryEvent) error {
				return sendFleetEvent(fleetCtx, events, event)
			})
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				recordError(fmt.Errorf("vehicle %q simulation: %w", runConfig.VehicleID, err))
			}
		}(runConfig)
	}

	completion := make(chan struct{})
	go func() {
		producers.Wait()
		close(events)
		close(completion)
	}()

	callbackFailed := false
	for event := range events {
		// After cancellation or a producer error, continue draining to release
		// senders, but do not deliver more events to the output callback.
		if callbackFailed || fleetCtx.Err() != nil || getError() != nil {
			continue
		}
		if err := emit(event); err != nil {
			callbackFailed = true
			recordError(fmt.Errorf("output callback: %w", err))
		}
	}
	<-completion

	if err := getError(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}

func validateFleetConfig(cfg FleetConfig) error {
	if cfg.VehicleCount <= 0 {
		return errors.New("vehicle count must be positive")
	}
	if cfg.ChannelCapacity <= 0 {
		return errors.New("event channel capacity must be positive")
	}
	if cfg.VehicleCount > 1 && cfg.VehicleIDPrefix == "" {
		return errors.New("vehicle ID prefix must be nonempty for a multi-vehicle fleet")
	}
	runConfig := cfg.RunConfig
	runConfig.VehicleID = fleetVehicleID(cfg, 0)
	if err := validateRunConfig(runConfig); err != nil {
		return fmt.Errorf("invalid fleet simulation configuration: %w", err)
	}
	return nil
}

func fleetVehicleID(cfg FleetConfig, vehicleIndex int) string {
	if cfg.VehicleCount == 1 {
		return cfg.RunConfig.VehicleID
	}
	return fmt.Sprintf("%s-%04d", cfg.VehicleIDPrefix, vehicleIndex+1)
}

func sendFleetEvent(ctx context.Context, events chan<- telemetry.TelemetryEvent, event telemetry.TelemetryEvent) error {
	select {
	case events <- event:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
