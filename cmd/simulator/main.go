package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"fleetstream/internal/publisher"
	"fleetstream/internal/simulator"
	"fleetstream/internal/telemetry"
)

type asyncInterruptedError struct{ cause error }

func (err *asyncInterruptedError) Error() string {
	return "asynchronous Kafka run interrupted: " + err.cause.Error()
}

func (err *asyncInterruptedError) Unwrap() error { return err.cause }

func main() {
	os.Exit(runCLI(os.Args[1:]))
}

func runCLI(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, args, os.Stdout, os.Stderr); err != nil {
		var interrupted *asyncInterruptedError
		if errors.As(err, &interrupted) {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		if errors.Is(err, context.Canceled) {
			return 0
		}
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	defaults := simulator.DefaultFleetConfig()
	flags := flag.NewFlagSet("simulator", flag.ContinueOnError)
	flags.SetOutput(stderr)
	vehicleID := flags.String("vehicle-id", defaults.RunConfig.VehicleID, "vehicle identifier used when -vehicles=1")
	vehicleCount := flags.Int("vehicles", defaults.VehicleCount, "number of vehicles to simulate")
	vehiclePrefix := flags.String("vehicle-prefix", defaults.VehicleIDPrefix, "prefix for numbered vehicle IDs when -vehicles>1")
	fleetMode := flags.String("fleet-mode", defaults.FleetMode, "fleet configuration mode: homogeneous or heterogeneous")
	seed := flags.Int64("seed", defaults.Seed, "seed for deterministic heterogeneous vehicle configurations")
	manifestPath := flags.String("config-manifest-path", "", "optional path for the resolved fleet configuration JSON manifest")
	runID := flags.String("run-id", defaults.RunConfig.RunID, "shared run identifier; provide distinct run IDs for logically distinct runs")
	startTimeText := flags.String("start-time", defaults.RunConfig.StartTime.Format(time.RFC3339), "UTC simulation start time in RFC3339 format")
	duration := flags.Duration("duration", defaults.RunConfig.Duration, "simulation duration (for example 60s)")
	physicsInterval := flags.Duration("physics-interval", defaults.RunConfig.PhysicsInterval, "physics integration interval (for example 100ms)")
	telemetryInterval := flags.Duration("telemetry-interval", defaults.RunConfig.TelemetryInterval, "telemetry sampling interval (for example 1s)")
	channelCapacity := flags.Int("channel-capacity", defaults.ChannelCapacity, "bounded shared telemetry channel capacity")
	outputMode := flags.String("output", "jsonl", "output mode: jsonl or kafka")
	kafkaBrokers := flags.String("kafka-brokers", "localhost:9092", "comma-separated Kafka bootstrap brokers")
	kafkaTopic := flags.String("kafka-topic", "fleetstream.telemetry.raw", "Kafka telemetry topic")
	kafkaDeliveryTimeout := flags.Duration("kafka-delivery-timeout", 30*time.Second, "maximum time to deliver one Kafka record")
	kafkaMode := flags.String("kafka-mode", "sync", "Kafka publishing mode: sync or async")
	kafkaLinger := flags.Duration("kafka-linger", 5*time.Millisecond, "asynchronous producer linger before batching records")
	kafkaMaxBufferedRecords := flags.Int("kafka-max-buffered-records", 1024, "maximum records buffered by the asynchronous Kafka producer")
	kafkaShutdownTimeout := flags.Duration("kafka-shutdown-timeout", 30*time.Second, "bounded asynchronous Kafka flush and cleanup timeout")
	targetEventsPerSecond := flags.Float64("target-events-per-second", 0, "aggregate Kafka submission rate; 0 disables rate limiting")
	rateLimitBurst := flags.Int("rate-limit-burst", 100, "initial and maximum burst capacity for aggregate Kafka rate limiting")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flags.Args())
	}
	if *fleetMode != simulator.FleetModeHomogeneous && *fleetMode != simulator.FleetModeHeterogeneous {
		return fmt.Errorf("invalid -fleet-mode %q: expected homogeneous or heterogeneous", *fleetMode)
	}
	if *kafkaMode != "sync" && *kafkaMode != "async" {
		return fmt.Errorf("invalid -kafka-mode %q: expected sync or async", *kafkaMode)
	}
	if *outputMode != "jsonl" && *outputMode != "kafka" {
		return fmt.Errorf("invalid -output %q: expected jsonl or kafka", *outputMode)
	}
	if *outputMode == "jsonl" && *kafkaMode != "sync" {
		return errors.New("-kafka-mode applies only when -output=kafka")
	}
	if math.IsNaN(*targetEventsPerSecond) || math.IsInf(*targetEventsPerSecond, 0) || *targetEventsPerSecond < 0 {
		return errors.New("-target-events-per-second must be finite and nonnegative")
	}
	if *rateLimitBurst <= 0 {
		return errors.New("-rate-limit-burst must be positive")
	}
	rateLimiter, err := publisher.NewPublishRateLimiter(*targetEventsPerSecond, *rateLimitBurst)
	if err != nil {
		return fmt.Errorf("invalid Kafka rate limit: %w", err)
	}
	if *targetEventsPerSecond > 0 && *outputMode != "kafka" {
		return errors.New("-target-events-per-second requires -output=kafka")
	}

	startTime, err := time.Parse(time.RFC3339Nano, *startTimeText)
	if err != nil {
		return fmt.Errorf("parse -start-time: %w", err)
	}
	if _, offset := startTime.Zone(); offset != 0 {
		return errors.New("-start-time must specify UTC")
	}
	config := defaults
	config.VehicleCount = *vehicleCount
	config.VehicleIDPrefix = *vehiclePrefix
	config.ChannelCapacity = *channelCapacity
	config.FleetMode = *fleetMode
	config.Seed = *seed
	config.RunConfig.VehicleID = *vehicleID
	config.RunConfig.RunID = *runID
	config.RunConfig.StartTime = startTime.UTC()
	config.RunConfig.Duration = *duration
	config.RunConfig.PhysicsInterval = *physicsInterval
	config.RunConfig.TelemetryInterval = *telemetryInterval
	if *manifestPath != "" {
		manifest, err := simulator.BuildConfigurationManifest(config)
		if err != nil {
			return fmt.Errorf("build configuration manifest: %w", err)
		}
		if err := writeConfigurationManifest(*manifestPath, manifest); err != nil {
			return fmt.Errorf("write configuration manifest: %w", err)
		}
	}

	switch *outputMode {
	case "jsonl":
		encoder := json.NewEncoder(stdout)
		return simulator.RunFleet(ctx, config, func(event telemetry.TelemetryEvent) error {
			return encoder.Encode(event)
		})
	case "kafka":
		kafkaConfig := publisher.KafkaConfig{
			BootstrapBrokers: strings.Split(*kafkaBrokers, ","),
			Topic:            *kafkaTopic,
			DeliveryTimeout:  *kafkaDeliveryTimeout,
		}
		if *kafkaMode == "sync" {
			kafkaPublisher, err := publisher.NewKafkaPublisher(kafkaConfig)
			if err != nil {
				return err
			}
			defer kafkaPublisher.Close()

			readyCtx, cancel := context.WithTimeout(ctx, *kafkaDeliveryTimeout)
			defer cancel()
			if err := kafkaPublisher.CheckReady(readyCtx); err != nil {
				return err
			}
			fmt.Fprintf(stderr, "publishing fleet telemetry synchronously to Kafka topic %q\n", *kafkaTopic)
			return runSyncKafka(ctx, config, kafkaPublisher, rateLimiter,
				*targetEventsPerSecond, *rateLimitBurst, stderr)
		}
		return runAsyncKafka(ctx, config, kafkaConfig, *kafkaLinger, *kafkaMaxBufferedRecords,
			*kafkaShutdownTimeout, rateLimiter, *targetEventsPerSecond, *rateLimitBurst, stderr)
	default:
		return fmt.Errorf("invalid -output %q: expected jsonl or kafka", *outputMode)
	}
}

func writeConfigurationManifest(path string, manifest simulator.ConfigurationManifest) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	writeErr := json.NewEncoder(file).Encode(manifest)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if writeErr != nil {
		_ = os.Remove(path)
		return writeErr
	}
	if closeErr != nil {
		_ = os.Remove(path)
		return closeErr
	}
	return nil
}

// publishRateLimited applies one token immediately before invoking either
// Kafka publisher API. A nil limiter preserves the existing unpaced path.
func publishRateLimited(ctx context.Context, limiter *publisher.PublishRateLimiter,
	publish func() error) error {
	if limiter != nil {
		if err := limiter.Wait(ctx); err != nil {
			return fmt.Errorf("wait for Kafka submission rate limit: %w", err)
		}
	}
	return publish()
}

func runSyncKafka(ctx context.Context, config simulator.FleetConfig,
	kafkaPublisher *publisher.KafkaPublisher, limiter *publisher.PublishRateLimiter,
	targetEventsPerSecond float64, burst int, stderr io.Writer) error {
	var stats publisher.DeliveryStats
	started := time.Now()
	runErr := simulator.RunFleet(ctx, config, func(event telemetry.TelemetryEvent) error {
		return publishRateLimited(ctx, limiter, func() error {
			stats.Submitted++
			if err := kafkaPublisher.Publish(ctx, event); err != nil {
				stats.Failed++
				return err
			}
			stats.Acknowledged++
			return nil
		})
	})
	elapsed := time.Since(started)
	writeKafkaRateDiagnostics(stderr, targetEventsPerSecond, burst, stats.Submitted,
		stats.Acknowledged, elapsed, elapsed)
	return runErr
}

func runAsyncKafka(
	ctx context.Context,
	config simulator.FleetConfig,
	kafkaConfig publisher.KafkaConfig,
	linger time.Duration,
	maxBufferedRecords int,
	shutdownTimeout time.Duration,
	rateLimiter *publisher.PublishRateLimiter,
	targetEventsPerSecond float64,
	rateLimitBurst int,
	stderr io.Writer,
) error {
	asyncConfig := publisher.DefaultAsyncKafkaConfig(kafkaConfig)
	asyncConfig.Linger = linger
	asyncConfig.MaxBufferedRecords = maxBufferedRecords
	asyncConfig.ShutdownTimeout = shutdownTimeout
	asyncPublisher, err := publisher.NewAsyncKafkaPublisher(ctx, asyncConfig)
	if err != nil {
		return err
	}
	defer asyncPublisher.Close()

	readyCtx, cancelReady := context.WithTimeout(ctx, kafkaConfig.DeliveryTimeout)
	readyErr := asyncPublisher.CheckReady(readyCtx)
	cancelReady()

	var runErr error
	var publishingElapsed time.Duration
	var deliveryElapsed time.Duration
	var deliveryStarted time.Time
	if readyErr != nil {
		runErr = readyErr
	} else {
		fmt.Fprintf(stderr, "publishing fleet telemetry asynchronously to Kafka topic %q\n", kafkaConfig.Topic)
		deliveryStarted = time.Now()
		runErr = simulator.RunFleet(asyncPublisher.Context(), config, func(event telemetry.TelemetryEvent) error {
			return publishRateLimited(asyncPublisher.Context(), rateLimiter, func() error {
				return asyncPublisher.Submit(event)
			})
		})
		publishingElapsed = time.Since(deliveryStarted)
	}

	stats, shutdownErr := asyncPublisher.Shutdown(runErr)
	if !deliveryStarted.IsZero() {
		deliveryElapsed = time.Since(deliveryStarted)
	}
	fmt.Fprintf(stderr, "Kafka delivery stats: submitted=%d acknowledged=%d failed=%d pending=%d\n",
		stats.Submitted, stats.Acknowledged, stats.Failed, stats.Pending)
	writeKafkaRateDiagnostics(stderr, targetEventsPerSecond, rateLimitBurst,
		stats.Submitted, stats.Acknowledged, publishingElapsed, deliveryElapsed)
	if shutdownErr != nil {
		if ctx.Err() != nil && errors.Is(shutdownErr, context.Canceled) {
			return &asyncInterruptedError{cause: shutdownErr}
		}
		return shutdownErr
	}

	samplesPerVehicle := uint64(1 + (config.Duration-1)/config.TelemetryInterval)
	expected := uint64(config.VehicleCount) * samplesPerVehicle
	if stats.Submitted != expected || stats.Acknowledged != expected || stats.Failed != 0 || stats.Pending != 0 {
		return fmt.Errorf("asynchronous Kafka delivery incomplete: expected=%d stats=%+v", expected, stats)
	}
	return nil
}

func writeKafkaRateDiagnostics(stderr io.Writer, target float64, burst int,
	submitted, acknowledged uint64, publishingElapsed, deliveryElapsed time.Duration) {
	rateFor := func(events uint64, elapsed time.Duration) string {
		if elapsed <= 0 {
			return "null"
		}
		return fmt.Sprintf("%.3f", float64(events)/elapsed.Seconds())
	}
	fmt.Fprintf(stderr,
		"Kafka rate stats: target_events_per_second=%g burst_capacity=%d submitted=%d acknowledged=%d elapsed_publishing_seconds=%.6f elapsed_delivery_seconds=%.6f submission_events_per_second=%s acknowledgment_events_per_second=%s\n",
		target, burst, submitted, acknowledged, publishingElapsed.Seconds(), deliveryElapsed.Seconds(),
		rateFor(submitted, publishingElapsed), rateFor(acknowledged, deliveryElapsed))
}
