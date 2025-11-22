package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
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
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", flags.Args())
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
	config.RunConfig.VehicleID = *vehicleID
	config.RunConfig.RunID = *runID
	config.RunConfig.StartTime = startTime.UTC()
	config.RunConfig.Duration = *duration
	config.RunConfig.PhysicsInterval = *physicsInterval
	config.RunConfig.TelemetryInterval = *telemetryInterval
	if *kafkaMode != "sync" && *kafkaMode != "async" {
		return fmt.Errorf("invalid -kafka-mode %q: expected sync or async", *kafkaMode)
	}

	switch *outputMode {
	case "jsonl":
		if *kafkaMode != "sync" {
			return errors.New("-kafka-mode applies only when -output=kafka")
		}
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
			return simulator.RunFleet(ctx, config, func(event telemetry.TelemetryEvent) error {
				return kafkaPublisher.Publish(ctx, event)
			})
		}
		return runAsyncKafka(ctx, config, kafkaConfig, *kafkaLinger, *kafkaMaxBufferedRecords, *kafkaShutdownTimeout, stderr)
	default:
		return fmt.Errorf("invalid -output %q: expected jsonl or kafka", *outputMode)
	}
}

func runAsyncKafka(
	ctx context.Context,
	config simulator.FleetConfig,
	kafkaConfig publisher.KafkaConfig,
	linger time.Duration,
	maxBufferedRecords int,
	shutdownTimeout time.Duration,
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
	if readyErr != nil {
		runErr = readyErr
	} else {
		fmt.Fprintf(stderr, "publishing fleet telemetry asynchronously to Kafka topic %q\n", kafkaConfig.Topic)
		runErr = simulator.RunFleet(asyncPublisher.Context(), config, asyncPublisher.Submit)
	}

	stats, shutdownErr := asyncPublisher.Shutdown(runErr)
	fmt.Fprintf(stderr, "Kafka delivery stats: submitted=%d acknowledged=%d failed=%d pending=%d\n",
		stats.Submitted, stats.Acknowledged, stats.Failed, stats.Pending)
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
