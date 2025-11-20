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

func main() {
	os.Exit(runCLI(os.Args[1:]))
}

func runCLI(args []string) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, args, os.Stdout, os.Stderr); err != nil {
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

	switch *outputMode {
	case "jsonl":
		encoder := json.NewEncoder(stdout)
		return simulator.RunFleet(ctx, config, func(event telemetry.TelemetryEvent) error {
			return encoder.Encode(event)
		})
	case "kafka":
		kafkaPublisher, err := publisher.NewKafkaPublisher(publisher.KafkaConfig{
			BootstrapBrokers: strings.Split(*kafkaBrokers, ","),
			Topic:            *kafkaTopic,
			DeliveryTimeout:  *kafkaDeliveryTimeout,
		})
		if err != nil {
			return err
		}
		defer kafkaPublisher.Close()

		readyCtx, cancel := context.WithTimeout(ctx, *kafkaDeliveryTimeout)
		defer cancel()
		if err := kafkaPublisher.CheckReady(readyCtx); err != nil {
			return err
		}
		fmt.Fprintf(stderr, "publishing fleet telemetry to Kafka topic %q\n", *kafkaTopic)
		return simulator.RunFleet(ctx, config, func(event telemetry.TelemetryEvent) error {
			return kafkaPublisher.Publish(ctx, event)
		})
	default:
		return fmt.Errorf("invalid -output %q: expected jsonl or kafka", *outputMode)
	}
}
