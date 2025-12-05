# FleetStream

FleetStream is a student research project for generating vehicle telemetry and moving it through a data pipeline. Its goal is to help UCLA Supermileage members explore simulation, event streaming, data validation, and storage using repeatable experiments.

The repository currently generates **synthetic telemetry**. It does not connect to a car or collect live UCLA vehicle data. The default vehicle parameters are provisional model assumptions and not verified specifications for a Supermileage vehicle.

## How the pipeline works

```text
Go vehicle simulator
        ↓
bounded event channel
        ↓
Kafka (synchronous or asynchronous producer)
        ↓
Spark Structured Streaming
        ↓
validated, deduplicated Parquet data
```

The simulator can also write JSONL directly, so you can try it without Kafka or Spark. Fleet simulations run one goroutine per vehicle and send events through a shared bounded channel. If output slows down, the channel applies backpressure rather than buffering the whole run in memory.

## Quick start: generate a simulation

Install Go at the version required by [`go.mod`](go.mod). From the repository root, run one vehicle and save its JSONL events:

```bash
go run ./cmd/simulator \
  -output jsonl \
  -vehicle-id smv-car-01 \
  -run-id my-first-run \
  -duration 60s \
  -physics-interval 100ms \
  -telemetry-interval 1s \
  > my-first-run.jsonl
```

To simulate several vehicles with the same default model:

```bash
go run ./cmd/simulator \
  -output jsonl \
  -vehicles 10 \
  -vehicle-prefix smv-car \
  -run-id fleet-test-01 \
  -duration 60s \
  > fleet-test-01.jsonl
```

By default, fleet vehicles are **homogeneous**: each uses the same model and controller settings. To generate repeatable heterogeneous vehicles, choose `-fleet-mode heterogeneous` and a `-seed`. The current experimental ranges vary mass, motor power, rolling resistance, drag, drivetrain efficiency, wheel radius, gear ratio, initial speed, and target speed. These ranges are hypothetical inputs, not verified UCLA Supermileage specifications.

| Per-vehicle input | Heterogeneous sampling range |
|---|---:|
| Mass | 120–150 kg |
| Maximum motor power | 1,000–1,400 W |
| Rolling resistance coefficient | 0.005–0.012 |
| Aerodynamic drag constant | 0.09–0.14 kg/m |
| Drivetrain efficiency | 0.80–0.95 |
| Wheel radius | 0.22–0.28 m |
| Gear ratio | 2.5–3.5 |
| Initial speed | 0–4 m/s |
| Target cruising speed | 6–10 m/s |

Other model and controller parameters retain their existing defaults. Speed, acceleration, RPM, electrical measurements, and distance are calculated by the simulator's physics and electrical models; telemetry fields are not independently randomized.

```bash
mkdir -p results
go run ./cmd/simulator \
  -output jsonl \
  -fleet-mode heterogeneous \
  -seed 42 \
  -vehicles 10 \
  -vehicle-prefix smv \
  -run-id varied-fleet-01 \
  -duration 60s \
  -config-manifest-path results/varied-fleet-01-config.json \
  > results/varied-fleet-01.jsonl
```

`-seed` accepts any signed 64-bit integer, from `-9223372036854775808` to `9223372036854775807`; its default is `42`. In heterogeneous mode, FleetStream combines the seed with each stable vehicle ID to generate that vehicle's parameter samples. Thus, one seed produces repeatable differences between vehicles, while using the same seed and vehicle IDs again reproduces their configurations. With the same simulation inputs and timestamps, it also reproduces the telemetry values.

The manifest lists each resolved configuration and its `(run_id, vehicle_id)` join key, so downstream analysis can compare telemetry with the inputs that generated it. At time zero, speed is the configured initial speed, distance and acceleration are zero, and motor/electrical readings are derived from that speed and the initial controller command. Use a **new run ID** whenever you change the seed or simulation parameters: event IDs are based on run ID, vehicle ID, and sequence number, not the seed or model settings.

Use a new `-run-id` for each independent run. Event IDs are deterministic for a given vehicle ID, run ID, and sequence number, so repeating those identifiers intentionally repeats event IDs. Duration and telemetry intervals must be exact multiples of the physics interval.

The simulation clock advances from `-start-time`; the program does not wait in real time between events. With the default one-second telemetry interval, a 60-second simulation produces 60 events per vehicle.

## Publish to local Kafka (optional)

You need Docker Compose and a running local Kafka service. Initialize the repository's telemetry topic before publishing; automatic topic creation is disabled.

```bash
docker compose up -d kafka
./scripts/init-kafka-topic.sh

go run ./cmd/simulator \
  -output kafka \
  -kafka-mode async \
  -kafka-topic fleetstream.telemetry.raw \
  -vehicles 10 \
  -vehicle-prefix smv-car \
  -run-id kafka-test-01 \
  -duration 60s
```

Use `-kafka-mode sync` to wait for each Kafka acknowledgment before publishing the next event. The default `async` alternative is shown above; it batches submissions and reports final submitted, acknowledged, failed, and pending counts. For a controlled submission rate, add `-target-events-per-second 20 -rate-limit-burst 2`. A zero target (the default) leaves publishing unpaced.

Kafka is optional for simulation output. For setup, Spark processing, and benchmark instructions, see the [Kafka runbook](docs/kafka-local.md), [processing runbook](docs/processing-runbook.md), and benchmark runbooks under [`docs/`](docs/).

## Extending the vehicle model

Heterogeneous mode provides seeded variation within the provisional ranges above. The CLI does not yet accept arbitrary per-vehicle parameters or custom scenario files. To implement a different model or driver strategy, work in the Go simulator package:

- `internal/simulator/types.go` defines `RunConfig`, `VehicleConfig`, `ElectricalConfig`, and the cruise controller configuration.
- `internal/simulator/physics.go` implements longitudinal motion.
- `internal/simulator/driver.go` implements the current cruise controller.
- `internal/simulator/electrical.go` derives electrical measurements from simulated state.
- `internal/simulator/simulation.go` advances one vehicle and emits telemetry.
- `internal/simulator/fleet.go` runs multiple vehicle simulations and sends their events to the output callback.

Add or adapt a Go scenario that constructs a `RunConfig`, then use `simulator.RunContext` or `simulator.RunFleet` to emit events. Keep each run's vehicle IDs and run ID distinct. Add tests for model behavior and output before using the scenario for experiments.

If you have measured vehicle data, document its source, units, calibration, and test conditions before using it to tune the model. Keep measured data distinct from generated values; do not present the current defaults as measured Supermileage vehicle specifications.

## Telemetry and project map

Events use the versioned contract in [`schemas/telemetry_v1.schema.json`](schemas/telemetry_v1.schema.json). It includes identity and timing fields plus speed, acceleration, motor RPM, electrical measurements, temperature (nullable), and distance. See the [telemetry schema guide](docs/telemetry_schema.md) for field meanings and event ID rules.

- `cmd/simulator/`: simulator command-line application.
- `internal/simulator/`: vehicle state, simulation, and fleet execution.
- `internal/publisher/`: synchronous and asynchronous Kafka producers.
- `processing/`: Spark validation, deduplication, and storage applications.
- `benchmarks/`: reproducible Kafka, sequential pipeline, concurrent, and rate-related experiments.
- `docs/`: setup guides and experiment runbooks.

Run the Go regression tests with:

```bash
go test ./...
```
