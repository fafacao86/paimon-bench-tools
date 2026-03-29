# Live Observability

This directory provides a lightweight Grafana + Prometheus + PushGateway stack for watching benchmark metrics while a run is still in progress.

## Components

- `PushGateway`: receives live benchmark snapshots pushed directly by the Java and C++ benchmark collectors.
- `Prometheus`: scrapes PushGateway every 1 second.
- `Grafana`: serves the `Paimon Bench PK Upsert Compare` dashboard.

## Start the stack

```bash
cd observability
./start-monitoring.sh
```

Endpoints:

- Grafana: `http://localhost:3000` with `admin/admin`
- Prometheus: `http://localhost:9090`
- PushGateway: `http://localhost:9091`

## Run the benchmark with live monitoring

```bash
.venv/bin/python benchmarks/pk/upsert/scripts/run_benchmark.py \
  --workload-dir workloads/pk/upsert \
  --live-monitoring
```

The runner will:

1. Wipe PushGateway before the run starts.
2. Build any required binaries first.
3. Launch Java and C++ with the same `run_id` so Grafana can compare them while they are both active.
4. Start a background collector inside each benchmark process.
5. Snapshot Paimon metrics every second.
6. Push those samples directly into PushGateway.
7. Leave the final raw JSON and CSV outputs in `results/pk/upsert/`.

## What the dashboard shows

- Current records throughput
- Progress
- Rows completed
- Throughput comparison over time
- Write and compaction elapsed time
- Basic run info by engine

## Quick sanity check

```bash
observability/check-metrics.sh
```

If the benchmark is already running, you should see `paimon_bench_*` metrics from PushGateway.

To wipe PushGateway manually:

```bash
observability/reset-pushgateway.sh
```
