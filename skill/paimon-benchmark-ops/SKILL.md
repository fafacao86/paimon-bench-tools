---
name: paimon-benchmark-ops
description: Generate workload data, clean old benchmark processes, run Java and C++ PK upsert benchmarks with or without Grafana, and run either engine separately using the repo's scenario scripts.
---

# Paimon Benchmark Ops

Use this skill when running or re-running the `pk/upsert` benchmark scenario.

## Scenario Paths

- Workload config: `workloads/pk/upsert/workload.properties`
- Workload data: `workloads/pk/upsert/data`
- Generator: `benchmarks/pk/upsert/scripts/generate_workload.py`
- Runner: `benchmarks/pk/upsert/scripts/run_benchmark.py`

## Generate Test Data

Generate Parquet workload data into `workloads/pk/upsert/data`:

```bash
.venv/bin/python benchmarks/pk/upsert/scripts/generate_workload.py \
  --scenario-dir workloads/pk/upsert \
  --workers 8
```

The workload is scenario-specific. Tune `workload.properties` first, then regenerate.

## Clean Before Running

Kill any lingering benchmark processes:

```bash
./scripts/kill_running_benchmarks.sh
```

If using Grafana/PushGateway, reset metrics first:

```bash
observability/reset-pushgateway.sh
```

## Run Java And C++ Together

```bash
.venv/bin/python benchmarks/pk/upsert/scripts/run_benchmark.py \
  --workload-dir workloads/pk/upsert \
  --results-dir results/pk/upsert/<run-name>
```

The runner launches Java and C++ under the same `run_id`.

## Run With Grafana

Start the stack:

```bash
observability/start-monitoring.sh
observability/reset-pushgateway.sh
```

Run monitored benchmark:

```bash
.venv/bin/python benchmarks/pk/upsert/scripts/run_benchmark.py \
  --workload-dir workloads/pk/upsert \
  --results-dir results/pk/upsert/<run-name> \
  --live-monitoring
```

## Run Separately

Java only:

```bash
.venv/bin/python benchmarks/pk/upsert/scripts/run_benchmark.py \
  --workload-dir workloads/pk/upsert \
  --results-dir results/pk/upsert/<run-name> \
  --skip-cpp
```

C++ only:

```bash
.venv/bin/python benchmarks/pk/upsert/scripts/run_benchmark.py \
  --workload-dir workloads/pk/upsert \
  --results-dir results/pk/upsert/<run-name> \
  --skip-java
```

## Profiling

Flamegraph mode:

```bash
.venv/bin/python benchmarks/pk/upsert/scripts/run_benchmark.py \
  --workload-dir workloads/pk/upsert \
  --results-dir results/pk/upsert/<run-name> \
  --flamegraph
```

Notes:
- Java uses async-profiler
- C++ uses `perf` + FlameGraph
- C++ flamegraphs require `perf` access on the host

## Output

Look for:
- `results/.../benchmark_metrics.csv`
- `results/.../raw/java-metrics.json`
- `results/.../raw/cpp-metrics.json`
- `results/.../flamegraph/*` when profiling is enabled
