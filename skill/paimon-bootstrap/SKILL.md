---
name: paimon-bootstrap
description: Bootstrap the paimon-bench-tools repo on a fresh machine, including Python venv setup, git submodule init, paimon-cpp patch application, build prerequisites, observability startup, and profiling tool bootstrap behavior.
---

# Paimon Bootstrap

Use this skill when setting up this repo on a new machine or re-establishing a clean local environment.

## What To Do

1. Initialize submodules:

```bash
git submodule update --init --recursive
```

2. Apply the local `paimon-cpp` patch:

```bash
./scripts/apply_paimon_cpp_patch.sh
```

3. Create the Python environment and install dependencies:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

4. Build Java once:

```bash
mvn -q -f java-bench/pom.xml -DskipTests compile
```

5. Configure or build C++ once:

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target paimon_cpp_pk_upsert_bench -j4
```

## Observability

Start Grafana, Prometheus, and PushGateway with:

```bash
observability/start-monitoring.sh
```

Reset PushGateway before a monitored run:

```bash
observability/reset-pushgateway.sh
```

## Profiling Tools

Do not commit `.tools/`.

The benchmark runner bootstraps tools automatically when needed:
- C++ flamegraphs: clones FlameGraph into `.tools/FlameGraph`
- Java flamegraphs: downloads async-profiler into `.tools/async-profiler`

The bootstrap logic lives in:
- `benchmarks/pk/upsert/scripts/run_benchmark.py`

## Useful Checks

See the main repo guide for the latest commands:
- `README.md`

If the user wants profiling, check whether `perf` is allowed on the host. The runner already fails fast when `perf` is blocked.
