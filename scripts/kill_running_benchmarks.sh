#!/usr/bin/env bash

set -euo pipefail

PATTERN='PkUpsertBenchmark|paimon_cpp_pk_upsert_bench|benchmarks/pk/upsert/scripts/run_benchmark.py|exec:java'

if pgrep -af "${PATTERN}" >/dev/null 2>&1; then
    echo "Stopping running benchmark processes..."
    pkill -f "${PATTERN}" || true
    sleep 1
    pkill -9 -f "${PATTERN}" || true
else
    echo "No running benchmark processes found."
fi

echo "Benchmark processes cleared."
