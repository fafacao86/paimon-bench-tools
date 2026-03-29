#!/usr/bin/env bash
set -euo pipefail

PUSHGATEWAY_URL="${PUSHGATEWAY_URL:-http://127.0.0.1:9091}"

echo "Checking PushGateway at ${PUSHGATEWAY_URL}"
curl -fsS "${PUSHGATEWAY_URL}/metrics" | grep -E "paimon_bench_(rows_completed|rows_total|write_seconds|compaction_seconds)" | head -40 || {
  echo "No paimon benchmark live metrics found yet."
  exit 1
}
