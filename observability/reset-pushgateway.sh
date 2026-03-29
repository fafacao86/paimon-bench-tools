#!/usr/bin/env bash
set -euo pipefail

PUSHGATEWAY_URL="${PUSHGATEWAY_URL:-http://127.0.0.1:9091}"

curl -fsS -X DELETE "${PUSHGATEWAY_URL%/}/metrics/job/paimon_bench" >/dev/null
echo "PushGateway wiped at ${PUSHGATEWAY_URL}"
