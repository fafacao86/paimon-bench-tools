#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

if ! command -v docker >/dev/null 2>&1; then
  echo "docker is required" >&2
  exit 1
fi

mkdir -p data/prometheus data/grafana data/pushgateway
chmod -R 777 data >/dev/null 2>&1 || true

docker compose up -d

echo "Grafana: http://localhost:3000  admin/admin"
echo "Prometheus: http://localhost:9090"
echo "PushGateway: http://localhost:9091"
echo "Dashboard: Paimon Bench PK Upsert Compare"
