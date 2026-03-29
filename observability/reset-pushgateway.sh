#!/usr/bin/env bash
set -euo pipefail

PUSHGATEWAY_URL="${PUSHGATEWAY_URL:-http://127.0.0.1:9091}"

python3 - "$PUSHGATEWAY_URL" <<'PY'
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

pushgateway_url = sys.argv[1].rstrip("/")

def fetch_metrics():
    with urllib.request.urlopen(pushgateway_url + "/metrics", timeout=5) as response:
        return response.read().decode("utf-8")

def delete_group(engine, run_id):
    target = (
        pushgateway_url
        + "/metrics/job/paimon_bench/engine/%s/run_id/%s"
        % (urllib.parse.quote(engine, safe=""), urllib.parse.quote(run_id, safe=""))
    )
    request = urllib.request.Request(target, method="DELETE")
    with urllib.request.urlopen(request, timeout=5) as response:
        status = getattr(response, "status", response.getcode())
    if status >= 300:
        raise RuntimeError("PushGateway delete failed for %s with HTTP %s" % (target, status))

body = fetch_metrics()
groups = set()
for line in body.splitlines():
    if not line.startswith("paimon_bench_"):
        continue
    engine = re.search(r'engine="([^"]+)"', line)
    run_id = re.search(r'run_id="([^"]+)"', line)
    if engine and run_id:
        groups.add((engine.group(1), run_id.group(1)))

for engine, run_id in sorted(groups):
    delete_group(engine, run_id)

final_body = fetch_metrics()
if "paimon_bench_" in final_body:
    raise SystemExit("PushGateway still contains paimon_bench metrics at %s" % pushgateway_url)

print("PushGateway wiped at %s" % pushgateway_url)
PY
