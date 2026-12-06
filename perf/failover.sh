#!/usr/bin/env sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
USERS=${1:-10}
MESSAGES=${2:-20}
BASE=${3:-http://localhost:8080}
PROMETHEUS=${PROMETHEUS:-http://localhost:9090}

OUT=$(mktemp)
"$ROOT/perf/load.sh" "$USERS" "$MESSAGES" "$BASE" >"$OUT" 2>&1 &
LOAD_PID=$!

sleep 5
echo "stopping chat-2; the survivors must take over its partitions"
docker compose -f "$ROOT/compose.yaml" stop chat-2

for sample in 1 2 3 4 5 6; do
  value=$(curl -sG "$PROMETHEUS/api/v1/query" \
    --data-urlencode 'query=sum(rate(archlabs_kafka_commands_total{result="ok"}[30s]))' \
    | sed -n 's/.*"value":\[[^,]*,"\([^"]*\)".*/\1/p')
  echo "sample $sample requests/s: ${value:-unavailable}"
  sleep 2
done

wait "$LOAD_PID" || true
cat "$OUT"
if ! grep -q 'errors=0' "$OUT"; then
  echo "FAIL: the load client reported errors during failover" >&2
  rm -f "$OUT"
  docker compose -f "$ROOT/compose.yaml" start chat-2
  exit 1
fi
rm -f "$OUT"
echo "restarting chat-2"
docker compose -f "$ROOT/compose.yaml" start chat-2
