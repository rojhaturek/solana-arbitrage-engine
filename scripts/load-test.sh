#!/usr/bin/env bash
set -euo pipefail

CONC=${CONC:-10}
REQ=${REQ:-100}
URL=${URL:-http://127.0.0.1:8080/health}

echo "Running load test: $REQ requests, concurrency $CONC => $URL"
seq 1 "$REQ" | xargs -n1 -P"$CONC" -I{} curl -s -o /dev/null -w "%{http_code}\n" "$URL" | awk '{c[$1]++} END{for(k in c) print k, c[k]}'

echo "Hint: track metrics at /metrics: route_ok_total, route_err_total, in_flight_requests"

