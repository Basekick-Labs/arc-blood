#!/bin/sh
# Starts the built server on a free port, checks /health and stops it.
set -eu
bin=${1:-target/arc}
port=${ARC_SMOKE_PORT:-18473}
ARC_SERVER_PORT=$port "$bin" &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
for _ in $(seq 1 50); do
  if body=$(curl -fsS "http://127.0.0.1:$port/health" 2>/dev/null); then break; fi
  kill -0 "$pid"
  sleep 0.2
done
echo "$body"
case "$body" in *'"status":"ok"'*) ;; *) echo "smoke: unexpected /health body" >&2; exit 1 ;; esac
trap - EXIT
kill -TERM "$pid"
wait "$pid"
