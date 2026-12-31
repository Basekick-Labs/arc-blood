#!/bin/sh
# Starts the built server, checks /health and stops it. ARC_SMOKE_PORT overrides the port, which
# otherwise depends on the process id, so that parallel checkouts rarely collide.
set -eu
bin=${1:-target/arc}
port=${ARC_SMOKE_PORT:-$((20000 + $$ % 20000))}
ARC_SERVER_PORT=$port "$bin" &
pid=$!
body=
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
