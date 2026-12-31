#!/bin/sh
# Builds the server for CI and prints its size and the time, so that a change that makes it grow is noticed.
set -eu
cd "$(dirname "$0")/.."
mkdir -p target
began=$(date +%s)
blood build arc.main -o target/arc
line="The server: $(($(wc -c < target/arc) / 1000000)) MB, built in $(($(date +%s) - began)) s"
echo "$line"
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then echo "$line" >> "$GITHUB_STEP_SUMMARY"; fi
