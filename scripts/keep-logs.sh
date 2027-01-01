#!/bin/sh
# After a failed kill test: copies the end of each server's log to target/logs, for CI to keep.
# The scripts leave their directory behind when they fail. The log of s3_keys.py stays out: that test
# looks for keys in it, so a failure can mean that there are some.
set -eu
cd "$(dirname "$0")/.."
mkdir -p target/logs
find "${TMPDIR:-/tmp}" /mnt/full /mnt/small -maxdepth 4 -type f \( -name log -o -name server.log -o -name first.log -o -name second.log \) -size +0 2>/dev/null |
  grep -v '/arc-s3-keys-' | while read -r file; do
    tail -c 20000000 "$file" > "target/logs/$(echo "${file#/}" | tr / _).txt" || true
  done || true
ls -l target/logs
