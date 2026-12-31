#!/bin/sh
# Downloads the pinned DuckDB CLI for the conformance harness to target/duckdb-cli and checks its SHA-256.
set -eu
version=1.5.6
case "$(uname -sm)" in
  "Darwin arm64")  asset=duckdb_cli-osx-arm64.zip;   sum=8e0f6825653f8d057922e6147db920bebf072cb41f4b041fd35521c18d7d126e ;;
  "Linux x86_64")  asset=duckdb_cli-linux-amd64.zip; sum=6e89deac1ebbc36eed0291caf8b567b030c7b86ac35998f71854e22b3c5d5e2f ;;
  "Linux aarch64") asset=duckdb_cli-linux-arm64.zip; sum=c544e92c9b7c31fc53c2139802cabd8e2d1b2b3e3f933117f31611239c1402db ;;
  *) echo "fetch-duckdb-cli: unsupported platform: $(uname -sm)" >&2; exit 1 ;;
esac
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
sum_of() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1; }
# CI keeps this directory. What is in it is checked like a new download.
kept="${DUCKDB_CLI_DOWNLOADS:-}"
if [ -n "$kept" ] && [ -f "$kept/$asset" ] && [ "$(sum_of "$kept/$asset")" = "$sum" ]; then cp "$kept/$asset" "$tmp/$asset"; else
  curl -fsSL --retry 3 -o "$tmp/$asset" "https://github.com/duckdb/duckdb/releases/download/v$version/$asset"
fi
got=$(sum_of "$tmp/$asset")
if [ "$got" != "$sum" ]; then echo "fetch-duckdb-cli: SHA-256 mismatch for $asset: $got" >&2; exit 1; fi
unzip -q "$tmp/$asset" -d "$tmp/x"
mkdir -p "$root/target"
if [ -n "$kept" ]; then mkdir -p "$kept"; cp "$tmp/$asset" "$kept/$asset"; fi
mv "$tmp/x/duckdb" "$root/target/duckdb-cli"
"$root/target/duckdb-cli" --version
