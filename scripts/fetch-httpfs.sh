#!/bin/sh
# Downloads DuckDB's signed httpfs extension into target/, next to the server, and checks its SHA-256.
# The server needs it for S3. The version must be that of scripts/fetch-duckdb.sh.
set -eu
version=1.5.6
case "$(uname -sm)" in
  "Darwin arm64")  platform=osx_arm64;   sum=b9f9ca8e64d913a80d6666a370e0e518ee4cc8ecb9990a2b9d2273204d8caad4 ;;
  "Linux x86_64")  platform=linux_amd64; sum=19e6906934a845487c96f9c94beee250c71e32bb9be260eb27ad96939a1df5f0 ;;
  "Linux aarch64") platform=linux_arm64; sum=b18472a0e85cbf15ca4ebbe335173f87b62a074cd0f26072d4c756205c6239d0 ;;
  *) echo "fetch-httpfs: unsupported platform: $(uname -sm)" >&2; exit 1 ;;
esac
dir=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)/target
file="$dir/httpfs.duckdb_extension"
if [ -f "$file" ] && [ "$(cat "$file.sha256" 2>/dev/null || true)" = "$sum" ]; then exit 0; fi
mkdir -p "$dir"
tmp=$(mktemp -d "$dir/httpfs.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 3 -o "$tmp/x.gz" "https://extensions.duckdb.org/v$version/$platform/httpfs.duckdb_extension.gz"
if command -v sha256sum >/dev/null 2>&1; then got=$(sha256sum "$tmp/x.gz"); else got=$(shasum -a 256 "$tmp/x.gz"); fi
got=${got%% *}
if [ "$got" != "$sum" ]; then echo "fetch-httpfs: SHA-256 mismatch for $platform: $got" >&2; exit 1; fi
gunzip "$tmp/x.gz"
rm -f "$file.sha256"
mv "$tmp/x" "$file"
printf '%s\n' "$sum" > "$file.sha256"
echo "fetch-httpfs: httpfs for DuckDB $version is in $file"
