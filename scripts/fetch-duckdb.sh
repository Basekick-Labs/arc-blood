#!/bin/sh
# Downloads the pinned DuckDB static libraries into pkg/duckdb/vendor and checks their SHA-256.
set -eu
version=1.5.6
case "$(uname -sm)" in
  "Darwin arm64")  asset=static-libs-osx-arm64.zip;   sum=e77c382fba15e3f5c0b3265d12e3a4de534699fdb91bcc9d10d4a857a58103d5 ;;
  "Linux x86_64")  asset=static-libs-linux-amd64.zip; sum=ab3d1d33951b8cb8bdcae740d8e06adf66bfb7ee880a3f7052d7a35088e16d2d ;;
  "Linux aarch64") asset=static-libs-linux-arm64.zip; sum=56249751117a4c04289764e06eb431352ce33fb3f8e2f30401122d4d0e184139 ;;
  *) echo "fetch-duckdb: unsupported platform: $(uname -sm)" >&2; exit 1 ;;
esac
dir=$(CDPATH='' cd -- "$(dirname -- "$0")/../pkg/duckdb" && pwd)
if [ "$(cat "$dir/vendor/.sha256" 2>/dev/null || true)" = "$sum" ]; then exit 0; fi
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 3 -o "$tmp/$asset" "https://github.com/duckdb/duckdb/releases/download/v$version/$asset"
if command -v sha256sum >/dev/null 2>&1; then got=$(sha256sum "$tmp/$asset"); else got=$(shasum -a 256 "$tmp/$asset"); fi
got=${got%% *}
if [ "$got" != "$sum" ]; then echo "fetch-duckdb: SHA-256 mismatch for $asset: $got" >&2; exit 1; fi
rm -rf "$dir/vendor"
mkdir -p "$dir/vendor/include" "$dir/vendor/lib"
unzip -q "$tmp/$asset" -d "$tmp/x"
mv "$tmp/x/duckdb.h" "$dir/vendor/include/"
mv "$tmp"/x/*.a "$dir/vendor/lib/"
printf '%s\n' "$sum" > "$dir/vendor/.sha256"
echo "fetch-duckdb: DuckDB $version is in $dir/vendor"
