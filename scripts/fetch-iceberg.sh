#!/bin/sh
# For pkg/iceberg_steps/check.py, a test: DuckDB's signed extensions `avro` and `iceberg`, and PyIceberg.
# The extensions come over HTTPS and must have the SHA-256 below. PyIceberg and all that it needs must have the hashes in
# its requirements file. What was downloaded before (CI keeps target/iceberg/downloads) is checked again each time.
# The version must be that of scripts/fetch-duckdb-cli.sh.
set -eu
version=1.5.6
case "$(uname -sm)" in
  "Darwin arm64")  platform=osx_arm64
    avro=64ae369ce8fffa4006232e4228a88254e16ab0d843fb8022ff22ede347c6b1b2
    iceberg=48766dd86177c1e4b163618b9d8f81639e9907ec0d5513fc309fdf6f4445a3cb ;;
  "Linux x86_64")  platform=linux_amd64
    avro=ba5fe5d85de029f9398e9747baa912adfc335740b345f57cdc8d8069a7dfc499
    iceberg=ed140567c919269f2a175fed5f0455c707d7af6489459d46f32ae9e4362f0076 ;;
  "Linux aarch64") platform=linux_arm64
    avro=57141f6bb0aa55f7af2d92f73a8defab606091175cb204849f602ae922c0fb3d
    iceberg=62dfc3a9a82c6da8cf9a727bd641f0eb83f7a227885419ecd7ebcc74ac3dac64 ;;
  *) echo "fetch-iceberg: unsupported platform: $(uname -sm)" >&2; exit 1 ;;
esac
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
dir="$root/target/iceberg"
wants="$root/pkg/iceberg_steps/requirements.txt"
mkdir -p "$dir/downloads/wheels"

sum_of() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

fetch() {
  file="$dir/downloads/$1-$version-$platform.gz"
  if [ ! -f "$file" ] || [ "$(sum_of "$file")" != "$2" ]; then
    curl -fsSL --retry 3 -o "$file.part" "https://extensions.duckdb.org/v$version/$platform/$1.duckdb_extension.gz"
    got=$(sum_of "$file.part")
    if [ "$got" != "$2" ]; then echo "fetch-iceberg: SHA-256 mismatch for $1 on $platform: $got" >&2; exit 1; fi
    mv "$file.part" "$file"
  fi
  gunzip -c "$file" > "$dir/$1.duckdb_extension"
}
fetch avro "$avro"
fetch iceberg "$iceberg"

python3 -m venv --clear "$dir/python"
pip() { "$dir/python/bin/python" -m pip --disable-pip-version-check --quiet "$@"; }
# Without the network first: pip compares each wheel with the hashes, wherever it comes from.
if ! pip install --no-index --find-links "$dir/downloads/wheels" --only-binary :all: --require-hashes -r "$wants" 2>"$dir/pip.log"; then
  echo "fetch-iceberg: not all wheels are here and good, fetching them" >&2
  pip download --only-binary :all: --require-hashes -r "$wants" -d "$dir/downloads/wheels"
  pip install --no-index --find-links "$dir/downloads/wheels" --only-binary :all: --require-hashes -r "$wants"
fi
echo "fetch-iceberg: DuckDB $version's avro and iceberg, and PyIceberg, are in $dir"
