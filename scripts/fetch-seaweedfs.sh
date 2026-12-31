#!/bin/sh
# Downloads the pinned SeaweedFS for the conformance cases on S3 to target/weed and checks its SHA-256.
set -eu
version=4.53
case "$(uname -sm)" in
  "Darwin arm64")  asset=darwin_arm64.tar.gz; sum=152a89d83e66372cc50c25d67e67a51ab295efbf85b88c139ca9965adc369b6f ;;
  "Linux x86_64")  asset=linux_amd64.tar.gz;  sum=d1a7dec9f48d8b33895a0ea8951971defc2dc5312906dcc76fa5a5f74a6ee90d ;;
  "Linux aarch64") asset=linux_arm64.tar.gz;  sum=2eee359ed0ce8a70b711b30162fadda0cd4ea818e13c73d2f156a76f9359717d ;;
  *) echo "fetch-seaweedfs: unsupported platform: $(uname -sm)" >&2; exit 1 ;;
esac
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 3 -o "$tmp/$asset" "https://github.com/seaweedfs/seaweedfs/releases/download/$version/$asset"
if command -v sha256sum >/dev/null 2>&1; then got=$(sha256sum "$tmp/$asset"); else got=$(shasum -a 256 "$tmp/$asset"); fi
got=${got%% *}
if [ "$got" != "$sum" ]; then echo "fetch-seaweedfs: SHA-256 mismatch for $asset: $got" >&2; exit 1; fi
mkdir -p "$root/target"
tar -xzf "$tmp/$asset" -C "$tmp" weed
mv "$tmp/weed" "$root/target/weed"
"$root/target/weed" version | head -1
