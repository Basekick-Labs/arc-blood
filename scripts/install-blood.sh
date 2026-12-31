#!/bin/sh
# Installs the Blood release pinned in workspace.blood into ~/.blood, checking its SHA-256
# against the sums below (not only against the sums file of the same release).
set -eu
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
version=$(sed -n 's/^ *toolchain: "\(.*\)"$/\1/p' "$root/workspace.blood")
case "$version $(uname -sm)" in
  "0.0.28 Darwin arm64")  host=macos-arm64;  sum=67037f4b13d6e8eacfd9f320dac2a02f9f6fe393263bed06d02ba281db2d9ee1 ;;
  "0.0.28 Linux x86_64")  host=linux-x86_64; sum=6722f48ec0407017595c0539682077132385607710f1657e3766884a6483365b ;;
  "0.0.28 Linux aarch64") host=linux-arm64;  sum=657610f36a2c0b04148a651f2f1308f58ef304e11f2991a4b7e0ad2207db1bce ;;
  *) echo "install-blood: no pinned checksum for Blood $version on $(uname -sm)" >&2; exit 1 ;;
esac
dest="$HOME/.blood/toolchains/v$version"
if [ ! -x "$dest/blood" ]; then
  asset="blood-$version-$host.tar.gz"
  mkdir -p "$HOME/.blood/toolchains" "$HOME/.blood/bin"
  tmp=$(mktemp -d "$HOME/.blood/toolchains/.stage.XXXXXX")
  trap 'chmod -R u+w "$tmp"; rm -rf "$tmp"' EXIT
  curl -fsSL --retry 3 -o "$tmp/$asset" "https://github.com/anomalyco/blood/releases/download/v$version/$asset"
  if command -v sha256sum >/dev/null 2>&1; then got=$(sha256sum "$tmp/$asset"); else got=$(shasum -a 256 "$tmp/$asset"); fi
  got=${got%% *}
  if [ "$got" != "$sum" ]; then echo "install-blood: SHA-256 mismatch for $asset: $got" >&2; exit 1; fi
  mkdir "$tmp/x"
  tar -xzf "$tmp/$asset" -C "$tmp/x"
  # A leftover or a parallel install: never move into an existing directory.
  if [ -e "$dest" ]; then
    [ -x "$dest/blood" ] || { echo "install-blood: $dest exists but has no blood in it; remove it first" >&2; exit 1; }
  else
    mv "$tmp/x" "$dest"
  fi
fi
mkdir -p "$HOME/.blood/bin"
[ -e "$HOME/.blood/bin/blood" ] || ln -sf "$dest/blood" "$HOME/.blood/bin/blood"
"$dest/blood" --version
