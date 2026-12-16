#!/usr/bin/env bash
# Downloads the MongoDB Community server binaries used by the integration
# tests into ~/.local/mongodb (override with MONGODB_DIR), verifying the
# published SHA-256 checksum.
set -euo pipefail
VERSION=${MONGODB_VERSION:-8.0.40}
DIR=${MONGODB_DIR:-$HOME/.local/mongodb}

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64)  file="mongodb-linux-x86_64-ubuntu2404-$VERSION.tgz" ;;
  Linux-aarch64) file="mongodb-linux-aarch64-ubuntu2404-$VERSION.tgz" ;;
  Darwin-arm64)  file="mongodb-macos-arm64-$VERSION.tgz" ;;
  Darwin-x86_64) file="mongodb-macos-x86_64-$VERSION.tgz" ;;
  *) echo "unsupported platform $(uname -s)-$(uname -m)" >&2; exit 1 ;;
esac
case "$file" in
  *macos*) url="https://fastdl.mongodb.org/osx/$file" ;;
  *)       url="https://fastdl.mongodb.org/linux/$file" ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
echo "downloading $url"
curl -fsSL -o "$tmp/$file" "$url"
curl -fsSL -o "$tmp/$file.sha256" "$url.sha256"
want=$(awk '{print $1}' "$tmp/$file.sha256")
got=$( (sha256sum "$tmp/$file" 2>/dev/null || shasum -a 256 "$tmp/$file") | awk '{print $1}')
if [[ "$want" != "$got" ]]; then
  echo "checksum mismatch for $file: want $want, got $got" >&2
  exit 1
fi
mkdir -p "$DIR"
tar -C "$DIR" --strip-components=1 -xzf "$tmp/$file"
"$DIR/bin/mongod" --version | head -1
echo "installed to $DIR (the tests find it automatically; or set SHARDSHIM_MONGOD)"
