#!/usr/bin/env bash
set -euo pipefail

version="${FERRICSTORE_VERSION:-0.2.17}"
cache_root="${FERRICSTORE_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/ferricstore2}"

if [ -n "${FERRICSTORE_BINARY:-}" ]; then
  if [ ! -x "$FERRICSTORE_BINARY" ]; then
    echo "FERRICSTORE_BINARY is not executable: $FERRICSTORE_BINARY" >&2
    exit 1
  fi
  printf '%s\n' "$FERRICSTORE_BINARY"
  exit 0
fi

case "$version" in
  0.2.17) ;;
  *)
    echo "unsupported FERRICSTORE_VERSION: $version (pinned to 0.2.17)" >&2
    exit 1
    ;;
esac

os="$(uname -s)"
arch="$(uname -m)"
case "$os:$arch" in
  Linux:x86_64|Linux:amd64)
    platform="linux-x64"
    expected_sha256="44d339b9c078e80094b7c913dd74d457ba94ef4b19f0607218b28d474d3351b0"
    ;;
  Linux:aarch64|Linux:arm64)
    platform="linux-arm64"
    expected_sha256="ff10e8c7c29c35ff45ce2760dbe4ab33f70991533d6970c02f02119c80bce3fb"
    ;;
  Darwin:arm64|Darwin:aarch64)
    platform="darwin-arm64"
    expected_sha256="9aa4dda45d706ce1f0cf7cc487d08b529b9eb5017b1b521f6f2a144377789746"
    ;;
  Darwin:x86_64|Darwin:amd64)
    platform="darwin-x64"
    expected_sha256="82923f77740c5f6aa7a13191b7559825867390bcb6ce4857880547914438bf72"
    ;;
  *)
    echo "unsupported platform for ferricstore2 v${version}: ${os}/${arch}" >&2
    exit 1
    ;;
esac

install_dir="${cache_root}/v${version}-${platform}"
binary_path="${install_dir}/ferricstore2"
stamp_path="${install_dir}/.archive.sha256"

if [ -x "$binary_path" ] && [ -f "$stamp_path" ] && [ "$(cat "$stamp_path")" = "$expected_sha256" ]; then
  printf '%s\n' "$binary_path"
  exit 0
fi

for cmd in curl tar mktemp; do
  command -v "$cmd" >/dev/null || {
    echo "$cmd is required to download ferricstore2" >&2
    exit 1
  }
done

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    echo "sha256sum or shasum is required to verify ferricstore2" >&2
    exit 1
  fi
}

url="https://github.com/ferricstore/ferricstore2/releases/download/v${version}/ferricstore2-v${version}-${platform}.tar.gz"
tmp_dir="$(mktemp -d "${TMPDIR:-/tmp}/ferricstore2-download.XXXXXX")"
cleanup() {
  rm -rf "$tmp_dir"
}
trap cleanup EXIT

archive="${tmp_dir}/ferricstore2-v${version}-${platform}.tar.gz"
echo "Downloading ferricstore2 v${version} (${platform})..." >&2
curl --fail --location --silent --show-error --retry 3 --output "$archive" "$url"

actual_sha256="$(sha256_file "$archive")"
if [ "$actual_sha256" != "$expected_sha256" ]; then
  echo "SHA-256 mismatch for ferricstore2 v${version} (${platform}): expected ${expected_sha256}, got ${actual_sha256}" >&2
  exit 1
fi

mkdir -p "${tmp_dir}/extract"
tar -xzf "$archive" -C "${tmp_dir}/extract"
extracted_binary="$(find "${tmp_dir}/extract" -type f -name ferricstore2 | head -n 1)"
if [ -z "$extracted_binary" ]; then
  echo "ferricstore2 binary not found inside downloaded archive" >&2
  exit 1
fi

mkdir -p "$install_dir"
staged_binary="${install_dir}/.ferricstore2.tmp.$$"
cp "$extracted_binary" "$staged_binary"
chmod 755 "$staged_binary"
mv -f "$staged_binary" "$binary_path"
printf '%s\n' "$expected_sha256" >"$stamp_path"
printf '%s\n' "$binary_path"
