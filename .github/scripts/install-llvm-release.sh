#!/usr/bin/env bash
# Installs an LLVM release toolchain from the llvm-project GitHub release and
# prints its bin directory. Used where no package of rustc's LLVM exists
# (macOS, Windows on Arm). The archive must match the pinned byte size and
# SHA-256 digest before anything in it is unpacked.
#
# Usage: install-llvm-release.sh <version> <archive> <sha256> <size> <dest>
set -euo pipefail

if [ "$#" -ne 5 ]; then
  echo "usage: $0 <version> <archive> <sha256> <size> <dest>" >&2
  exit 2
fi
version="$1"
archive="$2"
expected_sha256="$3"
expected_size="$4"
dest="$5"

if [ -z "$expected_sha256" ] || [ -z "$expected_size" ]; then
  echo "no pinned digest for ${archive}" >&2
  exit 1
fi

# The LLVM inside rustc and the release must share a major version: lld reads
# both compilers' bitcode, and LLVM only reads its own or older bitcode.
rustc_major="$(rustc -vV | sed -n 's/^LLVM version: \([0-9]*\).*/\1/p')"
if [ "${version%%.*}" != "$rustc_major" ]; then
  echo "LLVM ${version} does not match rustc's LLVM ${rustc_major}" >&2
  exit 1
fi

mkdir -p "$dest"
download="${dest}/${archive}"
curl -fsSL --retry 3 -o "$download" \
  "https://github.com/llvm/llvm-project/releases/download/llvmorg-${version}/${archive}"

actual_size="$(wc -c < "$download" | tr -d ' ')"
if [ "$actual_size" != "$expected_size" ]; then
  echo "${archive} is ${actual_size} bytes, expected ${expected_size}" >&2
  exit 1
fi
if command -v sha256sum > /dev/null; then
  actual_sha256="$(sha256sum "$download" | cut -d' ' -f1)"
else
  actual_sha256="$(shasum -a 256 "$download" | cut -d' ' -f1)"
fi
if [ "$actual_sha256" != "$expected_sha256" ]; then
  echo "${archive} has SHA-256 ${actual_sha256}, expected ${expected_sha256}" >&2
  exit 1
fi

case "$archive" in
  # The release archives are compressed with a 1 GiB window, past zstd's
  # default decoding limit.
  *.tar.zst) zstd -dc --long=31 "$download" | tar -xf - -C "$dest" ;;
  *.tar.xz) tar -xJf "$download" -C "$dest" ;;
  *)
    echo "unsupported archive ${archive}" >&2
    exit 1
    ;;
esac
rm -f "$download"

bin="${dest}/${archive%.tar.*}/bin"
if [ ! -d "$bin" ]; then
  echo "${archive} did not unpack to ${bin}" >&2
  exit 1
fi
printf '%s\n' "$bin"
