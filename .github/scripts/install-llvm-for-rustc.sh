#!/usr/bin/env bash
# Installs clang, lld and the LLVM archiver whose major version matches the
# LLVM inside the active rustc. Cross-language LTO hands clang's bitcode and
# rustc's bitcode to one lld link, which needs both from the same LLVM major.
# The distribution archive trails rustc's LLVM, so the packages come from
# apt.llvm.org for this runner's release.
set -euo pipefail

major="$(rustc -vV | sed -n 's/^LLVM version: \([0-9]*\).*/\1/p')"
if [ -z "$major" ]; then
  echo "rustc -vV did not report an LLVM version" >&2
  exit 1
fi
. /etc/os-release

# apt.llvm.org's signing key is pinned by its full primary-key fingerprint. The
# download must hold exactly that one primary key, or the keyring is never written.
expected_fingerprint=6084F3CF814B57C1CF12EFD515CF4D18AF4F7421
keyring=/usr/share/keyrings/apt-llvm.gpg
key_dir="$(mktemp -d)"
trap 'rm -rf "$key_dir"' EXIT
curl -fsSL https://apt.llvm.org/llvm-snapshot.gpg.key -o "$key_dir/llvm-snapshot.gpg.key"
actual_fingerprint="$(GNUPGHOME="$key_dir" gpg --batch --show-keys --with-colons "$key_dir/llvm-snapshot.gpg.key" \
  | awk -F: '$1 == "pub" { primary = 1; next } primary && $1 == "fpr" { print $10; primary = 0 }')"
if [ "$actual_fingerprint" != "$expected_fingerprint" ]; then
  echo "apt.llvm.org signing key fingerprint is '${actual_fingerprint}', expected ${expected_fingerprint}" >&2
  exit 1
fi
sudo gpg --batch --yes --dearmor -o "$keyring" "$key_dir/llvm-snapshot.gpg.key"
echo "deb [signed-by=${keyring}] https://apt.llvm.org/${VERSION_CODENAME}/ llvm-toolchain-${VERSION_CODENAME}-${major} main" \
  | sudo tee /etc/apt/sources.list.d/apt-llvm.list >/dev/null
sudo apt-get update
sudo apt-get install -y --no-install-recommends "clang-${major}" "lld-${major}" "llvm-${major}"
"clang-${major}" --version
