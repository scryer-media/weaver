#!/usr/bin/env bash
# Encrypts what a failing fuzz run left behind, so that it can be uploaded
# from a public workflow.
#
# usage: keep-fuzz-failure.sh NAME PATH...
#   FUZZ_AGE_RECIPIENT  the age public key to encrypt to
#   FUZZ_RETAIN_DIR     where fuzz-failure-NAME.tar.age is written
#
# Without a key, as in a pull request from a fork, or without `age`, nothing
# is kept. To read a kept file:
#   age -d -i KEY_FILE fuzz-failure-NAME.tar.age | tar -xf -
set -euo pipefail
if [ "$#" -lt 2 ]; then
  echo "usage: $0 NAME PATH..." >&2
  exit 2
fi
name=$1
shift
if [ -z "${FUZZ_RETAIN_DIR:-}" ] || [ -z "${FUZZ_AGE_RECIPIENT:-}" ] || ! command -v age >/dev/null; then
  echo "$name: the failing input was not kept." >&2
  exit 0
fi
members=()
for path in "$@"; do
  if [ -e "$path" ]; then
    members+=(-C "$(cd "$(dirname -- "$path")" && pwd)" "$(basename -- "$path")")
  fi
done
mkdir -p "$FUZZ_RETAIN_DIR"
kept=$FUZZ_RETAIN_DIR/fuzz-failure-$name.tar.age
# Errors can name the input or the key, so they are not shown.
if { tar -cf - "${members[@]}" | age -r "$FUZZ_AGE_RECIPIENT" -o "$kept"; } 2>/dev/null; then
  echo "$name: the output and the failing input are kept, encrypted, as $(basename -- "$kept")." >&2
else
  rm -f "$kept"
  echo "$name: the failing input could not be encrypted and was not kept." >&2
fi
