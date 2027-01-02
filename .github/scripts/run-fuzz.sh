#!/usr/bin/env bash
# Runs a fuzz command for a public workflow.
#
# usage: run-fuzz.sh NAME ARTIFACTS COMMAND...
#   NAME       what the log and the kept file call this run
#   ARTIFACTS  the directory the fuzzer writes failing inputs to
#
# A run that finds nothing prints its output when it ends. Once a fuzzer has
# found something, its output describes the input, and a failing input is a
# security report (SECURITY.md) while this log is public: the log then says
# only that the run failed, and keep-fuzz-failure.sh encrypts the output and
# the inputs. A failure before any fuzzer has started, such as a build error,
# is printed.
set -euo pipefail
if [ "$#" -lt 3 ]; then
  echo "usage: $0 NAME ARTIFACTS COMMAND..." >&2
  exit 2
fi
here=$(cd "$(dirname -- "$0")" && pwd)
name=$1
artifacts=$2
shift 2

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
log=$work/$name.log
status=0
env -u FUZZ_AGE_RECIPIENT "$@" >"$log" 2>&1 || status=$?

# What libFuzzer, the sanitizers and a Rust panic print about an input.
report='Test unit written|ERROR: |SUMMARY: |panicked at|Base64: |DEDUP_TOKEN|(crash|leak|oom|timeout|slow-unit)-[0-9a-f]{40}'
if [ "$status" -ne 0 ]; then
  # libFuzzer's first line: from here on, any failure is withheld.
  report="$report|INFO: Seed: "
fi
matched=0
grep -aqE "$report" "$log" || matched=$?
inputs=$(find "$artifacts" -type f 2>/dev/null || true)
if [ "$matched" -eq 1 ] && [ -z "$inputs" ]; then
  cat "$log"
  exit "$status"
fi

# A fuzzer can write a failing input and still exit cleanly.
if [ "$status" -eq 0 ] && grep -qE '/(crash|leak|oom|timeout)-[^/]*$' <<<"$inputs"; then
  status=1
fi
if [ "$status" -ne 0 ]; then
  echo "$name: failed; its output is withheld from this log." >&2
else
  echo "$name: passed; its output describes an input and is withheld from this log." >&2
fi
# ClusterFuzzLite gives each target its own directory.
for dir in "$artifacts"/*/; do
  if [ -n "$(find "$dir" -type f 2>/dev/null)" ]; then
    echo "$name: input kept for target $(basename -- "$dir")." >&2
  fi
done
"$here/keep-fuzz-failure.sh" "$name" "$log" "$artifacts"
exit "$status"
