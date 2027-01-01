#!/usr/bin/env bash
# Runs ClusterFuzzLite's fuzzers, in the image its run_fuzzers action uses.
#
# The action prints a failing input to the log and uploads it as a
# `crashes-<target>` artifact, and has no setting for either. Run from here,
# the container has no credentials for uploading artifacts, so it can only
# leave its results in the workspace, and run-fuzz.sh holds its output.
#
# usage: cflite-run.sh
#   MODE, SANITIZER, FUZZ_SECONDS, GITHUB_TOKEN and the optional
#   REPORT_TIMEOUTS and PARALLEL_FUZZING are ClusterFuzzLite's own settings.
set -euo pipefail
image=gcr.io/oss-fuzz-base/clusterfuzzlite-run-fuzzers:v1

exec docker run --rm \
  -v /var/run/docker.sock:/var/run/docker.sock \
  -v "$GITHUB_WORKSPACE:/github/workspace" \
  -v "$GITHUB_EVENT_PATH:/github/workflow/event.json:ro" \
  -w /github/workspace \
  -e GITHUB_WORKSPACE=/github/workspace \
  -e GITHUB_EVENT_PATH=/github/workflow/event.json \
  -e GITHUB_ACTOR -e GITHUB_API_URL -e GITHUB_BASE_REF -e GITHUB_EVENT_NAME \
  -e GITHUB_REF -e GITHUB_REPOSITORY -e GITHUB_SERVER_URL -e GITHUB_SHA \
  -e GITHUB_TOKEN \
  -e CFL_PLATFORM=github -e LANGUAGE=rust -e LOW_DISK_SPACE=true \
  -e MODE -e SANITIZER -e FUZZ_SECONDS -e REPORT_TIMEOUTS -e PARALLEL_FUZZING \
  "$image"
