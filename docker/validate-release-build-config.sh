#!/bin/sh

# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

set -eu

config_only=false
if [ "${1:-}" = "--config-only" ]; then
    config_only=true
    shift
fi

workflow_file=${1:-.github/workflows/deploy.yml}

if [ ! -f "$workflow_file" ]; then
    printf 'Release workflow not found: %s\n' "$workflow_file" >&2
    exit 1
fi

release_job=$(awk '
    /^  docker-publish:$/ { in_job = 1 }
    in_job && /^  [[:alnum:]_-]+:$/ && $0 != "  docker-publish:" { exit }
    in_job { print }
' "$workflow_file")

if [ -z "$release_job" ]; then
    printf 'docker-publish job was not found in %s\n' "$workflow_file" >&2
    exit 1
fi

workflow_value() {
    key=$1
    value=$(printf '%s\n' "$release_job" | awk -v key="$key" '
        $0 ~ "^[[:space:]]*" key ":[[:space:]]*" {
            sub("^[[:space:]]*" key ":[[:space:]]*", "")
            print
        }
    ')
    count=$(printf '%s\n' "$value" | awk 'NF { count += 1 } END { print count + 0 }')
    if [ "$count" -ne 1 ]; then
        printf 'Expected exactly one docker-publish %s setting; found %s\n' "$key" "$count" >&2
        exit 1
    fi
    printf '%s\n' "$value"
}

context=$(workflow_value context)
dockerfile=$(workflow_value file)
platforms=$(workflow_value platforms)
push=$(workflow_value push)
provenance=$(workflow_value provenance)
sbom=$(workflow_value sbom)

[ "$context" = "docker-ctx" ] || {
    printf 'docker-publish context must be docker-ctx; found %s\n' "$context" >&2
    exit 1
}
[ "$dockerfile" = "docker/weaver.Dockerfile" ] || {
    printf 'docker-publish file must be docker/weaver.Dockerfile; found %s\n' "$dockerfile" >&2
    exit 1
}
[ "$platforms" = "linux/amd64,linux/arm64,linux/arm/v7,linux/386" ] || {
    printf 'docker-publish platforms must cover linux/amd64, linux/arm64, linux/arm/v7 and linux/386; found %s\n' "$platforms" >&2
    exit 1
}
[ "$push" = "true" ] || {
    printf 'docker-publish must push the release image; found %s\n' "$push" >&2
    exit 1
}
[ "$sbom" = "true" ] || {
    printf 'docker-publish must emit an SBOM; found %s\n' "$sbom" >&2
    exit 1
}

if [ "$config_only" = true ]; then
    exit 0
fi

check_dir=$(mktemp -d)
cleanup() {
    rm -rf -- "$check_dir"
}
trap cleanup EXIT HUP INT TERM

for arch in amd64 arm64 arm 386; do
    mkdir -p "$check_dir/$arch"
    touch "$check_dir/$arch/weaver"
done
cp "$dockerfile" "$check_dir/Dockerfile"
cp docker/entrypoint.sh "$check_dir/"

docker buildx build \
    --check \
    --platform "$platforms" \
    --provenance "$provenance" \
    --sbom="$sbom" \
    --file "$check_dir/Dockerfile" \
    "$check_dir"
