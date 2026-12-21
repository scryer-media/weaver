#!/bin/sh

# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

set -eu

ARTIFACTS_DIR=${1:?artifacts directory is required}
CONTEXT_DIR=${2:?context directory is required}
shift 2

# amd64 and arm64 always; any further arguments name the 32-bit layers to add
# (arm, 386), each by its Docker TARGETARCH.
ARCHES="amd64 arm64 $*"

rm -rf "$CONTEXT_DIR" docker-build

for arch in $ARCHES; do
    case "$arch" in
        amd64) package=x86_64 ;;
        arm64) package=arm64 ;;
        arm) package=armv7 ;;
        386) package=i686 ;;
        *)
            printf 'unknown container architecture: %s\n' "$arch" >&2
            exit 1
            ;;
    esac
    mkdir -p "$CONTEXT_DIR/$arch" "docker-build/$arch"
    tar -xzf "$ARTIFACTS_DIR/weaver-linux-$package-portable.tar.gz" -C "docker-build/$arch"
    install -m 0755 "docker-build/$arch/weaver" "$CONTEXT_DIR/$arch/weaver"
    test -x "$CONTEXT_DIR/$arch/weaver"
done

cp docker/entrypoint.sh "$CONTEXT_DIR/"
