#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

# Builds Weaver for the iOS Simulator and starts it on the booted one.
# Usage: build-sim.sh [lib] [app] [install]   (no argument: all three)
set -euo pipefail

export DEVELOPER_DIR="${DEVELOPER_DIR:-/Applications/Xcode.app/Contents/Developer}"

readonly MIN_IOS=17.0
readonly RUST_TARGET=aarch64-apple-ios-sim
readonly BUNDLE_ID=media.scryer.weaver.ios

IOS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ROOT="$(cd "$IOS_DIR/../.." && pwd)"
readonly IOS_DIR ROOT
readonly BUILD="$IOS_DIR/build"
readonly APP="$BUILD/Weaver.app"
readonly LIB="$ROOT/target/$RUST_TARGET/debug/libweaver_app.a"
# The libraries the static library needs, as rustc printed them.
readonly NATIVE_LIBS="$BUILD/native-libs.txt"

die() {
    echo "build-sim: $*" >&2
    exit 1
}

build_lib() {
    local log="$BUILD/lib.log" libs
    mkdir -p "$BUILD"
    rm -f "$NATIVE_LIBS"
    # The C parts of the library target the same iOS as the app.
    (
        cd "$ROOT"
        IPHONEOS_DEPLOYMENT_TARGET="$MIN_IOS" CARGO_TERM_COLOR=never \
            cargo rustc --locked -p weaver --lib --crate-type staticlib \
            --target "$RUST_TARGET" -j 6 -- --print native-static-libs
    ) 2>&1 | tee "$log"
    [[ -f "$LIB" ]] || die "cargo made no $LIB"
    libs="$(sed -n 's/^.*native-static-libs: //p' "$log" | tail -n 1)"
    [[ -n "$libs" ]] || die "cargo printed no native-static-libs line; see $log"
    printf '%s\n' "$libs" > "$NATIVE_LIBS"
}

workspace_version() {
    awk '
        /^\[/ { in_package = ($0 == "[workspace.package]") }
        in_package && /^version[ \t]*=/ { split($0, parts, "\""); print parts[2]; exit }
    ' "$ROOT/Cargo.toml"
}

build_app() {
    local version native
    [[ -f "$LIB" && -f "$NATIVE_LIBS" ]] || die "the server library is not built; run the lib step first"
    version="$(workspace_version)"
    [[ -n "$version" ]] || die "no [workspace.package] version in $ROOT/Cargo.toml"
    read -r -a native < "$NATIVE_LIBS"

    rm -rf "$APP"
    mkdir -p "$APP"
    xcrun --sdk iphonesimulator swiftc \
        -target "arm64-apple-ios$MIN_IOS-simulator" \
        -module-name Weaver -parse-as-library \
        -I "$IOS_DIR/WeaverHost" \
        "$IOS_DIR"/Sources/*.swift \
        "$LIB" "${native[@]}" \
        -framework SwiftUI -framework UIKit -framework WebKit \
        -o "$APP/Weaver"

    xcrun actool "$IOS_DIR/Assets.xcassets" \
        --compile "$APP" \
        --platform iphonesimulator --minimum-deployment-target "$MIN_IOS" \
        --target-device iphone --target-device ipad \
        --output-format human-readable-text --errors --warnings --notices
    # actool can report a problem and still exit with success.
    [[ -f "$APP/Assets.car" ]] || die "actool made no Assets.car"

    cp "$IOS_DIR/Info.plist" "$APP/Info.plist"
    plutil -replace CFBundleShortVersionString -string "$version" "$APP/Info.plist"
    plutil -replace CFBundleVersion -string "$version" "$APP/Info.plist"
    plutil -lint "$APP/Info.plist"
    codesign --force -s - "$APP"
}

install_app() {
    [[ -d "$APP" ]] || die "the app is not built; run the app step first"
    xcrun simctl install booted "$APP"
    xcrun simctl launch booted "$BUNDLE_ID"
}

steps=("$@")
[[ $# -gt 0 ]] || steps=(lib app install)

for step in "${steps[@]}"; do
    case "$step" in
        lib | app | install) ;;
        *) die "unknown step: $step (lib, app, install)" ;;
    esac
done

for step in "${steps[@]}"; do
    case "$step" in
        lib) build_lib ;;
        app) build_app ;;
        install) install_app ;;
    esac
done
