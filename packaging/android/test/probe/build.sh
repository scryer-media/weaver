#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Builds the network probe APK (debug-signed with the local test key).
# Usage: build.sh <output.apk>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../../.." && pwd)
sdk=${ANDROID_HOME:?"Set ANDROID_HOME"}
ndk=${ANDROID_NDK_HOME:-$sdk/ndk/29.0.14206865}
tools="$sdk/build-tools/36.0.0"
platform="$sdk/platforms/android-36/android.jar"
case "$(uname -s)" in Darwin) host=darwin-x86_64 ;; *) host=linux-x86_64 ;; esac
bin="$ndk/toolchains/llvm/prebuilt/$host/bin"
out=${1:?"Usage: build.sh <output.apk>"}
stage=$(mktemp -d "${TMPDIR:-/tmp}/netprobe.XXXXXX")
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage"/{classes,lib/arm64-v8a,lib/armeabi-v7a}
"$bin/aarch64-linux-android29-clang" -O2 -Wall -Wl,-z,max-page-size=16384 -o "$stage/lib/arm64-v8a/libnetprobe.so" "$here/netprobe.c"
"$bin/armv7a-linux-androideabi29-clang" -O2 -Wall -o "$stage/lib/armeabi-v7a/libnetprobe.so" "$here/netprobe.c"
"$bin/aarch64-linux-android29-clang" -O2 -Wall -Wl,-z,max-page-size=16384 -o "$stage/lib/arm64-v8a/libfstest.so" "$here/fstest.c"
"$bin/armv7a-linux-androideabi29-clang" -O2 -Wall -o "$stage/lib/armeabi-v7a/libfstest.so" "$here/fstest.c"
"$tools/aapt2" link -I "$platform" --manifest "$here/AndroidManifest.xml" -o "$stage/app.apk"
javac --release 11 -classpath "$platform" -d "$stage/classes" "$here"/src/*.java
jar cf "$stage/classes.jar" -C "$stage/classes" .
"$tools/d8" --min-api 29 --lib "$platform" --output "$stage" "$stage/classes.jar"
(cd "$stage" && zip -q app.apk classes.dex lib/*/*.so)
"$tools/zipalign" -f -P 16 4 "$stage/app.apk" "$stage/aligned.apk"
"$root/packaging/android/build.sh" --debug-key
key="$root/target/android/debug.keystore"
"$tools/apksigner" sign --ks "$key" --ks-key-alias weaverdebug --ks-pass "file:$key.pass" \
    --out "$out" "$stage/aligned.apk"
