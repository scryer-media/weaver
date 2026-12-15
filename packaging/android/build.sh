#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Local arm64 prototype. Requires the pinned Rust toolchain with the
# aarch64-linux-android target, Node, JDK, CMake, make, and Android SDK tools.
# Set ANDROID_HOME and ANDROID_NDK_HOME to the installed SDK and NDK.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
sdk=${ANDROID_HOME:?"Set ANDROID_HOME to the Android SDK"}
ndk=${ANDROID_NDK_HOME:?"Set ANDROID_NDK_HOME to the Android NDK"}
tools="$sdk/build-tools/35.0.0"
platform="$sdk/platforms/android-35/android.jar"
case "$(uname -s)" in
    Darwin) host=darwin-x86_64 ;;
    Linux) host=linux-x86_64 ;;
    *) echo "Build the Android prototype on macOS or Linux" >&2; exit 1 ;;
esac
bin="$ndk/toolchains/llvm/prebuilt/$host/bin"
target=aarch64-linux-android
android="$root/packaging/android"
export CARGO_TARGET_DIR="$root/target/android-cargo"
out="$root/target/android"
mkdir -p "$out"
stage=$(mktemp -d "$out/stage.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
for tool in "$bin/aarch64-linux-android29-clang" "$bin/llvm-strip" "$tools"/{aapt2,d8,zipalign,apksigner}; do
    test -x "$tool" || { echo "Missing build tool $tool" >&2; exit 1; }
done
test -f "$platform" || { echo "Missing platform $platform" >&2; exit 1; }
if [[ -n "${JAVA_HOME:-}" ]]; then export PATH="$JAVA_HOME/bin:$PATH"; fi
if command -v rustup >/dev/null; then
    rustc_path=$(rustup which rustc)
    export PATH="${rustc_path%/*}:$PATH"
fi

(cd apps/weaver-web && npm ci --no-audit --no-fund && npm run build)
export CC_aarch64_linux_android="$bin/aarch64-linux-android29-clang"
export CXX_aarch64_linux_android="$bin/aarch64-linux-android29-clang++"
export AR_aarch64_linux_android="$bin/llvm-ar"
export RANLIB_aarch64_linux_android="$bin/llvm-ranlib"
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$CC_aarch64_linux_android"
# POSIX native dependencies may still request libgcc's unwinder by its old
# name. Current NDKs supply those symbols in LLVM libunwind.
mkdir -p "$out/compat"
# jemalloc's configure searches for target-prefixed tools independently of
# Cargo. The macOS system archiver otherwise drops ELF object members.
ln -sf "$bin/llvm-ar" "$out/compat/$target-ar"
ln -sf "$bin/llvm-ranlib" "$out/compat/$target-ranlib"
export PATH="$out/compat:$PATH"
echo 'INPUT(-lunwind)' > "$out/compat/libgcc.a"
export CARGO_ENCODED_RUSTFLAGS
CARGO_ENCODED_RUSTFLAGS=$(printf '%s\037' "-Lnative=$out/compat" "-Clink-arg=-Wl,-z,max-page-size=16384" "--remap-path-prefix=$HOME=/build")
CARGO_ENCODED_RUSTFLAGS=${CARGO_ENCODED_RUSTFLAGS%$'\037'}
export CFLAGS_aarch64_linux_android="-ffile-prefix-map=$HOME=/build"
export CXXFLAGS_aarch64_linux_android="$CFLAGS_aarch64_linux_android"
export JEMALLOC_SYS_WITH_LG_PAGE=14
cargo build --locked --profile rc --target "$target" -p weaver --bin weaver

mkdir -p "$stage"/{classes,res/drawable-nodpi,lib/arm64-v8a}
cp -R "$android/res/." "$stage/res/"
cp apps/weaver-web/public/app-icon-dark-192.png "$stage/res/drawable-nodpi/weaver.png"
"$tools/aapt2" compile --dir "$stage/res" -o "$stage/resources.zip"
"$tools/aapt2" link -I "$platform" --manifest "$android/AndroidManifest.xml" \
    --java "$stage/generated" -o "$stage/app.apk" "$stage/resources.zip"
javac --release 8 -classpath "$platform" -d "$stage/classes" "$android"/src/*.java \
    "$stage/generated/media/scryer/weaver/R.java"
jar cf "$stage/classes.jar" -C "$stage/classes" .
"$tools/d8" --min-api 29 --lib "$platform" --output "$stage" "$stage/classes.jar"

# Android installs this APK-owned executable in nativeLibraryDir. It must
# never be unpacked and executed from writable application data.
"$bin/llvm-strip" -o "$stage/lib/arm64-v8a/libweaver.so" "$CARGO_TARGET_DIR/$target/rc/weaver"
(cd "$stage" && zip -q app.apk classes.dex lib/arm64-v8a/libweaver.so)
"$tools/zipalign" -f -P 16 4 "$stage/app.apk" "$stage/aligned.apk"
if [[ ! -e "$out/prototype.keystore" ]]; then
    (umask 077 && keytool -genkeypair -keystore "$out/prototype.keystore" -storepass android \
        -alias prototype -keypass android -keyalg RSA -keysize 2048 -validity 3650 \
        -dname "CN=Weaver Local Prototype")
fi
"$tools/apksigner" sign --ks "$out/prototype.keystore" --ks-key-alias prototype \
    --ks-pass pass:android --out "$stage/weaver.apk" "$stage/aligned.apk"
"$tools/apksigner" verify "$stage/weaver.apk"
mv "$stage/weaver.apk" "$out/weaver.apk"
echo "$out/weaver.apk"
