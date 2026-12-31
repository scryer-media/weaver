#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Builds the Weaver Android app: the web UI, the server for each Android ABI,
# then the Gradle project in apps/weaver-android with the stripped server
# binaries as its native libraries.
#
# Usage: packaging/android/build.sh [options]
#   --release            Release build. Signs with the keystore named by
#                        WEAVER_ANDROID_KEYSTORE, WEAVER_ANDROID_KEYSTORE_PASSWORD,
#                        WEAVER_ANDROID_KEY_ALIAS and WEAVER_ANDROID_KEY_PASSWORD
#                        and refuses to run without all four.
#   --bundle             Also build the Android App Bundle that Google Play
#                        takes, signed with the same key as the APKs.
#   --beta <n>           Name the app's version <version>-beta.<n>, n from 1 to
#                        98. It installs over the last beta, and the release over it.
#   --abi <abi>          arm64-v8a or armeabi-v7a; repeat for both (default both).
#   --prebuilt <dir>     Use <dir>/<abi>/libweaver.so instead of building the
#                        server; the web UI is then not built either.
#   --server-only        Stop after the server: leave each stripped binary at
#                        target/android/server/<abi>/libweaver.so, the layout
#                        --prebuilt takes. Needs no signing key.
#   --cargo-profile <p>  Cargo profile for the server (default rc; release for --release).
#   --skip-web           Reuse the existing apps/weaver-web/dist.
#   --offline            Pass --offline to Gradle.
#   --debug-key          Only create the local debug key, then exit.
#
# Requires the pinned Rust toolchain with the Android targets, Node, JDK 21,
# Gradle, and the Android SDK with NDK 29.0.14206865 and build-tools 36.0.0.
# ANDROID_HOME names the SDK; ANDROID_NDK_HOME defaults to that NDK in it.
# Output: target/android/weaver-<variant>-<abi|universal>.apk
#         target/android/weaver-<variant>.aab with --bundle
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
out="$root/target/android"
ndk_version=29.0.14206865
build_tools_version=36.0.0
api=29

variant=debug
abis=()
prebuilt=
cargo_profile=
skip_web=0
gradle_flags=()
debug_key_only=0
bundle=0
server_only=0
while (($#)); do
    case "$1" in
        --release) variant=release ;;
        --bundle) bundle=1 ;;
        --beta)
            [[ ${2:-} =~ ^[1-9][0-9]?$ && $2 -le 98 ]] || { echo "--beta needs a number from 1 to 98" >&2; exit 2; }
            gradle_flags+=("-PweaverBeta=$2"); shift ;;
        --abi) abis+=("${2:?--abi needs a value}"); shift ;;
        --prebuilt) prebuilt=${2:?--prebuilt needs a directory}; shift ;;
        --cargo-profile) cargo_profile=${2:?--cargo-profile needs a value}; shift ;;
        --skip-web) skip_web=1 ;;
        --server-only) server_only=1 ;;
        --offline) gradle_flags+=(--offline) ;;
        --debug-key) debug_key_only=1 ;;
        -h|--help) sed -n '2,31p' "$0"; exit 0 ;;
        *) echo "Unknown option $1" >&2; exit 2 ;;
    esac
    shift
done
((${#abis[@]})) || abis=(arm64-v8a armeabi-v7a)
for abi in "${abis[@]}"; do
    case "$abi" in
        arm64-v8a|armeabi-v7a) ;;
        *) echo "Unsupported ABI $abi (arm64-v8a or armeabi-v7a)" >&2; exit 2 ;;
    esac
done
[[ -n "$cargo_profile" ]] || { [[ $variant == release ]] && cargo_profile=release || cargo_profile=rc; }

if [[ -n "${JAVA_HOME:-}" ]]; then export PATH="$JAVA_HOME/bin:$PATH"; fi
mkdir -p "$out"

# The debug key is generated on this machine and never leaves target/. Its
# password is random and kept beside it, so no fixed secret exists anywhere.
debug_key="$out/debug.keystore"
ensure_debug_key() {
    [[ -e "$debug_key" ]] && return
    command -v keytool >/dev/null || { echo "keytool not found; set JAVA_HOME" >&2; exit 1; }
    (
        umask 077
        od -An -tx1 -N24 /dev/urandom | tr -d ' \n' > "$debug_key.pass"
        keytool -genkeypair -keystore "$debug_key" -storetype PKCS12 -alias weaverdebug \
            -storepass:file "$debug_key.pass" -keyalg RSA -keysize 3072 -validity 10000 \
            -dname "CN=Weaver Local Debug" >/dev/null 2>&1
    )
}
if ((debug_key_only)); then ensure_debug_key; exit 0; fi

if [[ $variant == release ]] && ((!server_only)); then
    missing=()
    for name in WEAVER_ANDROID_KEYSTORE WEAVER_ANDROID_KEYSTORE_PASSWORD \
        WEAVER_ANDROID_KEY_ALIAS WEAVER_ANDROID_KEY_PASSWORD; do
        [[ -n "${!name:-}" ]] || missing+=("$name")
    done
    if ((${#missing[@]})); then
        echo "A release build signs with a keystore given only by the environment." >&2
        echo "Missing: ${missing[*]}" >&2
        exit 1
    fi
    [[ -f "$WEAVER_ANDROID_KEYSTORE" ]] || { echo "WEAVER_ANDROID_KEYSTORE names no file" >&2; exit 1; }
fi

sdk=${ANDROID_HOME:?"Set ANDROID_HOME to the Android SDK"}
ndk=${ANDROID_NDK_HOME:-$sdk/ndk/$ndk_version}
tools="$sdk/build-tools/$build_tools_version"
case "$(uname -s)" in
    Darwin) host=darwin-x86_64 ;;
    Linux) host=linux-x86_64 ;;
    *) echo "Build the Android app on macOS or Linux" >&2; exit 1 ;;
esac
bin="$ndk/toolchains/llvm/prebuilt/$host/bin"
grep -q "Pkg.Revision = ${ndk_version%%.*}\." "$ndk/source.properties" 2>/dev/null \
    || { echo "NDK at $ndk is not NDK ${ndk_version%%.*}" >&2; exit 1; }
for tool in "$bin"/{llvm-strip,llvm-readelf,llvm-ar,llvm-ranlib} "$tools"/{zipalign,apksigner}; do
    test -x "$tool" || { echo "Missing build tool $tool" >&2; exit 1; }
done
export ANDROID_HOME="$sdk" ANDROID_NDK_HOME="$ndk"

triple_of() {
    case "$1" in
        arm64-v8a) echo aarch64-linux-android ;;
        armeabi-v7a) echo armv7-linux-androideabi ;;
    esac
}

stage=$(mktemp -d "$out/stage.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
native="$stage/native"

if [[ -n "$prebuilt" ]]; then
    for abi in "${abis[@]}"; do
        test -f "$prebuilt/$abi/libweaver.so" || { echo "No $prebuilt/$abi/libweaver.so" >&2; exit 1; }
        mkdir -p "$native/$abi"
        cp "$prebuilt/$abi/libweaver.so" "$native/$abi/libweaver.so"
    done
else
    if command -v rustup >/dev/null; then
        rustc_path=$(rustup which rustc)
        export PATH="${rustc_path%/*}:$PATH"
    fi
    if ((!skip_web)); then
        (cd apps/weaver-web && npm ci --no-audit --no-fund && npm run build)
    fi
    test -f apps/weaver-web/dist/index.html || { echo "apps/weaver-web/dist is not built" >&2; exit 1; }

    export CARGO_TARGET_DIR="$root/target/android-cargo"
    compat="$out/compat"
    mkdir -p "$compat"
    # POSIX native dependencies may still request libgcc's unwinder by its old
    # name. Current NDKs supply those symbols in LLVM libunwind.
    echo 'INPUT(-lunwind)' > "$compat/libgcc.a"
    export PATH="$compat:$PATH"
    for abi in "${abis[@]}"; do
        triple=$(triple_of "$abi")
        env_triple=${triple//-/_}
        upper=$(echo "$env_triple" | tr '[:lower:]' '[:upper:]')
        case "$abi" in
            arm64-v8a) clang="$bin/aarch64-linux-android$api-clang" ;;
            armeabi-v7a) clang="$bin/armv7a-linux-androideabi$api-clang" ;;
        esac
        test -x "$clang" || { echo "Missing $clang" >&2; exit 1; }
        # jemalloc's configure searches for target-prefixed tools independently
        # of Cargo. The macOS system archiver otherwise drops ELF object members.
        for prefix in "$triple" "${triple/armv7/arm}"; do
            ln -sf "$bin/llvm-ar" "$compat/$prefix-ar"
            ln -sf "$bin/llvm-ranlib" "$compat/$prefix-ranlib"
        done
        flags=("-Lnative=$compat" "--remap-path-prefix=$HOME=/build")
        # LLVM schedules its machine outliner on every ARM build, 64-bit and
        # 32-bit. It only outlines minsize functions, which these profiles
        # never make, but it keeps every compiled function in memory until
        # the end of the module, which roughly doubles the peak of a fat-LTO
        # final compile and takes a 16 GB build machine down.
        flags+=("-Cllvm-args=-enable-machine-outliner=never")
        if [[ $abi == arm64-v8a ]]; then
            # 64-bit devices may run 16 KB pages: align every LOAD segment to
            # 16 KB and fix jemalloc's compile-time page size to match.
            flags+=("-Clink-arg=-Wl,-z,max-page-size=16384")
            # Atomics use the LSE instructions where the CPU has them, as the
            # NDK's C code and Rust's Linux arm64 targets already do.
            flags+=("-Ctarget-feature=+outline-atomics")
            lg_page=14
        else
            # Every device that shipped with Android 5 or later has NEON, and
            # the NDK compiles the C libraries in this binary for it. Rust's
            # armv7 target leaves it off.
            flags+=("-Ctarget-feature=+neon")
            # 32-bit ARM Android runs 4 KB pages only.
            lg_page=12
        fi
        encoded=$(printf '%s\037' "${flags[@]}")
        env \
            "CC_$env_triple=$clang" \
            "CXX_$env_triple=$clang++" \
            "AR_$env_triple=$bin/llvm-ar" \
            "RANLIB_$env_triple=$bin/llvm-ranlib" \
            "CFLAGS_$env_triple=-ffile-prefix-map=$HOME=/build" \
            "CXXFLAGS_$env_triple=-ffile-prefix-map=$HOME=/build" \
            "CARGO_TARGET_${upper}_LINKER=$clang" \
            "CARGO_ENCODED_RUSTFLAGS=${encoded%$'\037'}" \
            "JEMALLOC_SYS_WITH_LG_PAGE=$lg_page" \
            cargo build --locked --profile "$cargo_profile" --target "$triple" -p weaver --bin weaver
        mkdir -p "$native/$abi"
        # Android installs this APK-owned executable in nativeLibraryDir. It
        # must never be unpacked and executed from writable application data.
        "$bin/llvm-strip" -o "$native/$abi/libweaver.so" "$CARGO_TARGET_DIR/$triple/$cargo_profile/weaver"
    done
fi

check_elf() {
    local abi=$1 lib=$2 header
    header=$("$bin/llvm-readelf" -h "$lib")
    case "$abi" in
        arm64-v8a)
            grep -q 'Class: *ELF64' <<<"$header" && grep -q 'Machine: *AArch64' <<<"$header" \
                || { echo "$lib is not an AArch64 ELF64 binary" >&2; return 1; } ;;
        armeabi-v7a)
            grep -q 'Class: *ELF32' <<<"$header" && grep -q 'Machine: *ARM$' <<<"$header" \
                || { echo "$lib is not an ARM ELF32 binary" >&2; return 1; } ;;
    esac
    if [[ $abi == arm64-v8a ]]; then
        # Every LOAD segment must be aligned to at least 16 KB.
        local type rest align loads=0
        while read -r type rest; do
            [[ $type == LOAD ]] || continue
            align=${rest##* }
            loads=$((loads + 1))
            ((align >= 16384)) || { echo "$lib has a LOAD segment aligned to $align" >&2; return 1; }
        done < <("$bin/llvm-readelf" -lW "$lib")
        ((loads)) || { echo "$lib has no LOAD segments" >&2; return 1; }
    fi
    if "$bin/llvm-readelf" -dW "$lib" | grep -q 'TEXTREL'; then
        echo "$lib has text relocations" >&2; return 1
    fi
}
for abi in "${abis[@]}"; do check_elf "$abi" "$native/$abi/libweaver.so"; done

if ((server_only)); then
    for abi in "${abis[@]}"; do
        mkdir -p "$out/server/$abi"
        mv "$native/$abi/libweaver.so" "$out/server/$abi/libweaver.so"
        echo "$out/server/$abi/libweaver.so"
    done
    exit 0
fi

if command -v gradle >/dev/null && [[ ! -d "${GRADLE_USER_HOME:-$HOME/.gradle}/wrapper/dists/gradle-$(sed -n 's/.*gradle-\([0-9.]*\)-bin.zip/\1/p' apps/weaver-android/gradle/wrapper/gradle-wrapper.properties)-bin" ]]; then
    gradle_cmd=(gradle -p "$root/apps/weaver-android")
else
    gradle_cmd=("$root/apps/weaver-android/gradlew" -p "$root/apps/weaver-android")
fi
variant_task=$( [[ $variant == release ]] && echo Release || echo Debug )
tasks=("assemble$variant_task")
((bundle)) && tasks+=("bundle$variant_task")
signing=()
if [[ $variant == debug ]]; then
    ensure_debug_key
    signing=(
        "-Pandroid.injected.signing.store.file=$debug_key"
        "-Pandroid.injected.signing.store.password=$(cat "$debug_key.pass")"
        "-Pandroid.injected.signing.key.alias=weaverdebug"
        "-Pandroid.injected.signing.key.password=$(cat "$debug_key.pass")"
    )
fi
"${gradle_cmd[@]}" "${gradle_flags[@]+"${gradle_flags[@]}"}" "-PweaverNativeDir=$native" \
    "${signing[@]+"${signing[@]}"}" "${tasks[@]}"

apk_dir="$root/apps/weaver-android/app/build/outputs/apk/$variant"
shopt -s nullglob
built=("$apk_dir"/*.apk)
shopt -u nullglob
((${#built[@]})) || { echo "Gradle produced no APK in $apk_dir" >&2; exit 1; }

wanted() { local a; for a in "${abis[@]}"; do [[ $a == "$1" ]] && return 0; done; return 1; }
results=()
for apk in "${built[@]}"; do
    name=$(basename "$apk" .apk)
    abi=universal
    for candidate in arm64-v8a armeabi-v7a; do [[ $name == *"$candidate"* ]] && abi=$candidate; done
    if [[ $abi != universal ]] && ! wanted "$abi"; then continue; fi
    final="$stage/weaver-$variant-$abi.apk"
    if [[ $variant == release ]]; then
        "$tools/zipalign" -f -P 16 4 "$apk" "$stage/aligned.apk"
        "$tools/apksigner" sign --ks "$WEAVER_ANDROID_KEYSTORE" \
            --ks-key-alias "$WEAVER_ANDROID_KEY_ALIAS" \
            --ks-pass env:WEAVER_ANDROID_KEYSTORE_PASSWORD \
            --key-pass env:WEAVER_ANDROID_KEY_PASSWORD \
            --out "$final" "$stage/aligned.apk"
    else
        # Gradle's incremental debug packaging leaves the space of a replaced
        # entry in the file (60 MB after a new libweaver.so); rewriting the
        # archive drops it, and the rewrite is signed again with the same key.
        "$tools/zipalign" -f -P 16 4 "$apk" "$stage/aligned.apk"
        "$tools/apksigner" sign --ks "$debug_key" --ks-key-alias weaverdebug \
            --ks-pass "file:$debug_key.pass" --out "$final" "$stage/aligned.apk"
    fi
    # The APK holds libweaver.so for exactly the ABIs it is for, and nothing
    # native beside it.
    libs=$(unzip -Z1 "$final" 'lib/*' 2>/dev/null | sort || true)
    if [[ $abi == universal ]]; then
        expect=$(for a in "${abis[@]}"; do echo "lib/$a/libweaver.so"; done | sort)
    else
        expect="lib/$abi/libweaver.so"
    fi
    [[ "$libs" == "$expect" ]] || {
        echo "$final native contents differ from the expected ABIs." >&2
        echo "Expected:" >&2; echo "$expect" >&2; echo "Found:" >&2; echo "$libs" >&2
        exit 1
    }
    "$tools/zipalign" -c -P 16 4 "$final" || { echo "$final is not zip-aligned" >&2; exit 1; }
    "$tools/apksigner" verify "$final"
    for lib in $libs; do
        lib_abi=${lib#lib/}; lib_abi=${lib_abi%%/*}
        unzip -p "$final" "$lib" > "$stage/check.so"
        check_elf "$lib_abi" "$stage/check.so"
    done
    mv "$final" "$out/"
    results+=("$out/$(basename "$final")")
done

if ((bundle)); then
    final="$stage/weaver-$variant.aab"
    cp "$root/apps/weaver-android/app/build/outputs/bundle/$variant/app-$variant.aab" "$final"
    # A bundle carries a JAR signature: apksigner is for APKs only. Gradle has
    # signed the debug one already.
    if [[ $variant == release ]]; then
        jarsigner -keystore "$WEAVER_ANDROID_KEYSTORE" \
            -storepass:env WEAVER_ANDROID_KEYSTORE_PASSWORD \
            -keypass:env WEAVER_ANDROID_KEY_PASSWORD \
            -sigalg SHA256withRSA -digestalg SHA-256 \
            "$final" "$WEAVER_ANDROID_KEY_ALIAS" >/dev/null
    fi
    # jarsigner also succeeds on an unsigned file, so its words are read.
    verdict=$(jarsigner -verify "$final")
    grep -q '^jar verified' <<<"$verdict" || { echo "$final is not signed" >&2; echo "$verdict" >&2; exit 1; }
    libs=$(unzip -Z1 "$final" 'base/lib/*' 2>/dev/null | sort || true)
    expect=$(for a in "${abis[@]}"; do echo "base/lib/$a/libweaver.so"; done | sort)
    [[ "$libs" == "$expect" ]] || {
        echo "$final native contents differ from the expected ABIs." >&2
        echo "Expected:" >&2; echo "$expect" >&2; echo "Found:" >&2; echo "$libs" >&2
        exit 1
    }
    for lib in $libs; do
        lib_abi=${lib#base/lib/}; lib_abi=${lib_abi%%/*}
        unzip -p "$final" "$lib" > "$stage/check.so"
        check_elf "$lib_abi" "$stage/check.so"
    done
    mv "$final" "$out/"
    results+=("$out/weaver-$variant.aab")
fi
printf '%s\n' "${results[@]}"
