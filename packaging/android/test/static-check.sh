#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Static checks of a Weaver APK's server binaries, for ABIs that cannot be run
# here (armeabi-v7a on Apple silicon) and as a second look at the others:
#   - ELF class, machine, interpreter and ARM EABI version
#   - every DT_NEEDED library is an NDK public library
#   - every undefined dynamic symbol is defined by those libraries at API 29
#   - no text relocations, no writable and executable segment, a
#     non-executable stack, RELRO and BIND_NOW
#   - 16 KB LOAD alignment for arm64-v8a
#   - APK contents: lib/<abi>/libweaver.so only, classes and manifest present
# Usage: static-check.sh <apk>...
set -euo pipefail
: "${ANDROID_HOME:?Set ANDROID_HOME}"
ndk=${ANDROID_NDK_HOME:-$ANDROID_HOME/ndk/29.0.14206865}
case "$(uname -s)" in Darwin) host=darwin-x86_64 ;; *) host=linux-x86_64 ;; esac
bin="$ndk/toolchains/llvm/prebuilt/$host/bin"
sysroot="$ndk/toolchains/llvm/prebuilt/$host/sysroot/usr/lib"
api=29
public="libc.so libm.so libdl.so liblog.so libandroid.so libz.so libstdc++.so libc++_shared.so"
work=$(mktemp -d "${TMPDIR:-/tmp}/weaver-static.XXXXXX")
trap 'rm -rf "$work"' EXIT
status=0
fail() { echo "FAIL $*"; status=1; }
pass() { echo "PASS $*"; }

check_lib() {
    local apk=$1 abi=$2 lib=$3 triple interp header
    case "$abi" in
        arm64-v8a) triple=aarch64-linux-android interp=/system/bin/linker64 ;;
        armeabi-v7a) triple=arm-linux-androideabi interp=/system/bin/linker ;;
        *) fail "$apk: unexpected ABI $abi"; return ;;
    esac
    local tag="$(basename "$apk") $abi"
    header=$("$bin/llvm-readelf" -h "$lib")
    case "$abi" in
        arm64-v8a) grep -q 'Class: *ELF64' <<<"$header" && grep -q 'Machine: *AArch64' <<<"$header" \
            && pass "$tag ELF64 AArch64" || fail "$tag is not ELF64 AArch64" ;;
        armeabi-v7a)
            grep -q 'Class: *ELF32' <<<"$header" && grep -q 'Machine: *ARM$' <<<"$header" \
                && pass "$tag ELF32 ARM" || fail "$tag is not ELF32 ARM"
            # e_flags bits 24-31 hold the EABI version; llvm-readelf prints the raw value.
            local flags
            flags=$(awk '/Flags:/ {print $2; exit}' <<<"$header")
            (( (flags >> 24) == 5 )) && pass "$tag EABI5 (flags $flags)" || fail "$tag is not EABI5: flags $flags"
            local attrs
            attrs=$("$bin/llvm-readelf" -A "$lib" 2>/dev/null || true)
            local arch vfp
            arch=$(grep -A1 'TagName: CPU_arch$' <<<"$attrs" | awk -F': ' '/Description/ {print $2; exit}' || true)
            vfp=$(grep -A1 'TagName: ABI_VFP_args$' <<<"$attrs" | awk -F': ' '/Description/ {print $2; exit}' || true)
            [[ $arch == "ARM v7" ]] && pass "$tag built for ARMv7" || fail "$tag CPU arch: ${arch:-absent}"
            if [[ $vfp == *"VFP registers"* ]]; then
                fail "$tag uses the hard-float call convention; Android armeabi-v7a is softfp"
            else
                pass "$tag softfp call convention"
            fi ;;
    esac
    local programs dynamic
    programs=$("$bin/llvm-readelf" -lW "$lib")
    dynamic=$("$bin/llvm-readelf" -dW "$lib")
    grep -q "Requesting program interpreter: $interp]" <<<"$programs" \
        && pass "$tag interpreter $interp" || fail "$tag interpreter is not $interp"
    if grep -q TEXTREL <<<"$dynamic"; then fail "$tag has text relocations"; else pass "$tag no text relocations"; fi
    if awk '$1 == "LOAD" && $(NF-1) ~ /W/ && $(NF-1) ~ /E/' <<<"$programs" | grep -q .; then
        fail "$tag has a writable and executable LOAD segment"
    else
        pass "$tag no W+X segment"
    fi
    if awk '$1 == "GNU_STACK" && $(NF-1) ~ /E/' <<<"$programs" | grep -q .; then
        fail "$tag has an executable stack"
    else
        grep -q GNU_STACK <<<"$programs" && pass "$tag non-executable stack" || fail "$tag has no GNU_STACK"
    fi
    grep -q GNU_RELRO <<<"$programs" && pass "$tag RELRO" || fail "$tag has no RELRO"
    grep -Eq 'BIND_NOW|FLAGS_1.*NOW' <<<"$dynamic" && pass "$tag BIND_NOW" || fail "$tag lacks BIND_NOW"
    if [[ $abi == arm64-v8a ]]; then
        local type rest align ok=1
        while read -r type rest; do
            [[ $type == LOAD ]] || continue
            align=${rest##* }
            ((align >= 16384)) || ok=0
        done <<<"$programs"
        ((ok)) && pass "$tag LOAD segments aligned to 16 KB" || fail "$tag LOAD alignment below 16 KB"
    fi
    local needed name missing_lib=0
    needed=$(sed -n 's/.*(NEEDED) *Shared library: \[\(.*\)\]/\1/p' <<<"$dynamic")
    for name in $needed; do
        [[ " $public " == *" $name "* ]] || { fail "$tag needs non-public library $name"; missing_lib=1; }
    done
    ((missing_lib)) || pass "$tag needs only public libraries: $(echo $needed)"
    local stubs="$sysroot/$triple/$api" defined="$work/defined" wanted="$work/wanted"
    : > "$defined"
    for name in $needed; do
        local stub="$stubs/$name"
        [[ -f $stub ]] || stub="$sysroot/$triple/$name"
        [[ -f $stub ]] || { fail "$tag: no API $api stub for $name"; continue; }
        "$bin/llvm-nm" -D --defined-only --format=just-symbols "$stub" >> "$defined" 2>/dev/null || \
            "$bin/llvm-nm" --defined-only --format=just-symbols "$stub" >> "$defined"
    done
    sed -i.bak 's/@.*//' "$defined"
    sort -u -o "$defined" "$defined"
    "$bin/llvm-nm" -D --undefined-only --format=just-symbols "$lib" | sed 's/@.*//' | sort -u > "$wanted"
    # Weak undefined symbols may legitimately be absent.
    local weak="$work/weak"
    "$bin/llvm-nm" -D --undefined-only "$lib" | awk '$1 == "w" || $1 == "v" {print $2}' | sed 's/@.*//' | sort -u > "$weak"
    local absent
    absent=$(comm -23 "$wanted" "$defined" | comm -23 - "$weak")
    if [[ -n $absent ]]; then
        fail "$tag uses symbols missing from API $api bionic: $(echo $absent)"
    else
        pass "$tag all $(wc -l < "$wanted" | tr -d ' ') undefined dynamic symbols exist at API $api"
    fi
}

for apk in "$@"; do
    name=$(basename "$apk")
    listing=$(unzip -Z1 "$apk")
    grep -qx AndroidManifest.xml <<<"$listing" && grep -q '^classes.*\.dex$' <<<"$listing" \
        && pass "$name has a manifest and dex" || fail "$name lacks a manifest or dex"
    libs=$(grep '^lib/' <<<"$listing" || true)
    echo "INFO $name native contents: $(echo $libs)"
    other=$(grep -v '/libweaver\.so$' <<<"$libs" || true)
    [[ -z $other ]] && pass "$name holds no other native file" || fail "$name holds other native files: $(echo $other)"
    for lib in $libs; do
        abi=${lib#lib/}; abi=${abi%%/*}
        unzip -p "$apk" "$lib" > "$work/lib.so"
        echo "INFO $name $abi libweaver.so $(wc -c < "$work/lib.so" | tr -d ' ') bytes"
        check_lib "$apk" "$abi" "$work/lib.so"
    done
done
exit $status
