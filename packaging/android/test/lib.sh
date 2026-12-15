# SPDX-License-Identifier: GPL-3.0-or-later
# adb helpers for the on-device checks. Source it, then set SERIAL.
# Every wait here waits on observable device state (a UI node, a log line,
# a process, a file); none waits for elapsed time. The runner bounds a check.
# shellcheck shell=bash

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
: "${ANDROID_HOME:?Set ANDROID_HOME}"
ADB="$ANDROID_HOME/platform-tools/adb"
PKG=${PKG:-media.scryer.weaver}
EVIDENCE=${EVIDENCE:-$here/../../../target/android/test-evidence}
mkdir -p "$EVIDENCE"

adb_s() { "$ADB" -s "${SERIAL:?Set SERIAL}" "$@"; }
sh_s() { adb_s shell "$@" | tr -d '\r'; }

# Current UI hierarchy as XML on stdout. uiautomator refuses while the screen
# is animating; the next dump is the next observation.
dump() {
    local out
    while :; do
        out=$(adb_s exec-out uiautomator dump /dev/tty 2>/dev/null || true)
        [[ $out == *"<hierarchy"* ]] && { printf '%s' "$out"; return; }
    done
}

# find <match> -> "x y focused" or status 1
find_ui() { dump | python3 "$here/ui.py" find "$1"; }

# wait_ui <match>: block until a node matches, print its centre.
wait_ui() {
    local at
    until at=$(find_ui "$1"); do :; done
    echo "$at"
}

# wait_gone <match>: block until no node matches.
wait_gone() { while find_ui "$1" >/dev/null; do :; done; }

tap_ui() {
    local at x y
    at=$(wait_ui "$1"); read -r x y _ <<<"$at"
    adb_s shell input tap "$x" "$y"
}

key() { adb_s shell input keyevent "$@"; }

# dpad_to <match> [direction]: move focus with D-pad events until the matching
# node holds focus. Gives up (status 1) when focus stops moving.
dpad_to() {
    local want=$1 dir=${2:-DPAD_DOWN} last= now xml
    while :; do
        xml=$(dump)
        if python3 "$here/ui.py" find "$want" <<<"$xml" | grep -q ' true$'; then return 0; fi
        now=$(python3 "$here/ui.py" focused <<<"$xml")
        if [[ -n $last && $now == "$last" ]]; then
            [[ $dir == DPAD_DOWN ]] && dir=DPAD_UP || return 1
            last=
        else
            last=$now
        fi
        key "$dir"
    done
}

# wait_log <regex>: block until logcat prints a matching line from now on
# (or since the last "logcat -c"); print it.
wait_log() { adb_s logcat -v brief -e "$1" -m 1 | tr -d '\r'; }

# log_since_clear <regex>: print matching lines already in the buffer.
log_has() { adb_s logcat -d -v brief -e "$1" | tr -d '\r' | grep -E "$1"; }

server_pid() { sh_s pidof libweaver.so || true; }
app_pid() { sh_s pidof "$PKG" || true; }
wait_server_pid() { local p; until p=$(server_pid) && [[ -n $p ]]; do :; done; echo "$p"; }
wait_no_server() { while [[ -n $(server_pid) ]]; do :; done; }
wait_boot() {
    adb_s wait-for-device
    until [[ $(sh_s getprop sys.boot_completed) == 1 ]]; do :; done
}

# An emulator's own console grabs the display as shown; the in-device
# screencap can return a black frame on the TV image.
shot() {
    if [[ $SERIAL == emulator-* ]]; then
        adb_s emu screenrecord screenshot "$EVIDENCE/$1.png" >/dev/null
    else
        adb_s exec-out screencap -p > "$EVIDENCE/$1.png"
    fi
    echo "$EVIDENCE/$1.png"
}

# Memory of a process in kB (PSS total) from dumpsys meminfo.
pss_kb() { sh_s dumpsys meminfo "$1" | awk '/TOTAL PSS:/ {print $3; exit} /^ *TOTAL / {print $2; exit}'; }
