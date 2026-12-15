#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Starts or stops the local test servers the device checks use. They listen on
# this machine's loopback only; an emulator reaches loopback at 10.0.2.2, and
# the tracker and seeder are also offered on the device's own loopback with
# "adb reverse". Weaver refuses to announce to a loopback tracker that comes
# with a torrent, so the tracker never hands the device a peer: the device
# reaches the seeder by a magnet's x.pe, or the seeder dials the device
# (seeder.py --dial through "adb forward").
#
#   local-servers.sh start      build fixtures if missing, start NNTP, tracker, seeder
#   local-servers.sh stop       stop what start started
#   local-servers.sh reverse <serial>   map the tracker and seeder onto the device's loopback
#
# State lives in target/android/test-fixtures: nntp-password, *.pid, *.log,
# usenet/ (make_usenet.py), torrent/ (seeder.py).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
state="$root/target/android/test-fixtures"
tools="$root/target/android/test-tools"
nntp_port=${NNTP_PORT:-11119}
tracker_port=${TRACKER_PORT:-18080}
tracker_udp=${TRACKER_UDP_PORT:-18081}
seed_port=${SEED_PORT:-16881}
mkdir -p "$state" "$tools"

running() { [[ -f "$state/$1.pid" ]] && kill -0 "$(cat "$state/$1.pid")" 2>/dev/null; }

# wait_line <log> <pattern>: block until the server prints its ready line,
# or report its exit.
wait_line() {
    local log=$1 pattern=$2 name=$3
    until grep -q "$pattern" "$log" 2>/dev/null; do
        running "$name" || { echo "$name exited:" >&2; cat "$log" >&2; return 1; }
    done
}

start() {
    if [[ ! -x "$tools/e2e-nntp" ]]; then
        local source=${E2E_NNTP_SOURCE_DIR:?"Set E2E_NNTP_SOURCE_DIR to an e2e-nntp checkout"}
        (cd "$source" && GOFLAGS=-mod=mod GOPROXY=off go build -o "$tools/e2e-nntp" ./cmd/e2e-nntp)
    fi
    [[ -f "$state/nntp-password" ]] || (umask 077; od -An -tx1 -N12 /dev/urandom | tr -d ' \n' > "$state/nntp-password")
    [[ -f "$state/usenet/expected.json" ]] || python3 "$here/fixtures/make_usenet.py" "$state/usenet"
    if ! running nntp; then
        "$tools/e2e-nntp" serve --data-dir "$state/usenet/articles" --username weaver-test \
            --password-file "$state/nntp-password" --enable-test-control --listen "127.0.0.1:$nntp_port" > "$state/nntp.log" 2>&1 &
        echo $! > "$state/nntp.pid"
        wait_line "$state/nntp.log" "plaintext listener" nntp
    fi
    if ! running tracker; then
        node "$here/fixtures/tracker.mjs" "$tracker_port" "$tracker_udp" > "$state/tracker.log" 2>&1 &
        echo $! > "$state/tracker.pid"
        wait_line "$state/tracker.log" '"ready"' tracker
    fi
    if ! running seeder; then
        python3 -u "$here/fixtures/seeder.py" "$state/torrent" --listen "127.0.0.1:$seed_port" \
            --advertise "10.0.2.2:$seed_port" --tracker "http://127.0.0.1:$tracker_port/announce" \
            > "$state/seeder.log" 2>&1 &
        echo $! > "$state/seeder.pid"
        wait_line "$state/seeder.log" '"announced"' seeder
    fi
    python3 "$here/fixtures/check_nntp.py" "$state/usenet" "127.0.0.1:$nntp_port" weaver-test "$state/nntp-password"
    grep -m1 '"ready"' "$state/seeder.log"
}

stop() {
    local name
    for name in seeder tracker nntp; do
        if running "$name"; then kill "$(cat "$state/$name.pid")"; fi
        rm -f "$state/$name.pid"
    done
}

reverse() {
    local adb="${ANDROID_HOME:?Set ANDROID_HOME}/platform-tools/adb" serial=${1:?serial}
    "$adb" -s "$serial" reverse "tcp:$tracker_port" "tcp:$tracker_port"
    "$adb" -s "$serial" reverse "tcp:$seed_port" "tcp:$seed_port"
}

case "${1:-}" in
    start) start ;;
    stop) stop ;;
    reverse) reverse "${2:-}" ;;
    *) echo "Usage: $0 start|stop|reverse <serial>" >&2; exit 2 ;;
esac
