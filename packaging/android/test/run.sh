#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# On-device checks for the Weaver Android app, driven over adb.
#
#   run.sh <serial> <phone|tv> <check>...     run the named checks in order
#   run.sh <serial> <phone|tv> all            run every check in order
#   run.sh list                               list the checks
#
# Needs a debuggable build (run-as and WebView DevTools), the local test
# servers (local-servers.sh start), ANDROID_HOME, node and python3.
# Every wait is on observable state: a UI node, a page condition, a
# notification, a process, a file or a log line. None waits for elapsed time;
# bound a run from outside if it must end.
# Results: $EVIDENCE/results-<kind>.tsv (check, PASS/FAIL/NOT RUN, detail);
# screenshots and logs beside it.
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
CHECKS=(install first_run login_kept nzb_intent usenet_download magnet torrent_file pause_resume
    move_rename notifications background boot network kill_server kill_app disk_full storage rotation
    appearance font_scale memory server_log)
if [[ ${1:-} == list ]]; then printf '%s\n' "${CHECKS[@]}"; exit 0; fi
SERIAL=${1:?serial}; KIND=${2:?phone or tv}; shift 2
[[ ${1:-} == all ]] && set -- "${CHECKS[@]}"
export SERIAL
EVIDENCE=${EVIDENCE:-$root/target/android/test-evidence/$KIND}
export EVIDENCE
# shellcheck source=lib.sh
source "$here/lib.sh"
APK=${APK:-$root/target/android/weaver-debug-arm64-v8a.apk}
STATE="$root/target/android/test-fixtures"
RESULTS="$EVIDENCE/results-$KIND.tsv"
CDP_PORT=$([[ $KIND == tv ]] && echo 19223 || echo 19222)
ADMIN_FILE="$STATE/admin-$KIND.txt"
mkdir -p "$EVIDENCE"

result() {
    printf '%s\t%s\t%s\t%s\n' "$(date '+%Y-%m-%d %H:%M %Z')" "$1" "$2" "$3" >> "$RESULTS"
    printf '%-18s %-8s %s\n' "$1" "$2" "$3"
}

# ---- app and web plumbing ---------------------------------------------------

in_app() { adb_s shell run-as "$PKG" sh -c "'$*'" | tr -d '\r'; }
server_log() { in_app cat files/weaver.log; }
launch() { adb_s shell am start -n "$PKG/.ui.MainActivity" "$@" >/dev/null; }

# Forward DevTools to the app's current WebView.
cdp_forward() {
    local pid
    until pid=$(app_pid) && [[ -n $pid ]]; do :; done
    # A process the service restarted has no activity and so no WebView.
    [[ $(sh_s cat /proc/net/unix) == *"webview_devtools_remote_$pid"* ]] || launch
    until [[ $(sh_s cat /proc/net/unix) == *"webview_devtools_remote_$pid"* ]]; do :; done
    adb_s forward "tcp:$CDP_PORT" "localabstract:webview_devtools_remote_$pid" >/dev/null
    until node "$here/cdp.mjs" "$CDP_PORT" url >/dev/null 2>&1; do :; done
}
web_eval() { node "$here/cdp.mjs" "$CDP_PORT" eval "$1"; }
web_wait() { node "$here/cdp.mjs" "$CDP_PORT" wait "$1"; }

# Page-side headers for a state-changing request: the server checks CSRF on every POST.
CSRF_HEADERS_JS="const csrf_headers = async () => { const c = await fetch('/api/auth/csrf', {credentials: 'include', cache: 'no-store'});
    const t = c.ok ? (await c.json()).csrfToken : null; const h = {'content-type': 'application/json'};
    if (t) h['X-Weaver-Csrf'] = t; return h; };"

# GraphQL as the signed-in page: same origin, the page's own cookie and CSRF.
gql() {
    local query=$1 variables=${2:-{\}}
    web_eval "(async () => {
        const c = await fetch('/api/auth/csrf', {credentials: 'include', cache: 'no-store'});
        const csrf = c.ok ? (await c.json()).csrfToken : null;
        const headers = {'content-type': 'application/json'};
        if (csrf) headers['X-Weaver-Csrf'] = csrf;
        const r = await fetch('/graphql', {method: 'POST', credentials: 'include', headers,
            body: JSON.stringify({query: $(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$query"), variables: $variables})});
        return await r.json();
    })()"
}

# Centre of the first element matching a CSS selector, in screen pixels.
web_point() {
    local rect wv
    rect=$(web_eval "(() => { const e = document.querySelector($(python3 -c 'import json,sys;print(json.dumps(sys.argv[1]))' "$1"));
        if (!e) return null; e.scrollIntoView({block: 'center', inline: 'center'});
        const r = e.getBoundingClientRect();
        return [r.x + r.width / 2, r.y + r.height / 2, devicePixelRatio]; })()")
    [[ $rect == null ]] && return 1
    wv=$(dump | python3 "$here/ui.py" bounds android.webkit.WebView) || return 1
    # A point outside the WebView (under the keyboard, say) is no point to tap.
    python3 -c 'import json,sys; x,y,d=json.loads(sys.argv[1]); l,t,r,b=map(int,sys.argv[2].split()[:4]); px,py=int(l+x*d),int(t+y*d); sys.exit(1) if not (l<=px<r and t<=py<b) else print(px, py)' "$rect" "$wv"
}
tap_web() {
    local at
    until at=$(web_point "$1"); do :; done
    adb_s shell input tap $at
}

# D-pad only: move focus toward the element until it is the page's focused
# element, then press centre if asked. Directions come from where the target
# lies relative to the focused element.
dpad_web() {
    local selector=$1 press=${2:-} step json
    local sel_json
    sel_json=$(python3 -c 'import json,sys;print(json.dumps(sys.argv[1]))' "$selector")
    for step in $(seq 1 200); do
        json=$(web_eval "(() => { const t = document.querySelector($sel_json); if (!t) return {missing: true};
            const a = document.activeElement; if (a && (a === t || t.contains(a))) return {done: true};
            const tr = t.getBoundingClientRect(); const ar = a && a !== document.body ? a.getBoundingClientRect() : {x:0,y:0,width:0,height:0};
            const dx = (tr.x + tr.width/2) - (ar.x + ar.width/2), dy = (tr.y + tr.height/2) - (ar.y + ar.height/2);
            const text = !!a && a.matches('textarea, input:not([type=checkbox]):not([type=radio]):not([type=button])');
            return {dx, dy, text}; })()")
        case "$json" in
            *done*)
                [[ -n $press ]] || return 0
                # With the keyboard up, Centre types its focused key: a
                # focused text field needs no press, anything else needs
                # the keyboard closed first.
                if [[ $(sh_s dumpsys input_method) == *mInputShown=true* ]]; then
                    [[ $(web_eval "document.activeElement.matches('input, textarea')") == true ]] && return 0
                    key BACK
                fi
                key DPAD_CENTER; return 0 ;;
            *missing*) continue ;;
        esac
        # A text field that takes focus on TV raises the keyboard, which then
        # takes the arrow keys; Back closes it as a remote user would.
        if [[ $(sh_s dumpsys input_method) == *mInputShown=true* ]]; then key BACK; continue; fi
        # Left and right move the caret inside a text field, so leave one
        # vertically when the target is above or below it.
        read -r dx dy text < <(python3 -c 'import json,sys; j=json.loads(sys.argv[1]); print(j["dx"], j["dy"], int(j.get("text", False)))' "$json")
        if python3 -c "import sys; dx,dy,t=float('$dx'),float('$dy'),int('$text'); sys.exit(0 if abs(dy) >= abs(dx) or (t and abs(dy) > 1) else 1)"; then
            python3 -c "import sys; sys.exit(0 if float('$dy') > 0 else 1)" && key DPAD_DOWN || key DPAD_UP
        else
            python3 -c "import sys; sys.exit(0 if float('$dx') > 0 else 1)" && key DPAD_RIGHT || key DPAD_LEFT
        fi
    done
    return 1
}

# Activate a native control: tap on a phone, D-pad on TV.
press_native() {
    if [[ $KIND == tv ]]; then
        dpad_to "$1" DPAD_DOWN && key DPAD_CENTER
    else
        tap_ui "$1"
    fi
}
# Activate a web control: tap on a phone, D-pad on TV.
press_web() {
    if [[ $KIND == tv ]]; then dpad_web "$1" press; else tap_web "$1"; fi
}
# Type into the focused field. On TV the text arrives as key events too.
type_text() { adb_s shell input text "$(printf '%s' "$1" | sed 's/ /%s/g')"; }

notifications() { sh_s dumpsys notification --noredact; }
wait_notification() { until grep -qE "$1" <<<"$(notifications | grep -A40 "pkg=$PKG")"; do :; done; }

# Long outputs are captured before matching: with pipefail, "| grep -q"
# leaving early fails the pipeline once the writer is still writing.
server_ready() { [[ $(server_log) == *'"starting HTTP server"'* ]]; }

# ---- checks -----------------------------------------------------------------

check_install() {
    adb_s install -r -g "$APK" > "$EVIDENCE/install.txt" 2>&1 || { result install FAIL "$(tail -1 "$EVIDENCE/install.txt")"; return; }
    local v; v=$(sh_s dumpsys package "$PKG" | grep -m1 versionName)
    result install PASS "$(basename "$APK") ${v// /}"
}

# Allow the notification permission prompt if Android shows it.
allow_prompt() {
    local at
    if at=$(find_ui "com.android.permissioncontroller:id/permission_allow_button"); then
        if [[ $KIND == tv ]]; then dpad_to "com.android.permissioncontroller:id/permission_allow_button" DPAD_DOWN && key DPAD_CENTER
        else adb_s shell input tap ${at% *}; fi
        wait_gone "com.android.permissioncontroller:id/permission_allow_button"
    fi
}

# Wait until the on-screen keyboard is open (true) or closed (false).
wait_keyboard() { until grep -q "mInputShown=$1" <<<"$(sh_s dumpsys input_method)"; do :; done; }

# Type into a web field by id: tap it (phone) or move focus to it (TV).
# On TV the field is focused by script; walking to fields by D-pad alone is a
# check of its own (dpad_web). The centre key then opens the keyboard, which the
# WebView needs before it takes text, and Back closes it so the D-pad is free.
fill_web() {
    if [[ $KIND == tv ]]; then
        # Cleared through the native setter so React sees the change; typed
        # text does not replace a selection in the WebView.
        web_eval "(() => { const e = document.getElementById('$1'); e.focus();
            Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, 'value').set.call(e, '');
            e.dispatchEvent(new Event('input', {bubbles: true})); return true; })()" >/dev/null
    else
        press_web "#$1"
    fi
    web_wait "document.activeElement?.id === '$1'" >/dev/null
    if [[ $KIND == tv ]]; then key DPAD_CENTER; wait_keyboard true; fi
    type_text "$2"
    web_wait "document.getElementById('$1').value === $(python3 -c 'import json,sys;print(json.dumps(sys.argv[1]))' "$2")" >/dev/null
    if [[ $KIND == tv ]]; then key BACK; wait_keyboard false; fi
}

check_first_run() {
    adb_s shell pm clear "$PKG" >/dev/null
    adb_s logcat -c
    launch
    wait_ui "Run Weaver here" >/dev/null
    shot "$KIND-first-run" >/dev/null
    press_native "Start Weaver"
    wait_server_pid >/dev/null
    allow_prompt
    cdp_forward
    # The web takes the code out of the fragment and into the form.
    local seen
    seen=$(web_wait "document.getElementById('setup-code') && [location.href, document.getElementById('setup-code').value, document.body.innerText.includes('WEAVER_HTTP_BIND_ADDRESS')]")
    shot "$KIND-setup-form" >/dev/null
    [[ -f $ADMIN_FILE ]] || (umask 077; printf 'weaver-admin\n%s\n' "$(od -An -tx1 -N12 /dev/urandom | tr -d ' \n')" > "$ADMIN_FILE")
    local user pass
    user=$(sed -n 1p "$ADMIN_FILE"); pass=$(sed -n 2p "$ADMIN_FILE")
    fill_web setup-username "$user"
    fill_web setup-password "$pass"
    fill_web setup-confirm "$pass"
    # The setup page has no form; its one button is found by its label.
    web_eval "(() => { const b = [...document.querySelectorAll('button')].find(b => b.textContent.trim() === 'Finish setup');
        if (b) b.dataset.check = 'setup-finish'; return !!b; })()" >/dev/null
    press_web "[data-check=setup-finish]"
    web_wait "!document.getElementById('setup-code') && document.body.innerText.length > 50" >/dev/null
    shot "$KIND-after-setup" >/dev/null
    local url_after
    url_after=$(web_eval "location.href")
    python3 - "$seen" "$url_after" <<'PY' && result first_run PASS "code filled from the fragment and stripped; no bind-address note; setup done: $seen" || result first_run FAIL "fragment handling: $seen; after setup $url_after"
import json, sys
href, code, note = json.loads(sys.argv[1])
sys.exit(0 if code and "setup-code" not in href and not note and "setup-code" not in json.loads(sys.argv[2]) else 1)
PY
}

check_login_kept() {
    adb_s shell am force-stop "$PKG"
    wait_no_server
    launch
    # Started again by hand if the app does not start on its own.
    # "Start Weaver" on the first-run screen, "Start" on This device.
    local ui
    until ui=$(dump) && { [[ $ui == *android.webkit.WebView* ]] || [[ $ui == *'text="Start'* ]]; }; do :; done
    if [[ $ui == *'text="Start Weaver"'* ]]; then press_native "Start Weaver";
    elif [[ $ui == *'text="Start"'* ]]; then press_native "Start"; fi
    cdp_forward
    local signed_in
    signed_in=$(web_wait "document.readyState === 'complete' && document.body.innerText.length > 50 && (document.querySelector('input[type=password]') ? 'login' : 'in')")
    shot "$KIND-after-restart" >/dev/null
    [[ $signed_in == '"in"' ]] && result login_kept PASS "signed in after force-stop and relaunch" \
        || result login_kept FAIL "login page shown after force-stop and relaunch"
}

# Sign in with the saved admin, "Remember this browser" ticked, if the
# page asks for it.
sign_in() {
    local page
    page=$(web_wait "document.readyState === 'complete' && document.body.innerText.length > 50 && (document.querySelector('#password') ? 'login' : 'in')")
    [[ $page == '"login"' ]] || return 0
    local user pass
    user=$(sed -n 1p "$ADMIN_FILE"); pass=$(sed -n 2p "$ADMIN_FILE")
    fill_web username "$user"
    fill_web password "$pass"
    web_eval "(() => { const c = document.querySelector('input[type=checkbox]'); if (!c.checked) c.click(); return c.checked; })()" >/dev/null
    press_web "button[type=submit]"
    web_wait "!document.querySelector('#password') && document.body.innerText.length > 50" >/dev/null
}

ensure_server_config() {
    local servers
    servers=$(gql 'query { servers { id host port } }')
    if [[ $servers != *10.0.2.2* ]]; then
        gql 'mutation($input: ServerInput!) { addServer(input: $input) { id } }' \
            "{input: {host: '10.0.2.2', port: ${NNTP_PORT:-11119}, tls: false, username: 'weaver-test', password: '$(cat "$STATE/nntp-password")', connections: 4, active: true}}" \
            > "$EVIDENCE/add-server.json"
    fi
}

# Hand the app a file as a real sender does: the probe app owns the file and
# grants a read on its own content URI (the shell cannot grant MediaStore items).
share_file() {
    local file=$1 mime=$2 action=$3 name
    name=$(basename "$file" | tr ' ' '.')
    adb_s push "$file" "/data/local/tmp/$name" >/dev/null
    adb_s shell run-as media.scryer.weaver.netprobe sh -c "'mkdir -p files/share && cp /data/local/tmp/$name files/share/$name'"
    adb_s logcat -c
    adb_s shell am start -n media.scryer.weaver.netprobe/.Send --es name "$name" --es mime "$mime" \
        --es action "$action" --es target "$PKG" >/dev/null
    until grep -qE "started|failed" <<<"$(adb_s logcat -d -s WeaverSend:I)"; do :; done
    adb_s logcat -d -s WeaverSend:I | tail -1
}

queue_item() { gql "query { queuePage(input: {pageIndex: 0, pageSize: 25, search: \"$1\"}) { items { id name state progressPercent outcome error } } }"; }
history_item() { gql "query { historyPage(input: {pageIndex: 0, pageSize: 25, search: \"$1\"}) { items { id name state outcome error } } }"; }

# NZB_ACTION=VIEW|SEND, NZB_MIME (default application/octet-stream, as
# MediaStore and most file managers label .nzb).
check_nzb_intent() {
    cdp_forward
    ensure_server_config
    local nzb="$STATE/usenet/Weaver Android Test.nzb" action=${NZB_ACTION:-VIEW} mime=${NZB_MIME:-application/octet-stream}
    share_file "$nzb" "$mime" "$action"
    cdp_forward
    # The web opens its Add dialog filled in; the person still confirms.
    web_wait "[...document.querySelectorAll('[role=dialog]')].some(d => d.innerText.includes('Weaver'))" > /dev/null
    shot "$KIND-add-dialog-nzb-$action" >/dev/null
    press_web "[data-testid=add-submit]"
    web_wait "!document.querySelector('[role=dialog]')" >/dev/null
    local item
    item=$(queue_item "Weaver Android Test"; history_item "Weaver Android Test")
    [[ $item == *"Weaver Android Test"* ]] && result "nzb_intent_$action" PASS "$action $mime from an owning provider opened the Add dialog; job added" \
        || result "nzb_intent_$action" FAIL "job not found after confirming: $item"
}

check_usenet_download() {
    cdp_forward
    local outcome
    outcome=$(web_wait "(async () => { $CSRF_HEADERS_JS const q = await (await fetch('/graphql', {method: 'POST', credentials: 'same-origin',
        headers: await csrf_headers(), body: JSON.stringify({query: 'query { historyPage(input: {pageIndex: 0, pageSize: 5, search: \"Weaver Android Test\"}) { items { name state outcome error } } }'})})).json();
        const i = q.data?.historyPage?.items?.[0]; return i ? i : false; })()")
    echo "$outcome" > "$EVIDENCE/usenet-outcome.json"
    shot "$KIND-usenet-done" >/dev/null
    local dir listing ok=1
    dir=$(sh_s ls -d /sdcard/Android/media/$PKG/complete 2>/dev/null)
    listing=$(sh_s find "/sdcard/Android/media/$PKG/complete" -type f -exec sha256sum {} +)
    echo "$listing" > "$EVIDENCE/usenet-files.txt"
    for sha in $(python3 -c 'import json,sys;[print(f["sha256"]) for f in json.load(open(sys.argv[1]))["files"]]' "$STATE/usenet/expected.json"); do
        grep -q "$sha" <<<"$listing" || ok=0
    done
    local repaired
    repaired=$(server_log | grep -ciE 'repair' || true)
    if ((ok)) && [[ $outcome == *SUCCESS* || $outcome == *COMPLETE* ]]; then
        result usenet_download PASS "outcome $outcome; payload hashes match in $dir; repair log lines $repaired"
    else
        result usenet_download FAIL "outcome $outcome; payload match=$ok; files: $(echo $listing | head -c 300)"
    fi
}

# A finished file moves from incomplete to complete by rename: its inode on the
# lower filesystem is the same on both sides. Needs root (the phone image);
# the watcher keeps the last non-empty listing of the job's incomplete folder.
check_move_rename() {
    [[ $KIND == tv ]] && { result move_rename "NOT RUN" "needs root to read the lower filesystem; the TV image has none"; return; }
    local fixture="$STATE/usenet-move${MOVE_SEED:-}" name="${MOVE_NAME:-Weaver Move Test}" media="/data/media/0/Android/media/$PKG"
    [[ -f $fixture/expected.json ]] || python3 "$here/fixtures/make_usenet.py" "$fixture" --name "$name" --seed "${MOVE_SEED:-3}" >/dev/null
    cp "$fixture"/articles/* "$STATE/usenet/articles/"
    python3 "$here/fixtures/nntp_control.py" "127.0.0.1:${NNTP_PORT:-11119}" weaver-test "$STATE/nntp-password" RELOAD >/dev/null
    # adbd restarts as root and drops the DevTools forward.
    adb_s root >/dev/null; adb_s wait-for-device; cdp_forward
    adb_s shell "rm -f /data/local/tmp/inodes.last; cd $media; until [ -d 'incomplete/$name' ]; do :; done;
        while [ -d 'incomplete/$name' ]; do find 'incomplete/$name' -type f ! -path '*/.weaver*' -exec stat -c '%i %n' {} + > /data/local/tmp/inodes.new 2>/dev/null;
        [ -s /data/local/tmp/inodes.new ] && grep -q '.mkv' /data/local/tmp/inodes.new && mv /data/local/tmp/inodes.new /data/local/tmp/inodes.last; done" &
    local watcher=$!
    local b64; b64=$(base64 -i "$fixture/$name.nzb" | tr -d '\n')
    gql 'mutation($i: SubmitNzbInput!) { submitNzb(input: $i) { accepted jobId } }' "{i: {nzbBase64: '$b64', filename: '$name.nzb'}}" > "$EVIDENCE/move-submit.json"
    wait "$watcher"
    local before after
    before=$(sh_s cat /data/local/tmp/inodes.last | awk '/\.mkv$/ {print $1}')
    until after=$(sh_s "find '$media/complete/$name' -name '*.mkv' -exec stat -c %i {} +" 2>/dev/null) && [[ -n $after ]]; do :; done
    { echo "incomplete:"; sh_s cat /data/local/tmp/inodes.last; echo "complete: $after"; } > "$EVIDENCE/move-inodes.txt"
    [[ -n $before && $before == "$after" ]] && result move_rename PASS "mkv inode $before in incomplete and in complete" \
        || result move_rename FAIL "mkv inode before '$before', after '$after' (move-inodes.txt)"
}

# ---- torrents ---------------------------------------------------------------
# Weaver refuses the fixture's loopback tracker, so no peer reaches it from
# there. The seeder dials Weaver instead: "adb forward" maps a loopback port on
# this machine to the session's TCP listening port, and seeder.py --dial
# connects to it, sends its handshake first and serves the torrent.

TORRENT_NAME="Weaver Torrent Test"
torrent_items() { gql 'query { torrents(first: 25) { items { id name state progress haveBytes totalBytes connectedPeers } } }'; }
# web_wait expression: the fixture torrent once <condition on t> holds.
torrent_when() {
    echo "(async () => { $CSRF_HEADERS_JS const q = await (await fetch('/graphql', {method: 'POST', credentials: 'same-origin',
        headers: await csrf_headers(), body: JSON.stringify({query: 'query { torrents(first: 25) { items { id name state progress haveBytes totalBytes connectedPeers } } }'})})).json();
        const t = q.data?.torrents?.items?.find(t => t.name === '$TORRENT_NAME'); return t && ($1) ? t : false; })()"
}
json_field() { python3 -c 'import json,sys; print(json.loads(sys.argv[1])[sys.argv[2]])' "$1" "$2"; }

# Start Weaver from its device screen if an earlier step stopped it.
ensure_server() {
    if [[ -z $(server_pid) ]]; then
        adb_s shell am start -a media.scryer.weaver.action.SHOW_DEVICE -n "$PKG/.ui.MainActivity" >/dev/null
        press_native "Start"
        wait_server_pid >/dev/null
        until server_ready; do :; done
    fi
    cdp_forward
    web_wait "document.readyState === 'complete' && !!document.querySelector('[data-testid]')" >/dev/null
}

# Remove an earlier copy of the fixture torrent, files included.
torrent_clear() {
    local id
    for id in $(torrent_items | python3 -c "import json,sys; [print(t['id']) for t in json.load(sys.stdin)['data']['torrents']['items'] if t['name'] == '$TORRENT_NAME']"); do
        gql "mutation { removeTorrent(id: $id, deleteFiles: true) }" >/dev/null
    done
    web_wait "$(torrent_when true) .then(t => !t)" >/dev/null
}

# The app's notifications, one per line: "[channel] title: ... | text: ...".
# NOTE_CHANNEL limits it to one channel, NOTE_SKIP leaves one out.
notification_text() {
    notifications | python3 -c '
import re, sys
pkg, only, skip = sys.argv[1:4]
records, on = [], False
for line in sys.stdin:
    if "NotificationRecord(" in line:
        on = ("pkg=" + pkg) in line and "GROUP_SUMMARY" not in line
        m = re.search(r"channel=(\S+)", line)
        if on:
            records.append([m.group(1) if m else "?", []])
    m = on and re.search(r"android\.(title|text)=\S+ \((.*)\)\s*$", line)
    if m:
        records[-1][1].append(m.group(1) + ": " + m.group(2))
for channel, parts in records:
    if (not only or channel == only) and channel != skip:
        print("[%s] %s" % (channel, " | ".join(parts)))' "$PKG" "${NOTE_CHANNEL:-}" "${NOTE_SKIP:-}"
}

# Forward a free loopback port to the session's TCP listening port and start
# the seeder dialling it. Sets DIAL_PID, DIAL_LOG, DIAL_FORWARD.
torrent_dial() {
    local port
    until port=$(server_log | python3 -c '
import json, re, sys
port = ""
for line in sys.stdin:
    try: r = json.loads(line)
    except ValueError: continue
    m = re.search(r"Listening on TCP \S*:(\d+) for incoming peer", r.get("fields", {}).get("message", ""))
    if m: port = m.group(1)
print(port)') && [[ -n $port ]]; do :; done
    DIAL_FORWARD=$(adb_s forward tcp:0 "tcp:$port" | tr -d '\r')
    DIAL_LOG="$EVIDENCE/$1-dial.log"
    echo "{\"device_port\": $port, \"forward\": \"127.0.0.1:$DIAL_FORWARD\"}" > "$EVIDENCE/$1-dial.json"
    python3 -u "$here/fixtures/seeder.py" "$STATE/torrent" --dial "127.0.0.1:$DIAL_FORWARD" > "$DIAL_LOG" 2>&1 &
    DIAL_PID=$!
}
torrent_undial() {
    kill "$DIAL_PID" 2>/dev/null; wait "$DIAL_PID" 2>/dev/null
    adb_s forward --remove "tcp:$DIAL_FORWARD" 2>/dev/null
}

# Wait for the download through the dialled peer, then check the files, the
# seeding state, a pause and a stop. Prints the result detail; returns 1 on a fault.
torrent_finish() {
    local check=$1 id=$2 done during after peers save listing goals files=1 ok=1 detail
    # The seeder emits "connected" when Weaver answers its handshake, "closed" if not.
    until grep -qE '"(connected|closed)"' "$DIAL_LOG" || ! kill -0 "$DIAL_PID" 2>/dev/null; do :; done
    if ! grep -q '"connected"' "$DIAL_LOG"; then
        peers=$(gql "query { torrent(id: $id) { state peerConnections { address client connection progress } } }")
        server_log | grep -iE 'peer|incoming|refus|listen' | tail -40 > "$EVIDENCE/$check-peer-refusal.log"
        echo "$peers" > "$EVIDENCE/$check-peers.json"
        echo "Weaver did not accept the dialled peer: $(cat "$DIAL_LOG" | tr '\n' ' '); peers $peers; log $check-peer-refusal.log"
        torrent_undial; return 1
    fi
    # The running notification while pieces arrive: its rate is refreshed at a
    # bounded interval, so keep the last reading until one shows data moving
    # or the seeder has served every piece.
    until grep -q '"event": "piece"' "$DIAL_LOG" || ! kill -0 "$DIAL_PID" 2>/dev/null; do :; done
    until during=$(NOTE_SKIP=finished notification_text) && [[ $during == *"↓ "[1-9]* ]] \
        || grep -q '"closed"' "$DIAL_LOG" || ! kill -0 "$DIAL_PID" 2>/dev/null; do :; done
    shot "$KIND-$check-downloading" >/dev/null
    done=$(web_wait "$(torrent_when 't.progress >= 1')")
    echo "$done" > "$EVIDENCE/$check-outcome.json"
    shot "$KIND-$check-done" >/dev/null
    after=$(gql "query { torrent(id: $id) { state progress savePath rootFolder seedingGoalLeft seedingPolicy { ratioGoal seedTimeGoalMinutes inactiveGoalMinutes mode action } } }")
    echo "$after" > "$EVIDENCE/$check-after.json"
    save=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["data"]["torrent"]["savePath"])' "$after")
    listing=$( { sh_s find "\"$save/$TORRENT_NAME\"" -type f -exec sha256sum {} + ; in_app find "\"$save/$TORRENT_NAME\"" -type f -exec sha256sum {} + ; } 2>/dev/null)
    echo "$listing" > "$EVIDENCE/$check-files.txt"
    for sha in $(python3 -c 'import json,sys;[print(f["sha256"]) for f in json.load(open(sys.argv[1]))["files"]]' "$STATE/torrent/expected.json"); do
        grep -q "$sha" <<<"$listing" || files=0
    done
    ((files)) || ok=0
    # With no seeding goal the torrent seeds on; a goal met with the stop action stops it.
    goals=$(python3 -c '
import json, sys
t = json.loads(sys.argv[1])["data"]["torrent"]; p = t["seedingPolicy"]
goal = any(p[k] is not None for k in ("ratioGoal", "seedTimeGoalMinutes", "inactiveGoalMinutes"))
want = ("SEEDING",) if not goal or t["seedingGoalLeft"] else ("STOPPED", "PAUSED") if p["action"] == "STOP" else ("SEEDING",)
print(("ok" if t["state"] in want else "wrong") + ": state %s, goals %s, expected %s" % (t["state"], "set" if goal else "none", "/".join(want)))' "$after")
    [[ $goals == ok* ]] || ok=0
    torrent_undial
    # Pause, then stop Weaver from its device screen; no server process may remain.
    gql "mutation { pauseJob(id: $id) }" > "$EVIDENCE/$check-pause.json"
    web_wait "$(torrent_when "t.state === 'PAUSED' || t.state === 'STOPPED'")" > "$EVIDENCE/$check-paused.json"
    adb_s shell am start -a media.scryer.weaver.action.SHOW_DEVICE -n "$PKG/.ui.MainActivity" >/dev/null
    press_native "Stop"
    wait_no_server
    shot "$KIND-$check-stopped" >/dev/null
    detail="seeding [$goals]; files match=$files ($check-files.txt); outcome $done; after $(python3 -c 'import json,sys; t=json.loads(sys.argv[1])["data"]["torrent"]; t.pop("savePath"); print(json.dumps(t))' "$after");"
    detail+=" while downloading the notification read [$during]; paused as $(cat "$EVIDENCE/$check-paused.json"), then Stop left no libweaver.so"
    detail+="; dialled peer served $(grep -c '"event": "piece"' "$DIAL_LOG") pieces; finished notification [$(NOTE_CHANNEL=finished notification_text | grep -F "$TORRENT_NAME" | tr '\n' ' ')]"
    echo "$detail"
    ((ok))
}

check_torrent_file() {
    ensure_server
    torrent_clear
    share_file "$STATE/torrent/$TORRENT_NAME.torrent" application/x-bittorrent VIEW >/dev/null
    cdp_forward
    # share_file names the shared copy with dots for spaces.
    web_wait "[...document.querySelectorAll('[role=dialog]')].some(d => d.innerText.includes('${TORRENT_NAME// /.}.torrent'))" >/dev/null
    shot "$KIND-add-dialog-torrent" >/dev/null
    press_web "[data-testid=add-submit]"
    local listed id detail
    listed=$(web_wait "$(torrent_when true)")
    id=$(json_field "$listed" id)
    torrent_dial torrent_file
    if detail=$(torrent_finish torrent_file "$id"); then
        result torrent_file PASS ".torrent added through the app; content from the seeder dialling Weaver's listening port: $detail"
    else
        result torrent_file FAIL "$detail"
    fi
}

check_magnet() {
    local magnet mark listed id detail served
    magnet=$(python3 -c 'import json,sys; [print(json.loads(l)["magnet"]) for l in open(sys.argv[1]) if l.startswith("{\"ready")]' "$STATE/seeder.log" | tail -1)
    ensure_server
    torrent_clear
    mark=$(wc -l < "$STATE/seeder.log")
    adb_s shell am start -a android.intent.action.VIEW -d "'$magnet'" -n "$PKG/.ui.MainActivity" >/dev/null
    cdp_forward
    web_wait "[...document.querySelectorAll('[role=dialog]')].some(d => d.innerText.includes('magnet:') || d.innerText.includes('$TORRENT_NAME') || [...d.querySelectorAll('input, textarea')].some(e => e.value.includes('magnet:')))" >/dev/null
    shot "$KIND-add-dialog-magnet" >/dev/null
    press_web "[data-testid=add-submit]"
    # The link's x.pe peer is the listening seeder; it serves the metadata.
    listed=$(web_wait "$(torrent_when "t.state !== 'FETCHING_METADATA' && t.totalBytes > 0")")
    id=$(json_field "$listed" id)
    tail -n +"$((mark + 1))" "$STATE/seeder.log" > "$EVIDENCE/magnet-xpe.log"
    torrent_dial magnet
    if detail=$(torrent_finish magnet "$id"); then
        served=$(grep -c '"metadata"' "$EVIDENCE/magnet-xpe.log")
        tail -n +"$((mark + 1))" "$STATE/seeder.log" > "$EVIDENCE/magnet-xpe.log"
        result magnet PASS "metadata came by the link's x.pe peer ($served metadata pieces, $(grep -c '"event": "piece"' "$EVIDENCE/magnet-xpe.log") content pieces, magnet-xpe.log); content came by the incoming connection from the dialling seeder: $detail"
    else
        result magnet FAIL "$detail"
    fi
}

check_kill_server() {
    local before after
    before=$(wait_server_pid)
    if [[ $KIND == phone ]]; then adb_s shell su 0 kill -9 "$before"; else in_app kill -9 "$before"; fi
    until after=$(server_pid) && [[ -n $after && $after != "$before" ]]; do :; done
    wait_notification "Running|Idle"
    result kill_server PASS "server pid $before killed with SIGKILL; restarted as pid $after"
}

check_kill_app() {
    local app server
    app=$(app_pid); server=$(wait_server_pid)
    if [[ $KIND == phone ]]; then adb_s shell su 0 kill -9 "$app"; else in_app kill -9 "$app"; fi
    # stdin EOF must end the server.
    while sh_s ls "/proc/$server" >/dev/null 2>&1; do :; done
    result kill_app PASS "app pid $app killed with SIGKILL; server pid $server exited after it"
}

check_rotation() {
    [[ $KIND == tv ]] && { result rotation "NOT RUN" "TV has no rotation"; return; }
    cdp_forward
    local before after
    before=$(web_eval "performance.timeOrigin")
    adb_s shell settings put system accelerometer_rotation 0
    adb_s shell settings put system user_rotation 1
    until [[ $(sh_s dumpsys window displays | grep -o 'mCurrentRotation=[A-Z_0-9]*' | head -1) == *ROTATION_90* ]]; do :; done
    after=$(web_eval "performance.timeOrigin")
    shot "$KIND-landscape" >/dev/null
    adb_s shell settings put system user_rotation 0
    [[ $before == "$after" ]] && result rotation PASS "rotated to landscape without reloading the page" \
        || result rotation FAIL "page reloaded on rotation"
}

check_appearance() {
    cdp_forward
    local light dark
    adb_s shell cmd uimode night no
    light=$(web_wait "matchMedia('(prefers-color-scheme: light)').matches && getComputedStyle(document.body).backgroundColor")
    shot "$KIND-light" >/dev/null
    adb_s shell cmd uimode night yes
    dark=$(web_wait "matchMedia('(prefers-color-scheme: dark)').matches && getComputedStyle(document.body).backgroundColor")
    shot "$KIND-dark" >/dev/null
    [[ $light != "$dark" ]] && result appearance PASS "light $light, dark $dark" || result appearance FAIL "same background in both: $light"
}

check_font_scale() {
    adb_s shell settings put system font_scale 1.3
    cdp_forward
    web_wait "document.readyState === 'complete'" >/dev/null
    shot "$KIND-font-1.3" >/dev/null
    local overflow
    overflow=$(web_eval "document.documentElement.scrollWidth > innerWidth + 1")
    adb_s shell settings put system font_scale 1.0
    [[ $overflow == false ]] && result font_scale PASS "no horizontal overflow at 1.3 (screenshot $KIND-font-1.3.png)" \
        || result font_scale FAIL "page wider than the screen at font scale 1.3"
}

check_memory() {
    local app server
    app=$(pss_kb "$PKG"); server=$(pss_kb "$(server_pid)")
    sh_s dumpsys meminfo "$PKG" > "$EVIDENCE/meminfo-app.txt"
    result memory PASS "PSS app ${app} kB, server ${server} kB"
}

check_server_log() {
    server_log > "$EVIDENCE/server.log"
    local errors
    errors=$(python3 -c '
import json,sys
for line in open(sys.argv[1]):
    try: r = json.loads(line)
    except ValueError: continue
    if r.get("level") in ("ERROR", "WARN"):
        f = dict(r.get("fields", {})); f.pop("setup_code", None)
        print(r["level"], r.get("target"), json.dumps(f)[:300])' "$EVIDENCE/server.log")
    echo "$errors" > "$EVIDENCE/server-log-warnings.txt"
    if grep -q '^ERROR' <<<"$errors"; then
        result server_log FAIL "$(grep -c '^ERROR' <<<"$errors") ERROR lines (server-log-warnings.txt)"
    else
        result server_log PASS "no ERROR lines; $(grep -c '^WARN' <<<"$errors") WARN lines (server-log-warnings.txt)"
    fi
}

# RUN_EVAL: bash run after the helpers load, for steps done by hand.
if [[ -n ${RUN_EVAL:-} ]]; then eval "$RUN_EVAL"; exit; fi

for check in "$@"; do
    if declare -F "check_$check" >/dev/null; then
        "check_$check"
    else
        result "$check" "NOT RUN" "no automated check; done by hand"
    fi
done
