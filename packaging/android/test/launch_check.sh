#!/usr/bin/env bash
# SPDX-License-Identifier: GPL-3.0-or-later
# Force-stop and open the app, start the server if it is stopped, and print
# whether the WebView page rendered (a body with text) or stayed blank.
#   launch_check.sh <serial> <cdp-port>
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
SERIAL=$1 PORT=$2
export SERIAL
source "$here/lib.sh"
adb_s shell am force-stop "$PKG"; wait_no_server
adb_s shell am start -W -n "$PKG/.ui.MainActivity" >/dev/null
until [[ -n $(server_pid) ]] || find_ui "Start" >/dev/null 2>&1; do :; done
[[ -z $(server_pid) ]] && { tap_ui "Start" 2>/dev/null || key DPAD_CENTER; }
wait_server_pid >/dev/null
pid=$(app_pid)
until sh_s cat /proc/net/unix | grep -q "webview_devtools_remote_$pid"; do :; done
adb_s forward "tcp:$PORT" "localabstract:webview_devtools_remote_$pid" >/dev/null
# The page has finished when the main document stopped loading: readyState
# complete, or a document that stays "loading" with no body after its
# subresources arrived. Wait on the page's own load event or on the body.
node "$here/cdp.mjs" "$PORT" wait "(document.readyState === 'complete' && document.body && document.body.innerText.length > 20) ? 'rendered' : (performance.getEntriesByType('resource').length > 3 && !document.body ? 'blank' : false)"
