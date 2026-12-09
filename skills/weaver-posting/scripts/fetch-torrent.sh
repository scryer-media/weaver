#!/bin/sh
# Download the .torrent a CREATED torrent job made to one file the operator
# names. It names the job's trackers, passkeys included; a key below ADMIN
# gets it with any user, password and query taken out of its web seeds.
#
#   fetch-torrent.sh <job-id> <file.torrent> [expected-length]
#
# The file must not exist yet; nothing else is written, replaced or removed.
# With expected-length (the job's torrent.torrentLength), the file is kept
# only when it has that many bytes; pass it only with an ADMIN key, or when
# no web seed has a user, password or query, since taking those out changes
# the length. Prints only the file name and its size.
#
# Needs WEAVER_URL and WEAVER_API_KEY (CONTROL or ADMIN scope) in the
# environment, plus curl. The key is passed to curl on stdin, never on the
# command line, and is never printed.
#
# Exit codes: 0 ok, 2 usage or environment, 3 refused by Weaver, 4 bad
# download or transport failure.
set -eu

usage() {
  echo "usage: fetch-torrent.sh <job-id> <file.torrent> [expected-length]" >&2
  exit 2
}

[ $# -eq 2 ] || [ $# -eq 3 ] || usage
id=$1
out=$2
expected=${3:-}
case $id in
  ''|*[!0-9]*) usage ;;
esac
case $expected in
  *[!0-9]*) usage ;;
esac
[ -n "$out" ] || usage

[ -n "${WEAVER_URL:-}" ] || { echo "WEAVER_URL is not set; complete weaver-connect first" >&2; exit 2; }
[ -n "${WEAVER_API_KEY:-}" ] || { echo "WEAVER_API_KEY is not set; complete weaver-connect first" >&2; exit 2; }
command -v curl >/dev/null 2>&1 || { echo "missing tool: curl" >&2; exit 2; }

if [ -e "$out" ] || [ -L "$out" ]; then
  echo "refusing: $out already exists; name a new file" >&2
  exit 2
fi
out_dir=$(dirname -- "$out")
[ -d "$out_dir" ] && [ -w "$out_dir" ] || { echo "cannot write in $out_dir" >&2; exit 2; }

# Download beside the target, then move it into place only when it is
# whole, so a refusal never leaves a file under the operator's name.
part=$(mktemp "$out.part.XXXXXX")
trap 'rm -f "$part"' EXIT HUP INT TERM

url=${WEAVER_URL%/}/api/uploads/$id/torrent

set +e
status=$(printf 'header = "Authorization: Bearer %s"\n' "$WEAVER_API_KEY" \
  | curl --silent --show-error --config - \
      --output "$part" \
      --write-out '%{http_code}' \
      "$url")
curl_status=$?
set -e

if [ "$curl_status" -ne 0 ]; then
  echo "request to $url failed before Weaver answered (curl exit $curl_status)" >&2
  exit 4
fi

case $status in
  200) ;;
  401)
    echo "refused: HTTP 401: the key was not accepted; redo weaver-connect" >&2
    exit 3 ;;
  403)
    echo "refused: HTTP 403: the key is below CONTROL scope" >&2
    exit 3 ;;
  404)
    echo "refused: HTTP 404: job $id made no .torrent (not created, removed, or no such job)" >&2
    exit 3 ;;
  409)
    echo "refused: HTTP 409: the made .torrent is gone or changed on disk" >&2
    exit 3 ;;
  421)
    echo "refused: HTTP 421: the host name in WEAVER_URL is not allowed" >&2
    exit 3 ;;
  *)
    echo "refused: HTTP $status: the .torrent could not be read" >&2
    exit 3 ;;
esac

if [ -n "$expected" ]; then
  got=$(wc -c < "$part" | tr -d ' ')
  if [ "$got" != "$expected" ]; then
    echo "download is $got bytes, not torrentLength $expected; nothing saved" >&2
    exit 4
  fi
fi

# ln never replaces an existing file; the trap then drops the part name.
ln -- "$part" "$out" || { echo "refusing: $out appeared meanwhile; name a new file" >&2; exit 2; }
bytes=$(wc -c < "$out" | tr -d ' ')
echo "saved: $out ($bytes bytes)"
