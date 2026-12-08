#!/bin/sh
# Download a job's NZB to one file the operator names: a posted job's, or a
# failed job's NZB of only the articles accepted before it failed.
#
#   fetch-nzb.sh <job-id> <file.nzb> [expected-blake3]
#
# The file must not exist yet; nothing else is written, replaced or removed.
# With expected-blake3 (the job's nzbBlake3) and b3sum installed, the file is
# kept only when its BLAKE3 matches. Prints only the file name and its size.
#
# Needs WEAVER_URL and WEAVER_API_KEY (any scope) in the environment, plus
# curl. The key is passed to curl on stdin, never on the command line, and
# is never printed.
#
# Exit codes: 0 ok, 2 usage or environment, 3 refused by Weaver, 4 bad
# download or transport failure.
set -eu

usage() {
  echo "usage: fetch-nzb.sh <job-id> <file.nzb> [expected-blake3]" >&2
  exit 2
}

[ $# -eq 2 ] || [ $# -eq 3 ] || usage
id=$1
out=$2
expected=${3:-}
case $id in
  ''|*[!0-9]*) usage ;;
esac
[ -n "$out" ] || usage

[ -n "${WEAVER_URL:-}" ] || { echo "WEAVER_URL is not set; complete weaver-connect first" >&2; exit 2; }
[ -n "${WEAVER_API_KEY:-}" ] || { echo "WEAVER_API_KEY is not set; complete weaver-connect first" >&2; exit 2; }
command -v curl >/dev/null 2>&1 || { echo "missing tool: curl" >&2; exit 2; }
if [ -n "$expected" ]; then
  command -v b3sum >/dev/null 2>&1 || { echo "missing tool: b3sum (or leave out expected-blake3)" >&2; exit 2; }
fi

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

url=${WEAVER_URL%/}/api/uploads/$id/nzb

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
  404)
    echo "refused: HTTP 404: job $id has no NZB (not posted, removed, or no such job)" >&2
    exit 3 ;;
  421)
    echo "refused: HTTP 421: the host name in WEAVER_URL is not allowed" >&2
    exit 3 ;;
  *)
    echo "refused: HTTP $status: the NZB could not be read" >&2
    exit 3 ;;
esac

if [ -n "$expected" ]; then
  got=$(b3sum --no-names "$part")
  if [ "$got" != "$expected" ]; then
    echo "download does not match nzbBlake3 (got $got); nothing saved" >&2
    exit 4
  fi
fi

# ln never replaces an existing file; the trap then drops the part name.
ln -- "$part" "$out" || { echo "refusing: $out appeared meanwhile; name a new file" >&2; exit 2; }
bytes=$(wc -c < "$out" | tr -d ' ')
echo "saved: $out ($bytes bytes)"
