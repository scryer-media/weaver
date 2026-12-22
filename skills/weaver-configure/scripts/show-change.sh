#!/bin/sh
# Print only what a write would change, for the operator to approve.
#
# Usage: show-change.sh <before.json> <after.json>
#   <before.json>  the current object: one server from ServerSettings
#                  (.data.server), one category from ListCategories or one
#                  share from ListSmbShares.
#                  For an add, a file holding {}.
#   <after.json>   the variables file for the write ({"input": {...}}), or
#                  the bare input object.
#
# Output lines: "path: before -> after" ("path: value" for an add). Fields
# the input leaves out are shown at what Weaver will store: the default or
# cleared value, or nothing when Weaver keeps the stored value (password,
# maxDownloadSpeed, downloadQuota, username, the route, postingAllowed, the
# posting route, a category's shareDest, a share's options; postingAllowed
# left out of an add is false). The username and
# password are never printed: a value being sent shows as <new secret>. The
# adopted certificate shows as its length only.
set -eu

before=${1:?usage: show-change.sh <before.json> <after.json>}
after=${2:?usage: show-change.sh <before.json> <after.json>}

jq -n -r --slurpfile b "$before" --slurpfile a "$after" '
  ($a[0] | (.input // .)) as $A
  | ($b[0] // {}) as $B
  | (if $A | has("share") then "share"
     elif $A | has("host") then "server"
     else "category" end) as $kind
  | ($B | length == 0) as $adding
  | (if $kind == "server" then
       ["host", "port", "tls", "connections", "active", "priority", "backfill",
        "retentionDays", "maxDownloadSpeed", "downloadQuota", "tlsCaCert",
        "tlsNameMismatchCertificateDerBase64", "postingAllowed", "postingRoute"]
     elif $kind == "share" then
       ["name", "host", "port", "share", "domain", "requireEncryption", "verifyUploads"]
     else ["name", "destDir", "aliases", "shareDest"] end) as $fields
  | (if $kind == "server" then
       {active: true, priority: 0, backfill: false, retentionDays: 0,
        tlsCaCert: null, tlsNameMismatchCertificateDerBase64: null}
     elif $kind == "share" then
       (if $adding
        then {port: 445, domain: "", requireEncryption: false, verifyUploads: true}
        else {} end)
     else {destDir: null, aliases: ""} end) as $defaults
  | ["maxDownloadSpeed", "downloadQuota", "postingAllowed", "postingRoute", "shareDest"] as $kept
  # An update of a share always sends its username, so only a new one is a change.
  | [ ["username", "password"][] as $f
      | select($A | has($f))
      | select($kind != "share" or $f != "username" or $A.username != $B.username)
      | "\($f): <new secret>" ] as $secrets
  | def quota: if type == "object"
      then {enabled, limitBytes, period, resetTimeMinutesLocal,
            weeklyResetWeekday, monthlyResetDay}
      else . end;
    def show($k; $v):
      if $k == "tlsNameMismatchCertificateDerBase64" and ($v | type) == "string"
      then "<certificate, \($v | length) chars>"
      else ($v | tojson) end;
    def leaves($k; $v):
      if $k == "downloadQuota" and ($v | type) == "object"
      then ($v | quota | to_entries[] | ["\($k).\(.key)", .value])
      else [$k, $v] end;
  [ $fields[] as $k
    | if ($A | has($k)) then [$k, ($A[$k] | if $k == "downloadQuota" then quota else . end)]
      elif ($kept | index($k)) then empty
      elif ($defaults | has($k)) then [$k, $defaults[$k]]
      else empty end ] as $after_fields
  | if $adding then
      ($after_fields[] | . as [$k, $v] | leaves($k; $v) | "\(.[0]): \(show(.[0]; .[1]))"),
      $secrets[]
    else
      ([ $after_fields[] | . as [$k, $v]
         | leaves($k; $v) as [$p, $new]
         | ($p | split(".")) as $path
         | ($B | getpath($path)) as $old
         | select($old != $new)
         | "\($p): \(show($k; $old)) -> \(show($k; $new))" ]
       + $secrets) as $lines
      | if ($lines | length) == 0 then "no changes" else $lines[] end
    end
'
