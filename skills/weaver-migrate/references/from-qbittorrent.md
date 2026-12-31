# From qBittorrent

## Before anything

Torrents in Weaver are available unless the host environment variable
`WEAVER_TORRENTS` turns them off (any value but `1` or `true`), and run once
turned on in Weaver's settings. Turned off by the variable, Weaver has no
qBittorrent API at all. Both are the operator's.

## What carries over

| Item | How |
|---|---|
| Categories and their folders | first-run setup; else `weaver-configure` (`references/categories.md` there) |
| Folders, speed limits, listen port, seeding limits, connection and upload limits, DHT, PeX, local discovery, encryption | first-run setup; else the Weaver web UI |
| Alternative speed limits and their hours | first-run setup, as schedules; else the Weaver web UI |
| "Run external program" commands | this skill, as `QUEUE` jobs |
| Torrents, resume data | the torrent import: a step of first-run setup, or its panel in Settings, from qBittorrent's `BT_backup` folder |
| Everything else (trackers, RSS, per-torrent limits, anonymous mode) | not covered here; the Weaver web UI |

First-run setup reads `qBittorrent.conf`, and `categories.json` beside it, which
the operator uploads in the web UI. A folder is saved only when it exists on the
Weaver host under the same path and Weaver's setting for it is empty: a folder
that is set is kept. A category whose folder does not exist is saved without
one. The "run external program" commands are not made script jobs.

When qBittorrent ran in a container, its config names the container's paths. The
operator enters each mount under "Path mapping" on the import step: the
container's path, and the same folder as Weaver sees it. The complete,
incomplete and category folders, and the torrent setting for unfinished
torrents, are then looked for, and saved, where the mapping puts them.

Torrents come over separately, from the `BT_backup` folder (`.fastresume` and
`.torrent` files, and `queue`). Each is added stopped, uses its files where they
are, and is rechecked; give a path mapping when Weaver sees the folders under
other paths. A torrent whose files are not in its qBittorrent save path moves
there: a finished one once the recheck has found it whole, an unfinished one
when it finishes. For an automatically managed torrent the save path comes from
`qBittorrent.conf` and `categories.json`; without them it stays where it is and
its row says "Final folder not known".

The alternative speed limits become two schedules: the alternative limits when
the hours start, the normal limits when they end. They are off when
qBittorrent's scheduler was off. A schedule in Weaver lowers the saved speed
limit and never raises it: alternative limits above the normal ones have no
effect.

## Scripts

Weaver has no qBittorrent script adapter. qBittorrent runs a command line
with `%X` placeholders; Weaver runs a script file from its scripts directory
with no arguments and hands the values as variables. Every qBittorrent
command therefore needs a small wrapper script: always a changed copy.

| qBittorrent hook | Weaver job |
|---|---|
| run on torrent added | `QUEUE`, `queueEvent` `TORRENT_ADDED` |
| run on torrent finished | `QUEUE`, `queueEvent` `TORRENT_DOWNLOADED` |

A torrent never waits on its scripts. The program the command calls must
exist on the Weaver host, on the reduced `PATH` (`references/scripts.md`).

## Placeholders

Get the command line from the operator (copied from qBittorrent's settings
into a file); then `script-needs.sh --command <file>`.

| Placeholder | Weaver variable |
|---|---|
| `%N` torrent name | `NZBNA_NZBNAME` (also `WEAVER_JOB_NAME`) |
| `%L` category | `NZBNA_CATEGORY` (also `WEAVER_CATEGORY`) |
| `%G` tags | `NZBNA_TAGS`, comma separated |
| `%F` content path | `NZBNA_DIRECTORY`: the file of a single-file torrent named as the torrent, else its folder |
| `%D` save path | `WEAVER_DIRECTORY`, also the working directory unless it is on a share (Weaver's complete folder before the torrent is placed) |
| `%I` info hash v1 | `WEAVER_INFOHASH_V1`, empty when none |
| `%J` info hash v2 | `WEAVER_INFOHASH_V2`, empty when none |
| `%T` current tracker | `WEAVER_TRACKER`: the tracker last announced to, else the first. Can hold a passkey: the wrapper must never print it |
| `%R` root path | no equivalent |
| `%C` number of files | no equivalent |
| `%Z` torrent size | no equivalent |
| `%K` torrent ID | no equivalent; `WEAVER_INFOHASH_V1` / `V2` identify the torrent |

"No equivalent": pass an empty string and tell the operator, or keep that
command in qBittorrent.

## Example wrapper

qBittorrent command:

```
/usr/local/bin/notify.sh "%N" "%L" "%F" "%I"
```

Wrapper `notify-wrapper.sh` for the scripts directory, executable:

```sh
#!/bin/sh
exec /usr/local/bin/notify.sh "$NZBNA_NZBNAME" "$NZBNA_CATEGORY" \
  "$NZBNA_DIRECTORY" "$WEAVER_INFOHASH_V1"
```

Then `CreateScriptJob` with `"trigger": "QUEUE"`,
`"queueEvent": "TORRENT_DOWNLOADED"`, `"enabled": false`.

## Old config file

`qBittorrent.conf` holds the Web UI password hash and other secrets. Never
print it. The command line is copied by the operator, not read from the file.
A secret the program needs moves file to file with `add-script-secret.sh`
and becomes an input (`WEAVER_INPUT_<NAME>` in the wrapper).

## Pointing an Arr app at Weaver

Keep the Arr app's **qBittorrent** download client type; change it to point at
Weaver:

| Field | Value |
|---|---|
| Host, port, TLS | from `WEAVER_URL` |
| URL base | Weaver's base path from `WEAVER_URL`, if any (the API sits at `<base>/api/v2/`) |
| Username | anything |
| Password | a Weaver API key with **Control the queue** scope, made by the operator |
| Category | a Weaver category |

A **Control the queue** key may create a category by name through this API;
setting its folder or seeding goals that way needs **Full administration**.
Create categories in Weaver first (`weaver-configure`).

Keep both clients until the operator cuts over. The cut-over is the
operator's.
