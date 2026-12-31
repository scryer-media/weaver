# From SABnzbd

## What carries over

| Item | How |
|---|---|
| News servers | first-run setup imports them, untested; else `weaver-configure` (`references/servers.md` there) |
| Categories and their folders | first-run setup; else `weaver-configure` (`references/categories.md` there) |
| Complete, incomplete, watched and scripts folders; speed limit | first-run setup; else the Weaver web UI |
| Schedules: pause and resume, speed limit, server on and off, quota on and off, history clean-up | first-run setup; else the Weaver web UI |
| Post-processing scripts | this skill, as `POST_PROCESSING` jobs |
| Queue, history, downloads in progress | not imported: finish them in SABnzbd or re-add them in Weaver |
| Everything else (RSS, sorting, notifications) | not covered here; the Weaver web UI |

First-run setup reads `sabnzbd.ini`, which the operator uploads in the web UI.
A folder under `~/`, or a relative one, is read under the home folder of the
user Weaver runs as; a category's relative folder is under the complete folder.
A folder is saved only when it exists on the Weaver host under that path and
Weaver's setting for it is empty: a folder that is set is kept, except Weaver's
own first scripts folder. A category whose folder does not exist is saved
without one. A category's priority,
post-processing level and `None` script do not carry over. SABnzbd's queue and
history are not imported.

When SABnzbd ran in a container, its config names the container's paths. The
operator enters each mount under "Path mapping" on the import step: the
container's path, and the same folder as Weaver sees it. The complete,
incomplete, watched and scripts folders and the category folders are then
looked for, and saved, where the mapping puts them.

A config's paths are read as its own system writes them, whatever Weaver runs
on: `D:\Downloads` and `films` are `D:\Downloads\films`. A config from Windows
needs a mapping on Linux or macOS, and one with `/` paths needs one on Windows.

A schedule arrives on or off as it was in SABnzbd. A speed limit in percent is
worked out from the config's own line speed. A server schedule is saved only
when that server is in Weaver. Not imported: watched-folder scans, RSS fetches,
shutdown, restart, backup, and pause or resume of one category or priority.

A script of the config that is already in Weaver's scripts directory can be
imported as a **disabled** job under the script's file name, for the categories
that used it. Check `ListScriptJobs` before creating a second one.

## Scripts

Weaver runs a script without an NZBGet header under the SABnzbd contract, as
post-processing only: same 8 arguments in the same order, `SAB_*` variables,
exit `0` for success. Most scripts run unchanged.

A SABnzbd pre-queue or notification script has no Weaver equivalent. Leave it
in SABnzbd and tell the operator, or rewrite it for a `SCAN` or `QUEUE` job
against `references/scripts.md`.

## Inputs

`script-needs.sh` output → Weaver. A name not in this table, or a row marked
"no equivalent", needs a changed copy.

| Script reads | Weaver |
|---|---|
| `argv[1]` final folder | same |
| `argv[2]` NZB file name | same |
| `argv[3]` job name | same |
| `argv[4]` | always empty |
| `argv[5]` category | same |
| `argv[6]` group | same |
| `argv[7]` status | same (`0` ok, `1` verify/repair, `2` unpack/move, `-1` download) |
| `argv[8]` | always empty |
| `SAB_NZO_ID` | Weaver job id |
| `SAB_FINAL_NAME` `SAB_FILENAME` `SAB_CAT` `SAB_GROUP` `SAB_COMPLETE_DIR` | same meaning |
| `SAB_PP_STATUS` `SAB_FAIL_MSG` `SAB_URL` `SAB_PASSWORD` | same meaning |
| `SAB_BYTES` `SAB_BYTES_DOWNLOADED` | same meaning |
| `SAB_BYTES_TRIED` | equals `SAB_BYTES_DOWNLOADED` |
| `SAB_REPAIR` `SAB_UNPACK` | `1` when `NZBPP_PARSTATUS` / `NZBPP_UNPACKSTATUS` is not `0` |
| `SAB_STATUS` | always `Running` |
| `SAB_VERSION` | Weaver's version: a version check written for SABnzbd may misread it |
| `SAB_SCRIPT` | the script's name |
| `SAB_PROGRAM_DIR` | Weaver's program folder, when known |
| `SAB_FAILURE_URL` | always empty: no equivalent |
| `SAB_CORRECT_PASSWORD` `SAB_DUPLICATE` `SAB_DUPLICATE_KEY` `SAB_ENCRYPTED` `SAB_OVERSIZED` `SAB_PP` `SAB_PRIORITY` `SAB_UNWANTED_EXT` | always empty: no equivalent |
| any other `SAB_*` | not set: no equivalent |
| `env:NAME` (non-SAB) | not passed through: make `NAME` an input and read `SAB_OPTION_NAME` |
| `env:(all)` | only the listed host variables and Weaver's: check what it relies on |
| calls to SABnzbd's API | some are answered: see "Calls to SABnzbd's API" |

"No equivalent" with a script that only logs the value: wire unchanged and
tell the operator the value is empty. With a script that decides on it:
changed copy, or leave the script in SABnzbd.

## Calls to SABnzbd's API

Weaver answers SABnzbd 5.2's API at `<base>/api` and `<base>/sabnzbd/api`,
where `<base>` is `WEAVER_URL`. The script sends a Weaver API key as `apikey`:
make it a secret input. The address and key come from the script, never from
SABnzbd's own variables, which Weaver does not set.

| `mode` | Key scope |
|---|---|
| `version` `auth` | no key |
| `get_config` `get_cats` `get_scripts` `fullstatus` `queue` `history` (lists) | **Read only** or above |
| `queue` with `name=delete`, `pause`, `resume` or `priority` | **Control the queue** |
| `history` with `name=delete` | **Control the queue** |
| `addfile` `addurl` `pause` `resume` `retry` `change_cat` | **Control the queue** |
| `set_config` `restart` `shutdown` and others that change the server | refused |
| any other | `not implemented` |

- A job's id there is `SABnzbd_nzo_<Weaver job id>`. `SAB_NZO_ID` is the bare
  job id: a script that sends it back adds the prefix.
- A call not listed: rewrite as in `references/scripts.md`, "Calling Weaver
  back".

## Example change

SABnzbd passed the variable `PUSHOVER_TOKEN` from its own environment:

```diff
-token = os.getenv("PUSHOVER_TOKEN")
+token = os.getenv("SAB_OPTION_PUSHOVER_TOKEN")
```

Then an input named `PUSHOVER_TOKEN`, linked to a secret.

## Old config file

`sabnzbd.ini` holds passwords and API keys. Never print it. A secret the
script needs moves file to file:
`add-script-secret.sh <name> vars.json --ini sabnzbd.ini <key>`, the key named
by the operator. A key that appears in several sections (one per server or
category) is refused: the operator writes that value to a file instead.

## Pointing an Arr app at Weaver

Weaver answers SABnzbd's API. Keep the client type **SABnzbd** in the Arr app
and give it Weaver's address and key:

| Field | Value |
|---|---|
| Host, port, TLS | from `WEAVER_URL` |
| URL base | Weaver's base path from `WEAVER_URL`, if any (the API sits at `<base>/api`) |
| API key | a Weaver API key with **Control the queue** scope, made by the operator |
| Username, password | empty |
| Category | a Weaver category name or alias |

A category the client sends is matched to a Weaver category by name
(case-insensitive) or alias. An unmatched name becomes a folder of that name
under Weaver's complete folder. The client is shown the name it sent.

Weaver's client goes in beside the old one, as a second SABnzbd client. Keep
both until the operator cuts over. The cut-over (removing the old client in the
Arr app) is the operator's.
