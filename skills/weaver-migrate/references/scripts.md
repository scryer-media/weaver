# Weaver's script contract

What Weaver hands a script and what it takes back. A script lives in the
scripts directory; a **script job** wires it to one trigger with its inputs.

## Scripts directory

- `ScriptSettings` → `scriptDirectory`. The path is as Weaver sees it (in a
  container, the path inside it). First start: `WEAVER_SCRIPTS_DIR`, else
  `<data dir>/scripts`; after that the saved value wins.
- Weaver never uploads, edits or deletes a script file. The operator copies
  scripts in.
- Changing the directory turns **every** script job off. Web UI only:
  **Settings → Scripts → Configuration**, **Scripts directory**.
- A script file directly in the directory is named by its file name
  (`notify.py`). An NZBGet package folder with `manifest.json` is named by its
  folder name, not its manifest `name`. `DiscoveredScripts` lists the names, and
  `problems` lists files it could not read.
- Importing `nzbget.conf` takes NZBGet's names and saves Weaver's: a package's
  manifest `name` becomes its folder name, and `Notify` becomes `Notify.sh`. A
  name that several scripts have is refused as `SCRIPT_AMBIGUOUS`, with their
  number in `candidates`.

## Execution switch

- `scriptOffer` `NOT_OFFERED_ON_PLATFORM` (Weaver on Android): nothing runs,
  whatever the settings say. Adding or changing a script job or a script
  setting, a test run and running a job's scripts again are refused
  (`SCRIPTS_NOT_OFFERED`). What is stored still reads, and named secrets, which
  webhooks and search sources link too, can still be changed. The web UI has no
  Scripts settings. Stop.
- `executionEnabled` is off on a new install. Off: scripts are listed, never
  run, and test runs are refused (`CONFLICT`). Web label: **Run scripts**.
- `strictSecurityRefusesExecution` true (`WEAVER_STRICT_SECURITY=1` on the
  host): nothing runs, a test run is refused (`CONFLICT`) and turning execution
  on is refused (`STRICT_SECURITY`). Host setting; stop.

## Triggers

| `trigger` | Runs when | Arguments |
|---|---|---|
| `POST_PROCESSING` | an NZB download finishes Weaver's own repair and unpack | 8 (SABnzbd order) |
| `QUEUE` + `queueEvent` | the event below | none |
| `SCAN` | an NZB is added, before it is queued | none |
| `SCHEDULER` | at its schedule's times | none |
| `FEED` | an RSS feed is fetched, before Weaver reads it | none |
| `RULE` | a rule names it, for one job; nothing else starts it | none |

Torrents never run `POST_PROCESSING`. A finished torrent raises
`TORRENT_DOWNLOADED`, `JOB_DOWNLOADED` and `JOB_FINISHED`; nothing waits for a
torrent's scripts.

Queue events: `NZB_ADDED` `NZB_DOWNLOADED` `NZB_DELETED` `NZB_MARKED`
`FILE_DOWNLOADED` `URL_COMPLETED`; `TORRENT_ADDED` `TORRENT_DOWNLOADED`
`TORRENT_DELETED` `TORRENT_MARKED`; `JOB_ADDED` `JOB_DOWNLOADED` `JOB_DELETED`
(every job, beside the NZB or torrent event); `JOB_FINISHED` (every job, at its
end); `SEEDING_FINISHED` `SEEDING_STOPPED`; `CROSS_SEED_ADDED` (beside its own
`TORRENT_ADDED`) `CROSS_SEED_FAILED` (no job: one that was not proven, placed,
admitted or fetched); `QUOTA_NORMAL` `QUOTA_TRICKLE`
`QUOTA_STOPPED`; `ROUTE_DOWN` `ROUTE_UP`. `NZB_NAMED` is accepted but never
raised.

`JOB_FINISHED`: an NZB job once it is in history, complete, partial or failed;
a torrent once its download is over, its unpacking (when it unpacks) has ended
and its files are in place, or when it fails before that. A torrent whose
download is over is complete whatever its unpacking did; what that delivered is
among its files. Never for a job deleted by hand.

One job per trigger. A header that declares several triggers or queue events
becomes several jobs.

## Job settings

- `categories`: empty runs for every category. Only `POST_PROCESSING` and
  `QUEUE` jobs can be narrowed. A `RULE` job also takes no schedule and no
  `queueEvent`.
- `globalScriptsRun`: `ALWAYS` runs every-category jobs, then the category's
  own. `ONLY_WITHOUT_CATEGORY_SCRIPTS`: a category with its own jobs runs only
  those.
- `blocking` true: runs in line; the next job and the download wait. False:
  started and left; its result changes nothing.
- Timeout: `timeoutSeconds`, else `POST_PROCESSING` 24 hours, others
  `eventScriptTimeoutSeconds` (default 300). Past it: stopped, after
  `terminationGraceSeconds` (default 10) killed.

## How a script is started

| Extension | Started as |
|---|---|
| `.py` | `pythonInterpreter`, else the Python Weaver installed, else `python3` |
| `.ps1` | `pwsh -NoProfile -NonInteractive -File` |
| `.bat` `.cmd` | `batchInterpreter`, else `COMSPEC`, else `cmd.exe`, with `/D /S /C` |
| `.go` | `go run`: one file, standard library only, no module download; `goInterpreter`, else the Go Weaver installed, else `go` |
| other | executed directly; on Unix a non-executable file with a `#!` line runs through it |

- Working directory: the download's final folder (`POST_PROCESSING`), else
  the event's folder. One on a share cannot be it: the script then starts in
  Weaver's data folder.
- Host environment: only `PATH HOME USERPROFILE SYSTEMROOT WINDIR COMSPEC
  PATHEXT TEMP TMP TMPDIR LANG LC_ALL TZ`. Anything else a script read from
  the old client's environment is gone: make it an input.
- Sandbox, on a Linux host whose kernel has Landlock: a script reads and runs
  only the system folders, its interpreter and Weaver's program folder. It
  writes only its own folder (the package, or the scripts directory), the
  download's folders wherever they are (not one that is a link, holds Weaver's
  data or config folder, or is inside either and outside its download
  folders), the complete folder unless it holds the intermediate one, a
  temporary folder of its own (`TMPDIR TEMP TMP NZBOP_TEMPDIR`, removed after
  the run) and `confinementPaths`. Anything else, `HOME` and Weaver's own
  folder included, is permission denied. The network is not limited.
- Sandboxed, a run without a download (schedule, route, quota, URL) works in
  that temporary folder: files it leaves in its working directory are gone
  after the run.
- A script that writes elsewhere (a media library, a log folder): name the
  folder in `confinementPaths` with `SetScriptSettings`. A list replaces the
  saved one: send the present folders too. Absolute, at most 32, none holding
  Weaver's data or config folder, none inside either
  (`SCRIPT_FOLDER_INSIDE_STATE`).
- `confinement` on a run: `ENFORCED`, `UNCONFINED` (`unconfinedCause`:
  `NOT_LINUX` `KERNEL_TOO_OLD` `DISABLED` `REFUSED` `TURNED_OFF`) or
  `NOT_RECORDED`.
  `UNCONFINED` scripts still run, unless `requireConfinement` is true
  (default false): then the run fails and nothing is started.
- `confineScripts` (default true) false turns the sandbox off for every script.
  With `requireConfinement` true it is refused (`SANDBOX_REQUIRED_BUT_OFF`):
  send both false.

## Variables, every trigger

| Variable | Value |
|---|---|
| `WEAVER_RUN_ID` `WEAVER_INSTANCE_ID` `WEAVER_INSTANCE_NAME` `WEAVER_TRIGGER` | this run and job |
| `WEAVER_VERSION` | Weaver's version |
| `WEAVER_DATA_DIR` `WEAVER_COMPLETE_DIR` | Weaver's folders, when known |
| `WEAVER_DIRECTORY_KIND` | `share`: a folder of the download or event is on a share; `local`: all are on Weaver's machine |
| `WEAVER_API_URL` `WEAVER_RUN_TOKEN` | GraphQL URL and a token for this run only (below) |
| `WEAVER_INPUT_<NAME>` `NZBPO_<Name>` `SAB_OPTION_<NAME>` | each job input |
| `NZBOP_Version` | `16.0-weaver` |
| `NZBOP_ControlIP` `ControlPort` `ControlUsername` `ControlPassword` | the NZBGet facade; username `weaver`, password the run token |
| `NZBOP_AppDir` `MainDir` `InterDir` `DestDir` `TempDir` | Weaver's folders, when known |
| `NZBPR_<name>` | the download's parameters |

On a share, a folder variable (and `POST_PROCESSING` argument `1`) holds the
share's written form, `/smb/<host>/<share>/<path>`, which a script cannot open
as a path. `WEAVER_DIRECTORY_KIND` is about the download's or event's own
folders, not `WEAVER_COMPLETE_DIR` or the `NZBOP_` folders.

`<NAME>`: upper case, every character outside `A-Z 0-9` → `_`. `NZBPO_`,
`NZBOP_` and `NZBPR_` are set both as written and in that form
(`NZBOP_ControlIP` and `NZBOP_CONTROLIP`).

## Variables, `POST_PROCESSING`

| Weaver | SABnzbd form | NZBGet form |
|---|---|---|
| `WEAVER_JOB_ID` | `SAB_NZO_ID` | `NZBPP_NZBID` |
| `WEAVER_JOB_NAME` | `SAB_FINAL_NAME` | `NZBPP_NZBNAME` |
| `WEAVER_CATEGORY` | `SAB_CAT` | `NZBPP_CATEGORY` |
| `WEAVER_DIRECTORY` | `SAB_COMPLETE_DIR` | `NZBPP_DIRECTORY` |
| `WEAVER_FINAL_DIRECTORY` | | `NZBPP_FINALDIR` |
| `WEAVER_STATUS` | | `NZBPP_TOTALSTATUS` |
| | `SAB_FILENAME` | `NZBPP_NZBFILENAME` `NZBPP_QUEUEDFILE` |
| | `SAB_URL` | `NZBPP_URL` |
| | `SAB_PP_STATUS` | `NZBPP_STATUS` |

Also set: `SAB_VERSION` (Weaver's), `SAB_GROUP`, `SAB_STATUS` (`Running`),
`SAB_FAIL_MSG`, `SAB_FAILURE_URL` (empty), `SAB_BYTES`,
`SAB_BYTES_DOWNLOADED`, `SAB_BYTES_TRIED` (= downloaded), `SAB_PASSWORD`,
`SAB_REPAIR`, `SAB_UNPACK`, `SAB_SCRIPT`, `SAB_PROGRAM_DIR` (when known);
`NZBPP_TAGS`, `NZBPP_SCRIPTSTATUS`, `NZBPP_PARSTATUS`, `NZBPP_UNPACKSTATUS`,
`NZBPP_HEALTH`, `NZBPP_CRITICALHEALTH` (per mille).

Set but always empty: `SAB_CORRECT_PASSWORD` `SAB_DUPLICATE`
`SAB_DUPLICATE_KEY` `SAB_ENCRYPTED` `SAB_OVERSIZED` `SAB_PP` `SAB_PRIORITY`
`SAB_UNWANTED_EXT`.

Status values:
- `SAB_PP_STATUS`: `0` ok, `1` verify or repair failed, `2` unpack or move
  failed, `-1` download failed.
- `NZBPP_STATUS`: `SUCCESS/ALL`, `SUCCESS/HEALTH`, `FAILURE/BAD`,
  `FAILURE/HEALTH`, `FAILURE/PAR`, `FAILURE/UNPACK`, `FAILURE/MOVE`.
  `NZBPP_TOTALSTATUS` is the part before `/`.

Arguments (SABnzbd order): `1` final folder, `2` NZB file name, `3` job name,
`4` empty, `5` category, `6` group, `7` `SAB_PP_STATUS`, `8` empty.

## Variables, other triggers

- `QUEUE`: `WEAVER_JOB_ID` `WEAVER_JOB_NAME` `WEAVER_CATEGORY`
  `WEAVER_DIRECTORY`; `NZBNA_EVENT NZBID LASTID NZBNAME FILENAME QUEUEDFILE
  DIRECTORY URL CATEGORY PRIORITY DELETESTATUS MARKSTATUS URLSTATUS DUPEKEY
  DUPESCORE DUPEMODE TAGS` (each `NZBNA_`-prefixed). Torrent events add
  `WEAVER_PROTOCOL` (`torrent`), `WEAVER_INFOHASH_V1`, `WEAVER_INFOHASH_V2`,
  `WEAVER_TRACKER`. `SEEDING_FINISHED`: `WEAVER_SEEDING_ACTION`.
  `SEEDING_STOPPED`: `WEAVER_SEEDING_STOPPED_REASON`. `JOB_FINISHED`:
  `WEAVER_JOB_STATUS` (`complete`, `partial`, `failed`), `WEAVER_JOB_STAGE`
  (`download`, `verify`, `repair`, `extract`, `move`, or empty),
  `WEAVER_JOB_MESSAGE`, `WEAVER_JOB_SIZE` (bytes), `WEAVER_JOB_DURATION`
  (seconds). `CROSS_SEED_ADDED`, `CROSS_SEED_FAILED`:
  `WEAVER_CROSS_SEED_SOURCE_ID` (the job whose files it is of, empty when there
  is none), `WEAVER_CROSS_SEED_SOURCE_KIND` (`torrent`, `usenet`),
  `WEAVER_CROSS_SEED_ORIGIN` (`operator`, `feed`, `search`, `announce`),
  `WEAVER_CROSS_SEED_OUTCOME` (`added`, `added_partly`, `added_waiting`; or
  `not_proven`, `not_placed`, `path_taken`, `shared_piece`, `not_admitted`,
  `fetch_failed`, `not_a_torrent`, `too_large`, `unreadable`).
  `CROSS_SEED_ADDED` has no `WEAVER_TRACKER`. Quota and route events:
  `WEAVER_EGRESS_ID`, `WEAVER_QUOTA_DIRECTION`, `WEAVER_QUOTA_STATE`,
  `WEAVER_ROUTE_KIND`, `WEAVER_ROUTE_NAME`, `WEAVER_ROUTE_REASON`.
- `SCAN`: `NZBNP_DIRECTORY FILENAME NZBNAME URL CATEGORY PRIORITY TOP PAUSED
  DUPEKEY DUPESCORE DUPEMODE` (each `NZBNP_`-prefixed).
- `SCHEDULER`: `NZBSP_TASKID`.
- `FEED`: `NZBFP_FEEDID`, `NZBFP_FILENAME`.
- `RULE`: what `QUEUE` gets for the job, a torrent's four included, without
  `NZBNA_EVENT`; and `WEAVER_RULE_ID`, `WEAVER_RULE_NAME`. `WEAVER_TRIGGER` is
  `rule`. On an upload: `WEAVER_JOB_ID` `WEAVER_JOB_NAME` `WEAVER_DIRECTORY`,
  the rule's two, `WEAVER_TAGS` (comma separated), `WEAVER_UPLOAD_KIND`
  (`usenet`, `torrent`), `WEAVER_UPLOAD_STATUS` and, once it has an NZB, `WEAVER_UPLOAD_NZB`; no
  `WEAVER_CATEGORY` and no `NZBNA_*`.

No `SAB_*` job variables and no `NZBPP_*` outside `POST_PROCESSING`.

## Exit codes

| Code | Result |
|---|---|
| `0` `93` | succeeded |
| `92` | succeeded; the PAR-check request is ignored (Weaver's repair already ran) |
| `95` | skipped |
| anything else, or no exit (killed, timed out) | failed |

So `94` is a failure. A later job sees earlier results in
`NZBPP_SCRIPTSTATUS`.

## Printed lines

- Log levels: a line starting `[INFO] `, `[WARNING] `, `[ERROR] `,
  `[DETAIL] ` or `[DEBUG] `.
- Commands: `[NZB] KEY=value`. Applied as printed; a test run applies none.

| Command | Post-processing | Queue | Scan |
|---|---|---|---|
| `NZBPR_<name>=v` | yes | yes | yes |
| `MARK=BAD` | yes | yes | no |
| `DIRECTORY=path` | yes | downloaded events only | no |
| `FINALDIR=path` | yes | no | no |
| `NZBNAME` `CATEGORY` `PRIORITY` `TOP` `PAUSED` `DUPEKEY` `DUPESCORE` `DUPEMODE` | no | no | yes |

Scheduler, feed and rule scripts: no commands. A command not allowed logs
`Command X is not allowed for <event>`; a malformed one logs
`Invalid command`.

## Calling Weaver back

- NZBGet style: JSON-RPC or XML-RPC to `NZBOP_ControlIP:ControlPort` with
  `ControlUsername`/`ControlPassword`. Queue methods only; no feeds.
- Weaver style: `POST $WEAVER_API_URL` with
  `Authorization: Bearer $WEAVER_RUN_TOKEN`. The token reads the queue, history
  and its own run, and changes its run only through `scriptRun` (the same
  commands as `[NZB]`). Anything else: `NOT_ALLOWED_FOR_SCRIPT_RUN`.
- The token dies when the run ends. The `ScriptRun` scope is that token's; it
  is never an API key.

## Header

- Bare script, no header: SABnzbd adapter. Header in the first comment block
  `### NZBGET <KINDS> SCRIPT` (kinds `POST-PROCESSING`, `QUEUE`, `SCAN`,
  `SCHEDULER`, `FEED`, joined by `/`): NZBGet adapter. Go scripts write it in
  `//` comments.
- `### QUEUE EVENTS: A, B` narrows queue events (none listed = all).
  `### TASK TIME: 03:00;*:15` sets scheduler times (`*` = at start-up).
- `### OPTIONS ###` section: `#Name=default` lines become inputs. A name with
  a whole word `key`, `apikey`, `token`, `password`, `passwd`, `passphrase`,
  `secret`, or ending in `pass`, becomes a secret input with no default.
- NZBGet package: `manifest.json` (NZBGet v2 manifest) beside `main`. Options
  marked `"secret": true` are secret inputs.
- `setUpScriptFromHeader` reads the header once. Later header edits change no
  job; `headerDrift` true says the inputs no longer match. Report it; this
  skill does not reapply a header.
- A header or manifest that cannot be read, or declares nothing:
  `SCRIPT_HEADER_INVALID`. Wire the script with `CreateScriptJob` instead.

## Inputs and secrets

- Plain input: `{"name", "value"}`. `{secret:NAME}` in the value stands for the
  named secret `NAME`, letter case ignored; a run gets the value filled in, and
  it reads back with the name, as the secret is called now. No other brace is
  read. A name no secret has, or a secret over 2,000 characters or with a
  control character, is refused: `INVALID_INPUT` with `reason`
  `SECRET_UNKNOWN` or `SECRET_INVALID`, `name` and `input`.
- Named secret: `CreateSecret`, then `{"name", "secretId"}`. Write-only;
  shared by everything that links it;
  `UpdateSecret` changes all of them.
- Sealed input: `{"name", "value", "secret": true}`, kept with the job only.
  On update `{"name", "secret": true}` keeps it. This skill links named
  secrets instead, so values come only from `add-script-secret.sh`.
- Secret values are redacted from captured output.

## Test run

`TestScriptJob` runs the job's script once with the same variables and
arguments a real run gets, built from a made-up download
(`Weaver.Test.Download`, job id 2000000000, one file `weaver-test.txt`) in a
scratch folder under Weaver's data folder, removed afterwards. Inputs and
secrets are real. Commands are listed in `commands`, never applied. Held to
the job's timeout. A disabled job can be tested. Refused while execution is
off (`CONFLICT`), and where scripts are not offered
(`SCRIPTS_NOT_OFFERED`). Four already running: `SCRIPT_TEST_BUSY`; try again when
one ends.

`ScriptTestResult`: `running` false → done. `status`: `SUCCEEDED`, `SKIPPED`,
`WARNING`, `FAILED`, `TIMED_OUT`, `CANCELLED`, `INTERRUPTED`.
