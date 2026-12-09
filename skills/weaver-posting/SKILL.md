---
name: weaver-posting
description: Posts files to Usenet, or makes a .torrent from them, through an operator's own Weaver server and manages the upload jobs - previews a job, makes it, watches it, pauses, resumes, cancels or removes it, downloads its NZB or .torrent, and edits the saved posting defaults and profiles - showing every change before it is made. Use when an operator wants to upload or post files to Usenet with Weaver, make and seed a torrent of files on the Weaver host, check on an upload job, get a posted job's NZB or a made .torrent, or change posting defaults or profiles.
---

# Post to Usenet or make a torrent

Exact, reviewed writes. Reads are safe. Every write is shown to the
operator first and waits for a yes.

## Prerequisites

- Complete `weaver-connect` first (sets `WEAVER_URL`, `WEAVER_API_KEY`;
  provides `../weaver-connect/scripts/gql.sh`, below
  `G="$S"/../weaver-connect/scripts/gql.sh`).
- `S` = this skill's directory (absolute). Work in a separate directory the
  operator agrees to, so output never lands inside the skill.
- Scope: as the table below. `READ` follows jobs and fetches NZBs; `CONTROL`
  previews, makes and changes jobs and fetches a made .torrent; `ADMIN`
  saves defaults and profiles.
- A Usenet post needs posting on (`UploadPresence` → `enabled`); a torrent
  job needs torrents on. Both are off by default. To turn either on, or to
  let a news server be posted to, use `weaver-configure`.
- Local tools: `curl`, `jq`; `b3sum` to check a downloaded NZB.

## Operations

| File | Root field | Scope |
|---|---|---|
| `UploadPresence` | `uploadPresence` | READ |
| `UploadJobs` | `uploadJobs` | READ |
| `UploadJob` | `uploadJob` | READ |
| `PostingPlan` | `postingPlan` | CONTROL |
| `CreatePostingJob` | `createPostingJob` | CONTROL |
| `TorrentCreatePlan` | `torrentCreatePlan` | CONTROL |
| `CreateTorrentJob` | `createTorrentJob` | CONTROL |
| `PauseUploadJob` | `pauseUploadJob` | CONTROL |
| `ResumeUploadJob` | `resumeUploadJob` | CONTROL |
| `CancelUploadJob` | `cancelUploadJob` | CONTROL |
| `RemoveUploadJob` | `removeUploadJob` | CONTROL |
| `PostingDefaults` | `postingDefaults` | READ |
| `SavePostingDefaults` | `savePostingDefaults` | ADMIN |
| `PostingProfiles` | `postingProfiles` | READ |
| `SavePostingProfile` | `savePostingProfile` | ADMIN |
| `DeletePostingProfile` | `deletePostingProfile` | ADMIN |

Each file's leading comment gives its purpose and a variables example.
`scripts/fetch-nzb.sh` downloads a job's NZB (`GET /api/uploads/<id>/nzb`,
any scope). `scripts/fetch-torrent.sh` downloads a torrent job's made
.torrent (`GET /api/uploads/<id>/torrent`, CONTROL).

A job's `kind` is `USENET` or `TORRENT`. The two kinds share the job list
and the pause, resume, cancel and remove operations.

## Settings

A job's settings resolve field by field over four layers, the first that
sets a field winning: the job's `overrides`, the `profile` it names, the
saved defaults, and Weaver's built-in values. A job freezes its resolved
settings when it is made; later saves do not change it.

| Field | Meaning |
|---|---|
| `groups` | Newsgroups to post to. No built-in value. |
| `from` | The poster's From header. No built-in value. |
| `domain` | The domain of Message-IDs. |
| `obfuscation` | `NONE` names as they are; `NAMES` hides file names in subjects; `FULL` hides subjects, posters and Message-IDs. |
| `articleBytes` | Payload bytes of one article. |
| `lineLength` | yEnc line length. |
| `check`, `checkDelayMs` | Whether posted articles are checked on the server, and after how long. |
| `recovery` | `NONE`, `PAR_2` (a PAR2 set posted with the files), `PAR_3` (a PAR3 set) or `PAR_2_AND_PAR_3` (a PAR2 set, then a PAR3 set). A PAR3 set that needs more memory than the host gives recovery creation is refused at plan time. |
| `laneCount` | The most connections the job posts on at once; null = the connections of the servers that may post. |
| `packaging` | `DIRECT` posts each file as it is. `SEVEN_Z` packs the inputs into one archive, `{name}.7z`, posted in their place, with the recovery set made over the archive; file names are then only inside the archive, and empty files and folders are packed instead of left out. |
| `compress` | A `SEVEN_Z` job's archive. Off stores every file. On, empty files, compressed media and compressed archives are stored and every other file is compressed with LZMA2 level 3. Compress on whose LZMA2 coder needs more memory than the host gives recovery creation is refused at plan time. |
| `rejectedRetries`, `rejectedReposts`, `checkTries`, `recheckDelayMs`, `missingReposts`, `resends`, `busyRetryMs` | Retry and repost tuning. Change only on the operator's request. |

`PostingPlan` returns the resolved `values` and, in `sources`, the layer
each came from (`JOB`, `PROFILE`, `DEFAULTS`, `BUILT_IN`). Read built-in
values from there; do not assume them.

## Torrent options

A torrent job takes no posting settings. `TorrentJobInput`:

| Field | Meaning |
|---|---|
| `sourcePath` | The file or folder the torrent is made from, on the Weaver host. It lies inside a folder the key may place downloads in and is not such a folder itself. |
| `name` | The job's name; the source's own name when left out. |
| `format` | `HYBRID` (the default; opens in v1 and v2 clients), `V1` or `V2`. |
| `pieceLength` | A piece size in bytes, at most 128 MiB: a power of two (`V2` and `HYBRID` raise a smaller one to 16 KiB), or for `V1` also a multiple of 16 KiB. Chosen from the payload's size when left out. |
| `private` | A private torrent uses its trackers only. |
| `trackers` | Tiers of announce URLs, in order. |
| `webSeeds` | Web seed URLs. |
| `comment`, `source` | Written into the torrent; `source` gives a torrent made for one tracker its own info hash. |
| `ignoreDotfiles` | Leave out files and folders whose names start with a dot. |
| `startSeeding` | Seed the made torrent where its source lies; true when left out. |
| `tags` | Tags for the job. |

`TorrentCreatePlan` shows the piece size and format the job would take.

## Rules

- No schema or source reads. Files in `operations/` are complete for this
  skill.
- Every write needs the operator's yes on a plain summary of it: for a new
  job the name, base folder, inputs, file and article counts, payload and
  staging bytes, groups, From and obfuscation from `PostingPlan`, and for a
  `SEVEN_Z` job its `archiveName` and whether it compresses; any empty files and folders
  (`emptyFileCount`, `emptyDirCount`), said as packed when
  `packsEmptyEntries` is true, recorded in the PAR3 set when
  `par3RecordsEmptyEntries` is true, and not posted otherwise; for a job
  action the job's id, name and status; for a save the fields before and
  after.
- Posting publishes the files to Usenet. Articles once posted are not taken
  back by a cancel or a remove. Say so in the summary for a new job.
- For a new torrent job the summary gives the source, name, file count,
  bytes, format, piece size and piece count from `TorrentCreatePlan`, and
  whether it is private, its trackers and web seeds, and whether it starts
  seeding. Seeding shares the source's files with peers.
- A tracker URL can hold a passkey. Never print or log one; show trackers
  by scheme, host and port unless the operator asks for the whole URL.
- Inputs are files and folders inside `baseDir`, on the Weaver host;
  `baseDir` must lie inside a folder the key may place downloads in. Never
  guess paths: use the ones the operator gives.
- Settings saves replace the whole layer. Build `settings` from
  `PostingDefaults` or the profile's entry in `PostingProfiles`, then
  change only the agreed fields.
- Never cancel or remove a job the operator did not name. Never remove a
  posted job before its NZB is saved, unless the operator says to. Removing
  a torrent job deletes its .torrent; a torrent seeding it is left alone.
- Every response to a file; read with jq.
- On a refusal, find its code in `references/codes-and-statuses.md`. Show
  the message; never retry the same input.

## Procedure

1. **Check posting**: `sh "$G" "$S"/operations/UploadPresence.graphql > presence.json`.
   `enabled: false`: making, previewing and resuming Usenet jobs and saving
   settings are refused; existing jobs can still be read, paused, cancelled
   and removed. Point to `weaver-configure` to turn it on. While torrents
   are off the same holds for torrent jobs, refused with
   `TORRENTS_DISABLED`.

2. **Follow jobs**: `UploadJobs` with `{"first": 50}` → `jobs.json`. Show
   one line per job:

   ```sh
   jq -r '.data.uploadJobs.items[] | if .kind == "TORRENT" then "\(.id) torrent \(.status) \(.name) \(.progress.hashedPieces // "-")/\(.torrent.totalPieces) \(.errorCode // "")" else "\(.id) usenet \(.status) \(.name) \(.progress.postedArticles // .postedArticles)/\(.totalArticles) \(.errorCode // "")" end' jobs.json
   ```

   Next page: `{"first": 50, "after": <nextAfter>}`. One job in full:
   `UploadJob` with `{"id": N}`.

3. **New job.**
   - Ask for the name, the base folder, the inputs, and a profile if any.
   - Write `vars.json` as `{"input": {name, baseDir, inputs, profile,
     overrides, tags}}` with only the overrides the operator asked for.
   - Preview: `sh "$G" "$S"/operations/PostingPlan.graphql vars.json > plan.json`.
     `POSTING_NO_GROUPS` or `POSTING_NO_FROM`: ask for the value; offer to
     save it as a default (step 6) so later jobs have it.
   - Show the summary from `plan.json` (Rules). Wait for a yes.
   - Make it: `CreatePostingJob` with the same `vars.json` → `job.json`.

   **New torrent job.**
   - Ask for the source, whether it is private, the trackers, and any other
     option the operator wants (Torrent options).
   - Write `vars.json` as `{"input": {sourcePath, private, trackers, ...}}`
     with only the options the operator gave.
   - Preview: `sh "$G" "$S"/operations/TorrentCreatePlan.graphql vars.json > plan.json`.
   - Show the summary from `plan.json` (Rules). Wait for a yes.
   - Make it: `CreateTorrentJob` with the same `vars.json` → `job.json`.

4. **Watch a job**: re-run `UploadJob` when the operator asks, not in a
   tight loop. `progress` shows the run under way; `progress.hold` says why
   it sends nothing now (hold codes in the reference). It is done when its
   status is `POSTED`, `CREATED`, `FAILED` or `CANCELLED`
   (`references/codes-and-statuses.md`). A torrent job hashes while
   `PREPARING` (`progress.hashedPieces` of `torrent.totalPieces`); once
   `CREATED`, `torrent.seedJobId` is the download job seeding it, or null
   when it was not to seed or its seeding failed (`errorCode`
   `TORRENT_SEED_FAILED`).

5. **NZB**: once `POSTED`,
   `sh "$S"/scripts/fetch-nzb.sh <id> <file.nzb> <nzbBlake3>` to a file the
   operator names. Leave out the hash when `b3sum` is missing. A `FAILED`
   job that had articles accepted keeps an NZB of only those
   (`nzbIncomplete` true, `nzbLength` set): fetch it the same way, and tell
   the operator it is not the whole upload.

   **.torrent**: once `CREATED`,
   `sh "$S"/scripts/fetch-torrent.sh <id> <file.torrent>` to a file the
   operator names (CONTROL). It holds the trackers' passkeys: say so.

6. **Defaults and profiles** (ADMIN).
   - Read `PostingDefaults` or `PostingProfiles` → `before.json`.
   - Build `{"settings": {...}}` (and `"name"` for a profile) from it with
     the agreed change; show before and after for the changed fields.
   - After a yes, run `SavePostingDefaults` or `SavePostingProfile`;
     `DeletePostingProfile` only for a profile the operator names.

7. **Job actions**: `PauseUploadJob`, `ResumeUploadJob`,
   `CancelUploadJob`, `RemoveUploadJob` with `{"id": N}`, each after a yes
   naming the job. Re-read `UploadJob` and report the new status.

## Stop and ask

- Before every write (steps 3, 6, 7).
- When posting is off or no server may post (`HELD` with
  `POSTING_NO_SERVER`): the switch and **Allow posting** are
  `weaver-configure`, with their own yes. The same for torrents off.
- When the operator has a tracker's own copy of a made torrent to seed: that
  is the web UI (**Upload**, the job, **Add tracker's .torrent**).
- When the request needs something not covered: news servers, routes, the
  staging folder, deleting the input files. Give the web UI area instead
  (**Settings**, **Upload**).
