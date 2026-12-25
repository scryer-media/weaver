# Upload statuses and codes

## Job statuses

`status` on a job; `progress.phase` while a run is under way.

| Status | Meaning | Settled |
|---|---|---|
| `QUEUED` | Waiting its turn. Jobs start oldest first, one at a time. A job whose staging does not fit on its disk waits, and an older one that fits starts. Torrent jobs take their own turns, one at a time. | no |
| `PREPARING` | Its inputs are checked and its recovery set is made. A torrent job's source is hashed (the web says "Hashing"). | no |
| `POSTING` | Its articles are being posted. | no |
| `CHECKING` | Every article is sent; the last checks on the server are under way. | no |
| `PAUSED` | Paused by the operator, or because its state could not be saved (`errorCode` `POSTING_SAVE_FAILED`). Staging kept. `ResumeUploadJob` queues it again. | no |
| `HELD` | Held because posting was switched off during its run, or no server may post (`errorCode` `POSTING_NO_SERVER`), also when a server edit during its run leaves none; or because every server it may post to refused it (`POSTING_SERVER_REFUSED`, `POSTING_NOT_PERMITTED`). Staging and its state kept. Turning posting on, or a change to the news servers, queues held jobs again; `ResumeUploadJob` does too. | no |
| `POSTED` | Every article posted and its NZB written. | yes |
| `CREATED` | A torrent job's .torrent is made. With `errorCode` `TORRENT_SEED_FAILED` it was made but not seeded. | yes |
| `FAILED` | Stopped by an error; `errorCode` says which. | yes |
| `CANCELLED` | Cancelled by the operator. No NZB. | yes |

Staging is kept while a job is paused, held or queued again after a
restart, and deleted when the job settles or is removed.

A torrent job is never `HELD`, has no staging, and keeps no hashing
progress: a paused, or restarted, job hashes again from its start.

What each action takes:

| Action | Taken for | While posting is off |
|---|---|---|
| `PauseUploadJob` | a running, queued or held job | yes |
| `ResumeUploadJob` | a paused or held job | no: `POSTING_DISABLED` |
| `CancelUploadJob` | any job not settled | yes |
| `RemoveUploadJob` | a settled, paused, queued or held job; not one with a run under way | yes |

The same actions take torrent jobs. A torrent job's resume is refused with
`TORRENTS_DISABLED` while torrents are off; its pause, cancel and remove
are not. A pause or cancel of a torrent job whose seeding is being added
(made, about to settle `CREATED`) is refused with `TORRENT_JOB_STATE`.
Removing a torrent job deletes its .torrent and leaves any torrent
seeding it alone.

Anything else is refused with `POSTING_JOB_STATE`, or `TORRENT_JOB_STATE`
for a torrent job.

## Refusal codes

A refused call is a GraphQL error; `gql.sh` exits 1 and prints
`<code> ... <message>`. Decide on the code. Show the message to the
operator, and never retry the same input.

| `extensions.code` | From | Do |
|---|---|---|
| `FORBIDDEN` | A key below the operation's scope; or `baseDir` or `sourcePath` outside the folders the key may place downloads in; or `sourcePath` that is such a folder itself; or a tracker's .torrent for a job whose source is outside them | Stop. Name the scope the table in `SKILL.md` gives, or ask for a path inside the download folders. |
| `INVALID_INPUT` | `baseDir` not an absolute path, with `..`, or not an existing folder; an input outside `baseDir` or with `..`; more inputs than a job takes; `sourcePath` not an absolute path, with `..`, or not there | Fix the paths the message names. |
| `POSTING_DISABLED` | `PostingPlan`, `CreatePostingJob`, `ResumeUploadJob`, the three settings saves: posting is off | Stop. Turning posting on is `weaver-configure` (`SetPostingSwitch`), with the operator's yes. |
| `UPLOADS_UNAVAILABLE` | Any call that plans, makes or resumes an upload job, saves posting settings, adds a tracker's copy or turns posting on: this server has no uploads (the Android app) | Stop. No setting turns them on; another Weaver server must do it. |
| `POSTING_SETTINGS_INVALID` | A setting outside what can be posted with; `PAR_3` recovery without PAR2, in a job, the defaults or a profile; a profile name that is blank, has a control character or is over 128 bytes | Fix the field the message names. |
| `POSTING_PLAN_INVALID` | The inputs cannot be planned: none, unreadable, an empty, `.` or `..` name, a link or other entry that is not a file or folder, an input that is an operating system's own file such as `.DS_Store`, two inputs that hold the same file or give two files one name, too many, nothing with bytes, a PAR3 set over files that each hold under 40 bytes, or a PAR3 set or LZMA2 compression past the host's recovery memory; or `CreatePostingJob` has more than 32 tags or a tag over 64 bytes | Report the message. |
| `POSTING_SERVERS_INVALID` | `PostingPlan`, `CreatePostingJob`, `SavePostingProfile`: `servers`, or the profile's, has an id with no server (`reason` `SERVER_UNKNOWN`), an id twice (`SERVER_REPEATED`), or over 50 ids (`TOO_MANY_SERVERS`); `serverId` names the id | Ask which servers to use. For a profile naming a deleted server, save the profile without it (operator's yes). |
| `POSTING_PROFILE_NOT_FOUND` | `profile` names no saved profile | Re-read `PostingProfiles`. |
| `POSTING_TOO_MANY_PROFILES` | `SavePostingProfile`: 200 profiles exist | The operator deletes one first. |
| `POSTING_PASSWORD_INVALID` | `archivePassword` cannot be used; `reason` says why: `EMPTY`, `TOO_LONG` (over 128 characters), `CONTROL_CHARACTER`, or `NEEDS_7Z` (the job's packaging is `DIRECT`) | Fix the password, or set `packaging` to `SEVEN_Z`. |
| `POSTING_PASSWORD_NEEDS_KEY` | An archive password is not stored while the instance's encryption key is held in memory only | Stop. The operator configures a key store or `WEAVER_ENCRYPTION_KEY`. |
| `POSTING_JOB_NOT_FOUND` | No upload job has that id | Re-read `UploadJobs`. |
| `POSTING_JOB_STATE` | The job is not in a state the action takes (table above) | Re-read `UploadJob`; report its status. |
| `TORRENTS_DISABLED` | `TorrentCreatePlan`, `CreateTorrentJob`, `ResumeUploadJob` of a torrent job: torrents are off | Stop. Turning torrents on is `weaver-configure`, with the operator's yes. |
| `TORRENT_OPTIONS_INVALID` | A tracker or web seed URL that does not parse or is too long, too many trackers or web seeds, a comment or source too long, or more than 32 tags or a tag over 64 bytes | Fix the option the message names. |
| `TORRENT_INVALID_PIECE_SIZE` | `pieceLength` not allowed for the format (Torrent options in `SKILL.md`) | Leave it out, or pick an allowed size. |
| `TORRENT_TOO_MANY_PIECES`, `TORRENT_TOO_LARGE` | The torrent would have too many pieces, or its .torrent would be too large; the message names the smallest piece size that fits, when one does | Offer that piece size. |
| `TORRENT_SOURCE_UNREADABLE` | The source, or a file in it, cannot be read | Report the message. |
| `TORRENT_SOURCE_NOT_A_FILE` | An entry of the source is neither a file nor a folder | Report the message. |
| `TORRENT_NAME_NOT_UTF8` | A name in the source is not UTF-8 | Report the message. |
| `TORRENT_LINK_OUTSIDE_SOURCE`, `TORRENT_LINK_LOOP` | A link in the source leads outside it, or to a folder above it | Report the message. |
| `TORRENT_NO_FILES`, `TORRENT_ALL_FILES_FILTERED`, `TORRENT_ZERO_SIZE` | The source holds no files, only files starting with a dot (with `ignoreDotfiles`), or only empty files | Report the message. |
| `TORRENT_NAME_CLASH` | A path is both a file and a folder | Report the message. |
| `TORRENT_SOURCE_TOO_LARGE` | The source lists more files than a job can hold | Report the message. |
| `TORRENT_JOB_NOT_FOUND` | No torrent job has that id | Re-read `UploadJobs`. |
| `TORRENT_JOB_STATE` | The torrent job is not in a state the action takes (table above) | Re-read `UploadJob`; report its status. |
| `INTERNAL` | The store or a task failed | Report the message. Do not repeat a write. |

## Job error codes

`errorCode` and `errorText` on a `FAILED`, `HELD` or `PAUSED` job.

| `errorCode` | Meaning |
|---|---|
| `POSTING_NO_SERVER` | Held: no news server may be posted to, or none of the servers the job chose may (each is off, does not allow posting, or was deleted). A server needs to be on with **Allow posting** (`weaver-configure`); the job goes on when one may. |
| `POSTING_SERVER_REFUSED` | Held: every server the job may post to refused the account or its login (481, 482, 452, or 480 or 502 at login); the text gives the last reply. Nothing was charged to its articles. Fix the server's login (`weaver-configure`); the job goes on after the servers change, or on `ResumeUploadJob`. |
| `POSTING_NOT_PERMITTED` | Held: every server the job may post to does not allow posting (440, 500, or 483 to POST); the text gives the last reply. Nothing was charged. Use a server that allows posting; the job goes on after the servers change, or on `ResumeUploadJob`. |
| `POSTING_SAVE_FAILED` | Paused: the job's state could not be saved during its run; the text says why. `ResumeUploadJob` carries on from the last state saved. |
| `POSTING_PLAN_INVALID` | The inputs could not be planned when the run started, or a 7z archive came out larger than the PAR3 set planned for it. |
| `POSTING_INPUT_CHANGED` | An input changed between the plan and the post; the text names it. |
| `POSTING_INPUT_UNREADABLE` | An input could not be read during the post. |
| `POSTING_STAGING_FAILED` | The staging folder, or a file in it, could not be written. |
| `POSTING_RECOVERY_FAILED` | The recovery set could not be made. |
| `POSTING_ARCHIVE_FAILED` | A 7z job's archive could not be made. |
| `POSTING_PASSWORD_MISSING` | A 7z job's archive is encrypted and its stored password is gone. |
| `POSTING_ARCHIVE_CHANGED` | A 7z job's archive, rebuilt on resume, differs from the one its posted articles came from; nothing more of it is posted. |
| `POSTING_POST_FAILED` | The servers did not take the job's articles. `errorReason` says why (table below); `failedTry` gives the last try of the part that was not delivered. |
| `POSTING_STATE_UNREADABLE` | The job's saved state could not be read back. |
| `POSTING_NZB_FAILED` | Every article posted, but the NZB could not be written. |
| `TORRENT_SEED_FAILED` | `CREATED`: the .torrent was made, but seeding it could not be added; the text says why. Fetch the .torrent and add it by hand. |
| `TORRENT_SOURCE_CHANGED` | `FAILED`: the source changed while it was hashed. |
| `TORRENT_WRITE_FAILED` | `FAILED`: the made .torrent could not be written. |
| `TORRENT_UNLOADABLE` | `FAILED`: the made torrent could not be loaded back. |
| `TORRENT_HASHING_FAILED` | `FAILED`: hashing failed; the text says why. |
| `TORRENT_STATE_UNREADABLE` | `FAILED`: the job's saved listing of its source could not be read back. Make the job again. |
| Any other `TORRENT_` code | `FAILED`: the source could not be made into a torrent when the run started; the refusal code above of the same name says why. |

A server that refuses the job during a run (any of the replies above) on one
connection, while other connections of the job on it still work, is not set
aside: those go on, the article goes again uncharged, and no new connection
opens there until its backoff passes. With no connection of the job left on
it, one new connection decides; refused again, the server is set aside for
five minutes: the article goes to another server it may post to,
uncharged. While every server is set aside the job waits in place, still
`POSTING`, with `hold.code` `POSTING_HELD_SERVER_REFUSED` or
`POSTING_HELD_NOT_PERMITTED`, and tries again when the first five minutes
end. A server that refuses again is set aside for the rest of the run. The
job is `HELD` only once every server has refused twice. `failedTry` on a held
job gives the last refusal: the host, the stage (`DIAL`, `LOGIN` or
`AT_POST`) and the server's reply. Refused at `DIAL` or `LOGIN`, it is a try
of no article: its `messageId`, `sends` and `messageIds` are null. Refused at
`AT_POST`, they name the article that was offered.

## Failure reasons

`errorReason` on a `FAILED` job, beside its `errorCode`. Stable; decide on it,
not on `errorText`. For `POSTING_POST_FAILED`:

| `errorReason` | Meaning |
|---|---|
| `REJECTED` | A server refused the part's article (441 or 437) again under its Message-ID and then under a new one, after a check found the first not held. |
| `CHECK_NEVER_FOUND` | Every check for the part (STAT, then HEAD) found it missing after its reposts. |
| `RESENDS_EXHAUSTED` | The part was resent past the limit after server errors. |
| `SERVER_ERRORS_EXHAUSTED` | The server answered the part's article with an error (436, 4xx or 5xx, or a reply it could not read; or any refusal sent while the article was still going out, before the server hung up) past the limit: five sends under each of four Message-IDs. `failedTry.replyCode` and `replyText` give the last reply; both are null when it could not be read, and `errorText` says what was wrong with it. |
| `LOST_SENDS_EXHAUSTED` | The part's connection dropped with no reply past the same limit. |
| `INPUT_CHANGED` | An input changed during the post. |
| `INPUT_UNREADABLE` | An input could not be opened or read during the post. |
| `PANICKED` | The run ended on an internal fault. |

Others (`PLAN_INVALID`, `ARTICLE_UNBUILDABLE`, `BUFFER_EXHAUSTED`,
`NZB_UNWRITABLE`, `NZB_FAULTS`, `CHECKPOINT_MISMATCH`, `CANCELLED`) name a
fault in the run itself: report the text.

`failedTry`, when present: `server` (the host, never the login), `messageId`,
`stage` (`DIAL`, `LOGIN`, `AT_POST`, `SENDING`, `AWAITING_REPLY` or `CHECK`),
`replyCode` and `replyText` (the server's last reply, control characters
removed, the server's username and password shown as `***`, at most 200
characters), `sends` (POSTs of the part in the last run)
and `messageIds` (Message-IDs it has had).

A 441 or 437 to an article is checked for (STAT, then HEAD, on the same
Message-ID) before the part is posted under a new one: one found held counts
as posted. Replies refused before the article (too many connections, or 400,
480, 499, 502 or 503 to POST) are not charged to the article: the server backs off
(one second, doubling to a minute) and the article goes again. Every fault
after the article (a drop, a lost reply, 436, 400, a 5xx, or a reply Weaver
cannot read) backs the server off the same way; an article the server takes
ends the backoff.

A check (STAT, then HEAD) is asked only of the server that took the article.
Only 430 counts as missing. Any other answer (412, 480, 400, a 5xx, a drop or
no answer) is asked again after the server's backoff, and never fails the
job; while that server cannot be asked, its checks wait and the job shows its
hold.

## Hold codes

`progress.hold` on a running job that is waiting for a lane and has sent
nothing since the wait began. It is read live, not a status, and clears when
a lane sends an article or the job ends, not between retries; the job stays
`POSTING`. Lanes waiting for different reasons report one code, the first in
the order of this table.

| `hold.code` | Meaning |
|---|---|
| `POSTING_HELD_ROUTE_DOWN` | The posting route has no leg up; `hold.egress` is null. Posting resumes when a leg comes back. |
| `POSTING_HELD_UPLOAD_LIMIT_ZERO` | The upload limit of egress `hold.egress`, or the global upload limit, is zero. Posting resumes when the limit is raised. |
| `POSTING_HELD_UPLOAD_QUOTA` | The upload quota of egress `hold.egress` is past its soft or hard cap. Posting resumes when the quota resets or the cap is raised. |
| `POSTING_HELD_NOT_PERMITTED` | Every server the job may post to refused posting (440, 500, or 483 to POST; a 201 greeting alone refuses nothing) and is set aside for five minutes; `hold.egress` is null. The job tries again when the first five minutes end; a second refusal from every server holds it. |
| `POSTING_HELD_SERVER_REFUSED` | Every server the job may post to refused the account or its login (481, 482, 452, or 480 or 502 at login) and is set aside for five minutes, or a server's connections still wait after a refused login; `hold.egress` is null. The job tries again when the five minutes end; a second refusal from every server holds it. |
| `POSTING_HELD_CONNECTIONS_BUSY` | Every connection of the server is in use, downloads included; `hold.egress` is null. A download connection that is idle is asked to close for the post. Posting resumes as soon as a connection comes back. |
| `POSTING_HELD_SERVER_UNREACHABLE` | A server has dropped or refused connections, or failed to be dialled, for five minutes with no article accepted; `hold.egress` is null. Weaver keeps redialling once a minute and posting resumes when the server takes an article. |
| `POSTING_HELD_SERVER_BACKING_OFF` | A server dropped or refused connections (a 502 or 400 greeting included), could not be dialled, or is held off after errors, and Weaver waits before redialling it; `hold.egress` is null. The wait doubles from one second up to a minute. |
| `POSTING_HELD_SERVER_BUSY` | A server gives no connection for now: it says it is over its limit, or its posting route has no room for the connection; `hold.egress` is null. Weaver asks again shortly. |

The article in flight when a hold starts finishes; no new one starts until
the hold ends. Changing limits is `weaver-configure`, with the operator's yes.

A failed job is not retried by Weaver. A new job from the same inputs is a
new `CreatePostingJob`, with the operator's yes.

## Rename reasons

Each file has two names. It is posted (`to`: NZB, `Subject`, yEnc line)
under its bare name, with no folder. Its path below its picked input
(`setName`) is used only inside the PAR2, PAR3 or 7z set. Leaving the
folder off the posted name is not a rename.

`PostingPlan.renamedFiles` and `UploadJob.renamedFiles` list entries whose
posted name or set name differs from the name as read. `to` is null for an
entry not posted under a name of its own: an empty file or folder, or a
member of a `SEVEN_Z` job's archive. An entry carries every reason that
applies.

| Reason | What changed |
|---|---|
| `NOT_UTF8` | Each run of bytes that are not UTF-8 became `_`. |
| `CONTROL_CHARACTER` | Each control character became `_`. |
| `NOT_ALLOWED_IN_PAR3` | With PAR3 in a `DIRECT` job, in the set name only: each of `\`, `:`, `?`, `*`, `"`, `<`, `>` and `\|` became `_`, a trailing space or dot went, a Windows device name such as `CON` gained a leading `_`, or a part over 255 bytes was shortened. A PAR2 set made beside it records the same set name. The posted name keeps them. |
| `TOO_LONG` | The posted name was shortened so its `=ybegin` and `Subject` lines fit in 998 octets, the extension kept. |
| `DUPLICATE_AFTER_CLEANING` | Its cleaned name was another entry's, a folder's, or a recovery file's, or differed from another posted name only by spaces at its ends: ` (2)`, ` (3)` and so on was added before its extension. |
| `SAME_NAME_IN_ANOTHER_FOLDER` | A file in another folder has the same bare name: ` (2)`, ` (3)` and so on was added before the extension of its posted name. |

## Left out

`PostingPlan.leftOutFiles` lists the first 20 entries the inputs hold that
the job leaves out, and counts all of them. A folder is left out with all
it holds.

| Reason | What it is |
|---|---|
| `OS_METADATA` | A file or folder an operating system keeps beside the payload: `.DS_Store`, `Thumbs.db`, `ehthumbs.db`, `desktop.ini`, `.directory`, `Icon\r`, `.localized`, `.Spotlight-V100`, `.Trashes`, `.fseventsd`, `.TemporaryItems`, `.AppleDouble`, `.apdisk`, `$RECYCLE.BIN`, `System Volume Information`, and any name starting `._`, in any case. |
