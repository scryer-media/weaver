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
| `HELD` | Held because posting was switched off during its run, or no server may post (`errorCode` `POSTING_NO_SERVER`). Staging kept. Turning posting on, or a server that may post, queues held jobs again; `ResumeUploadJob` does too. | no |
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
| `FORBIDDEN` | A key below the operation's scope; or `baseDir` or `sourcePath` outside the folders the key may place downloads in; or `sourcePath` that is such a folder itself | Stop. Name the scope the table in `SKILL.md` gives, or ask for a path inside the download folders. |
| `INVALID_INPUT` | `baseDir` not an absolute path, with `..`, or not an existing folder; an input outside `baseDir` or with `..`; more inputs than a job takes; `sourcePath` not an absolute path, with `..`, or not there | Fix the paths the message names. |
| `POSTING_DISABLED` | `PostingPlan`, `CreatePostingJob`, `ResumeUploadJob`, the three settings saves: posting is off | Stop. Turning posting on is `weaver-configure` (`SetPostingSwitch`), with the operator's yes. |
| `POSTING_NO_GROUPS` | `PostingPlan`, `CreatePostingJob`: no layer names a newsgroup | Ask for the groups. Offer to save them as defaults. |
| `POSTING_NO_FROM` | `PostingPlan`, `CreatePostingJob`: no layer names a From | Ask for the From. Offer to save it as a default. |
| `POSTING_SETTINGS_INVALID` | A setting outside what can be posted with; a profile name that is blank, has a control character or is over 128 bytes | Fix the field the message names. |
| `POSTING_PLAN_INVALID` | The inputs cannot be planned: none, unreadable, names that cannot be posted, too many, nothing with bytes, or a PAR3 set or LZMA2 compression past the host's recovery memory; or `CreatePostingJob` has more than 32 tags or a tag over 64 bytes | Report the message. |
| `POSTING_PROFILE_NOT_FOUND` | `profile` names no saved profile | Re-read `PostingProfiles`. |
| `POSTING_TOO_MANY_PROFILES` | `SavePostingProfile`: 200 profiles exist | The operator deletes one first. |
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
| `POSTING_NO_SERVER` | Held: no news server may be posted to. A server needs **Allow posting** on (`weaver-configure`). |
| `POSTING_SAVE_FAILED` | Paused: the job's state could not be saved during its run; the text says why. `ResumeUploadJob` carries on from the last state saved. |
| `POSTING_PLAN_INVALID` | The inputs could not be planned when the run started. |
| `POSTING_INPUT_CHANGED` | An input changed between the plan and the post; the text names it. |
| `POSTING_INPUT_UNREADABLE` | An input could not be read during the post. |
| `POSTING_STAGING_FAILED` | The staging folder, or a file in it, could not be written. |
| `POSTING_RECOVERY_FAILED` | The recovery set could not be made. |
| `POSTING_ARCHIVE_FAILED` | A 7z job's archive could not be made. |
| `POSTING_ARCHIVE_CHANGED` | A 7z job's archive, rebuilt on resume, differs from the one its posted articles came from; nothing more of it is posted. |
| `POSTING_POST_FAILED` | The servers did not take the job's articles. |
| `POSTING_STATE_UNREADABLE` | The job's saved state could not be read back. |
| `POSTING_NZB_FAILED` | Every article posted, but the NZB could not be written. |
| `TORRENT_SEED_FAILED` | `CREATED`: the .torrent was made, but seeding it could not be added; the text says why. Fetch the .torrent and add it by hand. |
| `TORRENT_SOURCE_CHANGED` | `FAILED`: the source changed while it was hashed. |
| `TORRENT_WRITE_FAILED` | `FAILED`: the made .torrent could not be written. |
| `TORRENT_UNLOADABLE` | `FAILED`: the made torrent could not be loaded back. |
| `TORRENT_HASHING_FAILED` | `FAILED`: hashing failed; the text says why. |
| `TORRENT_STATE_UNREADABLE` | `FAILED`: the job's saved listing of its source could not be read back. Make the job again. |
| Any other `TORRENT_` code | `FAILED`: the source could not be made into a torrent when the run started; the refusal code above of the same name says why. |

## Hold codes

`progress.hold` on a running job whose lanes all wait. It is read live, not a
status, and clears by itself when the cause ends; the job stays `POSTING`.

| `hold.code` | Meaning |
|---|---|
| `POSTING_HELD_UPLOAD_QUOTA` | The upload quota of egress `hold.egress` is past its soft or hard cap. Posting resumes when the quota resets or the cap is raised. |
| `POSTING_HELD_UPLOAD_LIMIT_ZERO` | The upload limit of egress `hold.egress`, or the global upload limit, is zero. Posting resumes when the limit is raised. |
| `POSTING_HELD_ROUTE_DOWN` | The posting route has no leg up; `hold.egress` is null. Posting resumes when a leg comes back. |
| `POSTING_HELD_SERVER_UNREACHABLE` | A server has dropped or refused connections for five minutes with no article accepted; `hold.egress` is null. Weaver keeps redialling once a minute and posting resumes when the server takes an article. |
| `POSTING_HELD_CONNECTIONS_BUSY` | Every connection of the server is in use by work in flight, downloads included; `hold.egress` is null. A connection a download holds while idle is given up for the post at once and does not hold the job. Posting resumes as soon as a connection comes back. |

The article in flight when a hold starts finishes; no new one starts until
the hold ends. Changing limits is `weaver-configure`, with the operator's yes.

A failed job is not retried by Weaver. A new job from the same inputs is a
new `CreatePostingJob`, with the operator's yes.
