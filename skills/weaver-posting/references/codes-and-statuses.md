# Posting statuses and codes

## Job statuses

`status` on a job; `progress.phase` while a run is under way.

| Status | Meaning | Settled |
|---|---|---|
| `QUEUED` | Waiting its turn. Jobs start oldest first, one at a time. A job whose staging does not fit on its disk waits, and an older one that fits starts. | no |
| `PREPARING` | Its inputs are checked and its recovery set is made. | no |
| `POSTING` | Its articles are being posted. | no |
| `CHECKING` | Every article is sent; the last checks on the server are under way. | no |
| `PAUSED` | Paused by the operator, or because its state could not be saved (`errorCode` `POSTING_SAVE_FAILED`). Staging kept. `ResumeUploadJob` queues it again. | no |
| `HELD` | Held because posting was switched off during its run, or no server may post (`errorCode` `POSTING_NO_SERVER`), also when a server edit during its run leaves none. Staging kept. Turning posting on, or a server that may post, queues held jobs again; `ResumeUploadJob` does too. | no |
| `POSTED` | Every article posted and its NZB written. | yes |
| `FAILED` | Stopped by an error; `errorCode` says which. | yes |
| `CANCELLED` | Cancelled by the operator. No NZB. | yes |

Staging is kept while a job is paused, held or queued again after a
restart, and deleted when the job settles or is removed.

What each action takes:

| Action | Taken for | While posting is off |
|---|---|---|
| `PauseUploadJob` | a running, queued or held job | yes |
| `ResumeUploadJob` | a paused or held job | no: `POSTING_DISABLED` |
| `CancelUploadJob` | any job not settled | yes |
| `RemoveUploadJob` | a settled, paused, queued or held job; not one with a run under way | yes |

Anything else is refused with `POSTING_JOB_STATE`.

## Refusal codes

A refused call is a GraphQL error; `gql.sh` exits 1 and prints
`<code> ... <message>`. Decide on the code. Show the message to the
operator, and never retry the same input.

| `extensions.code` | From | Do |
|---|---|---|
| `FORBIDDEN` | A key below the operation's scope; or `baseDir` outside the folders the key may place downloads in | Stop. Name the scope the table in `SKILL.md` gives, or ask for a base folder inside the download folders. |
| `INVALID_INPUT` | `baseDir` not an absolute path, with `..`, or not an existing folder; an input outside `baseDir` or with `..`; more inputs than a job takes | Fix the paths the message names. |
| `POSTING_DISABLED` | `PostingPlan`, `CreatePostingJob`, `ResumeUploadJob`, the three settings saves: posting is off | Stop. Turning posting on is `weaver-configure` (`SetPostingSwitch`), with the operator's yes. |
| `POSTING_NO_GROUPS` | `PostingPlan`, `CreatePostingJob`: no layer names a newsgroup | Ask for the groups. Offer to save them as defaults. |
| `POSTING_NO_FROM` | `PostingPlan`, `CreatePostingJob`: no layer names a From | Ask for the From. Offer to save it as a default. |
| `POSTING_SETTINGS_INVALID` | A setting outside what can be posted with; a profile name that is blank, has a control character or is over 128 bytes | Fix the field the message names. |
| `POSTING_PLAN_INVALID` | The inputs cannot be planned: none, unreadable, an empty, `.` or `..` name, a link or other entry that is not a file or folder, an input that is an operating system's own file such as `.DS_Store`, two inputs that hold the same file or give two files one name, too many, PAR2 in a `DIRECT` job over inputs from more than one folder or with a name cleaned for its set (PAR2 names each file by its path below one folder), nothing with bytes, a PAR3 set over files that each hold under 40 bytes, or a PAR3 set or LZMA2 compression past the host's recovery memory; or `CreatePostingJob` has more than 32 tags or a tag over 64 bytes | Report the message. |
| `POSTING_SERVERS_INVALID` | `PostingPlan`, `CreatePostingJob`, `SavePostingProfile`: `servers`, or the profile's, has an id with no server (`reason` `SERVER_UNKNOWN`), an id twice (`SERVER_REPEATED`), or over 50 ids (`TOO_MANY_SERVERS`); `serverId` names the id | Ask which servers to use. For a profile naming a deleted server, save the profile without it (operator's yes). |
| `POSTING_PROFILE_NOT_FOUND` | `profile` names no saved profile | Re-read `PostingProfiles`. |
| `POSTING_TOO_MANY_PROFILES` | `SavePostingProfile`: 200 profiles exist | The operator deletes one first. |
| `POSTING_JOB_NOT_FOUND` | No upload job has that id | Re-read `UploadJobs`. |
| `POSTING_JOB_STATE` | The job is not in a state the action takes (table above) | Re-read `UploadJob`; report its status. |
| `INTERNAL` | The store or a task failed | Report the message. Do not repeat a write. |

## Job error codes

`errorCode` and `errorText` on a `FAILED`, `HELD` or `PAUSED` job.

| `errorCode` | Meaning |
|---|---|
| `POSTING_NO_SERVER` | Held: no news server may be posted to, or none of the servers the job chose may (each is off, does not allow posting, or was deleted). A server needs to be on with **Allow posting** (`weaver-configure`); the job goes on when one may. |
| `POSTING_SAVE_FAILED` | Paused: the job's state could not be saved during its run; the text says why. `ResumeUploadJob` carries on from the last state saved. |
| `POSTING_PLAN_INVALID` | The inputs could not be planned when the run started, or a 7z archive came out larger than the PAR3 set planned for it. |
| `POSTING_INPUT_CHANGED` | An input changed between the plan and the post; the text names it. |
| `POSTING_INPUT_UNREADABLE` | An input could not be read during the post. |
| `POSTING_STAGING_FAILED` | The staging folder, or a file in it, could not be written. |
| `POSTING_RECOVERY_FAILED` | The recovery set could not be made. |
| `POSTING_ARCHIVE_FAILED` | A 7z job's archive could not be made. |
| `POSTING_ARCHIVE_CHANGED` | A 7z job's archive, rebuilt on resume, differs from the one its posted articles came from; nothing more of it is posted. |
| `POSTING_POST_FAILED` | The servers did not take the job's articles. |
| `POSTING_STATE_UNREADABLE` | The job's saved state could not be read back. |
| `POSTING_NZB_FAILED` | Every article posted, but the NZB could not be written. |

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
| `POSTING_HELD_CONNECTIONS_BUSY` | Every connection of the server is in use, downloads included; `hold.egress` is null. A download connection that is idle is asked to close for the post. Posting resumes as soon as a connection comes back. |
| `POSTING_HELD_SERVER_UNREACHABLE` | A server has dropped or refused connections for five minutes with no article accepted; `hold.egress` is null. Weaver keeps redialling once a minute and posting resumes when the server takes an article. |
| `POSTING_HELD_SERVER_BACKING_OFF` | A server dropped or refused connections, and Weaver waits before redialling it; `hold.egress` is null. The wait doubles from one second up to a minute. |
| `POSTING_HELD_SERVER_BUSY` | A server gives no connection for now: it is held off after errors, or its posting route refused the connection; `hold.egress` is null. Weaver asks again shortly. |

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
| `NOT_ALLOWED_IN_PAR3` | With PAR3 in a `DIRECT` job, in the set name only: each of `\`, `:`, `?`, `*`, `"`, `<`, `>` and `\|` became `_`, a trailing space or dot went, a Windows device name such as `CON` gained a leading `_`, or a part over 255 bytes was shortened. The posted name keeps them. |
| `TOO_LONG` | The posted name was shortened so its `=ybegin` and `Subject` lines fit in 998 octets, the extension kept. |
| `DUPLICATE_AFTER_CLEANING` | Its cleaned name was another entry's: ` (2)`, ` (3)` and so on was added before its extension. |
| `SAME_NAME_IN_ANOTHER_FOLDER` | A file in another folder has the same bare name: ` (2)`, ` (3)` and so on was added before the extension of its posted name. |

## Left out

`PostingPlan.leftOutFiles` lists the first 20 entries the inputs hold that
the job leaves out, and counts all of them. A folder is left out with all
it holds.

| Reason | What it is |
|---|---|
| `OS_METADATA` | A file or folder an operating system keeps beside the payload: `.DS_Store`, `Thumbs.db`, `ehthumbs.db`, `desktop.ini`, `.directory`, `Icon\r`, `.localized`, `.Spotlight-V100`, `.Trashes`, `.fseventsd`, `.TemporaryItems`, `.AppleDouble`, `.apdisk`, `$RECYCLE.BIN`, `System Volume Information`, and any name starting `._`, in any case. |
