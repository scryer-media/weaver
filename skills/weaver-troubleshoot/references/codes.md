# Codes to branch on

GraphQL error codes: `../weaver-connect/references/errors.md`. This file
covers the values inside answers. Times ending `EpochMs` are milliseconds
since the epoch (UTC); convert before quoting them.

## Job state and outcome

`state` (`QueueItemState`) is where a job is. `outcome` (`JobOutcome`) is how
it ended: `COMPLETE`, `PARTIAL`, `FAILED`, or null while it runs. Decide on
`outcome`, not `state`: a Partial job shows `state` `FAILED`.

| `state` | Meaning |
|---|---|
| `AWAITING_QUEUE_SCRIPTS` | Queue scripts run before it starts |
| `QUEUED` | Waiting to download, or queued for repair, unpack or post-processing (`postState` says which) |
| `DOWNLOADING` | Fetching articles |
| `FETCHING_REPAIR_DATA` | Payload in; recovery articles still being fetched |
| `FINALIZING_DOWNLOAD` | Download finishing |
| `CHECKING`, `VERIFYING` | Checking files against the recovery data |
| `REPAIRING` | Repairing from recovery data |
| `EXTRACTING` | Unpacking archives |
| `FINALIZING` | Moving output to the complete folder, or sending it to an SMB share (`deliveryStage` says which) |
| `POST_PROCESSING` | Post-processing scripts run |
| `COMPLETED` | Delivered whole |
| `FAILED` | Failed, cancelled, or Partial (see `outcome`) |
| `PAUSED` | Held by the operator |
| `FETCHING_METADATA`, `CHECKING_FILES`, `SEEDING`, `STALLED` | Torrent jobs |

**Partial.** Only when at least one truly usable file was delivered: a
complete end file the operator can open, on disk, after every unpack. Never
usable on their own: an archive volume, a split part, a recovery file (PAR2,
PAR3, `.rev`), an SFV. Nothing usable is Failed. Examples:

- One `.mkv` in a five-volume RAR, one volume lost, nothing rebuilds it:
  Failed.
- Two files in the archive, one unpacked whole: Partial.
- No recovery, three plain files, one lost an article: Partial.
- Two whole files, the final move could read only one: Partial, with the
  move's cause. Nothing usable reached the complete folder: Failed.

`health` is per mille: 1000 means no article lost. `failedBytes` > 0 means
articles were lost.

## Why a live job waits

`waitReason` (`QueueWaitReason`), after download:

| Value | Meaning |
|---|---|
| `REPAIR_CAPACITY`, `EXTRACTION_CAPACITY`, `POST_PROCESSING_CAPACITY` | Another job holds that step's slot |
| `DISK_SPACE` | Waits for room on a disk |
| `DISK_TOO_SMALL` | The disk cannot hold what is left even when empty |

`downloadWaitReason` (string), before or during download:

| Value | Meaning |
|---|---|
| `propagation_delay` | Waits for the propagation delay after posting |
| `nzb_slot` | Waits its turn for an active download slot |
| `disk_space` | Waits for room; `diskNeedBytes` vs `diskFreeBytes` |
| `disk_too_small` | The disk never holds what is left above the reserve; it never starts there and never fails for it |
| `login_refused:<host:port>[, ...]` | Its work waits on servers that refuse the login |
| `byte_pressure` | Fetched bytes waiting to be decoded or written reached the hard limit |
| `no_server` | No NNTP server is configured |
| `checkpoint` | After a restart, the saved checkpoint holds every article it could fetch |
| `connections_posting` | Every server its work may use is full with no idle download connection, and uploads hold some of those connections; it starts when one of them frees |
| `NNTP authentication blocked` | An article waits a second after a login refusal |
| `provider connection capacity unavailable` | An article waits to retry: the provider had no connection free |
| `NNTP server quota blocked` | An article waits to retry: the server's download quota is spent |
| `no eligible NNTP server` | An article waits to retry: no server could take it |
| `NNTP server's network route is full` | An article waits to retry: the server's network route is full |
| `NNTP lane replaced` | An article waits to retry: its connection was replaced before it was asked |
| `NNTP connection unavailable` | An article waits to retry: a connection to the server could not be made |
| `NNTP BODY transport unavailable` | An article waits to retry: the connection failed or no answer came |
| `Restoring saved job` | Being restored after a restart |

`byte_pressure`, `no_server`, `checkpoint` and `connections_posting` show
only while the job has work to fetch and holds no connection.

`diskWrite`: `slow` true means its volume writes slowly; `draining` true
means writes wait for buffered data to reach disk.

## Attention codes (`attention.code`)

| Code | On | Meaning |
|---|---|---|
| `JOB_FAILED` | live, history | The job failed; `message` is the error |
| `ATTENTION` | live, history | An error on a job that did not fail |
| `CANCELLED` | history | Cancelled |
| `WAITING_FOR_VOLUMES` | live | Unpack waits for archive volumes still to arrive |
| `AWAITING_REPAIR` | live | Unpack waits for a repair |
| `UNHEALTHY_ARTICLES` | live | More was lost than recovery can cover; `lostBytes` is how much. When the servers say the articles are gone, the files that lost one are no longer fetched. A smaller loss shows in `failedBytes` and `health` alone |

## Failed sends (`failure.code`)

`failure` (`ShareSendFailure`) says why a job's files could not be sent to its
SMB share. Null for a job that failed for anything else, and for one that
failed before Weaver kept it: then only `error` says why. `file` is the file
or folder it was about, or null: relative to the share for a refusal of the
server's, relative to the job's folder for `NAME_INVALID`, `VERIFY_FAILED` and
`LOCAL_READ`.

| `code` | Meaning |
|---|---|
| `SIGN_IN_REFUSED` | The username or password is refused, or no password is saved |
| `SESSION_REFUSED` | The server turned the session away without refusing the username or password |
| `ACCESS_DENIED` | The account may not write to `file`, or may not use the share at all when it is null |
| `ENCRYPTION_UNAVAILABLE` | `requireEncryption` is on and the server does not encrypt |
| `ENCRYPTION_REQUIRED` | The server requires encryption, and signed the account in as a guest |
| `SHARE_NOT_FOUND` | The server has no share of that name |
| `SHARE_GONE` | The saved share was deleted, or the category no longer names it |
| `NAME_INVALID` | The share cannot hold the name of `file` |
| `VERIFY_FAILED` | `file` on the share differs from the job's |
| `LOCAL_READ` | `file` could not be read on Weaver's machine |
| `MISSING_ON_SHARE`, `ALREADY_EXISTS`, `NOT_A_DIRECTORY`, `IS_A_DIRECTORY`, `DIRECTORY_NOT_EMPTY`, `IS_A_LINK`, `DIFFERENT_SHARE` | What is on the share is not what the send left there; something else may write to the folder |
| `TOO_LARGE` | A file is over the size the server takes |
| `LINKS_UNSUPPORTED`, `COPY_UNSUPPORTED`, `FLUSH_UNSUPPORTED`, `SPARSE_UNSUPPORTED`, `RESERVE_UNSUPPORTED` | The server lacks an operation the send used |
| `RESUME_REFUSED`, `CHECKPOINT_UNREADABLE` | An upload that was cut short could not go on |
| `TAMPERED`, `MALFORMED_REPLY`, `UNEXPECTED_STATUS`, `SHORT_WRITE` | The server's answers fail their integrity check, or make no sense. Report it with `error`. |

## Global holds (`downloadBlock.kind`)

| Kind | Meaning | Look at |
|---|---|---|
| `NONE` | Nothing holds downloads | |
| `MANUAL_PAUSE` | The operator paused Weaver (web label **Pause Weaver**) | `resumeAtEpochMs` |
| `SPEED_TEST` | A speed test runs | |
| `SCHEDULED` | The schedule holds or limits | `scheduleHoldReason`, `speedLimitInForce` |
| `EGRESS_QUOTA` | A network route's data quota is spent | `egressName`, `usedBytes`, `limitBytes`, `windowEndsAtEpochMs` |
| `SERVER_QUOTA` | A news server's data quota is spent | same |
| `WIFI` | Android: **Wi-Fi only** is on and the device is off Wi-Fi; a resume does not lift it | |

`scheduleHoldReason` is set while the schedule holds every new download:
`INITIAL_REPLAY` (the schedules have not been applied since startup yet),
`STATE_UNAVAILABLE` (they could not be read), `ACTION_FAILED` (an action
failed), `EVALUATION_FAILED` (they could not be evaluated). `ServiceLogs`
has the rule and the error.

`pausedClasses` lists the job classes (`NZB`, `TORRENT`) paused on their own.
`classResumes` gives the ones whose pause lifts by itself, and when
(`resumeAtEpochMs`); one not in it waits to be
resumed, or for the schedule that paused it.

## News servers (`ServerHealth`)

- `state`: `HEALTHY`, `DEGRADED`, `COOLING_DOWN`, `DISABLED`.
- `activity`: `DOWNLOADING`, `IDLE`, `PREPARING`, `OVER_LIMIT`,
  `COOLING_DOWN`, `DEGRADED`, `DISABLED`.
- `down`: out of use (a fault or a transport cooldown). A capacity hold
  (`OVER_LIMIT`, `capacityPenaltyUntilEpochMs`) is not down.
- `failureCount`: refused, timed out, dropped or out-of-protocol requests.
  "No such article" is not a failure; it counts in `articlesNotFound`.
- `prematureDeaths`: connections that died young, recently.
- `tier`: `PRIMARY` (top priority level) or `BACKUP`.

No field names the last login or connection error: use
`downloadWaitReason` `login_refused:` and `ServiceLogs`.

## Job events (`JobEvent.kind`)

The ones that explain a failure:

| Kind | Meaning |
|---|---|
| `ARTICLE_NOT_FOUND`, `SEGMENT_FAILED_PERMANENT` | Articles missing on every server |
| `FILE_MISSING` | A whole file never arrived |
| `REPAIR_FAILED` | Recovery could not rebuild |
| `EXTRACTION_FAILED`, `EXTRACTION_MEMBER_FAILED` | Unpack failed, whole or one member |
| `ARCHIVE_DEMOTED` | An archive was set aside |
| `RECOVERY_SET_UNUSED` | A recovery set was not used |
| `SFV_MISMATCH` | A delivered file does not match its CRC32 in an SFV. A note only: it changes no status and fails no job |
| `STAGED_DELIVERY_LEFT` | A failed job's delivered files stay in its staging folder: their names are taken in the working folder, or they could not be moved. Deleting the history entry removes them, kept files or not |
| `MOVE_TO_COMPLETE_FAILED` | The final move failed with at least one usable file in the complete folder. The job ends Partial with the move's cause, and its message says where the files that did not move stay. A move that delivered nothing usable ends in `JOB_FAILED` alone |
| `SCRIPT_ERROR`, `SCRIPT_WARNING` | A post-processing script complained |
| `JOB_FAILED` | The final failure |

## Archive and recovery (`downloadSummary`)

- `layout`: `PLAIN`, `ARCHIVE`, `MIXED`.
- Node `givenUp` true with `reason` (e.g. `ENCRYPTED`, `COMPRESSED`):
  Weaver stopped trying that archive. `passwordNeeded` true: it needs a password.
- Recovery `kind`: `PAR2`, `PAR3`, `SFV`, `RAR_RECOVERY`, `RAR_RECORD`.
  `outcome`: `CLEAN`, `REPAIRED`, `IMPOSSIBLE`, `WAITING`, `UNREAD`, or null.
  An SFV never rules: its `outcome` is null (jobs that ended before 0.17.6
  may show one), and it fails or vouches for nothing.
- `post.missingArticles`, `post.failedArticles`: article losses in the
  posting.

`historyItem.failedForMemory` true: the job failed because a decode window
was over the memory profile's ceiling.

## Torrents

`state` (`TorrentState`):

| State | Meaning |
|---|---|
| `QUEUED`, `CHECKING_RESUME_DATA` | Waiting, or starting from what was saved |
| `FETCHING_METADATA` | A magnet still fetching its metadata |
| `CHECKING_FILES` | Checking pieces on disk |
| `DOWNLOADING`, `STALLED` | Fetching; stalled means no data arrives |
| `SEEDING` | Seeding |
| `STOPPED` | Stopped: after its seeding goal (`GOAL_MET`), while torrents are turned off or wind down, for a fault (`stateReason` or `stateDetail` says which), or as the operator asked |
| `PAUSED` | Held by the operator |
| `MOVING` | Its folder is being moved |
| `NEEDS_CERTIFICATE` | An SSL torrent with no certificate: connects to no peer, announces nowhere |
| `FILES_MISSING` | None of its files were there at load (e.g. a drive not mounted). A start, recheck or move looks again |

A stopped torrent's job `state`: `FAILED` for a fault, with its reason;
`COMPLETED` once it had completed; `QUEUED` when unfinished while torrents are
turned off or wind down (it goes on once they are on); `PAUSED` when unfinished
with nothing wrong (it goes on once resumed), and for `FOLDER_CHANGED` (it goes
on once rechecked).

`stateReason` (`TorrentStateReason`): `DISK_SPACE`, `DISK_TOO_SMALL`,
`DISK_FULL` (a write found no room; fetches nothing, keeps seeding),
`COPY_FAILED` (a wanted file's bytes could not be copied to it, so it stopped;
`stateDetail` says why; resume it once the cause is gone),
`LINKED_FILES` (a cross-seed's files are no longer as they were linked;
`stateDetail` says how), `LISTED_FILES` (another torrent has a file this one
has to write, so it stopped and wrote nothing; `stateDetail` names the other),
`FOLDER_CHANGED` (its save folder's path leads to another folder than the one
its files were written in, e.g. a link that was exchanged; it stopped, and
nothing is read, written or deleted there until a recheck; a start or a move
does not clear it),
`LISTERS_UNKNOWN` (writes wait until it is known whether another torrent has
the files; clears by itself), `GOAL_MET`, `HELD_MANUAL`, `HELD_SCHEDULED`, `HELD_SPEED_TEST`,
`HELD_WIFI`, `FETCH_TRACKERS` (metadata from trackers only), `FETCH_DISCOVERY` (trackers,
DHT and local discovery), `FETCH_WAITING` (no peer named that may serve it).

Tracker `status`: `NOT_CONTACTED`, `WORKING`, `NOT_WORKING`,
`TRACKER_ERROR` (the tracker answered with an error; see `message`),
`UNREACHABLE`, `DISABLED` (a WebSocket tracker this run does not use,
for the reason `message` names, such as WebRTC off, an SSL or I2P torrent,
or a route with no UDP), `UNSUPPORTED` (listed, never announced to: the
route speaks no protocol for its URL, such as HTTPS to a tracker on I2P, or
UDP to one over an external I2P router).
`fails` counts failures in a row.

Tracker `i2pCause` (`TorrentTrackerI2pCause`): why the last announce failed,
when the torrent's I2P router answered the failure; null otherwise (then
quote `message`).

| `i2pCause` | Meaning | Do |
|---|---|---|
| `TRACKER_UNREACHED` | The tracker was not found on I2P or did not answer | Wait; it is retried. Lasting: the tracker is offline |
| `TRACKER_INCOMPATIBLE` | The tracker's lease set cannot be used | Report the tracker |
| `NO_TUNNELS` | The router has no tunnels yet | Router state: `i2p-router.json` in the diagnostics bundle (`bundle.md`) |
| `NAME_UNKNOWN` | The router knows no destination by the tracker's name | The operator adds the name to a starter list file of their own (Settings → Torrents → I2P → Own list), or uses the `.b32.i2p` URL |
| `NAME_INVALID` | The tracker's host is not an I2P name | The tracker URL is wrong |
| `SESSION_STARTING` | The route's I2P session is still opening | Wait |
| `NO_SESSION` | No I2P session is up on the route | Check the route and its I2P proxy |
| `ROUTER_STOPPED` | The I2P router is not running, stopped, or is stopping | Router state: `i2p-router.json` (`bundle.md`); the operator checks the I2P proxy in Settings → Proxies |
| `ROUTER_FAILED` | The I2P router failed to start or to take new settings | `i2p-router.json` (`bundle.md`) and the logs |
| `ROUTER_NEEDS_SOURCES`, `ROUTER_NEEDS_DNS`, `ROUTER_INVALID_SOURCES`, `ROUTER_BOOTSTRAP_FAILED`, `ROUTER_UNREADABLE_IDENTITY`, `ROUTER_NO_TRANSPORT`, `ROUTER_STORAGE` | The I2P router cannot start, for the reason named (`I2pBlockedReason`) | The operator fixes that reason in Settings → Torrents → I2P |
| `ROUTER_FULL` | The router has no room for another stream, lookup or session | Wait; lasting: more router memory |
| `NAMES_FULL` | The router's name table is full | The operator removes names |
| `PORT_IN_USE` | The tracker's datagram port is bound already | Report it |
| `SESSION_SETTINGS` | The router does not take the session's settings | The operator fixes the I2P proxy's tunnel settings (Settings → Proxies) |
| `RANDOM_UNAVAILABLE` | The random source failed | Report the host |
| `UDP_UNSUPPORTED` | The route's router does not do UDP to a tracker | Use the built-in router, or an HTTP tracker |
| `HTTPS_UNSUPPORTED` | HTTPS to a tracker on I2P | Use the tracker's `http://` URL |
| `DATAGRAM_TOO_LARGE` | A request was past the largest datagram | Report it |
| `SAM_UNREACHABLE` | The external router's SAM bridge could not be reached | Check the external router is running at the proxy's host and port |
| `SAM_ERROR` | The external router refused, or broke its protocol | Check the external router's logs and version |

A private torrent uses its trackers only: no DHT, no peer exchange, no local
discovery. For the others, Settings → Torrents → General has a **DHT**, **PEX** and
**LSD** switch; one that is off is off for every torrent, whatever its
tracker rule says. `exposure.dht` says whether a route runs the DHT.

### Cross-seeds

A cross-seed is a torrent whose files are those of a complete torrent held
here, linked or read where they are, instead of downloaded. One added by a `PARTIAL` match lacks a
little of its content: it is checked whole while `PAUSED`, then downloads the
rest by itself, or stays paused until resumed when over 50 MiB is left.
`crossSeedOrigin` is `OPERATOR` (added by
the operator or an app), `FEED` (an RSS rule with the `MATCH` action),
`SEARCH` (a search of a source) or `ANNOUNCE` (another program announced
it); null on any other torrent. `crossSeedOf` is the torrent it was made
from, null once that one is removed. `crossSeedSourceKind` is `TORRENT`, or
`USENET` for one made from the files of a finished Usenet job
(`crossSeedUsenetJobs`), which is checked whole before it seeds;
`crossSeedUsenetJobId` is that job, null once it is gone from the history. `crossSeedLink`: `CLONED` (own files sharing
blocks), `HARD_LINKED` (the same files under other names), `IN_PLACE` (the
very files of the other torrent, where they are), `COPIED` (either of the
last two once, copied since by a move).

One from a feed, a search or an announce in category `software` is reported
in `software.cross-seed`, so an app that watches `software` does not import it:
by the qBittorrent and NZBGet APIs, and as `category` of a queue or history item
here, where `automaticCrossSeed` is true. It is stored in `software`: that is
`storedCategory`, the `category` of the torrent and what filters go by, and
its folder, route and seeding goals are that category's. One in no category is
reported in `cross-seed`.

A `MATCH` rule adds no download: it asks for an item's .torrent only when the
item says a size within 2 percent of a complete torrent held here, then adds
it as a cross-seed if its files match and are proven. With
`crossSeedUsenetJobs` on, a finished Usenet job counts as such a torrent for
a `MATCH` rule, a search and an announce.

Cross-seeding is off until the operator turns it on (`crossSeedEnabled`,
`weaver-configure`). While off none is made or searched for, one asked for is
refused with `CROSS_SEEDING_OFF`, a `MATCH` rule counts as disabled, those made
before keep seeding, and an item already `FETCHED` or an announced one still to
be asked for waits until it is on again.

A build of Weaver without cross-seeding makes and searches for none, and
answers `NOT_IN_BUILD` where one is asked for (`weaver-configure`). Those made
before keep seeding, and a `MATCH` rule saved before counts as disabled.
One with cross-seeding and without search sources searches for none, with the
same code; a `MATCH` rule and an announce work as they do elsewhere. One without
RSS feeds polls none, so no `MATCH` rule runs.

A search (`weaver-configure`) treats each result as such an item, against the torrent it searched for alone.

A release announced to `POST /api/announce` (`weaver-configure`) is asked for
only when its name has the same letters and digits, in order, as that of a
complete torrent held here; from there it goes the same way.
One nothing here is like leaves no row. One of the name and about the size of a
torrent held that is not complete is accepted, leaves no row, and is asked for
only once such a torrent is complete: looked at after 15 minutes, 1 hour, 6
hours, then daily, for 2 weeks or until Weaver stops. One accepted whose
.torrent had not come when Weaver stopped stays `FETCHING` until it is announced again, and is
then asked for again, three times at most in all. A `FAILED` one is asked for
again by itself while Weaver runs, and at an announce after a restart.

`crossSeedSnatches` lists what came of each item, by `origin`. `state`:

| State | Meaning |
|---|---|
| `FETCHING` | Asked for, or about to be |
| `FETCHED` | Its .torrent came; never asked for again. With no `decision`: the torrent that may have its files is not ready, or something else stands in the way for now. Looked at again when that torrent changes, or after 15 minutes, 1 hour, 6 hours, then daily |
| `FAILED` | It did not come, or could not be kept; asked for again 1 hour after the first request and 6 hours after the second |
| `GAVE_UP` | Three requests failed; not asked for again |
| `SKIPPED` | Not asked for; `decision` says why |

Each of these waits is made up to a tenth longer. `nextAttemptAt` is when the
next one is over, null for an item that is over or whose .torrent came; `madeJobId` is the torrent
made for it, null once that one is removed, and `sourceKind` and `sourceJobId`
what its files were made from. A `FETCHING` item of a feed or a
search that Weaver stopped in the middle of counts as one that failed when it
was asked for.

The rule's items are listed as accepted in the RSS sync report; what came of
each is here alone. They are decided one at a time after the sync, and one a
restart cut short is taken up at the next.

`decision`, null until it is known: `ADDED`, `ADDED_PARTLY` (it lacks a
little, and downloads it once checked), `ADDED_WAITING` (it lacks over
`crossSeedPartialMaxMissingBytes`, and waits to be resumed), `WOULD_ADD`,
`WOULD_ADD_PARTLY`, `WOULD_ADD_WAITING` (the same three in a dry run:
`crossSeedDryRun` was on, and nothing was added), `ALREADY_HELD`, `NO_SIZE` (the
item says no size), `NO_SIZE_ALIKE` (no complete torrent here of about that
size; a feed's item is looked at again after 15 minutes, 1 hour, 6 hours, then
daily, while its feed still shows it, for 2 weeks), `NOTHING_ALIKE` (none has a file like its largest), `NO_MATCH` (none
has all its files), `TOO_MUCH_MISSING` (one lacks more than
`crossSeedPartialMaxMissingPercent`), `NOT_PROVEN` (files paired but not shown to be the same;
rechecking the torrent held may help), `NOT_PLACED` (its files could not be
linked), `PATH_TAKEN` (the disk takes the names of two of its files for one),
`SHARED_PIECE` (a file that would be a hard link shares a piece with
one that is missing), `NOT_ADMITTED` (an ordinary add would be refused), `FETCH_FAILED`,
`NOT_A_TORRENT`, `TOO_LARGE`, `EXPIRED` (nothing was decided in the 30 days its
.torrent is kept), `UNREADABLE` (its kept .torrent does not open with this
instance's key). `UNKNOWN`: written by a newer version.

Route `reason` (`TorrentRouteReason`, on a torrent as `routeReason`):

| Reason | Meaning |
|---|---|
| `OPENING` | The route's session is opening |
| `NOT_ASKED_TO_OPEN` | Nothing has asked it to open |
| `LEG_DOWN`, `LEG_MISSING`, `LEG_REVOKED`, `LEG_OPEN_FAILED` | The route's network leg is down, missing, revoked or would not open |
| `QUOTA_SILENCED` | The route's data quota is reached |
| `TORRENTS_DISABLED` | Torrents are off |
| `TORRENT_ROUTE_LEGS`, `TORRENT_ROUTE_EXITS` | The route's settings are broken; `detail` says how |
| `LISTEN_PORT_UNAVAILABLE`, `LISTEN_PORT_BIND_FAILED` | No listen port, or it could not be bound |
| `STATE_DIRECTORY_FAILED`, `SESSION_STATE_UNREADABLE`, `SESSION_BUILD_FAILED` | The session could not be set up |
| `UTP_UNAVAILABLE` | TCP is off and the route carries no uTP |
| `BLOCKLIST_FAILED` | The blocklist could not be loaded |
| `SESSION_LIMIT` | Every session is in use by other routes |

Route `mappings[].state` (`TorrentPortMappingState`): `MAPPED` (the gateway
forwards the port), `FAILED` (the last request to the gateway for it failed,
whether to map or to remove; its `error` says which), `REMOVED` (not mapped:
removed on close, or closed by the gateway).

`torrentPresence`: `available` false means the server was started with
`WEAVER_TORRENTS` turned off, and nothing torrent-related runs; `enabled`
means available and turned on in settings; `jobs` means a torrent job
exists; `running` means one is not paused or stopped; `windingDown` means
torrents are off and the running ones are let finish.

`unpacking.result`: `WHOLE`, `PART`, `FAILED`, `REFUSED`, with `reason`.
`unpacking.reasonCode` (`TorrentUnpackReason`), null for `WHOLE`: `REFUSED`,
`NOTHING_DELIVERED`, `NOT_PLACED`, `DELIVERED_IN_PART`, `UNWANTED_REMOVED`
(files made with an unwanted extension were removed), `UNWANTED_NOT_REMOVED`
(one could not be removed). Unpackings that ended before this code existed
read null.

`contentReady`: the download is complete and its unpacking, where one
applies, is over, whatever its result. False while a check runs or its
files are missing, and once it downloads again. `seedingGoalMet` and `seedingGoals`
(`RATIO`, `SEED_TIME`, `INACTIVE_TIME`, each with `met`, `current`,
`target`) say where the torrent stands against its seeding goals.
