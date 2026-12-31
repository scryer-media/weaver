---
name: weaver-configure
description: Reads and changes an operator's Weaver settings through the API - adds or edits news servers (host, TLS, connections, priority, backfill, speed cap, quota, posting), tests one, switches Usenet posting, adds or edits categories, edits, tests or deletes SMB shares jobs are sent to, lists or revokes apps linked with OAuth, adds cross-seeds, sets up sources searched for them, writes, tries, enables or deletes rules that act on jobs, manages webhooks, installs, updates or removes the Python and Go toolchains of scripts, and sets up I2P browsing - showing every change before it is made. Use when an operator wants to add, edit, disable or test a news server, add or edit a download category, send finished downloads to a NAS or SMB share, see or revoke a connected app, cross-seed a .torrent, have other sources searched for cross-seeds, have jobs tagged, limited, paused or run through a script by rules, have Weaver send an HTTP request when something happens, install Python or Go for scripts, or browse .i2p sites.
---

# Configure news servers, categories, SMB shares, webhooks and script toolchains, add cross-seeds, write rules

Exact, reviewed writes. Reads are safe. Every write and every connection test
is shown to the operator first and waits for a yes.

## Prerequisites

- Complete `weaver-connect` first (sets `WEAVER_URL`, `WEAVER_API_KEY`;
  provides `../weaver-connect/scripts/gql.sh`, below
  `G="$S"/../weaver-connect/scripts/gql.sh`).
- `S` = this skill's directory (absolute). Work in a separate directory the
  operator agrees to, so output never lands inside the skill. Files that hold
  a login go in a private subdirectory of it.
- Scope: `ADMIN` (**Full administration**) for every operation, reads too,
  except `ListCategories` and `SubmitCrossSeed`: `CONTROL` is enough.
- Local tools: `jq`.

## Operations

| File | Root field | Scope |
|---|---|---|
| `ListServers` | `servers` | ADMIN |
| `ServerSettings` | `server` | ADMIN |
| `AddServer` | `addServer` | ADMIN |
| `UpdateServer` | `updateServer` | ADMIN |
| `TestServerConnection` | `testConfiguredServerConnection` | ADMIN |
| `PostingSwitch` | `settings` | ADMIN |
| `SetPostingSwitch` | `updateSettings` | ADMIN |
| `ListCategories` | `categories` | CONTROL |
| `AddCategory` | `addCategory` | ADMIN |
| `UpdateCategory` | `updateCategory` | ADMIN |
| `ListConnectedApps` | `oauthConnectedApps` | ADMIN |
| `RevokeConnectedApp` | `revokeOauthApp` | ADMIN |
| `SubmitCrossSeed` | `submitCrossSeed` | CONTROL |
| `CrossSeedSearchSources` | `crossSeedSearchSources`, `settings` | ADMIN |
| `CrossSeedSearchSource` | `crossSeedSearchSource` | ADMIN |
| `AddCrossSeedSearchSource` | `addCrossSeedSearchSource` | ADMIN |
| `UpdateCrossSeedSearchSource` | `updateCrossSeedSearchSource` | ADMIN |
| `DeleteCrossSeedSearchSource` | `deleteCrossSeedSearchSource` | ADMIN |
| `TestCrossSeedSearchSource` | `testCrossSeedSearchSource` | ADMIN |
| `SetCrossSeedEnabled` | `updateSettings` | ADMIN |
| `SetCrossSeedSearch` | `updateSettings` | ADMIN |
| `SetCrossSeedFullCheck` | `updateSettings` | ADMIN |
| `SetCrossSeedUsenetJobs` | `updateSettings` | ADMIN |
| `SetCrossSeedPartialLimits` | `updateSettings` | ADMIN |
| `SetCrossSeedDryRun` | `updateSettings` | ADMIN |
| `CrossSeedExclusions` | `crossSeedExclusions` | READ |
| `SetCrossSeedExclusions` | `setCrossSeedExclusions` | ADMIN |
| `SearchCrossSeedsNow` | `searchCrossSeedsNow` | CONTROL |
| `ListRules` | `rules` | ADMIN |
| `ReadRule` | `rule` | ADMIN |
| `RuleSchema` | `ruleSchema`, `ruleTemplates` | ADMIN |
| `CheckRule` | `checkRule` | ADMIN |
| `TryRule` | `tryRule` | ADMIN |
| `CreateRule` | `createRule` | ADMIN |
| `SaveRule` | `saveRule` | ADMIN |
| `SetRuleMode` | `setRuleMode` | ADMIN |
| `RuleEnableCounts` | `ruleEnableCounts` | ADMIN |
| `ConfirmEnableRule` | `confirmEnableRule` | ADMIN |
| `RuleMatches` | `ruleCandidates` | ADMIN |
| `RuleActionLog` | `ruleActions` | ADMIN |
| `DeleteRule` | `deleteRule` | ADMIN |
| `ScriptRuntimes` | `scriptRuntimes` | ADMIN |
| `InstallScriptRuntime` | `installScriptRuntime` | ADMIN |
| `UpgradeScriptRuntime` | `upgradeScriptRuntime` | ADMIN |
| `SetScriptRuntimeAutoUpdate` | `setScriptRuntimeAutoUpdate` | ADMIN |
| `CheckScriptRuntimes` | `checkScriptRuntimes` | ADMIN |
| `RemoveScriptRuntime` | `removeScriptRuntime` | ADMIN |
| `Webhooks` | `webhooks` | ADMIN |
| `WebhookSettings` | `webhook` | ADMIN |
| `WebhookOptions` | `webhookEventFacts`, `webhookRoutes` | ADMIN |
| `WebhookDeliveries` | `webhookDeliveries` | ADMIN |
| `PreviewWebhookTemplate` | `previewWebhookTemplate` | ADMIN |
| `NewWebhookSecret` | `newWebhookSecret` | ADMIN |
| `AddWebhook` | `addWebhook` | ADMIN |
| `UpdateWebhook` | `updateWebhook` | ADMIN |
| `SetWebhookEnabled` | `setWebhookEnabled` | ADMIN |
| `RemoveWebhook` | `removeWebhook` | ADMIN |
| `TestWebhook` | `testWebhook` | ADMIN |
| `I2pBrowsing` | `i2pBrowsing`, `settings` | ADMIN |
| `I2pAddressBook` | `i2pAddressBook` | ADMIN |
| `SaveI2pBrowsing` | `saveI2pBrowsing` | ADMIN |
| `NewI2pBrowsingPassword` | `newI2pBrowsingPassword` | ADMIN |
| `UpdateI2pAddressBook` | `updateI2pAddressBook` | ADMIN |
| `SetI2pSiteFavorite` | `setI2pSiteFavorite` | ADMIN |
| `SetI2pSiteScripts` | `setI2pSiteScripts` | ADMIN |
| `ListSmbShares` | `smbShares` | ADMIN |
| `AddSmbShare` | `addSmbShare` | ADMIN |
| `UpdateSmbShare` | `updateSmbShare` | ADMIN |
| `DeleteSmbShare` | `deleteSmbShare` | ADMIN |
| `TestSmbShare` | `testSmbShare` | ADMIN |

Each file's leading comment gives its purpose and a variables example.

## Rules

- No schema or source reads. Files in `operations/` are complete for this
  skill.
- Every write needs the operator's yes on a summary from
  `scripts/show-change.sh`: names, hosts, ports, connection counts. Never a
  password, username or API key.
- A connection test contacts the operator's news provider. `AddServer` and
  `UpdateServer` on an active server test before saving, and
  `TestServerConnection` always does. `TestSmbShare` contacts the share's
  server, and writes and removes a small file there; saving a share contacts
  nothing. Each needs a yes that names the host.
- Logins and API keys only from a file or environment variable the operator set, via
  `scripts/add-secret.sh`. Never ask for one in the conversation, never print
  one, never put one on a command line.
- Updates replace the record. Build the input from the stored state, change
  only the agreed fields (`references/servers.md`,
  `references/categories.md`, `references/shares.md`).
- Never send `route`, `routing`, `postingRouting` or a category's torrent
  fields, never set a new adopted certificate, never reset quota usage.
  Give the web UI area instead. `postingAllowed` and `postingRoute` are
  sent only when the operator asks for that change
  (`references/servers.md`, "Posting").
- Never remove a server or category. Give the operator the web UI path
  (references, "Removing"). An SMB share, a search source, a rule or a webhook is
  removed only when the operator asks for that one.
- Every response to a file; read with jq.
- On a refusal, find its code in `references/refusal-codes.md`. Show the
  message; never retry the same input.

## Procedure

1. **Pick the area**; load only its reference:
   - news servers, quota, connection tests, the posting switch, posting
     allows and posting routes: `references/servers.md`
   - categories: `references/categories.md`
   - apps linked with OAuth: "Connected apps" below
   - webhooks: `references/webhooks.md`, in place of steps 2 to 8
   - SMB shares, and sending a category's jobs to one: `references/shares.md`

2. **Read current state**, save it:
   `sh "$G" "$S"/operations/ListServers.graphql > servers.json` (or
   `ListCategories`, `ListSmbShares`). Show one line per item, not raw JSON:

   ```sh
   jq -r '.data.servers[] | "\(.id) \(.host):\(.port) tls=\(.tls) conns=\(.connections) active=\(.active) prio=\(.priority) backfill=\(.backfill)"' servers.json
   ```

3. **Agree on the change** in plain terms. Ask only for values not given. For
   a login, the operator writes it to a file (or exports a variable) and
   gives you the path or name.

4. **Build the variables file.**
   - Server update: `ServerSettings` with `{"id": N}` → `server.json`; jq
     into `{id, input}` (`references/servers.md`); change the agreed fields.
   - Server add: write `{"input": {...}}` with jq.
   - Login: `sh "$S"/scripts/add-secret.sh vars.json username vars.json --env NNTP_USER`
     (same for `password`). Leave both out of an update to keep them.
   - Category: `{id, input: {name, destDir, aliases}}` from the list entry;
     `shareDest` only when it changes.
   - SMB share: from the list entry (`references/shares.md`).

5. **Show the change**:
   `sh "$S"/scripts/show-change.sh before.json vars.json`, where `before.json`
   is `.data.server` from `server.json`, the category's or share's list entry, or `{}`
   for an add. Present its lines as before/after. Add a plain note when:
   - the server is active: saving tests it against `<host>` first;
   - a field shows as cleared or reset (`tlsCaCert`, the adopted
     certificate, `destDir`, `aliases`);
   - `active` turns off (Weaver stops using the server) or `connections`
     rises (must stay within the provider's plan).
   Wait for a yes.

6. **Write**: `sh "$G" "$S"/operations/<Write>.graphql vars.json > result.json`.
   Non-zero exit: `references/refusal-codes.md`, explain, back to step 3.

7. **Confirm**: re-run the list read, compare with what was sent, and show
   the changed fields only. A difference is reported, not fixed silently.

8. **Test on request**: `TestServerConnection` with `{"id": N}`, after a yes
   naming the host. Report `success`, `message`, `latencyMs`; for a
   certificate that names another host, see `references/servers.md`. A share:
   `TestSmbShare`, whose outcomes are in `references/shares.md`.

9. **Hand back login files.** Tell the operator which local files hold a
   login (their file and any `vars.json` built by `add-secret.sh`) so they
   can dispose of them. Do not remove them yourself.

## Connected apps

`ListConnectedApps`: one row per app linked with OAuth, newest first, with its
access level (`READ`, `CONTROL`, `ADMIN`). `limit` is 50 unless given, at most
200; `offset` reads the next page. Times are milliseconds since 1970.
`lastUsedAt` moves when the app renews its tokens, not on every request. A
link not renewed for 90 days has ended: it is not listed, and the app has to be
linked again. Web UI: **Settings → Security → Connected apps**.

`RevokeConnectedApp`: show the row's name, host, access level and dates, wait
for a yes, then send its `grantId`. `true` = removed and its tokens refused at
once. `false` = no such link: read the list again. Linking an app starts in
that app, and the operator answers in the browser.

## Add a cross-seed

`SubmitCrossSeed` adds a .torrent whose files are those of a complete torrent
held here: it seeds them and downloads nothing, but for what a `PARTIAL` match
lacks. It takes the .torrent file, not a magnet.

Cross-seeding is off until the operator turns it on: `crossSeedEnabled` of
`CrossSeedSearchSources`. `SetCrossSeedEnabled` with `{"enabled": true}`, after
a yes, turns it on; so does **Settings → Torrents → Cross-seeds** in the web UI. While it
is off nothing here makes a cross-seed or searches for one: submitting,
searching, the writes and the test of search sources, the writes of
exclusions, an enabled `MATCH` rule, and switching `crossSeedSearch` or
`crossSeedUsenetJobs` on are refused with `CROSS_SEEDING_OFF`. Those already
made keep seeding, and what is set up stays stored. `crossSeedSearch` and
`crossSeedUsenetJobs` read false while it is off, and are as they were once it
is on again: tell the operator, for a search that was on begins again.

A build of Weaver can leave cross-seeding out. `crossSeedInBuild` of
`CrossSeedSearchSources` is then false, and nothing here makes a cross-seed or
searches for one: submitting, searching, the writes of search sources and
exclusions, and switching `crossSeedSearch` or `crossSeedUsenetJobs` on are
refused with `NOT_IN_BUILD`. Those already made keep seeding. No setting
brings it back; only another build does.

A build can also leave out search sources alone: `searchInBuild` is then
false. The writes and the test of a search source, `SearchCrossSeedsNow` and
switching `crossSeedSearch` on are refused with `NOT_IN_BUILD`, no source is
asked, and those stored are still listed. Submitting, feeds, announces,
exclusions and `crossSeedUsenetJobs` go on.

1. Name the file and the match mode, and wait for a yes: a cross-seed
   announces to its trackers once added. `STRICT` pairs files by path, name
   and length; `FLEXIBLE` by length, whatever their names; `PARTIAL` as
   `FLEXIBLE`, and up to `crossSeedPartialMaxMissingPercent` of the content (2
   unless changed, 10 at most; `SetCrossSeedPartialLimits`) may be missing
   here, which is downloaded. Left out, `matchMode` is the server's
   `crossSeedMatch` setting, `FLEXIBLE` unless changed. Under any, the files held are proven
   to be the torrent's own before it is added: by equal hashes where both
   torrents carry them, else by pieces read from each file. With
   `crossSeedFullCheck` on (`SetCrossSeedFullCheck`, off unless changed) every
   piece is checked before it seeds, too. With `crossSeedUsenetJobs` on
   (`SetCrossSeedUsenetJobs`, off unless changed) the files of a finished
   Usenet job are used where no torrent here has them; every piece is then
   checked before it seeds, whatever `crossSeedFullCheck` says. Only a job
   that finished while it was on is used, and not one sent to a share.
2. Build the variables from the file and send them:

   ```sh
   base64 < file.torrent | tr -d '\n' | jq -Rs '{input: {source: {metainfoBase64: .}}}' > vars.json
   sh "$G" "$S"/operations/SubmitCrossSeed.graphql vars.json > result.json
   jq '.data.submitCrossSeed' result.json
   ```

3. `added` gives its id, the torrent or the Usenet job it was made from
   (`sourceKind`, `sourceId`), the `proof` (`BY_FULL_CHECK` for a Usenet
   job's) and the `link`. `start` is what it does first: `SEEDS`;
   `CHECKS`, checked whole, then seeding, with `crossSeedFullCheck` on or
   from a Usenet job;
   `DOWNLOADS`, checked whole, then downloading `bytesLeft` by itself; or
   `WAITS`, checked, then paused, for `bytesLeft` is over
   `crossSeedPartialMaxMissingBytes` (50 MiB unless changed, 1 GiB at most):
   tell the operator, who resumes it to download them. `wouldAdd` instead: the
   dry run is on, this is what would have been added, and nothing was.
   `trackersAdded` instead: the same torrent is held here as `id`, is public,
   and gained `count` trackers of the file; `leftOut`
   more were not added, for the torrent is on I2P and they are not, or the
   other way round. `trackersLeftOut`: the same, but every tracker it lacks
   was left out for that, so it gained none. Otherwise
   `refusal.code` says why, and nothing was added:
   `references/refusal-codes.md`, "Cross-seeds".

### Dry run

With `crossSeedDryRun` on (`SetCrossSeedDryRun`, off unless changed) every
cross-seed, be it submitted, from a feed, a search or an announce, is matched
and proven as usual and then only told of: no file or folder is made, nothing
is added, and no tracker is told anything. Items show `WOULD_ADD`,
`WOULD_ADD_PARTLY` or `WOULD_ADD_WAITING` in `crossSeedSnatches`, and are not
looked at again once it is off. Whether the disk can link the files is not
known from a dry run.

### Leave categories and tags out

A torrent in a category or with a tag that `CrossSeedExclusions` lists is no
source of a cross-seed and is not searched for; nor is a finished Usenet job
in such a category. `SetCrossSeedExclusions` sets both lists whole, so send
what is there with the change made. A category or tag deleted leaves the list.

### Where its files are

A cross-seed gets clones of the files held, or hard links where the disk
makes no clones, in a folder of its own. Where the disk can make neither, one
that lacks nothing gets no folder: it seeds the files held where they are,
under the names they have, and its `link` says `IN_PLACE`. One that lacks a
file is then refused (`LINKS_NOT_SUPPORTED`), and so is any made from a
Usenet job, whose files are never seeded where they are.

Weaver writes to no file of one in place. Either of the two torrents removed
with its files leaves those the other lists; the last one takes them. One
moved gets copies. A file both list is not renamed, and neither torrent moves
to a folder that does not keep that file's name (`SHARED_FILE`).

## Search sources for cross-seeds

These need `crossSeedEnabled` on ("Add a cross-seed" above), and are off by
themselves until switched on. On, every complete torrent that is no cross-seed itself
is searched for, by its name, on each enabled search source: at once when
its download ends, and in a pass once a day. What is found is added as a
cross-seed only if it is of about the size of the torrent searched for and
its files match and are proven, as for a `MATCH` rule below. With
`crossSeedUsenetJobs` on, a Usenet job that finished while it was on is
searched for by its name too, in the daily pass, by the same limits.

A .torrent at the host and port of the source's own URL is asked for with the
source's headers, the secret filled in, but for a header that holds `{query}`.
One anywhere else is asked for with none of them.

A source is asked for one thing every 30 seconds, be it a search, a test or
a .torrent from its own host, and for at most 400 searches a pass. A
torrent is searched for again on one after 3 days, and no more 2 weeks after
the first time. These are fixed; `crossSeedSearchTimings` in
`CrossSeedSearchSources` gives them. A source that answers with a rate limit is left alone for as
long as it says, or 1 hour (`snoozedUntil`). So is one that found a .torrent
whose host answers so, be that its own host or not: the torrent searched for
is searched for again once that is over. For a feed's item or an announced
release a rate limit is a failed request like any other.

1. The searches have a route of their own, **Cross-seed search** under
   **Settings → Networking → Routes** in the web UI. It is closed until the
   operator saves it there, and nothing is asked before that:
   `crossSeedSearchRoute` in `CrossSeedSearchSources` is `NOT_SAVED`, and `DOWN`
   while the saved one carries nothing.
2. `AddCrossSeedSearchSource`, after a yes naming the host. The operator says
   what request the source takes: `method`, `url`, `headers` and `body` are
   sent as written, and Weaver adds nothing to them but a user agent when no
   header names one. `{query}` stands for the words searched for and `{key}`
   for the secret, escaped for where each stands. `{secret:NAME}` stands for
   the named secret `NAME` (`ListSecrets` of `weaver-migrate`) wherever `{key}`
   may; no other word stands in braces but in a body. The secret goes in with
   `sh "$S"/scripts/add-secret.sh vars.json secret vars.json --file <path>`,
   never in the URL, a header or the body: write `{key}` there.
   `show-change.sh` shows the rest. The source answers with a feed: items with
   a title, a link or enclosure to the .torrent, and a size.
3. `TestCrossSeedSearchSource`, after a yes naming the host: one search for a
   fixed word. `status` is `OK`, with how many `items` came, or the cause:
   `references/refusal-codes.md`, "Search sources".
4. `SetCrossSeedSearch` with `{"enabled": true}`, after a yes: what is found
   is added and announced without asking again.

5. `SearchCrossSeedsNow`, after a yes, starts a pass now, and with a `jobId`
   searches for that torrent or finished Usenet job first. The limits above
   hold in it. `STARTED`, or why none began: `SEARCH_OFF`, `TORRENTS_OFF`,
   `NO_SOURCE` (none is enabled), `NOT_SEARCHED_FOR` (no complete torrent or
   finished job that is searched for, or one left out), `NOT_DUE` (each source
   was searched for it in the last 3 days, or first over 2 weeks ago),
   `CROSS_SEEDING_OFF` (`crossSeedEnabled` is off),
   `NOT_IN_BUILD` (this build has no cross-seeding, or no search sources).

What came of each result is in `crossSeedSnatches` (`weaver-troubleshoot`).
Why a source last gave no answer, and when, is its `lastFault`, by the same
`status` as a test.

## Announce releases from another program

A program that hears of new releases can post each to `POST /api/announce`,
with a CONTROL key in the `X-Api-Key` header (never in the URL). The body is
a JSON object of at most 64 KiB:

| Field | Value |
|---|---|
| `name` | The release's name. Required |
| `link` | The `http` or `https` URL of its .torrent. Required |
| `tracker` | What the program calls the tracker. Required |
| `guid` | Which release of that tracker's it is. The link when left out |
| `cookie` | Sent with the request for the link, to its host only |
| `size` | Its size in bytes |

Any other field is refused. The link is asked for only when a complete
torrent held here has a name of the same letters and digits, whatever their
case, their accents and what is between them, and is of about `size` when that
is given. When the torrent held is one file and its name ends as the file's
does (`.iso`), `name` may leave that ending out. `name` may also have an
ending of its own, three or four letters with at most one digit, that the
torrent held has not. It is asked for on the route a torrent added by that
URL takes, and is added as a cross-seed only if its files match and are
proven. With `crossSeedUsenetJobs` on, the name of a finished Usenet job
counts as that of a torrent held does. The answer waits for none of that:

| Status | Meaning |
|---|---|
| 200 | The release is a torrent here |
| 202 | It is to be asked for, or is not settled yet |
| 204 | Nothing here is like it, or nothing came of it |
| 400 `INVALID_INPUT` | The body is no announce; `error` says why |
| 401, 403 | The key is missing, unknown or a READ key |
| 403 `CROSS_SEEDING_OFF` | Cross-seeding is off (`crossSeedEnabled`) |
| 403 `NOT_IN_BUILD` | This build has no cross-seeding |
| 413 `UPLOAD_TOO_LARGE` | The body is over 64 KiB |
| 503 `TORRENTS_DISABLED` | Torrents take no new ones now |
| 503 `ANNOUNCES_FULL` | 64 releases wait to be asked for, or 16 of the link's host; announce it again later |

The same `tracker` and `guid` announced again is answered from what came of it
and not asked for again, but for one whose .torrent did not come: that is
asked for again by itself 1 hour after the first request and 6 hours after the
second, and no more after the third. One Weaver stopped before it had, or
before it asked again, is asked for again at the next announce once that wait
is over, three times at most in all. A
request that never left, as with no route, does not count, and is made once
there is a route.

The operator sets the other program up; this skill does not post to it.

## Match the items of a feed

RSS feeds and their rules are set in the web UI. A feed's URL may hold
`{secret:NAME}` in its path and query, which stands for the named secret of
that name (`ListSecrets` in `weaver-migrate`), and its password may be a named
secret. A poll that finds one gone or not opening fails, and the feed's last
error says so.

A build of Weaver can leave RSS feeds out: `rssInBuild` of the torrent
settings is then false, no feed is polled, and every write of a feed, its
rules or its route is refused with `NOT_IN_BUILD`. Those stored are kept and
listed.

A feed is saved only with a URL its route can ask, and is refused otherwise
with `INVALID_INPUT`, `extensions.field` `URL` and one `extensions.reason`:
`I2P_HOST_OFF_I2P` (an I2P host, on a route that does not end at an I2P
proxy), `OTHER_HOST_ON_I2P` (any other host, on one that does) or
`HTTPS_ON_I2P` (an I2P host over https). A poll that meets one of these, by a
redirect or a route changed since, gives the same word as the feed's
`lastFault`.

A rule's action is `ACCEPT` (download the
item), `REJECT` (leave it) or `MATCH` (cross-seed it: the item is asked for
only when a complete torrent held here is of about its size, and is added
only if its files match and are proven; nothing is downloaded, but for what a
`PARTIAL` match lacks). While cross-seeding is off no enabled `MATCH` rule is
taken (`CROSS_SEEDING_OFF`), nor in a build without it (`NOT_IN_BUILD`), and either treats one saved before as disabled: the next rule
decides the item. A cross-seed made by a `MATCH` rule, a search or an
announce in category `software` is stored in `software`, and is reported in
`software.cross-seed` by the qBittorrent and NZBGet APIs and as `category` in
the queue and history here, one made in no category in `cross-seed`, and one stored in a category
whose own name ends in `.cross-seed` in that; one added with `SubmitCrossSeed`
is reported in `software`.

## Rules

A rule judges every job and says what to do with those it matches. The `kind`
of a job is `torrent`, `usenet` (a download), `usenet_upload` (a post) or
`torrent_upload` (a .torrent being made). Rules are heard in order: where two
set the same thing, the first is the one followed. While posting is off, no
rule judges an upload.

`RuleSchema` lists what a rule may read and set. A condition reads a `field`,
which every job has, or a `fact`, a value that may be missing or not known
yet; a rule that reads one not known yet waits for it. A model names them in
upper case (`SIZE_BYTES`, `RATIO`), a text in lower case, as
`input.job.size_bytes` and `input.facts.ratio`. Facts of an upload alone:
`total_articles`, `posted_articles`, `accepted_articles`, `failed_tries` and
`reposts` of a post, `profile` and `error_code`. Facts of a cross-seed alone,
missing on any other job: `cross_seed_source` (`torrent` or `usenet`: what its
files came from), `cross_seed_origin` (`operator`, `feed`, `search` or
`announce`: what asked for it) and `cross_seed_partial` (only some of its
files came from the source). The outputs:

| Output | Does |
|---|---|
| `add_tags`, `remove_tags` | Adds or removes tags of the job |
| `set_upload_limit`, `set_download_limit` | Limits a torrent, in bytes per second. 0 takes the limit away. `NOT_APPLICABLE` on an upload |
| `pause`, `resume` | Pauses or resumes the job |
| `stop_seeding` | Stops a torrent's seeding. `NOT_APPLICABLE` on an upload |
| `run_script` | Starts a script on the job, by the name of its instance. The instance's trigger must be a rule |
| `search_cross_seeds` | Has the cross-seed search sources search for the job: a torrent, or a finished Usenet job. No sweep is started. `NOT_APPLICABLE` on an upload, while cross-seed search is off, has no source or is not in this build, and for a job that is not searched for or was searched for lately |

1. Write the rule as a `model` (join, conditions, outputs) or as a `rego`
   text, never both. A model names an output as `RuleSchema` lists it
   (`ADD_TAGS`), a text by its name above (`add_tags`). `CheckRule` until `passed`; `refusal` says what is
   wrong. `TryRule` on a job the operator names shows what it would do there.
2. `CreateRule`, after a yes. A new rule is in a dry run: `RuleMatches` lists
   what it matches, and nothing is done.
3. To enable it, run `RuleEnableCounts` and show `matches`, `private` and
   `shortOfGoal`. After a yes on those numbers, `ConfirmEnableRule` with the
   same `revision` and `matches`. It acts at once on the jobs it matches.
4. `RuleActionLog` tells what it did. `APPLIED` for a script means it was
   started.

An enabled rule acts once on each match: again only once the job has stopped
matching and matches anew. It acts on at most `maxActionsPerRun` jobs in one
turn, and on each only when it has matched for `graceSeconds` while the
rule was enabled. `SaveRule`
puts an enabled rule back to a dry run (`dryRunReason: EDITED`). So does
matching at least 50 jobs more than were confirmed that are also over a
quarter more (`MASS_MATCH`), and restoring a backup (`RESTORED`). Enable it
again as in step 3.

| `extensions.code` | Do |
|---|---|
| `RULE_REVISION_MOVED` | The rule was saved since. Read it again and show the change |
| `RULE_MATCHES_MOVED` | It matches another number now, `params.found`. Run `RuleEnableCounts` again and ask again |
| `RULE_FIELD_UNKNOWN` | A condition of the model names no field and no fact, or both. Name one |
| `RULE_NAME_TAKEN`, `RULE_NAME_INVALID` | Ask for another name |
| `RULE_LIMIT_REACHED` | There are `maxRules` rules. One has to go first |

## Python and Go for scripts

In a Linux container, Weaver can download a Python and a Go toolchain into its data
folder. `.py` and `.go` scripts then run on them, unless the script settings
name an interpreter (`weaver-migrate`), which wins. The container image has
neither of its own.

1. `ScriptRuntimes` gives the state of both. `UNSUPPORTED` (Weaver is not in a
   Linux container) or `UNAVAILABLE` (no build for this machine): the operator
   installs one and names it in the script settings.
2. `CheckScriptRuntimes` with `{"runtime": "PYTHON"}` or `{"runtime": "GO"}`,
   then `ScriptRuntimes` until `checking` is false: `offered` holds the lines
   to choose from, newest first.
3. `InstallScriptRuntime`, after a yes naming the toolchain and line. Then
   `ScriptRuntimes` until `state` is `INSTALLED`, or `FAILED` with its `error`:
   `references/refusal-codes.md`, "Toolchains".

Installed toolchains are checked with Weaver's own update check, every 6
hours. `availableSafe` is a later patch of the installed line, installed by
itself when `autoUpdate` is on. `availableUnsafe` is of a later line, which may
break scripts: it is installed only with `UpgradeScriptRuntime`, after a yes
that says so. `lineState` `NO_LONGER_LISTED` means the publisher dropped the
installed line: it gets no safe update. The downloads leave on the **Default outbound** route.

## Browse I2P sites

Weaver can carry a browser's requests to `.i2p` sites through its built-in I2P
router. The browser is pointed at a proxy port of Weaver's own, 4444 unless
changed. Off until switched on. The port carries `http` and `https` to `.i2p`
names only, and refuses every other host with 403.

1. `I2pBrowsing`. `i2pBrowsingInBuild` false: this build has none of it, every
   write here is refused with `NOT_IN_BUILD`, and only another build brings it.
   `unrouted` `NO_PATH`: no saved route ends in an enabled built-in I2P proxy;
   `PATHS_DIFFER`: saved routes reach built-in I2P proxies by different paths.
   Either is put right in the web UI, **Settings → Networking**. Until then
   the port is not opened.
2. `SaveI2pBrowsing`, after a yes. Say that turning it on contacts GitHub for
   the address book. `bind` `LOOPBACK` takes browsers on Weaver's own host
   only; `ALL_INTERFACES` takes those of other hosts too, on IPv4. `bindChoices`
   lists what this install takes: a container has `ALL_INTERFACES` alone. The
   Android app takes other hosts only once **Allow other devices** is on.
3. A browser on Weaver's own host needs no login. Any other gives the username
   and password that the first save returned. Never print the password: write
   the answer to a private file, and tell the operator where it is. Lost, it
   is replaced with `NewI2pBrowsingPassword`, after a yes.
4. The operator sets the browser up with the automatic proxy address
   `<Weaver's address>/i2p/proxy.pac`, which sends `.i2p` names and `checkHost`
   to the proxy and everything else direct. It is not found while browsing is
   off. **This browser** in **Settings → Torrents → I2P** says whether the
   browser it is open in uses the proxy.
5. `I2pAddressBook` lists the sites known by name. It is fetched each time
   browsing is turned on, with the I2P starter list's own automatic update
   where that is on, and by `UpdateI2pAddressBook`, after a yes. Names set by
   the operator, and those of the starter list, go before it.
   Each site has `favorite`; `SetI2pSiteFavorite` marks one or unmarks it, at
   most 256, and the favourites are listed first, or alone with `favorites`
   true. They stay through an update of the book and while browsing is off.
   One need not be in the book: any `.i2p` host can be marked, is listed with
   `source` `OWN`, and leaves the list once unmarked.
   Weaver opens a site once the operator chose whether it runs its scripts
   there: its web asks at the first visit. `SetI2pSiteScripts` chooses for one
   site by its host, or changes that; it need not be in the book. A page of the
   site that is open ends with it, and a torrent it offers that is not added
   yet. The 4096 sites set last are held: one more, and the one set longest ago
   is asked about again.
   `updateFailure`: `UNREACHABLE` (the outbound route did not reach the host),
   `NOT_PUBLISHED`, `STATUS` (an unexpected answer), `SIGNATURE` (it is not
   signed for its release), `MALFORMED`, `UNKNOWN_VERSION` (it needs a newer
   Weaver), `OLDER` or `STORAGE`. The book held before stays in use.

## Stop and ask

- Before every write and every connection test (steps 5 and 8).
- When a server must reach its provider through a proxy or tunnel: adding
  it here would connect directly (`references/servers.md`).
- When the request needs something not covered: removals, download routes,
  proxies, DNS, RSS, torrents, quota reset, adopting a certificate, global
  settings other than the posting switch. Give the web UI area instead.
  Posting jobs, defaults and profiles are `weaver-posting`.

For WebTorrent peer connections, direct the operator to **Settings →
Torrents → General**. WebRTC starts on. It allows WebSocket trackers to introduce
peers, and the switch there turns it off. A tracker rule can turn it off
for matching torrents. Private torrents use only their own trackers. I2P
and SSL torrents do not use WebRTC.

The STUN server learns the route’s public IP address when WebRTC runs.
The default is `stun.cloudflare.com:3478`, then `stun.l.google.com:19302`,
then `global.stun.twilio.com:3478`. One server is used at a time, and the
next only when it fails. Enter up to four `host:port` entries separated by
commas, or leave the field empty to disable STUN. These settings are outside the
writes offered by this skill.
