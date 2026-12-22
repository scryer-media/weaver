---
name: weaver-configure
description: Reads and changes an operator's Weaver news servers, categories and SMB shares through the API - adds or edits a usenet provider (host, port, TLS, connections, priority, backfill, retention, speed cap, data quota, posting allow and posting route), tests a saved provider's connection, switches Usenet posting on or off, adds or edits a category's name, folder, aliases and the SMB share its finished jobs are sent to, adds, edits, tests or deletes an SMB share, and lists or revokes the apps linked with OAuth - showing every change before it is made. Use when an operator wants to add, edit, enable, disable, reprioritise or test a news server, add or edit a download category, send finished downloads to a NAS or other SMB share, or see or revoke a connected app, on their own Weaver server.
---

# Configure news servers, categories and SMB shares

Exact, reviewed writes. Reads are safe. Every write and every connection test
is shown to the operator first and waits for a yes.

## Prerequisites

- Complete `weaver-connect` first (sets `WEAVER_URL`, `WEAVER_API_KEY`;
  provides `../weaver-connect/scripts/gql.sh`, below
  `G="$S"/../weaver-connect/scripts/gql.sh`).
- `S` = this skill's directory (absolute). Work in a separate directory the
  operator agrees to, so output never lands inside the skill. Files that hold
  a login go in a private subdirectory of it.
- Scope: `ADMIN` (**Full administration**) for every operation, reads too.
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
| `ListCategories` | `categories` | ADMIN |
| `AddCategory` | `addCategory` | ADMIN |
| `UpdateCategory` | `updateCategory` | ADMIN |
| `ListConnectedApps` | `oauthConnectedApps` | ADMIN |
| `RevokeConnectedApp` | `revokeOauthApp` | ADMIN |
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
  password or username.
- A connection test contacts the operator's news provider. `AddServer` and
  `UpdateServer` on an active server test before saving, and
  `TestServerConnection` always does. `TestSmbShare` contacts the share's
  server; saving a share contacts nothing. Each needs a yes that names the
  host.
- Logins only from a file or environment variable the operator set, via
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
  (references, "Removing").
- Every response to a file; read with jq.
- On a refusal, find its code in `references/refusal-codes.md`. Show the
  message; never retry the same input.

## Procedure

1. **Pick the area**; load only its reference:
   - news servers, quota, connection tests, the posting switch, posting
     allows and posting routes: `references/servers.md`
   - categories: `references/categories.md`
   - apps linked with OAuth: "Connected apps" below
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
`lastUsedAt` moves when the app renews its tokens, not on every request. Web
UI: **Settings → Security → Connected apps**.

`RevokeConnectedApp`: show the row's name, host, access level and dates, wait
for a yes, then send its `grantId`. `true` = removed and its tokens refused at
once. `false` = no such link: read the list again. Linking an app starts in
that app, and the operator answers in the browser.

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
