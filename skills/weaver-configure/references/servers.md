# News servers

Web UI: **Settings → Providers**. The API calls them servers.

## ServerInput

`addServer(input)` and `updateServer(id, input)` take the same input.
Update is a full replacement: a field left out is not "unchanged" unless the
last column says so.

| Field | Type | Default | Left out on update | Meaning |
|---|---|---|---|---|
| `host` | String! | – | required | Name or address. Trimmed; an `http://`, `https://`, `nntp://` or `nntps://` prefix and a trailing `/` are dropped. Empty is refused. |
| `port` | Int! | – | required | 0 to 65535. |
| `tls` | Boolean! | – | required | Connect with TLS. |
| `username` | String | null | kept | Login name. Trimmed; on update, blank clears it. Secret: only via `add-secret.sh`. |
| `password` | String | null | kept | Trimmed; blank = keep. Stored encrypted. There is no way to clear it through the API. Secret: only via `add-secret.sh`. |
| `connections` | Int! | – | required | 0 to 65535 connections Weaver may open at once. No other bound: never more than the provider's plan allows. |
| `active` | Boolean! | `true` | → `true` | Off = Weaver does not use the server. |
| `priority` | Int! | `0` | → `0` | 0 to 65535. Priority group: lower is tried first within the fill tier. |
| `backfill` | Boolean! | `false` | → `false` | Backfill servers serve only articles the fill tier could not: missing or corrupt there, or outside a fill server's retention. |
| `retentionDays` | Int! | `0` | → `0` | Days of articles the server holds. Older articles skip it without a network attempt. 0 = unlimited. |
| `maxDownloadSpeed` | Int | `0` | kept | Bytes per second across all its connections. 0 = unlimited. |
| `downloadQuota` | ServerDownloadQuotaInput | off | kept | Byte allowance; below. Sent, it replaces the whole quota. |
| `tlsCaCert` | String | null | **cleared** | Path, on the Weaver host, to a PEM CA certificate to trust for this server. Blank = none. |
| `tlsNameMismatchCertificateDerBase64` | String | null | **cleared** | One adopted certificate, base64 DER, 1 to 65536 bytes, accepted only after a hostname mismatch. Needs `tls: true`. |
| `postingAllowed` | Boolean | `false` | kept | Weaver may post to this server. Posting also needs the posting switch on (`PostingSwitch`); while it is off nothing is posted to any server. |
| `postingRoute` | RouteInput | none | kept | The route the server's posts leave on; below. `null` deletes it, and the server then posts on its download route. |
| `route`, `routing` | – | – | kept | Out of scope. Never send them. |
| `postingRouting` | – | – | kept | Older first-leg form of `postingRoute`. Never send it. |

`ServerSettings` returns `postingRoute` in full: null means the server
posts on its download route.

## Posting

- **Switch**: `PostingSwitch` reads it, `SetPostingSwitch` with
  `{"enabled": true}` turns it on. Off by default. Off, a posting run under
  way stops after the article in flight and its job is held; the saved
  allows and posting routes stay stored.
- **Allow posting**: `postingAllowed: true` on the server's update. Jobs
  held with `POSTING_NO_SERVER` go back to the queue once a server may
  post. Jobs held because every server refused them
  (`POSTING_SERVER_REFUSED`, `POSTING_NOT_PERMITTED`) go back to the queue
  on any server edit.
- **Posting route**: send `postingRoute` only when the operator asks for
  the server's posts to leave on another route than its downloads. The
  egress, proxy, pool and chain ids come from the operator (web UI,
  **Networking**); this skill does not list them. Shape:

  ```json
  {"legs": [{"egressId": 0, "weight": 100,
             "path": {"ladder": {"rungs": [{"proxy": 3}], "directFallback": false}}}],
   "failover": "REDISTRIBUTE", "dnsProfileId": null}
  ```

  Each leg's `weight` is 1 to 100 and the legs' weights sum to exactly
  100 (one leg: 100), or the update is refused with
  `ROUTE_LEG_WEIGHT_RANGE` or `ROUTE_LEG_WEIGHT_SUM`.
  A leg's `path` is one of `{"direct": true}` or `{"ladder": {...}}`; a
  rung is one of `{"proxy": id}`, `{"pool": id}`, `{"chain": [ids]}`.
  `dnsProfileId` null keeps a saved route's DNS profile, and is the System
  profile for a new one.
- To keep a posting route on update, leave `postingRoute` out. To change
  one, build it from `ServerSettings`:

  ```sh
  jq '.data.server.postingRoute | {failover, dnsProfileId, legs: [.legs[] | {egressId, weight,
        path: (if .path.kind == "DIRECT" then {direct: true}
               else {ladder: {directFallback: .path.directFallback, rungs: [.path.rungs[] |
                 if .kind == "PROXY" then {proxy: .proxyId}
                 elif .kind == "POOL" then {pool: .poolId}
                 else {chain: .chainIds} end]}} end)}]}' server.json > posting-route.json
  ```

- **Test it**: `TestServerConnection` with `{"id": N, "posting": true}`
  logs in over the posting route (or the download route when there is none)
  and never posts.

Weaver never returns the password, and this skill never reads the
username back.

### Keeping what is stored on update

1. Read `ServerSettings` → `server.json`.
2. Build the input from it, then change only what was agreed:

```sh
jq '{id: .data.server.id, input: (.data.server | {
      host, port, tls, connections, active, priority, backfill,
      retentionDays, maxDownloadSpeed, tlsCaCert,
      tlsNameMismatchCertificateDerBase64,
      downloadQuota: (.downloadQuota | {enabled, limitBytes, period,
        resetTimeMinutesLocal, weeklyResetWeekday, monthlyResetDay})})}' \
  server.json > base.json
jq '.input.connections = 30' base.json > vars.json
```

3. Leave `username` and `password` out to keep them. To change one,
   `add-secret.sh vars.json username ...` (or `password`) adds it.

## Connection tests

Contacting the provider:

| Call | When it connects |
|---|---|
| `AddServer` | `active: true` (the default): tests before saving. A failed test saves nothing. |
| `UpdateServer` | `active: true`: tests before saving. A failed test saves nothing. |
| `TestServerConnection` | Always. Uses the stored login and the saved route (the posting route with `posting: true`). Saves nothing. |

Tests run over the server's saved route. A server added here gets no route
of its own: it is tested and then used under the default route, which
connects directly from the Weaver host. If the operator's servers must go
through a proxy or tunnel, do not add it here. The operator adds it in the
web UI with **Kill switch** on (saved off, untested, nothing allowed out),
sets its route under Networking, then enables it.

Reading a test (`TestServerConnection`):

- `success: false` + `message`: the provider refused or could not be
  reached. Not a GraphQL error.
- `legs[]`: one entry per route leg tried.
- `adoptableTlsNameMismatchCertificate` set: the certificate names another
  host (`names`, `sha256Fingerprint`). Report it. Trusting it is the
  operator's call, in the web UI: **Settings → Providers** → the provider →
  **Test connection** → **Trust this certificate**. This skill never adopts
  a certificate; it only resends the stored one.
- A save that tests also records `supportsPipelining` and the TLS cipher
  suite. Changing `host` or `port` drops the learned pipelining depth.

After a save, Weaver restarts its news connections. If that fails
(`INTERNAL`), the setting was saved but the old connections still run:
re-read; the operator retries or restarts Weaver.

## ServerDownloadQuotaInput

All fields required when the quota is sent. Counts raw article body bytes.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `enabled` | Boolean! | `false` | Off = no limit. |
| `limitBytes` | Int! | `0` | Allowance per window. Must be > 0 when enabled. |
| `period` | enum | `ONE_TIME` | `ONE_TIME`, `DAILY`, `WEEKLY`, `MONTHLY`. |
| `resetTimeMinutesLocal` | Int! | `0` | Minutes after local midnight the window starts, 0 to 1439. |
| `weeklyResetWeekday` | enum | `MON` | `MON` to `SUN`, for `WEEKLY`. |
| `monthlyResetDay` | Int! | `1` | 1 to 31, for `MONTHLY`; past a short month's end it is that month's last day. |

- `ONE_TIME` has no window: usage never resets on its own. The operator
  resets it with **Reset usage** in the provider's editor. This skill does
  not reset usage.
- Changing `period`, the reset time, weekday or day, or turning the quota on,
  starts counting again from that moment.
- `ListServers` shows `downloadQuota.blocked`: true = allowance used up.

## Removing a server

Never through this skill. The operator does it: **Settings → Providers** →
the provider → **Remove provider** → confirm **Remove provider**. Downloads
in flight move to the remaining providers.
