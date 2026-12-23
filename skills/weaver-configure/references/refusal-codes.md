# Refusal codes

A refused write is a GraphQL error; `gql.sh` exits 1 and prints
`<code> ... <message>`. Decide on the code. Show the message to the
operator, and never retry the same input.

| `extensions.code` | From | Do |
|---|---|---|
| `FORBIDDEN` | Any operation here: the key is not `ADMIN` | Stop. The operator needs a **Full administration** key. |
| `INVALID_INPUT` | `AddServer`, `UpdateServer`: empty host, `maxDownloadSpeed` or a quota field out of range, an adopted certificate that is not base64 DER of 1 to 65536 bytes or is sent with `tls: false` | Fix the field the message names (`servers.md`). A changed certificate: rebuild the input from `ServerSettings`. |
| `INVALID_INPUT` | `AddCategory`, `UpdateCategory`: empty name, or a name that is not one safe folder name and no `destDir` | Ask for the name, or set `destDir` (`categories.md`). |
| `INVALID_INPUT` | `AddCategory`, `UpdateCategory`: `destDir` starts with `/smb/` and names no share folder, or its share is not set up or does not answer | Nothing saved. Report the message; the share is the operator's to fix. |
| `NAME_TAKEN` | `AddCategory`, `UpdateCategory`: the name exists, ignoring letter case | Pick another, or update the existing one. |
| `INVALID_INPUT` | `AddCrossSeedIndexer`, `UpdateCrossSeedIndexer`: empty or long name, a URL that is not http or https or holds a login or a query, a long API key, over 200 categories | Fix what the message names. A key in the URL goes in `apiKey` instead. |
| `NOT_FOUND` | A server, category or indexer id that does not exist | Re-read `ListServers`, `ListCategories` or `CrossSeedIndexers`. |
| `SERVER_TEST_FAILED` | `AddServer`, `UpdateServer` on an active server, `TestServerConnection`: the provider refused or could not be reached, or the route has no legs | Nothing saved. Show the reason (login, host, port, TLS). Change only with a new yes. |
| `TLS_NAME_MISMATCH` | `AddServer`, `UpdateServer`: the provider's certificate names another host | Nothing saved. Report it; trusting a certificate is the operator's call in the web UI (`servers.md`). |
| Route codes | `AddServer`, `UpdateServer`, `TestServerConnection`: the saved route cannot be used | Report the code and message. Routes are fixed in the web UI. |
| `INTERNAL` | `AddServer`, `UpdateServer`: saved, but the news connections did not restart | Re-read `ListServers`; the operator retries or restarts Weaver. Do not repeat the write. |

A wrong variable type or a missing required field is refused before any
resolver runs: fix the variables file against the operation's comment.

## Cross-seeds

`SubmitCrossSeed` answers a refusal as data (`submitCrossSeed.refusal`), with
exit 0. `torrentId` is the torrent it is about, `file` the first file of the
.torrent it is about, by position, `missingFile` one no torrent here has,
and `reason` the exact cause.

| `refusal.code` | Meaning | Do |
|---|---|---|
| `ALREADY_HELD` | The same torrent is `torrentId`, and it lists every tracker of the file, or is private | Nothing to add. |
| `TORRENTS_OFF` | Torrents are off | The operator turns them on in the web UI. |
| `INVALID` | The file is no torrent file | Ask for the right file. |
| `NOT_ADMITTED` | An ordinary add of it would be refused | Report `reason`. |
| `NOTHING_ALIKE` | No torrent held has a file as long as its largest | It is not held here; an ordinary add would download it. |
| `NOT_ALL_SEEN` | None looked at has its files, and not all could be looked at. `FILES_BEING_INDEXED`: Weaver started lately and still reads what files the torrents have. `TORRENT_UNREAD`: one that may have them could not be read | `FILES_BEING_INDEXED`: try again later. `TORRENT_UNREAD`: again will say the same; report it. |
| `NO_MATCH` | No torrent held has all its files | Under `STRICT`, offer `FLEXIBLE`; under `FLEXIBLE`, `PARTIAL`. `TOO_MUCH_MISSING`: `torrentId` lacks `missingBytes` of `contentBytes`, over the 2 percent `PARTIAL` allows. |
| `NOT_PROVEN` | Its files were paired, but not shown to be the same | `SOURCE_UNCHECKED`: the operator rechecks `torrentId`, then try again. `SOURCE_NOT_RESTORED`: `torrentId` is still loading, so try again later; still so, the operator resumes it. Else report `reason`. |
| `NOT_PLACED` | Its files could not be placed | Report `reason`; `DESTINATION_UNREAD`: which torrent the folder there is of could not be read just now, so try again later. `LINKS_NOT_SUPPORTED`: the disk can make no link there, and it lacks a file or has one whose name cannot be kept, so it cannot seed the files where they are. `SOURCE_FILES_CLOSED`: `torrentId` is being moved, renamed or removed, so try again later. `PATH_TAKEN`: the disk takes the names of two of its files for one. `SHARED_PIECE`: `file` would be a hard link and shares a piece with `missingFile`, so downloading that would write to it; a disk that clones files takes it. |

## Indexers

`TestCrossSeedIndexer` answers its result as data, with exit 0. A refusal
names the cause alone, never the URL or the key.

| `status` | Meaning | Do |
|---|---|---|
| `OK` | It answered with what it searches | Nothing |
| `NO_ROUTE` | The cross-seed search route is closed or down | The operator saves or repairs **Cross-seed search** under **Settings → Networking → Routes**. |
| `ROUTES_CHANGING` | The routes are being saved | Test again. |
| `SNOOZED`, `RATE_LIMITED` | It asked not to be asked for now | Wait until `snoozedUntil`. |
| `UNAUTHORIZED` | It does not take the key | The operator checks the key; `UpdateCrossSeedIndexer` with a new one. |
| `KEY_SEALED` | The stored key cannot be read | Set it again. |
| `NAME_UNRESOLVED`, `CONNECTION_FAILED`, `TIMED_OUT`, `TLS_FAILED` | It could not be reached on the route | Check the host, port and scheme with the operator. |
| `ADDRESS_REFUSED` | Its address is one Weaver does not ask | Report it. |
| `BAD_URL` | Its URL, or one it redirects to, cannot be asked | Check the URL. |
| `HTTP_ERROR` | It answered `httpStatus` | Check the path of the URL; else report it. |
| `NOT_TORZNAB`, `TOO_LARGE` | What answered is no Torznab indexer | Check the path of the URL. |
| `REFUSED` | It refused the request | Report it. |
| `NO_SEARCH` | It offers no search | It cannot be used. |
