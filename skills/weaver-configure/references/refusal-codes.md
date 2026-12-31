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
| `INVALID_INPUT` | `AddCrossSeedSearchSource`, `UpdateCrossSeedSearchSource`: `extensions.reason` names what is wrong | See "Search sources" below. |
| `INVALID_INPUT` | `SetCrossSeedPartialLimits`: `percent` over 10 or `bytes` over 1073741824 | Ask for one within the bound. |
| `INVALID_INPUT` | `SetCrossSeedExclusions`: `extensions.reason` is `CATEGORY_UNKNOWN` or `TAG_UNKNOWN` (one named is not here), or `TOO_MANY_EXCLUSIONS` (over 1,000 of one kind) | Nothing saved. Read `ListCategories` or the tags again and send the lists whole. |
| `CROSS_SEEDING_OFF` | A write or test of a search source, `SetCrossSeedExclusions`, or `SetCrossSeedSearch` or `SetCrossSeedUsenetJobs` with `enabled` true: `crossSeedEnabled` is off | Nothing saved. `SetCrossSeedEnabled` first, with its own yes. |
| `NOT_IN_BUILD` | A write or test of a search source, `SetCrossSeedExclusions`, or `SetCrossSeedSearch` or `SetCrossSeedUsenetJobs` with `enabled` true: this build has no cross-seeding, or, for a source and `SetCrossSeedSearch`, no search sources | Nothing saved. Report it; no setting brings it back. |
| `NOT_IN_BUILD` | `SaveI2pBrowsing`, `NewI2pBrowsingPassword`, `UpdateI2pAddressBook`, `SetI2pSiteFavorite`, `SetI2pSiteScripts`: this build cannot browse I2P sites | Nothing changed. Report it; no setting brings it back. |
| `INVALID_INPUT` | `SaveI2pBrowsing`: `port` is not 1 to 65535. `I2pAddressBook`: `filter` is over 255 characters, or `after` is no `.i2p` name | Ask for one within the bound. |
| `INVALID_INPUT` | `SaveI2pBrowsing`: `extensions.reason` is `I2P_BROWSING_BIND_NOT_OFFERED`: this install does not offer that `bind`, as a container does not offer `LOOPBACK` | Give one of `i2pBrowsing.bindChoices`, or leave `bind` out. |
| `INVALID_INPUT` | `SetI2pSiteFavorite`: `extensions.reason` is `I2P_FAVORITES_FULL` (256 favourites are held) or `I2P_NAME_INVALID` (not an `.i2p` host) | Remove a favourite first, or give the site's `.i2p` host. |
| `INVALID_INPUT` | `SetI2pSiteScripts`: `extensions.reason` is `I2P_NAME_INVALID` (not an `.i2p` host) | Give the site's `.i2p` host. |
| `CONFLICT` | `openI2pSite`, by which the web shows a site: `extensions.reason` is `I2P_SITE_SCRIPTS_NOT_CHOSEN` (nothing is chosen for its scripts) | Choose with `SetI2pSiteScripts`, after a yes. |
| `CONFLICT` | An I2P browsing write: `extensions.reason` is `I2P_BROWSING_OFF` (the address book is fetched only while browsing is on), `I2P_CHANGE_IN_PROGRESS` or `I2P_STOPPING` | Turn browsing on, or try again once the router change under way has ended. |
| `I2P_STORAGE` | An I2P browsing operation: the database did not answer | Report it. |
| `WEBHOOK_*` | A webhook write or test | See "Webhooks" below. |
| `NOT_FOUND` | A server, category or search source id that does not exist | Re-read `ListServers`, `ListCategories` or `CrossSeedSearchSources`. |
| `NAME_TAKEN` | `AddSmbShare`, `UpdateSmbShare`: another share has the name | Pick another. |
| `SMB_SHARE_NAME_REQUIRED`, `SMB_SHARE_HOST_REQUIRED`, `SMB_SHARE_SHARE_REQUIRED`, `SMB_SHARE_USERNAME_REQUIRED` | `AddSmbShare`, `UpdateSmbShare`: that field is empty | Ask for it. |
| `SMB_SHARE_HOST_INVALID`, `SMB_SHARE_PORT_INVALID`, `SMB_SHARE_SHARE_INVALID` | `AddSmbShare`, `UpdateSmbShare`: the host has a scheme, a path or a space; the port is 0; the share name has a `/` or `\` | Fix the field (`shares.md`). |
| `SMB_SHARE_PASSWORD_NOT_SAVED`, `SMB_SHARE_PASSWORD_UNREADABLE` | An SMB share operation: the password could not be encrypted, or the saved one not decrypted | Report it. An unreadable one is replaced by an update with a new password. |
| `SMB_SHARE_NOT_FOUND` | An SMB share or category operation: no share has this id | Re-read `ListSmbShares`. |
| `SMB_SHARE_IN_USE` | `DeleteSmbShare`: a category sends its jobs there; `params.category` names it | Change that category first, with its own yes. |
| `SMB_SHARE_FOLDER_INVALID` | `AddCategory`, `UpdateCategory`: `shareDest.folder` has a part no SMB server takes | Fix the folder (`shares.md`). |
| `SERVER_TEST_FAILED` | `AddServer`, `UpdateServer` on an active server, `TestServerConnection`: the provider refused or could not be reached, or the route has no legs | Nothing saved. Show the reason (login, host, port, TLS). Change only with a new yes. |
| `TLS_NAME_MISMATCH` | `AddServer`, `UpdateServer`: the provider's certificate names another host | Nothing saved. Report it; trusting a certificate is the operator's call in the web UI (`servers.md`). |
| Route codes | `AddServer`, `UpdateServer`, `TestServerConnection`: the saved route cannot be used | Report the code and message. Routes are fixed in the web UI. |
| `SCRIPT_RUNTIME_UNSUPPORTED`, `SCRIPT_RUNTIME_NOT_IN_CONTAINER`, `SCRIPT_RUNTIME_UNAVAILABLE` | A toolchain operation: Weaver is not on Linux, is on Linux but not in a container, or there is no build for this machine | The operator installs the interpreter and names it in the script settings. |
| `SCRIPT_RUNTIME_BUSY` | A toolchain operation: that toolchain is being installed or removed | Read `ScriptRuntimes` until it is done. |
| `SCRIPT_RUNTIME_ALREADY_INSTALLED` | `InstallScriptRuntime`: it is installed | `UpgradeScriptRuntime`, or for another line `RemoveScriptRuntime` first. |
| `SCRIPT_RUNTIME_NOT_INSTALLED` | `UpgradeScriptRuntime`, `RemoveScriptRuntime`: it is not installed | Nothing to do. |
| `SCRIPT_RUNTIME_VERSION_NOT_REPORTED`, `SCRIPT_RUNTIME_VERSION_INVALID` | `UpgradeScriptRuntime`: the version is not one the last check reported, or is no version | Take `availableSafe` or `availableUnsafe` from `ScriptRuntimes`. |
| `SCRIPT_RUNTIME_LINE_NOT_OFFERED` | `InstallScriptRuntime`: the last check found no such line | Take one from `offered`. |
| `SCRIPT_RUNTIME_DISK_FAILED` | A toolchain operation: the data folder could not be read or written | Report the message. |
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
| `CROSS_SEEDING_OFF` | Cross-seeding is off (`crossSeedEnabled`) | `SetCrossSeedEnabled`, with its own yes, then submit again. |
| `NOT_IN_BUILD` | This build has no cross-seeding, or no search sources | Report it; no setting brings it back. |
| `TORRENTS_OFF` | Torrents are off | The operator turns them on in the web UI. |
| `INVALID` | The file is no torrent file | Ask for the right file. |
| `NOT_ADMITTED` | An ordinary add of it would be refused | Report `reason`. |
| `NOTHING_ALIKE` | No torrent held has a file as long as its largest | It is not held here; an ordinary add would download it. |
| `NOT_ALL_SEEN` | None looked at has its files, and not all could be looked at. `FILES_BEING_INDEXED`: Weaver started lately and still reads what files the torrents have. `TORRENT_UNREAD`: one that may have them could not be read | `FILES_BEING_INDEXED`: try again later. `TORRENT_UNREAD`: again will say the same; report it. |
| `NO_MATCH` | No torrent held has all its files | Under `STRICT`, offer `FLEXIBLE`; under `FLEXIBLE`, `PARTIAL`. `TOO_MUCH_MISSING`: `torrentId` lacks `missingBytes` of `contentBytes`, over the share `crossSeedPartialMaxMissingPercent` allows. |
| `NOT_PROVEN` | Its files were paired, but not shown to be the same | `SOURCE_UNCHECKED`: the operator rechecks `torrentId`, then try again. `SOURCE_NOT_RESTORED`: `torrentId` is still loading, so try again later; still so, the operator resumes it. Else report `reason`. |
| `NOT_PLACED` | Its files could not be placed | Report `reason`; `DESTINATION_UNREAD`: which torrent the folder there is of could not be read just now, so try again later. `LINKS_NOT_SUPPORTED`: the disk can make no link there, and it lacks a file or has one whose name cannot be kept, so it cannot seed the files where they are. `SOURCE_FILES_CLOSED`: `torrentId` is being moved, renamed or removed, so try again later. `PATH_TAKEN`: the disk takes the names of two of its files for one. `SHARED_PIECE`: `file` would be a hard link and shares a piece with `missingFile`, so downloading that would write to it; a disk that clones files takes it. |

## Search sources

A source not saved is refused with `INVALID_INPUT` and one
`extensions.reason`:

| `reason` | Meaning |
|---|---|
| `NAME_INVALID` | The name is empty or over 200 characters |
| `TOO_MANY_SOURCES` | There are as many sources as Weaver keeps |
| `SECRET_INVALID` | The secret, or a named one it links, is over 2,000 characters, holds a control character or does not open |
| `SECRET_UNKNOWN` | `{secret:NAME}` names no stored secret; `extensions.name` is the name |
| `SECRET_MISSING` | `{key}` is used and no secret is stored or given |
| `URL_INVALID` | The URL is not http or https, has no host, holds a placeholder in its host, or is over 2,000 bytes |
| `URL_HAS_CREDENTIALS`, `URL_HAS_FRAGMENT` | The URL holds a user name or password, or a `#` |
| `PLACEHOLDER_UNKNOWN` | The URL or a header value holds a brace that is not of `{query}`, `{key}` or `{secret:NAME}` |
| `QUERY_MISSING` | `{query}` is in none of the URL, the headers and the body |
| `TOO_MANY_HEADERS` | Over 16 headers |
| `HEADER_NAME_INVALID`, `HEADER_VALUE_INVALID` | A name that is no header name or over 128 bytes; a value over 2,000 bytes or with a character no header takes |
| `HEADER_NAME_REFUSED` | Weaver or the connection sets that header, such as `Host` or `Content-Length` |
| `HEADER_REPEATED` | A header is given twice, letter case ignored |
| `BODY_WITHOUT_POST` | A body with `GET` |
| `BODY_TOO_LONG` | The body is over 8 KiB |
| `CONTENT_TYPE_MISSING` | A body with no `Content-Type` header |
| `I2P_HOST_OFF_I2P` | The URL names an I2P host, and the **Cross-seed search** route does not end at an I2P proxy: that route is saved first |
| `OTHER_HOST_ON_I2P` | That route ends at an I2P proxy, and the URL names any other host |
| `HTTPS_ON_I2P` | The URL is of an I2P host over https; use `http://` |

`TestCrossSeedSearchSource` answers its result as data, with exit 0. A
refusal names the cause alone, never the request or the secret. `lastFault` of
a source names what last failed by the same `status`; `UNREAD` and `UNKNOWN`
are in it alone.

| `status` | Meaning | Do |
|---|---|---|
| `OK` | It answered with a feed of `items` results | Nothing |
| `NO_ROUTE` | The cross-seed search route is closed or down | The operator saves or repairs **Cross-seed search** under **Settings → Networking → Routes**. |
| `ROUTES_CHANGING` | The routes are being saved | Test again. |
| `SNOOZED`, `RATE_LIMITED` | It asked not to be asked for now | Wait until `snoozedUntil`. |
| `UNAUTHORIZED` | It does not take the secret | The operator checks the secret; `UpdateCrossSeedSearchSource` with a new one. |
| `SECRET_SEALED` | The stored secret, or a named one it links, cannot be read | Set it again. |
| `SECRET_MISSING` | The request holds `{key}` and no secret is stored, or links a named secret that is gone | Set one. |
| `NAME_UNRESOLVED`, `CONNECTION_FAILED`, `TIMED_OUT`, `TLS_FAILED` | It could not be reached on the route | Check the host, port and scheme with the operator. |
| `ADDRESS_REFUSED` | Its address is one Weaver does not ask | Report it. |
| `BAD_URL` | Its URL, or one it redirects to, cannot be asked | Check the URL. |
| `I2P_HOST_OFF_I2P` | It, or an address it redirects to, is an I2P host, and the route does not end at an I2P proxy | The operator puts **Cross-seed search** on an I2P proxy, or disables the source. |
| `OTHER_HOST_ON_I2P` | The route ends at an I2P proxy, which reaches only I2P hosts | The operator takes **Cross-seed search** off the I2P proxy, or disables the source. |
| `HTTPS_ON_I2P` | It, or an address it redirects to, is an I2P host over https | Use `http://`. |
| `HTTP_ERROR` | It answered `httpStatus` | Check the request; else report it. |
| `NOT_A_FEED`, `TOO_LARGE` | What answered is no feed, or is too long to read | Check the request with the operator. |
| `REFUSED` | It refused the request | Report it. |
| `UNREAD` | Its answer came and could not be gone through | Test again; the same again, report it. |
| `UNKNOWN` | Written by a newer version | Report it. |

## Toolchains

An install or a check that failed says why in `error` or `checkError` of
`ScriptRuntimes`. Nothing is installed, and a toolchain installed before stays
in use.

| `code` | Meaning | Do |
|---|---|---|
| `ROUTE_FAILED` | The download host could not be reached on the route | The operator checks **Default outbound** under **Settings → Networking → Routes**. |
| `HTTP_STATUS`, `BROKEN_OFF`, `STALLED` | The host answered with an error, or the transfer broke off or stood still | Try again later. |
| `LENGTH_MISMATCH`, `HASH_MISMATCH`, `ARCHIVE_UNREADABLE` | What came is not the published archive | Try again; the same again, report it. |
| `ARCHIVE_UNSAFE`, `TOO_LARGE`, `LISTING_UNREADABLE` | What came is not something Weaver takes | Report the message. |
| `NO_RELEASE`, `LINE_NOT_LISTED` | No such version for this machine | Check again, and take a line from `offered`. |
| `DISK_FAILED` | The data folder could not be written | The operator checks its free space and its owner. |

## Webhooks

Nothing is saved on any of these. No refusal repeats an address, a header's
value or a secret.

| `extensions.code` | Meaning | Do |
|---|---|---|
| `WEBHOOK_NOT_FOUND` | It is gone | Re-read `Webhooks`. |
| `WEBHOOK_LIMIT_REACHED` | `limit` webhooks are kept already | The operator removes one. |
| `WEBHOOK_NAME_REQUIRED`, `WEBHOOK_NAME_LENGTH` | No name, or one over `limit` characters | Ask for a name. |
| `WEBHOOK_NO_EVENTS` | No event was chosen | Ask which; `WebhookOptions` lists them. |
| `WEBHOOK_EVENT_NOT_OFFERED` | Weaver never raises `event` | Pick one `WebhookOptions` lists. |
| `WEBHOOK_ROUTE_UNKNOWN` | The feed whose route was named is gone, or `feedId` does not go with `kind` | Pick one `WebhookOptions` lists. |
| `WEBHOOK_ADDRESS_INVALID` | Not an http or https address, or a template stands in its host | Fix the address. Facts and secrets go past the host only. |
| `WEBHOOK_TEMPLATE_INVALID` | `field` has `code` at byte `offset`, with `limit`, `filter` or `name` where one goes with it | Fix it, and check with `PreviewWebhookTemplate`. `SECRET_UNKNOWN`: no secret is called `name`. |
| `WEBHOOK_HEADER_INVALID` | Header `index` of the list, from 0: `reason` | `SET_BY_SENDER`: Weaver sets that one, leave it out. `VALUE_MISSING`: its value is blank, or left out with none stored under that name, so give one. `SECRET_UNKNOWN`: no secret is called `name`. Else fix the name or value. |
| `WEBHOOK_USERNAME_INVALID` | The user name holds a colon or a control character | Ask for another. |
| `WEBHOOK_BASIC_LENGTH` | `field` is over `limit` bytes | Ask for a shorter one. |
| `WEBHOOK_SECRET_LENGTH` | The signing secret decodes to fewer than `minimum` or more than `maximum` bytes | Ask for another, or make one with `NewWebhookSecret`. |
| `WEBHOOK_SECRET_NOT_BASE64` | The signing secret, past `whsec_` where it has that, is not base64 | Ask for it again, copied whole, or make one with `NewWebhookSecret`. |
| `WEBHOOK_SECRET_UNKNOWN` | The secret linked in `field` is gone | Read `ListSecrets` (`weaver-migrate`) and link another. |
| `WEBHOOK_SECRET_UNUSABLE` | The secret linked as `field` does not open with this instance's key | The operator sets its value again. |
| `WEBHOOK_KEY_NOT_KEPT` | Weaver holds its encryption key in memory only | The operator configures a key store or sets `WEAVER_ENCRYPTION_KEY`. |

`FEED_ROUTE_IN_USE` refuses to delete an RSS feed while `webhook` is sent on
its route: give the webhook another route first.

`TestWebhook` and `WebhookDeliveries` give a `cause` as data, with exit 0:

| `cause` | Meaning | Do |
|---|---|---|
| `HTTP_STATUS` | The receiver answered `httpStatus` | 401 or 403: check the credentials. 404: check the address. A redirect is not followed: use the address it leads to. |
| `NO_ROUTE` | The route is closed or down | The operator repairs it under **Settings → Networking → Routes**. |
| `ROUTES_CHANGING` | The routes are being saved | Test again. |
| `NAME_UNRESOLVED`, `CONNECTION_FAILED`, `TIMED_OUT`, `TLS_FAILED` | It could not be reached on the route | Check the host, port and scheme with the operator. |
| `ADDRESS_REFUSED` | Its address is one Weaver does not ask | Report it. |
| `BAD_ADDRESS` | With the event's facts in it, the address is not one | Check with `PreviewWebhookTemplate`. |
| `I2P_HOST_OFF_I2P` | The address is an I2P host, and the route does not end at an I2P proxy | Give the webhook a route that does. |
| `OTHER_HOST_ON_I2P` | The route ends at an I2P proxy, which reaches only I2P hosts | Give the webhook another route. |
| `HTTPS_ON_I2P` | The address is an I2P host over https | Use `http://`. |
| `MESSAGE_TOO_LONG` | With the facts in it, the address or body is too long | Shorten the template. |
| `SECRET_SEALED` | A stored or linked secret does not open with this instance's key, or a linked one is gone | Set the address and secrets again. |
| `SECRET_UNUSABLE` | A linked secret holds what no header takes, or is no signing key | The operator sets its value again. |
| `QUEUE_FULL` | 1,000 deliveries were owed already | Repair what holds the others up. |
| `EXPIRED` | It was owed for over 24 hours | Repair what held it up. |
| `INTERNAL` | The message could not be written | Report it. |
