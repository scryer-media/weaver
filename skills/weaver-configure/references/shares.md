# SMB shares

Web UI: **Settings → SMB shares**; a share's route: **Settings → Networking
→ Routes**. A saved share is a place a category can send its finished
Usenet jobs to.

## SmbShareInput

`addSmbShare(input)` and `updateSmbShare(id, input)` take the same input.

| Field | Type | On add, left out | On update, left out | Meaning |
|---|---|---|---|---|
| `name` | String! | required | required | Unique. How the operator tells it apart. |
| `host` | String! | required | required | A name or an address, alone: no `smb://`, no path, no space. |
| `port` | Int | 445 | kept | 1 to 65535. |
| `share` | String! | required | required | The share's name on the server, with no `/` or `\`. |
| `username` | String! | required | required | The account on the server. |
| `domain` | String | `""` | kept | Empty for a local account on the server. |
| `password` | String | none saved | kept | Empty counts as left out. Only through `scripts/add-secret.sh`. |
| `requireEncryption` | Boolean | false | kept | Refuse a connection the server does not encrypt. |
| `verifyUploads` | Boolean | true | kept | Read every file sent back and compare it before its local copy goes. Off, only its size is compared. |

```sh
sh "$G" "$S"/operations/ListSmbShares.graphql > shares.json
jq --argjson id 1 '.data.smbShares[] | select(.id == $id)' shares.json > before.json
jq '{id, input: {name, host, port, share, username, domain, requireEncryption, verifyUploads}} | .input.host = "tower.lan"' \
  before.json > vars.json
```

## Testing

`TestSmbShare` signs in, asks how much room there is, then writes one small
file named `.weaver-write-test-…` where each category that names the share
sends its jobs, and removes it. A share no category names is written at its
root. A folder that is not there yet is not made: the nearest one above it is
written in. A file an interrupted test left goes with the next test.

It answers an `outcome`, with `OK` also `freeBytes` and `totalBytes`, and
with `WRITE_REFUSED` also `folder`. It is not an error, so `gql.sh` exits 0:
decide on `outcome`.

| `outcome` | Tell the operator |
|---|---|
| `OK` | Signed in and can write; the room left. |
| `ROUTE_DOWN` | The share's route is down: Settings → Networking → Routes. |
| `SHARE_UNREACHABLE` | No answer from the host and port. |
| `SHARE_FULL`, `QUOTA_FULL` | No room on the share, or none left for the account. |
| `SHARE_BUSY` | Try again later. |
| `SIGN_IN_REFUSED` | The username or password is refused, or no password is saved. |
| `SESSION_REFUSED` | The server turned the session away without refusing the username or password. One cause: the server requires encryption and offers only SMB 2, which has none. |
| `ACCESS_DENIED` | The account may not use the share. |
| `WRITE_REFUSED` | The account may read the share and not write in `folder`, where a category sends its jobs; `""` is the root of the share. Give it write access there on the server. |
| `ENCRYPTION_UNAVAILABLE` | `requireEncryption` is on and the server does not encrypt. |
| `ENCRYPTION_REQUIRED` | The server requires encryption, and signed the account in as a guest, which cannot have it. Use an account of the server. |
| `SHARE_NOT_FOUND` | The server has no share of that name. |
| `TAMPERED`, `PROTOCOL_ERROR` | The server's answers fail their integrity check, or make no sense. Report it. |

## Sending a category's jobs to a share

`shareDest` on the category (`categories.md`): `{"shareId": 1, "folder": "tv"}`.
`folder` is relative to the share, `/`-separated; `""` is the share's root.

- A finished Usenet job gets its own folder there. Meanwhile its `state` is
  `FINALIZING` and its `deliveryStage` is `SENDING`, and the local copy goes
  once every file is on the share. A torrent is not sent.
- `jobOutputFiles` and `completedFiles` list what a sent job put there, with
  paths under `//host/share/`, from Weaver's own record: the share is not
  asked. Archiving the entry leaves the files on the share.
- A share takes one job at a time. A full, busy or unreachable share makes
  the job wait and try again.
- Any other answer fails the job and keeps its local copy. Its `failure`
  says why, by `code` and `file`: `../weaver-troubleshoot/references/codes.md`.
- Changing `shareDest` moves nothing that was sent before.

## Deleting

`DeleteSmbShare` forgets the share, its login and its route, and deletes no
file on the server. It is refused with `SMB_SHARE_IN_USE` while a category
names it.
