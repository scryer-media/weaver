# Refusal codes

A refused write is a GraphQL error; `gql.sh` exits 1 and prints
`<code> ... <message>`. Decide on the code. Show the message to the
operator, and never retry the same input.

| `extensions.code` | From | Do |
|---|---|---|
| `FORBIDDEN` | Any operation here: the key is not `ADMIN` | Stop. The operator needs a **Full administration** key. |
| `INVALID_INPUT` | `AddServer`, `UpdateServer`: empty host, `maxDownloadSpeed` or a quota field out of range, an adopted certificate that is not base64 DER of 1 to 65536 bytes or is sent with `tls: false` | Fix the field the message names (`servers.md`). A changed certificate: rebuild the input from `ServerSettings`. |
| `INVALID_INPUT` | `AddCategory`, `UpdateCategory`: empty name, or a name that is not one safe folder name and no `destDir` | Ask for the name, or set `destDir` (`categories.md`). |
| `NAME_TAKEN` | `AddCategory`, `UpdateCategory`: the name exists, ignoring letter case | Pick another, or update the existing one. |
| `NOT_FOUND` | A server or category id that does not exist | Re-read `ListServers` or `ListCategories`. |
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
| `INTERNAL` | `AddServer`, `UpdateServer`: saved, but the news connections did not restart | Re-read `ListServers`; the operator retries or restarts Weaver. Do not repeat the write. |

A wrong variable type or a missing required field is refused before any
resolver runs: fix the variables file against the operation's comment.
