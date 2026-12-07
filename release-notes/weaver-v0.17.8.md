# Weaver 0.17.8 release notes

Everything below is new since 0.17.7.

## Highlights

- **VPN provider accounts.** Link an account and make WireGuard proxies
  from its servers, with no configuration file to copy for each one.
- **Rename torrents.** Rename a torrent, its own folder, and its files and
  folders, from the job page, GraphQL or the qBittorrent facade.
- **Resume from files you already have.** An NZB can be added with a
  folder of files downloaded before. Weaver checks them, keeps the good
  ones and fetches only the rest.
- **Phones.** The queue gets the whole screen, and the controls move
  into a panel laid out for touch.
- **WireGuard tunnels** share one bounded buffer pool and close
  connections cleanly.

## VPN provider accounts

- **Providers.** Proton VPN, AirVPN, FastestVPN, IVPN, Mullvad, NordVPN,
  Surfshark and Windscribe.
- **Linking.** Settings > Networking > Proxies has a Provider accounts
  section. You give the account's WireGuard key, or choose a WireGuard
  configuration file and Weaver reads it. Proton also asks for your
  email and password, and a two-factor code when the account has one.
- **Proxies from servers.** Adding a proxy offers "From a linked
  account". Filter the servers by country, region, city, name and
  features, then pick them. Each becomes a WireGuard proxy linked to its
  server.
- **Server lists stay current.** Weaver refreshes each account's list
  once a day, and on request. A Proton session that ends marks the
  account as needing sign-in.
- **Unlinking** removes the account and its stored servers.
- **Proton passwords** of hash versions before 3 are refused with
  `VPN_PASSWORD_VERSION_UNSUPPORTED`.

## Renaming torrents

- **Shown name.** A torrent can be shown under a name you choose. The
  job, history, scripts and warnings use it. The magnet link keeps the
  original name, and metadata that arrives later does not change it.
- **Files and folders** are renamed on disk, in place. If any rename
  fails, every file is put back. Nothing is copied.
- **Root folder.** Renaming it moves the torrent's folder to the new
  name in the same place, under the usual move rules. A torrent with no
  folder of its own refuses it.
- **Removal** still deletes only Weaver's own files, at their current
  names, and never a file Weaver adopted.
- **Refusals** have codes: `INVALID_NAME`, `NO_SUCH_PATH`, `NAME_TAKEN`,
  `PADDING_FILE`, `LINKED_PATH`, `NO_ROOT_FOLDER` and `RENAME_FAILED`.
- **A rename finishes** when the client that asked for it goes away.

## Resuming from an existing folder

- **Where.** The add dialog has a "Resume from" field. The `submit`,
  `submitNzb` and `submitStagedNzbs` inputs take `existingDir`.
- **Checks.** The folder must be an absolute path inside the download
  folders you may use. A file is kept only after it checks against the
  NZB's own PAR2 or PAR3 index, its SFV, or articles sampled from your
  server. Check files found in the folder are never trusted.
- **Matching** is by name, then by name ignoring case when that is
  unambiguous. Renamed files match by PAR length and hash.
- **A file is never part disk, part server.** If a kept file fails to
  read, changes on disk, or the job pauses mid-file, the whole file is
  fetched again. A restart does the same for any file not yet whole.
- **Counters.** Bytes read from the folder do not count as downloaded.

## Web on phones

- **The queue gets the screen.** The Downloads controls move into a
  panel opened from the title row, whose button shows a hold or an
  active search. The time-to-finish and storage strip is hidden.
- **Panels for touch.** Downloads, History, Logs and System info put
  their controls in that panel, with full-width rows. Sign out sits at
  the bottom of the Downloads panel.
- **Settings** in the phone menu lists its panels instead of opening the
  first one.
- **Forms** put switches at the right and stretch text fields across the
  row.

## Fixes

- **WireGuard tunnels.**
  - A tunnel's TCP buffers come from one pool. Each connection always
    has 64 KiB each way; more comes from 256 MiB shared by the tunnel,
    inside its existing memory budget.
  - A connection that is closed, refused or timed out sends the far side
    a reset. A close still being acknowledged is kept up to 60 seconds
    while it makes progress. A full tunnel ends its oldest close to admit
    a new connection.
  - A tunnel does less work per packet, and sleeps while a close
    lingers.
  - Changing the usenet receive buffer size no longer rebuilds the
    routes.
- **Saving many proxies at once** runs a fixed number of statements, not
  several per proxy. A save that names one proxy twice is refused.
- **Recovery volumes.** Weaver fetches a file named as a recovery volume
  only after its first article shows whether the job needs it.
- **PAR2 failure messages** name the set's own volumes after a restart,
  not the set's first file.
- **The proxy set-up options** stay inside the editor.

## API changes

- **New queries:** `vpnProviders`, `vpnProviderAccounts`,
  `vpnProviderServers`, `vpnServerCountries`,
  `vpnServerAttributeValues` and `vpnProxyLinks`.
- **New mutations:** `linkVpnProviderAccount`, `signInVpnProviderAccount`,
  `refreshVpnProviderAccount`, `unlinkVpnProviderAccount`,
  `createProxiesFromVpnServers`, `renameTorrent`, `renameTorrentFile`,
  `renameTorrentFolder` and `renameTorrentRootFolder`.
- **New input field:** `existingDir` on `SubmitInput`, `SubmitNzbInput`
  and `SubmitStagedNzbsInput`.
- **qBittorrent facade:** `torrents/rename`, `torrents/renameFile`,
  `torrents/renameFolder`, and the `rename` parameter of `torrents/add`.

## Upgrade notes

- **Migrations 142 to 144** run automatically on SQLite and Postgres.
  They add torrent names chosen by you, the files a job adopted from an
  existing folder, and VPN provider accounts with their servers.

## Dependencies

- **Networking:** proxy-tunnels 0.8.7 and smoltcp 0.14.0-scryer.5.
- **Removed:** proton-srp and its OpenPGP stack, 82 packages in all.
  Weaver signs in to Proton with its own SRP client.
