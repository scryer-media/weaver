# Weaver 0.18.1 release notes

Everything below is new since 0.17.9. Weaver 0.18.0 was not published;
0.18.1 carries all of it.

## Highlights

- **Usenet uploads.** Weaver can post files to Usenet and write their
  NZB, with PAR2, optional PAR3 and optional 7z packaging.
- **Make torrents.** Create v1, v2 or hybrid torrents from a file or
  folder on the Upload page, and seed them where they lie.
- **I2P torrents.** Torrents with an I2P tracker reach I2P peers
  through an I2P router you run, over its SAM bridge.
- **WebTorrent peers.** Torrents can trade with browser peers over
  WebRTC, introduced by WebSocket trackers. On by default.
- **Android app** for phones and Android TV, running Weaver on the
  device. Releases carry a signed APK to install by hand.
- **Phone and tablet layout.** Every screen has a touch layout with
  cards, and the interface comes in sixteen more languages.

## Usenet uploads

- **Turning it on.** Uploads start off. They turn on from the Upload
  screen by accepting a rights notice, and each server has its own
  posting switch.
- **Choosing servers.** You pick which servers an upload posts to. A
  server can have a posting route of its own; without one, posts use
  its download route. A connection test can run over the posting route
  and never posts.
- **Defaults.** New uploads post to `alt.binaries.misc`, with a random
  From per job and 15% PAR2 recovery.
- **Recovery and packaging.**
  - PAR2 is always written. PAR3 is posted only beside PAR2.
  - A job can be posted as one 7z archive.
- **Names.** Posted names are bare and cleaned, and nothing private
  goes into a post.
- **Sharing the line.** Upload limits and quota holds apply, and
  posting shares upload bandwidth evenly with seeding. Download lanes
  give way to a waiting post, and uploads wait for Wi-Fi with the rest
  of the queue.
- **Pause and resume.** Jobs can be paused and resumed, survive a
  restart, and can be downloaded as an NZB.

## Torrents

- **Making torrents.**
  - Create from the Upload page, through GraphQL, or through the
    qBittorrent creator API.
  - Weaver tells you whether a tracker's copy of a made torrent holds
    the same data.
- **I2P.**
  - Add a proxy of type I2P under Settings → Proxies, pointing at your
    router's SAM address (port 7656 by default).
  - The first time you do, Weaver adds a tracker rule that routes
    torrents with an I2P tracker through that proxy only.
  - I2P can be used only on a torrent route, as the last proxy, and
    not mixed with other proxies or a direct path.
- **WebRTC.**
  - WebRTC peers are on by default. Turn them off under
    Settings → Torrents, or for matching torrents with a tracker rule.
  - Private, I2P and SSL torrents do not use WebRTC.
  - The STUN server falls back through an ordered list. The default is
    `stun.cloudflare.com:3478`, then `stun.l.google.com:19302`, then
    `global.stun.twilio.com:3478`.
- **Encryption.** Four peer encryption modes: Allowed, Preferred,
  Required and Disabled. Preferred dials encrypted first.
- **Super-seeding** can be turned on per torrent, or reached through a
  seeding goal.
- **Web seeds.** Web seeds you name are kept across metadata and
  restarts, and can be listed, added, edited and removed.
- **Magnet links.** A torrent's magnet link can be copied from the
  inspector and the bulk bar.
- **Active downloads.** The default limit on active torrent downloads
  is 20. Zero means no limit.

## Apps and platforms

- **Android.** A native app for phones and Android TV. It runs Weaver
  on the device as a foreground service, with a Wi-Fi only switch, and
  opens downloaded files in other apps. The Android app does not
  upload.
- **Default app.** Weaver registers for `.nzb` and `.torrent` files and
  magnet links. The desktop app takes the files and links it is opened
  with, and the web interface has a control to make Weaver the default
  app.
- **32-bit Linux.** ARM and x86 tarballs are release assets, with SIMD
  kernels for both.

## Web interface

- **Touch layout.** Phones get cards, a bottom bar and a More screen.
  Tablets get a rail, job panes and centred dialogs.
- **Languages.** Sixteen more interface languages. A test checks that
  every language covers every English key.
- **Confirmations.** A dismissed confirmation is kept on the server.

## Downloads

- **Archived NZBs.** An uploaded zip, tar or 7z archive is unpacked,
  and each NZB in it becomes its own job. A gzip, zstd or xz
  compressed NZB inside an archive is read too.
- **Recovery checks during download.** PAR2 and PAR3 sets hash
  articles as they are decoded, and use those hashes when they check
  the files.
- **Wait reasons.** A queued job says why it holds no download slot,
  including when it waits on a post.

## Fixes

- **Repair.**
  - PAR3 repair stays within its memory bounds.
  - Files PAR3 describes under folders are identified by content and
    placed where they belong.
  - A repair that finds the working folder gone fails the job.
- **Downloads.**
  - A refused article keeps its place in the queue.
  - A running job's file list leaves out its scratch folders.
- **History.**
  - The History search finds `pg_trgm` in its own schema on Postgres.
  - Retention keeps a pruned job's duplicate identity.
- **Display.**
  - Downloads and Monitoring say Paused only when every job is paused.
  - A job that just finished shows its finish time.
- **Torrents.**
  - Many fixes to tracker events, announces, peer connections and
    seeding.
  - An announce's answer and its end reach the tracker list together.
  - The torrent list tells those waiting for it when every stored
    torrent has loaded.

## API changes

- **Deprecated:** `TorrentEncryption.PREFER`. It is read as `ALLOWED`
  and never returned. New values: `ALLOWED` and `PREFERRED`.
- **New argument:** `testConnection` and `testConfiguredServerConnection`
  take `posting`, default `false`. With `true`, the test runs over the
  posting route. Existing callers are unchanged.
- **New:** upload jobs (create, pause, resume and list, with NZB
  download), torrent creation, I2P proxies and their tunnels, super-
  seeding, operator web seeds, and a torrent's `magnetLink`.
