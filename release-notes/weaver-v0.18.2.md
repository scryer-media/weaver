# Weaver 0.18.2 release notes

Everything below is new since 0.18.1.

## Highlights

- **I2P built in.** Weaver has its own I2P router, so I2P torrents need
  no router beside it. It also browses I2P sites, in the app or through
  a browser extension.
- **Sign-in.** One-time codes, passkeys, single sign-on with an OpenID
  Connect provider, and other apps linking with OAuth 2.
- **Rules, scripts and webhooks (Beta).** Rules judge jobs and act on
  them, scripts run confined on Linux, and webhooks deliver signed
  events.
- **Cross-seeding (Alpha).** A torrent can be seeded from files Weaver
  already holds. It is off until turned on.
- **SMB shares.** Jobs, torrents and uploads can read from and deliver
  to a share.
- **Import from another client.** SABnzbd, NZBGet and qBittorrent
  settings, and qBittorrent's torrents, can be brought over.
- **Named secrets.** A secret is saved once and used by name in feeds,
  webhooks, search sources, scripts and more.

## I2P

- **Built-in router.** Weaver can run its own I2P router. Turning it on
  for the first time asks for its route and DNS. Its memory ceiling is a
  setting that can be changed while it runs, and an idle router costs
  the same at any ceiling.
- **Starter list.** A built-in, signed list of I2P names and open
  trackers is in use by default. Updates are reviewed before they are
  accepted, and accepting one keeps your own edits and removals.
- **Torrents on I2P.**
  - A public torrent looks up and announces on the I2P DHT, and
    announces to every I2P tracker of a tier.
  - UDP trackers on I2P work on the built-in router. On an external
    router they show as unsupported.
  - A tracker's row says the I2P cause of its last failure.
- **Browsing.**
  - I2P sites open inside Weaver in a browser of their own, with tabs,
    an address bar, history, loading marks and site icons.
  - Favourites show as tiles above the address book. You can open and
    favourite your own `.i2p` and `.b32.i2p` addresses.
  - The first visit to a site asks about its scripts, which can be
    turned off per site. Pages can take the colours of Weaver's theme.
  - A torrent link on a site is added to Weaver, into a category you
    pick.
  - A proxy for your own browser is offered too, with a proxy config
    file and a check of whether this browser uses it.
- **Browser extension.** An extension for Chrome and Firefox sends
  magnet, torrent and NZB links to Weaver and opens I2P sites through
  Weaver's proxy. The Browsing settings say whether it is linked.
- **Feeds and searches.** RSS feeds, search sources and torrent
  addresses can be on I2P. An I2P name is dialled only over I2P.

## Sign-in and access

- **One-time codes and passkeys** can be added to the local login.
- **Single sign-on.** Sign in with an OpenID Connect provider, linked
  as a step after first-run setup. The local admin always remains.
- **Linked apps.** Other apps link with OAuth 2 and can be removed from
  Security settings. An app revokes only its own tokens.
- **A SABnzbd 5.2 API** for the clients that speak it.

## Rules, scripts and webhooks (Beta)

- **Rules.** Rules are written from a form or in Rego. They read a
  job's facts, including upload jobs and cross-seeds, and act once per
  match. Passing hours judge still jobs again. Matches and actions are
  listed.
- **Scripts.**
  - Scripts run confined to their own folders on Linux.
  - Weaver can download and update Python and Go toolchains, offered in
    a container only.
  - A rule can run a script for one job.
  - A script is told whether its folder is on a share.
  - There are no scripts on Android.
- **Webhooks.** Events are delivered to webhooks with message
  templates, header checks and body signing as Standard Webhooks. A
  signing secret can be generated.

## Cross-seeding (Alpha)

- **Off by default.** It is turned on with the Enabled switch on the
  Cross-seeds settings page. While it is off, nothing is made or
  searched for; cross-seeds already there keep seeding.
- **Making one.** A torrent can be added as a cross-seed of one held
  here, or of a finished Usenet job's files. Its files are matched and
  proven, then placed as clones or hard links, or seeded in place.
- **Partial matches.** A cross-seed may lack a little and download it,
  within limits you set.
- **Finding them.** Search sources you set up can be searched, RSS
  rules can match feed items to torrents held here, and announced
  releases are matched.
- **Safety.** A file another torrent lists stays where it is, and a
  torrent stops before it writes a file another one lists.

## Torrents

- **Incomplete folder.** Torrents can download in an incomplete folder,
  set globally and per category.
- **Content layout.** A global and per-category layout for added
  torrents.
- **Slow torrents** take no download slot.
- **Removal with files** takes every file the torrent lists and spares
  what a history entry or a kept torrent lists.
- **qBittorrent API.** Peers can be added by hand and categories
  removed.

## Shares and disks

- **SMB shares** are saved settings with their own route. Weaver finds
  SMB servers, lets you pick a share, and tests that it can be written
  before it is kept.
- **Where they work.** A finished job can be sent to its category's
  share. A torrent's folders, a job's folders and an upload's sources
  may be on a share.
- **Names.** exFAT, FAT, NTFS and SMB folders take the Windows name
  rules on any host.

## Import

- **Settings.** Another client's config file is previewed and applied,
  with a path mapping. Schedules are read too.
- **Torrents.** qBittorrent's torrents are previewed and added in
  place.
- **Where.** In first-run setup and in the torrent settings.

## Uploads

- **Encryption.** A 7z upload can be encrypted with a typed or
  generated password.
- **Recovery.** Each recovery block of a posted PAR2 set starts an
  article, so one lost article costs one block.

## Web and apps

- **Settings.** Pages sit in a centred column. The settings search
  lists matching settings as you type, and picking one opens its page
  at that setting.
- **First-run setup** asks which features to set up and walks through
  connections, DNS, routes and trackers.
- **Lists.** Queue and history rows have a right-click menu, and
  shift+click ticks every checkbox between two clicks.
- **Secrets** is a settings page of its own.
- **Android TV.** Every main screen and settings panel has a TV
  layout. Other devices pair with the TV by code.

## Fixes

- **Attention.** A job asks for attention only when its loss is more
  than recovery can cover.
- **Moves.** A final move that fails part-way ends the job Partial, and
  a move never writes over another file.
- **Speed limit.** Changing one bandwidth limit keeps the others.
- **Torrents.**
  - A torrent turned off reads as queued, not checking or failed.
  - A tracker's times hold over a route move and an outage.
  - An unfinished torrent resumes when torrents come back on.

## Release provenance

- **New provenance file.** Releases carry
  `weaver-provenance.sigstore.json` in place of
  `weaver-provenance.intoto.jsonl`. It is a Sigstore bundle with SLSA
  provenance for every release asset, made by Weaver's own release
  workflow.
- **Checking an asset.** Verify a download against it with
  `gh attestation verify <file> --bundle weaver-provenance.sigstore.json --repo scryer-media/weaver`.
- **Container image.** The image's provenance is attached to it in the
  registry and checks the same way with
  `gh attestation verify oci://ghcr.io/scryer-media/weaver@<digest> --repo scryer-media/weaver`.
