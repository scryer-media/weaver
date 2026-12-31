# Weaver 0.18.2 release notes

Everything below is new since 0.18.1.

## Highlights

- **I2P built in.** Weaver runs its own I2P router, so I2P torrents
  need no router beside it. It also browses I2P sites, inside the app
  or from your own browser.
- **More ways to sign in.** One-time codes, passkeys, single sign-on,
  and other apps linking to Weaver with OAuth 2.
- **Rules, scripts and webhooks (Beta).** Rules act on jobs, scripts
  run for them, and webhooks tell other services what happened.
- **Cross-seeding (Alpha).** Seed a torrent from files Weaver already
  holds. Off until you turn it on.
- **SMB shares.** Jobs, torrents and uploads can read from and deliver
  to a network share.
- **Import from another client.** Bring over SABnzbd, NZBGet and
  qBittorrent settings, and qBittorrent's torrents.
- **Named secrets.** Save a secret once and use it by name in feeds,
  webhooks, search sources and scripts.

## I2P

- **Built-in router.** Turn it on in settings; the first time, Weaver
  asks which route and DNS it should use. An external router still
  works as before.
- **Starter list.** Weaver ships a signed list of I2P names and open
  trackers. Updates wait for your review, and accepting one keeps your
  own edits.
- **Torrents.** Public I2P torrents find peers on the I2P DHT and
  announce to all of their I2P trackers. A tracker's row says why its
  last announce failed.
- **Browsing in Weaver.**
  - I2P sites open in a browser inside Weaver, with tabs, an address
    bar, history and site icons.
  - Favourites show as tiles above the address book, and you can add
    your own `.i2p` and `.b32.i2p` addresses.
  - The first visit to a site asks whether to allow its scripts, which
    can be changed per site later. Pages can follow Weaver's light or
    dark theme.
  - A torrent link on a site is added to Weaver, into a category you
    pick.
- **Browsing in your own browser.** Weaver offers a proxy for I2P
  sites, with a proxy config file and a check of whether this browser
  is using it.
- **Browser extension.** Sends magnet, torrent and NZB links to Weaver
  and opens I2P sites through Weaver's proxy. Firefox installs it from
  Weaver's I2P page.
- **Feeds and searches.** RSS feeds and search sources can be on I2P.

## Sign-in and access

- **One-time codes and passkeys** can be added to the local login.
- **Single sign-on.** Sign in with an OpenID Connect provider, linked
  after first-run setup. The local admin always remains.
- **Linked apps.** Other apps link with OAuth 2 and can be removed in
  Security settings.
- **SABnzbd API.** Clients that speak the SABnzbd API can use Weaver.

## Rules, scripts and webhooks (Beta)

- **Rules.** Write a rule from a form or in Rego. Rules read a job's
  facts, including uploads and cross-seeds, and act once per match.
  Matches and actions are listed.
- **Scripts.**
  - On Linux, scripts run confined to their own folders.
  - In a container, Weaver can download and update Python and Go for
    them.
  - A rule can run a script for one job.
  - Scripts are not available on Android.
- **Webhooks.** Events are delivered with message templates, custom
  headers and signed bodies.

## Cross-seeding (Alpha)

- **Off by default.** Turn it on with the Enabled switch on the
  Cross-seeds settings page.
- **Making one.** Add a torrent as a cross-seed of one already here, or
  of a finished Usenet job's files. Weaver matches and checks the
  files, then places them as clones or hard links, or seeds them where
  they are.
- **Partial matches.** A cross-seed may be missing a little and
  download it, within limits you set.
- **Finding them.** Weaver can search sources you set up and match RSS
  feed items against torrents it holds.
- **Safety.** A torrent never writes to a file another torrent lists.

## Torrents

- **Incomplete folder.** Torrents can download into an incomplete
  folder, set globally and per category.
- **Content layout.** Choose the folder layout for added torrents,
  globally and per category.
- **Slow torrents** no longer take a download slot.
- **Removing with files** removes every file the torrent lists, and
  keeps any that history or another torrent still uses.
- **qBittorrent API.** Peers can be added by hand and categories
  removed.

## Shares and disks

- **SMB shares.** Weaver finds SMB servers, lets you pick a share, and
  tests that it can write there before saving it. Each share can use
  its own route.
- **Where they work.** Finished jobs can be sent to their category's
  share, and a torrent's folders, a job's folders and an upload's
  sources may be on one.
- **File names.** Folders on exFAT, FAT, NTFS and SMB follow Windows
  naming rules on any host.

## Import

- **Settings.** Preview and apply another client's config file, with
  path mapping. Schedules come over too.
- **Torrents.** Preview qBittorrent's torrents and add them where they
  are.
- **Where.** In first-run setup and in the torrent settings.

## Uploads

- **Encryption.** A 7z upload can be encrypted with a password you type
  or generate.
- **Recovery.** Posted PAR2 files lose less to a missing article.

## Web and apps

- **Settings.** Pages are laid out in a centred column, and the
  settings search suggests matching settings as you type and takes you
  straight to the one you pick.
- **First-run setup** asks which features you want and walks through
  connections, DNS, routes and trackers.
- **Lists.** Queue and history rows have a right-click menu, and
  shift+click selects a range.
- **Secrets** has its own settings page.
- **Android TV.** Every main screen and settings panel has a TV layout,
  and other devices pair with the TV by code.

## Fixes

- A job asks for attention only when it has lost more than recovery can
  cover.
- A final move that fails part-way ends the job as Partial, and a move
  never overwrites another file.
- Changing one bandwidth limit no longer resets the others.
- A torrent that is turned off shows as queued, not as checking or
  failed.
- An unfinished torrent resumes when torrents are turned back on.

## Release provenance

- **New provenance file.** Releases carry
  `weaver-provenance.sigstore.json` in place of
  `weaver-provenance.intoto.jsonl`.
- **Checking a download.**
  `gh attestation verify <file> --bundle weaver-provenance.sigstore.json --repo scryer-media/weaver`
- **Checking the container image.**
  `gh attestation verify oci://ghcr.io/scryer-media/weaver@<digest> --repo scryer-media/weaver`
