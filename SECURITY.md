# Security Policy

## Reporting a vulnerability

Please report security vulnerabilities privately through [GitHub Security Advisories](https://github.com/scryer-media/weaver/security/advisories/new). Do not open a public issue while a vulnerability is being investigated.

Include affected versions, reproduction steps, impact, and any proposed mitigation. We aim to acknowledge reports within seven days and provide a remediation plan or status update within 30 days.

Please allow time for a coordinated disclosure before publishing details. We will credit reporters who would like to be named.

## Security invariants

These hold for every change. A code review checks the diff against each one it touches. A change that breaks one is a defect, not a trade-off.

### No surprise leaks: routes, proxies and DNS

The app does what the operator configured, and nothing else. No connection, datagram, listener or name lookup leaves by a path the saved route does not name.

- **One way out.** Every outbound connection leaves on a saved route. Only the routing layer dials, binds, listens, joins multicast, resolves names or builds HTTP clients. Everything else asks it (`proxies::routed_fetch`, `proxies::with_routed_client`, the leg's dialer). `clippy.toml` bans the direct calls; each exception carries `#[expect(clippy::disallowed_methods, reason = ...)]` and is pinned by `proxies/route_guard_tests.rs`. A new exception needs the operator's approval.
- **Fail closed.** A proxy that is down, disabled, misconfigured or still opening stalls its consumer. It never falls back to the host's own address. The only direct fallback is the one the operator saved on that route.
- **Names follow the route.** A name is resolved the way the route's DNS profile says: by the system, by the proxy, or by Weaver asking the profile's listed servers. No name reaches the host resolver unless the profile says the system answers. On a leg with no proxy, a profile that has the proxy answer fails the lookup; the system answers there only when the profile says so. The `host_name_lookup` lint (`lints/host_name_lookup`) and `clippy.toml` enforce this; the host lookup has one entry point.
- **I2P names stay in I2P.** An I2P name is dialled only on a leg that ends at an I2P proxy and is never given to a resolver; such a leg dials nothing else.
- **A name is dialled where it was resolved.** An address learned on one leg or rung is never dialled on another. A rung that did not answer the lookup asks its own naming.
- **No downgrade.** A DNS server reached over TLS or HTTPS that fails its handshake or certificate check is not asked in plain text. The next listed server is asked instead, and a plain server is never asked after an encrypted one. When no listed server answers, the lookup fails.
- **Tunnel endpoints too.** The name of a proxy or tunnel endpoint is resolved by the resolver Weaver injects, on the path below that hop. The tunnel library never resolves it itself. Each proxy selects the DNS profile that finds its own address. On the host's profile, a first hop's address is looked up by the system resolver from the egress, and an inner hop's by the hop that carries it: a SOCKS5 or HTTP proxy is handed the name, a WireGuard tunnel's DNS servers are asked through it, the host is never asked, and a tunnel with no DNS servers fails the dial and is refused on save. A proxy name profile asks its listed servers instead, from the egress for a first hop and on the path below the hop for an inner one; a route's profile never does. There is one session per egress and path, whichever routes ride it. Pointing a proxy at another profile, or editing that profile, ends no session: it closes the DNS connections kept for the old setting, and the next lookup of its address uses the new setting.
- **A torrent runs on one exit at a time.** A torrent route is one leg (`TorrentRouteFault`). Each rung of its ladder is an exit, in order, and so is its direct fallback when the operator saved one; a pool rung is one exit per member. A torrent leaves its exit only when that exit fails: it stops there and starts on the next exit that is up, and it does not move back on its own. A torrent on a tunnel exit takes no host port, and its trackers, DHT, peers, web seeds, port mapping and local discovery use the egress and exit it is on and no other. Two torrents on different exits never share a socket. Torrent routes on the same exit share its session, whatever their DNS profiles: each torrent's tracker and web seed lookups name by its own route's profile, and the session's own, its DHT's bootstrap among them, by that of the first of those routes by key.
- **Changes cut over cleanly.** Saving a route change ends the old route's connections and opens before the new route is used. Nothing keeps flowing on the path the operator just removed. A save that changes nothing touches nothing. A DNS profile or server list change ends no connection that carries traffic: it wipes the answer cache and closes the DNS connections kept for the old setting, and every later lookup uses the new setting. A connection to a DNS server kept between lookups belongs to the proxy or tunnel instance that opened it: it closes when that instance is edited, turned off or retired, and a rebuilt instance never uses it.
- **The setting shown is the setting used.** A route, proxy or naming setting takes effect on every consumer it names: NNTP, RSS and other fetches, updates, trust-root refreshes, speed tests, trackers, DHT, peers and web seeds. A new consumer joins a route before it ships; there is no unrouted default.
- When the operator turns on auto-update of the I2P starter list, Weaver contacts GitHub on the release check's schedule over the saved outbound route, and uses a list only if its signature verifies and it is newer than the one in use.
- When I2P browsing is turned on, when the operator asks for an update, or with auto-update of the I2P starter list, Weaver contacts GitHub over the saved outbound route for the I2P address book, and uses it only if its signature verifies.
- **A VPN provider that certifies its own servers.** Each server is trusted only through that provider's pinned authority, never the public roots. Its certificate must carry the name the provider's list gives it. The address dialled is the one listed, with no name lookup, on the Outbound route.
- **SMB shares and the search for SMB servers are route consumers.** A share's connections leave on that share's saved route. The search's multicast questions, its metadata requests and connections to a server that is not saved leave on the search's own saved route. A search whose route has a proxy on it opens no socket.
- **Identity is not leaked sideways.** The host's address is never sent to a tracker, peer or proxy exit as a parameter when the route hides it. Local service discovery, UPnP and NAT-PMP act only on the egress the route names.
- **The MCP endpoint adds no way in or out.** `/mcp` admits API keys only, checks Origin as the GraphQL socket does, caps a request at 1 MiB, and dials, binds and resolves nothing. Tool calls run as GraphQL under the key's scope and the schema's guards. It answers `MCP_DISABLED` when the operator has turned it off.

### Torrent surface

Torrent files, magnets, trackers, peers, DHT nodes and web seeds are attacker input.

- **Bounded parse.** A torrent file is at most 100 MiB and 10,000,000 bencode tokens; the piece count is capped at libtorrent's `0x200000`. Metainfo work is linear in its size: no per-file rescan of paths, no recursion on depth.
- **Limits before work.** Per-source limits apply before a packet is parsed (DHT, uTP, peer wire, PEX). A frame is measured by its bytes on the wire, not by the fields recognised in it. An unsupported extension is dropped once, cheaply, and is not logged per message.
- **Written bytes stay inside the torrent.** A path from metainfo is cleaned and joined under the torrent's save location; no component escapes it. A link under the save location is followed only when it leads to a place inside that location; a file reached through a link that leads outside is not opened, read, written, grown or deleted, and the refusal says why. A move checks its folders the same way before it starts. A file the operator set to "do not download" is never created or written in place: the piece bytes that overlap it go to the side store.
- **Save locations follow the key.** A Control key may add, save or move a torrent only at or under the default save folder or a category's folder, compared by name after cleaning, with no `..`; elsewhere it is refused (HTTP 403 on the facade, FORBIDDEN on GraphQL) and nothing is written. Only an Admin key may name any other path.
- **Deletes are narrow.** Removing a torrent's data deletes only the files that torrent lists, then folders only once empty. Never a recursive delete at a path taken from metainfo. Only folders Weaver can prove it manages (a marker or a database row) are removed.
- **A save folder that leads elsewhere stops the torrent.** A torrent's save folder is recorded as it resolves. If it later resolves elsewhere, the torrent stops and nothing is read or written there until the operator rechecks it; history removes no file from it.
- **Seed only what is verified.** A piece is advertised and served only when its hash was checked against data now on disk. A file that is missing or short after a restart puts the torrent in the files-missing state; it is not announced as held.
  - A cross-seed that lacks nothing is the one exception to "advertised": it is announced as complete on a proof that its files are those of a complete, checked torrent here. The proof is equal v2 file roots, equal piece hashes, or a read of the first and last piece of each remaining file and eight more spread over them. A piece is still hashed the first time a peer asks for it, before it is served; one that fails ends this and every piece is checked. With "Check every piece" on, every piece is checked before the torrent is announced.
  - A cross-seed made from a finished Usenet job's files is never announced on such a proof: every piece is checked first, whatever the settings say.
- **Trackers and web seeds are fetched like hostile URLs.**
  - A host named by the torrent is checked as a resolved address. Where the proxy resolves names, a plainly local name is refused: `localhost`, a single label, `.lan`, `.local`, `.internal`, `.home.arpa`.
  - A loopback tracker follows libtorrent's rule exactly: the path starts with `/announce` and has no `/`, `\` or `%` after it.
  - A redirect from a public address to a local one is refused. Trust granted to an operator-added tracker does not carry across a redirect.
  - A web seed the operator adds is the operator's on any key that may add one, and stays so across its metadata and restarts; it may be on a local address. A web seed a torrent file or magnet link names is asked only at a public address.
  - Internationalised host names are refused where libtorrent refuses them.
  - TLS certificates are always verified.
  - One switch lifts the address, local-name and loopback-path rules for trackers, for test rigs that serve trackers on loopback or a container network: a run started with `WEAVER_E2E_LOCAL_TRACKERS=1`. It is off unless set to exactly `1`, is read once at start, and a run it turns on logs a warning. Web seeds keep every rule above. Never set it on a server that takes torrents from anyone else.
  - A cookie is sent only to the host it was saved for, on any port, as a browser scopes a cookie. It does not follow a redirect to another host, and is not sent over http once the fetch began over https.
- **Credentials stay with their scope.**
  - A tracker URL with its passkey, and an exported `.torrent` that carries one, are shown to an Admin or a Control key, as qBittorrent shows them to any signed-in user. A Read key gets the redacted form, on the API and on the compatibility facades.
  - Web seed, RSS, proxy and IP filter URL secrets are shown only to an Admin key. Read and Control keys get the redacted form, on the API and on the compatibility facades. Only an Admin key changes the IP filter address.
  - Events, metrics, logs, diagnostics bundles and error text get the redacted form whatever the key. A request error is stored with its URL stripped.
- **Private torrents** use their trackers only: no DHT, no peer exchange, no local discovery.
- **The API costs what it returns.** `/graphql` checks the credential before reading a body. A socket holds at most 32 live subscriptions; a credential holds at most 8 sockets. State-changing facade calls are POST only wherever a cookie is accepted. The SABnzbd facade takes only a key in the request, never a cookie, and accepts them as GET too, as its clients send them. A poll or subscription never rebuilds every torrent per tick.
- **Listeners are accounted.** Every listening socket is taken through the route's ledger and released when its session ends.
- **The I2P browsing listener.** It is off until the operator turns it on, and binds to loopback unless they choose all interfaces; in a container, whose loopback no browser reaches, it binds to all interfaces. It carries plain HTTP requests for I2P names only, over the built-in I2P router on the one path the saved routes name; with no such path it does not listen. A CONNECT is carried only to an I2P name, as bytes Weaver does not read; every other host is refused before anything is dialled or resolved. One reserved name, `weaver-i2p-check.invalid`, is answered by the proxy itself after the same admission, with an empty 204 any page may read; it is never dialled or resolved.
- **I2P destinations are kept apart.** Torrents, feeds with searches, and browsing each have an I2P destination of their own, so a site cannot tie one to another.
- **No bound that breaks real downloads.** A new limit comes with a measured margin over real torrents, swarms and clients, and its refusal says what was refused. With no data, ask the operator.

### Access: sign-in, keys and scopes

Weaver has one operator. Access means sign-in, sessions, and API keys that each carry a scope (Read, Control or Admin).

- **One path.** Sign-in, sessions, API keys, scopes and local trust live in one place and are reached only through it. Nothing else checks a login, parses a key, hashes a password or token, or tests a scope. A new need extends that path.
- **Every entry point is guarded.** This covers every resolver, mutation, subscription, REST route, compatibility facade (SABnzbd, NZBGet, qBittorrent), socket and `/mcp` tool. The default is deny. A new entry point with no explicit decision is a defect.
- `GET /i2p/proxy.pac` is public while browsing is on and not found otherwise. It names only the host it was asked on and the proxy port, and sits behind the other-devices gate.
- **The guard is declared** beside the entry point's definition, through the shared guard. No inline scope logic, and no decision taken from a string or the shape of the request.
- **Scopes are a closed set,** typed from storage to the web. The sections above say what each scope may read. No tier is added that this file does not draw.
- **The web hides, the server decides.** The server refuses the call with a code either way.
- **Credentials.** Passwords are hashed with the one approved routine. Keys are stored hashed, shown once, compared in constant time and revocable. Sessions expire and are revoked on password change. None of these appear in logs, errors, events, URLs or diagnostics.
- **Key and sign-in changes are audited** with who, what and when, and with no secrets.
- **Fail closed.** An error, a timeout, a missing row or an unknown scope value denies.
- **Each guard is tested** for the allowed and the denied case, through the real entry point.
- **Ways in are a closed set:** password (with an optional one-time code), passkey, the saved sign-in provider, API key, a linked app's token, a paired device's token, the I2P browsing login. Adding one is a change to this file.
- **The I2P browsing login** grants use of the browsing proxy and nothing else. A loopback peer needs none. Its password is generated, shown once, stored hashed, compared in constant time and replaceable, with failures limited by address. While other devices are off, a peer that is not loopback gets the same refusal as on every other route.
- **A local admin always exists.** Setup makes it; a provider is linked afterwards. Losing or turning off the provider never locks the operator out.
- **Provider sign-in.** One provider. Its client secret is sealed with the instance key. The return is checked against the state, nonce and issuer of its own request. No address Weaver sends a browser to carries a token, a code or a claim; a refusal carries its reason code only.
- **Linked apps.** Authorization code with a challenge only. Access token plus one rotating refresh token; a reused code or refresh token is refused. The operator answers each request on a page of the web app. Codes and tokens are stored hashed. A consent page never hands out an API key.
- **Passkeys and one-time codes.** A ceremony's challenge is held in memory only: bounded, short-lived, taken once. One-time code secrets are sealed with the instance key. No answer says whether a login or a passkey exists.
- **Paired devices.** A device pairs with the code the Android app shows, holds a token stored hashed, and keeps access until removed. While other devices are not allowed, every route they could use gives the same refusal, the linking metadata included.
- **Linking a saved secret.** Linking a saved secret to a webhook, search source, RSS feed, script job input, DNS server list or the IP filter address, or changing the host of one that links a secret, needs the recent password check. So does a DNS server test or a speed test that names a secret. An Admin API key, the desktop app and a paired device pass it; a linked app is refused.
- **Guessing is bounded.** Every secret a caller can guess has a failure limit, and the memory behind the limit is bounded.
- **The Android app has no sign-in path.**
