// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

//! Pluggable network primitives.
//!
//! By default every crate in this workspace binds and connects kernel sockets
//! itself. Embedders that need traffic to flow through something else (a
//! userspace VPN, a SOCKS/HTTP proxy, a per-tenant network namespace, a test
//! harness) can hand in their own implementations of these traits instead.
//!
//! The traits are object safe on purpose: an embedder passes an
//! `Arc<dyn DatagramSocket>` and never needs to name the concrete type.
//! Default code paths keep using concrete kernel sockets, so the indirection
//! costs nothing unless a custom socket is injected.

use std::{
    future::Future,
    io::{self, IoSlice},
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::Duration,
};

/// A boxed future that is both `Send` and `Sync`, as required by the uTP
/// transport abstraction this trait is adapted to.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + Sync + 'a>>;

use weaver_tunnel::i2p::http::Opened;
pub use weaver_tunnel::i2p::is_i2p_name;
pub use weaver_utp::{DatagramSend, Departure, DepartureSlot, Fragmenting, RecordsDeparture};

// Windows fails recv_from on a UDP socket with these for a single datagram, and the socket keeps
// working afterwards:
// - WSAEMSGSIZE: the datagram was longer than the buffer and got truncated.
// - WSAENETRESET: an earlier send_to got an ICMP time exceeded back.
// - WSAECONNRESET: an earlier send_to got an ICMP port unreachable back.
// A socket carried through a tunnel fails it with InvalidData for a datagram
// longer than the buffer, and also keeps working.
pub(crate) fn is_datagram_error(e: &std::io::Error) -> bool {
    const WSAEMSGSIZE: i32 = 10040;
    const WSAENETRESET: i32 = 10052;
    const WSAECONNRESET: i32 = 10054;
    e.kind() == std::io::ErrorKind::InvalidData
        || cfg!(windows)
            && matches!(
                e.raw_os_error(),
                Some(WSAEMSGSIZE | WSAENETRESET | WSAECONNRESET)
            )
}

/// Back off a failing datagram reader without stalling its writer.
pub(crate) fn datagram_retry_wait(failures: u32, maximum: Duration) -> Duration {
    Duration::from_millis(100)
        .saturating_mul(1u32 << failures.saturating_sub(1).min(16))
        .min(maximum)
}

// The read errors of a socket that will never read again: a tunnel that has
// stopped, or a shared socket whose session closed.
pub(crate) fn is_closed_socket_error(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::NotConnected
    )
}

/// An unconnected, message-oriented socket: the shape of a UDP socket, without
/// requiring it to be one.
///
/// Used for DHT, UDP trackers and the uTP peer transport.
pub trait DatagramSocket: Send + Sync + 'static {
    /// An owned send readiness registration for one flow, when needed.
    /// `None` keeps polling this socket directly.
    fn sender(&self) -> Option<Box<dyn DatagramSend>> {
        None
    }

    /// Stop and join work owned by this dedicated socket before release.
    fn shutdown(&self) -> BoxFuture<'_, io::Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// The local address the socket is bound to.
    fn bind_addr(&self) -> SocketAddr;

    /// Registers the socket's I/O with the runtime entered now. A socket
    /// made for uTP waits for this, so its I/O runs on uTP's own runtime;
    /// every other socket is registered when it is made, and needs nothing.
    fn register_io(&self) -> io::Result<()> {
        Ok(())
    }

    fn recv_from<'a>(&'a self, buf: &'a mut [u8])
    -> BoxFuture<'a, io::Result<(usize, SocketAddr)>>;

    /// Receives one datagram of at most `spill.len()` bytes: its first
    /// `head.len()` bytes into `head`, the rest from the start of `spill`,
    /// in one read with no buffer of its own. A datagram cut short reads as
    /// `spill.len()` bytes. `None` when the socket cannot, as a tunnel's
    /// cannot: [`Self::recv_from`] is used instead.
    fn poll_recv_from_split(
        &self,
        cx: &mut Context<'_>,
        head: &mut [u8],
        spill: &mut [u8],
    ) -> Option<Poll<io::Result<(usize, SocketAddr)>>> {
        let _ = (cx, head, spill);
        None
    }

    fn send_to<'a>(&'a self, buf: &'a [u8], target: SocketAddr)
    -> BoxFuture<'a, io::Result<usize>>;

    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>>;

    /// Vectored send. The default implementation copies the slices into one
    /// buffer; implementations backed by a real socket should override it.
    fn poll_send_to_vectored(
        &self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        let total: usize = bufs.iter().map(|b| b.len()).sum();
        let mut joined = Vec::with_capacity(total);
        for b in bufs {
            joined.extend_from_slice(b);
        }
        self.poll_send_to(cx, &joined, target)
    }

    /// Sends a uTP size probe or a packet given up on as too large, as
    /// `fragmenting` says. A socket that cannot control fragmenting, such as
    /// a tunnel's, sends it as any other datagram.
    fn poll_send_to_vectored_fragmenting(
        &self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        target: SocketAddr,
        fragmenting: Fragmenting,
    ) -> Poll<io::Result<usize>> {
        let _ = fragmenting;
        self.poll_send_to_vectored(cx, bufs, target)
    }

    /// Whether uTP streams over the socket may run on a uTP thread other
    /// than the one that reads and sends on it: a kernel socket, which
    /// keeps nothing per stream. A tunnel's streams stay beside its I/O.
    fn spreads_streams(&self) -> bool {
        false
    }

    /// How many datagrams one [`DatagramSocket::poll_send_run`] may take: 1
    /// for a socket that sends each datagram with a call of its own.
    fn send_run_most(&self) -> usize {
        1
    }

    /// Sends datagrams that lie end to end in `bytes`, all to `target`:
    /// each is `segment` bytes long but the last, which may be shorter.
    /// Ready with how many were sent, counted from the first. A socket with
    /// no call for several datagrams sends the first alone.
    fn poll_send_run(
        &self,
        cx: &mut Context<'_>,
        bytes: &[u8],
        segment: usize,
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        let first = &bytes[..segment.min(bytes.len())];
        self.poll_send_to(cx, first, target).map_ok(|_| 1)
    }

    /// How many datagrams, to any addresses, one
    /// [`DatagramSocket::poll_send_many`] may take: 1 for a socket that
    /// sends each datagram with a call of its own.
    fn send_many_most(&self) -> usize {
        1
    }

    /// Sends datagrams that lie end to end in `bytes`: `parts` gives each
    /// one's length and address, in order. Ready with how many were sent,
    /// counted from the first; it fails when the first cannot be sent. A
    /// socket with no call for several datagrams sends the first alone.
    fn poll_send_many(
        &self,
        cx: &mut Context<'_>,
        bytes: &[u8],
        parts: &[(usize, SocketAddr)],
    ) -> Poll<io::Result<usize>> {
        let (len, target) = parts[0];
        self.poll_send_to(cx, &bytes[..len], target).map_ok(|_| 1)
    }

    /// Sends what the socket takes now of a run laid out as
    /// [`DatagramSocket::poll_send_run`] has it, and waits for nothing: one
    /// it has no room for fails with `WouldBlock`. No waker is left, so any
    /// task may call it alongside those that wait to send. How many were
    /// sent, counted from the first. A socket that takes several in a call
    /// has a call of its own for this.
    fn try_send_run(&self, bytes: &[u8], segment: usize, target: SocketAddr) -> io::Result<usize> {
        let first = &bytes[..segment.min(bytes.len())];
        self.try_send_many(first, &[(first.len(), target)])
    }

    /// [`DatagramSocket::try_send_run`] for datagrams to any addresses, laid
    /// out as [`DatagramSocket::poll_send_many`] has them.
    fn try_send_many(&self, bytes: &[u8], parts: &[(usize, SocketAddr)]) -> io::Result<usize> {
        use futures::FutureExt;
        let (len, target) = parts[0];
        // Polled once, outside the task's budget: a task that has spent it
        // would read as a socket with no room.
        tokio::task::unconstrained(self.send_to(&bytes[..len], target))
            .now_or_never()
            .unwrap_or_else(|| Err(io::ErrorKind::WouldBlock.into()))
            .map(|_| 1)
    }

    /// How many datagrams one [`DatagramSocket::poll_recv_many`] may
    /// return: 1 for a socket that receives each datagram with a call of
    /// its own, which is then never asked for several.
    fn recv_many_most(&self) -> usize {
        1
    }

    /// Receives the datagrams that wait, at most `into.len()` of them, in
    /// the order they came, each into its own entry from the first on,
    /// with `spill` shared among them as
    /// [`weaver_utp::Transport::poll_recv_many`] has it. Ready with how
    /// many: never none. A socket that does not receive several fails as
    /// unsupported, and is then read one datagram a call.
    fn poll_recv_many(
        &self,
        cx: &mut Context<'_>,
        into: &mut [weaver_utp::Received],
        spill: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let _ = (cx, into, spill);
        Poll::Ready(Err(io::ErrorKind::Unsupported.into()))
    }

    /// The largest IP packet the socket's route carries, where it knows
    /// it, such as a tunnel's MTU; uTP sends nothing larger.
    fn link_mtu(&self) -> Option<u16> {
        None
    }
}

impl DatagramSocket for tokio::net::UdpSocket {
    fn spreads_streams(&self) -> bool {
        true
    }

    fn bind_addr(&self) -> SocketAddr {
        self.local_addr()
            .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)))
    }

    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        Box::pin(tokio::net::UdpSocket::recv_from(self, buf))
    }

    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> BoxFuture<'a, io::Result<usize>> {
        Box::pin(tokio::net::UdpSocket::send_to(self, buf, target))
    }

    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        tokio::net::UdpSocket::poll_send_to(self, cx, buf, target)
    }
}

/// Who named a tracker or a web seed. What came with the torrent, from its
/// metainfo, its magnet link or a peer, is asked only at public addresses,
/// on every hop; what the operator named is asked wherever the session
/// reaches.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum NamedBy {
    #[default]
    Torrent,
    Operator,
}

impl NamedBy {
    /// Whether an endpoint so named may be asked at `ip`.
    pub fn may_ask(self, ip: IpAddr) -> bool {
        match self {
            NamedBy::Torrent => is_public(ip),
            NamedBy::Operator => true,
        }
    }

    /// Whether a tracker so named may be announced to at `ip`: where it may
    /// be asked, and, with local trackers on ([`local_trackers`]), anywhere,
    /// so the e2e rigs can serve real trackers on loopback and container
    /// networks. Web seeds stay under [`NamedBy::may_ask`].
    pub fn may_announce_to(self, ip: IpAddr) -> bool {
        local_trackers() || self.may_ask(ip)
    }

    /// Whether an endpoint so named may be asked by the name `host` where
    /// the network resolves it at its exit ([`Resolved::AtExit`]), with no
    /// address here to check: what came with the torrent is refused under a
    /// plainly local name (see [`is_local_name`]). A public-looking name
    /// passes, wherever the exit resolves it.
    pub fn may_ask_by_name(self, host: &str) -> bool {
        match self {
            NamedBy::Torrent => !is_local_name(host),
            NamedBy::Operator => true,
        }
    }

    /// Whether a tracker so named may be announced to by the name `host`
    /// resolved at the network's exit: where it may be asked by it, and,
    /// with local trackers on, under any name, as
    /// [`NamedBy::may_announce_to`].
    pub fn may_announce_by_name(self, host: &str) -> bool {
        local_trackers() || self.may_ask_by_name(host)
    }
}

/// The environment variable that turns local trackers on for a run of any
/// build, a release one included: set to `1`, a tracker that came with a
/// torrent is announced to at any address, under any name and at any path.
/// It is for test rigs that serve their trackers on loopback or a container
/// network, and it gives up the rule that keeps a torrent from pointing the
/// server at the operator's own network. Unset, or any other value, is off.
pub const LOCAL_TRACKERS_ENV: &str = "WEAVER_E2E_LOCAL_TRACKERS";

/// What a value of [`LOCAL_TRACKERS_ENV`] says: on for `1` only.
fn local_trackers_of_env_value(value: Option<&std::ffi::OsStr>) -> bool {
    value.is_some_and(|value| value == "1")
}

/// Whether a torrent's own trackers may be announced to at local addresses:
/// in a build with the `e2e-local-trackers` feature, or in a run started
/// with [`LOCAL_TRACKERS_ENV`] set to `1`. The variable is read once, and
/// a run it turns on says so in the log.
pub(crate) fn local_trackers() -> bool {
    static BY_ENV: OnceLock<bool> = OnceLock::new();
    cfg!(feature = "e2e-local-trackers")
        || *BY_ENV.get_or_init(|| {
            let on = local_trackers_of_env_value(std::env::var_os(LOCAL_TRACKERS_ENV).as_deref());
            if on {
                tracing::warn!(
                    "{LOCAL_TRACKERS_ENV} is set: a torrent's trackers are announced to at \
                     local addresses; this is for test rigs only"
                );
            }
            on
        })
}

/// Whether `host`, a domain name, is plainly one of the local network:
/// `localhost` or a name under it, a name of a single label (`nas`), or a
/// name under `lan`, `local`, `internal` or `home.arpa`. Case is ignored,
/// and so is one trailing dot.
pub fn is_local_name(host: &str) -> bool {
    let host = host.trim_suffix('.').to_ascii_lowercase();
    !host.contains('.')
        || ["localhost", "lan", "local", "internal", "home.arpa"]
            .iter()
            .any(|zone| {
                host.strip_suffix(zone)
                    .is_some_and(|rest| rest.is_empty() || rest.ends_with('.'))
            })
}

/// Whether `ip` is a public internet address: global, so neither loopback,
/// private, link-local, unique local, multicast nor unspecified, and
/// outside the documentation ranges.
pub(crate) fn is_public(ip: IpAddr) -> bool {
    let documentation = match ip.to_canonical() {
        IpAddr::V4(a) => matches!(
            a.octets(),
            [192, 0, 2, _] | [198, 51, 100, _] | [203, 0, 113, _]
        ),
        IpAddr::V6(a) => {
            let s = a.segments();
            (s[0], s[1]) == (0x2001, 0xdb8) || (s[0] & 0xfff0) == 0x3ff0
        }
    };
    crate::torrent_state::live::peers::holepunch::is_global(ip) && !documentation
}

/// Whether `host` has an internationalized (IDNA) label: one that starts
/// `xn--`, in any case. A URL writes a Unicode host in that form, so this
/// catches both spellings (libtorrent `is_idna`, src/parse_url.cpp:203-218
/// at v2.0.15).
pub(crate) fn is_idna(host: &str) -> bool {
    host.split('.').any(|label| {
        label
            .as_bytes()
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"xn--"))
    })
}

/// What a name resolves to on the session's network.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolved {
    /// Every address found, each carrying the port asked for. The session
    /// checks them, and connects only to those it keeps.
    Addresses(Vec<SocketAddr>),
    /// The network resolves the name where it exits: no address is known
    /// here to check, and a connection hands the name on.
    AtExit,
}

/// Resolves a hostname on the session's network.
///
/// Every name the session looks up goes through it: DHT bootstrap nodes,
/// UDP and HTTP trackers, and web seeds. Embedders that route traffic
/// through their own network stack inject one so that lookups follow that
/// stack too.
pub trait Resolver: Send + Sync + 'static {
    /// Resolve `host` (a domain name, without port or brackets), every
    /// address found carrying `port`.
    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> BoxFuture<'a, io::Result<Resolved>>;
}

/// `raw` as a tracker's URL. A host that is a whole I2P destination,
/// `<base64>.i2p` or bare, is put as that destination's
/// `<base32 hash>.b32.i2p` name before it is parsed: a URL's host is case
/// folded, which corrupts base64, and a SOCKS5 name is at most 255 bytes
/// (RFC 1928), which a destination passes. The hash names the same
/// destination, on either router.
pub fn tracker_url(raw: &str) -> Result<url::Url, url::ParseError> {
    match destination_in(raw) {
        Some((start, host, destination)) => url::Url::parse(&format!(
            "{}{}{}",
            &raw[..start],
            weaver_tunnel::i2p::B32Host::b32_host(&destination.hash()),
            &raw[start + host.len()..]
        )),
        None => url::Url::parse(raw),
    }
}

/// The host `raw` names, as written, when it is a whole I2P destination,
/// which [`tracker_url`] reads by its hash; None for any other host. A
/// request to the URL is dialled at the hash and names this host in its
/// `Host` header, as libtorrent's `http_connection::get` names the host it
/// read from the URL (src/http_connection.cpp:195-197).
pub fn destination_host(raw: &str) -> Option<&str> {
    destination_in(raw).map(|(_, host, _)| host)
}

/// Where a redirect from `base`, whose host is named `host` as
/// [`destination_host`] gives it, to `location` points: read as
/// [`tracker_url`] reads a URL when `location` names its own host, and
/// joined to `base` otherwise. With it, the host the target names when that
/// is a whole I2P destination; a location on `base`'s host keeps `host`.
pub fn redirect_url(
    base: &url::Url,
    host: Option<&str>,
    location: &str,
) -> Result<(url::Url, Option<String>), url::ParseError> {
    let absolute = match location.strip_prefix("//") {
        Some(_) => Some(format!("{}:{location}", base.scheme())),
        None => url::Url::parse(location)
            .is_ok()
            .then(|| location.to_owned()),
    };
    match absolute {
        Some(absolute) => Ok((
            tracker_url(&absolute)?,
            destination_host(&absolute).map(str::to_owned),
        )),
        None => Ok((base.join(location)?, host.map(str::to_owned))),
    }
}

// Where in `raw` its host starts, the host as written (its port left out),
// and the destination it is, when the host, `<base64>.i2p` or bare, is a
// whole I2P destination.
fn destination_in(raw: &str) -> Option<(usize, &str, weaver_tunnel::i2p::Destination)> {
    let (scheme, rest) = raw.split_once("://")?;
    let authority = &rest[..rest.find(['/', '?', '#', '\\']).unwrap_or(rest.len())];
    let host_at = authority.rfind('@').map_or(0, |at| at + 1);
    let host = &authority[host_at..];
    let host = host.rsplit_once(':').map_or(host, |(host, _)| host);
    let named = host.trim_suffix('.');
    let bare = named
        .len()
        .checked_sub(4)
        .filter(|&at| named.is_char_boundary(at) && named[at..].eq_ignore_ascii_case(".i2p"))
        .map_or(named, |at| &named[..at]);
    if bare.len() < weaver_tunnel::i2p::FULL_DESTINATION {
        return None;
    }
    let destination = weaver_tunnel::i2p::Destination::from_base64(bare).ok()?;
    Some((scheme.len() + "://".len() + host_at, host, destination))
}

/// A name only I2P resolves ([`is_i2p_name`]), asked of a route with no
/// I2P: refused before any name is looked up or any address dialled, for a
/// tracker, a web seed or any other request. libtorrent fails an I2P URL
/// with `no_i2p_router` when the session has no SAM connection
/// (`http_connection::get`, src/http_connection.cpp:160-167 at v2.0.15),
/// apart from `no_i2p_endpoint` while the connection has no destination
/// yet (src/http_tracker_connection.cpp:160-166).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NoI2p;

impl std::fmt::Display for NoI2p {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the route has no I2P")
    }
}

impl std::error::Error for NoI2p {}

/// A request to a host off I2P on a route that reaches I2P alone. It is
/// refused before any client, name lookup or dial is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffI2p;

impl std::fmt::Display for OffI2p {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the route reaches I2P alone")
    }
}

impl std::error::Error for OffI2p {}

/// `host` looked up with `resolver`, every address found carrying `port`;
/// a name only I2P resolves ([`is_i2p_name`]) is refused and never reaches
/// a resolver, which would hand it to the host's DNS or a proxy's (libtorrent
/// 2.0 refuses an I2P URL on a UDP tracker rather than leak the name to the
/// regular resolver, src/udp_tracker_connection.cpp:98-108). Every name the
/// session looks up goes through here: trackers, DHT bootstrap nodes and
/// web seeds.
pub(crate) async fn look_up(
    resolver: &dyn Resolver,
    host: &str,
    port: u16,
) -> io::Result<Resolved> {
    if is_i2p_name(host) {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            NetFault::I2pName,
        ));
    }
    resolver.resolve(host, port).await
}

/// The resolver of a session given none: it looks no name up, so the
/// session reaches only what is named by its address.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoNames;

impl Resolver for NoNames {
    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> BoxFuture<'a, io::Result<Resolved>> {
        Box::pin(async move {
            let address = host.trim_start_matches('[').trim_end_matches(']');
            match address.parse::<IpAddr>() {
                Ok(ip) => Ok(Resolved::Addresses(vec![SocketAddr::new(ip, port)])),
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    NetFault::NoResolver {
                        host: host.to_owned(),
                    },
                )),
            }
        })
    }
}

/// How one torrent looks its names up and asks over HTTP: its trackers,
/// HTTP and UDP, announces and scrapes, and its web seeds. A torrent added
/// with none takes the session's resolver and clients. What the session
/// looks up for no torrent, its DHT's bootstrap nodes among them, stays on
/// the session's.
#[derive(Clone)]
pub struct TorrentNaming {
    pub resolver: Arc<dyn Resolver>,
    pub http_clients: Arc<dyn HttpClients>,
}

/// Where one HTTP request goes: the host its URL names, its port, and the
/// addresses the engine checked for that host, none when the network
/// resolves the name where it exits ([`Resolved::AtExit`]).
#[derive(Debug, Clone, Copy)]
pub struct HttpTarget<'a> {
    pub host: &'a str,
    pub port: u16,
    pub addrs: &'a [IpAddr],
}

/// What a session asks a client for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientUse {
    /// Metainfo, the block and allow lists, and web seeds. With no target
    /// the client resolves and follows redirects itself; held to a target
    /// it follows none. It keeps connections open between requests.
    Fetch,
    /// Tracker requests. The client keeps no connection open after a
    /// request, so each announce dials and closes as one from a client
    /// built for it alone does; `title_case` writes each word of a header
    /// name capitalised, as libtorrent writes them. [`ClientShape::apply`]
    /// stamps when each of its connections opened (see [`Opened`]), which
    /// starts the next part of the announce's time limit.
    Tracker { title_case: bool },
    /// A WebSocket upgrade has no HTTP entity to decompress. Give it a
    /// separate client cache entry so ordinary announces keep compression.
    TrackerUpgrade { title_case: bool },
    /// A port mapper's requests to the gateway on the local network: never
    /// through a proxy.
    Gateway,
}

/// The TLS identity an SSL torrent's announces present, and the CA they
/// trust beside the system roots.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ClientTls {
    /// The identity's certificate chain and private key, PEM.
    pub identity: Arc<[u8]>,
    /// The torrent's CA, DER.
    pub ca: Arc<[u8]>,
}

impl std::fmt::Debug for ClientTls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClientTls")
    }
}

/// A client's shape: what it is for, the TLS identity it presents, and the
/// torrent it carries requests for.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClientShape {
    pub used_for: ClientUse,
    pub tls: Option<ClientTls>,
    /// The info-hash of the one torrent whose requests the client carries,
    /// when it carries one torrent's alone: a web seed's. Clients for two
    /// torrents never share a connection.
    pub torrent: Option<crate::core::hash_id::Id20>,
}

impl ClientShape {
    /// A client for metainfo, lists and web seeds.
    pub const FETCH: Self = Self::of(ClientUse::Fetch);
    /// A client for the gateway a port mapper asks.
    pub const GATEWAY: Self = Self::of(ClientUse::Gateway);

    pub const fn of(used_for: ClientUse) -> Self {
        Self {
            used_for,
            tls: None,
            torrent: None,
        }
    }

    /// This shape, for the requests of the torrent `info_hash` alone.
    pub fn for_torrent(self, info_hash: crate::core::hash_id::Id20) -> Self {
        Self {
            torrent: Some(info_hash),
            ..self
        }
    }

    /// `builder` given this shape, for the embedder to build the client
    /// it hands back from.
    pub fn apply(&self, builder: reqwest::ClientBuilder) -> anyhow::Result<reqwest::ClientBuilder> {
        let builder = match self.used_for {
            ClientUse::Fetch | ClientUse::Gateway => builder,
            ClientUse::Tracker { title_case } | ClientUse::TrackerUpgrade { title_case } => {
                let builder = builder.pool_max_idle_per_host(0);
                let builder = match self.used_for {
                    ClientUse::Tracker { .. } => builder.connector_layer(StampsOpened),
                    ClientUse::TrackerUpgrade { .. } => builder
                        .http1_only()
                        .no_gzip()
                        .no_brotli()
                        .no_deflate()
                        .no_zstd(),
                    ClientUse::Fetch | ClientUse::Gateway => builder,
                };
                if title_case {
                    builder.http1_title_case_headers()
                } else {
                    builder
                }
            }
        };
        Ok(match &self.tls {
            None => builder,
            Some(tls) => builder
                .identity(reqwest::Identity::from_pem(&tls.identity)?)
                .add_root_certificate(reqwest::Certificate::from_der(&tls.ca)?),
        })
    }
}

tokio::task_local! {
    /// Where the connection the request being sent in this task opens is
    /// stamped.
    static OPENING: Opened;
}

/// `send`, with the connection it opens stamped in `opened`, by the
/// connector of a client of [`ClientUse::Tracker`]. A tracker's client is
/// shared by every request to its target, so the slot is the request's, not
/// the client's: it is handed to the connector through the task the request
/// is sent in.
pub(crate) async fn stamped_in<F: Future>(opened: &Opened, send: F) -> F::Output {
    OPENING.scope(opened.clone(), send).await
}

/// The layer a tracker client's connector carries. It stamps when each
/// connection is opened in the [`Opened`] of the request that asked for it,
/// and changes nothing else: what it dials, and how, is the connector's.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StampsOpened;

impl<S> tower_layer::Layer<S> for StampsOpened {
    type Service = Stamping<S>;

    fn layer(&self, inner: S) -> Stamping<S> {
        Stamping(inner)
    }
}

/// A connector whose connections are stamped as opened.
#[derive(Clone, Debug)]
pub(crate) struct Stamping<S>(S);

impl<S, R> tower_service::Service<R> for Stamping<S>
where
    S: tower_service::Service<R>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<S::Response, S::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.0.poll_ready(cx)
    }

    fn call(&mut self, to: R) -> Self::Future {
        let opening = OPENING.try_with(Opened::clone).ok();
        let connecting = self.0.call(to);
        Box::pin(async move {
            let connection = connecting.await?;
            if let Some(opening) = opening {
                opening.stamp();
            }
            Ok(connection)
        })
    }
}

/// The session's HTTP clients, and the socket its port mapper asks the
/// gateway over. The embedder builds each: the session never does.
pub trait HttpClients: Send + Sync + 'static {
    /// The client of `shape` for `target`, finished. With no target, one
    /// that resolves names and follows redirects itself: metainfo, the
    /// block and allow lists. With a target, one that reaches
    /// `target.host` at `target.addrs` and nowhere else, and follows no
    /// redirect; through a proxy that is handed the name, the proxy
    /// reaches it. The embedder builds one for each target and shape, and
    /// hands that one back each time it is asked again.
    fn client(
        &self,
        target: Option<HttpTarget<'_>>,
        shape: &ClientShape,
    ) -> anyhow::Result<reqwest::Client>;

    /// The I2P leg these clients' route exits on, when it exits on one. A
    /// request to an `.i2p` host goes to it, on a stream it opens, and is
    /// never handed to a client; a route that exits on I2P reaches no
    /// other host.
    /// Every set of clients says, so none that wraps another drops it.
    fn i2p(&self) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>>;

    /// Where a request from these clients to `to` leaves. Clients that do
    /// not say are a proxy's: the proxy picks how it reaches `to`.
    fn egress(&self, _to: SocketAddr) -> Egress {
        Egress::Proxied
    }

    /// The IPv6 addresses these clients' route may send from, as the routing
    /// layer lists them; none through a proxy, which says nothing of where
    /// it exits. Clients that do not list them name the one public IPv6
    /// traffic leaves from, as [`Self::egress`] says.
    fn ipv6_sources(&self) -> Option<io::Result<Ipv6Sources>> {
        sources_of(self.egress(PUBLIC_PROBE_V6))
    }

    /// A datagram socket bound at `local`, the address a port mapper asks
    /// the gateway from, on the network the gateway is reached on.
    fn gateway_socket<'a>(
        &'a self,
        local: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async move {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                NetFault::NoGatewaySocket { local },
            ))
        })
    }

    /// The socket a UPnP search goes out on: bound at `from`, an address of
    /// the interface the gateway is on, its multicast sent out of that
    /// interface. By default a host socket; an embedder whose sockets keep
    /// to a route gives one bound as its own are.
    fn ssdp_socket<'a>(
        &'a self,
        from: std::net::Ipv4Addr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(async move {
            Ok(Arc::new(crate::upnp::host_ssdp_socket(from)?) as Arc<dyn DatagramSocket>)
        })
    }
}

/// The clients of a session given none: it makes no HTTP request, so it
/// fetches nothing by URL and announces to no HTTP tracker. Where its
/// traffic leaves, and the socket its port mapper asks the gateway from,
/// are its sockets' to say.
#[derive(Clone)]
pub struct NoClients {
    sockets: Arc<dyn crate::network::SocketFactory>,
}

impl NoClients {
    /// The clients of a session whose sockets come from `sockets`.
    pub fn over(sockets: Arc<dyn crate::network::SocketFactory>) -> Self {
        Self { sockets }
    }
}

impl std::fmt::Debug for NoClients {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NoClients").finish_non_exhaustive()
    }
}

impl HttpClients for NoClients {
    fn i2p(&self) -> Option<std::sync::Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }

    fn client(
        &self,
        _target: Option<HttpTarget<'_>>,
        _shape: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        anyhow::bail!(NetFault::NoHttpClients)
    }

    fn egress(&self, to: SocketAddr) -> Egress {
        match self.sockets.source_toward(to) {
            Some(Ok(ip)) => Egress::From(ip),
            Some(Err(error)) => {
                tracing::debug!(%to, %error, "the sockets have no route toward the address");
                Egress::NoRoute
            }
            None => Egress::Proxied,
        }
    }

    fn ipv6_sources(&self) -> Option<io::Result<Ipv6Sources>> {
        self.sockets.ipv6_sources()
    }

    fn gateway_socket<'a>(
        &'a self,
        local: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.sockets.gateway_socket(local)
    }
}

pub use weaver_tunnel::egress::{Ipv6Source, Ipv6Sources};

/// The IPv6 documentation address no host answers at: where traffic toward
/// it leaves from names the route toward the internet. Nothing is sent.
pub(crate) const PUBLIC_PROBE_V6: SocketAddr = SocketAddr::new(
    IpAddr::V6(std::net::Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
    9,
);

/// The IPv6 sources of a route that names only `egress`, where public IPv6
/// traffic leaves from: that one address, on the interface of the internet
/// route; none through a proxy.
pub(crate) fn sources_of(egress: Egress) -> Option<io::Result<Ipv6Sources>> {
    match egress {
        Egress::Proxied => None,
        Egress::From(IpAddr::V6(ip)) => Some(Ok(Ipv6Sources {
            addresses: vec![Ipv6Source {
                ip,
                loopback_interface: ip.is_loopback(),
                point_to_point: false,
                internet_route: true,
            }],
            any_internet_route: true,
        })),
        Egress::From(IpAddr::V4(_)) | Egress::NoRoute => Some(Ok(Ipv6Sources::default())),
    }
}

/// Where a request to an address leaves, as libtorrent asks of each listen
/// socket before it announces from it (`listen_socket_t::can_route`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Egress {
    /// A proxy dials the address, from wherever it exits.
    Proxied,
    /// The host dials it, from this local address.
    From(IpAddr),
    /// The host has no route to it.
    NoRoute,
}

/// What the session's network refused, or was not given.
#[derive(Debug, thiserror::Error)]
pub(crate) enum NetFault {
    #[error("an I2P name is looked up on I2P alone")]
    I2pName,
    #[error("the session was given no HTTP clients")]
    NoHttpClients,
    #[error("{host}: the session was given no resolver")]
    NoResolver { host: String },
    #[error("no socket to ask the gateway from {local}")]
    NoGatewaySocket { local: SocketAddr },
}

#[cfg(test)]
mod tests {
    use super::{NamedBy, is_local_name};

    #[test]
    fn plainly_local_names_are_local() {
        for local in [
            "localhost",
            "LOCALHOST.",
            "a.localhost",
            "nas",
            "NAS",
            "nas.",
            "nas.lan",
            "NAS.LAN.",
            "printer.local.",
            "router.home.arpa",
            "home.arpa",
            "db.corp.internal",
        ] {
            assert!(is_local_name(local), "{local}");
            assert!(!NamedBy::Torrent.may_ask_by_name(local), "{local}");
            assert!(NamedBy::Operator.may_ask_by_name(local), "{local}");
        }
    }

    #[test]
    fn public_looking_names_are_not_local() {
        for public in [
            "tracker.example.org",
            "tracker.example.org.",
            "seed.test",
            "planlan.org",
            "xlocal.net",
            "localhost.example.com",
            "internal.example.com",
            "myhome.arpa",
        ] {
            assert!(!is_local_name(public), "{public}");
            assert!(NamedBy::Torrent.may_ask_by_name(public), "{public}");
        }
    }
}

#[cfg(test)]
mod i2p_name_tests {
    use super::{BoxFuture, Resolved, Resolver, is_i2p_name, look_up};
    use std::sync::atomic::{AtomicUsize, Ordering};

    // Counts the names it is asked, and finds each at one address.
    #[derive(Default)]
    struct Counting(AtomicUsize);

    impl Resolver for Counting {
        fn resolve<'a>(
            &'a self,
            _host: &'a str,
            port: u16,
        ) -> BoxFuture<'a, std::io::Result<Resolved>> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move { Ok(Resolved::Addresses(vec![([192, 0, 2, 1], port).into()])) })
        }
    }

    #[test]
    fn i2p_names_are_told_apart() {
        for i2p in [
            "i2p",
            "tracker.i2p",
            "TRACKER.I2P",
            "tracker.i2p.",
            "a.b.I2p",
        ] {
            assert!(is_i2p_name(i2p), "{i2p}");
        }
        for not in [
            "i2p.example.org",
            "tracker.i2pp",
            "tracker.xi2p",
            "example.org",
            "",
        ] {
            assert!(!is_i2p_name(not), "{not}");
        }
    }

    #[tokio::test]
    async fn an_i2p_name_never_reaches_a_resolver() {
        let resolver = Counting::default();
        for i2p in ["tracker.i2p", "TRACKER.I2P."] {
            let refused = look_up(&resolver, i2p, 6969).await.unwrap_err();
            assert_eq!(refused.kind(), std::io::ErrorKind::Unsupported);
        }
        assert_eq!(resolver.0.load(Ordering::Relaxed), 0);
        assert!(
            look_up(&resolver, "tracker.example.org", 6969)
                .await
                .is_ok()
        );
        assert_eq!(resolver.0.load(Ordering::Relaxed), 1);
    }
}

#[cfg(test)]
mod local_trackers_env_tests {
    use super::local_trackers_of_env_value;
    use std::ffi::OsStr;

    #[test]
    fn only_the_value_1_turns_local_trackers_on() {
        assert!(local_trackers_of_env_value(Some(OsStr::new("1"))));
        assert!(!local_trackers_of_env_value(None));
        for off in ["", "0", "true", "yes", "on", " 1", "1 ", "11"] {
            assert!(
                !local_trackers_of_env_value(Some(OsStr::new(off))),
                "{off:?}"
            );
        }
    }
}

#[cfg(all(test, feature = "e2e-local-trackers"))]
mod e2e_local_tracker_tests {
    use super::NamedBy;
    use std::net::IpAddr;

    #[test]
    fn an_e2e_build_announces_to_a_torrents_tracker_at_any_address() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        for any in [
            "127.0.0.1",
            "::1",
            "::ffff:127.0.0.1",
            "10.89.2.7",
            "172.16.0.1",
            "192.168.127.254",
            "fd00::1",
            "169.254.1.1",
            "fe80::1",
            "100.64.0.1",
            "8.8.8.8",
        ] {
            assert!(NamedBy::Torrent.may_announce_to(ip(any)), "{any}");
        }
        // Web seeds keep the public-only rule.
        for local in ["127.0.0.1", "10.89.2.7", "fd00::1", "169.254.1.1"] {
            assert!(!NamedBy::Torrent.may_ask(ip(local)), "{local}");
        }
    }
}
