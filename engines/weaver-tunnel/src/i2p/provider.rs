// An I2P leg: a client of an I2P router's SAM v3.1 bridge, after
// libtorrent's `i2p_connection` (include/libtorrent/i2p_stream.hpp) and the
// way its session opens it (src/session_impl.cpp, `update_i2p_bridge`,
// `on_i2p_open`, `open_new_incoming_i2p_connection`, `on_i2p_accept`).
//
// One control connection holds the session. Streams each take a bridge
// connection of their own. Every bridge connection, the control one
// included, is opened through the transport the leg is given: the hop
// beneath it or the direct egress. The leg opens no socket itself and hands
// no name to any resolver; `.i2p` names are looked up at the router.
use std::{
    collections::{HashMap, VecDeque},
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex as SyncMutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use tokio::{
    io::AsyncBufReadExt,
    sync::{Mutex, mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Duration, Instant},
};

use super::{
    I2pSessionOptions,
    codec::{Destination, DestinationHash, random_bytes, strip_suffix_ignore_case},
    sam::{self, Connection, SamError},
};
use crate::{
    TunnelError, TunnelProvider, TunnelStream,
    bridge::ConnectionOutcome,
    endpoint::{DatagramSocket, EndpointTransport},
    pipe::{
        DialPath, Dialed, DialedStream, Inbound, InboundListener, PeerIdentity, PortForwarding,
    },
};

/// Names held by a leg's lookup cache. A name past this pushes out the
/// oldest.
pub const NAME_CACHE: usize = 1024;

/// The longest `.i2p` name looked up.
pub const MAX_NAME: usize = 255;

/// A host of this many characters or more is a whole destination in I2P
/// base64, reached as it is; a shorter one is a name, looked up at the
/// router first. 516 is the base64 of the smallest destination (387
/// bytes), the length libtorrent's `http_connection` and `torrent` test.
pub const FULL_DESTINATION: usize = 516;

// Lookups waiting their turn on the control connection.
const LOOKUP_QUEUE: usize = 64;

/// The wait before a session is asked for again after one failed to come
/// up. It doubles with each failure in a row, to ten times this, and starts
/// over once a session is up.
pub const SESSION_RETRY_FIRST: Duration = Duration::from_secs(5);

/// The session a leg holds: its destination, and which of the leg's
/// sessions it is. Each new session has a new destination and a higher
/// generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalSession {
    pub generation: u64,
    pub destination: Destination,
}

/// Where an I2P router's SAM bridge listens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SamBridge {
    pub host: String,
    pub port: u16,
}

/// An I2P leg. Cloning it gives another handle to the same session.
#[derive(Clone)]
pub struct I2pTunnelProvider {
    shared: Arc<Shared>,
}

struct Shared {
    bridge: SamBridge,
    options: I2pSessionOptions,
    transport: Arc<dyn EndpointTransport>,
    current: SyncMutex<Option<Arc<Session>>>,
    // Held while a session is brought up, so only one is; holds when the
    // next attempt may be made after one failed.
    establishing: Mutex<Backoff>,
    names: SyncMutex<NameCache>,
    // The destination of the session up, `None` while none is.
    published: watch::Sender<Option<LocalSession>>,
    generations: AtomicU64,
    shut: AtomicBool,
}

#[derive(Default)]
struct Backoff {
    failures: u32,
    retry_at: Option<Instant>,
}

struct Session {
    generation: u64,
    id: String,
    me: Destination,
    lookups: mpsc::Sender<Lookup>,
    // Closed when the control connection ends.
    gone: watch::Receiver<()>,
    control: tokio::task::AbortHandle,
}

impl Session {
    fn is_gone(&self) -> bool {
        self.gone.has_changed().is_err()
    }
    // Until the control connection ends.
    async fn closed(&self) {
        let mut gone = self.gone.clone();
        while gone.changed().await.is_ok() {}
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.control.abort();
    }
}

struct Lookup {
    name: String,
    reply: oneshot::Sender<Result<Destination, SamError>>,
}

// Names to destinations, oldest out first. Only answers are held: a failed
// lookup is never cached.
#[derive(Default)]
struct NameCache {
    map: HashMap<String, Destination>,
    order: VecDeque<String>,
}

impl NameCache {
    fn get(&self, name: &str) -> Option<Destination> {
        self.map.get(name).cloned()
    }
    fn insert(&mut self, name: String, destination: Destination) {
        if self.map.insert(name.clone(), destination).is_some() {
            return;
        }
        self.order.push_back(name);
        while self.order.len() > NAME_CACHE {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            }
        }
    }
}

fn lock<T>(mutex: &SyncMutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// `host` as the name looked up at the router: lowercase, ending in `.i2p`,
// letters, digits, `-` and `.` only. Anything else is refused before a byte
// is sent, so nothing but an I2P name ever leaves through this leg.
fn checked_name(host: &str, port: u16) -> Result<String, TunnelError> {
    let refused = |detail: &str| TunnelError::Dial {
        host: host.into(),
        port,
        detail: detail.into(),
    };
    let Some(label) = strip_suffix_ignore_case(host, ".i2p") else {
        return Err(refused("only .i2p names are reached through I2P"));
    };
    if label.is_empty() || host.len() > MAX_NAME {
        return Err(refused("not an I2P name"));
    }
    if !host
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.')
    {
        return Err(refused("not an I2P name"));
    }
    Ok(host.to_ascii_lowercase())
}

// What a dial reaches.
enum Target {
    Destination(Destination),
    Name(String),
}

// A whole destination, bare or with `.i2p` after it, is reached as it is;
// anything shorter must be a checked name. Nothing else is dialled.
fn target(host: &str, port: u16) -> Result<Target, TunnelError> {
    let bare = strip_suffix_ignore_case(host, ".i2p").unwrap_or(host);
    if bare.len() < FULL_DESTINATION {
        return checked_name(host, port).map(Target::Name);
    }
    let refused = |detail: String| TunnelError::Dial {
        host: host.into(),
        port,
        detail,
    };
    if bare.len() > sam::MAX_COMMAND {
        return Err(refused("not an I2P destination".into()));
    }
    Destination::from_base64(bare)
        .map(Target::Destination)
        .map_err(|error| refused(error.to_string()))
}

impl I2pTunnelProvider {
    /// A leg that reaches `bridge` through `transport`: the hop beneath it,
    /// or the direct egress. Nothing is opened until `prepare`.
    pub fn new(
        bridge: SamBridge,
        options: I2pSessionOptions,
        transport: Arc<dyn EndpointTransport>,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                bridge,
                options,
                transport,
                current: SyncMutex::new(None),
                establishing: Mutex::new(Backoff::default()),
                names: SyncMutex::new(NameCache::default()),
                published: watch::Sender::new(None),
                generations: AtomicU64::new(0),
                shut: AtomicBool::new(false),
            }),
        }
    }

    /// The session's own destination, while it is up.
    pub fn local_destination(&self) -> Option<Destination> {
        self.shared.live().ok().map(|session| session.me.clone())
    }

    /// The hash of the session's own destination, while it is up.
    pub fn local_hash(&self) -> Option<DestinationHash> {
        self.local_destination().map(|me| me.hash())
    }

    /// The session as it changes: a new one, with a new destination, each
    /// time a session comes up, and `None` when it ends. What is announced
    /// for the leg follows this.
    pub fn destination_changes(&self) -> watch::Receiver<Option<LocalSession>> {
        self.shared.published.subscribe()
    }

    /// Until the session up now ends; at once when none is up. A caller
    /// that keeps the leg up prepares it again after this.
    pub async fn session_ended(&self) {
        if let Ok(session) = self.shared.live() {
            session.closed().await;
        }
    }

    /// Looks `host`, a `.i2p` or `.b32.i2p` name, up at the router. Answers
    /// are cached; failures are not.
    pub async fn lookup(&self, host: &str) -> Result<Destination, TunnelError> {
        self.shared.lookup(&checked_name(host, 0)?, 0).await
    }

    /// Opens a stream to `destination`.
    pub async fn connect(
        &self,
        destination: &Destination,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.shared.connect(destination).await
    }
}

impl Shared {
    fn describe(&self) -> String {
        format!(
            "I2P SAM bridge {}",
            crate::fault::authority(&self.bridge.host, self.bridge.port)
        )
    }

    // A failure of the bridge itself, or of the session on it.
    fn bridge_error(&self, error: SamError) -> TunnelError {
        TunnelError::Engine(format!("{}: {error}", self.describe()))
    }

    // A failure to reach `host` through a working bridge: the destination's,
    // when the bridge says the peer or name could not be reached.
    fn stream_error(&self, host: &str, port: u16, error: SamError) -> TunnelError {
        if error.is_unreachable() {
            TunnelError::Dial {
                host: host.into(),
                port,
                detail: error.to_string(),
            }
        } else {
            self.bridge_error(error)
        }
    }

    fn not_up(&self) -> TunnelError {
        TunnelError::Engine(format!("{}: the I2P session is not up", self.describe()))
    }

    // The session, while its control connection lives. Fails closed: with
    // none, nothing is dialled, accepted or looked up until `prepare`.
    fn live(&self) -> Result<Arc<Session>, TunnelError> {
        let mut current = lock(&self.current);
        match current.as_ref() {
            Some(session) if !session.is_gone() => Ok(session.clone()),
            Some(_) => {
                *current = None;
                Err(self.not_up())
            }
            None => Err(self.not_up()),
        }
    }

    // A bridge connection past its HELLO.
    async fn open(&self) -> Result<Connection, TunnelError> {
        let opened = self
            .transport
            .connect(&self.bridge.host, self.bridge.port)
            .await?;
        let mut conn = sam::connection(opened.stream);
        sam::exchange(&mut conn, sam::HELLO, ("HELLO", "REPLY"))
            .await
            .map_err(|error| self.bridge_error(error))?;
        Ok(conn)
    }

    async fn prepare(self: &Arc<Self>) -> Result<(), TunnelError> {
        let mut backoff = self.establishing.lock().await;
        if self.shut.load(Ordering::Acquire) {
            return Err(TunnelError::Engine(format!(
                "{}: the I2P session was shut down",
                self.describe()
            )));
        }
        if self.live().is_ok() {
            return Ok(());
        }
        // A session that failed to come up is not asked for again until its
        // cooldown has passed; until then prepare fails at once, unsent.
        if let Some(at) = backoff.retry_at
            && Instant::now() < at
        {
            return Err(TunnelError::Engine(format!(
                "{}: the I2P session failed to come up; the next attempt is in {}s",
                self.describe(),
                at.saturating_duration_since(Instant::now()).as_secs()
            )));
        }
        match self.establish().await {
            // Shut down while it came up: it goes with the leg.
            Ok(_) if self.shut.load(Ordering::Acquire) => Err(TunnelError::Engine(format!(
                "{}: the I2P session was shut down",
                self.describe()
            ))),
            Ok(session) => {
                *backoff = Backoff::default();
                tracing::info!(
                    bridge = %self.describe(),
                    destination = ?session.me.hash(),
                    "I2P session up"
                );
                let up = LocalSession {
                    generation: session.generation,
                    destination: session.me.clone(),
                };
                *lock(&self.current) = Some(session);
                self.published.send_replace(Some(up));
                Ok(())
            }
            Err(error) => {
                backoff.failures = backoff.failures.saturating_add(1);
                backoff.retry_at = Some(
                    Instant::now()
                        + crate::pipe::cooldown_from(SESSION_RETRY_FIRST, backoff.failures),
                );
                tracing::debug!(bridge = %self.describe(), %error, "I2P session did not come up");
                Err(error)
            }
        }
    }

    // HELLO, SESSION CREATE, then NAMING LOOKUP NAME=ME for the session's
    // own destination, all on the control connection, as libtorrent's
    // `i2p_connection::open` and `on_sam_connect` do.
    //
    // A failure drops the connection, which closes it: a bridge that
    // refused a command and kept its end open holds nothing of the leg.
    async fn establish(&self) -> Result<Arc<Session>, TunnelError> {
        let generation = self.generations.fetch_add(1, Ordering::AcqRel) + 1;
        let mut conn = self.open().await?;
        // libtorrent's session id: 20 random bytes in hex.
        let id: String = random_bytes::<20>()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        // The reply's DESTINATION is the session's private keys. It is not
        // read, kept or logged; the public destination is asked for next.
        sam::exchange(
            &mut conn,
            &sam::session_create(&id, &self.options),
            ("SESSION", "STATUS"),
        )
        .await
        .map_err(|error| self.bridge_error(error))?;
        let me = lookup_on(&mut conn, "ME")
            .await
            .map_err(|error| self.bridge_error(error))?;
        let (alive, gone) = watch::channel(());
        let (lookups, requests) = mpsc::channel(LOOKUP_QUEUE);
        let ended = Ended {
            published: self.published.clone(),
            generation,
            me: me.hash(),
        };
        let control =
            tokio::spawn(control(conn, requests, alive, ended, self.describe())).abort_handle();
        Ok(Arc::new(Session {
            generation,
            id,
            me,
            lookups,
            gone,
            control,
        }))
    }

    // Ends the session: the control connection closes, and with it the
    // session at the router and every stream and accept it held.
    fn close(&self) {
        if let Some(session) = lock(&self.current).take() {
            session.control.abort();
            unpublish(&self.published, session.generation);
        }
    }

    async fn lookup(&self, name: &str, port: u16) -> Result<Destination, TunnelError> {
        if let Some(destination) = lock(&self.names).get(name) {
            return Ok(destination);
        }
        let session = self.live()?;
        let (reply, answer) = oneshot::channel();
        let request = Lookup {
            name: name.to_owned(),
            reply,
        };
        session
            .lookups
            .send(request)
            .await
            .map_err(|_| self.not_up())?;
        let destination = answer
            .await
            .map_err(|_| self.not_up())?
            .map_err(|error| self.stream_error(name, port, error))?;
        // A `.b32.i2p` name is the hash of its destination: an answer that
        // does not hash to it is not that destination.
        if let Some(expected) = DestinationHash::from_b32_host(name)
            && destination.hash() != expected
        {
            return Err(self.bridge_error(SamError::Malformed));
        }
        lock(&self.names).insert(name.to_owned(), destination.clone());
        Ok(destination)
    }

    // STREAM CONNECT on a bridge connection of its own; after the OK the
    // connection is the stream.
    async fn connect(
        &self,
        destination: &Destination,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let session = self.live()?;
        let host = destination.hash().b32_host();
        // A command past the cap is refused before a connection is opened.
        let command = sam::stream_connect(&session.id, destination);
        if command.len() > sam::MAX_COMMAND {
            return Err(TunnelError::Dial {
                host,
                port: 0,
                detail: SamError::CommandTooLong.to_string(),
            });
        }
        let opened = async {
            let mut conn = self.open().await?;
            sam::exchange(&mut conn, &command, ("STREAM", "STATUS"))
                .await
                .map_err(|error| self.stream_error(&host, 0, error))?;
            Ok::<_, TunnelError>(conn)
        };
        tokio::select! {
            opened = opened => Ok(Box::new(opened?)),
            () = session.closed() => Err(self.not_up()),
        }
    }

    // STREAM ACCEPT on a bridge connection of its own, then the wait for a
    // peer, whose destination arrives as one line before its bytes.
    async fn accept(&self) -> Result<(Box<dyn TunnelStream>, Destination), AcceptFailure> {
        let session = self.live().map_err(AcceptFailure::Session)?;
        let waited = async {
            let mut conn = self.open().await.map_err(AcceptFailure::Session)?;
            let bridge = |error| AcceptFailure::Session(self.bridge_error(error));
            sam::exchange(
                &mut conn,
                &sam::stream_accept(&session.id),
                ("STREAM", "STATUS"),
            )
            .await
            .map_err(bridge)?;
            let line = sam::read_line(&mut conn).await.map_err(bridge)?;
            let peer = sam::accepted_peer(&line).map_err(AcceptFailure::Peer)?;
            Ok((Box::new(conn) as Box<dyn TunnelStream>, peer))
        };
        tokio::select! {
            accepted = waited => accepted,
            () = session.closed() => Err(AcceptFailure::Session(self.not_up())),
        }
    }
}

enum AcceptFailure {
    // The session or the bridge failed: no accept can wait.
    Session(TunnelError),
    // The bridge named a peer that is not a destination. That one
    // connection is dropped, as libtorrent's `on_i2p_accept` rejects it.
    Peer(SamError),
}

async fn lookup_on(conn: &mut Connection, name: &str) -> Result<Destination, SamError> {
    let reply = sam::exchange(conn, &sam::naming_lookup(name), ("NAMING", "REPLY")).await?;
    match reply.value() {
        Some(value) if !value.is_empty() => Ok(Destination::from_base64(value)?),
        _ => Err(SamError::Malformed),
    }
}

// Takes session `generation` down from what is published. A later
// session's stays: a late end of an old session never touches it.
fn unpublish(published: &watch::Sender<Option<LocalSession>>, generation: u64) {
    published.send_if_modified(|published| {
        let mine = published
            .as_ref()
            .is_some_and(|up| up.generation == generation);
        if mine {
            *published = None;
        }
        mine
    });
}

// Unpublishes its session when the control connection ends, however it
// ends.
struct Ended {
    published: watch::Sender<Option<LocalSession>>,
    generation: u64,
    me: DestinationHash,
}

impl Drop for Ended {
    fn drop(&mut self) {
        unpublish(&self.published, self.generation);
    }
}

// The control connection: it answers lookups one at a time, as libtorrent
// queues them on its SAM socket, and the session lives while it does.
// Between lookups the bridge has nothing to say, so an end, an error or an
// unasked line all end the session. A lookup the bridge refuses leaves it
// in step; any other failure ends it.
async fn control(
    mut conn: Connection,
    mut requests: mpsc::Receiver<Lookup>,
    _alive: watch::Sender<()>,
    ended: Ended,
    bridge: String,
) {
    let me = ended.me;
    loop {
        tokio::select! {
            request = requests.recv() => {
                let Some(Lookup { name, reply }) = request else {
                    return;
                };
                let answer = lookup_on(&mut conn, &name).await;
                let broken = matches!(&answer, Err(error) if !error.is_refusal());
                let _ = reply.send(answer);
                if broken {
                    tracing::info!(%bridge, destination = ?me, "I2P session ended: a lookup broke its control connection");
                    return;
                }
            }
            _ = conn.fill_buf() => {
                tracing::info!(%bridge, destination = ?me, "I2P session ended: its control connection closed");
                return;
            }
        }
    }
}

#[async_trait::async_trait]
impl TunnelProvider for I2pTunnelProvider {
    async fn prepare(&self) -> Result<(), TunnelError> {
        self.shared.prepare().await
    }
    // An idle leg lets its session go; the next prepare brings up another,
    // under a new destination.
    async fn retire(&self) {
        self.shared.close();
    }
    async fn shutdown(&self) {
        self.shared.shut.store(true, Ordering::Release);
        self.shared.close();
    }
    // `host` is a whole destination in base64 (with or without `.i2p`
    // after it), reached as it is, or a `.i2p` or `.b32.i2p` name, looked up
    // at the router, never by a resolver, as libtorrent's `torrent` and
    // `http_connection` tell the two apart. SAM 3.1 streams carry no port, so `port`
    // is not sent, as libtorrent's `i2p_stream::async_connect` ignores its
    // endpoint.
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let destination = match target(host, port)? {
            Target::Destination(destination) => destination,
            Target::Name(name) => self.shared.lookup(&name, port).await?,
        };
        self.shared.connect(&destination).await
    }
    fn describe(&self) -> String {
        self.shared.describe()
    }
}

#[async_trait::async_trait]
impl Inbound for I2pTunnelProvider {
    // Peers reach the session's destination, not a port: `port` and
    // `forwarded` do not apply.
    async fn listen(
        &self,
        _port: u16,
        _forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError> {
        self.shared.live()?;
        let listener = I2pListener {
            shared: self.shared.clone(),
            pending: Mutex::new(None),
        };
        // One accept waits from the start.
        *listener.pending.lock().await = Some(listener.spawn_accept());
        Ok(Box::new(listener))
    }
    fn forwarding(&self) -> PortForwarding {
        PortForwarding::None
    }
    async fn bind_datagrams(&self, _port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        Err(TunnelError::Configuration(
            "an I2P leg carries no datagrams".into(),
        ))
    }
}

type Accepting = JoinHandle<Result<(Box<dyn TunnelStream>, Destination), AcceptFailure>>;

// Keeps one STREAM ACCEPT waiting at the bridge, and opens the next as soon
// as one is taken, as libtorrent's `on_i2p_accept` does.
struct I2pListener {
    shared: Arc<Shared>,
    pending: Mutex<Option<Accepting>>,
}

impl I2pListener {
    fn spawn_accept(&self) -> Accepting {
        let shared = self.shared.clone();
        tokio::spawn(async move { shared.accept().await })
    }
}

impl Drop for I2pListener {
    fn drop(&mut self) {
        if let Some(pending) = self.pending.get_mut().take() {
            pending.abort();
        }
    }
}

#[async_trait::async_trait]
impl InboundListener for I2pListener {
    // An I2P peer reaches a destination, not an address: there is none.
    fn local_addr(&self) -> SocketAddr {
        SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
    }
    async fn accept(&self) -> Result<Dialed, TunnelError> {
        self.accept_identified().await.map(|(dialed, _)| dialed)
    }
    async fn accept_identified(&self) -> Result<(Dialed, Option<PeerIdentity>), TunnelError> {
        let mut pending = self.pending.lock().await;
        loop {
            // Awaited in place, so an accept cancelled here leaves the
            // waiting one for the next call.
            let waiting = pending.get_or_insert_with(|| self.spawn_accept());
            let accepted = match waiting.await {
                Ok(accepted) => accepted,
                Err(error) => Err(AcceptFailure::Session(TunnelError::Engine(
                    error.to_string(),
                ))),
            };
            *pending = None;
            match accepted {
                Ok((stream, peer)) => {
                    *pending = Some(self.spawn_accept());
                    let dialed = Dialed {
                        stream: DialedStream::Tunnel(stream),
                        outcome: Arc::new(ConnectionOutcome::default()),
                        path: DialPath::default(),
                        peer: None,
                        source: None,
                        setup: None,
                    };
                    return Ok((dialed, Some(PeerIdentity::I2p(peer.hash()))));
                }
                Err(AcceptFailure::Peer(error)) => {
                    tracing::debug!(%error, "I2P accept dropped a peer");
                }
                // Nothing waits while the session is down: the next call
                // opens an accept on whatever session is up by then.
                Err(AcceptFailure::Session(error)) => return Err(error),
            }
        }
    }
}
