// An I2P leg: a client of an I2P router's SAM v3.1 bridge, after
// libtorrent's `i2p_connection` (include/libtorrent/i2p_stream.hpp) and the
// way its session opens it (src/session_impl.cpp, `update_i2p_bridge`,
// `on_i2p_open`, `open_new_incoming_i2p_connection`, `on_i2p_accept`).
//
// One control connection holds the session. Streams each take a bridge
// connection of their own. Every bridge connection, the control one
// included, is opened through the transport the leg is given: the hop
// beneath it or the direct egress. The leg opens no socket itself and hands
// no name to any resolver: an `.i2p` name goes to the router, which
// resolves it.
use std::{
    net::{Ipv4Addr, SocketAddr},
    pin::Pin,
    sync::{
        Arc, Mutex as SyncMutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, ReadBuf},
    sync::{Mutex, mpsc, oneshot, watch},
    task::{AbortHandle, JoinHandle},
    time::{Duration, Instant},
};

use super::{
    I2pSessionOptions,
    codec::{DestHash, Destination, strip_suffix_ignore_case},
    sam::{self, Connection, SamError},
};
use crate::i2p::B32Host;
use crate::{
    ReadMark, TunnelError, TunnelProvider, TunnelStream,
    bridge::ConnectionOutcome,
    endpoint::{DatagramSocket, EndpointTransport},
    pipe::{
        DialError, DialPath, Dialed, DialedStream, Inbound, InboundListener, PeerIdentity,
        PortForwarding,
    },
};
use weaver_i2p_proto::session::{Fault, Lost, RouterFault};

/// The longest `.i2p` name dialled or looked up.
pub const MAX_NAME: usize = 255;

/// A host of this many characters or more is a whole destination in I2P
/// base64, sent as it is; a shorter one is a name the router resolves. 516
/// is the base64 of the smallest destination (387 bytes), the length
/// libtorrent's `http_connection` and `torrent` test.
pub const FULL_DESTINATION: usize = 516;

// Lookups waiting their turn on the control connection.
const LOOKUP_QUEUE: usize = 64;

// What an I2P leg's failures say of the bridge and the session, which
// `fault::classify` reads back.
pub(crate) const BRIDGE_UNREACHABLE: &str = "the SAM bridge could not be reached";
pub(crate) const SESSION_FAILED: &str = "the I2P session failed";
pub(crate) const SESSION_CREATING: &str = "the router is still building the I2P session's tunnels";

/// The wait before a session is asked for again after one failed to come
/// up. It doubles with each failure in a row, to ten times this, and starts
/// over once a session is up. A session the router ends within this long of
/// coming up is replaced at once the first time; each one in a row after it
/// is waited for as a failure is.
pub const SESSION_RETRY_FIRST: Duration = Duration::from_secs(5);

/// The wait before a listener asks again after an accept failed. It doubles
/// with each failure in a row, to ten times this, and starts over once a
/// peer arrives.
pub const ACCEPT_RETRY_FIRST: Duration = Duration::from_secs(1);

/// A session a leg holds: its destination, and which of the leg's sessions
/// it is. Each new session has a new destination and a higher generation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalSession {
    pub generation: u64,
    pub destination: Destination,
    /// Whether the session was asked for with the post-quantum hybrid
    /// encryption type first. A router without it leaves it out unsaid, so
    /// this is what was asked, not what the router uses.
    pub hybrid_requested: bool,
}

/// Where a leg's session stands.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum SessionState {
    /// No session, and none being created.
    #[default]
    Down,
    /// SESSION CREATE is sent and its answer awaited. A router builds the
    /// session's tunnels before it answers, which can take a minute or more.
    Creating,
    /// A session is up.
    Up(LocalSession),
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
    // Guards every move into and out of `Creating`.
    life: SyncMutex<Life>,
    state: watch::Sender<SessionState>,
    generations: AtomicU64,
    // One clone per live listener and per open stream: while any is held,
    // `retire` keeps the session.
    users: Arc<()>,
    shut: AtomicBool,
    // Set once the bridge refused a session asked for with the hybrid
    // encryption type: every later session is asked for without it.
    hybrid_refused: AtomicBool,
}

#[derive(Default)]
struct Life {
    failures: u32,
    retry_at: Option<Instant>,
    // Why the last attempt failed, for every caller that waited on it.
    last: Option<TunnelError>,
    // When the last session came up, until the next is asked for; none once
    // the leg ended that session itself.
    up_at: Option<Instant>,
    // The sessions in a row the router ended within SESSION_RETRY_FIRST.
    cut_short: u32,
    // The attempt in flight, owned by the leg and not by any caller, so a
    // caller that gives up never abandons it.
    creating: Option<AbortHandle>,
}

impl Life {
    // Called as the next session is wanted. A router that ends each session
    // as it comes up is not asked for another at the pace it ends them.
    fn count_cut_short(&mut self, now: Instant) {
        let Some(up_at) = self.up_at.take() else {
            return;
        };
        if now.saturating_duration_since(up_at) >= SESSION_RETRY_FIRST {
            self.cut_short = 0;
            return;
        }
        self.cut_short = self.cut_short.saturating_add(1);
        if self.cut_short > 1 {
            self.retry_at =
                Some(now + crate::pipe::cooldown_from(SESSION_RETRY_FIRST, self.cut_short - 1));
        }
    }
}

// Why one SESSION CREATE did not come up: the bridge was not reached, or
// it was and the exchange failed.
enum Attempt {
    Open(TunnelError),
    Sam(SamError),
}

struct Session {
    generation: u64,
    hybrid: bool,
    id: String,
    me: Destination,
    lookups: mpsc::Sender<Lookup>,
    // Closed when the control connection ends.
    gone: watch::Receiver<()>,
    control: AbortHandle,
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

// What `error` says, without the engine's own prefix.
fn cause(error: &TunnelError) -> String {
    match error {
        TunnelError::Engine(text) => text.clone(),
        error => error.to_string(),
    }
}

fn lock<T>(mutex: &SyncMutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// `host` as a name the router resolves: lowercase, ending in `.i2p`,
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

// What an I2P leg answers a caller asking it for datagrams: SAM streams
// are all it carries.
pub(crate) fn no_datagrams() -> TunnelError {
    TunnelError::Configuration("an I2P leg carries no datagrams".into())
}

// `host` as an error names it: a whole destination by what it is, never by
// its base64.
pub(crate) fn shown(host: &str) -> String {
    let bare = strip_suffix_ignore_case(host, ".i2p").unwrap_or(host);
    if bare.len() < FULL_DESTINATION {
        host.into()
    } else {
        "an I2P destination".into()
    }
}

// What STREAM CONNECT names for `host`: a whole destination, bare or with
// `.i2p` after it, as its base64; anything shorter as a checked name. Nothing
// else is dialled.
fn connect_target(host: &str, port: u16) -> Result<String, TunnelError> {
    let bare = strip_suffix_ignore_case(host, ".i2p").unwrap_or(host);
    if bare.len() < FULL_DESTINATION {
        return checked_name(host, port);
    }
    let refused = |detail: String| TunnelError::Dial {
        host: shown(host),
        port,
        detail,
    };
    if bare.len() > sam::MAX_COMMAND {
        return Err(refused("not an I2P destination".into()));
    }
    Destination::from_base64(bare)
        .map(|destination| destination.as_base64().to_owned())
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
                life: SyncMutex::new(Life::default()),
                state: watch::Sender::new(SessionState::Down),
                generations: AtomicU64::new(0),
                users: Arc::new(()),
                shut: AtomicBool::new(false),
                hybrid_refused: AtomicBool::new(false),
            }),
        }
    }

    /// The session's own destination, while it is up.
    pub fn local_destination(&self) -> Option<Destination> {
        self.shared.live().ok().map(|session| session.me.clone())
    }

    /// The hash of the session's own destination, while it is up.
    pub fn local_hash(&self) -> Option<DestHash> {
        self.local_destination().map(|me| me.hash())
    }

    /// Where the session stands, as it changes. What is announced for the
    /// leg follows `Up`: each new session has a new destination.
    pub fn session_state(&self) -> watch::Receiver<SessionState> {
        self.shared.state.subscribe()
    }

    /// Until the session up now ends; at once when none is up. A caller
    /// that keeps the leg up prepares it again after this.
    pub async fn session_ended(&self) {
        if let Ok(session) = self.shared.live() {
            session.closed().await;
        }
    }

    /// Looks `host`, a `.i2p` or `.b32.i2p` name, up at the router, on the
    /// control connection, one lookup at a time. Nothing is cached. Dials do
    /// not use this: they name the host to the router in STREAM CONNECT.
    pub async fn lookup(&self, host: &str) -> Result<Destination, TunnelError> {
        self.shared.lookup(&checked_name(host, 0)?, 0).await
    }

    /// Opens a stream to `peer`. SAM 3.1 streams carry no port, so `port`
    /// is not sent.
    pub(super) async fn open_stream(
        &self,
        peer: super::Peer<'_>,
        port: u16,
    ) -> Result<I2pStream, DialError> {
        match peer {
            super::Peer::Hash(hash) => self.shared.connect(&hash.b32_host(), port).await,
            super::Peer::Destination(destination) => {
                self.shared.connect(destination.as_base64(), port).await
            }
            // The router looks the name up in STREAM CONNECT.
            super::Peer::Name(name) => {
                weaver_i2p_proto::session::check_name(name)
                    .map_err(|fault| DialError::I2p(Fault::Name(fault)))?;
                self.shared.connect(&name.to_ascii_lowercase(), port).await
            }
        }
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
        TunnelError::Engine(format!("{}: {SESSION_FAILED}: {error}", self.describe()))
    }

    // A failure to reach `host` through a working bridge: the destination's,
    // when the bridge says the peer or name could not be reached.
    fn stream_error(&self, host: &str, port: u16, error: SamError) -> TunnelError {
        if error.is_unreachable() {
            TunnelError::Dial {
                host: shown(host),
                port,
                detail: error.to_string(),
            }
        } else {
            self.bridge_error(error)
        }
    }

    fn not_up(&self) -> TunnelError {
        TunnelError::Engine(format!(
            "{}: {SESSION_FAILED}: it is not up",
            self.describe()
        ))
    }

    fn shut_down(&self) -> TunnelError {
        TunnelError::Engine(format!(
            "{}: the I2P session was shut down",
            self.describe()
        ))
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

    // Until a session is up. Waits on the state, never on a timer.
    async fn up(&self) -> Result<Arc<Session>, TunnelError> {
        let mut state = self.state.subscribe();
        loop {
            if self.shut.load(Ordering::Acquire) {
                return Err(self.shut_down());
            }
            if let Ok(session) = self.live() {
                return Ok(session);
            }
            state.changed().await.map_err(|_| self.not_up())?;
        }
    }

    // A bridge connection past its HELLO, and the read mark of the stream
    // it reaches the bridge by, which a STREAM CONNECT or ACCEPT on it
    // makes the I2P stream's own.
    async fn open(&self) -> Result<(Connection, Option<ReadMark>), Opening> {
        let (opened, mark) = self
            .transport
            .connect_marked(&self.bridge.host, self.bridge.port)
            .await
            .map_err(Opening::Unreachable)?;
        let mut conn = sam::connection(opened.stream);
        sam::exchange(&mut conn, sam::HELLO, ("HELLO", "REPLY"))
            .await
            .map_err(Opening::Hello)?;
        Ok((conn, mark))
    }

    // What a failed open says in the words the session's state reads.
    fn opening(&self, failure: Opening) -> TunnelError {
        match failure {
            Opening::Unreachable(error) => TunnelError::Engine(format!(
                "{}: {BRIDGE_UNREACHABLE}: {}",
                self.describe(),
                cause(&error)
            )),
            Opening::Hello(error) => self.bridge_error(error),
        }
    }

    // Brings a session up, or waits on the one being created. Every caller
    // shares one attempt, which runs on its own: a caller that stops
    // waiting leaves it running, so SESSION CREATE is never abandoned and
    // sent again while the router builds tunnels.
    async fn prepare(self: &Arc<Self>) -> Result<(), TunnelError> {
        let mut waited = false;
        loop {
            if self.shut.load(Ordering::Acquire) {
                return Err(self.shut_down());
            }
            if self.live().is_ok() {
                return Ok(());
            }
            let mut state = self.state.subscribe();
            {
                let mut life = lock(&self.life);
                if life.creating.is_none() {
                    if waited && let Some(error) = &life.last {
                        return Err(error.clone());
                    }
                    life.count_cut_short(Instant::now());
                    // A session that failed to come up is not asked for
                    // again until its cooldown has passed; until then
                    // prepare fails at once, unsent.
                    if let Some(at) = life.retry_at
                        && Instant::now() < at
                    {
                        let last = life.last.as_ref().map_or_else(
                            || format!("{}: {SESSION_FAILED}", self.describe()),
                            cause,
                        );
                        return Err(TunnelError::Engine(format!(
                            "{last}; the next attempt is in {}s",
                            at.saturating_duration_since(Instant::now()).as_secs()
                        )));
                    }
                    let creating = tokio::spawn(self.clone().create());
                    life.creating = Some(creating.abort_handle());
                    self.state.send_replace(SessionState::Creating);
                }
            }
            waited = true;
            let _ = state
                .wait_for(|state| *state != SessionState::Creating)
                .await;
        }
    }

    // One attempt, and its outcome recorded for every caller.
    async fn create(self: Arc<Self>) {
        let result = self.establish().await;
        let mut life = lock(&self.life);
        life.creating = None;
        match result {
            Ok(session) if !self.shut.load(Ordering::Acquire) => {
                *life = Life {
                    up_at: Some(Instant::now()),
                    cut_short: life.cut_short,
                    ..Life::default()
                };
                tracing::info!(
                    bridge = %self.describe(),
                    destination = ?session.me.hash(),
                    "I2P session up"
                );
                let up = LocalSession {
                    generation: session.generation,
                    destination: session.me.clone(),
                    hybrid_requested: session.hybrid,
                };
                *lock(&self.current) = Some(session);
                self.state.send_replace(SessionState::Up(up));
            }
            // Shut down while it came up: it goes with the leg.
            Ok(_) => {
                self.state.send_replace(SessionState::Down);
            }
            Err(error) => {
                life.failures = life.failures.saturating_add(1);
                life.retry_at = Some(
                    Instant::now() + crate::pipe::cooldown_from(SESSION_RETRY_FIRST, life.failures),
                );
                tracing::debug!(bridge = %self.describe(), %error, "I2P session did not come up");
                life.last = Some(error);
                self.state.send_replace(SessionState::Down);
            }
        }
    }

    // HELLO and SESSION CREATE on a new control connection, the session's
    // encryption types led by the hybrid one when `hybrid`. The reply's
    // DESTINATION is the session's private keys. It is not read, kept or
    // logged; the public destination is asked for next.
    async fn create_session(&self, hybrid: bool) -> Result<(Connection, String), Attempt> {
        // libtorrent's session id: 20 random bytes in hex.
        let mut bytes = [0; 20];
        getrandom::fill(&mut bytes).map_err(|_| {
            Attempt::Open(TunnelError::Engine("OS random source unavailable".into()))
        })?;
        let (mut conn, _) = self
            .open()
            .await
            .map_err(|failure| Attempt::Open(self.opening(failure)))?;
        let id: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        sam::exchange(
            &mut conn,
            &sam::session_create(&id, &self.options, hybrid),
            ("SESSION", "STATUS"),
        )
        .await
        .map_err(Attempt::Sam)?;
        Ok((conn, id))
    }

    // HELLO, SESSION CREATE, then NAMING LOOKUP NAME=ME for the session's
    // own destination, all on the control connection, as libtorrent's
    // `i2p_connection::open` and `on_sam_connect` do. No timeout: the router
    // answers SESSION CREATE once the session's tunnels are built.
    //
    // A failure drops the connection, which closes it: a bridge that
    // refused a command and kept its end open holds nothing of the leg.
    async fn establish(&self) -> Result<Arc<Session>, TunnelError> {
        let generation = self.generations.fetch_add(1, Ordering::AcqRel) + 1;
        let hybrid = !self.hybrid_refused.load(Ordering::Acquire);
        let (created, hybrid) = match self.create_session(hybrid).await {
            // A bridge that answers the hybrid list with an error, or closes
            // the connection in answer to it as a Java router does for a
            // type it does not have, is asked once more without it, on a new
            // connection, and never again with it. A close in answer to the
            // second ask is a failure.
            Err(Attempt::Sam(SamError::Refused(_) | SamError::Closed)) if hybrid => {
                self.hybrid_refused.store(true, Ordering::Release);
                (self.create_session(false).await, false)
            }
            created => (created, hybrid),
        };
        let (mut conn, id) = created.map_err(|attempt| match attempt {
            Attempt::Open(error) => error,
            Attempt::Sam(error) => self.bridge_error(error),
        })?;
        let me = lookup_on(&mut conn, "ME")
            .await
            .map_err(|error| self.bridge_error(error))?;
        let (alive, gone) = watch::channel(());
        let (lookups, requests) = mpsc::channel(LOOKUP_QUEUE);
        let ended = Ended {
            state: self.state.clone(),
            generation,
            me: me.hash(),
        };
        let control =
            tokio::spawn(control(conn, requests, alive, ended, self.describe())).abort_handle();
        Ok(Arc::new(Session {
            generation,
            hybrid,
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
            take_down(&self.state, session.generation);
        }
    }

    fn shutdown(&self) {
        self.shut.store(true, Ordering::Release);
        let mut life = lock(&self.life);
        if let Some(creating) = life.creating.take() {
            creating.abort();
        }
        self.close();
        // Wakes every waiter, whatever the state was.
        self.state.send_replace(SessionState::Down);
    }

    async fn lookup(&self, name: &str, port: u16) -> Result<Destination, TunnelError> {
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
        if let Some(expected) = crate::i2p::hash_of_b32_host(name)
            && destination.hash() != expected
        {
            return Err(self.bridge_error(SamError::Malformed));
        }
        Ok(destination)
    }

    // STREAM CONNECT on a bridge connection of its own; after the OK the
    // connection is the stream. `target` is a whole destination or a name
    // the router resolves. Each dial has its own connection and waits on
    // no other.
    async fn connect(&self, target: &str, _port: u16) -> Result<I2pStream, DialError> {
        let session = self.live().map_err(|_| DialError::I2p(Fault::NoSession))?;
        // A command past the cap is refused before a connection is opened.
        let command = sam::stream_connect(&session.id, target);
        if command.len() > sam::MAX_COMMAND {
            return Err(DialError::I2p(SamError::CommandTooLong.fault()));
        }
        let opened = async {
            let (mut conn, mark) = self.open().await.map_err(|failure| match failure {
                Opening::Unreachable(_) => DialError::I2p(Fault::Router(RouterFault::Unreachable)),
                Opening::Hello(error) => DialError::I2p(error.fault()),
            })?;
            sam::exchange(&mut conn, &command, ("STREAM", "STATUS"))
                .await
                .map_err(|error| DialError::I2p(error.open_fault()))?;
            Ok::<_, DialError>((conn, mark))
        };
        let (conn, mark) = tokio::select! {
            opened = opened => opened?,
            () = session.closed() => return Err(DialError::I2p(Fault::Lost(Lost::Closed))),
        };
        Ok(I2pStream::new(conn, mark, self.users.clone()))
    }

    // What a dial through the old named path answers: the destination's
    // failure as a refused dial, the bridge's in the words its state reads.
    fn dial_failed(&self, host: &str, port: u16, error: DialError) -> TunnelError {
        match error {
            DialError::I2p(fault) if fault.is_destinations() => TunnelError::Dial {
                host: shown(host),
                port,
                detail: fault.to_string(),
            },
            DialError::I2p(Fault::Router(RouterFault::Unreachable)) => {
                TunnelError::Engine(format!("{}: {BRIDGE_UNREACHABLE}", self.describe()))
            }
            DialError::I2p(fault) => {
                TunnelError::Engine(format!("{}: {SESSION_FAILED}: {fault}", self.describe()))
            }
            DialError::Fatal(error) => error,
            error => TunnelError::Engine(format!("{}: {SESSION_FAILED}: {error}", self.describe())),
        }
    }

    // STREAM ACCEPT on a bridge connection of its own, then the wait for a
    // peer, whose destination arrives as one line before its bytes.
    async fn accept(&self) -> Result<(I2pStream, Destination), AcceptFailure> {
        let session = self.up().await.map_err(AcceptFailure::Session)?;
        let waited = async {
            let (mut conn, mark) = self
                .open()
                .await
                .map_err(|failure| AcceptFailure::Bridge(self.opening(failure)))?;
            let bridge = |error| AcceptFailure::Bridge(self.bridge_error(error));
            sam::exchange(
                &mut conn,
                &sam::stream_accept(&session.id),
                ("STREAM", "STATUS"),
            )
            .await
            .map_err(bridge)?;
            let line = sam::read_line(&mut conn).await.map_err(bridge)?;
            let peer = sam::accepted_peer(&line).map_err(|error| match error {
                SamError::Destination(_) => AcceptFailure::Peer(error),
                error => bridge(error),
            })?;
            Ok((I2pStream::new(conn, mark, self.users.clone()), peer))
        };
        tokio::select! {
            accepted = waited => accepted,
            () = session.closed() => Err(AcceptFailure::Session(self.not_up())),
        }
    }
}

// Why a bridge connection did not get past its HELLO.
enum Opening {
    // The route to the bridge failed.
    Unreachable(TunnelError),
    // The bridge answered HELLO with a failure.
    Hello(SamError),
}

enum AcceptFailure {
    // No session is up, or the one waited on ended.
    Session(TunnelError),
    // The bridge failed this accept, before or after its OK.
    Bridge(TunnelError),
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

// Takes session `generation` down from the state. A later session's
// stays: a late end of an old session never touches it.
fn take_down(state: &watch::Sender<SessionState>, generation: u64) {
    state.send_if_modified(|state| {
        let mine = matches!(state, SessionState::Up(up) if up.generation == generation);
        if mine {
            *state = SessionState::Down;
        }
        mine
    });
}

// Takes its session down when the control connection ends, however it
// ends.
struct Ended {
    state: watch::Sender<SessionState>,
    generation: u64,
    me: DestHash,
}

impl Drop for Ended {
    fn drop(&mut self) {
        take_down(&self.state, self.generation);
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

// A bridge connection after its reply line: the bytes the reply's read
// took past that line, then the connection itself. Reads go straight to the
// connection once those are given out, so the stream adds no copy and no
// buffer of its own.
pub(super) struct I2pStream {
    early: Box<[u8]>,
    at: usize,
    inner: Box<dyn TunnelStream>,
    // The bridge connection's read mark: after STREAM CONNECT or ACCEPT
    // the connection carries the stream's bytes as they are, so its mark
    // is the stream's.
    mark: Option<ReadMark>,
    // Keeps the session from being retired while the stream is open.
    _user: Arc<()>,
}

impl I2pStream {
    fn new(conn: Connection, mark: Option<ReadMark>, user: Arc<()>) -> Self {
        Self {
            early: conn.buffer().into(),
            at: 0,
            inner: conn.into_inner(),
            mark,
            _user: user,
        }
    }

    /// The stream's read mark, when its bridge connection has one. The
    /// bytes read past the reply line are given out before the connection
    /// is read, whatever the mark, so a mark never waits on bytes the
    /// stream already holds.
    pub(crate) fn read_mark(&self) -> Option<ReadMark> {
        self.mark.clone()
    }
}

impl AsyncRead for I2pStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.at < this.early.len() {
            let taken = buf.remaining().min(this.early.len() - this.at);
            buf.put_slice(&this.early[this.at..this.at + taken]);
            this.at += taken;
            if this.at == this.early.len() {
                this.early = Box::default();
                this.at = 0;
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for I2pStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }
}

#[async_trait::async_trait]
impl TunnelProvider for I2pTunnelProvider {
    async fn prepare(&self) -> Result<(), TunnelError> {
        self.shared.prepare().await
    }
    // An idle leg lets its session go; the next prepare brings up another,
    // under a new destination. A leg with a listener or an open stream is
    // not idle: its destination is what peers reach it by, so it keeps the
    // session. A session being created is never abandoned.
    async fn retire(&self) {
        self.retire_unused().await;
    }
    async fn retire_unused(&self) -> bool {
        let unused = Arc::strong_count(&self.shared.users) == 1;
        if unused {
            // The leg's own doing: not a session the router cut short.
            lock(&self.shared.life).up_at = None;
            self.shared.close();
        }
        unused
    }
    async fn shutdown(&self) {
        self.shared.shutdown();
    }
    // `host` is a whole destination in base64 (with or without `.i2p`
    // after it) or a `.i2p` or `.b32.i2p` name, sent as it is in STREAM
    // CONNECT for the router to resolve; it never reaches a resolver. SAM
    // 3.1 streams carry no port, so `port` is not sent, as libtorrent's
    // `i2p_stream::async_connect` ignores its endpoint.
    //
    // A dial on a leg with no session brings one up first, as any tunnel's
    // first dial does.
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        let target = connect_target(host, port)?;
        self.shared.prepare().await?;
        let stream = self
            .shared
            .connect(&target, port)
            .await
            .map_err(|error| self.shared.dial_failed(&target, port, error))?;
        Ok(Box::new(stream))
    }
    async fn dial_marked(
        &self,
        host: &str,
        port: u16,
        _outcome: Arc<ConnectionOutcome>,
        _buffers: Option<crate::wireguard::TcpBuffers>,
        _socket: &mut crate::pipe::StreamSocket,
    ) -> Result<(Box<dyn TunnelStream>, Option<ReadMark>), TunnelError> {
        let target = connect_target(host, port)?;
        self.shared.prepare().await?;
        let stream = self
            .shared
            .connect(&target, port)
            .await
            .map_err(|error| self.shared.dial_failed(&target, port, error))?;
        let mark = stream.read_mark();
        Ok((Box::new(stream), mark))
    }
    fn kind(&self) -> Option<crate::metrics::TunnelKind> {
        Some(crate::metrics::TunnelKind::I2p)
    }
    fn unready(&self) -> Option<TunnelError> {
        (*self.shared.state.borrow() == SessionState::Creating)
            .then(|| TunnelError::Engine(format!("{}: {SESSION_CREATING}", self.shared.describe())))
    }
    fn i2p(&self) -> Option<Arc<dyn super::I2pLeg>> {
        Some(Arc::new(self.clone()))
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
            _user: self.shared.users.clone(),
            pending: Mutex::new(Pending {
                task: None,
                failures: 0,
            }),
        };
        // One accept waits from the start.
        listener.pending.lock().await.task = Some(listener.spawn_accept(Duration::ZERO));
        Ok(Box::new(listener))
    }
    fn forwarding(&self) -> PortForwarding {
        PortForwarding::None
    }
    async fn bind_datagrams(&self, _port: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        Err(no_datagrams())
    }
}

type Accepting = JoinHandle<Result<(I2pStream, Destination), AcceptFailure>>;

// Keeps exactly one STREAM ACCEPT waiting at the bridge, and opens the next
// the moment one yields a peer, as libtorrent's `on_i2p_accept` does. i2pd
// holds the first waiting accept for ever but closes any further one after
// 3 seconds (SAM.h, `SAM_SESSION_MAX_ACCEPT_INTERVAL`), so one is all that
// is kept. An accept that fails is opened again after a wait that grows
// with each failure in a row, and only on a session that is up: a listener
// outlives the session it was opened on and accepts on the next.
struct I2pListener {
    shared: Arc<Shared>,
    // Keeps the session from being retired while the listener lives.
    _user: Arc<()>,
    pending: Mutex<Pending>,
}

struct Pending {
    task: Option<Accepting>,
    failures: u32,
}

impl I2pListener {
    fn spawn_accept(&self, delay: Duration) -> Accepting {
        let shared = self.shared.clone();
        tokio::spawn(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            shared.accept().await
        })
    }
}

impl Drop for I2pListener {
    fn drop(&mut self) {
        if let Some(pending) = self.pending.get_mut().task.take() {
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
            let delay = match pending.failures {
                0 => Duration::ZERO,
                failures => crate::pipe::cooldown_from(ACCEPT_RETRY_FIRST, failures),
            };
            // Awaited in place, so an accept cancelled here leaves the
            // waiting one for the next call.
            let waiting = match &mut pending.task {
                Some(waiting) => waiting,
                None => pending.task.insert(self.spawn_accept(delay)),
            };
            let accepted = match waiting.await {
                Ok(accepted) => accepted,
                Err(error) => Err(AcceptFailure::Bridge(TunnelError::Engine(
                    error.to_string(),
                ))),
            };
            pending.task = None;
            match accepted {
                Ok((stream, peer)) => {
                    // The next accept waits before this stream is handed on.
                    pending.failures = 0;
                    pending.task = Some(self.spawn_accept(Duration::ZERO));
                    let read_mark = stream.read_mark();
                    let dialed = Dialed {
                        stream: DialedStream::Tunnel(Box::new(stream)),
                        outcome: Arc::new(ConnectionOutcome::default()),
                        path: DialPath::default(),
                        peer: None,
                        source: None,
                        setup: None,
                        read_mark,
                    };
                    return Ok((dialed, Some(PeerIdentity::I2p(peer.hash()))));
                }
                Err(AcceptFailure::Peer(error)) => {
                    pending.failures = pending.failures.saturating_add(1);
                    tracing::debug!(%error, "I2P accept dropped a peer");
                }
                // A bridge that fails an accept, even after its OK, is
                // taken to be letting the session go: the next accept
                // waits out its cooldown, then for a session that is up.
                Err(AcceptFailure::Bridge(error)) => {
                    pending.failures = pending.failures.saturating_add(1);
                    tracing::debug!(%error, "I2P accept failed");
                }
                // The session ended: the next accept waits for one to be up
                // and is made on it, under its destination. Only a leg
                // shut down for good ends the listener.
                Err(AcceptFailure::Session(error)) => {
                    if self.shared.shut.load(Ordering::Acquire) {
                        return Err(error);
                    }
                }
            }
        }
    }
}

#[cfg(all(test, unix))]
mod read_mark_tests {
    use std::os::fd::{AsRawFd, RawFd};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    // What the socket holds that no read has taken.
    fn unread(fd: RawFd) -> usize {
        let mut held: libc::c_int = 0;
        // SAFETY: `fd` is a socket the test holds open; FIONREAD writes a c_int.
        let got = unsafe { libc::ioctl(fd, libc::FIONREAD, std::ptr::from_mut(&mut held)) };
        assert_eq!(got, 0, "{}", std::io::Error::last_os_error());
        usize::try_from(held).unwrap()
    }

    // The bytes the bridge sent past its reply line are the stream's
    // first, given out from memory whatever the mark: a mark set for the
    // whole frame while they are held does not wait on the socket, which
    // holds none of them. The reader's next mark, lowered by what it took,
    // is the one the socket waits on.
    #[tokio::test]
    async fn bytes_held_past_the_reply_are_read_whatever_the_mark() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (ours, theirs) = tokio::join!(
            crate::test_support::loopback::connect(addr),
            listener.accept()
        );
        let (ours, mut theirs) = (ours.unwrap(), theirs.unwrap().0);
        let fd = ours.as_raw_fd();
        let (stream, mark) = crate::marked(ours);
        let early: Vec<u8> = (0..100).collect();
        let reply = b"STREAM STATUS RESULT=OK\n";
        theirs
            .write_all(&[&reply[..], &early].concat())
            .await
            .unwrap();
        while unread(fd) < reply.len() + early.len() {
            tokio::task::yield_now().await;
        }
        let mut conn = sam::connection(stream);
        sam::read_line(&mut conn).await.unwrap();
        assert_eq!(conn.buffer(), &early[..], "the reply's read took the rest");
        assert_eq!(unread(fd), 0);

        let mut stream = I2pStream::new(conn, mark, Arc::new(()));
        let mark = stream.read_mark().expect("the bridge connection's mark");
        const FRAME: usize = 4 + 9 + 16 * 1024;
        mark.set(FRAME);
        let mut storage = vec![0; FRAME];
        let mut buf = ReadBuf::new(&mut storage);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let polled = Pin::new(&mut stream).poll_read(&mut cx, &mut buf);
        assert!(matches!(polled, Poll::Ready(Ok(()))), "{polled:?}");
        assert_eq!(buf.filled(), &early[..]);

        mark.set(FRAME - early.len());
        let rest: Vec<u8> = (0..FRAME - early.len()).map(|i| (i % 251) as u8).collect();
        theirs.write_all(&rest).await.unwrap();
        let mut got = vec![0; rest.len()];
        stream.read_exact(&mut got).await.unwrap();
        assert_eq!(got, rest);
    }
}
