// An I2P router's SAM v3.1 bridge, in process, for tests of I2P legs.
//
// The bridge is reached through its own `EndpointTransport`, which hands out
// in-memory streams: nothing is opened on the host. It speaks HELLO,
// SESSION CREATE, STREAM CONNECT, STREAM ACCEPT and NAMING LOOKUP, gives
// each session a destination of its own, joins a STREAM CONNECT to a STREAM
// ACCEPT waiting on the named destination, and answers lookups from a table
// and from the sessions it holds. A waiting STREAM ACCEPT whose client
// closes it leaves the session's queue, as a router drops it. A test can make
// the next command of a kind fail, or send a reply of its own, and can end
// every session.
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
};

use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, DuplexStream},
    sync::{oneshot, watch},
};

use super::{
    DestHash, Destination, I2pSessionOptions, I2pTunnelProvider, SamBridge, TunnelShape,
    base64_encode,
    contract::{I2pNetwork, LegUnderTest},
};
use crate::{
    TunnelError,
    endpoint::{EndpointStream, EndpointTransport},
};

// `K=V K2=V2` as `K="V" K2="V2"`.
fn quote(fields: &str) -> String {
    fields
        .split(' ')
        .map(|pair| match pair.split_once('=') {
            Some((name, value)) => format!("{name}=\"{value}\""),
            None => pair.to_owned(),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

// The in-memory pipe each bridge connection rides.
const PIPE: usize = 64 * 1024;

/// A destination built from `seed`: 384 bytes of key material and an
/// Ed25519 key certificate, 391 bytes in all, as a router's are. Different
/// seeds give different destinations.
pub fn destination(seed: u32) -> Destination {
    Destination::from_bytes(&destination_bytes(seed)).expect("a well-formed destination")
}

fn destination_bytes(seed: u32) -> Vec<u8> {
    let mut bytes: Vec<u8> = (0..384u32)
        .map(|at| (seed.wrapping_mul(31).wrapping_add(at.wrapping_mul(7))) as u8)
        .collect();
    bytes[..4].copy_from_slice(&seed.to_be_bytes());
    // Key certificate (type 5), four bytes: Ed25519 signing (7), ElGamal (0).
    bytes.extend_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    bytes
}

/// The commands the bridge answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SamCommand {
    Hello,
    SessionCreate,
    StreamConnect,
    StreamAccept,
    NamingLookup,
}

/// A reply a test puts in place of the bridge's own.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scripted {
    /// The command's reply line with `RESULT=` this. The bridge then keeps
    /// the connection open and reads on until the client closes it, as a
    /// router does after an error reply.
    Result(String),
    /// These bytes, as they are. The connection then closes.
    Raw(Vec<u8>),
    /// This line, with its `\n` added, in place of the reply. The
    /// connection then carries on as after its own reply.
    Line(String),
    /// No reply. The connection carries on, the command unanswered.
    Hold,
}

/// What the bridge has seen and holds.
#[derive(Default)]
pub struct BridgeState {
    connects: Vec<(String, u16)>,
    commands: Vec<String>,
    sessions: HashMap<String, FakeSession>,
    names: HashMap<String, Destination>,
    scripted: Vec<(SamCommand, Scripted)>,
    unreachable: bool,
    quoted: bool,
    fail_accepts: bool,
    hold_sessions: bool,
    closed_after_refusal: usize,
    next_seed: u32,
    next_accept: u64,
}

struct FakeSession {
    destination: Destination,
    private_keys: String,
    accepts: VecDeque<WaitingAccept>,
    ended: watch::Sender<bool>,
}

// A STREAM ACCEPT waiting for a peer. Its connection stays with the task
// that watches it for a close, until a STREAM CONNECT claims it.
struct WaitingAccept {
    id: u64,
    claim: oneshot::Sender<oneshot::Sender<BufReader<DuplexStream>>>,
}

impl BridgeState {
    /// Each `host:port` a connection to the bridge was opened to, in order.
    pub fn connects(&self) -> &[(String, u16)] {
        &self.connects
    }
    /// Every command line the bridge read, in order, without its `\n`.
    pub fn commands(&self) -> &[String] {
        &self.commands
    }
    /// Connections the client closed after a scripted `Result` refusal.
    pub fn closed_after_refusal(&self) -> usize {
        self.closed_after_refusal
    }
    /// The ids of the sessions the bridge holds.
    pub fn session_ids(&self) -> Vec<String> {
        self.sessions.keys().cloned().collect()
    }
    /// The destination of session `id`.
    pub fn session_destination(&self, id: &str) -> Option<Destination> {
        self.sessions
            .get(id)
            .map(|session| session.destination.clone())
    }
    /// The private keys session `id` was handed in its SESSION STATUS reply.
    pub fn session_private_keys(&self, id: &str) -> Option<String> {
        self.sessions
            .get(id)
            .map(|session| session.private_keys.clone())
    }
    /// STREAM ACCEPTs waiting on the session whose destination is `hash`.
    pub fn waiting_accepts(&self, hash: DestHash) -> usize {
        self.sessions
            .values()
            .find(|session| session.destination.hash() == hash)
            .map_or(0, |session| session.accepts.len())
    }
    fn take_script(&mut self, command: SamCommand) -> Option<Scripted> {
        let at = self
            .scripted
            .iter()
            .position(|(kind, _)| *kind == command)?;
        Some(self.scripted.remove(at).1)
    }
    fn lookup(&self, name: &str, me: Option<&Destination>) -> Option<Destination> {
        if name == "ME" {
            return me.cloned();
        }
        let name = name.to_ascii_lowercase();
        if let Some(destination) = self.names.get(&name) {
            return Some(destination.clone());
        }
        let hash = crate::i2p::hash_of_b32_host(&name)?;
        self.sessions
            .values()
            .map(|session| &session.destination)
            .chain(self.names.values())
            .find(|destination| destination.hash() == hash)
            .cloned()
    }
}

/// A SAM bridge in process.
#[derive(Clone)]
pub struct SamBridgeDouble {
    state: Arc<watch::Sender<BridgeState>>,
}

impl Default for SamBridgeDouble {
    fn default() -> Self {
        Self::new()
    }
}

impl SamBridgeDouble {
    pub fn new() -> Self {
        Self {
            state: Arc::new(watch::Sender::new(BridgeState::default())),
        }
    }

    /// The way to the bridge: each connection opened through it is a new
    /// bridge connection, whatever host and port it names.
    pub fn transport(&self) -> Arc<dyn EndpointTransport> {
        Arc::new(DoubleTransport(self.clone()))
    }

    /// The bridge on a loopback port, for a leg that reaches it through
    /// real hops. Each connection is a new bridge connection, recorded as
    /// one to the port; while the bridge is unreachable it is closed at
    /// once. The port closes when the returned handle is closed or dropped.
    pub async fn listen(&self) -> SamListening {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port for the bridge double");
        let addr = listener.local_addr().expect("the bridge double's port");
        let bridge = self.clone();
        let task = tokio::spawn(async move {
            while let Ok((mut tcp, _)) = listener.accept().await {
                let mut reachable = true;
                bridge.state.send_modify(|state| {
                    state.connects.push((addr.ip().to_string(), addr.port()));
                    reachable = !state.unreachable;
                });
                if !reachable {
                    continue;
                }
                let (mut client, server) = tokio::io::duplex(PIPE);
                tokio::spawn(bridge.clone().serve(server));
                tokio::spawn(async move {
                    let _ = tokio::io::copy_bidirectional(&mut tcp, &mut client).await;
                });
            }
        });
        SamListening { addr, task }
    }

    /// Reads what the bridge has seen and holds.
    pub fn state<R>(&self, read: impl FnOnce(&BridgeState) -> R) -> R {
        read(&self.state.borrow())
    }

    /// Waits until `ready` holds of the bridge's state.
    pub async fn wait_for(&self, mut ready: impl FnMut(&BridgeState) -> bool) {
        self.state
            .subscribe()
            .wait_for(|state| ready(state))
            .await
            .expect("the bridge double outlives its waiters");
    }

    /// Answers a lookup of `name` with `destination`.
    pub fn add_name(&self, name: &str, destination: Destination) {
        self.state.send_modify(|state| {
            state.names.insert(name.to_ascii_lowercase(), destination);
        });
    }

    /// Answers the next `command` with `reply` in place of its own.
    pub fn script(&self, command: SamCommand, reply: Scripted) {
        self.state
            .send_modify(|state| state.scripted.push((command, reply)));
    }

    /// Sends every value of its own replies double-quoted while true, as
    /// a bridge may.
    pub fn set_quoted(&self, quoted: bool) {
        self.state.send_modify(|state| state.quoted = quoted);
    }

    /// While true, every STREAM ACCEPT is answered OK and then, in place
    /// of a peer, `STREAM STATUS RESULT=I2P_ERROR`, and closed: the
    /// specification's error after OK.
    pub fn set_fail_accepts(&self, fail: bool) {
        self.state.send_modify(|state| state.fail_accepts = fail);
    }

    /// While true, SESSION CREATE is not answered, as a router building
    /// the session's tunnels keeps it waiting; the answer goes once false.
    pub fn set_hold_sessions(&self, hold: bool) {
        self.state.send_modify(|state| state.hold_sessions = hold);
    }

    /// Refuses new connections while false.
    pub fn set_reachable(&self, reachable: bool) {
        self.state
            .send_modify(|state| state.unreachable = !reachable);
    }

    /// Ends every session: its control connection closes, and with it its
    /// waiting accepts and its streams.
    pub fn drop_sessions(&self) {
        self.state.send_modify(|state| {
            for (_, session) in state.sessions.drain() {
                session.ended.send_replace(true);
            }
        });
    }

    fn record(&self, line: &str) {
        self.state
            .send_modify(|state| state.commands.push(line.to_owned()));
    }

    // A connection served from its HELLO on.
    async fn serve(self, server: DuplexStream) {
        let mut conn = BufReader::new(server);
        let Some(hello) = self.next_line(&mut conn).await else {
            return;
        };
        if !hello.starts_with("HELLO VERSION") {
            return;
        }
        if !self
            .answer(
                &mut conn,
                SamCommand::Hello,
                "HELLO REPLY",
                "RESULT=OK VERSION=3.1",
            )
            .await
        {
            return;
        }
        let Some(command) = self.next_line(&mut conn).await else {
            return;
        };
        let words: Vec<&str> = command.split(' ').collect();
        match words.get(..2) {
            Some(["SESSION", "CREATE"]) => self.session(conn, &command).await,
            Some(["STREAM", "CONNECT"]) => self.stream_connect(conn, &command).await,
            Some(["STREAM", "ACCEPT"]) => self.stream_accept(conn, &command).await,
            Some(["NAMING", "LOOKUP"]) => {
                let mut line = command;
                while self.naming(&mut conn, &line, None).await {
                    match self.next_line(&mut conn).await {
                        Some(next) => line = next,
                        None => return,
                    }
                }
            }
            _ => {}
        }
    }

    async fn next_line(&self, conn: &mut BufReader<DuplexStream>) -> Option<String> {
        let mut line = String::new();
        match conn.read_line(&mut line).await {
            Ok(0) | Err(_) => None,
            Ok(_) => {
                let line = line.trim_end_matches('\n').to_owned();
                self.record(&line);
                Some(line)
            }
        }
    }

    // Sends `words` with `fields`, or the scripted reply. False when the
    // connection is to close.
    async fn answer(
        &self,
        conn: &mut BufReader<DuplexStream>,
        command: SamCommand,
        words: &str,
        fields: &str,
    ) -> bool {
        let mut script = None;
        self.state.send_if_modified(|state| {
            script = state.take_script(command);
            script.is_some()
        });
        let (bytes, open) = match script {
            None if self.state(|state| state.quoted) => {
                (format!("{words} {}\n", quote(fields)).into_bytes(), true)
            }
            None => (format!("{words} {fields}\n").into_bytes(), true),
            Some(Scripted::Result(result)) => {
                let line = format!("{words} RESULT={result}\n");
                if conn.get_mut().write_all(line.as_bytes()).await.is_ok() {
                    let mut rest = Vec::new();
                    let _ = conn.read_to_end(&mut rest).await;
                    self.state
                        .send_modify(|state| state.closed_after_refusal += 1);
                }
                return false;
            }
            Some(Scripted::Raw(bytes)) => (bytes, false),
            Some(Scripted::Line(line)) => (format!("{line}\n").into_bytes(), true),
            Some(Scripted::Hold) => return true,
        };
        let written = conn.get_mut().write_all(&bytes).await.is_ok();
        written && open
    }

    async fn session(self, mut conn: BufReader<DuplexStream>, command: &str) {
        let Some(id) = field(command, "ID") else {
            return;
        };
        if self.state(|state| state.sessions.contains_key(id)) {
            let _ = conn
                .get_mut()
                .write_all(b"SESSION STATUS RESULT=DUPLICATED_ID\n")
                .await;
            return;
        }
        let mut seed = 0;
        self.state.send_modify(|state| {
            state.next_seed += 1;
            seed = state.next_seed;
        });
        let me = destination(seed);
        // A router answers with the session's private keys: the destination
        // followed by an encryption key (256 bytes) and a signing key (32).
        let mut private = destination_bytes(seed);
        private.extend_from_slice(&[0x5a; 256 + 32]);
        let private_keys = base64_encode(&private);
        let fields = format!("RESULT=OK DESTINATION={private_keys}");
        let _ = self
            .state
            .subscribe()
            .wait_for(|state| !state.hold_sessions)
            .await;
        if !self
            .answer(
                &mut conn,
                SamCommand::SessionCreate,
                "SESSION STATUS",
                &fields,
            )
            .await
        {
            return;
        }
        let (ending, mut end) = watch::channel(false);
        self.state.send_modify(|state| {
            state.sessions.insert(
                id.to_owned(),
                FakeSession {
                    destination: me.clone(),
                    private_keys,
                    accepts: VecDeque::new(),
                    ended: ending,
                },
            );
        });
        loop {
            tokio::select! {
                line = self.next_line(&mut conn) => {
                    let Some(line) = line else { break };
                    if !self.naming(&mut conn, &line, Some(&me)).await {
                        break;
                    }
                }
                () = ended(&mut end) => break,
            }
        }
        // The session ends with its control connection, and its waiting
        // accepts with it.
        self.state.send_modify(|state| {
            if let Some(session) = state.sessions.remove(id) {
                session.ended.send_replace(true);
            }
        });
    }

    // Answers a NAMING LOOKUP; false when the connection is to close.
    async fn naming(
        &self,
        conn: &mut BufReader<DuplexStream>,
        line: &str,
        me: Option<&Destination>,
    ) -> bool {
        if !line.starts_with("NAMING LOOKUP ") {
            return false;
        }
        let Some(name) = field(line, "NAME") else {
            return false;
        };
        let fields = match self.state(|state| state.lookup(name, me)) {
            Some(found) => format!("RESULT=OK NAME={name} VALUE={}", found.as_base64()),
            None => format!("RESULT=KEY_NOT_FOUND NAME={name}"),
        };
        self.answer(conn, SamCommand::NamingLookup, "NAMING REPLY", &fields)
            .await
    }

    async fn stream_accept(self, mut conn: BufReader<DuplexStream>, command: &str) {
        let Some(id) = field(command, "ID") else {
            return;
        };
        if !self.state(|state| state.sessions.contains_key(id)) {
            let _ = conn
                .get_mut()
                .write_all(b"STREAM STATUS RESULT=INVALID_ID\n")
                .await;
            return;
        }
        if !self
            .answer(
                &mut conn,
                SamCommand::StreamAccept,
                "STREAM STATUS",
                "RESULT=OK",
            )
            .await
        {
            return;
        }
        if self.state(|state| state.fail_accepts) {
            let _ = conn
                .get_mut()
                .write_all(b"STREAM STATUS RESULT=I2P_ERROR MESSAGE=\"session closed\"\n")
                .await;
            return;
        }
        // Waits for a STREAM CONNECT to the session, unless the session
        // ends or the client closes the accept first.
        let (claim, mut claimed) = oneshot::channel();
        let mut waiting = None;
        self.state.send_modify(|state| {
            state.next_accept += 1;
            let at = state.next_accept;
            if let Some(session) = state.sessions.get_mut(id) {
                session.accepts.push_back(WaitingAccept { id: at, claim });
                waiting = Some(at);
            }
        });
        let Some(at) = waiting else {
            return;
        };
        let outcome = tokio::select! {
            claim = &mut claimed => claim.ok(),
            // The client sends nothing while it waits: any read is its close.
            _ = conn.fill_buf() => None,
        };
        match outcome {
            Some(reply) => {
                let _ = reply.send(conn);
            }
            None => self.state.send_modify(|state| {
                for session in state.sessions.values_mut() {
                    session.accepts.retain(|waiting| waiting.id != at);
                }
            }),
        }
    }

    async fn stream_connect(self, mut conn: BufReader<DuplexStream>, command: &str) {
        let (Some(id), Some(target)) = (field(command, "ID"), field(command, "DESTINATION")) else {
            return;
        };
        let Some((from, from_end)) = self.state(|state| {
            state
                .sessions
                .get(id)
                .map(|session| (session.destination.clone(), session.ended.subscribe()))
        }) else {
            let _ = conn
                .get_mut()
                .write_all(b"STREAM STATUS RESULT=INVALID_ID\n")
                .await;
            return;
        };
        // A scripted refusal or silence needs no peer.
        let scripted = self.state(|state| {
            state.scripted.iter().any(|(kind, script)| {
                *kind == SamCommand::StreamConnect
                    && matches!(script, Scripted::Result(_) | Scripted::Hold)
            })
        });
        if scripted {
            let held = self
                .answer(&mut conn, SamCommand::StreamConnect, "STREAM STATUS", "")
                .await;
            if held {
                // Unanswered until the client goes or its session ends.
                let mut from_end = from_end;
                tokio::select! {
                    _ = conn.fill_buf() => {}
                    () = ended(&mut from_end) => {}
                }
            }
            return;
        }
        // A name or a `.b32.i2p` address is resolved here, as a router
        // does; anything else must be a whole destination.
        let resolved = if target.contains(".i2p") {
            self.state(|state| state.lookup(target, None))
        } else {
            match Destination::from_base64(target) {
                Ok(destination) => Some(destination),
                Err(_) => {
                    let _ = conn
                        .get_mut()
                        .write_all(b"STREAM STATUS RESULT=INVALID_KEY\n")
                        .await;
                    return;
                }
            }
        };
        // The first waiting accept still open takes the stream.
        let accepted = loop {
            let mut next = None;
            self.state.send_modify(|state| {
                next = state
                    .sessions
                    .values_mut()
                    .find(|session| Some(&session.destination) == resolved.as_ref())
                    .and_then(|session| {
                        let waiting = session.accepts.pop_front()?;
                        Some((waiting, session.ended.subscribe()))
                    });
            });
            let Some((waiting, to_end)) = next else {
                break None;
            };
            let (reply, handed) = oneshot::channel();
            if waiting.claim.send(reply).is_err() {
                continue;
            }
            if let Ok(accept) = handed.await {
                break Some((accept, to_end));
            }
        };
        let Some((mut accept, to_end)) = accepted else {
            let _ = conn
                .get_mut()
                .write_all(b"STREAM STATUS RESULT=CANT_REACH_PEER\n")
                .await;
            return;
        };
        if !self
            .answer(
                &mut conn,
                SamCommand::StreamConnect,
                "STREAM STATUS",
                "RESULT=OK",
            )
            .await
        {
            return;
        }
        let peer = format!("{}\n", from.as_base64());
        if accept.get_mut().write_all(peer.as_bytes()).await.is_err() {
            return;
        }
        let (mut from_end, mut to_end) = (from_end, to_end);
        // The stream lives until either side closes it or either session
        // ends.
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut conn, &mut accept) => {}
            () = ended(&mut from_end) => {}
            () = ended(&mut to_end) => {}
        }
    }
}

// Until the session `end` watches ends.
async fn ended(end: &mut watch::Receiver<bool>) {
    let _ = end.wait_for(|ended| *ended).await;
}

// The value of `NAME=value` in a command line.
fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.split(' ')
        .find_map(|word| word.strip_prefix(name)?.strip_prefix('='))
}

/// A bridge double's loopback port.
pub struct SamListening {
    pub addr: std::net::SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl SamListening {
    /// Closes the port: a connection to it is refused from then on.
    pub async fn close(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for SamListening {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct DoubleTransport(SamBridgeDouble);

#[async_trait::async_trait]
impl EndpointTransport for DoubleTransport {
    async fn connect(&self, host: &str, port: u16) -> Result<EndpointStream, TunnelError> {
        let mut reachable = true;
        self.0.state.send_modify(|state| {
            state.connects.push((host.to_owned(), port));
            reachable = !state.unreachable;
        });
        if !reachable {
            return Err(crate::error::saying(format!(
                "the SAM bridge at {host}:{port} is unreachable"
            )));
        }
        let (client, server) = tokio::io::duplex(PIPE);
        tokio::spawn(self.0.clone().serve(server));
        Ok(EndpointStream {
            stream: Box::new(client),
            source: None,
        })
    }
}

/// The SAM leg on a bridge double, as the `I2pLeg` contract suite sees it.
/// Each network is a bridge of its own.
#[derive(Clone, Default)]
pub struct SamNetwork {
    pub bridge: SamBridgeDouble,
}

impl SamNetwork {
    pub fn new() -> Self {
        Self::default()
    }
}

// A SESSION CREATE's tunnel settings, as it named them.
fn session_options(line: &str) -> Option<I2pSessionOptions> {
    let number = |name: &str| field(line, name)?.parse::<i32>().ok();
    Some(I2pSessionOptions {
        inbound: TunnelShape::new(
            number("inbound.quantity")?,
            number("inbound.length")?,
            number("inbound.lengthVariance")?,
        )
        .ok()?,
        outbound: TunnelShape::new(
            number("outbound.quantity")?,
            number("outbound.length")?,
            number("outbound.lengthVariance")?,
        )
        .ok()?,
    })
}

#[async_trait::async_trait]
impl I2pNetwork for SamNetwork {
    fn leg(&self, options: I2pSessionOptions) -> LegUnderTest {
        let leg = I2pTunnelProvider::new(
            SamBridge {
                host: "127.0.0.1".into(),
                port: 7656,
            },
            options,
            self.bridge.transport(),
        );
        LegUnderTest {
            leg: Arc::new(leg.clone()),
            route: Arc::new(leg),
        }
    }
    fn hold_sessions(&self, hold: bool) {
        self.bridge.set_hold_sessions(hold);
    }
    fn set_available(&self, available: bool) {
        self.bridge.set_reachable(available);
    }
    fn add_name(&self, name: &str, destination: Destination) {
        self.bridge.add_name(name, destination);
    }
    fn sessions_asked(&self) -> Vec<I2pSessionOptions> {
        self.bridge.state(|state| {
            state
                .commands()
                .iter()
                .filter(|line| line.starts_with("SESSION CREATE "))
                .map(|line| session_options(line).expect("a SESSION CREATE names its tunnels"))
                .collect()
        })
    }
    async fn accepting(&self, hash: DestHash) {
        self.bridge
            .wait_for(|state| state.waiting_accepts(hash) > 0)
            .await;
    }
    async fn not_accepting(&self, hash: DestHash) {
        self.bridge
            .wait_for(|state| state.waiting_accepts(hash) == 0)
            .await;
    }
    fn end_sessions(&self) {
        self.bridge.drop_sessions();
    }
}

/// Built-in legs on one in-process router network: each address runs the
/// router's real pump, garlic and datagram framing; only tunnels and
/// floodfills are simulated. Nothing is opened on the host.
#[derive(Default)]
pub struct BuiltInNetwork(weaver_i2p_router::address::loopback::Network);

impl BuiltInNetwork {
    pub fn new() -> Self {
        Self::default()
    }

    /// A leg of its own on the network, its session up.
    pub async fn leg(&self) -> super::BuiltInLeg {
        use crate::provider::TunnelProvider as _;
        let leg = super::BuiltInLeg::new(self.0.handle(), I2pSessionOptions::default())
            .expect("a built-in leg on the loopback network");
        leg.prepare()
            .await
            .expect("a session on the loopback network");
        leg
    }

    /// Waits until the address at `hash` has a listener open.
    pub async fn accepting(&self, hash: DestHash) {
        self.0.accepting(hash, true).await;
    }
}
