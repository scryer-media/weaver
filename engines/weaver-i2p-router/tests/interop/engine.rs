// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Only built as an explicit private-network test. Compile exactly the
//! router's test sources so production stays on its own immutable net ID.
#![forbid(unsafe_code)]
#![recursion_limit = "256"]

#[path = "../../src/lib.rs"]
pub mod router;
pub use router::*;
mod compare;
mod demand;
mod faults;
mod store;

use aws_lc_rs::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY as SHA1, SHA256, digest};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tcp::tests::{
    LabRouter,
    torrent::{
        Peer,
        multi::{self, contract::Harness},
    },
};
use weaver_server_net_runtime::proxies::{PathBridge, network_runtime::torrent::TorrentProvider};
use weaver_server_torrents::torrents::net::{LegKind, LegNames, LegSockets, tracker_client};
use weaver_torrent::{AddTorrent, AddTorrentOptions, Session, SessionOptions};
use weaver_tunnel::{
    i2p::{Destination, SessionState, contract::I2pNetwork},
    pipe::{Dialer, Naming, Purpose, SessionHop},
};

/// One file of `length` bytes in pieces of `piece` bytes. The far side's
/// `SHAPE` command takes the same two numbers.
#[derive(Clone, Copy)]
struct Payload {
    length: usize,
    piece: usize,
}

const SMALL: Payload = Payload {
    length: 32768,
    piece: 16384,
};
const LARGE: Payload = Payload {
    length: 64 << 20,
    piece: 4 << 20,
};

/// The bytes at `offset`, as `peer.py` derives them: SHA-256 of a label and
/// the big-endian index of each 32-byte chunk.
fn content(offset: usize, size: usize) -> Vec<u8> {
    assert!(offset.is_multiple_of(32) && size.is_multiple_of(32));
    let mut bytes = Vec::with_capacity(size);
    for chunk in offset / 32..(offset + size) / 32 {
        let mut label = b"weaver-lab".to_vec();
        label.extend_from_slice(&(chunk as u64).to_be_bytes());
        bytes.extend_from_slice(digest(&SHA256, &label).as_ref());
    }
    bytes
}

impl Payload {
    fn metainfo(self) -> Vec<u8> {
        let count = self.length.div_ceil(self.piece);
        let mut bytes = format!(
            "d8:announce27:http://tracker.i2p/announce4:infod6:lengthi{}e4:name8:lab.data12:piece lengthi{}e6:pieces{}:",
            self.length,
            self.piece,
            20 * count
        )
        .into_bytes();
        for index in 0..count {
            let start = index * self.piece;
            let size = self.piece.min(self.length - start);
            bytes.extend_from_slice(digest(&SHA1, &content(start, size)).as_ref());
        }
        bytes.extend_from_slice(b"ee");
        bytes
    }

    fn sha256(self) -> String {
        let mut whole = Context::new(&SHA256);
        whole.update(&content(0, self.length));
        hex::encode(whole.finish())
    }
}

/// The setting `name` of a run, `unset` where there is none.
fn setting<T>(name: &str, unset: &str, named: impl Fn(&str) -> Option<T>) -> T {
    let value = std::env::var(name).unwrap_or_else(|_| unset.into());
    named(&value).unwrap_or_else(|| panic!("unknown {name} {value}"))
}

/// Which streams `LAB_BULK` runs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phases {
    All,
    /// Only the ones the other routers open to Weaver.
    Accept,
    /// Only the ones Weaver opens.
    Dial,
}

impl Phases {
    fn named(name: &str) -> Option<Self> {
        match name {
            "" => Some(Self::All),
            "accept" => Some(Self::Accept),
            "dial" => Some(Self::Dial),
            _ => None,
        }
    }
}

/// Which way a bulk stream carries its payload, seen from the side that
/// opened it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Op {
    Write,
    Read,
}

impl Op {
    fn named(name: &str) -> Option<Self> {
        match name {
            "W" => Some(Self::Write),
            "R" => Some(Self::Read),
            _ => None,
        }
    }

    /// Its byte in a stream's header, and its letter in a command.
    fn byte(self) -> u8 {
        match self {
            Self::Write => b'W',
            Self::Read => b'R',
        }
    }
}

impl std::fmt::Display for Op {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.byte() as char)
    }
}

/// What the lab's links ride on.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Transport {
    Ntcp2,
    Ssu2,
}

impl Transport {
    fn named(name: &str) -> Option<Self> {
        match name {
            "ntcp2" => Some(Self::Ntcp2),
            "ssu2" => Some(Self::Ssu2),
            _ => None,
        }
    }
}

/// A wall-clock edge of a measured cell, to join with CPU samples taken
/// outside the process.
fn mark(label: &str, edge: &str) {
    let ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    eprintln!("CELL {label} {edge} {ms}");
}

fn rate(client: impl std::fmt::Display, direction: &str, bytes: usize, took: Duration) {
    let secs = took.as_secs_f64();
    eprintln!(
        "RESULT {client} {direction} bytes={bytes} secs={secs:.1} rate_kib_s={:.1}",
        bytes as f64 / 1024.0 / secs
    );
}

async fn expect(peer: &mut Peer, expected: &str) {
    expect_watched(peer, &mut [], expected).await
}

async fn expect_watched(peer: &mut Peer, others: &mut [&mut Peer], expected: &str) {
    assert_eq!(reply(peer, others).await, expected);
    eprintln!("SAM {expected}");
}

/// Fails the test with the error line a peer prints before it exits.
async fn ended<T>(peer: &mut Peer) -> T {
    let status = peer.child.wait().await;
    eprintln!("SAM peer exited: {status:?}");
    loop {
        // At EOF `line` fails on its own: the peer printed no error line.
        if let Some(error) = peer.line().await.strip_prefix("ERROR ") {
            panic!("{error}");
        }
    }
}

/// Runs `work` while watching the peers' processes, as the router's own
/// torrent test does: a peer that exits first fails the test with its own
/// error line instead of leaving `work` waiting on it.
async fn watched<T>(work: impl Future<Output = T>, peers: &mut [&mut Peer]) -> T {
    if peers.is_empty() {
        return work.await;
    }
    let exited = {
        let exits =
            futures::future::select_all(peers.iter_mut().map(|peer| Box::pin(peer.child.wait())));
        tokio::select! {
            out = work => return out,
            (_, index, _) = exits => index,
        }
    };
    ended(&mut *peers[exited]).await
}

/// The peer's next line while the others are watched. An error line fails
/// the test with its text.
async fn reply(peer: &mut Peer, others: &mut [&mut Peer]) -> String {
    let line = watched(peer.line(), others).await;
    if let Some(error) = line.strip_prefix("ERROR ") {
        panic!("{error}");
    }
    line
}

/// The newest reports of what held the streams, for the report each cell
/// prints when it ends or fails.
static HELD: std::sync::Mutex<std::collections::VecDeque<String>> =
    std::sync::Mutex::new(std::collections::VecDeque::new());
const KEPT_HELD: usize = 256;

/// The lab's clock and random source. It keeps each report of what held the
/// router's streams, and prints it as it comes with
/// `WEAVER_I2P_TRACE_LIMITS=1`.
#[derive(Clone)]
struct Watched {
    lab: tcp::tests::Lab,
    live: bool,
}

impl Watched {
    fn new() -> Self {
        Self {
            lab: tcp::tests::Lab,
            live: std::env::var_os("WEAVER_I2P_TRACE_LIMITS").is_some_and(|on| on == "1"),
        }
    }
}

impl Env for Watched {
    fn now(&self) -> Instant {
        self.lab.now()
    }
    fn wall(&self) -> std::time::SystemTime {
        self.lab.wall()
    }
    fn fill(&mut self, bytes: &mut [u8]) {
        self.lab.fill(bytes)
    }
    fn emit(&self, event: &events::Event) {
        if let events::Event::Stream(events::Stream::Held { limit, ms }) = event {
            let line = format!("limit={limit:?} ms={ms}");
            if self.live {
                eprintln!("{line}");
            }
            let mut kept = HELD.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if kept.len() == KEPT_HELD {
                kept.pop_front();
            }
            kept.push_back(line);
        }
    }
}

/// Stream events, drops by reason and what held the streams since the last
/// report.
fn report(label: &str, s: &driver::Diagnostics) {
    eprintln!("EVENTS {:?}", s.stream_events);
    let drops = driver::metrics::DropReason::ALL.map(|reason| (reason, s.drops.get(reason)));
    eprintln!("DROPS {label} {drops:?}");
    let discards = driver::metrics::Discard::ALL.map(|reason| {
        (
            reason,
            s.discards.messages(reason),
            s.discards.bytes(reason),
        )
    });
    eprintln!("DISCARDS {label} {discards:?}");
    let mut kept = HELD.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    eprintln!("LIMITS {label} newest={}", kept.len());
    for line in kept.drain(..) {
        eprintln!("{line}");
    }
}

/// Prints the report when the test fails while it is held.
struct OnFailure(tokio::sync::watch::Receiver<driver::Diagnostics>);

impl Drop for OnFailure {
    fn drop(&mut self) {
        if std::thread::panicking() {
            report("failed", &self.0.borrow());
        }
    }
}

/// The router a kill reports on: the newest one handed to `report_on_term`.
#[cfg(unix)]
static WATCHED: std::sync::Mutex<Option<tokio::sync::watch::Receiver<driver::Diagnostics>>> =
    std::sync::Mutex::new(None);

/// Prints the report when the lab batch ends this process at a cell's
/// budget, then exits as `timeout` would. A killed run otherwise leaves no
/// counters or stream limits. A later router replaces an earlier one.
#[cfg(unix)]
fn report_on_term(diagnostics: tokio::sync::watch::Receiver<driver::Diagnostics>) {
    use tokio::signal::unix::{SignalKind, signal};
    static ONCE: std::sync::Once = std::sync::Once::new();
    *WATCHED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(diagnostics);
    ONCE.call_once(|| {
        let mut term = signal(SignalKind::terminate()).unwrap();
        tokio::spawn(async move {
            term.recv().await;
            let watched = WATCHED
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take();
            if let Some(diagnostics) = watched {
                report("killed", &diagnostics.borrow());
            }
            std::process::exit(124);
        });
    });
}

/// The lab batch ends a process by a signal this host does not have.
#[cfg(not(unix))]
fn report_on_term(_diagnostics: tokio::sync::watch::Receiver<driver::Diagnostics>) {}

/// What a far-side process listens for next.
enum Listen<'a> {
    /// The streams of a leecher.
    Seed,
    /// One announce.
    Announce,
    /// One announce, answered with this peer's destination.
    AnnounceWith(&'a Destination),
}

async fn listen(peer: &mut Peer, what: Listen<'_>) {
    match what {
        Listen::Seed => peer.command("SEED").await,
        Listen::Announce => peer.command("ANNOUNCE").await,
        Listen::AnnounceWith(seeder) => {
            peer.command(&format!("ANNOUNCE {}", seeder.as_base64()))
                .await;
        }
    }
    expect(peer, "ACCEPTING").await;
}

async fn announced(
    peer: &mut Peer,
    torrent: &weaver_torrent::ManagedTorrent,
    client: LabRouter,
    event: &str,
    left: usize,
) {
    eprintln!("{client} awaiting {event} left={left}");
    expect(peer, &format!("EVENT {event} {left}")).await;
    expect(peer, "OK").await;
    let mut state = torrent.tracker_status().unwrap().subscribe();
    let rows = state
        .wait_for(|rows| rows.len() == 1 && !rows[0].in_flight && rows[0].last.is_some())
        .await
        .unwrap();
    if let Err(error) = &rows[0].last.as_ref().unwrap().result {
        panic!("{client} {event} was not acknowledged: {:?}", error.kind);
    }
    eprintln!("{client} acknowledged {event} left={left}");
}

/// The reference router a `LAB_CLIENTS` entry names: one of the two whose
/// SAM bridge `lab.py peer` reaches.
fn lab_client(name: &str) -> LabRouter {
    match name.parse() {
        Ok(router @ (LabRouter::I2pd | LabRouter::Java)) => router,
        Ok(LabRouter::East | LabRouter::West | LabRouter::North) | Err(_) => {
            panic!("unknown LAB_CLIENTS entry {name}")
        }
    }
}

/// The clients `LAB_CLIENTS` names, both without it.
fn lab_clients() -> Vec<LabRouter> {
    std::env::var("LAB_CLIENTS")
        .as_deref()
        .unwrap_or("i2pd,java")
        .split(',')
        .map(lab_client)
        .collect()
}

async fn endpoint(client: LabRouter) -> (Peer, Destination) {
    let mut peer = Peer::start(client).await;
    let ready = peer.line().await;
    let remote = Destination::from_base64(ready.strip_prefix("READY ").unwrap()).unwrap();
    if client == LabRouter::Java {
        Peer::published(&remote.hash()).await;
    }
    (peer, remote)
}

async fn job(
    handle: address::RouterHandle,
    client: LabRouter,
    mut health: tokio::sync::watch::Receiver<driver::Diagnostics>,
    payload: Payload,
    jobs: usize,
) -> DestHash {
    let harness = Harness::new(handle);
    // What the router counted of its streams, drops and discards, printed
    // if this job fails: a reference peer's error line says nothing of it.
    let _report = OnFailure(health.clone());
    // A resumed seed may immediately redial an old swarm peer. A tracker
    // needs its own destination so that dial cannot consume its HTTP accept.
    let ((mut peer, remote), (mut swarm, seeder)) =
        tokio::join!(endpoint(client), endpoint(client));
    assert!(seeder.hash() != remote.hash());
    harness.add_name("tracker.i2p", remote);
    let options = weaver_tunnel::i2p::I2pSessionOptions::default();
    for shape in [options.inbound, options.outbound] {
        assert!(shape == weaver_tunnel::i2p::TunnelShape::new(3, 3, 0).unwrap());
    }
    let built_in = harness.leg(options);
    let stage: Arc<dyn Dialer> = Arc::new(SessionHop {
        sockets: Default::default(),
        capacity: Default::default(),
        activity: Default::default(),
        id: 1,
        provider: built_in.route.clone(),
        inner: Arc::new(weaver_tunnel::test_support::loopback::egress(
            1,
            Duration::from_secs(30),
        )),
        transport: None,
        path: Default::default(),
        endpoint: None,
        timeout: Duration::from_secs(90),
        naming: Naming::I2pOnly,
        tunnel_dns: Vec::new(),
        resolver: None,
        forwarding: Default::default(),
        failure: Default::default(),
    });
    stage.prepare().await.unwrap();
    let local = match &*built_in.leg.session_state().borrow() {
        SessionState::Up(local) => local.destination.as_base64().to_owned(),
        _ => panic!("session did not prepare"),
    };
    eprintln!("{client} built-in address ready");
    // Every job's destination must be up concurrently. Two exploratory
    // paths plus three paths per destination, in each direction.
    let full = 2 + 3 * jobs;
    health
        .wait_for(|s| s.builds.inbound >= full && s.builds.outbound >= full)
        .await
        .unwrap();
    eprintln!("{client} full pools observed");
    let path = PathBridge::onto(Arc::new(TorrentProvider::new(
        stage.clone(),
        Purpose::TorrentHttp,
    )))
    .unwrap();
    let clients =
        tracker_client(&LegKind::Ladder, stage.clone(), Some(path.clone()), None).unwrap();
    let factory = Arc::new(LegSockets::new(stage.clone(), &LegKind::Ladder));
    let dir = tempfile::tempdir().unwrap();
    let start = || async {
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                disable_pex: true,
                disable_local_service_discovery: true,
                resolver: Some(Arc::new(LegNames(stage.clone()))),
                http_client: Some(clients.clone()),
                ..SessionOptions::new(factory.clone())
            },
        )
        .await
        .unwrap();
        let torrent = session
            .add_torrent(
                AddTorrent::from_bytes(payload.metainfo()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        (session, torrent)
    };
    let shape = format!("SHAPE {} {}", payload.length, payload.piece);
    for side in [&mut peer, &mut swarm] {
        side.command(&shape).await;
        expect(side, "OK").await;
    }
    let whole = payload.sha256();
    listen(&mut swarm, Listen::Seed).await;
    listen(&mut peer, Listen::AnnounceWith(&seeder)).await;
    let started = Instant::now();
    eprintln!("{client} leeching from its SAM seed");
    let (session, torrent) = start().await;
    announced(&mut peer, &torrent, client, "started", payload.length).await;
    expect(&mut swarm, "OK").await;
    listen(&mut peer, Listen::Announce).await;
    torrent.wait_until_completed().await.unwrap();
    rate(client, "leech", payload.length, started.elapsed());
    announced(&mut peer, &torrent, client, "completed", 0).await;
    let bytes = tokio::fs::read(dir.path().join("lab.data")).await.unwrap();
    assert_eq!(bytes.len(), payload.length);
    let mut received = Context::new(&SHA256);
    received.update(&bytes);
    assert_eq!(hex::encode(received.finish()), whole);
    eprintln!("RESULT {client} leech sha256={whole} matches");
    drop(bytes);
    let started = Instant::now();
    eprintln!("{client} fetching from the built-in seed");
    swarm.command(&format!("FETCH {local}")).await;
    expect(&mut swarm, &format!("FETCHED {whole}")).await;
    rate(client, "seed", payload.length, started.elapsed());
    expect(&mut swarm, "OK").await;
    swarm.command("QUIT").await;
    assert!(swarm.child.wait().await.unwrap().success());
    listen(&mut peer, Listen::Announce).await;
    session.pause(&torrent).await.unwrap();
    announced(&mut peer, &torrent, client, "stopped", 0).await;
    listen(&mut peer, Listen::Announce).await;
    session.unpause(&torrent).await.unwrap();
    announced(&mut peer, &torrent, client, "started", 0).await;
    listen(&mut peer, Listen::Announce).await;
    session.stop().await;
    announced(&mut peer, &torrent, client, "stopped", 0).await;
    drop(torrent);
    drop(session);
    listen(&mut peer, Listen::Announce).await;
    let (session, torrent) = start().await;
    torrent.wait_until_completed().await.unwrap();
    announced(&mut peer, &torrent, client, "started", 0).await;
    listen(&mut peer, Listen::Announce).await;
    session.stop().await;
    announced(&mut peer, &torrent, client, "stopped", 0).await;
    peer.command("QUIT").await;
    assert!(peer.child.wait().await.unwrap().success());
    path.revoke().await;
    built_in.route.shutdown().await;
    Destination::from_base64(&local).unwrap().hash()
}

#[tokio::test]
#[ignore = "only the isolated up-multi lab on network 77"]
async fn private_jobs() {
    private(SMALL).await
}

#[tokio::test]
#[ignore = "only the isolated up-multi lab on network 77"]
async fn private_jobs_64mib() {
    private(LARGE).await
}

/// One client's job alone, `LAB_CLIENTS=java` or `LAB_CLIENTS=i2pd`, with
/// a payload short enough to seed within minutes at the rate it measures.
#[tokio::test]
#[ignore = "only the isolated up-load lab on network 77"]
async fn private_job_8mib() {
    private(Payload {
        length: 8 << 20,
        piece: 1 << 20,
    })
    .await
}

/// Bytes one bulk transfer moves through one stream.
const BULK: usize = 16 << 20;

/// One stream without BitTorrent: Weaver writes `BULK` bytes to a SAM sink
/// on each router and reads `BULK` back, then the other router's SAM
/// session does the same with matching three-hop tunnels.
#[tokio::test]
#[ignore = "only the isolated up-load lab on network 77"]
async fn private_stream_bulk() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    assert_eq!(NETWORK, 77);
    let fixture = Arc::new(store::Fixture::open().await);
    let control = driver::Configured::new(
        lab_net().await,
        fixture.clone(),
        fixture.clone(),
        driver::Settings::default(),
    )
    .unwrap()
    .serve_guarded(Watched::new(), fixture.signers(), ())
    .await
    .unwrap();
    let mut state = control.diagnostics();
    let _report = OnFailure(control.diagnostics());
    report_on_term(control.diagnostics());
    let mut changes = control.diagnostics();
    let watcher = tokio::spawn(async move {
        let mut last = None;
        while changes.changed().await.is_ok() {
            let s = changes.borrow_and_update();
            let now = (
                s.state,
                s.tcp_links,
                s.udp_links,
                s.builds.success,
                s.builds.rejected,
                s.builds.timeout,
                s.builds.inbound,
                s.builds.outbound,
                s.sent_bytes >> 20,
                s.stream_resend_bytes >> 10,
                (
                    s.dropped_messages,
                    s.streams.discarded,
                    s.memory.classes.map(|c| (c.used >> 10, c.refusals)),
                ),
            );
            if last != Some(now) {
                let unix = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                eprintln!(
                    "state unix={unix} (state, tcp, udp, built, rejected, expired, inbound, outbound, sent_mib, stream_resent_kib, dropped, stream_discarded_bytes, memory_kib_and_refusals) {now:?}"
                );
                last = Some(now);
            }
        }
    });
    // Exploratory paths first: an address opened before them can time out.
    state
        .wait_for(|s| s.builds.inbound >= 2 && s.builds.outbound >= 2)
        .await
        .unwrap();
    let shape = address::Shape {
        quantity: 3,
        length: 3,
        variance: 0,
    };
    let address = control
        .handle()
        .open_address(address::Options {
            inbound: shape,
            outbound: shape,
        })
        .await
        .unwrap();
    state
        .wait_for(|s| s.builds.inbound >= 5 && s.builds.outbound >= 5)
        .await
        .unwrap();
    let counters = || {
        let s = control.diagnostics().borrow().clone();
        (
            s.sent_bytes,
            s.stream_resend_bytes,
            s.udp_links,
            s.tcp_links,
            s.streams.queued,
            s.streams.received,
            s.stream_events.standalone_acks,
        )
    };
    let data = content(0, BULK);
    // LAB_BULK=accept runs only the streams the other routers open to
    // Weaver, as a torrent leecher does; LAB_BULK=dial only Weaver's.
    let phases = setting("LAB_BULK", "", Phases::named);
    if phases != Phases::Dial {
        let mut listener = address.listen().await.unwrap();
        let local = Destination::from_bytes(address.local().unwrap().0).unwrap();
        // A lab-only identity, printed to find its record in the routers' logs.
        eprintln!(
            "WEAVER dest {}",
            hex::encode(address.local().unwrap().1.as_bytes())
        );
        // The other routers find this address only through a floodfill.
        Peer::published(&address.local().unwrap().1).await;
        // "M" is the peer's own zero-hop session, as a torrent leecher's
        // swarm session: it learns this address from a stream Weaver opens
        // to it first, as the leecher does when Weaver leeches from it.
        // LAB_ACCEPT_HOPS=0 or 3 opens each stream from a fresh session
        // instead, which must find this address at a floodfill.
        let hops = std::env::var("LAB_ACCEPT_HOPS").unwrap_or_else(|_| "M".into());
        let clients = lab_clients();
        let ops = [(Op::Read, hops.as_str()), (Op::Write, hops.as_str())];
        let plan = [LabRouter::I2pd, LabRouter::Java].map(|router| (router, &ops[..]));
        for (router, ops) in plan {
            if !clients.contains(&router) {
                continue;
            }
            let (mut origin, remote) = endpoint(router).await;
            if router == LabRouter::I2pd {
                Peer::published(&remote.hash()).await;
            }
            origin.command("SINK").await;
            expect(&mut origin, "ACCEPTING").await;
            let warm = async {
                let mut warm = address
                    .connect_first(
                        remote.hash(),
                        0,
                        weaver_i2p_proto::session::Caller::SHARED,
                        weaver_i2p_proto::session::FirstBytes::NONE,
                    )
                    .await
                    .unwrap()
                    .stream;
                let mut header = vec![b'W'];
                header.extend_from_slice(&1024u64.to_be_bytes());
                header.extend_from_slice(&content(0, 1024));
                warm.write_all(&header).await.unwrap();
                warm.flush().await.unwrap();
                let mut ack = [0];
                warm.read_exact(&mut ack).await.unwrap();
                assert_eq!(&ack, b"+");
            };
            watched(warm, &mut [&mut origin]).await;
            expect(&mut origin, "SUNK W").await;
            expect(&mut origin, "OK").await;
            for &(op, hops) in ops {
                origin
                    .command(&format!("ORIGIN {op} {BULK} {} {hops}", local.as_base64()))
                    .await;
                let (_, opened) = watched(listener.accept(), &mut [&mut origin])
                    .await
                    .unwrap();
                let before = counters();
                mark(&format!("{router}-{op}"), "start");
                let mut stream = opened.stream;
                let transfer = async {
                    let mut header = [0; 9];
                    stream.read_exact(&mut header).await.unwrap();
                    assert_eq!(header[0], op.byte());
                    assert_eq!(
                        u64::from_be_bytes(header[1..].try_into().unwrap()),
                        BULK as u64
                    );
                    if op == Op::Read {
                        stream.write_all(&data).await.unwrap();
                        stream.flush().await.unwrap();
                        let mut ack = [0];
                        stream.read_exact(&mut ack).await.unwrap();
                        assert_eq!(&ack, b"+");
                    } else {
                        let mut got = vec![0; BULK];
                        stream.read_exact(&mut got).await.unwrap();
                        assert!(got == data, "bulk bytes differ");
                        stream.write_all(b"+").await.unwrap();
                        stream.flush().await.unwrap();
                    }
                };
                watched(transfer, &mut [&mut origin]).await;
                let moved = reply(&mut origin, &mut []).await;
                mark(&format!("{router}-{op}"), "end");
                let secs: f64 = moved.strip_prefix("MOVED ").unwrap().parse().unwrap();
                let after = counters();
                let label = if op == Op::Read {
                    format!("weaver->{router} accepted hops={hops}")
                } else {
                    format!("{router}->weaver dialled hops={hops}")
                };
                eprintln!(
                    "RESULT {label} bulk bytes={BULK} secs={secs:.1} rate_kib_s={:.1} sent_bytes={} stream_resend_bytes={}",
                    BULK as f64 / 1024.0 / secs,
                    after.0 - before.0,
                    after.1 - before.1
                );
                report(&label, &control.diagnostics().borrow());
                eprintln!(
                    "STREAM_BYTES {label} queued={} received={} standalone_acks={}",
                    after.4 - before.4,
                    after.5 - before.5,
                    after.6 - before.6
                );
                drop(stream);
            }
            origin.command("QUIT").await;
            assert!(origin.child.wait().await.unwrap().success());
        }
    }
    let pairs: &[_] = if phases == Phases::Accept {
        &[]
    } else {
        &[
            (LabRouter::Java, LabRouter::I2pd),
            (LabRouter::I2pd, LabRouter::Java),
        ]
    };
    // LAB_SINKS limits the receivers, LAB_OPS the directions (W sends to
    // the sink), and LAB_REFERENCE_FIRST=1 runs the other reference
    // before Weaver, so two runs give each pair in ABBA order.
    let sinks: Vec<LabRouter> = std::env::var("LAB_SINKS")
        .as_deref()
        .unwrap_or("java,i2pd")
        .split(',')
        .map(|name| name.parse().unwrap_or_else(|error| panic!("{error}")))
        .collect();
    let dial_ops: Vec<Op> = setting("LAB_OPS", "W,R", |names| {
        names.split(',').map(Op::named).collect()
    });
    let reference_first = std::env::var("LAB_REFERENCE_FIRST").as_deref() == Ok("1");
    let order: &[bool] = if reference_first {
        &[false, true]
    } else {
        &[true, false]
    };
    for &(sink_router, other) in pairs {
        if !sinks.contains(&sink_router) {
            continue;
        }
        let (mut sink, remote) = endpoint(sink_router).await;
        if sink_router == LabRouter::I2pd {
            Peer::published(&remote.hash()).await;
        }
        let target = remote.hash();
        let mut origin = Peer::start(other).await;
        assert!(origin.line().await.starts_with("READY "));
        for &weaver in order {
            if weaver {
                for op in [Op::Write, Op::Read] {
                    if !dial_ops.contains(&op) {
                        continue;
                    }
                    sink.command("SINK").await;
                    expect_watched(&mut sink, &mut [&mut origin], "ACCEPTING").await;
                    let before = counters();
                    let mut stream = watched(
                        address.connect_first(
                            target,
                            0,
                            weaver_i2p_proto::session::Caller::SHARED,
                            weaver_i2p_proto::session::FirstBytes::NONE,
                        ),
                        &mut [&mut sink, &mut origin],
                    )
                    .await
                    .unwrap()
                    .stream;
                    let started = Instant::now();
                    let cell = format!("weaver-{sink_router}-{op}");
                    mark(&cell, "start");
                    let transfer = async {
                        let mut header = vec![op.byte()];
                        header.extend_from_slice(&(BULK as u64).to_be_bytes());
                        stream.write_all(&header).await.unwrap();
                        let mut ack = [0];
                        if op == Op::Write {
                            stream.write_all(&data).await.unwrap();
                            stream.flush().await.unwrap();
                            stream.read_exact(&mut ack).await.unwrap();
                            assert_eq!(&ack, b"+");
                        } else {
                            stream.flush().await.unwrap();
                            let mut got = vec![0; BULK];
                            stream.read_exact(&mut got).await.unwrap();
                            assert!(got == data, "bulk bytes differ");
                            stream.write_all(b"+").await.unwrap();
                            stream.flush().await.unwrap();
                        }
                    };
                    watched(transfer, &mut [&mut sink, &mut origin]).await;
                    let took = started.elapsed();
                    mark(&cell, "end");
                    let sunk = format!("SUNK {op}");
                    expect_watched(&mut sink, &mut [&mut origin], &sunk).await;
                    expect_watched(&mut sink, &mut [&mut origin], "OK").await;
                    let after = counters();
                    let label = if op == Op::Write {
                        format!("weaver->{sink_router}")
                    } else {
                        format!("{sink_router}->weaver")
                    };
                    rate(&label, "bulk", BULK, took);
                    eprintln!(
                        "BULK {label} sent_bytes={} stream_resend_bytes={} udp_links={} tcp_links={}",
                        after.0 - before.0,
                        after.1 - before.1,
                        after.2,
                        after.3
                    );
                    report(&label, &control.diagnostics().borrow());
                    eprintln!(
                        "STREAM_BYTES {label} queued={} received={} standalone_acks={}",
                        after.4 - before.4,
                        after.5 - before.5,
                        after.6 - before.6
                    );
                    drop(stream);
                }
            } else {
                for op in [Op::Write, Op::Read] {
                    if !dial_ops.contains(&op) {
                        continue;
                    }
                    sink.command("SINK").await;
                    expect_watched(&mut sink, &mut [&mut origin], "ACCEPTING").await;
                    origin
                        .command(&format!("ORIGIN {op} {BULK} {}", remote.as_base64()))
                        .await;
                    mark(&format!("{other}-{sink_router}-{op}"), "start");
                    let moved = reply(&mut origin, &mut [&mut sink]).await;
                    mark(&format!("{other}-{sink_router}-{op}"), "end");
                    let sunk = format!("SUNK {op}");
                    expect_watched(&mut sink, &mut [&mut origin], &sunk).await;
                    expect_watched(&mut sink, &mut [&mut origin], "OK").await;
                    let secs: f64 = moved.strip_prefix("MOVED ").unwrap().parse().unwrap();
                    let label = if op == Op::Write {
                        format!("{other}->{sink_router}")
                    } else {
                        format!("{sink_router}->{other}")
                    };
                    eprintln!(
                        "RESULT {label} bulk bytes={BULK} secs={secs:.1} rate_kib_s={:.1}",
                        BULK as f64 / 1024.0 / secs
                    );
                }
            }
        }
        for side in [&mut origin, &mut sink] {
            side.command("QUIT").await;
            assert!(side.child.wait().await.unwrap().success());
        }
    }
    watcher.abort();
    control.shutdown().await.unwrap();
}

/// SSU2 payload limit for `LAB_TRANSPORT=ssu2`, where every link is SSU2.
const SSU2_MTU: u16 = 1360;

/// The lab's routers over NTCP2, or with `LAB_TRANSPORT=ssu2` over SSU2
/// only: the SSU2 fixture refuses every TCP connect.
async fn lab_net() -> Arc<dyn RouterNet> {
    let fixtures: Vec<_> = tokio::task::spawn_blocking(|| multi::fixtures().collect())
        .await
        .unwrap();
    let ssu2 = match setting("LAB_TRANSPORT", "ntcp2", Transport::named) {
        Transport::Ntcp2 => false,
        Transport::Ssu2 => true,
    };
    let mut peers = std::collections::HashMap::new();
    for (router, endpoint, (net, _)) in fixtures {
        let net = if ssu2 {
            let child = tokio::process::Command::new("python3")
                .current_dir(
                    env!("CARGO_MANIFEST_DIR")
                        .rsplit_once("/tests/interop")
                        .unwrap()
                        .0,
                )
                .args(["-B", "tests/interop/lab.py", "udp", router.name()])
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            udp::fixture::via(endpoint, child, SSU2_MTU, udp::fixture::Carrier::Sidecar)
                .await
                .unwrap()
                .0
        } else {
            net
        };
        peers.insert(endpoint, net);
    }
    multi::private_net(peers, ssu2.then_some(SSU2_MTU))
}

async fn private(payload: Payload) {
    assert_eq!(NETWORK, 77);
    let fixture = Arc::new(store::Fixture::open().await);
    let start = || async {
        let net = lab_net().await;
        driver::Configured::new(
            net,
            fixture.clone(),
            fixture.clone(),
            driver::Settings::default(),
        )
        .unwrap()
        .serve_guarded(Watched::new(), fixture.signers(), ())
        .await
        .unwrap()
    };
    let control = start().await;
    let mut state = control.diagnostics();
    let watch = async {
        let mut last = None;
        while state.changed().await.is_ok() {
            let s = state.borrow_and_update();
            let now = (
                s.state,
                s.known_routers,
                s.tcp_links,
                s.udp_links,
                s.builds.success,
                s.builds.rejected,
                s.builds.timeout,
                s.builds.inbound,
                s.builds.outbound,
                s.builds.attempted,
                s.builds.other_errors,
                (s.sent_bytes >> 20, s.stream_resend_bytes >> 20),
            );
            if last != Some(now) {
                let unix = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                eprintln!(
                    "state unix={unix} (state, known, tcp, udp, built, rejected, expired, inbound, outbound, attempted, other, sent_mib, stream_resent_mib) {now:?}"
                );
                last = Some(now);
            }
        }
        panic!("driver exited during transfer");
    };
    let handle = control.handle();
    let clients = lab_clients();
    let jobs = clients.iter().map(|&client| {
        job(
            handle.clone(),
            client,
            control.diagnostics(),
            payload,
            clients.len(),
        )
    });
    let hashes = tokio::select! {
        _ = watch => unreachable!(),
        hashes = futures::future::join_all(jobs) => hashes
    };
    assert!(hashes.len() < 2 || hashes[0] != hashes[1]);
    let snapshot = control.diagnostics().borrow().clone();
    eprintln!(
        "RESULT builds attempted={} success={} rejected={} expired={} other={} tcp_links={} udp_links={}",
        snapshot.builds.attempted,
        snapshot.builds.success,
        snapshot.builds.rejected,
        snapshot.builds.timeout,
        snapshot.builds.other_errors,
        snapshot.tcp_links,
        snapshot.udp_links
    );
    assert_eq!(snapshot.bootstrap.imported, 5);
    assert!(snapshot.builds.success >= 8 * clients.len() as u64);
    control.shutdown().await.unwrap();
    let previous = fixture.load_identity().await.unwrap().unwrap();
    assert!(previous.last_shutdown_at.is_some());
    let again = start().await;
    assert!(again.diagnostics().borrow().known_routers >= 5);
    assert!(fixture.load_identity().await.unwrap().unwrap().keys == previous.keys);
    again.shutdown().await.unwrap();
}
