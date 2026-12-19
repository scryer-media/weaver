// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;

use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot, watch};
use tokio::time::Instant;
use weaver_torrent::network::{DestHash, I2pEndpoint};
use weaver_tunnel::TunnelError;
use weaver_tunnel::i2p::fixture::destination;
use weaver_tunnel::i2p::{
    Destination, I2pLeg, LocalSession, Peer, SESSION_RETRY_FIRST, SessionState,
};
use weaver_tunnel::pipe::{DialError, Dialed, DialedStream, InboundListener, PeerIdentity};

use super::LegI2p;

type Arrival = Result<(Dialed, Option<PeerIdentity>), TunnelError>;

// What a test drives and reads of a fake leg, apart from the leg itself so
// the test can let the leg go.
struct Controls {
    state: watch::Sender<SessionState>,
    generations: AtomicU64,
    // While true, a listen fails.
    refuse: AtomicBool,
    // When each listen was asked for.
    listens: watch::Sender<Vec<Instant>>,
    arrivals: mpsc::UnboundedSender<Arrival>,
    incoming: Arc<AsyncMutex<mpsc::UnboundedReceiver<Arrival>>>,
    // One clone per open listener.
    open: Arc<()>,
    dialled: std::sync::Mutex<Vec<DestHash>>,
}

impl Controls {
    fn new() -> Arc<Self> {
        let (arrivals, incoming) = mpsc::unbounded_channel();
        Arc::new(Self {
            state: watch::Sender::new(SessionState::Down),
            generations: AtomicU64::new(0),
            refuse: AtomicBool::new(false),
            listens: watch::Sender::new(Vec::new()),
            arrivals,
            incoming: Arc::new(AsyncMutex::new(incoming)),
            open: Arc::new(()),
            dialled: std::sync::Mutex::default(),
        })
    }

    // A new session up, with the destination built from `seed`.
    fn up(&self, seed: u32) -> Destination {
        let generation = self.generations.fetch_add(1, Ordering::SeqCst) + 1;
        let me = destination(seed);
        self.state.send_replace(SessionState::Up(LocalSession {
            generation,
            destination: me.clone(),
            hybrid_requested: false,
        }));
        me
    }

    fn open_listeners(&self) -> usize {
        Arc::strong_count(&self.open) - 1
    }

    async fn listened(&self, times: usize) -> Vec<Instant> {
        self.listens
            .subscribe()
            .wait_for(|listens| listens.len() >= times)
            .await
            .unwrap()
            .clone()
    }

    // A stream arriving from `from`, and the peer's end of it.
    fn arrive(&self, from: Option<PeerIdentity>) -> DuplexStream {
        let (ours, theirs) = tokio::io::duplex(1024);
        let _ = self.arrivals.send(Ok((dialed(ours), from)));
        theirs
    }
}

fn dialed(stream: DuplexStream) -> Dialed {
    Dialed {
        stream: DialedStream::Tunnel(Box::new(stream)),
        outcome: Arc::default(),
        path: Default::default(),
        peer: None,
        source: None,
        setup: None,
        read_mark: None,
    }
}

// A leg whose listen brings a session up first, as a route's I2P hop does,
// unless `refuse` is set.
struct FakeLeg {
    controls: Arc<Controls>,
    prepares: bool,
    _gone: oneshot::Sender<()>,
}

fn fake(controls: &Arc<Controls>, prepares: bool) -> (Arc<FakeLeg>, oneshot::Receiver<()>) {
    let (gone, dropped) = oneshot::channel();
    let leg = Arc::new(FakeLeg {
        controls: Arc::clone(controls),
        prepares,
        _gone: gone,
    });
    (leg, dropped)
}

#[test]
fn missing_tracker_name_survives_the_route_without_building_an_http_client() {
    use super::super::{LegClients, LegKind};
    use weaver_torrent::{
        AnnounceError, AnnounceErrorKind, ClientShape, ClientUse, HttpClients, HttpTarget,
    };
    use weaver_tunnel::pipe::{Dialer, Revocable, Target};

    struct Stage(Arc<FakeLeg>);
    #[async_trait::async_trait]
    impl Dialer for Stage {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn I2pLeg>> {
            Some(self.0.clone())
        }
        async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
            panic!("unexpected dial")
        }
        fn budget(&self) -> std::time::Duration {
            std::time::Duration::ZERO
        }
        fn describe(&self) -> String {
            "test".into()
        }
    }
    let (leg, _dropped) = fake(&Controls::new(), true);
    let clients = LegClients::new(
        || panic!("unexpected HTTP client"),
        None,
        LegKind::Ladder,
        Arc::new(Revocable::new(Arc::new(Stage(leg)))),
    );
    let target = HttpTarget {
        host: "missing.i2p",
        port: 80,
        addrs: &[],
    };
    let shape = ClientShape::of(ClientUse::Tracker { title_case: false });
    let error = clients.client(Some(target), &shape).unwrap_err();
    assert_eq!(
        AnnounceError::from(&error).kind,
        AnnounceErrorKind::UnknownI2pName
    );
    assert_eq!(clients.built(), 0);
}

#[async_trait::async_trait]
impl I2pLeg for FakeLeg {
    fn check_tracker_name(&self, host: &str) -> Result<(), weaver_tunnel::i2p::UnknownTrackerName> {
        if host == "missing.i2p" {
            return Err(weaver_tunnel::i2p::UnknownTrackerName);
        }
        Ok(())
    }
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.controls.state.subscribe()
    }
    fn capabilities(&self) -> weaver_tunnel::i2p::session::Capabilities {
        weaver_tunnel::i2p::session::Capabilities::default()
    }
    async fn open(&self, peer: Peer<'_>, _: u16) -> Result<Dialed, DialError> {
        let hash = match peer {
            Peer::Hash(hash) => hash,
            Peer::Destination(destination) => destination.hash(),
        };
        self.controls.dialled.lock().unwrap().push(hash);
        if hash == DestHash::new([9; 32]) {
            return Err(DialError::I2p(
                weaver_tunnel::i2p::session::Fault::Unreached(
                    weaver_tunnel::i2p::session::Unreached::NotFound,
                ),
            ));
        }
        let (ours, mut theirs) = tokio::io::duplex(1024);
        tokio::spawn(async move {
            let _ = theirs.write_all(b"hello").await;
            let mut rest = Vec::new();
            let _ = theirs.read_to_end(&mut rest).await;
        });
        Ok(dialed(ours))
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        self.controls
            .listens
            .send_modify(|listens| listens.push(Instant::now()));
        if self.controls.refuse.load(Ordering::SeqCst) {
            return Err(TunnelError::Engine("the session is not up".into()));
        }
        if self.prepares && !matches!(*self.controls.state.borrow(), SessionState::Up(_)) {
            self.controls
                .up(100 + self.controls.listens.borrow().len() as u32);
        }
        Ok(Box::new(FakeListener {
            incoming: Arc::clone(&self.controls.incoming),
            _open: Arc::clone(&self.controls.open),
        }))
    }
}

struct FakeListener {
    incoming: Arc<AsyncMutex<mpsc::UnboundedReceiver<Arrival>>>,
    _open: Arc<()>,
}

#[async_trait::async_trait]
impl InboundListener for FakeListener {
    fn local_addr(&self) -> std::net::SocketAddr {
        std::net::SocketAddr::from(([0, 0, 0, 0], 0))
    }
    async fn accept(&self) -> Result<Dialed, TunnelError> {
        self.accept_identified().await.map(|(dialed, _)| dialed)
    }
    async fn accept_identified(&self) -> Result<(Dialed, Option<PeerIdentity>), TunnelError> {
        match self.incoming.lock().await.recv().await {
            Some(arrival) => arrival,
            None => std::future::pending().await,
        }
    }
}

fn i2p(hash: DestHash) -> Option<PeerIdentity> {
    Some(PeerIdentity::I2p(hash))
}

// Polls `future` once, and lets it go unfinished.
async fn poll_once(future: impl Future) {
    let mut future = std::pin::pin!(future);
    std::future::poll_fn(|cx| {
        let _ = future.as_mut().poll(cx);
        Poll::Ready(())
    })
    .await;
}

// The endpoint's `local` follows the leg's session: none until one is up,
// none while it is down or being created, and a new generation for each
// session, even one the router numbers as the last, as a pool's next
// member may.
#[tokio::test(start_paused = true)]
async fn local_takes_a_new_generation_for_each_session() {
    let controls = Controls::new();
    let (leg, _) = fake(&controls, false);
    let endpoint = LegI2p::new(leg);
    let mut local = endpoint.local();
    assert_eq!(*local.borrow_and_update(), None);

    let first = controls.up(1);
    let seen = local
        .wait_for(Option::is_some)
        .await
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!(seen.generation, 1);
    assert_eq!(&*seen.destination, first.as_base64());
    assert_eq!(seen.hash, first.hash());

    controls.state.send_replace(SessionState::Creating);
    local.wait_for(Option::is_none).await.unwrap();
    let second = controls.up(2);
    let seen = local
        .wait_for(Option::is_some)
        .await
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!(seen.generation, 2);
    assert_eq!(seen.hash, second.hash());

    // Another router's session of the same number, with no down between.
    let generation = controls.generations.load(Ordering::SeqCst);
    let third = destination(3);
    controls.state.send_replace(SessionState::Up(LocalSession {
        generation,
        destination: third.clone(),
        hybrid_requested: false,
    }));
    let seen = local
        .wait_for(|now| now.as_ref().is_some_and(|now| now.generation != 2))
        .await
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!(seen.generation, 3);
    assert_eq!(seen.hash, third.hash());

    // The same session told again is not a new one.
    controls.state.send_modify(|_| {});
    tokio::task::yield_now().await;
    assert!(!local.has_changed().unwrap());
}

// A peer is dialled by its hash through the leg, and a failed dial names
// no peer.
#[tokio::test(start_paused = true)]
async fn a_peer_is_dialled_by_its_hash_and_a_failure_names_none() {
    let controls = Controls::new();
    let (leg, _) = fake(&controls, false);
    let endpoint = LegI2p::new(leg);
    let (mut read, _write) = endpoint.connect(DestHash::new([4; 32])).await.unwrap();
    let mut hello = [0; 5];
    read.read_exact(&mut hello).await.unwrap();
    assert_eq!(&hello, b"hello");

    let refused = endpoint
        .connect(DestHash::new([9; 32]))
        .await
        .err()
        .unwrap();
    assert_eq!(refused.kind(), std::io::ErrorKind::ConnectionRefused);
    assert!(!refused.to_string().contains(".b32.i2p"), "{refused}");
    assert_eq!(
        *controls.dialled.lock().unwrap(),
        vec![DestHash::new([4; 32]), DestHash::new([9; 32])]
    );
}

// The first accept opens the leg's one listener, which brings a session
// up as a route's hop does. A session that ends is followed by a new
// listener, which brings the next session up, and that session's streams
// arrive.
#[tokio::test(start_paused = true)]
async fn a_session_that_goes_down_is_brought_up_again_by_the_listener() {
    let controls = Controls::new();
    let (leg, _) = fake(&controls, true);
    let endpoint = LegI2p::new(leg);
    let mut local = endpoint.local();
    poll_once(endpoint.accept()).await;
    controls.listened(1).await;
    let first = local
        .wait_for(Option::is_some)
        .await
        .unwrap()
        .clone()
        .unwrap();
    assert_eq!(first.generation, 1);

    // The listener brings the next session up as soon as it sees this one
    // down, so `local` may go to the next without showing none between.
    controls.state.send_replace(SessionState::Down);
    controls.listened(2).await;
    let second = local
        .wait_for(|now| now.as_ref().is_some_and(|now| now.generation == 2))
        .await
        .unwrap()
        .clone()
        .unwrap();
    assert_ne!(second.hash, first.hash);

    let peer = DestHash::new([5; 32]);
    let mut theirs = controls.arrive(i2p(peer));
    let ((mut read, _write), from) = endpoint.accept().await.unwrap();
    assert_eq!(from, peer);
    theirs.write_all(b"ping").await.unwrap();
    let mut ping = [0; 4];
    read.read_exact(&mut ping).await.unwrap();
    assert_eq!(&ping, b"ping");
    assert_eq!(controls.open_listeners(), 1);
    assert_eq!(controls.listens.borrow().len(), 2);
}

// An accept dropped before it takes a stream loses none: the next accept
// takes it. A stream that names no peer is closed and not handed on.
#[tokio::test(start_paused = true)]
async fn a_dropped_accept_loses_no_stream() {
    let controls = Controls::new();
    let (leg, _) = fake(&controls, true);
    let endpoint = LegI2p::new(leg);
    poll_once(endpoint.accept()).await;
    controls.listened(1).await;

    let mut nameless = controls.arrive(None);
    let peer = DestHash::new([6; 32]);
    let _theirs = controls.arrive(i2p(peer));
    // The first accept is polled while both arrive, and dropped.
    poll_once(endpoint.accept()).await;
    let mut rest = Vec::new();
    assert_eq!(nameless.read_to_end(&mut rest).await.unwrap(), 0);

    let (_, from) = endpoint.accept().await.unwrap();
    assert_eq!(from, peer);
    assert_eq!(controls.listens.borrow().len(), 1);
}

// A listener the leg cannot open is asked for again after the wait the leg
// applies before asking for a session again, doubling with each failure in
// a row, or at once when a session comes up. A listener that fails is
// opened again after that wait too.
#[tokio::test(start_paused = true)]
async fn a_failed_listener_is_opened_again_after_the_legs_wait() {
    let controls = Controls::new();
    let (leg, _) = fake(&controls, false);
    let endpoint = LegI2p::new(leg);
    controls.refuse.store(true, Ordering::SeqCst);
    poll_once(endpoint.accept()).await;

    let asked = controls.listened(3).await;
    assert_eq!(asked[1] - asked[0], SESSION_RETRY_FIRST);
    assert_eq!(asked[2] - asked[1], SESSION_RETRY_FIRST * 2);

    // A session up elsewhere ends the wait at once.
    controls.refuse.store(false, Ordering::SeqCst);
    let before = Instant::now();
    controls.up(1);
    let asked = controls.listened(4).await;
    assert_eq!(asked[3], before);
    assert_eq!(controls.open_listeners(), 1);

    // A listener that fails is let go and opened again after the wait.
    let _ = controls
        .arrivals
        .send(Err(TunnelError::Engine("the leg was revoked".into())));
    let asked = controls.listened(5).await;
    assert_eq!(asked[4] - asked[3], SESSION_RETRY_FIRST);
    let peer = DestHash::new([7; 32]);
    let _theirs = controls.arrive(i2p(peer));
    let (_, from) = endpoint.accept().await.unwrap();
    assert_eq!(from, peer);
    assert_eq!(controls.open_listeners(), 1);
}

// A dropped endpoint ends its tasks: its listener closes, its hold on the
// leg goes, and `local` ends.
#[tokio::test(start_paused = true)]
async fn a_dropped_endpoint_lets_its_listener_and_leg_go() {
    let controls = Controls::new();
    let (leg, dropped) = fake(&controls, true);
    let endpoint = LegI2p::new(leg);
    let mut local = endpoint.local();
    poll_once(endpoint.accept()).await;
    controls.listened(1).await;
    local.wait_for(Option::is_some).await.unwrap();
    assert_eq!(controls.open_listeners(), 1);

    drop(endpoint);
    dropped.await.unwrap_err();
    while local.changed().await.is_ok() {}
    assert_eq!(controls.open_listeners(), 0);
}
