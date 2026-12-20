// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::i2p::fake::{FakeEndpoint, FakeI2p};
use crate::network::{
    BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DatagramSocket, I2pLeg, SocketFactory,
    StreamListener,
};
use crate::peer_book::DestHash;
use crate::peer_protocol::extended::MY_EXTENDED_I2P_PEX;
use crate::peer_protocol::extended::i2p_pex::I2pPex;
use crate::torrent_state::live::i2p_pex::{
    I2P_PEX_INTERVAL, I2pPexDiff, MAX_I2P_PEX_ADDED, whole_list,
};

/// A route with an I2P endpoint, its TCP and UDP from the kernel.
pub(super) struct OnI2p(pub(super) Arc<FakeEndpoint>);

impl SocketFactory for OnI2p {
    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(crate::test_support::tcp(addr))
    }

    fn listen_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<Box<dyn StreamListener>>> {
        Box::pin(async move { crate::test_support::sockets().listen_tcp(addr).await })
    }

    fn bind_udp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, std::io::Result<Arc<dyn DatagramSocket>>> {
        Box::pin(crate::test_support::udp_at(addr))
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::clone(&self.0) as Arc<dyn I2pLeg>)
    }
}

/// The hash of the I2P peer `n`.
pub(super) fn hash(n: u8) -> DestHash {
    DestHash::new([n; 32])
}

/// A live torrent on I2P, private when `private` holds, in a session whose
/// route has the I2P endpoint `ours`, and with `disable_pex` as added.
pub(super) async fn on_i2p(
    name: &str,
    ours: &Arc<FakeEndpoint>,
    private: bool,
    disable_pex: bool,
) -> Harness {
    let add = AddTorrentOptions {
        disable_pex,
        ..Default::default()
    };
    on_i2p_as(name, ours, private, 0x00, add).await
}

/// [`on_i2p`], holding the pieces `have` names, added with `add`. The
/// session's I2P DHT runs over `ours`, which carries one once its far
/// side is taken.
pub(super) async fn on_i2p_as(
    name: &str,
    ours: &Arc<FakeEndpoint>,
    private: bool,
    have: u8,
    add: AddTorrentOptions,
) -> Harness {
    let out = TempDir::with_prefix(name).unwrap();
    let opts = SessionOptions {
        socket_factory: Arc::new(OnI2p(Arc::clone(ours))),
        ..isolated_session_opts(false)
    };
    let session = Session::new_with_opts(out.path().into(), opts)
        .await
        .unwrap();
    session
        .connector
        .i2p()
        .unwrap()
        .dht()
        .use_datagrams(Arc::clone(ours) as Arc<dyn crate::i2p::dht::wire::DhtDatagrams>);
    let mut torrent = TestTorrent::new(name, (PIECES * PIECE_LENGTH) as usize, PIECE_LENGTH)
        .await
        .unwrap();
    if private {
        // A private torrent keeps its own trackers alone: its file names
        // the one on I2P.
        let private = crate::tests::e2e_tracker_announces::made_private(&torrent.torrent).unwrap();
        torrent.torrent = [
            &b"d8:announce27:http://tracker.i2p/announce"[..],
            &private[1..],
        ]
        .concat()
        .into();
    }
    let add = AddTorrentOptions {
        storage_factory: Some(MemoryStorageFactory::default().clone_box()),
        trackers: Some(vec!["http://tracker.i2p/announce".to_owned()]),
        ..add
    };
    let have = BF::from_boxed_slice(vec![have].into());
    Harness::adding(session, out, torrent, crate::Checkpoint::pieces(have), add).await
}

impl Harness {
    /// A live I2P peer at `hash`, connected to us, and the queue of what we
    /// send it. It named its listen port on the link when `listens` holds.
    pub(super) fn i2p_peer(&self, hash: DestHash, listens: bool) -> (PeerHandler, PeerRx) {
        let handle = self.i2p_handle(hash).unwrap();
        let (handler, rx) = self.new_peer_at(
            handle,
            Id20::new([hash.as_bytes()[0]; 20]),
            ConnectionKind::I2p,
        );
        if listens {
            self.peers.told_listen_port(handle, handler.connection);
        }
        (handler, rx)
    }

    /// Our dial to the I2P peer at `hash`, a tracker named, still opening:
    /// its handle, the queue of what we send it, its writer queue and its
    /// number.
    pub(super) fn i2p_dial(
        &self,
        hash: DestHash,
    ) -> (PeerHandle, PeerRx, PeerTx, peer::ConnectionNo) {
        let handle = self.i2p_handle(hash).unwrap();
        self.peers.add_peer(handle, PeerSourceFlag::Tracker);
        let (dialled, rx, tx, connection) = self
            .peers
            .connect_next(tokio::time::Instant::now())
            .unwrap();
        assert_eq!(dialled, handle);
        (handle, rx, tx, connection)
    }

    /// A live link we made to the I2P peer at `hash`, and the queue of what
    /// we send it.
    pub(super) fn i2p_dialled(&self, hash: DestHash) -> (PeerHandler, PeerRx) {
        let (handle, rx, tx, _) = self.i2p_dial(hash);
        self.peers
            .with_peer_mut(handle, "test", |p| {
                p.connecting_to_live(
                    Id20::new([hash.as_bytes()[0]; 20]),
                    &self.peers,
                    ConnectionKind::I2p,
                )
                .map(drop)
            })
            .flatten()
            .unwrap();
        (self.handler_of(handle, tx, false), rx)
    }

    /// The handle of the I2P peer at `hash`; None for our own destination.
    pub(super) fn i2p_handle(&self, hash: DestHash) -> Option<PeerHandle> {
        self.shared.connector.i2p().unwrap().intern(hash)
    }

    /// Whether the peer list holds the I2P peer at `hash`.
    fn knows_i2p(&self, hash: DestHash) -> bool {
        self.i2p_handle(hash)
            .is_some_and(|handle| self.peers.with_peer(handle, |_| ()).is_some())
    }

    /// The torrent's I2P PEX minutes: how many came, and when the last did,
    /// once `n` came.
    async fn i2p_pex_minutes(&self, n: u32) -> tokio::time::Instant {
        let diff = self.i2p_pex.get().unwrap();
        let ticks = *diff
            .ticks
            .subscribe()
            .wait_for(|(ticks, _)| *ticks >= n)
            .await
            .unwrap();
        ticks.1.unwrap()
    }

    /// The peer sends us `msg`.
    async fn send_i2p_pex(
        &self,
        peer: &PeerHandler,
        msg: &I2pPex<ByteBufOwned>,
    ) -> anyhow::Result<()> {
        peer.on_received_message(Message::Extended(ExtendedMessage::I2pPex(
            msg.as_borrowed(),
        )))
        .await
    }

    /// The peer sends us the I2P PEX message whose bencoded body is `body`,
    /// read as it comes off the wire.
    async fn send_i2p_pex_body(&self, peer: &PeerHandler, body: &[u8]) -> anyhow::Result<()> {
        let msg: I2pPex<ByteBuf<'_>> = crate::bencode::from_bytes(body).unwrap();
        peer.on_received_message(Message::Extended(ExtendedMessage::I2pPex(msg)))
            .await
    }
}

/// The body of an I2P PEX message adding `added`, written as libtorrent
/// writes one, `dropped` and all (src/i2p_pex.cpp:339-387).
fn i2p_pex_body(added: impl IntoIterator<Item = DestHash>) -> Vec<u8> {
    let added: Vec<u8> = added.into_iter().flat_map(|h| *h.as_bytes()).collect();
    let mut body = format!("d5:added{}:", added.len()).into_bytes();
    body.extend(&added);
    body.extend(format!("7:added.f{}:", added.len() / 32).into_bytes());
    body.extend(vec![0; added.len() / 32]);
    body.extend(b"7:dropped0:e");
    body
}

/// The next I2P PEX message queued for the peer, and when.
/// Asserts `at` is `minutes` of the sender's minutes after `from`, each
/// timed to the clock's millisecond, as the timer rounds a deadline up to
/// it.
#[track_caller]
fn minutes_after(from: tokio::time::Instant, at: tokio::time::Instant, minutes: u32) {
    let due = from + minutes * I2P_PEX_INTERVAL;
    assert!(
        at >= due && at - due <= minutes * Duration::from_millis(1),
        "{at:?} is not {minutes} minutes after {from:?}"
    );
}

async fn next_i2p_pex(rx: &mut PeerRx) -> (tokio::time::Instant, I2pPex<ByteBufOwned>) {
    loop {
        match rx.recv().await.expect("the peer's writer queue closed") {
            WriterRequest::I2pPex(msg) => return (tokio::time::Instant::now(), msg),
            _ => continue,
        }
    }
}

// libtorrent v2.1.2 src/i2p_pex.cpp:176-180, 413-434: a public torrent on
// I2P names i2p_pex on its I2P links, and ut_pex on none. A torrent off
// I2P names it on no TCP link, nor does a private torrent on I2P, nor one
// added without peer exchange.
#[tokio::test]
async fn i2p_pex_is_advertised_on_an_i2p_link_of_a_public_torrent_on_i2p_alone() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_advertised", &net.endpoint(1), false, false).await;
    let (peer, _rx) = h.i2p_peer(hash(2), true);
    let advertised = h.advertised(&peer);
    assert_eq!(advertised.i2p_pex, Some(MY_EXTENDED_I2P_PEX));
    assert_eq!(advertised.ut_pex, None);

    let off = Harness::new("i2p_pex_tcp").await;
    let (tcp, _rx) = off.peer("127.0.0.1:6881");
    assert_eq!(off.advertised(&tcp).i2p_pex, None);
    assert!(off.advertised(&tcp).ut_pex.is_some());

    for (name, private, disable_pex) in [
        ("i2p_pex_private", true, false),
        ("i2p_pex_disabled", false, true),
    ] {
        let h = on_i2p(name, &net.endpoint(3), private, disable_pex).await;
        assert!(h.live.i2p_pex.get().is_none(), "{name}");
        let (peer, _rx) = h.i2p_peer(hash(2), true);
        assert_eq!(h.advertised(&peer).i2p_pex, None, "{name}");
    }
}

// src/i2p_pex.cpp:195-270: the peers a message adds join the list as
// named by peer exchange, in whole entries; our own destination does not,
// nor does a peer the list holds a second time. A private torrent on I2P
// takes none.
#[tokio::test]
async fn an_i2p_pex_message_adds_its_whole_entries_but_ours() {
    let net = FakeI2p::default();
    let ours = net.endpoint(1);
    let h = on_i2p("i2p_pex_added", &ours, false, false).await;
    let (peer, _rx) = h.i2p_peer(hash(2), true);
    let own = ours.hash().unwrap();
    h.send_i2p_pex(&peer, &I2pPex::new([own, hash(2), hash(7), hash(8)]))
        .await
        .unwrap();
    assert!(h.knows_i2p(hash(7)));
    assert!(h.knows_i2p(hash(8)));
    assert!(h.i2p_handle(own).is_none());
    let sources = h
        .peers
        .with_peer(h.i2p_handle(hash(7)).unwrap(), |p| p.sources())
        .unwrap();
    assert!(sources.contains(PeerSourceFlag::Pex));

    let private = on_i2p("i2p_pex_private_reads", &net.endpoint(3), true, false).await;
    let (peer, _rx) = private.i2p_peer(hash(2), true);
    private
        .send_i2p_pex(&peer, &I2pPex::new([hash(7)]))
        .await
        .unwrap();
    assert!(!private.knows_i2p(hash(7)));
}

// src/i2p_pex.cpp:210-220, `m_last_pex`: a peer may send six I2P PEX
// messages a minute; the seventh ends the connection.
#[tokio::test]
async fn a_seventh_i2p_pex_message_within_a_minute_ends_the_connection() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_flood", &net.endpoint(1), false, false).await;
    tokio::time::pause();
    let (peer, _rx) = h.i2p_peer(hash(2), true);
    let msg = I2pPex::new([]);
    for _ in 0..6 {
        h.send_i2p_pex(&peer, &msg).await.unwrap();
    }
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(h.send_i2p_pex(&peer, &msg).await.is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    h.send_i2p_pex(&peer, &msg).await.unwrap();
}

// src/i2p_pex.cpp:40-52, `include_peer`: a message names the peers connected
// over I2P past their handshake on a link we made, or that named their
// listen port on their own link. An incoming peer that did not is left out
// until it does, though a tracker named it.
#[tokio::test]
async fn the_peers_listed_are_those_dialled_or_that_named_their_port() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_listed", &net.endpoint(1), false, false).await;
    let listed = |h: &Harness| {
        let mut listed = h.peers.i2p_pex_listed(usize::MAX);
        listed.sort();
        listed
    };
    let (_a, _ra) = h.i2p_peer(hash(2), true);
    let (b, _rb) = h.i2p_peer(hash(3), false);
    let (_c, _rc) = h.i2p_dialled(hash(4));
    let named = h.i2p_handle(hash(5)).unwrap();
    h.peers.add_peer(named, PeerSourceFlag::Tracker);
    let (d, _rd) = h.i2p_peer(hash(5), false);
    assert_eq!(listed(&h), [hash(2), hash(4)]);

    h.peers.told_listen_port(b.addr, b.connection);
    h.peers.told_listen_port(d.addr, d.connection);
    assert_eq!(listed(&h), [hash(2), hash(3), hash(4), hash(5)]);
    // A shorter list is the first named, read in the order they were.
    assert_eq!(h.peers.i2p_pex_listed(3), [hash(2), hash(4), hash(3)]);
}

// src/i2p_pex.cpp:274-295: a connection is sent nothing while the torrent
// has one connection, and the whole list as soon as a second starts to
// connect, before it is live.
#[tokio::test]
async fn a_second_connection_still_connecting_wakes_the_sender() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_connecting", &net.endpoint(1), false, false).await;
    tokio::time::pause();
    let (a, mut rx) = h.i2p_peer(hash(2), true);
    let _a = h.hold(a.addr, &a.tx);
    let sender = tokio::spawn(h.live.clone().task_send_i2p_pex_to_peer(a.tx.clone()));
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());

    let before = tokio::time::Instant::now();
    let (dialled, _drx, dtx, _) = h.i2p_dial(hash(3));
    let _dialling = h.hold(dialled, &dtx);
    let (at, first) = next_i2p_pex(&mut rx).await;
    assert_eq!(at, before);
    assert_eq!(first, I2pPex::new([hash(2)]));
    sender.abort();
}

// src/i2p_pex.cpp:86-148, 274-302: the torrent builds its message on its
// own minute, from the start of the run, whether or not a connection sends
// it; a connection sends the whole list first, then, a minute apart, the
// torrent's message of the minute while it adds peers: those listed since
// the build before. A peer that left is named in no message.
#[tokio::test]
async fn the_whole_list_goes_first_then_the_torrents_message_a_minute_apart() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_pace", &net.endpoint(1), false, false).await;
    tokio::time::pause();
    // The run's first minute built nothing: it had no connection.
    let t0 = h.i2p_pex_minutes(1).await;
    assert_eq!(h.i2p_pex.get().unwrap().current(), None);
    // The connection's minutes begin a second after the torrent's.
    tokio::time::advance(Duration::from_secs(1)).await;
    let (a, mut rx) = h.i2p_peer(hash(2), true);
    let _a = h.hold(a.addr, &a.tx);
    let sender = tokio::spawn(h.live.clone().task_send_i2p_pex_to_peer(a.tx.clone()));
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());
    let (b, _rb) = h.i2p_peer(hash(3), true);
    let held_b = h.hold(b.addr, &b.tx);
    let (start, first) = next_i2p_pex(&mut rx).await;
    assert_eq!(first, I2pPex::new([hash(2), hash(3)]));

    // The torrent built its first message at its second minute, and the
    // connection sends it at its own, a second later.
    let (at, second) = next_i2p_pex(&mut rx).await;
    let built = h.i2p_pex_minutes(2).await;
    assert!(built > t0 && built < at, "{built:?} {at:?}");
    minutes_after(start, at, 1);
    assert_eq!(second, I2pPex::new([hash(2), hash(3)]));

    // A peer that came, and one that left.
    let (c, _rc) = h.i2p_peer(hash(4), true);
    let _c = h.hold(c.addr, &c.tx);
    h.peers.drop_peer(b.addr);
    drop(held_b);
    let (third_at, third) = next_i2p_pex(&mut rx).await;
    minutes_after(at, third_at, 1);
    assert_eq!(third, I2pPex::new([hash(4)]));

    // A minute with no change sends nothing; the next one with a change
    // does, at its minute.
    tokio::time::sleep_until(third_at + I2P_PEX_INTERVAL + I2P_PEX_INTERVAL / 2).await;
    let (d, _rd) = h.i2p_peer(hash(5), true);
    let _d = h.hold(d.addr, &d.tx);
    let (at, fourth) = next_i2p_pex(&mut rx).await;
    minutes_after(third_at, at, 2);
    assert_eq!(fourth, I2pPex::new([hash(5)]));
    sender.abort();
}

// src/i2p_pex.cpp:37, 116-131, 351-367: a message adds at most 50 peers.
// The whole list stops at 50; a build that meets a 51st new peer stops
// there, the 51st counted as listed and those after it as gone.
#[test]
fn a_message_adds_at_most_fifty_peers() {
    let listed: Vec<DestHash> = (0..60).map(hash).collect();
    assert_eq!(whole_list(listed.clone()).count(), MAX_I2P_PEX_ADDED);

    let diff = I2pPexDiff::default();
    diff.tick(1, || listed[..10].to_vec());
    let first = diff.current().unwrap();
    assert_eq!(first, I2pPex::new(listed[..10].iter().copied()));
    diff.tick(1, || listed.clone());
    assert_eq!(
        diff.current().unwrap(),
        I2pPex::new(listed[10..60].iter().copied())
    );
    // Nothing changed: nothing to send.
    diff.tick(1, || listed.clone());
    assert_eq!(diff.current(), None);

    let diff = I2pPexDiff::default();
    diff.tick(1, || listed[..5].to_vec());
    let mut now = listed[5..].to_vec();
    now.extend(&listed[..5]);
    // 55 new, then the five listed before: the walk stops at the 51st new
    // one, so the five count as gone.
    diff.tick(1, || now.clone());
    assert_eq!(
        diff.current().unwrap(),
        I2pPex::new(listed[5..55].iter().copied())
    );
    // The 51st was counted as listed, so is not added later; the five
    // gone are added again.
    diff.tick(1, || now.clone());
    assert_eq!(
        diff.current().unwrap(),
        I2pPex::new(
            listed[56..60]
                .iter()
                .copied()
                .chain(listed[..5].iter().copied())
        )
    );

    // With no connection the message of the build before stays.
    let diff = I2pPexDiff::default();
    diff.tick(1, || listed[..1].to_vec());
    diff.tick(0, || unreachable!());
    assert_eq!(
        diff.current(),
        Some(I2pPex::new(listed[..1].iter().copied()))
    );
}

// No message names a dropped peer: libtorrent reads no `dropped` list
// (src/i2p_pex.cpp:231-234), and i2psnark neither writes nor reads one
// (ExtensionHandler.java:350, 410). A build that only lost peers sends
// nothing, and no message we send has the key.
#[test]
fn no_message_names_a_dropped_peer() {
    let listed: Vec<DestHash> = (0..40).map(hash).collect();
    let diff = I2pPexDiff::default();
    diff.tick(1, || listed.clone());
    let first = diff.current().unwrap();
    diff.tick(1, || listed[..10].to_vec());
    assert_eq!(diff.current(), None);
    diff.tick(1, Vec::new);
    assert_eq!(diff.current(), None);
    for msg in [first, whole_list(listed)] {
        let mut body = Vec::new();
        crate::bencode::bencode_serialize_to_writer(msg.as_borrowed(), &mut body).unwrap();
        assert!(!body.windows(7).any(|w| w == b"dropped"));
    }
}

// A message naming more peers than MAX_I2P_PEX_ADDED adds its first 50 and
// ignores the rest; the connection stays. i2psnark takes no more than it
// would send (ExtensionHandler.java:354-436), and 50 is libtorrent's
// (src/i2p_pex.cpp:37).
#[tokio::test]
async fn a_message_past_fifty_peers_adds_its_first_fifty_and_keeps_the_connection() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_capped", &net.endpoint(1), false, false).await;
    let (peer, _rx) = h.i2p_peer(hash(2), true);
    let named: Vec<DestHash> = (10..70).map(hash).collect();
    h.send_i2p_pex_body(&peer, &i2p_pex_body(named.iter().copied()))
        .await
        .unwrap();
    for (n, &hash) in named.iter().enumerate() {
        assert_eq!(h.knows_i2p(hash), n < MAX_I2P_PEX_ADDED, "entry {n}");
    }
    // The next message is read as the first was.
    h.send_i2p_pex_body(&peer, &i2p_pex_body([hash(80)]))
        .await
        .unwrap();
    assert!(h.knows_i2p(hash(80)));
}

// Peers are taken only while the torrent wants more outgoing ones (i2psnark
// `gotPeers` and `needOutboundPeers`, PeerCoordinator.java:594-606, 1725):
// a finished torrent takes none, nor one at its connection limit. Neither
// ends the connection.
#[tokio::test]
async fn a_torrent_that_wants_no_more_peers_takes_none_from_a_message() {
    let net = FakeI2p::default();
    let finished = on_i2p_as(
        "i2p_pex_finished",
        &net.endpoint(1),
        false,
        0b1100_0000,
        AddTorrentOptions::default(),
    )
    .await;
    assert!(finished.is_finished());
    let (peer, _rx) = finished.i2p_peer(hash(2), true);
    finished
        .send_i2p_pex_body(&peer, &i2p_pex_body([hash(7)]))
        .await
        .unwrap();
    assert!(!finished.knows_i2p(hash(7)));

    let full = on_i2p_as(
        "i2p_pex_full",
        &net.endpoint(3),
        false,
        0x00,
        AddTorrentOptions {
            peer_limit: Some(1),
            ..Default::default()
        },
    )
    .await;
    let (peer, _rx) = full.i2p_peer(hash(2), true);
    let held = full.hold(peer.addr, &peer.tx);
    full.send_i2p_pex_body(&peer, &i2p_pex_body([hash(7)]))
        .await
        .unwrap();
    assert!(!full.knows_i2p(hash(7)));
    // With room again, the next message is taken.
    drop(held);
    full.send_i2p_pex_body(&peer, &i2p_pex_body([hash(8)]))
        .await
        .unwrap();
    assert!(full.knows_i2p(hash(8)));
}

// A private torrent on I2P has no I2P PEX either way (libtorrent
// src/i2p_pex.cpp:176-180): the extended handshake it writes does not name
// it, a frame of one from the peer is read as not advertised, and a peer
// that names it is sent none, while a public torrent's is.
#[tokio::test]
async fn a_private_torrent_on_i2p_has_no_i2p_pex_on_the_wire() {
    let net = FakeI2p::default();
    let mut frame = Vec::new();
    let body = i2p_pex_body([hash(7)]);
    frame.extend(u32::try_from(body.len() + 2).unwrap().to_be_bytes());
    frame.extend([20, MY_EXTENDED_I2P_PEX]);
    frame.extend(&body);
    let public = on_i2p("i2p_pex_wire_public", &net.endpoint(1), false, false).await;
    let private = on_i2p("i2p_pex_wire_private", &net.endpoint(3), true, false).await;
    tokio::time::pause();
    for (name, private, h) in [("public", false, &public), ("private", true, &private)] {
        let (a, mut rx) = h.i2p_peer(hash(2), true);
        let _a = h.hold(a.addr, &a.tx);
        let (b, _rb) = h.i2p_peer(hash(4), true);
        let _b = h.hold(b.addr, &b.tx);

        let mut ours = ExtendedHandshake::new();
        (&a).update_my_extended_handshake(&mut ours).unwrap();
        let mut written = vec![0; 1024];
        let len = ExtendedMessage::Handshake(ours)
            .serialize(&mut written, &Default::default)
            .unwrap();
        let names_it = written[..len].windows(9).any(|w| w == b"7:i2p_pex");
        assert_eq!(names_it, !private, "{name}");

        let advertised = h.advertised(&a);
        let read = match Message::deserialize_advertised(&frame, &[], None, &advertised) {
            Ok((Message::Extended(ExtendedMessage::I2pPex(pex)), _)) => Some(pex.added().count()),
            Ok((Message::Extended(ExtendedMessage::NotAdvertised(MY_EXTENDED_I2P_PEX)), _)) => None,
            other => panic!("{name}: {other:?}"),
        };
        assert_eq!(read, (!private).then_some(1), "{name}");

        // The peer names i2p_pex as 7.
        let theirs: ExtendedHandshake<ByteBuf<'_>> =
            crate::bencode::from_bytes(b"d1:md7:i2p_pexi7eee").unwrap();
        (&a).on_extended_handshake(&theirs).unwrap();
        if private {
            tokio::time::advance(3 * I2P_PEX_INTERVAL).await;
            while let Ok(request) = rx.try_recv() {
                assert!(!matches!(request, WriterRequest::I2pPex(_)), "{name}");
            }
        } else {
            let (_, first) = next_i2p_pex(&mut rx).await;
            assert_eq!(first, I2pPex::new([hash(2), hash(4)]), "{name}");
        }
    }
}
