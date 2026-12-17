// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::i2p::fake::{FakeEndpoint, FakeI2p};
use crate::network::{
    BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DatagramSocket, I2pEndpoint, SocketFactory,
    StreamListener,
};
use crate::peer_book::I2pHash;
use crate::peer_protocol::extended::MY_EXTENDED_I2P_PEX;
use crate::peer_protocol::extended::i2p_pex::I2pPex;
use crate::torrent_state::live::i2p_pex::{
    I2P_PEX_INTERVAL, I2pPexDiff, MAX_I2P_PEX_ADDED, whole_list,
};
use tokio::sync::OwnedSemaphorePermit;

/// A route with an I2P endpoint, its TCP and UDP from the kernel.
struct OnI2p(Arc<FakeEndpoint>);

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

    fn i2p(&self) -> Option<Arc<dyn I2pEndpoint>> {
        Some(Arc::clone(&self.0) as Arc<dyn I2pEndpoint>)
    }
}

/// The hash of the I2P peer `n`.
fn hash(n: u8) -> I2pHash {
    I2pHash([n; 32])
}

/// A live torrent on I2P, private when `private` holds, in a session whose
/// route has the I2P endpoint `ours`, and with `disable_pex` as added.
async fn on_i2p(name: &str, ours: &Arc<FakeEndpoint>, private: bool, disable_pex: bool) -> Harness {
    let out = TempDir::with_prefix(name).unwrap();
    let opts = SessionOptions {
        socket_factory: Arc::new(OnI2p(Arc::clone(ours))),
        ..isolated_session_opts(false)
    };
    let session = Session::new_with_opts(out.path().into(), opts)
        .await
        .unwrap();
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
        disable_pex,
        ..Default::default()
    };
    let have = BF::from_boxed_slice(vec![0x00].into());
    Harness::adding(session, out, torrent, crate::Checkpoint::pieces(have), add).await
}

impl Harness {
    /// A live I2P peer at `hash`, connected to us, and the queue of what we
    /// send it. It listens at its destination when `listens` holds.
    fn i2p_peer(&self, hash: I2pHash, listens: bool) -> (PeerHandler, PeerRx) {
        let handle = self.i2p_handle(hash).unwrap();
        let (handler, rx) =
            self.new_peer_at(handle, Id20::new([hash.0[0]; 20]), ConnectionKind::I2p);
        if listens {
            self.peers.listens_at_its_handle(handle);
        }
        (handler, rx)
    }

    /// The handle of the I2P peer at `hash`; None for our own destination.
    fn i2p_handle(&self, hash: I2pHash) -> Option<PeerHandle> {
        self.shared.connector.i2p().unwrap().intern(hash)
    }

    /// Whether the peer list holds the I2P peer at `hash`.
    fn knows_i2p(&self, hash: I2pHash) -> bool {
        self.i2p_handle(hash)
            .is_some_and(|handle| self.peers.with_peer(handle, |_| ()).is_some())
    }

    /// `n` connections held under the torrent's cap, as connection tasks
    /// hold them.
    fn connections_held(&self, n: usize) -> Vec<OwnedSemaphorePermit> {
        (0..n)
            .map(|_| self.peer_semaphore.clone().try_acquire_owned().unwrap())
            .collect()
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
}

/// The next I2P PEX message queued for the peer, and when.
async fn next_i2p_pex(rx: &mut PeerRx) -> (tokio::time::Instant, I2pPex<ByteBufOwned>) {
    loop {
        match rx.recv().await.expect("the peer's writer queue closed") {
            WriterRequest::I2pPex(msg) => return (tokio::time::Instant::now(), msg),
            _ => continue,
        }
    }
}

// libtorrent RC_2_1 src/i2p_pex.cpp:176-180, 413-434: a public torrent on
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
    h.send_i2p_pex(
        &peer,
        &I2pPex::new([own, hash(2), hash(7), hash(8)], [hash(9)]),
    )
    .await
    .unwrap();
    assert!(h.knows_i2p(hash(7)));
    assert!(h.knows_i2p(hash(8)));
    assert!(!h.knows_i2p(hash(9)));
    assert!(h.i2p_handle(own).is_none());
    let sources = h
        .peers
        .with_peer(h.i2p_handle(hash(7)).unwrap(), |p| p.sources())
        .unwrap();
    assert!(sources.contains(PeerSourceFlag::Pex));

    let private = on_i2p("i2p_pex_private_reads", &net.endpoint(3), true, false).await;
    let (peer, _rx) = private.i2p_peer(hash(2), true);
    private
        .send_i2p_pex(&peer, &I2pPex::new([hash(7)], []))
        .await
        .unwrap();
    assert!(!private.knows_i2p(hash(7)));
}

// src/i2p_pex.cpp:213-224, `m_last_pex`: a peer may send six I2P PEX
// messages a minute; the seventh ends the connection.
#[tokio::test]
async fn a_seventh_i2p_pex_message_within_a_minute_ends_the_connection() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_flood", &net.endpoint(1), false, false).await;
    tokio::time::pause();
    let (peer, _rx) = h.i2p_peer(hash(2), true);
    let msg = I2pPex::new([], []);
    for _ in 0..6 {
        h.send_i2p_pex(&peer, &msg).await.unwrap();
    }
    tokio::time::advance(Duration::from_secs(59)).await;
    assert!(h.send_i2p_pex(&peer, &msg).await.is_err());
    tokio::time::advance(Duration::from_secs(1)).await;
    h.send_i2p_pex(&peer, &msg).await.unwrap();
}

// src/i2p_pex.cpp:40-52: a message names the peers connected over I2P
// past their handshake that we dialled or that said they take
// connections; an incoming peer that did not is left out until it does.
#[tokio::test]
async fn the_peers_listed_are_those_that_take_connections() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_listed", &net.endpoint(1), false, false).await;
    let (_a, _ra) = h.i2p_peer(hash(2), true);
    let (_b, _rb) = h.i2p_peer(hash(3), false);
    assert_eq!(h.peers.i2p_pex_listed(), [hash(2)]);
    h.peers
        .listens_at_its_handle(h.i2p_handle(hash(3)).unwrap());
    assert_eq!(h.peers.i2p_pex_listed(), [hash(2), hash(3)]);
}

// src/i2p_pex.cpp:274-384: a connection is sent nothing while the torrent
// has one connection; with a second, the whole list at once, and then,
// a minute apart, the torrent's message of the minute while it has
// changes: the peers listed since the build before, and those dropped.
#[tokio::test]
async fn the_whole_list_goes_first_then_the_changes_a_minute_apart() {
    let net = FakeI2p::default();
    let h = on_i2p("i2p_pex_pace", &net.endpoint(1), false, false).await;
    tokio::time::pause();
    let (a, mut rx) = h.i2p_peer(hash(2), true);
    let mut held = h.connections_held(1);
    let sender = tokio::spawn(h.live.clone().task_send_i2p_pex_to_peer(a.tx.clone()));

    // One connection: nothing until a second goes live.
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());
    held.extend(h.connections_held(1));
    let (_b, _rb) = h.i2p_peer(hash(3), true);
    let (start, first) = next_i2p_pex(&mut rx).await;
    assert_eq!(first, I2pPex::new([hash(2), hash(3)], []));

    // A peer that came, and one that left, a minute later.
    let (_c, _rc) = h.i2p_peer(hash(4), true);
    h.peers.drop_peer(h.i2p_handle(hash(3)).unwrap());
    let (at, second) = next_i2p_pex(&mut rx).await;
    // A minute, to the timer's millisecond.
    assert!(at - start >= I2P_PEX_INTERVAL);
    assert_eq!((at - start).as_secs(), 60);
    assert_eq!(second, I2pPex::new([hash(4)], [hash(3)]));

    // A minute with no change sends nothing; the next one with a change
    // does, at its minute.
    tokio::time::sleep_until(at + I2P_PEX_INTERVAL + I2P_PEX_INTERVAL / 2).await;
    let (_d, _rd) = h.i2p_peer(hash(5), true);
    let (third_at, third) = next_i2p_pex(&mut rx).await;
    assert!(third_at - at >= 2 * I2P_PEX_INTERVAL);
    assert_eq!((third_at - at).as_secs(), 120);
    assert_eq!(third, I2pPex::new([hash(5)], []));
    sender.abort();
    drop(held);
}

// src/i2p_pex.cpp:37, 112-131, 349-361: a message adds at most 50 peers.
// The whole list stops at 50; a build that meets a 51st new peer stops
// there, the 51st counted as listed and those after it as dropped.
#[tokio::test]
async fn a_message_adds_at_most_fifty_peers() {
    let listed: Vec<I2pHash> = (0..60).map(hash).collect();
    assert_eq!(whole_list(listed.clone()).counts(), (MAX_I2P_PEX_ADDED, 0));

    let diff = I2pPexDiff::default();
    let t0 = tokio::time::Instant::now();
    let first = diff.changes(t0, 1, || listed[..10].to_vec()).unwrap();
    assert_eq!(first, I2pPex::new(listed[..10].iter().copied(), []));
    // Within the minute, the same message.
    assert_eq!(
        diff.changes(t0 + Duration::from_secs(59), 1, || unreachable!()),
        Some(first)
    );
    let t1 = t0 + I2P_PEX_INTERVAL;
    let second = diff.changes(t1, 1, || listed.clone()).unwrap();
    assert_eq!(second, I2pPex::new(listed[10..60].iter().copied(), []));
    // Nothing changed: nothing to send.
    let t2 = t1 + I2P_PEX_INTERVAL;
    assert_eq!(diff.changes(t2, 1, || listed.clone()), None);

    let diff = I2pPexDiff::default();
    diff.changes(t0, 1, || listed[..5].to_vec());
    let mut now = listed[5..].to_vec();
    now.extend(&listed[..5]);
    // 55 new, then the five listed before: the walk stops at the 51st new
    // one, so the five are dropped.
    let msg = diff.changes(t1, 1, || now.clone()).unwrap();
    let mut dropped = msg_dropped(&msg);
    assert_eq!(
        msg,
        I2pPex::new(listed[5..55].iter().copied(), dropped.iter().copied())
    );
    dropped.sort_by_key(|h| h.0);
    assert_eq!(dropped, listed[..5]);
    // The 51st was counted as listed, so is not added later.
    let msg = diff.changes(t2, 1, || now.clone()).unwrap();
    assert_eq!(
        msg,
        I2pPex::new(
            listed[56..60]
                .iter()
                .copied()
                .chain(listed[..5].iter().copied()),
            []
        )
    );

    // With no connection the message of the build before stays.
    let diff = I2pPexDiff::default();
    diff.changes(t0, 1, || listed[..1].to_vec());
    assert_eq!(
        diff.changes(t1, 0, || unreachable!()),
        Some(I2pPex::new(listed[..1].iter().copied(), []))
    );
}

/// The peers `msg` drops, in its order.
fn msg_dropped(msg: &I2pPex<ByteBufOwned>) -> Vec<I2pHash> {
    let mut body = Vec::new();
    crate::bencode::bencode_serialize_to_writer(msg.as_borrowed(), &mut body).unwrap();
    let at = body.windows(7).position(|w| w == b"dropped").unwrap() + 7;
    let colon = at + body[at..].iter().position(|&b| b == b':').unwrap();
    body[colon + 1..body.len() - 1]
        .chunks_exact(32)
        .map(|c| I2pHash(c.try_into().unwrap()))
        .collect()
}
