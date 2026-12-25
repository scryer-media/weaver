// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A live torrent on I2P and the leg's DHT: what its links say and take of
//! it, and the peers its lookups find, read off the datagrams the far node
//! takes.

use super::i2p_pex::{hash, on_i2p_as};
use super::*;
use crate::i2p::dht::codec::{Answer, Query};
use crate::i2p::dht::node::NodeHandle;
use crate::i2p::dht::testing::{answer, next_ask, query, remote};
use crate::i2p::fake::{FakeEndpoint, FakeI2p};
use crate::peer_protocol::extended::MY_EXTENDED_I2P_DHT;
use crate::peer_protocol::extended::i2p_dht::I2pDhtPorts;

/// A torrent on I2P, private when `private` holds, added with `add`, in a
/// session whose I2P DHT runs over `ours`.
async fn on_i2p_dht(
    name: &str,
    ours: &Arc<FakeEndpoint>,
    private: bool,
    add: AddTorrentOptions,
) -> Harness {
    on_i2p_as(name, ours, private, 0x00, add).await
}

/// A handshake naming i2p_dht.
fn names_i2p_dht() -> ExtendedHandshake<ByteBuf<'static>> {
    let mut hs = ExtendedHandshake::new();
    hs.m.i2p_dht = Some(3);
    hs
}

/// The i2p_dht messages queued for a peer, draining its queue.
fn told_ports(rx: &mut PeerRx) -> Vec<I2pDhtPorts> {
    let mut told = Vec::new();
    while let Ok(request) = rx.try_recv() {
        if let WriterRequest::Message(Message::Extended(ExtendedMessage::I2pDht(ports))) = request {
            told.push(ports);
        }
    }
    told
}

fn names_node(port: crate::i2p::dht::id::QueryPort) -> Message<'static> {
    Message::Extended(ExtendedMessage::I2pDht(I2pDhtPorts::ours(port)))
}

impl Harness {
    /// The leg's DHT node, once one runs.
    async fn i2p_dht_node(&self) -> Arc<NodeHandle> {
        let dht = Arc::clone(self.shared.connector.i2p().unwrap().dht());
        loop {
            if let Some(node) = dht.running() {
                return node;
            }
            tokio::task::yield_now().await;
        }
    }
}

// i2psnark names i2p_dht in its handshake whenever its DHT runs
// (Peer.java:311, ExtensionHandler.java:34); i2pd when it supports the DHT
// (Torrents.cpp:2692,2730). A public torrent on I2P names it on its I2P
// links while the leg carries a DHT; a torrent off I2P, a private one, one
// added without the DHT and one on a leg with no DHT name it nowhere.
#[tokio::test]
async fn i2p_dht_is_named_on_an_i2p_link_of_a_public_torrent_on_a_dht_leg_alone() {
    let net = FakeI2p::default();
    let ours = net.endpoint(1);
    let _far = ours.dht();
    let h = on_i2p_dht("i2p_dht_named", &ours, false, AddTorrentOptions::default()).await;
    let (peer, _rx) = h.i2p_peer(hash(2), true);
    assert_eq!(h.advertised(&peer).i2p_dht, Some(MY_EXTENDED_I2P_DHT));

    let off = Harness::new("i2p_dht_tcp").await;
    let (tcp, _rx) = off.peer("127.0.0.1:6881");
    assert_eq!(off.advertised(&tcp).i2p_dht, None);

    for (name, private, disable_dht, carries) in [
        ("i2p_dht_private", true, false, true),
        ("i2p_dht_disabled", false, true, true),
        ("i2p_dht_no_leg_dht", false, false, false),
    ] {
        let ours = net.endpoint(3);
        let _far = carries.then(|| ours.dht());
        let add = AddTorrentOptions {
            disable_dht,
            ..Default::default()
        };
        let h = on_i2p_dht(name, &ours, private, add).await;
        let (peer, _rx) = h.i2p_peer(hash(2), true);
        assert_eq!(h.advertised(&peer).i2p_dht, None, "{name}");
    }
}

// A peer that names i2p_dht is told our node's query port and the raw port
// after it, once a connection (i2psnark PeerCoordinator.java:1580-1585,
// 1634-1647; i2pd Torrents.cpp:2692-2693). The node a peer names is pinged
// repliable at its query port (i2psnark `gotPort`, PeerCoordinator.java:
// 1712-1716); a second message on the connection asks nothing more.
#[tokio::test]
async fn a_peer_naming_i2p_dht_is_told_our_port_and_the_node_it_names_is_pinged() {
    let net = FakeI2p::default();
    let ours = net.endpoint(1);
    let mut far = ours.dht();
    let h = on_i2p_dht("i2p_dht_told", &ours, false, AddTorrentOptions::default()).await;
    let node = h.i2p_dht_node().await;
    let one = remote(1);
    let (peer, mut rx) = h.i2p_peer(one.hash, true);
    (&peer).on_extended_handshake(&names_i2p_dht()).unwrap();
    (&peer).on_extended_handshake(&names_i2p_dht()).unwrap();
    assert_eq!(told_ports(&mut rx), vec![I2pDhtPorts::ours(node.port())]);

    (&peer)
        .on_received_message(names_node(one.port))
        .await
        .unwrap();
    (&peer)
        .on_received_message(names_node(one.port))
        .await
        .unwrap();
    let two = remote(2);
    let (second, _rx) = h.i2p_peer(two.hash, true);
    (&second)
        .on_received_message(names_node(two.port))
        .await
        .unwrap();
    for to in [&one, &two] {
        let ping = far.next().await;
        assert_eq!(ping.to, to.hash);
        assert_eq!(ping.protocol(), 17);
        assert_eq!(ping.to_port, to.port.get());
        assert_eq!(ping.from_port, node.port().get());
        assert_eq!(query(&ping), Query::Ping);
    }
}

// Our node's ports are told on a flag of their own, apart from BEP 5
// PORT's: a PORT taken as sent on the connection does not stand for them.
#[tokio::test]
async fn our_i2p_dht_ports_are_told_apart_from_a_bep5_port() {
    let net = FakeI2p::default();
    let ours = net.endpoint(1);
    let _far = ours.dht();
    let h = on_i2p_dht("i2p_dht_apart", &ours, false, AddTorrentOptions::default()).await;
    let node = h.i2p_dht_node().await;
    let (peer, mut rx) = h.i2p_peer(remote(1).hash, true);
    peer.sent_dht_port
        .store(true, std::sync::atomic::Ordering::Relaxed);
    (&peer).on_extended_handshake(&names_i2p_dht()).unwrap();
    assert_eq!(told_ports(&mut rx), vec![I2pDhtPorts::ours(node.port())]);
    assert!(
        peer.sent_i2p_dht_port
            .load(std::sync::atomic::Ordering::Relaxed)
    );
}

// A private torrent on I2P neither tells its peers of a node nor takes one
// from them: a peer's i2p_dht starts nothing and asks nothing.
#[tokio::test]
async fn a_private_torrent_on_i2p_takes_no_node_from_its_peers() {
    let net = FakeI2p::default();
    let ours = net.endpoint(1);
    let mut far = ours.dht();
    let h = on_i2p_dht(
        "i2p_dht_private_peers",
        &ours,
        true,
        AddTorrentOptions::default(),
    )
    .await;
    let one = remote(1);
    let (peer, mut rx) = h.i2p_peer(one.hash, true);
    (&peer).on_extended_handshake(&names_i2p_dht()).unwrap();
    assert_eq!(told_ports(&mut rx), Vec::new());
    (&peer)
        .on_received_message(names_node(one.port))
        .await
        .unwrap();
    assert!(h.live.i2p_dht().is_none());
    assert!(h.shared.connector.i2p().unwrap().dht().running().is_none());
    assert!(far.try_next().is_none());
    assert_eq!(far.bound(), None);
}

// The peers a lookup finds join the torrent's list as found on the DHT,
// and the torrent then announces raw to the token holder's port after its
// query port. The node gives its ports back once the torrent, its last
// public torrent on I2P, stops.
#[tokio::test]
async fn peers_a_lookup_finds_join_the_list_and_the_node_stops_with_the_torrent() {
    let net = FakeI2p::default();
    let ours = net.endpoint(1);
    let mut far = ours.dht();
    let h = on_i2p_dht("i2p_dht_found", &ours, false, AddTorrentOptions::default()).await;
    let node = h.i2p_dht_node().await;
    tokio::time::pause();
    let one = remote(1);
    let (peer, _rx) = h.i2p_peer(one.hash, true);
    (&peer)
        .on_received_message(names_node(one.port))
        .await
        .unwrap();
    let ping = far.next().await;
    assert_eq!(query(&ping), Query::Ping);
    answer(&far, &one, &ping, &Answer::Pong);

    let ask = next_ask(&mut far, &one).await;
    assert_eq!(
        query(&ask),
        Query::GetPeers {
            info_hash: h.shared.info_hash,
            noseed: false
        }
    );
    let found = hash(7);
    answer(
        &far,
        &one,
        &ask,
        &Answer::Peers {
            token: b"tok1",
            values: &[found],
        },
    );
    let sources = loop {
        let sources = h
            .i2p_handle(found)
            .and_then(|handle| h.peers.with_peer(handle, |p| p.sources()));
        if let Some(sources) = sources {
            break sources;
        }
        tokio::task::yield_now().await;
    };
    assert!(sources.contains(PeerSourceFlag::Dht));

    let announce = next_ask(&mut far, &one).await;
    assert_eq!(announce.protocol(), 18);
    assert_eq!(announce.to_port, one.port.get() + 1);
    assert_eq!(
        query(&announce),
        Query::AnnouncePeer {
            info_hash: h.shared.info_hash,
            token: b"tok1",
            seed: false
        }
    );

    drop(node);
    let _paused = h.live.pause().unwrap();
    while far.bound().is_some() {
        tokio::task::yield_now().await;
    }
    assert!(h.shared.connector.i2p().unwrap().dht().running().is_none());
}
