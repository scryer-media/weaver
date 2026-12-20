// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Two sessions' nodes over two built-in legs on one in-process router
//! network: every datagram crosses the router's pump, garlic and framing,
//! and each port takes only the kind it was bound for. A query counted as
//! asked came Datagram1 to a query port; a reply counted as answered came
//! raw to the port after it.

use std::sync::atomic::AtomicBool;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weaver_tunnel::i2p::fixture::BuiltInNetwork;

use super::*;
use crate::i2p::I2pTransport;
use crate::i2p::dht::counters::Method;
use crate::listen::Accept;
use crate::peer_book::{Endpoint, PEER_BOOK_LIMIT, PeerBook};
use crate::stream_connect::{PeerTransport, SingleStatAtomic, Tally};

/// A session's I2P transport over a leg of its own on `network`, its
/// destination known.
async fn transport(network: &BuiltInNetwork) -> Arc<I2pTransport> {
    let leg: Arc<dyn I2pLeg> = Arc::new(network.leg().await);
    let transport = Arc::new(I2pTransport::new(
        leg,
        Arc::new(PeerBook::new(PEER_BOOK_LIMIT)),
        None,
    ));
    let _ = transport.local.clone().wait_for(Option::is_some).await;
    transport
}

fn hash_of(transport: &I2pTransport) -> DestHash {
    transport.local().unwrap().hash
}

// A peer names the leecher's node to the seeder, which pings it; the
// leecher explores its own id and asks the seeder; the seeder's lookup asks
// the leecher and announces to it as a seed; the leecher's lookup then
// finds the seeder, which it dials over the leg.
#[tokio::test]
async fn two_nodes_over_built_in_legs_find_and_dial_each_other() {
    let network = BuiltInNetwork::new();
    let (seeder, leecher) = (transport(&network).await, transport(&network).await);
    let (seeder_hash, leecher_hash) = (hash_of(&seeder), hash_of(&leecher));
    let seeding = seeder.dht().node().await.unwrap().unwrap();
    let leeching = leecher.dht().node().await.unwrap().unwrap();

    // ping
    seeding.ping(leecher_hash, leeching.port());
    seeding.until(|s| s.answered(Method::Ping) == 1).await;
    assert_eq!(leeching.stats().asked(Method::Ping), 1);

    // find_node: the leecher entered the seeder when it asked.
    leeching.explore().await;
    leeching.until(|s| s.answered(Method::FindNode) == 1).await;
    assert_eq!(seeding.stats().asked(Method::FindNode), 1);

    // get_peers, then announce_peer as a seed.
    let seed: Holding = Arc::new(|| Holds {
        finished: true,
        seed: true,
    });
    let mut announcing = seeder.dht().peers(info_hash(), true, Some(seed));
    let held = tokio::spawn(async move { while announcing.next().await.is_some() {} });
    seeding
        .until(|s| s.answered(Method::AnnouncePeer) == 1)
        .await;
    let leeching_stats = leeching.stats();
    assert_eq!(leeching_stats.asked(Method::GetPeers), 1);
    assert_eq!(leeching_stats.asked(Method::AnnouncePeer), 1);

    // The leecher's lookup asks the seeder and finds it, then dials it.
    let mut looking = leecher.dht().peers(info_hash(), false, None);
    assert_eq!(looking.next().await, Some(seeder_hash));
    assert_eq!(seeding.stats().asked(Method::GetPeers), 1);
    let accepting = seeder.acceptor();
    let taken = tokio::spawn(async move { accepting.accept().await.unwrap() });
    network.accepting(seeder_hash).await;
    let to = leecher.intern(seeder_hash).unwrap();
    let (stat, expired) = (SingleStatAtomic::default(), AtomicBool::new(false));
    let mut link = leecher
        .dial(to, Tally::new(&stat, &expired))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(link.peer, to);
    let mut taken = taken.await.unwrap();
    assert_eq!(
        seeder.book_endpoint(taken.peer),
        Some(Endpoint::I2p(leecher_hash))
    );
    link.write.write_all(b"hello").await.unwrap();
    let mut got = [0; 5];
    taken.read.read_exact(&mut got).await.unwrap();
    assert_eq!(&got, b"hello");
    held.abort();
}
