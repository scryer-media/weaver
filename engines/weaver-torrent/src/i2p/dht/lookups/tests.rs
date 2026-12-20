// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A torrent's lookups as the far node takes them, on a paused clock.

use std::sync::atomic::{AtomicU64, Ordering};

use futures::FutureExt;
use tokio::time::Instant;

use super::*;
use crate::i2p::dht::codec::{Answer, Query};
use crate::i2p::dht::testing::{answer, enter, next_ask, query, remote};
use crate::i2p::fake::{FakeDht, FakeEndpoint, FakeI2p, SentDht};

fn info_hash() -> Id20 {
    Id20::new([0x5a; 20])
}

/// Draws counting up, so every id and token differs.
fn counting() -> Random {
    let next = Arc::new(AtomicU64::new(1));
    Arc::new(move |bytes: &mut [u8]| {
        for chunk in bytes.chunks_mut(8) {
            let n = next.fetch_add(1, Ordering::Relaxed).to_be_bytes();
            chunk.copy_from_slice(&n[..chunk.len()]);
        }
        Ok(())
    })
}

struct Rig {
    far: FakeDht,
    dht: Arc<I2pDht>,
    endpoint: Arc<FakeEndpoint>,
}

/// A leg's DHT over the fake endpoint, carrying one when `carries` holds.
fn rig(carries: bool) -> Rig {
    rig_with(carries, counting())
}

fn rig_with(carries: bool, random: Random) -> Rig {
    let endpoint = FakeI2p::default().endpoint(1);
    // A leg carries a DHT once its far side is taken; one that does not
    // gets the far side of an endpoint no node binds on.
    let far = match carries {
        true => endpoint.dht(),
        false => FakeI2p::default().endpoint(2).dht(),
    };
    let hash = endpoint.hash().unwrap();
    let (_, local) = watch::channel(Some(Local {
        generation: 1,
        destination: Arc::from("ours"),
        hash,
    }));
    let dht = Arc::new(I2pDht::new(
        Arc::clone(&endpoint) as Arc<dyn I2pLeg>,
        local,
        random,
    ));
    Rig { far, dht, endpoint }
}

/// What a running stream found, peer by peer.
struct Running {
    found: tokio::sync::mpsc::UnboundedReceiver<DestHash>,
    task: tokio::task::JoinHandle<()>,
}

impl Rig {
    /// Holds the lookups of `info_hash()` running, as a torrent does.
    fn look(&self, announce: bool, holding: Option<Holding>) -> Running {
        let mut peers = self.dht.peers(info_hash(), announce, holding);
        let (tx, found) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            while let Some(peer) = peers.next().await {
                let _ = tx.send(peer);
            }
        });
        Running { found, task }
    }

    /// The node, once one runs.
    async fn node(&self) -> Arc<NodeHandle> {
        loop {
            if let Some(node) = self.dht.running() {
                return node;
            }
            tokio::task::yield_now().await;
        }
    }

    /// `remote` pings our node and is answered: it is then in the table.
    async fn enter(&mut self, node: &NodeHandle) {
        enter(&mut self.far, &remote(1), node.port()).await;
    }

    /// The next get_peers or announce_peer to `remote`.
    async fn next_ask(&mut self) -> SentDht {
        next_ask(&mut self.far, &remote(1)).await
    }

    /// `remote` answers the get_peers `sent` with `values` and a token.
    fn answer_peers(&self, sent: &SentDht, values: &[DestHash]) {
        let peers = Answer::Peers {
            token: b"tok1",
            values,
        };
        answer(&self.far, &remote(1), sent, &peers);
    }
}

/// A get_peers: repliable to `remote`'s query port, of `info_hash()`.
#[track_caller]
fn get_peers(sent: &SentDht, noseed: bool) {
    assert_eq!(sent.protocol(), 17);
    assert_eq!(sent.to_port, remote(1).port.get());
    assert_eq!(
        query(sent),
        Query::GetPeers {
            info_hash: info_hash(),
            noseed
        }
    );
}

// The first lookup runs at once. With no node answering, the next runs 100
// to 140 s later (i2pd Torrents.h:73-74, 100 s plus up to 30 s; i2psnark's
// next pass at 90 s, TrackerClient.java:85,481-485, the wait of both
// raised to the longer). Once one answers, the next runs 19 minutes after
// (i2psnark TrackerClient.java:89; i2pd 880 to 1010 s, Torrents.h:71-72).
// The announce goes raw to the port after the token holder's query port,
// as a leecher.
#[tokio::test(start_paused = true)]
async fn lookups_run_at_once_then_on_the_wait_their_answer_sets() {
    let mut rig = rig(true);
    let mut running = rig.look(true, None);
    let node = rig.node().await;
    let began = Instant::now();
    rig.enter(&node).await;

    let first = rig.next_ask().await;
    let waited = began.elapsed();
    assert!(
        waited >= RETRY && waited <= RETRY + Duration::from_secs(RETRY_SPREAD),
        "{waited:?}"
    );
    get_peers(&first, false);
    let peer = DestHash::new([7; 32]);
    rig.answer_peers(&first, &[peer]);
    let answered = Instant::now();
    assert_eq!(running.found.recv().await, Some(peer));

    let announce = rig.next_ask().await;
    assert_eq!(announce.protocol(), 18);
    assert_eq!(announce.to_port, remote(1).port.get() + 1);
    assert_eq!(
        query(&announce),
        Query::AnnouncePeer {
            info_hash: info_hash(),
            token: b"tok1",
            seed: false
        }
    );
    let again = rig.next_ask().await;
    get_peers(&again, false);
    let waited = answered.elapsed();
    assert!(
        waited >= AGAIN && waited <= AGAIN + Duration::from_millis(1),
        "{waited:?}"
    );
    running.task.abort();
}

// What the torrent holds is read at each lookup: a torrent that wants no
// more pieces asks for no seeds (i2psnark KRPC.java:762-764), and a seed
// announces as one.
#[tokio::test(start_paused = true)]
async fn a_seed_asks_for_no_seeds_and_announces_as_one() {
    let mut rig = rig(true);
    let holding: Holding = Arc::new(|| Holds {
        finished: true,
        seed: true,
    });
    let running = rig.look(true, Some(holding));
    let node = rig.node().await;
    rig.enter(&node).await;
    let ask = rig.next_ask().await;
    get_peers(&ask, true);
    rig.answer_peers(&ask, &[]);
    let announce = rig.next_ask().await;
    assert_eq!(
        query(&announce),
        Query::AnnouncePeer {
            info_hash: info_hash(),
            token: b"tok1",
            seed: true
        }
    );
    running.task.abort();
}

// A magnet without its metadata looks up its peers and never announces
// itself: after an answered lookup, the next datagram to the token holder
// is the next lookup.
#[tokio::test(start_paused = true)]
async fn a_lookup_that_does_not_announce_only_asks() {
    let mut rig = rig(true);
    let mut running = rig.look(false, None);
    let node = rig.node().await;
    rig.enter(&node).await;
    let ask = rig.next_ask().await;
    get_peers(&ask, false);
    let peer = DestHash::new([7; 32]);
    rig.answer_peers(&ask, &[peer]);
    assert_eq!(running.found.recv().await, Some(peer));
    let next = rig.next_ask().await;
    get_peers(&next, false);
    running.task.abort();
}

// One node per leg, held by every torrent's lookups: it runs while one
// does, gives its ports back with the last, and the next lookup starts a
// new one.
#[tokio::test(start_paused = true)]
async fn the_node_runs_while_a_lookup_holds_it() {
    let rig = rig(true);
    let one = rig.look(true, None);
    let node = rig.node().await;
    let port = node.port().get();
    assert_eq!(rig.far.bound(), Some(port));
    let two = rig.look(true, None);
    two.task.abort();
    let _ = two.task.await;
    assert_eq!(rig.far.bound(), Some(port));
    drop(node);
    one.task.abort();
    let _ = one.task.await;
    while rig.far.bound().is_some() {
        tokio::task::yield_now().await;
    }
    assert!(rig.dht.running().is_none());
    let three = rig.look(true, None);
    let node = rig.node().await;
    assert_eq!(rig.far.bound(), Some(node.port().get()));
    three.task.abort();
}

// On a leg that carries no DHT, as the external router's does not, no node
// starts and a lookup finds nothing, with no error.
#[tokio::test(start_paused = true)]
async fn no_node_starts_on_a_leg_without_a_dht() {
    let rig = rig(false);
    assert!(!rig.dht.carries());
    let mut peers = rig.dht.peers(info_hash(), true, None);
    assert!(peers.next().now_or_never().is_none());
    assert!(rig.dht.running().is_none());
    assert_eq!(rig.far.bound(), None);
    drop(rig.endpoint);
}

// With the random source failing, no port or id is drawn: no node starts,
// nothing is bound, and the torrent's lookups end rather than run on a
// fixed port or wait.
#[tokio::test(start_paused = true)]
async fn lookups_end_when_the_random_source_fails() {
    let failing: Random = Arc::new(|_: &mut [u8]| Err(getrandom::Error::UNEXPECTED));
    let rig = rig_with(true, failing);
    let mut peers = rig.dht.peers(info_hash(), true, None);
    assert_eq!(peers.next().await, None);
    assert!(rig.dht.running().is_none());
    assert_eq!(rig.far.bound(), None);
}

mod legs;
