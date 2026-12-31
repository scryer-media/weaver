// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A torrent's lookups as the far node takes them, on a paused clock.

use std::sync::atomic::{AtomicU64, Ordering};

use futures::FutureExt;
use tokio::time::Instant;

use super::*;
use crate::i2p::dht::codec::{Answer, Query};
use crate::i2p::dht::id::CompactNode;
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
        None,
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
// raised to the longer). Once one answers, the next runs 880 s and up to
// 130 s more after (i2pd Torrents.h:71-72, TorrentsTunnel.cpp:1115-1116).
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
        waited >= RETRY && waited <= RETRY + Duration::from_secs(u64::from(RETRY_SPREAD)),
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
        waited >= AGAIN && waited < AGAIN + Duration::from_secs(u64::from(AGAIN_SPREAD)),
        "{waited:?}"
    );
    running.task.abort();
}

/// Each draw a different four bytes, spread over a `u32`'s range.
fn spread() -> Random {
    let next = Arc::new(AtomicU64::new(1));
    Arc::new(move |bytes: &mut [u8]| {
        for chunk in bytes.chunks_mut(4) {
            let n = next.fetch_add(1, Ordering::Relaxed);
            let n = u32::try_from(n).unwrap().wrapping_mul(0x9e37_79b9);
            chunk.copy_from_slice(&n.to_be_bytes()[..chunk.len()]);
        }
        Ok(())
    })
}

// Each torrent draws its own wait after an answered lookup: both fall in
// i2pd's spread (Torrents.h:71-72), and the two torrents' next lookups do
// not begin together.
#[tokio::test(start_paused = true)]
async fn two_torrents_look_again_inside_the_spread_at_their_own_instants() {
    let mut rig = rig_with(true, spread());
    let other = Id20::new([0x3c; 20]);
    let mut peers = futures::stream::select(
        rig.dht.peers(info_hash(), true, None),
        rig.dht.peers(other, true, None),
    );
    let task = tokio::spawn(async move { while peers.next().await.is_some() {} });
    let node = rig.node().await;
    rig.enter(&node).await;

    // Each torrent's first lookup found no node; its second is answered.
    let mut answered = Vec::new();
    while answered.len() < 2 {
        let ask = rig.next_ask().await;
        if let Query::GetPeers { info_hash, .. } = query(&ask) {
            rig.answer_peers(&ask, &[]);
            answered.push((info_hash, Instant::now()));
        }
    }
    let mut again = Vec::new();
    while again.len() < 2 {
        let ask = rig.next_ask().await;
        if let Query::GetPeers { info_hash, .. } = query(&ask) {
            let (_, at) = answered
                .iter()
                .find(|(answered, _)| *answered == info_hash)
                .unwrap();
            let waited = at.elapsed();
            assert!(
                waited >= AGAIN && waited < AGAIN + Duration::from_secs(u64::from(AGAIN_SPREAD)),
                "{waited:?}"
            );
            rig.answer_peers(&ask, &[]);
            again.push(Instant::now());
        }
    }
    assert_ne!(again[0], again[1]);
    task.abort();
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

/// `from` asks the node at `ours` for the peers of `info_hash()`, with
/// transaction `n`: the peers the reply names.
async fn peers_for(far: &mut FakeDht, from: &CompactNode, n: u8) -> Vec<DestHash> {
    use crate::i2p::dht::codec::{self, Ask, Body, Tid};
    use crate::i2p::dht::wire::Carry;
    let ask = Ask::GetPeers {
        info_hash: &info_hash(),
        noseed: false,
    };
    let get = codec::query(&Tid([n; 8]), &from.id, &ask);
    far.deliver(from.hash, from.port.get(), Carry::Repliable, &get);
    let reply = far.next().await;
    assert_eq!((reply.to, reply.protocol()), (from.hash, 18));
    match codec::decode(&reply.payload).unwrap().body {
        Body::Response(response) => response.values,
        other => panic!("not a reply: {other:?}"),
    }
}

// A torrent that announced takes its own entry off the node when it stops,
// as i2psnark does (DHTTracker.java:96-101): a node that asks for its peers
// afterwards is not handed our destination. Nothing goes on the wire for
// it: KRPC has no un-announce.
#[tokio::test(start_paused = true)]
async fn a_stopped_torrent_is_no_longer_handed_out_as_a_peer() {
    let mut rig = rig(true);
    let running = rig.look(true, None);
    let node = rig.node().await;
    rig.enter(&node).await;
    let ask = rig.next_ask().await;
    rig.answer_peers(&ask, &[]);
    let announce = rig.next_ask().await;
    assert!(matches!(query(&announce), Query::AnnouncePeer { .. }));
    let ours = rig.endpoint.hash().unwrap();
    let two = remote(2);
    assert_eq!(peers_for(&mut rig.far, &two, 2).await, vec![ours]);
    running.task.abort();
    let _ = running.task.await;
    assert_eq!(peers_for(&mut rig.far, &two, 3).await, Vec::new());
    assert!(rig.far.try_next().is_none());
    drop(node);
}

// Two lookup streams of one info hash on one node, as a torrent's old and
// new lookups overlap across a re-add or a restart of its task: the old
// stream stopping after the new one announced leaves the new entry, and a
// node asking for the torrent's peers is still handed our destination. The
// new stream stopping takes it off.
#[tokio::test(start_paused = true)]
async fn an_older_stream_stopping_leaves_a_newer_streams_announce() {
    let mut rig = rig(true);
    let old = rig.look(true, None);
    let node = rig.node().await;
    rig.enter(&node).await;
    let ask = rig.next_ask().await;
    rig.answer_peers(&ask, &[]);
    assert!(matches!(
        query(&rig.next_ask().await),
        Query::AnnouncePeer { .. }
    ));
    let new = rig.look(true, None);
    let ask = rig.next_ask().await;
    get_peers(&ask, false);
    rig.answer_peers(&ask, &[]);
    assert!(matches!(
        query(&rig.next_ask().await),
        Query::AnnouncePeer { .. }
    ));
    let ours = rig.endpoint.hash().unwrap();
    let two = remote(2);
    old.task.abort();
    let _ = old.task.await;
    assert_eq!(peers_for(&mut rig.far, &two, 2).await, vec![ours]);
    new.task.abort();
    let _ = new.task.await;
    assert_eq!(peers_for(&mut rig.far, &two, 3).await, Vec::new());
    assert!(rig.far.try_next().is_none());
    drop(node);
}

// A torrent that stops while its walk runs announces nothing when the walk
// ends: no announce_peer goes out, and no node is handed our destination.
#[tokio::test(start_paused = true)]
async fn a_torrent_that_stopped_during_its_walk_announces_nothing() {
    let mut rig = rig(true);
    let running = rig.look(true, None);
    let node = rig.node().await;
    rig.enter(&node).await;
    let ask = rig.next_ask().await;
    running.task.abort();
    let _ = running.task.await;
    rig.answer_peers(&ask, &[]);
    let two = remote(2);
    assert_eq!(peers_for(&mut rig.far, &two, 2).await, Vec::new());
    assert!(rig.far.try_next().is_none());
    drop(node);
}

/// What the route's kept table took, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Took {
    /// A load, and how many rows it read.
    Load(usize),
    SaveBegun,
    SaveDone,
}

/// A route's kept table by id, as the server's, whose saves wait while
/// `open` is false.
struct OrderedStore {
    rows: Mutex<std::collections::HashMap<[u8; 20], crate::i2p::dht::saved::SavedNode>>,
    took: watch::Sender<Vec<Took>>,
    open: watch::Sender<bool>,
}

impl OrderedStore {
    fn new(open: bool) -> Arc<Self> {
        Arc::new(Self {
            rows: Mutex::new(std::collections::HashMap::new()),
            took: watch::Sender::new(Vec::new()),
            open: watch::Sender::new(open),
        })
    }

    async fn until_took(&self, n: usize) -> Vec<Took> {
        self.took
            .subscribe()
            .wait_for(|took| took.len() >= n)
            .await
            .unwrap()
            .clone()
    }
}

impl I2pDhtNodeStore for OrderedStore {
    fn load(
        &self,
    ) -> futures::future::BoxFuture<
        '_,
        Result<crate::i2p::dht::saved::Loaded, crate::i2p::dht::saved::NodeStoreFault>,
    > {
        let nodes: Vec<_> = self.rows.lock().values().copied().collect();
        self.took
            .send_modify(|took| took.push(Took::Load(nodes.len())));
        async move {
            Ok(crate::i2p::dht::saved::Loaded {
                nodes,
                unreadable: Vec::new(),
            })
        }
        .boxed()
    }

    fn save(
        &self,
        delta: crate::i2p::dht::saved::NodesDelta,
    ) -> futures::future::BoxFuture<'_, Result<(), crate::i2p::dht::saved::NodeStoreFault>> {
        self.took.send_modify(|took| took.push(Took::SaveBegun));
        async move {
            let _ = self.open.subscribe().wait_for(|open| *open).await;
            {
                let mut rows = self.rows.lock();
                for id in &delta.remove {
                    rows.remove(&id.0);
                }
                for node in &delta.upsert {
                    rows.insert(node.id, *node);
                }
            }
            self.took.send_modify(|took| took.push(Took::SaveDone));
            Ok(())
        }
        .boxed()
    }
}

/// A leg's DHT keeping its table in `store`, and the sender of its
/// destination.
fn kept_rig(store: &Arc<OrderedStore>) -> (Rig, watch::Sender<Option<Local>>) {
    let endpoint = FakeI2p::default().endpoint(1);
    let far = endpoint.dht();
    let hash = endpoint.hash().unwrap();
    let (local_tx, local) = watch::channel(Some(Local {
        generation: 1,
        destination: Arc::from("ours"),
        hash,
    }));
    let keep = KeepOn {
        store: Arc::clone(store) as Arc<dyn I2pDhtNodeStore>,
        swarm: CancellationToken::new(),
        tasks: TaskTracker::new(),
    };
    let dht = Arc::new(I2pDht::new(
        Arc::clone(&endpoint) as Arc<dyn I2pLeg>,
        local,
        counting(),
        Some(keep),
    ));
    (Rig { far, dht, endpoint }, local_tx)
}

/// The destination changes: generation 2, the same hash.
fn new_destination(rig: &Rig, local: &watch::Sender<Option<Local>>) {
    local.send_replace(Some(Local {
        generation: 2,
        destination: Arc::from("ours"),
        hash: rig.endpoint.hash().unwrap(),
    }));
}

/// The new node's first ping to `remote(1)`, the node it loaded.
async fn pings_kept(rig: &mut Rig) {
    loop {
        let sent = rig.far.next().await;
        if sent.to == remote(1).hash && sent.protocol() == 17 {
            assert_eq!(query(&sent), Query::Ping);
            return;
        }
    }
}

// After a destination change the route's rows are the old node's table as
// its last save wrote it, and the new node loads exactly those: the old
// node's last save is written before the new node's load. Here the old
// node's last save is still being written when the new node starts; the
// new node waits for it, loads the node the old one heard, and pings it.
#[tokio::test(start_paused = true)]
async fn a_new_destinations_node_loads_after_the_old_nodes_last_save_still_being_written() {
    let store = OrderedStore::new(false);
    let (mut rig, local) = kept_rig(&store);
    let old = rig.look(false, None);
    let node = rig.node().await;
    rig.enter(&node).await;
    drop(node);
    assert_eq!(store.until_took(1).await, vec![Took::Load(0)]);
    new_destination(&rig, &local);
    let new = rig.look(false, None);
    // The old node, still held by the old stream, is stopped: its last
    // save begins, and is held.
    assert_eq!(store.until_took(2).await[1], Took::SaveBegun);
    store.open.send_replace(true);
    assert_eq!(
        store.until_took(4).await,
        vec![
            Took::Load(0),
            Took::SaveBegun,
            Took::SaveDone,
            Took::Load(1)
        ]
    );
    pings_kept(&mut rig).await;
    old.task.abort();
    new.task.abort();
}

// The same rows when the old node's last save was written before the new
// node started: it stopped as its last stream did.
#[tokio::test(start_paused = true)]
async fn a_new_destinations_node_loads_the_old_nodes_last_save_written_before_it() {
    let store = OrderedStore::new(true);
    let (mut rig, local) = kept_rig(&store);
    let old = rig.look(false, None);
    let node = rig.node().await;
    rig.enter(&node).await;
    drop(node);
    old.task.abort();
    let _ = old.task.await;
    assert_eq!(
        store.until_took(3).await,
        vec![Took::Load(0), Took::SaveBegun, Took::SaveDone]
    );
    new_destination(&rig, &local);
    let new = rig.look(false, None);
    assert_eq!(store.until_took(4).await[3], Took::Load(1));
    pings_kept(&mut rig).await;
    new.task.abort();
}

// A bind the leg refuses starts no node, and is counted by its typed cause;
// the next lookup binds again and starts one.
#[tokio::test(start_paused = true)]
async fn a_refused_bind_is_counted_by_its_cause_and_tried_again() {
    use crate::session_stats::i2p_dht::I2pDhtBindFailed;
    use weaver_tunnel::i2p::session::{Fault, Table};
    let rig = rig(true);
    rig.far.refuse_binds(Some(Fault::Busy(Table::Ports)));
    let running = rig.look(true, None);
    let counted = loop {
        let counted = rig.dht.counted();
        if counted.bind_failed[I2pDhtBindFailed::PortTaken as usize] == 1 {
            break counted;
        }
        tokio::task::yield_now().await;
    };
    assert!(rig.dht.running().is_none());
    assert_eq!(counted.bind_failed.iter().sum::<u64>(), 1);
    assert_eq!(rig.far.bound(), None);
    rig.far.refuse_binds(None);
    // No node answered: the next lookup runs within the retry's wait.
    tokio::time::advance(RETRY + Duration::from_secs(u64::from(RETRY_SPREAD))).await;
    let node = rig.node().await;
    assert_eq!(rig.far.bound(), Some(node.port().get()));
    assert_eq!(rig.dht.counted().bind_failed.iter().sum::<u64>(), 1);
    running.task.abort();
}

mod legs;
