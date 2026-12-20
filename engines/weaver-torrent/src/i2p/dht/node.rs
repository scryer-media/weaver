// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A DHT node over its two ports: it answers other nodes, walks the table
//! for torrents' peers and announces to the nodes nearest them, and
//! explores the table's quiet buckets.
//!
//! Answering:
//! - Every datagram passes its sender's limit before it is read: 50 in 10
//!   s, then 5 minutes ignored, 20 senders tracked (libtorrent
//!   `dos_blocker`, src/kademlia/dos_blocker.cpp, settings_pack.cpp:374-375).
//! - A query other than an announce must come repliable, its sender's id
//!   bound to the signer's destination and from-port; one that comes raw
//!   is dropped, as i2pd drops it (TorrentsDHT.cpp:566-567). The sender is
//!   then entered in the table.
//! - A reply goes raw to the asker's from-port + 1 (KRPC.java:928-951;
//!   TorrentsDHT.cpp:630-635), within a budget of 8000 bytes a second, 3 s
//!   of it at once (libtorrent `dht_upload_rate_limit`,
//!   settings_pack.cpp:312, dht_tracker.cpp:630-660), so the node cannot
//!   be made to send much more than it is sent.
//! - find_node is answered with the 8 nodes nearest the target, the asker
//!   left out (KRPC.java:1271-1289); get_peers with a fresh token and up
//!   to 36 peers, or with the token and the nearest nodes when none are
//!   held (KRPC.java:1294-1332); an announce with a token we handed that
//!   node, by a pong (KRPC.java:1339-1356; TorrentsDHT.cpp:688-705).
//!
//! Asking:
//! - At most [`WALKS`] torrents' lookups walk at once; the rest wait in the
//!   node's queue, first come first served, and none is turned away.
//! - A get_peers walk asks one node at a time, nearest first, at most 22
//!   (i2pd `DHT_MAX_NUM_GET_PEERS_ATTEMPTS`, TorrentsDHT.h; i2psnark asks
//!   up to 30, KRPC.java:341), each given 25 s (i2pd
//!   `DHT_QUERY_EXPIRATION_TIME`; i2psnark waits 15 to 25 s,
//!   KRPC.java:385), and starts no query after 5 minutes (i2psnark's get
//!   peers time, TrackerClient.java:716-768). It ends at the first reply
//!   naming peers (KRPC.java:396-412), or once no node left to ask is
//!   nearer than the nearest that answered (KRPC.java:430-435).
//! - Its torrent's announce then goes raw to the port after the query port
//!   of the 4 nearest nodes that answered with a token (i2psnark
//!   `TrackerClient.DHT_ANNOUNCE_PEERS`, TrackerClient.java:91; i2pd
//!   `DHT_MAX_NUM_CLOSEST_NODES_TO_ANNOUNCE`, TorrentsDHT.cpp:956-967).
//! - A find_node walk explores: our own id 90 s after the node starts
//!   (i2pd `DHT_INITIAL_EXPLORATORY_INTERVAL`; i2psnark's first is at 5 s,
//!   KRPC.java:637), then every 877 s each bucket quiet for 15 minutes
//!   (i2psnark `EXPLORE_TIME`, KRPC.java:159; i2pd explores every 230 to
//!   270 s). It asks at most 8 nodes (KRPC.java:1749-1776; i2pd
//!   `DHT_MAX_NUM_FIND_NODE_ATTEMPTS`), each given 60 s (i2psnark's; i2pd
//!   25 s).
//! - A ping or an announce is given 75 s (i2psnark
//!   `DEFAULT_QUERY_TIMEOUT`, KRPC.java:155; i2pd 25 s).
//! - Nodes named in a reply are asked by the walk, never entered on that
//!   word; a node is entered once it answers.
//!
//! Every wait above is the longer of the two references': fewer queries
//! for the same work.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::debug_span;
use weaver_tunnel::pipe::DialError;

use crate::core::hash_id::Id20;
use crate::dht::query_limiter::QueryLimiter;
use crate::dht::send_quota::{DHT_UPLOAD_RATE_LIMIT, SendQuota};
use crate::network::DestHash;
use crate::tracker::tracker_comms_udp::{Random, RandomFailed};

use super::codec::{self, Answer, Ask, Body, Query, Response, Tid};
#[cfg(test)]
use super::counters::Stats;
use super::counters::{Counters, Dropped, Method};
use super::draw::{self, Undrawn};
use super::id::{CompactNode, ID_LEN, NodeId, QueryPort};
use super::store::PeerStore;
use super::table::{self, K, RoutingTable, shrink_map, shrink_vec};
use super::tokens::Tokens;
use super::wire::{Carry, DhtPorts, Inbound};

/// The most queries waiting for a reply at once: walks, their announces
/// and pings. [`WALKS`] walks each wait on one query and then announce to
/// 4 nodes; pings take at most [`PINGS`].
pub(crate) const PENDING: usize = 128;

/// The most torrent lookups walking at once. Those past it wait their turn
/// in the node's queue, first come first served.
pub(crate) const WALKS: usize = 16;

/// The most pings waiting at once, for nodes peers named.
pub(crate) const PINGS: usize = 32;

/// The most nodes a walk keeps to ask, nearest first.
const CANDIDATES: usize = 64;

/// The most datagrams waiting to be read; one past it is dropped.
const BACKLOG: usize = 64;

/// The most pings of nodes peers named waiting to be read; one past it is
/// not asked.
const COMMANDS: usize = 64;

pub(crate) const GET_PEERS_QUERIES: usize = 22;
pub(crate) const GET_PEERS_WAIT: Duration = Duration::from_secs(25);
pub(crate) const GET_PEERS_TIME: Duration = Duration::from_secs(5 * 60);
pub(crate) const FIND_NODE_QUERIES: usize = 8;
pub(crate) const FIND_NODE_WAIT: Duration = Duration::from_secs(60);
pub(crate) const QUERY_WAIT: Duration = Duration::from_secs(75);
pub(crate) const ANNOUNCE_TO: usize = 4;
pub(crate) const FIRST_EXPLORE: Duration = Duration::from_secs(90);
pub(crate) const EXPLORE_EVERY: Duration = Duration::from_secs(877);

/// How often expired nodes, tokens and peers are dropped (i2psnark's
/// `CLEAN_TIME`, KRPC.java:158; i2pd checks every 73 s).
pub(crate) const CLEAN_EVERY: Duration = Duration::from_secs(63);

/// What a lookup found.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Found {
    pub peers: Vec<DestHash>,
    pub outcome: Outcome,
}

/// How a lookup ended.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Some node answered.
    Answered,
    /// No node answered, or none was there to ask.
    #[default]
    Unanswered,
    /// The system's random source failed: the walk stopped there, and
    /// announced nothing.
    RandomFailed,
}

/// A torrent's lookup.
pub(crate) struct Lookup {
    pub info_hash: Id20,
    /// Seeds are not wanted: the torrent is complete.
    pub noseed: bool,
    /// Announce the torrent once the walk ends, as a seed or not. `None`
    /// for a lookup that announces nothing.
    pub announce: Option<bool>,
    pub found: oneshot::Sender<Found>,
}

/// The lookups waiting for one of the [`WALKS`] places, first come first
/// served, shared by a node and its handle. Each entry is one lookup asked
/// and not yet begun, of constant size: a torrent asks for one lookup of
/// an info hash at a time and waits for its answer, and an entry whose
/// asker went is taken out ([`Queued`]).
#[derive(Default)]
struct Queue {
    waiting: parking_lot::Mutex<Waiting>,
    /// Rung when a lookup joins the queue, or a walk ends.
    ready: tokio::sync::Notify,
}

#[derive(Default)]
struct Waiting {
    lookups: BTreeMap<u64, Lookup>,
    next: u64,
}

/// A lookup's place in its node's queue. Dropped while the lookup still
/// waits, it leaves the queue.
#[must_use = "a place dropped takes its lookup out of the queue"]
pub(crate) struct Queued {
    queue: Arc<Queue>,
    place: u64,
}

impl Drop for Queued {
    fn drop(&mut self) {
        self.queue.waiting.lock().lookups.remove(&self.place);
    }
}

enum Command {
    /// A peer named its node: ask it whether it is one.
    Ping { hash: DestHash, port: QueryPort },
    /// Answers the bytes the node's state holds, for a test to read.
    #[cfg(test)]
    Held(oneshot::Sender<usize>),
    /// Runs the explore due next now, for a test.
    #[cfg(test)]
    Explore,
}

/// A running node. Dropping it stops the node and gives back all it held.
pub(crate) struct NodeHandle {
    commands: mpsc::Sender<Command>,
    queue: Arc<Queue>,
    counters: Arc<Counters>,
    own: CompactNode,
    _stop: DropGuard,
}

impl NodeHandle {
    /// Queues a lookup; it walks once one of the [`WALKS`] places is its,
    /// and `found` is answered when the walk ends. Holding the place keeps
    /// it queued.
    pub(crate) fn lookup(&self, lookup: Lookup) -> Queued {
        let place = {
            let mut waiting = self.queue.waiting.lock();
            let place = waiting.next;
            waiting.next += 1;
            waiting.lookups.insert(place, lookup);
            place
        };
        self.queue.ready.notify_one();
        // A node that stopped takes no more: the lookup is answered with
        // nothing found, whether it came before the stop's sweep or after.
        if self.stopped() {
            self.queue.waiting.lock().lookups.remove(&place);
        }
        Queued {
            queue: Arc::clone(&self.queue),
            place,
        }
    }

    /// The bytes the node's state holds, read on its turn: after every
    /// command sent before, and every datagram whose answer came before.
    #[cfg(test)]
    pub(crate) async fn held(&self) -> usize {
        let (tx, rx) = oneshot::channel();
        self.commands.send(Command::Held(tx)).await.unwrap();
        rx.await.unwrap()
    }

    /// A peer named its node at `port`.
    pub(crate) fn ping(&self, hash: DestHash, port: QueryPort) {
        let _ = self.commands.try_send(Command::Ping { hash, port });
    }

    /// What the node counted since it started.
    pub(crate) fn counted(&self) -> crate::session_stats::i2p_dht::I2pDhtSnapshot {
        self.counters.snapshot()
    }

    #[cfg(test)]
    pub(crate) fn stats(&self) -> Stats {
        self.counters.snapshot()
    }

    /// The node's counts once `done` holds of them.
    #[cfg(test)]
    pub(crate) async fn until(&self, done: impl Fn(&Stats) -> bool) -> Stats {
        let mut changed = self.counters.subscribe();
        loop {
            let stats = self.stats();
            if done(&stats) {
                return stats;
            }
            changed.changed().await.unwrap();
        }
    }

    /// Runs the explore due next at once rather than at its time.
    #[cfg(test)]
    pub(crate) async fn explore(&self) {
        self.commands.send(Command::Explore).await.unwrap();
    }

    /// The node's query port.
    pub(crate) fn port(&self) -> QueryPort {
        self.own.port
    }

    /// Whether the node stopped: its ports ended, and it answers nothing
    /// more.
    pub(crate) fn stopped(&self) -> bool {
        self.commands.is_closed()
    }
}

/// Starts a node as `own` on `ports`.
pub(crate) fn start(ports: Box<dyn DhtPorts>, own: CompactNode, random: Random) -> NodeHandle {
    let stop = CancellationToken::new();
    let counters = Arc::new(Counters::default());
    let ports: Arc<dyn DhtPorts> = Arc::from(ports);
    let (inbound_tx, inbound) = mpsc::channel(BACKLOG);
    let (commands_tx, commands) = mpsc::channel(COMMANDS);
    let queue = Arc::new(Queue::default());
    {
        let (ports, counters) = (Arc::clone(&ports), Arc::clone(&counters));
        crate::core::spawn_utils::spawn_with_cancel(
            debug_span!("i2p_dht_read"),
            "i2p_dht_read",
            stop.clone(),
            async move { read(&*ports, &inbound_tx, &counters).await },
        );
    }
    let now = Instant::now();
    let node = Node {
        own,
        ports,
        random,
        counters: Arc::clone(&counters),
        table: RoutingTable::new(own.id),
        tokens: Tokens::default(),
        store: PeerStore::default(),
        limiter: QueryLimiter::new(),
        quota: SendQuota::new(DHT_UPLOAD_RATE_LIMIT, now),
        pending: HashMap::new(),
        deadlines: BTreeSet::new(),
        queue: Arc::clone(&queue),
        walks: HashMap::new(),
        peer_walks: 0,
        next_walk: 0,
        explores: Vec::new(),
        exploring: false,
        explored: false,
        pings: 0,
        next_clean: now + CLEAN_EVERY,
        next_explore: now + FIRST_EXPLORE,
    };
    let ended = Arc::clone(&queue);
    crate::core::spawn_utils::spawn_with_cancel(
        debug_span!("i2p_dht"),
        "i2p_dht",
        stop.clone(),
        async move {
            let result = node.run(inbound, commands).await;
            // The lookups still waiting are answered: nothing found.
            std::mem::take(&mut ended.waiting.lock().lookups);
            result
        },
    );
    NodeHandle {
        commands: commands_tx,
        queue,
        counters,
        own,
        _stop: stop.drop_guard(),
    }
}

async fn read(
    ports: &dyn DhtPorts,
    inbound: &mpsc::Sender<Inbound>,
    counters: &Counters,
) -> Result<(), DialError> {
    loop {
        let datagram = ports.recv().await?;
        match inbound.try_send(datagram) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(_)) => counters.dropped(Dropped::Backlog),
            Err(mpsc::error::TrySendError::Closed(_)) => return Ok(()),
        }
    }
}

/// Whom a query went to. A ping to a node a peer named knows no id yet.
#[derive(Clone, Copy)]
struct Asked {
    hash: DestHash,
    port: QueryPort,
    id: Option<NodeId>,
}

impl From<CompactNode> for Asked {
    fn from(node: CompactNode) -> Self {
        Self {
            hash: node.hash,
            port: node.port,
            id: Some(node.id),
        }
    }
}

#[derive(Clone, Copy)]
enum Purpose {
    Ping,
    Walk(u64),
    Announce,
}

struct Pending {
    to: Asked,
    method: Method,
    purpose: Purpose,
    deadline: Instant,
}

enum Goal {
    Peers {
        info_hash: Id20,
        noseed: bool,
        announce: Option<bool>,
        found: oneshot::Sender<Found>,
    },
    Explore,
}

struct Walk {
    goal: Goal,
    target: [u8; ID_LEN],
    /// Nodes to ask, by distance.
    candidates: BTreeMap<[u8; ID_LEN], CompactNode>,
    asked: HashSet<NodeId>,
    /// Nodes that answered, by distance, with the token each gave.
    heard: BTreeMap<[u8; ID_LEN], (CompactNode, Option<Vec<u8>>)>,
    queries: usize,
    /// No query is started after this.
    ends: Instant,
    waiting: bool,
    peers: Vec<DestHash>,
    done: bool,
    /// The random source failed: no query is started after.
    failed: bool,
}

impl Walk {
    fn limits(&self) -> (usize, Duration) {
        match self.goal {
            Goal::Peers { .. } => (GET_PEERS_QUERIES, GET_PEERS_WAIT),
            Goal::Explore => (FIND_NODE_QUERIES, FIND_NODE_WAIT),
        }
    }

    /// The next node to ask, or none when the walk is over.
    fn next(&mut self, table: &RoutingTable, now: Instant) -> Option<CompactNode> {
        let (max, _) = self.limits();
        if self.done || self.failed || self.queries >= max || now >= self.ends {
            return None;
        }
        while let Some((distance, node)) = self.candidates.pop_first() {
            if self.asked.contains(&node.id) || table.is_failed(&node.id) {
                continue;
            }
            if let Some((nearest, _)) = self.heard.first_key_value()
                && distance >= *nearest
            {
                return None;
            }
            return Some(node);
        }
        None
    }

    fn consider(&mut self, node: CompactNode) {
        if self.asked.contains(&node.id) {
            return;
        }
        self.candidates
            .insert(table::distance(node.id.as_bytes(), &self.target), node);
        while self.candidates.len() > CANDIDATES {
            self.candidates.pop_last();
        }
    }
}

struct Node {
    own: CompactNode,
    ports: Arc<dyn DhtPorts>,
    random: Random,
    counters: Arc<Counters>,
    table: RoutingTable,
    tokens: Tokens,
    store: PeerStore,
    limiter: QueryLimiter<DestHash>,
    quota: SendQuota,
    pending: HashMap<Tid, Pending>,
    deadlines: BTreeSet<(Instant, Tid)>,
    queue: Arc<Queue>,
    walks: HashMap<u64, Walk>,
    /// The walks of torrents' lookups, at most [`WALKS`].
    peer_walks: usize,
    next_walk: u64,
    /// Buckets due a find_node walk, one walked at a time.
    explores: Vec<[u8; ID_LEN]>,
    exploring: bool,
    /// Whether the first explore, of our own id, ran.
    explored: bool,
    pings: usize,
    next_clean: Instant,
    next_explore: Instant,
}

/// Why a query was not sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NotSent {
    /// [`PENDING`] queries wait already.
    Full,
    /// The node is ours.
    Own,
    /// No transaction id was drawn.
    Tid(Undrawn),
    /// The leg did not send it.
    Send,
}

impl Node {
    async fn run(
        mut self,
        mut inbound: mpsc::Receiver<Inbound>,
        mut commands: mpsc::Receiver<Command>,
    ) -> Result<(), DialError> {
        let queue = Arc::clone(&self.queue);
        loop {
            let wake = self.wake();
            let room = self.peer_walks < WALKS;
            tokio::select! {
                datagram = inbound.recv() => match datagram {
                    Some(datagram) => self.inbound(datagram, Instant::now()),
                    None => return Ok(()),
                },
                command = commands.recv() => match command {
                    Some(command) => self.command(command, Instant::now()),
                    None => return Ok(()),
                },
                () = queue.ready.notified(), if room => self.begin_waiting(Instant::now()),
                () = tokio::time::sleep_until(wake) => self.tick(Instant::now()),
            }
        }
    }

    /// The bytes the node's state holds beyond its own struct, counted as
    /// capacity (or entries, for the ordered maps) times entry size.
    #[cfg(test)]
    fn held_bytes(&self) -> usize {
        use std::mem::size_of;
        let walks: usize = self
            .walks
            .values()
            .map(|walk| {
                walk.candidates.len() * size_of::<([u8; ID_LEN], CompactNode)>()
                    + walk.asked.capacity() * size_of::<NodeId>()
                    + walk
                        .heard
                        .values()
                        .map(|(_, token)| {
                            size_of::<([u8; ID_LEN], (CompactNode, Option<Vec<u8>>))>()
                                + token.as_ref().map_or(0, Vec::capacity)
                        })
                        .sum::<usize>()
                    + walk.peers.capacity() * size_of::<DestHash>()
            })
            .sum();
        self.table.held_bytes()
            + self.tokens.held_bytes()
            + self.store.held_bytes()
            + self.limiter.held_bytes()
            + self.pending.capacity() * size_of::<(Tid, Pending)>()
            + self.deadlines.len() * size_of::<(Instant, Tid)>()
            + self.queue.waiting.lock().lookups.len() * size_of::<(u64, Lookup)>()
            + self.walks.capacity() * size_of::<(u64, Walk)>()
            + walks
            + self.explores.capacity() * ID_LEN
    }

    fn wake(&self) -> Instant {
        let mut wake = self.next_clean.min(self.next_explore);
        if let Some(&(deadline, _)) = self.deadlines.first() {
            wake = wake.min(deadline);
        }
        wake
    }

    fn tick(&mut self, now: Instant) {
        while let Some(&(deadline, tid)) = self.deadlines.first() {
            if deadline > now {
                break;
            }
            self.deadlines.pop_first();
            if let Some(pending) = self.pending.remove(&tid) {
                self.unanswered(pending, now);
            }
        }
        if self.next_clean <= now {
            self.next_clean = now + CLEAN_EVERY;
            self.table.expire(now);
            self.tokens.expire(now);
            self.store.expire(now);
            self.limiter.expire(now);
            shrink_map(&mut self.pending);
            shrink_map(&mut self.walks);
            shrink_vec(&mut self.explores);
            self.counters.set_nodes(self.table.len());
        }
        if self.next_explore <= now {
            self.next_explore = now + EXPLORE_EVERY;
            if !self.explored {
                self.explored = true;
                self.explores.push(*self.own.id.as_bytes());
            } else {
                match self.table.due(now, &self.random) {
                    Ok(due) => self.explores = due,
                    Err(RandomFailed) => self.counters.dropped(Dropped::Random),
                }
            }
            self.explore(now);
        }
    }

    fn unanswered(&mut self, pending: Pending, now: Instant) {
        if let Some(id) = pending.to.id {
            self.table.failed(&id, now);
            self.counters.set_nodes(self.table.len());
        }
        match pending.purpose {
            Purpose::Ping => self.pings -= 1,
            Purpose::Announce => {}
            Purpose::Walk(id) => {
                if let Some(walk) = self.walks.get_mut(&id) {
                    walk.waiting = false;
                }
                self.step(id, now);
            }
        }
    }

    /// Begins the lookups waiting, first come first served, while a place
    /// is free. One whose asker went is passed over.
    fn begin_waiting(&mut self, now: Instant) {
        while self.peer_walks < WALKS {
            let Some((_, lookup)) = self.queue.waiting.lock().lookups.pop_first() else {
                return;
            };
            if !lookup.found.is_closed() {
                self.begin(lookup, now);
            }
        }
    }

    fn begin(&mut self, lookup: Lookup, now: Instant) {
        self.counters.lookup();
        // The torrent is ours to hand out as any announced to us, as both
        // references keep it (i2psnark TrackerClient.java:436-439; i2pd
        // TorrentsDHT.cpp:1270-1289).
        if let Some(seed) = lookup.announce {
            self.store
                .announce(lookup.info_hash, self.own.hash, seed, now);
        }
        if self.table.is_empty() {
            let peers = self.held(&lookup.info_hash, lookup.noseed, Vec::new(), now);
            self.counters.peers_found(peers.len());
            let _ = lookup.found.send(Found {
                peers,
                outcome: Outcome::Unanswered,
            });
            return;
        }
        self.peer_walks += 1;
        let target = lookup.info_hash.0;
        self.walk(
            Goal::Peers {
                info_hash: lookup.info_hash,
                noseed: lookup.noseed,
                announce: lookup.announce,
                found: lookup.found,
            },
            target,
            now + GET_PEERS_TIME,
            now,
        );
    }

    fn command(&mut self, command: Command, now: Instant) {
        match command {
            #[cfg(test)]
            Command::Held(tx) => {
                let _ = tx.send(self.held_bytes());
            }
            #[cfg(test)]
            Command::Explore => {
                self.next_explore = now;
                self.tick(now);
            }
            Command::Ping { hash, port } => {
                let asked = self.pending.values().any(|pending| {
                    matches!(pending.purpose, Purpose::Ping) && pending.to.hash == hash
                });
                if hash == self.own.hash || asked || self.pings >= PINGS {
                    return;
                }
                let to = Asked {
                    hash,
                    port,
                    id: None,
                };
                if self
                    .query(to, Purpose::Ping, &Ask::Ping, QUERY_WAIT, now)
                    .is_ok()
                {
                    self.pings += 1;
                }
            }
        }
    }

    fn explore(&mut self, now: Instant) {
        if self.exploring || self.table.is_empty() {
            return;
        }
        let Some(target) = self.explores.pop() else {
            return;
        };
        self.exploring = true;
        // A walk asks at most 8, each given 60 s: no further end.
        let ends = now + FIND_NODE_WAIT * FIND_NODE_QUERIES as u32;
        self.walk(Goal::Explore, target, ends, now);
    }

    fn walk(&mut self, goal: Goal, target: [u8; ID_LEN], ends: Instant, now: Instant) {
        self.table.touch(&target, now);
        let mut walk = Walk {
            goal,
            target,
            candidates: BTreeMap::new(),
            asked: HashSet::new(),
            heard: BTreeMap::new(),
            queries: 0,
            ends,
            waiting: false,
            peers: Vec::new(),
            done: false,
            failed: false,
        };
        for node in self.table.closest(&target, K, None) {
            walk.consider(node);
        }
        let id = self.next_walk;
        self.next_walk += 1;
        self.walks.insert(id, walk);
        self.step(id, now);
    }

    /// Asks the walk's next node, or ends the walk.
    fn step(&mut self, id: u64, now: Instant) {
        loop {
            let Some(walk) = self.walks.get_mut(&id) else {
                return;
            };
            if walk.waiting {
                return;
            }
            let Some(node) = walk.next(&self.table, now) else {
                return self.finish(id, now);
            };
            walk.asked.insert(node.id);
            let (_, wait) = walk.limits();
            let target = walk.target;
            let peers = match &walk.goal {
                Goal::Peers {
                    info_hash, noseed, ..
                } => Some((*info_hash, *noseed)),
                Goal::Explore => None,
            };
            let sent = match &peers {
                Some((info_hash, noseed)) => {
                    let ask = Ask::GetPeers {
                        info_hash,
                        noseed: *noseed,
                    };
                    self.query(node.into(), Purpose::Walk(id), &ask, wait, now)
                }
                None => {
                    let ask = Ask::FindNode { target: &target };
                    self.query(node.into(), Purpose::Walk(id), &ask, wait, now)
                }
            };
            let Some(walk) = self.walks.get_mut(&id) else {
                return;
            };
            match sent {
                Ok(_) => {
                    walk.queries += 1;
                    walk.waiting = true;
                    return;
                }
                // Fail closed: the walk asks no one else.
                Err(NotSent::Tid(Undrawn::Random)) => walk.failed = true,
                Err(
                    NotSent::Full | NotSent::Own | NotSent::Tid(Undrawn::Taken) | NotSent::Send,
                ) => {}
            }
        }
    }

    fn finish(&mut self, id: u64, now: Instant) {
        let Some(walk) = self.walks.remove(&id) else {
            return;
        };
        match walk.goal {
            Goal::Explore => {
                self.exploring = false;
                if walk.failed {
                    self.explores.clear();
                } else {
                    self.explore(now);
                }
            }
            Goal::Peers {
                info_hash,
                noseed,
                announce,
                found,
            } => {
                // The place is free: the next lookup waiting begins on the
                // node's next turn.
                self.peer_walks -= 1;
                self.queue.ready.notify_one();
                let peers = self.held(&info_hash, noseed, walk.peers, now);
                self.counters.peers_found(peers.len());
                let outcome = match (walk.failed, walk.heard.is_empty()) {
                    (true, _) => Outcome::RandomFailed,
                    (false, false) => Outcome::Answered,
                    (false, true) => Outcome::Unanswered,
                };
                let _ = found.send(Found { peers, outcome });
                let Some(seed) = announce.filter(|_| !walk.failed) else {
                    return;
                };
                let holders = walk
                    .heard
                    .into_values()
                    .filter_map(|(node, token)| Some((node, token?)))
                    .take(ANNOUNCE_TO);
                for (node, token) in holders {
                    let ask = Ask::AnnouncePeer {
                        info_hash: &info_hash,
                        token: &token,
                        seed,
                    };
                    let _ = self.query(node.into(), Purpose::Announce, &ask, QUERY_WAIT, now);
                }
            }
        }
    }

    /// `found`, then the peers announced to us for `info_hash` it does
    /// not name, ourselves left out.
    fn held(
        &self,
        info_hash: &Id20,
        noseed: bool,
        mut found: Vec<DestHash>,
        now: Instant,
    ) -> Vec<DestHash> {
        for peer in self.store.peers(info_hash, &self.own.hash, noseed, 0, now) {
            if !found.contains(&peer) {
                found.push(peer);
            }
        }
        found
    }

    /// Sends a query to `to`: an announce raw to the port after its query
    /// port, any other repliable to its query port.
    fn query(
        &mut self,
        to: Asked,
        purpose: Purpose,
        ask: &Ask<'_>,
        wait: Duration,
        now: Instant,
    ) -> Result<Tid, NotSent> {
        if self.pending.len() >= PENDING {
            return Err(NotSent::Full);
        }
        if to.hash == self.own.hash {
            return Err(NotSent::Own);
        }
        let tid = self.tid().map_err(|cause| {
            self.counters.dropped(cause.into());
            NotSent::Tid(cause)
        })?;
        let (method, carry, port) = match ask {
            Ask::Ping => (Method::Ping, Carry::Repliable, to.port.get()),
            Ask::FindNode { .. } => (Method::FindNode, Carry::Repliable, to.port.get()),
            Ask::GetPeers { .. } => (Method::GetPeers, Carry::Repliable, to.port.get()),
            Ask::AnnouncePeer { .. } => (Method::AnnouncePeer, Carry::Raw, to.port.reply()),
        };
        let message = codec::query(&tid, &self.own.id, ask);
        self.ports
            .send(to.hash, port, carry, &message)
            .map_err(|_| NotSent::Send)?;
        self.counters.sent(method);
        let deadline = now + wait;
        self.pending.insert(
            tid,
            Pending {
                to,
                method,
                purpose,
                deadline,
            },
        );
        self.deadlines.insert((deadline, tid));
        Ok(tid)
    }

    /// A transaction id no query waiting holds.
    fn tid(&self) -> Result<Tid, Undrawn> {
        for _ in 0..4 {
            let mut tid = [0; 8];
            draw::fill(&self.random, &mut tid)?;
            if !self.pending.contains_key(&Tid(tid)) {
                return Ok(Tid(tid));
            }
        }
        Err(Undrawn::Taken)
    }

    fn inbound(&mut self, datagram: Inbound, now: Instant) {
        if !self.limiter.admit(datagram.from, now) {
            return self.counters.dropped(Dropped::Limited);
        }
        let Ok(message) = codec::decode(&datagram.payload) else {
            return self.counters.dropped(Dropped::Unreadable);
        };
        match (datagram.carry, message.body) {
            (_, Body::Query { from, query }) => {
                let raw = datagram.carry == Carry::Raw;
                if raw && !matches!(query, Query::AnnouncePeer { .. }) {
                    return self.counters.dropped(Dropped::RawQuery);
                }
                self.asked(&datagram, message.tid, from, query, now);
            }
            (Carry::Raw, Body::Response(response)) => self.response(message.tid, response, now),
            (Carry::Raw, Body::Error) => self.error(message.tid, now),
            (Carry::Repliable, Body::Response(_) | Body::Error) => {
                self.counters.dropped(Dropped::RepliableReply)
            }
        }
    }

    /// A query to us.
    fn asked(
        &mut self,
        datagram: &Inbound,
        tid: &[u8],
        from: NodeId,
        query: Query<'_>,
        now: Instant,
    ) {
        if let Query::AnnouncePeer {
            info_hash,
            token,
            seed,
        } = query
        {
            // Raw: the token names the node, its port and its destination.
            let Some(node) = self.tokens.redeem(token, &from, now) else {
                return self.counters.dropped(Dropped::UnknownToken);
            };
            self.counters.asked(Method::AnnouncePeer);
            self.store.announce(info_hash, node.hash, seed, now);
            return self.reply(&node, tid, &Answer::Pong, now);
        }
        let Some(port) = QueryPort::new(datagram.from_port) else {
            return self.counters.dropped(Dropped::Unbound);
        };
        let node = CompactNode {
            id: from,
            hash: datagram.from,
            port,
        };
        if !from.binds(&node.hash, port) || node.hash == self.own.hash {
            return self.counters.dropped(Dropped::Unbound);
        }
        self.table.heard(node, now);
        self.counters.set_nodes(self.table.len());
        match query {
            Query::Ping => {
                self.counters.asked(Method::Ping);
                self.reply(&node, tid, &Answer::Pong, now);
            }
            Query::FindNode { target } => {
                self.counters.asked(Method::FindNode);
                let nodes = self.table.closest(&target, K, Some(&node.id));
                let answer = Answer::Nodes {
                    token: None,
                    nodes: &nodes,
                };
                self.reply(&node, tid, &answer, now);
            }
            Query::GetPeers { info_hash, noseed } => {
                self.counters.asked(Method::GetPeers);
                let token = match self.tokens.issue(node, now, &self.random) {
                    Ok(token) => token,
                    Err(cause) => return self.counters.dropped(cause.into()),
                };
                // The stored peers handed out start at a random one. At
                // most 150 are held for a torrent.
                let held = NonZeroU32::new(self.store.count(&info_hash) as u32);
                let start = match held.map(|held| draw::below(&self.random, held)) {
                    None => 0,
                    Some(Ok(start)) => start as usize,
                    Some(Err(RandomFailed)) => return self.counters.dropped(Dropped::Random),
                };
                let peers = self.store.peers(&info_hash, &node.hash, noseed, start, now);
                if peers.is_empty() {
                    let nodes = self.table.closest(&info_hash.0, K, Some(&node.id));
                    let answer = Answer::Nodes {
                        token: Some(&token),
                        nodes: &nodes,
                    };
                    self.reply(&node, tid, &answer, now);
                } else {
                    let answer = Answer::Peers {
                        token: &token,
                        values: &peers,
                    };
                    self.reply(&node, tid, &answer, now);
                }
            }
            Query::AnnouncePeer { .. } => {}
        }
    }

    /// Sends a reply raw to the port after `to`'s query port, within the
    /// reply budget.
    fn reply(&mut self, to: &CompactNode, tid: &[u8], answer: &Answer<'_>, now: Instant) {
        if !self.quota.has_quota(now) {
            return self.counters.dropped(Dropped::Quota);
        }
        let message = codec::response(tid, &self.own.id, answer);
        self.quota.spend(message.len());
        let _ = self
            .ports
            .send(to.hash, to.port.reply(), Carry::Raw, &message);
    }

    /// The query `tid` names, taken off the waiting list, if one waits.
    fn take(&mut self, tid: &[u8]) -> Option<Pending> {
        let tid = Tid(<[u8; 8]>::try_from(tid).ok()?);
        let pending = self.pending.remove(&tid)?;
        self.deadlines.remove(&(pending.deadline, tid));
        Some(pending)
    }

    fn response(&mut self, tid: &[u8], response: Response<'_>, now: Instant) {
        let bound = Tid(match <[u8; 8]>::try_from(tid) {
            Ok(tid) => tid,
            Err(_) => return self.counters.dropped(Dropped::Unmatched),
        });
        let Some(pending) = self.pending.get(&bound) else {
            return self.counters.dropped(Dropped::Unmatched);
        };
        // The id must be one the node asked may hold; a reply that fails
        // leaves the query waiting for the node's own.
        if !response.from.binds(&pending.to.hash, pending.to.port) {
            return self.counters.dropped(Dropped::WrongNode);
        }
        let Some(pending) = self.take(tid) else {
            return;
        };
        let node = CompactNode {
            id: response.from,
            hash: pending.to.hash,
            port: pending.to.port,
        };
        self.counters.answered(pending.method);
        self.table.heard(node, now);
        self.counters.set_nodes(self.table.len());
        match pending.purpose {
            Purpose::Ping => self.pings -= 1,
            Purpose::Announce => {}
            Purpose::Walk(id) => self.walk_reply(id, node, &response, now),
        }
    }

    fn walk_reply(&mut self, id: u64, node: CompactNode, response: &Response<'_>, now: Instant) {
        let own = self.own;
        let Some(walk) = self.walks.get_mut(&id) else {
            return;
        };
        walk.waiting = false;
        let distance = table::distance(node.id.as_bytes(), &walk.target);
        let token = response.token.map(<[u8]>::to_vec);
        walk.heard.insert(distance, (node, token));
        for named in response.nodes().flatten() {
            if named.id != own.id && named.hash != own.hash && !self.table.is_failed(&named.id) {
                walk.consider(named);
            }
        }
        if let Goal::Peers { .. } = walk.goal
            && !response.values.is_empty()
        {
            walk.peers = response
                .values
                .iter()
                .copied()
                .filter(|peer| *peer != own.hash)
                .collect();
            walk.done = true;
        }
        self.step(id, now);
    }

    fn error(&mut self, tid: &[u8], now: Instant) {
        let Some(pending) = self.take(tid) else {
            return self.counters.dropped(Dropped::Unmatched);
        };
        // An error says the node is there but tells nothing else; the walk
        // goes on without its answer.
        match pending.purpose {
            Purpose::Ping => self.pings -= 1,
            Purpose::Announce => {}
            Purpose::Walk(id) => {
                if let Some(walk) = self.walks.get_mut(&id) {
                    walk.waiting = false;
                }
                self.step(id, now);
            }
        }
    }
}

#[cfg(test)]
mod tests;
