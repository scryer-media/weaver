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
//! - Torrents' walks begin [`BURST`] at once, then one each [`START_EVERY`]
//!   (88 ms): [`TORRENTS`] (10,000) begin within [`AGAIN`] (880 s),
//!   so each torrent is looked up within its interval with all of them
//!   waiting. Neither reference caps its walks: each torrent walks on its
//!   own timer, i2psnark every 5 to 7 minutes (TrackerClient.java:470-490),
//!   i2pd every 880 to 1010 s (TorrentsTunnel.cpp:1105-1120). The rest
//!   wait in the node's queue, first come first served, and none is turned
//!   away. At most [`WALKS`] walk at once: as many as begin in a walk's
//!   longest, so the cap never holds back a start the pace allows.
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
//! - Where the route keeps its table, the nodes kept are pinged as the node
//!   starts, [`LOADED_PINGS`] at a time, and what changed is saved on the
//!   schedule [`super::saved`] gives. A kept node whose ping the leg did
//!   not send stays kept, and is asked again once a ping's wait passed.
//!
//! Every wait above is the longer of the two references': fewer queries
//! for the same work.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};
use tokio_util::task::TaskTracker;
use tracing::debug_span;
use weaver_tunnel::i2p::session::Origin;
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
use super::lookups::{AGAIN, Holding};
use super::saved::{I2pDhtNodeStore, Keeping, Loaded, NodeStoreFault, SAVE_EVERY};
use super::store::{PeerStore, Stored};
use super::table::{self, K, RoutingTable, shrink_map, shrink_vec};
use super::tokens::Tokens;
use super::wire::{Carry, DhtPorts, Inbound};

/// The torrents a node is sized for: each torrent's walk begins within
/// [`AGAIN`] of its last ending with all of them waiting at once.
pub(crate) const TORRENTS: u32 = 10_000;

/// How many walks may begin together before the pace holds the rest.
pub(crate) const BURST: u32 = 16;

/// After [`BURST`], one walk begins each of these at most: [`AGAIN`]
/// shared by [`TORRENTS`], 880 s / 10,000 = 88 ms. In any span `t` at
/// most `BURST + t / START_EVERY` walks begin.
pub(crate) const START_EVERY: Duration = AGAIN.checked_div(TORRENTS).unwrap();

/// A get_peers walk's longest: no query begins after [`GET_PEERS_TIME`],
/// and the last is given [`GET_PEERS_WAIT`]: 325 s.
const WALK_LONGEST: Duration = GET_PEERS_TIME.saturating_add(GET_PEERS_WAIT);

/// The most torrent walks at once: those begun within a walk's longest,
/// `BURST + 325 s / 88 ms` = 16 + 3694 = 3710. The pace, not this cap,
/// sets when a walk begins; the cap bounds the walks' memory.
pub(crate) const WALKS: usize = BURST as usize + spans(WALK_LONGEST);

/// The most announces waiting for a pong: 4 for each walk ended within an
/// announce's wait, those begun within a walk's longest and that wait,
/// `4 * (16 + 400 s / 88 ms)` = 4 * 4562 = 18,248.
const ANNOUNCES: usize =
    ANNOUNCE_TO * (BURST as usize + spans(WALK_LONGEST.saturating_add(QUERY_WAIT)));

/// The most queries waiting for a reply at once: one for each walk and the
/// explore, the pings and the announces, so a walk never finds no room.
pub(crate) const PENDING: usize = WALKS + 1 + PINGS + ANNOUNCES;

/// How many [`START_EVERY`] fit in `span`, rounded up.
const fn spans(span: Duration) -> usize {
    span.as_nanos().div_ceil(START_EVERY.as_nanos()) as usize
}

/// How a node's walks begin: `burst` at once, then one each `every`, at
/// most `walks` at once, with at most `pending` queries waiting.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pace {
    walks: usize,
    burst: u32,
    every: Duration,
    pending: usize,
}

impl Pace {
    /// The pace for [`TORRENTS`].
    pub(crate) const SIZED: Self = Self {
        walks: WALKS,
        burst: BURST,
        every: START_EVERY,
        pending: PENDING,
    };
}

/// When the next walk may begin: a bucket of `burst` starts, one more each
/// `every` (a generic cell rate check).
struct Starts {
    pace: Pace,
    /// When the bucket is full again.
    full: Instant,
}

impl Starts {
    /// When a walk may begin, if not at `now`.
    fn held(&self, now: Instant) -> Option<Instant> {
        let window = self.pace.every * self.pace.burst.saturating_sub(1);
        let at = self.full.checked_sub(window)?;
        (at > now).then_some(at)
    }

    /// A walk begins at `now`.
    fn take(&mut self, now: Instant) {
        self.full = self.full.max(now) + self.pace.every;
    }
}

/// The most pings waiting at once, for nodes peers named.
pub(crate) const PINGS: usize = 32;

/// The most of [`PINGS`] that go to kept nodes as the node starts: half,
/// so the nodes peers name are still asked meanwhile.
pub(crate) const LOADED_PINGS: usize = PINGS / 2;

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
pub(crate) const FIND_NODE_QUERIES: u32 = 8;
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
    /// No node answered, and the walk's last query could not be sent: the
    /// leg sent nothing until the walk's end.
    Unsent,
}

/// A torrent's lookup.
pub(crate) struct Lookup {
    pub info_hash: Id20,
    /// Whose lookups these are: the announce is theirs.
    pub by: Announcer,
    /// Announce the torrent once the walk ends.
    pub announce: bool,
    /// What the torrent holds, read as its walk begins, not as it queues,
    /// for whether it wants seeds, and again as it announces, for whether
    /// it announces as one. Nothing held when none.
    pub holding: Option<Holding>,
    pub found: oneshot::Sender<Found>,
}

/// One torrent's lookup stream, as its announce names it: a stream that
/// stops takes off only the entry it announced, never a later stream's of
/// the same info hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Announcer(pub u64);

/// The lookups waiting for one of the walk places, first come first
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
    /// Torrents that stopped, whose own entry the node drops before its
    /// next turn where they announced it. One entry per torrent stopped
    /// since that turn.
    stopped: Vec<(Id20, Announcer)>,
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

/// What woke the node.
enum Turn {
    Inbound(Inbound),
    Command(Command),
    /// A lookup joined the queue, or a walk ended, with a place free.
    Waiting,
    /// A deadline, a clean or an explore is due.
    Tick,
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
    ending: Ending,
    _stop: DropGuard,
}

/// A node's end, as the next node of its leg waits for it: its stop, then
/// the end of its task, last save included. Holding it keeps nothing of
/// the node running.
#[derive(Clone)]
pub(crate) struct Ending {
    stop: CancellationToken,
    /// Closed as the node's task ends.
    ended: watch::Receiver<()>,
}

impl Ending {
    /// Stops the node, if it still runs, and waits for its task to end.
    pub(crate) async fn stop(mut self) {
        self.stop.cancel();
        while self.ended.changed().await.is_ok() {}
    }
}

impl NodeHandle {
    /// The node's end, for the next node of the leg to wait on.
    pub(crate) fn ending(&self) -> Ending {
        self.ending.clone()
    }

    /// Queues a lookup; it walks once one of the walk places is its,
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

    /// The torrent of `info_hash` stopped: our own entry for it is dropped
    /// from the node's store before the node next answers anyone, as
    /// i2psnark's `DHTTracker.unannounce` drops it (DHTTracker.java:96-101).
    /// Nothing goes on the wire: KRPC has no un-announce.
    pub(crate) fn unannounce(&self, info_hash: Id20, by: Announcer) {
        self.queue.waiting.lock().stopped.push((info_hash, by));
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

/// What a node on a route that keeps its table is handed as it starts.
pub(crate) struct Keep {
    pub store: Arc<dyn I2pDhtNodeStore>,
    /// What the store held as the node started.
    pub loaded: Result<Loaded, NodeStoreFault>,
    /// The node stops with it: the session's swarm.
    pub swarm: CancellationToken,
    /// The node's task is tracked here, so whoever waits for the swarm to
    /// stop waits for its last save too.
    pub tasks: TaskTracker,
}

/// Starts a node as `own` on `ports`.
pub(crate) fn start(
    ports: Box<dyn DhtPorts>,
    own: CompactNode,
    random: Random,
    keep: Option<Keep>,
) -> NodeHandle {
    start_paced(ports, own, random, Pace::SIZED, keep)
}

/// Starts a node as `own` on `ports`, its walks beginning at `pace`.
pub(crate) fn start_paced(
    ports: Box<dyn DhtPorts>,
    own: CompactNode,
    random: Random,
    pace: Pace,
    keep: Option<Keep>,
) -> NodeHandle {
    let stop = keep
        .as_ref()
        .map_or_else(CancellationToken::new, |keep| keep.swarm.child_token());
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
    let (keeping, tasks) = match keep {
        Some(keep) => (
            Some(Keeping::new(keep.store, keep.loaded, &counters, now)),
            Some(keep.tasks),
        ),
        None => (None, None),
    };
    let mut node = Node {
        own,
        ports,
        random,
        counters: Arc::clone(&counters),
        table: RoutingTable::new(own.id),
        tokens: Tokens::default(),
        store: PeerStore::default(),
        announced: HashMap::new(),
        limiter: QueryLimiter::new(),
        quota: SendQuota::new(DHT_UPLOAD_RATE_LIMIT, now),
        pending: HashMap::new(),
        deadlines: BTreeSet::new(),
        queue: Arc::clone(&queue),
        walks: HashMap::new(),
        unsent: BTreeSet::new(),
        peer_walks: 0,
        starts: Starts { pace, full: now },
        paced: None,
        next_walk: 0,
        explores: Vec::new(),
        exploring: false,
        explored: false,
        pings: 0,
        loaded_pings: 0,
        loaded_again: None,
        keeping,
        next_clean: now + CLEAN_EVERY,
        next_explore: now + FIRST_EXPLORE,
    };
    let ended = Arc::clone(&queue);
    let stopped = stop.clone();
    let (ending_tx, ending_rx) = watch::channel(());
    let run = async move {
        let result = node.run(inbound, commands, &stopped).await;
        // The lookups still waiting are answered: nothing found.
        std::mem::take(&mut ended.waiting.lock().lookups);
        node.last_save().await;
        drop(ending_tx);
        result
    };
    match tasks {
        Some(tasks) => crate::core::spawn_utils::spawn(
            debug_span!("i2p_dht"),
            "i2p_dht",
            tasks.track_future(run),
        ),
        None => crate::core::spawn_utils::spawn(debug_span!("i2p_dht"), "i2p_dht", run),
    };
    NodeHandle {
        commands: commands_tx,
        queue,
        counters,
        own,
        ending: Ending {
            stop: stop.clone(),
            ended: ending_rx,
        },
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
    /// A ping to a kept node, as the node starts.
    Loaded,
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
        /// Whose lookup it is.
        by: Announcer,
        /// The torrent announces once the walk ends.
        announce: bool,
        /// What it holds as it announces.
        holding: Option<Holding>,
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
    /// The last query could not be sent; cleared by one that is.
    unsent: bool,
}

impl Walk {
    fn limits(&self) -> (usize, Duration) {
        match self.goal {
            Goal::Peers { .. } => (GET_PEERS_QUERIES, GET_PEERS_WAIT),
            Goal::Explore => (FIND_NODE_QUERIES as usize, FIND_NODE_WAIT),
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
    /// Whose announce our own entry of each info hash is.
    announced: HashMap<Id20, Announcer>,
    limiter: QueryLimiter<DestHash>,
    quota: SendQuota,
    pending: HashMap<Tid, Pending>,
    deadlines: BTreeSet<(Instant, Tid)>,
    queue: Arc<Queue>,
    walks: HashMap<u64, Walk>,
    /// Walks whose query could not be sent, each asking again at its
    /// instant: one entry per walk at most.
    unsent: BTreeSet<(Instant, u64)>,
    /// The walks of torrents' lookups, at most the pace's.
    peer_walks: usize,
    starts: Starts,
    /// The pace holds the next walk until then.
    paced: Option<Instant>,
    next_walk: u64,
    /// Buckets due a find_node walk, one walked at a time.
    explores: Vec<[u8; ID_LEN]>,
    exploring: bool,
    /// Whether the first explore, of our own id, ran.
    explored: bool,
    pings: usize,
    /// Of `pings`, those to kept nodes.
    loaded_pings: usize,
    /// A kept node's ping was not sent: the kept nodes are asked again
    /// then, unless a kept ping's end asks them sooner.
    loaded_again: Option<Instant>,
    /// The route's kept table, where it keeps one.
    keeping: Option<Keeping>,
    next_clean: Instant,
    next_explore: Instant,
}

/// Why a query was not sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NotSent {
    /// The pace's most queries wait already.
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
        &mut self,
        mut inbound: mpsc::Receiver<Inbound>,
        mut commands: mpsc::Receiver<Command>,
        stop: &CancellationToken,
    ) -> Result<(), DialError> {
        let queue = Arc::clone(&self.queue);
        self.ping_loaded(Instant::now());
        loop {
            let wake = self.wake();
            let room = self.peer_walks < self.starts.pace.walks && self.paced.is_none();
            let turn = tokio::select! {
                datagram = inbound.recv() => match datagram {
                    Some(datagram) => Turn::Inbound(datagram),
                    None => return Ok(()),
                },
                command = commands.recv() => match command {
                    Some(command) => Turn::Command(command),
                    None => return Ok(()),
                },
                () = queue.ready.notified(), if room => Turn::Waiting,
                () = tokio::time::sleep_until(wake) => Turn::Tick,
                () = stop.cancelled() => return Ok(()),
            };
            // A torrent that stopped before this turn is no longer ours to
            // hand out in it.
            self.forget_stopped();
            let now = Instant::now();
            match turn {
                Turn::Inbound(datagram) => self.inbound(datagram, now),
                Turn::Command(command) => self.command(command, now),
                Turn::Waiting => self.begin_waiting(now),
                Turn::Tick => self.tick(now),
            }
        }
    }

    /// Keeps our own entry of `info_hash`, as `by` announced it.
    fn own_entry(&mut self, info_hash: Id20, by: Announcer, seed: bool, now: Instant) {
        match self.store.announce(info_hash, self.own.hash, seed, now) {
            Stored::Added | Stored::Renewed => {
                self.announced.insert(info_hash, by);
            }
            Stored::Full => {}
        }
    }

    /// Drops our own entry of each torrent that stopped.
    fn forget_stopped(&mut self) {
        let stopped = {
            let mut waiting = self.queue.waiting.lock();
            if waiting.stopped.is_empty() {
                return;
            }
            std::mem::take(&mut waiting.stopped)
        };
        for (info_hash, by) in stopped {
            // Only the entry this stream announced: a later stream's of
            // the same info hash stays.
            if self.announced.get(&info_hash) == Some(&by) {
                self.announced.remove(&info_hash);
                self.store.remove(&info_hash, &self.own.hash);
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
            + self.announced.capacity() * size_of::<(Id20, Announcer)>()
            + self.limiter.held_bytes()
            + self.pending.capacity() * size_of::<(Tid, Pending)>()
            + self.deadlines.len() * size_of::<(Instant, Tid)>()
            + self.queue.waiting.lock().lookups.len() * size_of::<(u64, Lookup)>()
            + self.walks.capacity() * size_of::<(u64, Walk)>()
            + self.unsent.len() * size_of::<(Instant, u64)>()
            + walks
            + self.explores.capacity() * ID_LEN
    }

    fn wake(&self) -> Instant {
        let mut wake = self.next_clean.min(self.next_explore);
        if let Some(keeping) = &self.keeping {
            wake = wake.min(keeping.next_save);
        }
        if let Some(paced) = self.paced {
            wake = wake.min(paced);
        }
        if let Some(&(deadline, _)) = self.deadlines.first() {
            wake = wake.min(deadline);
        }
        if let Some(&(again, _)) = self.unsent.first() {
            wake = wake.min(again);
        }
        if let Some(again) = self.loaded_again {
            wake = wake.min(again);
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
        while let Some(&(again, id)) = self.unsent.first() {
            if again > now {
                break;
            }
            self.unsent.pop_first();
            if let Some(walk) = self.walks.get_mut(&id) {
                walk.waiting = false;
            }
            self.step(id, now);
        }
        if self.loaded_again.is_some_and(|again| again <= now) {
            self.loaded_again = None;
            self.ping_loaded(now);
        }
        if self.next_clean <= now {
            self.next_clean = now + CLEAN_EVERY;
            self.table.expire(now);
            self.tokens.expire(now);
            self.store.expire(now);
            self.limiter.expire(now);
            shrink_map(&mut self.pending);
            shrink_map(&mut self.walks);
            shrink_map(&mut self.announced);
            shrink_vec(&mut self.explores);
            if let Some(keeping) = &mut self.keeping {
                keeping.shrink();
            }
            self.counters.set_nodes(self.table.len());
        }
        if let Some(keeping) = &mut self.keeping
            && keeping.next_save <= now
        {
            keeping.next_save = now + SAVE_EVERY;
            keeping.save(&self.table, &self.counters, now);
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
        if self.paced.is_some_and(|paced| paced <= now) {
            self.paced = None;
            self.begin_waiting(now);
        }
    }

    fn unanswered(&mut self, pending: Pending, now: Instant) {
        if let Some(id) = pending.to.id {
            self.table.failed(&id, now);
            self.counters.set_nodes(self.table.len());
        }
        match pending.purpose {
            Purpose::Ping => self.pings -= 1,
            Purpose::Loaded => self.loaded_answered(pending.to, now),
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
    /// is free and the pace allows. One whose asker went is passed over.
    fn begin_waiting(&mut self, now: Instant) {
        while self.peer_walks < self.starts.pace.walks {
            // With no node to ask a lookup walks nothing, and is answered
            // at once.
            if !self.table.is_empty()
                && let Some(at) = self.starts.held(now)
            {
                self.paced = Some(at);
                return;
            }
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
        let holds = lookup
            .holding
            .as_ref()
            .map(|holding| holding())
            .unwrap_or_default();
        let noseed = holds.finished;
        // The torrent is ours to hand out as any announced to us, as both
        // references keep it (i2psnark TrackerClient.java:436-439; i2pd
        // TorrentsDHT.cpp:1270-1289).
        if lookup.announce {
            self.own_entry(lookup.info_hash, lookup.by, holds.seed, now);
        }
        if self.table.is_empty() {
            let peers = self.held(&lookup.info_hash, noseed, Vec::new(), now);
            self.counters.peers_found(peers.len());
            let _ = lookup.found.send(Found {
                peers,
                outcome: Outcome::Unanswered,
            });
            return;
        }
        self.peer_walks += 1;
        self.starts.take(now);
        let target = lookup.info_hash.0;
        self.walk(
            Goal::Peers {
                info_hash: lookup.info_hash,
                noseed,
                by: lookup.by,
                announce: lookup.announce,
                holding: lookup.holding.filter(|_| lookup.announce),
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
                let to = Asked {
                    hash,
                    port,
                    id: None,
                };
                if !self.pinged(&hash) {
                    let _ = self.ping(to, Purpose::Ping, now);
                }
            }
        }
    }

    /// The last save of the kept table, as the node stops.
    async fn last_save(&mut self) {
        if let Some(keeping) = &mut self.keeping {
            keeping.last_save(&self.table, &self.counters).await;
        }
    }

    /// Whether a ping to `hash` waits.
    fn pinged(&self, hash: &DestHash) -> bool {
        self.pending.values().any(|pending| {
            matches!(pending.purpose, Purpose::Ping | Purpose::Loaded) && pending.to.hash == *hash
        })
    }

    /// Pings `to` within [`PINGS`].
    fn ping(&mut self, to: Asked, purpose: Purpose, now: Instant) -> Result<(), NotSent> {
        if to.hash == self.own.hash {
            return Err(NotSent::Own);
        }
        if self.pings >= PINGS {
            return Err(NotSent::Full);
        }
        self.query(to, purpose, &Ask::Ping, QUERY_WAIT, now)?;
        self.pings += 1;
        Ok(())
    }

    /// Pings the kept nodes not yet asked, the most recently heard first,
    /// while [`LOADED_PINGS`] allows. One the table holds already is not
    /// asked.
    fn ping_loaded(&mut self, now: Instant) {
        while self.loaded_pings < LOADED_PINGS {
            let Some(keeping) = &mut self.keeping else {
                return;
            };
            let Some(node) = keeping.loaded.pop() else {
                return;
            };
            if self.table.holds(&node.id) || self.pinged(&node.hash) {
                continue;
            }
            match self.ping(node.into(), Purpose::Loaded, now) {
                Ok(()) => {
                    self.loaded_pings += 1;
                    if let Some(keeping) = &mut self.keeping {
                        keeping.asking.insert(node.id);
                    }
                }
                // Not asked: the node stays kept, and the kept nodes are
                // asked again once a query's wait passed, or once a kept
                // ping ends. None other is tried meanwhile.
                Err(NotSent::Full | NotSent::Tid(_) | NotSent::Send) => {
                    if let Some(keeping) = &mut self.keeping {
                        keeping.loaded.push(node);
                    }
                    self.loaded_again.get_or_insert(now + QUERY_WAIT);
                    return;
                }
                Err(NotSent::Own) => {}
            }
        }
    }

    /// A ping to a kept node ended, answered or not: the next is asked.
    fn loaded_answered(&mut self, to: Asked, now: Instant) {
        self.pings -= 1;
        self.loaded_pings -= 1;
        if let (Some(keeping), Some(id)) = (&mut self.keeping, to.id) {
            keeping.asking.remove(&id);
        }
        self.ping_loaded(now);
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
        let ends = now + FIND_NODE_WAIT * FIND_NODE_QUERIES;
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
            unsent: false,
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
                    walk.asked.insert(node.id);
                    walk.queries += 1;
                    walk.waiting = true;
                    walk.unsent = false;
                    return;
                }
                // Fail closed: the walk asks no one else.
                Err(NotSent::Tid(Undrawn::Random)) => walk.failed = true,
                // Never asked: the walk goes on to the next.
                Err(NotSent::Own) => {
                    walk.asked.insert(node.id);
                }
                // The node was not asked, and stays to be asked. The walk
                // tries again once a query's wait passed, or at its end,
                // and asks no one else meanwhile.
                Err(NotSent::Full | NotSent::Tid(Undrawn::Taken) | NotSent::Send) => {
                    walk.consider(node);
                    walk.waiting = true;
                    walk.unsent = true;
                    let again = (now + wait).min(walk.ends);
                    self.unsent.insert((again, id));
                    return;
                }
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
                by,
                announce,
                holding,
                found,
            } => {
                // The place is free: the next lookup waiting begins on the
                // node's next turn.
                self.peer_walks -= 1;
                self.queue.ready.notify_one();
                let peers = self.held(&info_hash, noseed, walk.peers, now);
                self.counters.peers_found(peers.len());
                let outcome = match (walk.failed, walk.heard.is_empty(), walk.unsent) {
                    (true, _, _) => Outcome::RandomFailed,
                    (false, false, _) => Outcome::Answered,
                    (false, true, true) => Outcome::Unsent,
                    (false, true, false) => Outcome::Unanswered,
                };
                // A torrent that stopped while its walk ran took its answer
                // with it, and announces nothing.
                let asked = found.send(Found { peers, outcome }).is_ok();
                if !announce || walk.failed || !asked {
                    return;
                }
                // A seed now says so, whatever it held as the walk began
                // (i2psnark sends the flag, KRPC.java:791).
                let seed = holding.is_some_and(|holding| holding().seed);
                self.own_entry(info_hash, by, seed, now);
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
        if self.pending.len() >= self.starts.pace.pending {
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
        // Garlic that names no sender is paced by the router for all
        // senders together, and carries only raw datagrams: an answer or
        // an announce, each matched by what it holds.
        if let Origin::Known(from) = datagram.from
            && !self.limiter.admit(from, now)
        {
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
        // A query is a Datagram1, and that names its signer.
        let (Some(port), Origin::Known(hash)) = (QueryPort::new(datagram.from_port), datagram.from)
        else {
            return self.counters.dropped(Dropped::Unbound);
        };
        let node = CompactNode {
            id: from,
            hash,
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
                let held = u32::try_from(self.store.count(&info_hash))
                    .ok()
                    .and_then(NonZeroU32::new);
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
            Purpose::Loaded => self.loaded_answered(pending.to, now),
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
            Purpose::Loaded => self.loaded_answered(pending.to, now),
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
