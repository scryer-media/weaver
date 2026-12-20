// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P leg's DHT node and the torrents' lookups on it.
//!
//! - One node per leg. It runs while a public torrent on I2P looks on it,
//!   and stops with the last such lookup stream: every stream holds it, the
//!   leg only a weak reference. It starts only on a leg that sends and
//!   takes both kinds of datagram the DHT needs (the built-in router's; an
//!   external router's lists none), under the destination the leg has now;
//!   a new destination starts a new node at the next lookup, and so does a
//!   node whose ports the leg ended. The node before is stopped first, and
//!   the new one loads the route's kept table only once the old one's last
//!   save is written.
//! - Its query port is drawn at random from 6891 to 65524, as i2psnark
//!   draws it (KRPC.java:185); the port after it takes the raw datagrams.
//! - A torrent's lookup waits in the node's queue for its turn to walk;
//!   the waits below run from when its walk ended.
//! - A torrent looks up its peers at once (i2psnark's first pass,
//!   TrackerClient.java:436-452; i2pd at add, TorrentsTunnel.cpp:463), then
//!   880 s and up to 130 s more after a lookup some node answered (i2pd
//!   `DHT_TORRENT_UPDATE_INTERVAL` and its variance, Torrents.h:71-72,
//!   drawn per torrent at TorrentsTunnel.cpp:1115-1116), or 100 to 140 s
//!   after one none did (i2pd `DHT_TORRENT_INITIAL_UPDATE_INTERVAL`,
//!   Torrents.h:73-74; i2psnark's next pass, 90 s,
//!   TrackerClient.java:85,481-485). A busy i2psnark node keeps a peer it
//!   was told of for as little as 15 minutes (DHTTracker.java:39-41,
//!   :191-196), so the announce comes again within it, and the spread
//!   keeps a session's torrents from announcing together.
//! - A draw the system's random source cannot give (the port, the node's
//!   id, the wait, a walk's transaction id) ends the torrent's lookups:
//!   nothing falls back to a fixed value.

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use parking_lot::Mutex;
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use weaver_tunnel::i2p::I2pLeg;
use weaver_tunnel::i2p::session::{Fault, Table};
use weaver_tunnel::pipe::DialError;

use crate::core::hash_id::Id20;
use crate::i2p::Local;
use crate::network::DestHash;
use crate::session_stats::i2p_dht::{I2pDhtBindFailed, I2pDhtSnapshot};
use crate::tracker::tracker_comms_udp::{Random, RandomFailed};

use super::draw;
use super::id::{CompactNode, NodeId, QueryPort};
use super::node::{self, Announcer, Ending, Found, Keep, Lookup, NodeHandle, Outcome};
use super::saved::I2pDhtNodeStore;
use super::wire::{DhtDatagrams, LegDht};

/// The query ports a node draws from: i2psnark's
/// (`TrackerClient.PORT + 10` up, KRPC.java:185).
const PORTS: std::ops::RangeInclusive<u16> = 6891..=65524;

/// How many ports [`PORTS`] holds.
const PORT_COUNT: NonZeroU32 = NonZeroU32::new((*PORTS.end() - *PORTS.start()) as u32 + 1).unwrap();

/// The least wait after a lookup some node answered, and the seconds it
/// may be longer by, less a millisecond.
pub(crate) const AGAIN: Duration = Duration::from_secs(880);
pub(crate) const AGAIN_SPREAD: u32 = 130;

/// How many whole milliseconds the spread after an answer is drawn from:
/// 0 to just under [`AGAIN_SPREAD`] seconds, so the torrents of a session
/// rarely share a millisecond.
const AGAIN_SPREAD_MILLIS: NonZeroU32 = NonZeroU32::new(AGAIN_SPREAD * 1000).unwrap();

/// The least wait after a lookup no node answered, and how much longer it
/// may be.
pub(crate) const RETRY: Duration = Duration::from_secs(100);
pub(crate) const RETRY_SPREAD: u32 = 40;

/// How many whole seconds the spread is drawn from: 0 to [`RETRY_SPREAD`].
const SPREAD_SECONDS: NonZeroU32 = NonZeroU32::new(RETRY_SPREAD + 1).unwrap();

/// What a torrent holds when it looks up: whether it wants no seeds, and
/// whether it announces as one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Holds {
    /// Every piece it wants is held.
    pub finished: bool,
    /// Every piece is held.
    pub seed: bool,
}

/// Reads what a torrent holds at each lookup.
pub(crate) type Holding = Arc<dyn Fn() -> Holds + Send + Sync>;

/// Where a session's route keeps its node table, and the swarm its nodes
/// run in.
pub(crate) struct KeepOn {
    pub store: Arc<dyn I2pDhtNodeStore>,
    pub swarm: CancellationToken,
    pub tasks: TaskTracker,
}

/// The node last started on the leg.
struct Started {
    /// The destination generation it runs under.
    generation: u64,
    node: Weak<NodeHandle>,
    /// Its end, which the next node waits for before it loads the route's
    /// kept table.
    ending: Ending,
}

/// The leg's DHT: its node while one runs.
pub(crate) struct I2pDht {
    datagrams: LegDht,
    local: watch::Receiver<Option<Local>>,
    random: Random,
    /// The node last started.
    node: Mutex<Option<Started>>,
    /// Held while a node starts: one start at a time.
    starting: tokio::sync::Mutex<()>,
    /// The binds that started no node, by cause.
    bind_failed: [AtomicU64; I2pDhtBindFailed::COUNT],
    /// The next lookup stream's name.
    next_announcer: AtomicU64,
    /// Where the route keeps its table, if it does: each node loads it as
    /// it starts.
    keep: Option<KeepOn>,
}

impl I2pDht {
    pub(crate) fn new(
        leg: Arc<dyn I2pLeg>,
        local: watch::Receiver<Option<Local>>,
        random: Random,
        keep: Option<KeepOn>,
    ) -> Self {
        Self {
            datagrams: LegDht::new(leg),
            local,
            random,
            node: Mutex::new(None),
            starting: tokio::sync::Mutex::new(()),
            bind_failed: Default::default(),
            next_announcer: AtomicU64::new(0),
            keep,
        }
    }

    /// Whether the leg carries a DHT.
    pub(crate) fn carries(&self) -> bool {
        self.datagrams.carries()
    }

    /// The node running under the destination we have now, if one does and
    /// its ports still read.
    pub(crate) fn running(&self) -> Option<Arc<NodeHandle>> {
        let generation = self.local.borrow().as_ref()?.generation;
        match &*self.node.lock() {
            Some(started) if started.generation == generation => {
                started.node.upgrade().filter(|node| !node.stopped())
            }
            Some(_) | None => None,
        }
    }

    /// The node running under the destination we have now, started when
    /// none does; none while we have no destination, or the leg carries no
    /// DHT or binds no ports. A draw the random source cannot give starts
    /// none, and fails.
    async fn node(&self) -> Result<Option<Arc<NodeHandle>>, RandomFailed> {
        let _starting = self.starting.lock().await;
        if let Some(node) = self.running() {
            return Ok(Some(node));
        }
        let datagrams = &self.datagrams;
        if !datagrams.carries() {
            return Ok(None);
        }
        let Some(local) = self.local.borrow().clone() else {
            return Ok(None);
        };
        // The node before, under an earlier destination or stopped, ends
        // first, its last save written: the route's kept table is loaded
        // after it, whatever the order the two would take on their own.
        let before = self.node.lock().take();
        if let Some(before) = before {
            before.ending.stop().await;
        }
        // Every port of `PORTS` is a query port.
        let drawn = draw::below(&self.random, PORT_COUNT)?;
        let Some(port) = u16::try_from(drawn)
            .ok()
            .and_then(|drawn| QueryPort::new(PORTS.start() + drawn))
        else {
            return Ok(None);
        };
        let id = NodeId::generate(&local.hash, port, &self.random)?;
        let ports = match datagrams.bind(port).await {
            Ok(ports) => ports,
            Err(error) => {
                let cause = bind_failed(&error);
                self.bind_failed[cause as usize].fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    cause = cause.as_str(),
                    "the route's I2P leg bound no DHT ports; the next lookup tries again"
                );
                return Ok(None);
            }
        };
        let own = CompactNode {
            id,
            hash: local.hash,
            port,
        };
        let keep = match &self.keep {
            Some(on) => Some(Keep {
                store: Arc::clone(&on.store),
                loaded: on.store.load().await,
                swarm: on.swarm.clone(),
                tasks: on.tasks.clone(),
            }),
            None => None,
        };
        let node = Arc::new(node::start(ports, own, Arc::clone(&self.random), keep));
        *self.node.lock() = Some(Started {
            generation: local.generation,
            node: Arc::downgrade(&node),
            ending: node.ending(),
        });
        Ok(Some(node))
    }

    /// What the DHT counted: the running node's counts, zero while none
    /// runs, and the binds that started none.
    pub(crate) fn counted(&self) -> I2pDhtSnapshot {
        let mut counted = self
            .running()
            .map(|node| node.counted())
            .unwrap_or_default();
        counted.bind_failed = self
            .bind_failed
            .each_ref()
            .map(|count| count.load(Ordering::Relaxed));
        counted
    }

    /// The peers lookups of `info_hash` find, on the schedule above,
    /// announcing the torrent when `announce` holds. The node runs while
    /// the stream is held.
    pub(crate) fn peers(
        self: &Arc<Self>,
        info_hash: Id20,
        announce: bool,
        holding: Option<Holding>,
    ) -> BoxStream<'static, DestHash> {
        let looking = Looking {
            dht: Arc::clone(self),
            info_hash,
            by: Announcer(self.next_announcer.fetch_add(1, Ordering::Relaxed)),
            announce,
            holding,
            node: None,
            next: Next::Now,
        };
        futures::stream::unfold(looking, |mut looking| async move {
            let peers = looking.next().await?;
            Some((futures::stream::iter(peers), looking))
        })
        .flatten()
        .boxed()
    }
}

/// Why a bind started no node, by the leg's typed answer.
fn bind_failed(error: &DialError) -> I2pDhtBindFailed {
    match error {
        DialError::I2p(fault) => match fault {
            Fault::NotReady | Fault::NoSession(_) | Fault::Lost(_) => I2pDhtBindFailed::NoSession,
            Fault::Busy(Table::Ports) => I2pDhtBindFailed::PortTaken,
            Fault::Busy(Table::Address | Table::Sessions | Table::Records | Table::Names) => {
                I2pDhtBindFailed::Busy
            }
            Fault::Unsupported(_) => I2pDhtBindFailed::Unsupported,
            Fault::Unreached(_)
            | Fault::Name(_)
            | Fault::Settings
            | Fault::Random
            | Fault::DatagramTooLarge { .. }
            | Fault::Router(_) => I2pDhtBindFailed::Router,
        },
        DialError::Skipped(_)
        | DialError::AtCapacity(_)
        | DialError::SessionBudget
        | DialError::Bind(_)
        | DialError::Egress(_)
        | DialError::Hop { .. }
        | DialError::Destination(_)
        | DialError::Refused(_)
        | DialError::Timeout { .. }
        | DialError::Fatal(_) => I2pDhtBindFailed::Route,
    }
}

/// One torrent's lookups of one info hash.
struct Looking {
    dht: Arc<I2pDht>,
    info_hash: Id20,
    /// This stream's name, which its announces carry.
    by: Announcer,
    announce: bool,
    holding: Option<Holding>,
    /// The node, held between lookups so it runs while the torrent does.
    node: Option<Arc<NodeHandle>>,
    next: Next,
}

// A torrent that announced and stops takes its own entry out of the node
// it announced on, as i2psnark does at stop (TrackerClient.java:831-835).
// A node under an earlier destination went with that destination. Only
// the entry this stream announced is taken: another stream's of the same
// info hash, announced later, stays.
impl Drop for Looking {
    fn drop(&mut self) {
        if !self.announce {
            return;
        }
        if let Some(node) = self.node.take().or_else(|| self.dht.running()) {
            node.unannounce(self.info_hash, self.by);
        }
    }
}

/// When a torrent's next lookup runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Next {
    /// The first: at once.
    Now,
    /// After this wait.
    After(Duration),
    /// Never: the random source failed.
    Never,
}

impl Looking {
    /// The peers the next lookup finds, after its wait; none once the
    /// lookups ended.
    async fn next(&mut self) -> Option<Vec<DestHash>> {
        match self.next {
            Next::Now => {}
            Next::After(wait) => tokio::time::sleep(wait).await,
            Next::Never => return None,
        }
        let found = match self.lookup().await {
            Ok(found) => found,
            Err(RandomFailed) => Found {
                peers: Vec::new(),
                outcome: Outcome::RandomFailed,
            },
        };
        let random = &self.dht.random;
        let wait = match found.outcome {
            Outcome::Answered => draw::below(random, AGAIN_SPREAD_MILLIS)
                .map(|spread| AGAIN + Duration::from_millis(u64::from(spread))),
            Outcome::Unanswered | Outcome::Unsent => draw::below(random, SPREAD_SECONDS)
                .map(|spread| RETRY + Duration::from_secs(u64::from(spread))),
            Outcome::RandomFailed => Err(RandomFailed),
        };
        self.next = match wait {
            Ok(wait) => Next::After(wait),
            Err(RandomFailed) => Next::Never,
        };
        if self.next == Next::Never {
            tracing::warn!(
                cause = %RandomFailed,
                "a torrent's lookups on the I2P DHT ended"
            );
            self.node = None;
        }
        Some(found.peers)
    }

    /// One lookup on the node running now. With no node to ask it finds
    /// nothing, and no node answered.
    async fn lookup(&mut self) -> Result<Found, RandomFailed> {
        // A node held under an earlier destination is let go first.
        self.node = self.dht.running();
        if self.node.is_none() {
            self.node = self.dht.node().await?;
        }
        let Some(node) = &self.node else {
            return Ok(Found::default());
        };
        let (found, answer) = oneshot::channel();
        // Its place in the queue is held until the answer comes, so a
        // torrent that stops leaves the queue.
        let _queued = node.lookup(Lookup {
            info_hash: self.info_hash,
            by: self.by,
            announce: self.announce,
            holding: self.holding.clone(),
            found,
        });
        Ok(answer.await.unwrap_or_default())
    }
}

#[cfg(test)]
mod tests;
