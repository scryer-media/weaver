// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The I2P leg's DHT node and the torrents' lookups on it.
//!
//! - One node per leg. It runs while a public torrent on I2P looks on it,
//!   and stops with the last such lookup stream: every stream holds it, the
//!   leg only a weak reference. It starts only on a leg that carries both
//!   kinds of datagram the DHT needs, under the destination the leg has
//!   now; a new destination starts a new node at the next lookup.
//! - Its query port is drawn at random from 6891 to 65524, as i2psnark
//!   draws it (KRPC.java:185); the port after it takes the raw datagrams.
//! - A torrent's lookup waits in the node's queue for its turn to walk;
//!   the waits below run from when its walk ended.
//! - A torrent looks up its peers at once (i2psnark's first pass,
//!   TrackerClient.java:436-452; i2pd at add, TorrentsTunnel.cpp:463), then
//!   19 minutes after a lookup some node answered (i2psnark
//!   `MIN_DHT_ANNOUNCE_INTERVAL`, TrackerClient.java:89; i2pd 880 to 1010
//!   s, Torrents.h:71-72), or 100 to 140 s after one none did (i2pd
//!   `DHT_TORRENT_INITIAL_UPDATE_INTERVAL`, Torrents.h:73-74; i2psnark's
//!   next pass, 90 s, TrackerClient.java:85,481-485).
//! - A draw the system's random source cannot give (the port, the node's
//!   id, the wait, a walk's transaction id) ends the torrent's lookups:
//!   nothing falls back to a fixed value.

use std::num::NonZeroU32;
use std::sync::{Arc, Weak};
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use parking_lot::Mutex;
use tokio::sync::{oneshot, watch};
use weaver_tunnel::i2p::I2pLeg;
use weaver_tunnel::pipe::DialError;

use crate::core::hash_id::Id20;
use crate::i2p::Local;
use crate::network::DestHash;
use crate::tracker::tracker_comms_udp::{Random, RandomFailed};

use super::draw;
use super::id::{CompactNode, NodeId, QueryPort};
use super::node::{self, Found, Lookup, NodeHandle, Outcome};
use super::wire::{DhtDatagrams, DhtPorts};

/// The query ports a node draws from: i2psnark's
/// (`TrackerClient.PORT + 10` up, KRPC.java:185).
const PORTS: std::ops::RangeInclusive<u16> = 6891..=65524;

/// How many ports [`PORTS`] holds.
const PORT_COUNT: NonZeroU32 = NonZeroU32::new((*PORTS.end() - *PORTS.start()) as u32 + 1).unwrap();

/// The wait after a lookup some node answered.
pub(crate) const AGAIN: Duration = Duration::from_secs(19 * 60);

/// The least wait after a lookup no node answered, and how much longer it
/// may be.
pub(crate) const RETRY: Duration = Duration::from_secs(100);
pub(crate) const RETRY_SPREAD: u64 = 40;

/// How many whole seconds the spread is drawn from: 0 to [`RETRY_SPREAD`].
const SPREAD_SECONDS: NonZeroU32 = NonZeroU32::new(RETRY_SPREAD as u32 + 1).unwrap();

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

/// The route's I2P leg as the DHT's datagram ports. The leg's seam does
/// not yet send or take a repliable datagram of I2CP protocol 17 (the
/// built-in router drops one as legacy), so it carries no DHT, and no node
/// starts on it.
struct LegDht {
    _leg: Arc<dyn I2pLeg>,
}

#[async_trait::async_trait]
impl DhtDatagrams for LegDht {
    fn carries(&self) -> bool {
        false
    }

    async fn bind(&self, _port: QueryPort) -> Result<Box<dyn DhtPorts>, DialError> {
        Err(weaver_tunnel::i2p::unsupported_datagrams())
    }
}

/// The leg's DHT: its node while one runs.
pub(crate) struct I2pDht {
    datagrams: Mutex<Arc<dyn DhtDatagrams>>,
    local: watch::Receiver<Option<Local>>,
    random: Random,
    /// The node and the destination generation it runs under.
    node: Mutex<Option<(u64, Weak<NodeHandle>)>>,
    /// Held while a node starts: one start at a time.
    starting: tokio::sync::Mutex<()>,
}

impl I2pDht {
    pub(crate) fn new(
        leg: Arc<dyn I2pLeg>,
        local: watch::Receiver<Option<Local>>,
        random: Random,
    ) -> Self {
        Self {
            datagrams: Mutex::new(Arc::new(LegDht { _leg: leg })),
            local,
            random,
            node: Mutex::new(None),
            starting: tokio::sync::Mutex::new(()),
        }
    }

    /// Runs the DHT over `datagrams` in place of the leg's.
    #[cfg(test)]
    pub(crate) fn use_datagrams(&self, datagrams: Arc<dyn DhtDatagrams>) {
        *self.datagrams.lock() = datagrams;
    }

    /// Whether the leg carries a DHT.
    pub(crate) fn carries(&self) -> bool {
        self.datagrams.lock().carries()
    }

    /// The node running under the destination we have now, if one does.
    pub(crate) fn running(&self) -> Option<Arc<NodeHandle>> {
        let generation = self.local.borrow().as_ref()?.generation;
        match &*self.node.lock() {
            Some((at, node)) if *at == generation => node.upgrade(),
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
        let datagrams = Arc::clone(&*self.datagrams.lock());
        if !datagrams.carries() {
            return Ok(None);
        }
        let Some(local) = self.local.borrow().clone() else {
            return Ok(None);
        };
        // Every port of `PORTS` is a query port.
        let drawn = draw::below(&self.random, PORT_COUNT)? as u16;
        let Some(port) = QueryPort::new(PORTS.start() + drawn) else {
            return Ok(None);
        };
        let id = NodeId::generate(&local.hash, port, &self.random)?;
        let Ok(ports) = datagrams.bind(port).await else {
            return Ok(None);
        };
        let own = CompactNode {
            id,
            hash: local.hash,
            port,
        };
        let node = Arc::new(node::start(ports, own, Arc::clone(&self.random)));
        *self.node.lock() = Some((local.generation, Arc::downgrade(&node)));
        Ok(Some(node))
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

/// One torrent's lookups of one info hash.
struct Looking {
    dht: Arc<I2pDht>,
    info_hash: Id20,
    announce: bool,
    holding: Option<Holding>,
    /// The node, held between lookups so it runs while the torrent does.
    node: Option<Arc<NodeHandle>>,
    next: Next,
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
        self.next = match found.outcome {
            Outcome::Answered => Next::After(AGAIN),
            Outcome::Unanswered => match draw::below(&self.dht.random, SPREAD_SECONDS) {
                Ok(spread) => Next::After(RETRY + Duration::from_secs(u64::from(spread))),
                Err(RandomFailed) => Next::Never,
            },
            Outcome::RandomFailed => Next::Never,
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
        let holds = self
            .holding
            .as_ref()
            .map(|holding| holding())
            .unwrap_or_default();
        let (found, answer) = oneshot::channel();
        // Its place in the queue is held until the answer comes, so a
        // torrent that stops leaves the queue.
        let _queued = node.lookup(Lookup {
            info_hash: self.info_hash,
            noseed: holds.finished,
            announce: self.announce.then_some(holds.seed),
            found,
        });
        Ok(answer.await.unwrap_or_default())
    }
}

#[cfg(test)]
mod tests;
