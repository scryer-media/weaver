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
//! - A torrent looks up its peers at once (i2psnark's first pass,
//!   TrackerClient.java:436-452; i2pd at add, TorrentsTunnel.cpp:463), then
//!   19 minutes after a lookup some node answered (i2psnark
//!   `MIN_DHT_ANNOUNCE_INTERVAL`, TrackerClient.java:89; i2pd 880 to 1010
//!   s, Torrents.h:71-72), or 100 to 140 s after one none did (i2pd
//!   `DHT_TORRENT_INITIAL_UPDATE_INTERVAL`, Torrents.h:73-74; i2psnark's
//!   next pass, 90 s, TrackerClient.java:85,481-485).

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
use crate::tracker::tracker_comms_udp::Random;

use super::id::{CompactNode, NodeId, QueryPort};
use super::node::{self, Found, Lookup, NodeHandle};
use super::wire::{DhtDatagrams, DhtPorts};

/// The query ports a node draws from: i2psnark's
/// (`TrackerClient.PORT + 10` up, KRPC.java:185).
const PORTS: std::ops::RangeInclusive<u16> = 6891..=65524;

/// The wait after a lookup some node answered.
pub(crate) const AGAIN: Duration = Duration::from_secs(19 * 60);

/// The least wait after a lookup no node answered, and how much longer it
/// may be.
pub(crate) const RETRY: Duration = Duration::from_secs(100);
pub(crate) const RETRY_SPREAD: u64 = 40;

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
    /// DHT or binds no ports.
    async fn node(&self) -> Option<Arc<NodeHandle>> {
        let _starting = self.starting.lock().await;
        if let Some(node) = self.running() {
            return Some(node);
        }
        let datagrams = Arc::clone(&*self.datagrams.lock());
        if !datagrams.carries() {
            return None;
        }
        let Some(local) = self.local.borrow().clone() else {
            return None;
        };
        let port = self.draw_port()?;
        let id = NodeId::generate(&local.hash, port, &self.random).ok()?;
        let ports = datagrams.bind(port).await.ok()?;
        let own = CompactNode {
            id,
            hash: local.hash,
            port,
        };
        let node = Arc::new(node::start(ports, own, Arc::clone(&self.random)));
        *self.node.lock() = Some((local.generation, Arc::downgrade(&node)));
        Some(node)
    }

    fn draw_port(&self) -> Option<QueryPort> {
        let mut bytes = [0; 2];
        (self.random)(&mut bytes).ok()?;
        let span = PORTS.end() - PORTS.start() + 1;
        QueryPort::new(PORTS.start() + u16::from_be_bytes(bytes) % span)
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
            wait: None,
        };
        futures::stream::unfold(looking, |mut looking| async move {
            let peers = looking.next().await;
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
    /// The wait before the next lookup; none before the first.
    wait: Option<Duration>,
}

impl Looking {
    /// The peers the next lookup finds, after its wait.
    async fn next(&mut self) -> Vec<DestHash> {
        if let Some(wait) = self.wait {
            tokio::time::sleep(wait).await;
        }
        let found = self.lookup().await;
        self.wait = Some(match found.answered {
            true => AGAIN,
            false => {
                let mut spread = [0; 1];
                let spread = match (self.dht.random)(&mut spread) {
                    Ok(()) => u64::from(spread[0]) % (RETRY_SPREAD + 1),
                    Err(_) => RETRY_SPREAD,
                };
                RETRY + Duration::from_secs(spread)
            }
        });
        found.peers
    }

    /// One lookup on the node running now. With no node to ask it finds
    /// nothing, and no node answered.
    async fn lookup(&mut self) -> Found {
        // A node held under an earlier destination is let go first.
        self.node = self.dht.running();
        if self.node.is_none() {
            self.node = self.dht.node().await;
        }
        let Some(node) = &self.node else {
            return Found::default();
        };
        let holds = self
            .holding
            .as_ref()
            .map(|holding| holding())
            .unwrap_or_default();
        let (found, answer) = oneshot::channel();
        node.lookup(Lookup {
            info_hash: self.info_hash,
            noseed: holds.finished,
            announce: self.announce.then_some(holds.seed),
            found,
        });
        answer.await.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests;
