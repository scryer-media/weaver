// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The node table kept across restarts, through a store the server
//! implements: the engine hands it what changed and reads it back once,
//! and knows nothing of where it lives (i2psnark `PersistDHT`; i2pd
//! `TorrentsDHT::Save` and `Load`, TorrentsDHT.cpp:425-490).
//!
//! - Kept: each node the table holds that was heard from within
//!   [`SAVED_FOR`] (i2psnark `MAX_AGE`, PersistDHT.java:24,78-85), so at
//!   most the table's own [`MAX_SAVED_NODES`].
//! - Saved at most every [`SAVE_EVERY`] (i2psnark `NODES_SAVE_TIME`,
//!   KRPC.java:162,1711-1714), and only what changed: the nodes heard from
//!   since the last save, and those the table dropped. Once more as the
//!   node stops (KRPC.java:661-664; TorrentsDHT.cpp:405-406). A save in the
//!   first [`SAVE_ALL_WITHIN`] of a run drops nothing, as i2psnark saves
//!   every node then, to "not lose all our peers if we didn't have time to
//!   check them" (KRPC.java:660-663).
//! - Loaded once as the node starts (KRPC.java:633; TorrentsDHT.cpp:391-
//!   392). A loaded node's id must bind its destination and port, as i2pd
//!   checks (`VerifyID`, TorrentsDHT.cpp:483-484); one that does not is
//!   refused, counted and its row dropped. A loaded node is not entered on
//!   the row's word: it is pinged, as a node a peer names is, and entered
//!   once it answers. i2psnark enters it as heard about and asks it at its
//!   bootstrap (KRPC.java:1222-1233,1754-1760); our table enters only a
//!   node that answered, so the ask comes first.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tracing::debug_span;

use crate::network::DestHash;

use super::counters::{Counters, Dropped};
use super::id::{CompactNode, ID_LEN, NodeId, QueryPort};
use super::table::{MAX_NODES, RoutingTable, shrink_set, shrink_vec};

/// The most nodes kept: the table's own bound.
pub const MAX_SAVED_NODES: usize = MAX_NODES;

/// How long after a node was last heard from it is still kept.
pub const SAVED_FOR: Duration = Duration::from_secs(60 * 60);

/// The least time between two saves of a running node.
pub const SAVE_EVERY: Duration = Duration::from_secs(3 * 60 * 60);

/// How long into a run a save drops nothing.
pub const SAVE_ALL_WITHIN: Duration = Duration::from_secs(20 * 60);

/// A node as it is kept: its id, its destination's hash, its query port,
/// and how long before the save (or the load) it was last heard from. The
/// id and the destination name a party on I2P, so none of it is written
/// to a log.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct SavedNode {
    pub id: [u8; ID_LEN],
    pub destination: [u8; 32],
    pub port: u16,
    pub heard_ago: Duration,
}

impl fmt::Debug for SavedNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SavedNode")
            .field("heard_ago", &self.heard_ago)
            .finish_non_exhaustive()
    }
}

/// What a load read: the nodes, most recently heard first, at most
/// [`MAX_SAVED_NODES`], and the ids of the rows that did not decode, which
/// the next save drops.
#[derive(Debug, Default)]
pub struct Loaded {
    pub nodes: Vec<SavedNode>,
    pub unreadable: Vec<SavedId>,
}

/// A kept node's id, as a save names the row to drop.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SavedId(pub [u8; ID_LEN]);

impl fmt::Debug for SavedId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SavedId(..)")
    }
}

/// What changed since the last save, written in one transaction.
#[derive(Debug, Default)]
pub struct NodesDelta {
    /// Nodes heard from since the last save, entered or renewed.
    pub upsert: Vec<SavedNode>,
    /// Rows to drop: nodes the table let go, and rows that did not load.
    pub remove: Vec<SavedId>,
    /// Rows not heard from within this long are dropped too, and none is
    /// in a save that drops nothing.
    pub prune_after: Option<Duration>,
}

impl NodesDelta {
    /// Whether the save would change nothing the store holds by key.
    pub fn is_empty(&self) -> bool {
        self.upsert.is_empty() && self.remove.is_empty()
    }
}

/// Why a load or a save did not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NodeStoreFault {
    /// The store did not answer; a save may have committed.
    #[error("the I2P DHT node store is unavailable")]
    Unavailable,
    /// The store refused what it was handed.
    #[error("the I2P DHT node store refused the save")]
    Refused,
}

/// Where a route's DHT node table is kept.
pub trait I2pDhtNodeStore: Send + Sync {
    /// The kept nodes, most recently heard first, at most
    /// [`MAX_SAVED_NODES`].
    fn load(&self) -> BoxFuture<'_, Result<Loaded, NodeStoreFault>>;
    /// Writes `delta` in one transaction, and drops the rows past
    /// [`MAX_SAVED_NODES`], the least recently heard first.
    fn save(&self, delta: NodesDelta) -> BoxFuture<'_, Result<(), NodeStoreFault>>;
}

/// A running node's side of its kept table.
pub(crate) struct Keeping {
    store: Arc<dyn I2pDhtNodeStore>,
    /// The ids the store holds, as far as the node knows: those loaded and
    /// those saved since.
    held: HashSet<NodeId>,
    /// Rows the next save drops whatever else: those that did not load.
    bad: Vec<SavedId>,
    /// Kept nodes not yet pinged, the most recently heard last.
    pub(super) loaded: Vec<CompactNode>,
    /// Kept nodes pinged and not yet answered.
    pub(super) asking: HashSet<NodeId>,
    started: Instant,
    /// Nodes heard from after this are in the next save: every one before
    /// the first.
    saved_at: Option<Instant>,
    pub(super) next_save: Instant,
    /// The save being written, if one is.
    writing: Option<Writing>,
}

/// A save handed to the store and not yet answered.
struct Writing {
    done: oneshot::Receiver<Result<(), NodeStoreFault>>,
    after: After,
}

/// What the node takes as held once a save commits, and what the next
/// carries again if it does not.
struct After {
    held: HashSet<NodeId>,
    bad: Vec<SavedId>,
    at: Instant,
}

impl Keeping {
    /// The node's side of what `loaded` read, each node's id checked
    /// against its destination and port.
    pub(crate) fn new(
        store: Arc<dyn I2pDhtNodeStore>,
        loaded: Result<Loaded, NodeStoreFault>,
        counters: &Counters,
        now: Instant,
    ) -> Self {
        let Loaded { nodes, unreadable } = loaded.unwrap_or_else(|_| {
            counters.dropped(Dropped::LoadFailed);
            Loaded::default()
        });
        let mut bad = unreadable;
        for _ in &bad {
            counters.dropped(Dropped::SavedUnreadable);
        }
        let mut held = HashSet::new();
        let mut taken = Vec::new();
        // Most recently heard first in, so last out: popped first.
        for saved in nodes.iter().take(MAX_SAVED_NODES).rev() {
            match admit(saved) {
                Some(node) => {
                    held.insert(node.id);
                    taken.push(node);
                }
                None => {
                    counters.dropped(Dropped::SavedUnbound);
                    bad.push(SavedId(saved.id));
                }
            }
        }
        Self {
            store,
            held,
            bad,
            loaded: taken,
            asking: HashSet::new(),
            started: now,
            saved_at: None,
            next_save: now + SAVE_EVERY,
            writing: None,
        }
    }

    /// Takes the answer of the save being written, if it came: on a
    /// commit, what it held is held; otherwise the next save carries it
    /// again. Returns whether a save is still being written.
    fn settle(&mut self, counters: &Counters) -> bool {
        let Some(writing) = &mut self.writing else {
            return false;
        };
        let result = match writing.done.try_recv() {
            Ok(result) => result,
            Err(oneshot::error::TryRecvError::Empty) => return true,
            Err(oneshot::error::TryRecvError::Closed) => Err(NodeStoreFault::Unavailable),
        };
        if let Some(writing) = self.writing.take() {
            self.apply(writing.after, result, counters);
        }
        false
    }

    fn apply(&mut self, after: After, result: Result<(), NodeStoreFault>, counters: &Counters) {
        match result {
            Ok(()) => {
                self.held = after.held;
                self.saved_at = Some(after.at);
            }
            Err(NodeStoreFault::Unavailable | NodeStoreFault::Refused) => {
                counters.dropped(Dropped::SaveFailed);
                self.bad.extend(after.bad);
            }
        }
    }

    /// What changed since the last save, and what the store holds once it
    /// commits. Nothing when nothing changed.
    fn delta(&mut self, table: &RoutingTable, now: Instant) -> Option<(NodesDelta, After)> {
        let all = now < self.started + SAVE_ALL_WITHIN;
        let upsert: Vec<SavedNode> = table
            .entries()
            .filter(|(_, heard)| {
                self.saved_at.is_none_or(|at| *heard > at) && *heard + SAVED_FOR > now
            })
            .map(|(node, heard)| SavedNode {
                id: *node.id.as_bytes(),
                destination: *node.hash.as_bytes(),
                port: node.port.get(),
                heard_ago: now - heard,
            })
            .collect();
        let mut remove = std::mem::take(&mut self.bad);
        let bad = remove.clone();
        if !all {
            // Kept nodes still to be asked keep their rows.
            let waiting: HashSet<NodeId> = self.loaded.iter().map(|node| node.id).collect();
            remove.extend(
                self.held
                    .iter()
                    .filter(|id| {
                        !table.holds(id) && !waiting.contains(id) && !self.asking.contains(id)
                    })
                    .map(|id| SavedId(*id.as_bytes())),
            );
        }
        let delta = NodesDelta {
            upsert,
            remove,
            prune_after: (!all).then_some(SAVED_FOR),
        };
        if delta.is_empty() {
            self.bad = bad;
            return None;
        }
        let mut held = self.held.clone();
        for id in &delta.remove {
            held.remove(&NodeId::new(id.0));
        }
        held.extend(delta.upsert.iter().map(|node| NodeId::new(node.id)));
        Some((delta, After { held, bad, at: now }))
    }

    /// Hands what changed to the store, unless a save is still being
    /// written or nothing changed.
    pub(crate) fn save(&mut self, table: &RoutingTable, counters: &Counters, now: Instant) {
        if self.settle(counters) {
            return;
        }
        let Some((delta, after)) = self.delta(table, now) else {
            return;
        };
        let (tx, done) = oneshot::channel();
        self.writing = Some(Writing { done, after });
        let store = Arc::clone(&self.store);
        crate::core::spawn_utils::spawn(debug_span!("i2p_dht_save"), "i2p_dht_save", async move {
            let _ = tx.send(store.save(delta).await);
            Ok::<_, NodeStoreFault>(())
        });
    }

    /// The last save, as the node stops: after the one being written.
    pub(crate) async fn last_save(&mut self, table: &RoutingTable, counters: &Counters) {
        if let Some(writing) = self.writing.take() {
            let result = writing
                .done
                .await
                .unwrap_or(Err(NodeStoreFault::Unavailable));
            self.apply(writing.after, result, counters);
        }
        let now = Instant::now();
        let Some((delta, after)) = self.delta(table, now) else {
            return;
        };
        let result = self.store.save(delta).await;
        self.apply(after, result, counters);
    }

    /// Gives back the room of the kept nodes asked.
    pub(crate) fn shrink(&mut self) {
        shrink_vec(&mut self.loaded);
        shrink_set(&mut self.asking);
        shrink_set(&mut self.held);
    }
}

/// The node `saved` names, taken only when its port is a query port and
/// its id binds its destination and port.
fn admit(saved: &SavedNode) -> Option<CompactNode> {
    let port = QueryPort::new(saved.port)?;
    let node = CompactNode {
        id: NodeId::new(saved.id),
        hash: DestHash::new(saved.destination),
        port,
    };
    node.id.binds(&node.hash, node.port).then_some(node)
}
