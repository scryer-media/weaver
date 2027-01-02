// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P peer exchange, as libtorrent v2.1.2 src/i2p_pex.cpp runs it: each
//! I2P connection of a public torrent on I2P is sent the I2P peers the
//! torrent holds once a minute, the whole list first and the peers new
//! since after, and the peers a connection names join the peer list while
//! the torrent wants more, at most MAX_I2P_PEX_ADDED from a message.

use std::{
    collections::HashSet,
    sync::{Arc, Weak},
    time::Duration,
};

use parking_lot::Mutex;
use tokio::time::Instant;

use crate::buffers::ByteBufOwned;
use crate::peer_book::DestHash;
use crate::peer_protocol::extended::i2p_pex::I2pPex;
use crate::type_aliases::PeerSourceFlag;

use super::{PeerHandler, TorrentStateLive, peer::PeerTx, pex_interval};

/// The least time between two I2P PEX messages to a peer, and between two
/// builds of the torrent's message (src/i2p_pex.cpp:91, 280).
pub(crate) const I2P_PEX_INTERVAL: Duration = Duration::from_secs(60);

/// The most peers a message adds, and the most taken from one received: the
/// larger of what libtorrent and i2psnark send. libtorrent sends 50
/// (src/i2p_pex.cpp:37, `max_peer_entries`); i2psnark sends the peers it
/// connected to since its last message (PeerCoordinator.java:1596-1626),
/// fewer than its 24 connections (I2PSnarkUtil.java:100).
pub(crate) const MAX_I2P_PEX_ADDED: usize = 50;

/// The torrent's I2P PEX message of the minute (libtorrent
/// `i2p_pex_plugin`, src/i2p_pex.cpp:54-157), shared by every connection's
/// sender.
#[derive(Default)]
pub(crate) struct I2pPexDiff {
    built: Mutex<Built>,
    // The torrent's minutes so far, and when the last was due.
    #[cfg(test)]
    pub(crate) ticks: tokio::sync::watch::Sender<(u32, Option<Instant>)>,
}

#[derive(Default)]
struct Built {
    // The peers the last build listed (`m_old_peers`).
    old: HashSet<DestHash>,
    // The message (`m_i2p_pex_msg`), and how many peers it adds
    // (`m_peers_in_message`, which also counts the dropped).
    message: I2pPex<ByteBufOwned>,
    peers_in_message: usize,
}

impl I2pPexDiff {
    /// The torrent's minute came (libtorrent `i2p_pex_plugin::tick`,
    /// src/i2p_pex.cpp:86-148): the message is built again from `listed`,
    /// the peers to list, while the torrent has `connections`, open or
    /// opening. With none it keeps the message it had (src/i2p_pex.cpp:94).
    pub(crate) fn tick(&self, connections: usize, listed: impl FnOnce() -> Vec<DestHash>) {
        if connections > 0 {
            let listed = listed();
            self.built.lock().build(listed);
        }
    }

    /// The message of the minute, None while it changes nothing
    /// (src/i2p_pex.cpp:301-302).
    pub(crate) fn current(&self) -> Option<I2pPex<ByteBufOwned>> {
        let built = self.built.lock();
        (built.peers_in_message > 0).then(|| built.message.clone())
    }
}

impl Built {
    // src/i2p_pex.cpp:96-147, less the dropped list: a listed peer the
    // last build did not list is added, up to MAX_I2P_PEX_ADDED. At the
    // 51st new peer the walk stops: that peer counts as listed though it
    // was not added, and the peers past it count as gone, to be added again
    // when listed (src/i2p_pex.cpp:116-122). A build that only lost peers
    // sends nothing.
    fn build(&mut self, listed: Vec<DestHash>) {
        let mut before = std::mem::take(&mut self.old);
        let mut added = Vec::new();
        for hash in listed {
            self.old.insert(hash);
            if !before.remove(&hash) {
                if added.len() >= MAX_I2P_PEX_ADDED {
                    break;
                }
                added.push(hash);
            }
        }
        self.peers_in_message = added.len();
        self.message = I2pPex::new(added);
    }
}

/// The whole list, sent as a connection's first message (libtorrent
/// `send_i2p_peer_list`, src/i2p_pex.cpp:339-387): at most
/// MAX_I2P_PEX_ADDED peers.
pub(crate) fn whole_list(listed: Vec<DestHash>) -> I2pPex<ByteBufOwned> {
    I2pPex::new(listed.into_iter().take(MAX_I2P_PEX_ADDED))
}

impl TorrentStateLive {
    /// Starts building the torrent's I2P PEX message each minute: once in a
    /// run, as it starts on I2P or as the torrent moves onto I2P.
    pub(super) fn start_i2p_pex_ticks(self: &Arc<Self>) {
        self.spawn(
            tracing::debug_span!(parent: self.shared.span.clone(), "i2p_pex_tick"),
            format!("[{}]i2p_pex_tick", self.shared.id),
            Self::task_tick_i2p_pex(Arc::downgrade(self)),
        );
    }

    /// Builds the torrent's I2P PEX message each minute from the time it
    /// speaks I2P PEX, whether or not a connection sends it (libtorrent
    /// `i2p_pex_plugin::tick`, src/i2p_pex.cpp:86-94: the first tick builds
    /// at once). Runs only on a torrent that speaks I2P PEX, and ends with
    /// the run.
    pub(super) async fn task_tick_i2p_pex(state: Weak<Self>) -> crate::Result<()> {
        let mut minutes = pex_interval(I2P_PEX_INTERVAL);
        loop {
            let _minute = minutes.tick().await;
            let Some(state) = state.upgrade() else {
                return Ok(());
            };
            let Some(diff) = state.i2p_pex.get() else {
                return Ok(());
            };
            diff.tick(state.connection_count(), || {
                state.peers.i2p_pex_listed(usize::MAX)
            });
            #[cfg(test)]
            diff.ticks
                .send_modify(|(ticks, at)| (*ticks, *at) = (*ticks + 1, Some(_minute)));
        }
    }

    /// Sends the peer behind `tx` the torrent's I2P peers each minute
    /// (libtorrent `i2p_pex_peer_plugin::tick`, src/i2p_pex.cpp:274-295):
    /// once the torrent has more than one connection, opening ones
    /// counted, the whole list, then the torrent's message of the minute
    /// while it has changes. A minute with one connection or none sends
    /// nothing, and the next message goes as the torrent gains a second.
    pub(super) async fn task_send_i2p_pex_to_peer(
        self: Arc<Self>,
        tx: PeerTx,
    ) -> anyhow::Result<()> {
        let Some(diff) = self.i2p_pex.get() else {
            return Ok(());
        };
        let mut last: Option<Instant> = None;
        loop {
            if let Some(last) = last {
                tokio::time::sleep_until(last + I2P_PEX_INTERVAL).await;
            }
            loop {
                let changed = self.places_changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                if self.connection_count() > 1 {
                    break;
                }
                changed.await;
            }
            let message = match last.replace(Instant::now()) {
                None => Some(whole_list(self.peers.i2p_pex_listed(MAX_I2P_PEX_ADDED))),
                Some(_) => diff.current(),
            };
            if let Some(message) = message
                && !tx.i2p_pex(message)
            {
                return Ok(());
            }
        }
    }
}

impl PeerHandler {
    /// An I2P PEX message from the peer (libtorrent
    /// `i2p_pex_peer_plugin::on_extended`, src/i2p_pex.cpp:195-270). One
    /// past the peer's rate, six a minute as libtorrent allows
    /// (src/i2p_pex.cpp:211-220), ends the connection. While the torrent
    /// wants more outgoing peers (i2psnark `gotPeers`,
    /// PeerCoordinator.java:1725), the first MAX_I2P_PEX_ADDED peers it adds
    /// join the peer list as named by peer exchange, and the rest are
    /// ignored; our own destination, and a peer the list holds, join no
    /// second time.
    pub(super) fn on_i2p_pex_message(
        &self,
        msg: &I2pPex<crate::buffers::ByteBuf<'_>>,
    ) -> anyhow::Result<()> {
        let in_rate = self.live_mut("i2p_pex", |live| live.pex_arrived(Instant::now()));
        if in_rate == Some(false) {
            anyhow::bail!(TooFrequent);
        }
        if !self.state.wants_outgoing_peers() {
            return Ok(());
        }
        let Some(i2p) = self.state.shared.connector.i2p() else {
            return Ok(());
        };
        let swarm = &self.state.session_stats.swarm;
        for hash in msg.added().take(MAX_I2P_PEX_ADDED) {
            swarm.peer_named(crate::session_stats::swarm::PeerSource::Pex);
            if let Some(peer) = i2p.intern(hash) {
                self.state.peers.add_peer(peer, PeerSourceFlag::Pex);
            }
        }
        Ok(())
    }
}

/// A peer sends I2P PEX messages past the rate it is held to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("I2P PEX messages too frequent")]
struct TooFrequent;
