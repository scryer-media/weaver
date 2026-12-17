// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P peer exchange, as libtorrent RC_2_1 src/i2p_pex.cpp runs it: each
//! I2P connection of a public torrent on I2P is sent the I2P peers the
//! torrent holds once a minute, the whole list first and the changes after,
//! and the peers a connection names join the peer list.

use std::{collections::HashSet, sync::Arc, time::Duration};

use parking_lot::Mutex;
use tokio::time::Instant;

use crate::buffers::ByteBufOwned;
use crate::peer_book::I2pHash;
use crate::peer_connection::WriterRequest;
use crate::peer_protocol::extended::i2p_pex::I2pPex;
use crate::type_aliases::PeerSourceFlag;

use super::{PeerHandler, TorrentStateLive, peer::PeerTx};

/// The least time between two I2P PEX messages to a peer, and between two
/// builds of the torrent's message (src/i2p_pex.cpp:91, 281).
pub(crate) const I2P_PEX_INTERVAL: Duration = Duration::from_secs(60);

/// The most peers a message adds (src/i2p_pex.cpp:37, `max_peer_entries`).
pub(crate) const MAX_I2P_PEX_ADDED: usize = 50;

/// The most peers a message drops. libtorrent sets no bound; ours keeps
/// the longest message within one frame of the writer, and a receiver
/// ignores the list (src/i2p_pex.cpp:234-236).
pub(crate) const MAX_I2P_PEX_DROPPED: usize = 400;

const _: () = assert!(
    // The longest message: its keys and lengths, 32 bytes and a flag per
    // added peer, 32 bytes per dropped one, and the frame's header.
    64 + MAX_I2P_PEX_ADDED * 33 + MAX_I2P_PEX_DROPPED * 32 + 6 <= crate::peer_protocol::MAX_MSG_LEN
);

/// The torrent's I2P PEX message of the minute (libtorrent
/// `i2p_pex_plugin`, src/i2p_pex.cpp:54-169), shared by every connection's
/// sender.
#[derive(Default)]
pub(crate) struct I2pPexDiff(Mutex<Built>);

#[derive(Default)]
struct Built {
    // The peers the last build listed (`m_old_peers`).
    old: HashSet<I2pHash>,
    // When it was last built (`m_last_msg`).
    at: Option<Instant>,
    // The message (`m_i2p_pex_msg`), and how many peers it adds and drops
    // (`m_peers_in_message`).
    message: I2pPex<ByteBufOwned>,
    peers_in_message: usize,
}

impl I2pPexDiff {
    /// The changes since the build before, built again at `now` when a
    /// minute passed since the last build; None while the last build
    /// changed nothing. `connections` are the torrent's connections, open
    /// or opening, and `listed` the peers to list. libtorrent builds the
    /// message on the torrent's second tick (src/i2p_pex.cpp:86-148); ours
    /// is built at the first send due after the minute passed.
    pub(crate) fn changes(
        &self,
        now: Instant,
        connections: usize,
        listed: impl FnOnce() -> Vec<I2pHash>,
    ) -> Option<I2pPex<ByteBufOwned>> {
        let mut built = self.0.lock();
        if built.at.is_none_or(|at| now - at >= I2P_PEX_INTERVAL) {
            built.at = Some(now);
            // src/i2p_pex.cpp:94: a torrent with no connection keeps the
            // message it had.
            if connections > 0 {
                built.build(listed());
            }
        }
        // src/i2p_pex.cpp:300-301: nothing changed, nothing is sent.
        (built.peers_in_message > 0).then(|| built.message.clone())
    }
}

impl Built {
    // src/i2p_pex.cpp:96-147, line for line: a listed peer the last build
    // did not list is added, up to MAX_I2P_PEX_ADDED; one it listed that is
    // not listed now is dropped. At the 51st new peer the walk stops: that
    // peer counts as listed though it was not added, and the peers past it
    // count as dropped (src/i2p_pex.cpp:118-127).
    fn build(&mut self, listed: Vec<I2pHash>) {
        let mut dropped = std::mem::take(&mut self.old);
        let mut added = Vec::new();
        for hash in listed {
            self.old.insert(hash);
            if !dropped.remove(&hash) {
                if added.len() >= MAX_I2P_PEX_ADDED {
                    break;
                }
                added.push(hash);
            }
        }
        let dropped: Vec<I2pHash> = dropped.into_iter().take(MAX_I2P_PEX_DROPPED).collect();
        self.peers_in_message = added.len() + dropped.len();
        self.message = I2pPex::new(added, dropped);
    }
}

/// The whole list, sent as a connection's first message (libtorrent
/// `send_i2p_peer_list`, src/i2p_pex.cpp:337-384): at most
/// MAX_I2P_PEX_ADDED peers, none dropped.
pub(crate) fn whole_list(listed: Vec<I2pHash>) -> I2pPex<ByteBufOwned> {
    I2pPex::new(listed.into_iter().take(MAX_I2P_PEX_ADDED), [])
}

impl TorrentStateLive {
    /// Sends the peer behind `tx` the torrent's I2P peers each minute
    /// (libtorrent `i2p_pex_peer_plugin::tick`, src/i2p_pex.cpp:274-295):
    /// once the torrent has more than one connection, the whole list, then
    /// the torrent's message of the minute while it has changes. A minute with one
    /// connection or none sends nothing, and the next message goes as the
    /// torrent gains a second.
    pub(super) async fn task_send_i2p_pex_to_peer(
        self: Arc<Self>,
        tx: PeerTx,
    ) -> anyhow::Result<()> {
        let Some(diff) = &self.i2p_pex else {
            return Ok(());
        };
        let mut last: Option<Instant> = None;
        loop {
            if let Some(last) = last {
                tokio::time::sleep_until(last + I2P_PEX_INTERVAL).await;
            }
            loop {
                let moved = self.peers.pex_moved.notified();
                tokio::pin!(moved);
                moved.as_mut().enable();
                if self.connections().0 > 1 {
                    break;
                }
                moved.await;
            }
            let now = Instant::now();
            // The torrent's message is built each minute from its first
            // send on, as libtorrent builds it on the torrent's tick whether
            // or not a connection sends it.
            let changes = diff.changes(now, self.connections().0, || self.peers.i2p_pex_listed());
            let message = match last.replace(now) {
                None => Some(whole_list(self.peers.i2p_pex_listed())),
                Some(_) => changes,
            };
            if let Some(message) = message
                && tx.send(WriterRequest::I2pPex(message)).is_err()
            {
                return Ok(());
            }
        }
    }
}

impl PeerHandler {
    /// An I2P PEX message from the peer (libtorrent
    /// `i2p_pex_peer_plugin::on_extended`, src/i2p_pex.cpp:195-270). One
    /// past the peer's rate ends the connection. Each peer it adds joins
    /// the peer list as named by peer exchange; our own destination, and a
    /// peer the list holds, join no second time.
    pub(super) fn on_i2p_pex_message(
        &self,
        msg: &I2pPex<crate::buffers::ByteBuf<'_>>,
    ) -> anyhow::Result<()> {
        let in_rate = self
            .state
            .peers
            .with_live_mut(self.addr, "i2p_pex", |live| {
                live.pex_arrived(Instant::now())
            });
        if in_rate == Some(false) {
            anyhow::bail!("I2P PEX messages too frequent");
        }
        let Some(i2p) = self.state.shared.connector.i2p() else {
            return Ok(());
        };
        let swarm = &self.state.session_stats.swarm;
        for hash in msg.added() {
            swarm.peer_named(crate::session_stats::swarm::PeerSource::Pex);
            if let Some(peer) = i2p.intern(hash) {
                self.state.peers.add_peer(peer, PeerSourceFlag::Pex);
            }
        }
        Ok(())
    }
}
