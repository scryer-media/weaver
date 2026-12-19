// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A run whose torrent a tracker put on I2P while it ran: it ends where a
//! run of a torrent added on I2P begins.

use std::sync::{Arc, atomic::Ordering};

use super::TorrentStateLive;

impl TorrentStateLive {
    /// The torrent is on I2P from now (see
    /// [`ManagedTorrentHandle::mark_i2p`](crate::torrent_state::ManagedTorrentHandle::mark_i2p)):
    /// the run moves onto its row of the networks table. Its peers at IP
    /// addresses leave, connected ones as their connections close; it
    /// speaks no ut_pex; a public torrent speaks I2P peer exchange, as a
    /// run begun on I2P does. Its connections to web seeds off I2P end at
    /// once, with no request after the mark, and a seed on I2P may take
    /// their places. Its DHT and local discovery end with the mark. Moving
    /// again changes nothing.
    pub(crate) fn moved_to_i2p(self: &Arc<Self>) {
        let networks = crate::session::Networks::of(self.metadata.info.info().private, true);
        let session_pex = self
            .shared
            .session
            .upgrade()
            .is_some_and(|session| !session.disable_pex);
        let disable_pex = self.shared.options.disable_pex;
        self.pex.store(
            networks.speaks_pex(session_pex, disable_pex),
            Ordering::Relaxed,
        );
        if networks.speaks_i2p_pex(session_pex, disable_pex)
            && self
                .i2p_pex
                .set(super::i2p_pex::I2pPexDiff::default())
                .is_ok()
        {
            self.start_i2p_pex_ticks();
        }
        self.peers.move_to(networks);
        // After the row moves: every hop a connection makes from here is
        // checked against the new row.
        self.shared.web_seeds.reach_only(networks.web_seeds());
    }
}
