// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Whether a torrent is on I2P: set once any of its trackers is on I2P, and
//! never cleared while the torrent exists (libtorrent 2.0.15 `m_i2p`,
//! src/torrent.cpp:267 and 314-315).

use tokio::sync::watch;

/// A torrent's I2P mark. Its row of the networks table reads it; the run's
/// clearnet sources watch it and end once it is set.
#[derive(Debug)]
pub struct I2pMark(watch::Sender<bool>);

impl Default for I2pMark {
    /// Not set.
    fn default() -> Self {
        Self::new(false)
    }
}

impl I2pMark {
    /// A mark set or not from the start.
    pub(crate) fn new(set: bool) -> Self {
        Self(watch::Sender::new(set))
    }

    /// Whether the torrent is on I2P.
    pub fn is_set(&self) -> bool {
        *self.0.borrow()
    }

    /// Sets the mark: true when it was not set before.
    pub(crate) fn set(&self) -> bool {
        self.0.send_if_modified(|set| !std::mem::replace(set, true))
    }

    /// A watch of the mark, to end what the torrent may do only off I2P.
    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.0.subscribe()
    }
}

/// Resolves once `mark` is set, at once when it is; never when the mark is
/// gone unset.
pub(crate) async fn set(mut mark: watch::Receiver<bool>) {
    if mark.wait_for(|set| *set).await.is_err() {
        std::future::pending::<()>().await;
    }
}
