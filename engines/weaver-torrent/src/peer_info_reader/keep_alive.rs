// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//

//! The connections a metadata fetch kept, held for the torrent while it
//! checks its files, with keepalives so their peers do not time them out.
//! libtorrent keeps a checking torrent's connections, and each sends a
//! keepalive once nothing has gone out for half the peer timeout
//! (`peer_connection::second_tick`, `keep_alive`); once the files are checked
//! each is initialized and sent what the torrent has
//! (`torrent::files_checked`, `bt_peer_connection::on_metadata`).

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use futures::{StreamExt, stream::FuturesUnordered};
use parking_lot::Mutex;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tracing::debug;

use super::KeptConnection;
use crate::{
    peer_connection::{KEEPALIVE, PeerConnectionOptions},
    session_stats::swarm::CloseReason,
};

/// The kept connections of a torrent, from its add to the end of its first
/// check: held as they are, or written keepalives by one task of the
/// torrent's, which owns them until it is stopped.
pub(crate) struct KeptWhileChecking {
    state: Mutex<Keeping>,
    // How many connections the task holds, as it last counted them.
    held: Arc<AtomicUsize>,
}

enum Keeping {
    Held(Vec<KeptConnection>),
    /// The task owns the connections, and gives them back when `stop` is
    /// sent or dropped.
    Kept {
        stop: oneshot::Sender<()>,
        // Where a connection kept later joins those the task holds.
        join: mpsc::UnboundedSender<KeptConnection>,
        task: JoinHandle<Vec<KeptConnection>>,
    },
    /// [`KeptWhileChecking::stop`] waits for the task; the connections come
    /// back here unless they were let go meanwhile.
    Stopping,
}

impl KeptWhileChecking {
    /// Holds no connection.
    pub(crate) fn none() -> Self {
        Self {
            state: Mutex::new(Keeping::Held(Vec::new())),
            held: Arc::default(),
        }
    }

    /// Holds `kept`, keeping them alive on the schedule a live connection
    /// under `opts` uses; with none to hold, no task runs.
    pub(crate) fn keeping(kept: Vec<KeptConnection>, opts: &PeerConnectionOptions) -> Self {
        if kept.is_empty() {
            return Self::none();
        }
        Self::alive(kept, opts)
    }

    /// [`Self::keeping`], its task running however few it holds, so a
    /// connection kept later ([`Self::add`]) is kept alive with them.
    pub(crate) fn alive(kept: Vec<KeptConnection>, opts: &PeerConnectionOptions) -> Self {
        let held = Arc::new(AtomicUsize::new(kept.len()));
        let (stop, stopped) = oneshot::channel();
        let (join, joining) = mpsc::unbounded_channel();
        let task = tokio::spawn(keep_alive(
            kept,
            opts.keep_alive_interval(),
            opts.read_write_timeout(),
            stopped,
            joining,
            Arc::clone(&held),
        ));
        Self {
            state: Mutex::new(Keeping::Kept { stop, join, task }),
            held,
        }
    }

    /// `kept` joins the connections held. One that comes while they are
    /// being stopped closes.
    pub(crate) fn add(&self, kept: KeptConnection) {
        let mut state = self.state.lock();
        match &mut *state {
            Keeping::Held(held) => {
                held.push(kept);
                self.held.store(held.len(), Ordering::Relaxed);
            }
            Keeping::Kept { join, .. } => {
                if join.send(kept).is_ok() {
                    self.held.fetch_add(1, Ordering::Relaxed);
                }
            }
            Keeping::Stopping => drop(kept),
        }
    }

    /// How many connections are held, as last counted.
    pub(crate) fn len(&self) -> usize {
        self.held.load(Ordering::Relaxed)
    }

    /// Stops the keepalives at once, so the connections have one owner
    /// again: whoever takes them next. One whose keepalive is being written
    /// closes ([`keep_alive`]).
    pub(crate) async fn stop(&self) {
        let task = {
            let mut state = self.state.lock();
            match std::mem::replace(&mut *state, Keeping::Stopping) {
                Keeping::Kept { stop, task, .. } => {
                    let _ = stop.send(());
                    task
                }
                other => {
                    *state = other;
                    return;
                }
            }
        };
        let kept = task.await.unwrap_or_default();
        let mut state = self.state.lock();
        if matches!(*state, Keeping::Stopping) {
            *state = Keeping::Held(kept);
        }
    }

    /// The connections held. Ones still kept alive by the task, which
    /// [`Self::stop`] was not awaited for, close with it: no connection is
    /// written by two owners.
    pub(crate) fn take(&self) -> Vec<KeptConnection> {
        match std::mem::replace(&mut *self.state.lock(), Keeping::Held(Vec::new())) {
            Keeping::Held(kept) => kept,
            Keeping::Kept { task, .. } => {
                task.abort();
                Vec::new()
            }
            Keeping::Stopping => Vec::new(),
        }
    }

    /// Closes every connection held.
    pub(crate) fn clear(&self) {
        drop(self.take());
    }

    /// The task keeping connections alive runs.
    #[cfg(test)]
    pub(crate) fn is_keeping(&self) -> bool {
        matches!(*self.state.lock(), Keeping::Kept { .. })
    }
}

impl Drop for KeptWhileChecking {
    fn drop(&mut self) {
        if let Keeping::Kept { task, .. } = &*self.state.get_mut() {
            task.abort();
        }
    }
}

impl std::fmt::Debug for KeptWhileChecking {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptWhileChecking").finish_non_exhaustive()
    }
}

/// Each `interval`, one keepalive written through each connection's own
/// writing half, under its encryption, all at once, each within `timeout`.
/// A connection whose write fails or times out closes and leaves the set;
/// its peer is on the torrent's list already, to be dialled, with no
/// failure counted. Nothing is read: what a peer sends waits in its socket
/// for the torrent's own connection to read, bounded by the peer's send
/// window. A connection from `joining` joins the set between two rounds,
/// and is written at the next. `held` is the set's size. Ends with the
/// connections at once when `stop` is sent or dropped: during a round, with
/// those whose keepalive is written, a connection whose write is under way
/// closing as one whose write fails does, with no failure counted.
async fn keep_alive(
    mut kept: Vec<KeptConnection>,
    interval: Duration,
    timeout: Duration,
    mut stop: oneshot::Receiver<()>,
    mut joining: mpsc::UnboundedReceiver<KeptConnection>,
    held: Arc<AtomicUsize>,
) -> Vec<KeptConnection> {
    let mut next = tokio::time::Instant::now() + interval;
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => return stopped(kept, &mut joining, &held),
            Some(late) = joining.recv() => {
                kept.push(late);
                continue;
            }
            () = tokio::time::sleep_until(next) => {}
        }
        next += interval;
        let mut writes: FuturesUnordered<_> = kept
            .drain(..)
            .map(|mut kept| async move {
                let mut frame = KEEPALIVE;
                let writer = &mut kept.handed.checked.writer;
                let written =
                    match tokio::time::timeout(timeout, writer.write_all(&mut frame)).await {
                        Ok(Ok(())) => Ok(()),
                        Ok(Err(e)) => Err(crate::Error::Write(e)),
                        Err(_) => Err(crate::Error::Timeout("writing keepalive")),
                    };
                (kept, written)
            })
            .collect();
        loop {
            tokio::select! {
                biased;
                // The writes under way are dropped with their connections.
                _ = &mut stop => return stopped(kept, &mut joining, &held),
                written = writes.next() => match written {
                    Some((mut written, Ok(()))) => {
                        written.handed.resumed.keepalives += 1;
                        kept.push(written);
                    }
                    Some((mut failed, Err(e))) => {
                        debug!(addr = %failed.handed.checked.addr, "closing a kept connection: {e:#}");
                        failed.closing.reason = CloseReason::of(Some(&e));
                    }
                    None => break,
                },
            }
        }
        held.store(kept.len(), Ordering::Relaxed);
    }
}

// The connections held when `stop` came, with any that joined meanwhile.
fn stopped(
    mut kept: Vec<KeptConnection>,
    joining: &mut mpsc::UnboundedReceiver<KeptConnection>,
    held: &AtomicUsize,
) -> Vec<KeptConnection> {
    while let Ok(late) = joining.try_recv() {
        kept.push(late);
    }
    held.store(kept.len(), Ordering::Relaxed);
    kept
}
