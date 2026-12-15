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
    collections::{HashMap, HashSet},
    net::{IpAddr, SocketAddr},
    sync::Arc,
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
    session_stats::{incoming::IncomingEnd, swarm::CloseReason},
};

/// The kept connections of a torrent, from its add to the end of its first
/// check, and the connections peers open to it while it checks: held as
/// they are, or written keepalives by one task of the torrent's, which owns
/// them until it is stopped.
pub(crate) struct KeptWhileChecking {
    state: Mutex<State>,
    // The addresses of the connections held, as the task last left them.
    members: Arc<Mutex<Members>>,
}

struct State {
    keeping: Keeping,
    // A check runs: a peer that connects to the torrent is kept
    // ([`KeptWhileChecking::keep`]).
    open: bool,
}

enum Keeping {
    /// No task runs.
    Held(Vec<KeptConnection>),
    /// The task owns the connections, and gives them back when `stop` is
    /// sent or dropped.
    Kept {
        stop: oneshot::Sender<()>,
        // Where a connection kept later joins those the task holds.
        join: mpsc::UnboundedSender<KeptConnection>,
        task: JoinHandle<Vec<KeptConnection>>,
    },
    /// [`KeptWhileChecking::stop`] waits for the task, holding those that
    /// come meanwhile; the connections come back to [`Keeping::Stopped`]
    /// unless they were let go meanwhile.
    Stopping(Vec<KeptConnection>),
    /// Stopped, for whoever takes them next.
    Stopped(Vec<KeptConnection>),
}

/// Why [`KeptWhileChecking::keep`] did not keep a connection: one the torrent
/// may still take comes back.
pub(crate) enum NotKept {
    /// No check runs: the torrent went live, or stopped.
    NotChecking(Box<KeptConnection>),
    /// As many connections are held as the torrent may have.
    Full,
    /// A connection to its peer's address is held.
    Already,
}

#[derive(Default)]
struct Members {
    addrs: HashSet<SocketAddr>,
    ips: HashMap<IpAddr, usize>,
}

impl Members {
    fn insert(&mut self, addr: SocketAddr) {
        if self.addrs.insert(addr) {
            *self.ips.entry(addr.ip()).or_default() += 1;
        }
    }

    fn remove(&mut self, addr: SocketAddr) {
        if self.addrs.remove(&addr)
            && let Some(count) = self.ips.get_mut(&addr.ip())
        {
            *count -= 1;
            if *count == 0 {
                self.ips.remove(&addr.ip());
            }
        }
    }

    fn holds(&self, addr: SocketAddr, many_per_ip: bool) -> bool {
        if many_per_ip {
            self.addrs.contains(&addr)
        } else {
            self.ips.contains_key(&addr.ip())
        }
    }

    fn of(kept: &[KeptConnection]) -> Self {
        let mut members = Self::default();
        for kept in kept {
            members.insert(kept.handed.checked.addr);
        }
        members
    }
}

impl KeptWhileChecking {
    /// Holds no connection.
    pub(crate) fn none() -> Self {
        Self::holding(Keeping::Held(Vec::new()), Members::default())
    }

    fn holding(keeping: Keeping, members: Members) -> Self {
        Self {
            state: Mutex::new(State {
                keeping,
                open: false,
            }),
            members: Arc::new(Mutex::new(members)),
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
        let this = Self::holding(Keeping::Held(Vec::new()), Members::of(&kept));
        this.state.lock().keeping = this.spawn(kept, opts);
        this
    }

    fn spawn(&self, kept: Vec<KeptConnection>, opts: &PeerConnectionOptions) -> Keeping {
        let (stop, stopped) = oneshot::channel();
        let (join, joining) = mpsc::unbounded_channel();
        let task = tokio::spawn(keep_alive(
            kept,
            opts.keep_alive_interval(),
            opts.read_write_timeout(),
            stopped,
            joining,
            Arc::clone(&self.members),
        ));
        Keeping::Kept { stop, join, task }
    }

    /// `kept` joins the connections held.
    pub(crate) fn add(&self, kept: KeptConnection) {
        let mut state = self.state.lock();
        self.members.lock().insert(kept.handed.checked.addr);
        match &mut state.keeping {
            Keeping::Held(held) | Keeping::Stopping(held) | Keeping::Stopped(held) => {
                held.push(kept);
            }
            Keeping::Kept { join, .. } => {
                if let Err(refused) = join.send(kept) {
                    self.members.lock().remove(refused.0.handed.checked.addr);
                }
            }
        }
    }

    /// From now until the connections are taken a check runs, and a peer
    /// that connects to the torrent is kept ([`Self::keep`]).
    pub(crate) fn open(&self) {
        self.state.lock().open = true;
    }

    /// A connection a peer opened to the torrent while it checks joins
    /// those held, kept alive under `opts` as they are, unless no check
    /// runs, `limit` are held, or one to its peer's address is (its port
    /// too when `many_per_ip`). libtorrent keeps a checking torrent's
    /// connections, under its connection limit
    /// (`peer_connection::keep_alive`, `torrent::files_checked`).
    pub(crate) fn keep(
        &self,
        kept: KeptConnection,
        opts: &PeerConnectionOptions,
        limit: usize,
        many_per_ip: bool,
    ) -> Result<(), NotKept> {
        let mut state = self.state.lock();
        if !state.open {
            return Err(NotKept::NotChecking(Box::new(kept)));
        }
        {
            let mut members = self.members.lock();
            let addr = kept.handed.checked.addr;
            if members.holds(addr, many_per_ip) {
                return Err(NotKept::Already);
            }
            if members.addrs.len() >= limit {
                return Err(NotKept::Full);
            }
            members.insert(addr);
        }
        match &mut state.keeping {
            Keeping::Held(held) => {
                let held = std::mem::take(held);
                state.keeping = self.spawn(held, opts);
                let Keeping::Kept { join, .. } = &state.keeping else {
                    unreachable!("a task was just spawned");
                };
                if let Err(refused) = join.send(kept) {
                    self.members.lock().remove(refused.0.handed.checked.addr);
                }
            }
            Keeping::Kept { join, .. } => {
                if let Err(refused) = join.send(kept) {
                    self.members.lock().remove(refused.0.handed.checked.addr);
                }
            }
            Keeping::Stopping(held) | Keeping::Stopped(held) => held.push(kept),
        }
        Ok(())
    }

    /// Why [`Self::keep`] would not keep a connection from `addr` now, if
    /// it would not.
    pub(crate) fn would_not_keep(
        &self,
        addr: SocketAddr,
        limit: usize,
        many_per_ip: bool,
    ) -> Option<IncomingEnd> {
        let members = self.members.lock();
        if members.holds(addr, many_per_ip) {
            Some(IncomingEnd::AlreadyConnected)
        } else if members.addrs.len() >= limit {
            Some(IncomingEnd::TorrentLimit)
        } else {
            None
        }
    }

    /// How many connections are held, as last counted.
    pub(crate) fn len(&self) -> usize {
        self.members.lock().addrs.len()
    }

    /// Stops the keepalives at once, so the connections have one owner
    /// again: whoever takes them next. One whose keepalive is being written
    /// closes ([`keep_alive`]).
    pub(crate) async fn stop(&self) {
        let task = {
            let mut state = self.state.lock();
            match std::mem::replace(&mut state.keeping, Keeping::Stopping(Vec::new())) {
                Keeping::Kept { stop, task, .. } => {
                    let _ = stop.send(());
                    task
                }
                Keeping::Held(held) => {
                    state.keeping = Keeping::Stopped(held);
                    return;
                }
                other => {
                    state.keeping = other;
                    return;
                }
            }
        };
        let mut kept = task.await.unwrap_or_default();
        let mut state = self.state.lock();
        if let Keeping::Stopping(late) = &mut state.keeping {
            kept.append(late);
            state.keeping = Keeping::Stopped(kept);
        }
    }

    /// The connections held. Ones still kept alive by the task, which
    /// [`Self::stop`] was not awaited for, close with it: no connection is
    /// written by two owners. No connection is kept from now until the
    /// next check opens ([`Self::open`]).
    pub(crate) fn take(&self) -> Vec<KeptConnection> {
        let mut state = self.state.lock();
        state.open = false;
        *self.members.lock() = Members::default();
        match std::mem::replace(&mut state.keeping, Keeping::Held(Vec::new())) {
            Keeping::Held(kept) | Keeping::Stopping(kept) | Keeping::Stopped(kept) => kept,
            Keeping::Kept { task, .. } => {
                task.abort();
                Vec::new()
            }
        }
    }

    /// Closes every connection held.
    pub(crate) fn clear(&self) {
        drop(self.take());
    }

    /// The task keeping connections alive runs.
    #[cfg(test)]
    pub(crate) fn is_keeping(&self) -> bool {
        matches!(self.state.lock().keeping, Keeping::Kept { .. })
    }
}

impl Drop for KeptWhileChecking {
    fn drop(&mut self) {
        if let Keeping::Kept { task, .. } = &self.state.get_mut().keeping {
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
/// and is written at the next. `members` are the addresses of the set. Ends with the
/// connections at once when `stop` is sent or dropped: during a round, with
/// those whose keepalive is written, a connection whose write is under way
/// closing as one whose write fails does, with no failure counted.
async fn keep_alive(
    mut kept: Vec<KeptConnection>,
    interval: Duration,
    timeout: Duration,
    mut stop: oneshot::Receiver<()>,
    mut joining: mpsc::UnboundedReceiver<KeptConnection>,
    members: Arc<Mutex<Members>>,
) -> Vec<KeptConnection> {
    let mut next = tokio::time::Instant::now() + interval;
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => return stopped(kept, &mut joining),
            Some(late) = joining.recv() => {
                kept.push(late);
                continue;
            }
            () = tokio::time::sleep_until(next) => {}
        }
        next += interval;
        let mut writing: HashSet<SocketAddr> =
            kept.iter().map(|kept| kept.handed.checked.addr).collect();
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
                _ = &mut stop => {
                    let mut members = members.lock();
                    for addr in writing {
                        members.remove(addr);
                    }
                    drop(members);
                    return stopped(kept, &mut joining);
                }
                written = writes.next() => match written {
                    Some((mut written, Ok(()))) => {
                        writing.remove(&written.handed.checked.addr);
                        written.handed.resumed.keepalives += 1;
                        kept.push(written);
                    }
                    Some((mut failed, Err(e))) => {
                        writing.remove(&failed.handed.checked.addr);
                        members.lock().remove(failed.handed.checked.addr);
                        debug!(addr = %failed.handed.checked.addr, "closing a kept connection: {e:#}");
                        failed.closing.reason = CloseReason::of(Some(&e));
                    }
                    None => break,
                },
            }
        }
    }
}

// The connections held when `stop` came, with any that joined meanwhile.
fn stopped(
    mut kept: Vec<KeptConnection>,
    joining: &mut mpsc::UnboundedReceiver<KeptConnection>,
) -> Vec<KeptConnection> {
    while let Ok(late) = joining.try_recv() {
        kept.push(late);
    }
    kept
}
