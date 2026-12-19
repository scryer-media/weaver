// SPDX-License-Identifier: GPL-3.0-or-later
//! Socket selection, membership and bounded queues for one live exit.
use super::*;

#[derive(Default)]
pub(crate) struct Hub {
    pub(super) pools: Arc<Mutex<HashMap<Key, Pool>>>,
    losses: Arc<Mutex<HashMap<Key, Losses>>>,
    pub(super) cancel: tokio_util::sync::CancellationToken,
    actors: tokio_util::task::TaskTracker,
}
impl Drop for Hub {
    fn drop(&mut self) {
        self.cancel.cancel()
    }
}
/// The sockets of one tracker lost in a row, and the delay the last loss
/// put before the next announce.
#[derive(Clone, Copy)]
struct Losses {
    count: u8,
    delay: Duration,
    at: Instant,
}

/// How long a tracker's losses are remembered after the last: twice the
/// longest delay a loss sets. A loss after that starts the count again.
const LOSS_MEMORY: Duration = Duration::from_secs(2 * 3600);

#[derive(Default)]
pub(super) struct Pool {
    pub(super) by_hash: HashMap<Id20, Arc<Socket>>,
    pub(super) available: std::collections::BTreeMap<u64, Arc<Socket>>,
    next: u64,
}
pub(super) struct Socket {
    pub(super) reason: std::sync::OnceLock<CloseReason>,
    number: u64,
    pub(super) key: Key,
    pools: Pools,
    losses: Weak<Mutex<HashMap<Key, Losses>>>,
    pub(super) cancel: CancellationToken,
    pub(super) closed: CancellationToken,
    pub(super) stops: mpsc::Sender<Request>,
    pub(super) normal: mpsc::Sender<Request>,
    pub(super) members: Mutex<HashSet<Id20>>,
    // Replies carry no request id. A late reply from a previous run of a
    // hash must never satisfy its next started on this stream. The lifetime
    // total of active and retired memberships is bounded by MEMBERS.
    pub(super) retired: Mutex<HashSet<Id20>>,
    pub(super) reap: tokio::sync::Notify,
}

struct AwaitingReply<'a> {
    socket: Option<&'a Socket>,
    hash: Id20,
}
impl Drop for AwaitingReply<'_> {
    fn drop(&mut self) {
        if let Some(socket) = self.socket {
            socket.retired.lock().insert(self.hash);
            socket.reap.notify_one();
        }
    }
}
type Pools = Weak<Mutex<HashMap<Key, Pool>>>;
impl Hub {
    pub(crate) fn actor_count(&self) -> u64 {
        self.actors.len() as u64
    }

    /// The losses in a row remembered for each tracker.
    #[cfg(test)]
    pub(super) fn losses_in_a_row(&self) -> Vec<u8> {
        self.losses.lock().values().map(|l| l.count).collect()
    }

    /// Called after the session has let its permitted stops finish. Serialize
    /// closure with admission so even an upgrade in progress is accounted.
    pub(crate) async fn shutdown(&self) {
        {
            let _pools = self.pools.lock();
            self.cancel.cancel();
            self.actors.close();
        }
        self.actors.wait().await;
    }

    /// A lost UDP route invalidates the registrations on every old stream.
    /// Drain before cancelling so a concurrent rebind gets a fresh socket.
    pub(crate) fn route_lost(&self) {
        let pools = std::mem::take(&mut *self.pools.lock());
        for pool in pools.into_values() {
            for socket in pool.by_hash.into_values() {
                socket.cancel.cancel();
            }
        }
    }

    pub(super) fn socket(
        &self,
        key: Key,
        route: upgrade::Route,
        hash: Id20,
        budget: Arc<Budget>,
        counts: Arc<TrackerStats>,
    ) -> Arc<Socket> {
        let mut pools = self.pools.lock();
        let pool = pools.entry(key.clone()).or_default();
        if let Some(s) = pool.by_hash.get(&hash)
            && !s.retired.lock().contains(&hash)
        {
            return s.clone();
        }
        let available = pool
            .available
            .values()
            .next()
            .filter(|s| !s.retired.lock().contains(&hash));
        let socket = match available {
            Some(s) => s.clone(),
            None => {
                let (stops, urgent) = mpsc::channel(MEMBERS);
                let (normal, regular) = mpsc::channel(MEMBERS);
                pool.next += 1;
                let s = Arc::new(Socket {
                    reason: Default::default(),
                    number: pool.next,
                    key,
                    pools: Arc::downgrade(&self.pools),
                    losses: Arc::downgrade(&self.losses),
                    cancel: self.cancel.child_token(),
                    closed: CancellationToken::new(),
                    stops,
                    normal,
                    members: Default::default(),
                    retired: Default::default(),
                    reap: Default::default(),
                });
                if self.actors.is_closed() {
                    s.closed.cancel();
                    return s;
                }
                pool.available.insert(s.number, s.clone());
                actor::spawn(
                    &self.actors,
                    s.clone(),
                    route,
                    budget,
                    counts,
                    urgent,
                    regular,
                );
                s
            }
        };
        pool.by_hash.insert(hash, socket.clone());
        let mut members = socket.members.lock();
        members.insert(hash);
        if members.len() + socket.retired.lock().len() >= MEMBERS {
            pool.available.remove(&socket.number);
        }
        drop(members);
        socket
    }
}

impl Pool {
    fn forget(&mut self, hash: Id20, socket: &Arc<Socket>) {
        if self
            .by_hash
            .get(&hash)
            .is_some_and(|s| Arc::ptr_eq(s, socket))
        {
            self.by_hash.remove(&hash);
        }
    }
}

impl Socket {
    pub(super) async fn dispatch(
        &self,
        request: Request,
        rx: oneshot::Receiver<Result<Reply, Refused>>,
    ) -> anyhow::Result<Reply> {
        let hash = request.hash;
        let stopping = request.event == Some(TrackerRequestEvent::Stopped);
        let queue = if stopping { &self.stops } else { &self.normal };
        queue.send(request).await.map_err(|_| self.failure())?;
        // Cancellation must retire this hash before a retry can join the stream.
        let mut waiting = AwaitingReply {
            socket: (!stopping).then_some(self),
            hash,
        };
        let reply = rx.await;
        waiting.socket = None;
        Ok(reply.map_err(|_| self.failure())??)
    }

    // A retry may have replaced this stream by the time the actor retires.
    // Remove only entries still naming us. Return true when the actor can exit.
    pub(super) fn detach(self: &Arc<Self>, hash: Option<Id20>) -> bool {
        let Some(pools) = self.pools.upgrade() else {
            return true;
        };
        let mut all = pools.lock();
        let Some(pool) = all.get_mut(&self.key) else {
            return true;
        };
        let mut members = self.members.lock();
        if let Some(hash) = hash {
            pool.forget(hash, self);
            members.remove(&hash);
            if !members.is_empty() {
                self.retired.lock().insert(hash);
                return false;
            }
        } else {
            for hash in members.drain() {
                pool.forget(hash, self);
            }
        }
        if pool
            .available
            .get(&self.number)
            .is_some_and(|s| Arc::ptr_eq(s, self))
        {
            pool.available.remove(&self.number);
        }
        if pool.by_hash.is_empty() {
            all.remove(&self.key);
        }
        true
    }

    /// The socket was lost at `now` after it stayed open for `open`: the
    /// delay before its tracker's next announce, `backoff` of the losses of
    /// that tracker in a row, this one counted. A socket that stayed open at
    /// least as long as the delay the loss before it set starts the count
    /// again.
    pub(super) fn lost(&self, open: Duration, now: Instant) -> Duration {
        let Some(losses) = self.losses.upgrade() else {
            return backoff(1);
        };
        let mut losses = losses.lock();
        losses.retain(|_, loss| now.saturating_duration_since(loss.at) <= LOSS_MEMORY);
        let count = match losses.get(&self.key) {
            Some(before) if open < before.delay => before.count.saturating_add(1),
            _ => 1,
        };
        let delay = backoff(count);
        losses.insert(
            self.key.clone(),
            Losses {
                count,
                delay,
                at: now,
            },
        );
        delay
    }

    fn failure(&self) -> CloseReason {
        self.reason.get().copied().unwrap_or(CloseReason::Closed)
    }
    pub(super) fn leave(
        self: Arc<Self>,
        owner: Arc<TrackerComms>,
        stats: impl std::future::Future<Output = TrackerCommsStats> + Send + 'static,
        pause: Option<Hold>,
    ) -> Arc<crate::identity::SocketExit> {
        let bound = owner.stopped.timeout();
        let runtime = tokio::runtime::Handle::try_current()
            .ok()
            .filter(|_| !bound.is_zero());
        let Some(runtime) = runtime else {
            self.cancel.cancel();
            return Arc::new(crate::identity::SocketExit {
                done: self.closed.clone(),
                ..Default::default()
            });
        };
        let start = Instant::now();
        let latest = start + owner.stopped.whole();
        let exit = Arc::new(crate::identity::SocketExit::default());
        let (reply, written) = oneshot::channel();
        let running = owner.stopped.register();
        let done = exit.done.clone();
        let departing = exit.clone();
        let run = owner.clone();
        let mut request = Box::pin(stats.map(move |stats| Request {
            hash: run.info_hash,
            peer: rtc_peer_id(run.identity.peer_id),
            event: Some(TrackerRequestEvent::Stopped),
            stats,
            wanted: 0,
            owner: Arc::downgrade(&run),
            departure: Some(departing),
            reply,
        }));
        // Queue ready handovers immediately. Pause holds the torrent state
        // lock while taking its tracker holds. Only the spawned task may
        // poll the final counts in that case, as they read the same state.
        let queued = if pause.is_some() {
            None
        } else {
            request
                .as_mut()
                .now_or_never()
                // The request, when the queue had no room for it.
                .map(|r| self.stops.try_send(r).err().map(|e| e.into_inner()))
        };
        runtime.spawn(async move {
            // Pin the old endpoint until the stop is flushed or its actor exits.
            let _running = running;
            let _hold = pause;
            let write = async {
                // The stats future has its own peer-drain allowance. Start
                // the write allowance as soon as the counters are ready.
                let (pending, ready) = match queued {
                    None => (Some(request.await), Instant::now()),
                    Some(Some(request)) => (Some(request), start),
                    Some(None) => (None, start),
                };
                let deadline = (ready + bound).min(latest);
                if Instant::now() >= deadline {
                    return None;
                }
                tokio::time::timeout_at(deadline, async {
                    if let Some(request) = pending {
                        self.stops.send(request).await.ok()?;
                    }
                    written.await.ok()?.ok()
                })
                .await
                .ok()
                .flatten()
            };
            let sent = tokio::select! {
                biased;
                () = owner.stopped.withheld.cancelled() => false,
                result = write => result.is_some(),
            };
            if !sent {
                self.cancel.cancel();
                self.closed.cancelled().await;
            }
            done.cancel();
            drop(owner);
        });
        exit
    }
}
