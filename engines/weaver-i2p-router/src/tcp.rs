// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! NTCP2 links for a single route generation. Operations are futures polled
//! by the owning driver. No per-link tasks and no direct network access.

mod handshake;
mod link;
#[cfg(test)]
mod pipe;
pub(crate) mod record;
mod sources;
#[cfg(test)]
pub(crate) mod tests;
mod traffic;

pub use handshake::{Accepted, Entropy, Incoming};
pub use link::Link;

use crate::{
    Capabilities, Env, Generation, ROUTER_INFO_MAX, RouteKey, Routed, RouterHash, RouterNet,
    Stream,
    budget::{Budget, Charge, Class},
    worker,
};
use bytes::Bytes;
pub(crate) use sources::prefix;
use std::{
    collections::{HashSet, VecDeque},
    future::Future,
    sync::{Arc, Mutex, atomic::Ordering},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
pub(crate) use traffic::Meter;
use weaver_i2p_proto::{frame, noise::X25519, ntcp2};

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid router limits")]
    Limits,
    #[error("route unavailable or changed")]
    Route,
    #[error("no usable TCP address")]
    Address,
    #[error("invalid router record or signature")]
    Signature,
    #[error("router identity mismatch")]
    Identity,
    #[error("router network mismatch")]
    Network,
    #[error("invalid router clock or record date")]
    Date,
    #[error("handshake replay")]
    Replay,
    #[error("premature data during TCP handshake")]
    EarlyData,
    #[error("link admission limit reached")]
    Busy,
    #[error("verification unavailable")]
    Worker,
    #[error("TCP link closed")]
    Closed,
    #[error("TCP handshake expired")]
    Expired,
    #[error("TCP I/O failed")]
    Io(std::io::ErrorKind),
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error(transparent)]
    Handshake(#[from] ntcp2::Error),
    #[error("invalid NTCP2 frame ({0:?})")]
    Frame(#[from] frame::Error),
}

impl From<worker::Error> for Error {
    fn from(error: worker::Error) -> Self {
        match error {
            worker::Error::Busy => Self::Busy,
            worker::Error::Closed => Self::Worker,
            worker::Error::Budget(error) => Self::Budget(error),
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e.kind())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub links: u16,
    pub inbound_kib: Option<u32>,
    pub outbound_kib: Option<u32>,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            links: 64,
            inbound_kib: None,
            outbound_kib: None,
        }
    }
}

pub(crate) struct Route {
    retired: watch::Sender<bool>,
    pub(crate) caps: watch::Receiver<Capabilities>,
    pub(crate) generation: Generation,
    key: RouteKey,
}

impl Route {
    pub(crate) fn retire(&self) {
        self.retired.send_replace(true);
    }

    pub(crate) fn check(&self) -> Result<()> {
        if *self.retired.borrow()
            || !Capabilities::current(&self.caps, self.generation, Some(self.key))
        {
            return Err(Error::Route);
        }
        Ok(())
    }

    pub(crate) fn take<T>(&self, item: Routed<T>) -> Result<T> {
        self.check()?;
        if item.generation != self.generation {
            return Err(Error::Route);
        }
        Ok(item.value)
    }

    pub(crate) async fn guard_job<T>(
        &self,
        job: impl Future<Output = std::result::Result<Routed<T>, worker::Error>>,
    ) -> Result<T> {
        let done = self.guard(async { Ok(job.await?) }).await?;
        self.take(done)
    }

    pub(crate) async fn guard<T>(&self, op: impl Future<Output = Result<T>>) -> Result<T> {
        self.check()?;
        let mut watch = self.caps.clone();
        let mut retired = self.retired.subscribe();
        tokio::select! {
            biased;
            _ = retired.wait_for(|closed| *closed) => Err(Error::Route),
            _ = watch.wait_for(|c| !c.permits(self.generation, Some(self.key))) => Err(Error::Route),
            result = op => {self.check()?; result}
        }
    }
}

/// The generation and both byte meters follow every link.
pub(crate) struct Shared {
    pub(crate) udp_slots: Arc<Semaphore>,
    pub(crate) udp_inbound: Arc<Semaphore>,
    pub(crate) udp_fragments: std::sync::OnceLock<crate::udp::Fragments>,
    pub(crate) sockets: [Arc<Semaphore>; 2],
    pub(crate) metrics: crate::driver::metrics::Links,
    pub(crate) route: Route,
    pub(crate) budget: Budget,
    pub(crate) input: Meter,
    pub(crate) output: Meter,
    /// UDP input before authentication, one per family. It is not
    /// charged to `input`.
    pub(crate) udp_handshake: [Meter; 2],
    /// UDP input from a source that proved its address: a Session
    /// Request with a token this router issued, and the rest of a
    /// handshake already admitted. One per family, the same size as
    /// `udp_handshake`, and never charged to it.
    pub(crate) udp_token: [Meter; 2],
    pub(crate) transit: crate::relay::WireLimit,
}

/// What a transport holds from its start, whatever it later carries.
pub(crate) const CONTROL_BYTES: usize = 384 * 1024;

pub struct Tcp {
    pub(crate) shared: Arc<Shared>,
    pub(crate) net: Arc<dyn RouterNet>,
    pub(crate) workers: Arc<worker::Workers>,
    network: u8,
    local: watch::Sender<Bytes>,
    hash: RouterHash,
    key: X25519,
    incoming: [Option<ntcp2::Target>; 2],
    slots: Arc<Semaphore>,
    inbound: Arc<Semaphore>,
    opening: Arc<Semaphore>,
    pub(crate) opening_limit: usize,
    sources: Arc<Mutex<sources::Sources>>,
    admission: Mutex<Admission>,
    _control: Charge,
}

// Rate-limit before admitting expensive work. Keep every accepted X through
// the full +/-60 second timestamp window. Never evict a live replay entry.
const PER_SECOND: usize = 16;
// Allow for a delayed request body after X and whole-second rounding.
const WINDOW: Duration = Duration::from_secs(138);
const REPLAYS: usize = PER_SECOND * (138 + 16);

#[derive(Default)]
struct Admission {
    /// Until when accepting waits after a transient failure, and the pause
    /// that set it.
    accept_pause: Option<(Instant, Duration)>,
    inbound: VecDeque<Instant>,
    starts: VecDeque<Instant>,
    seen: HashSet<[u8; 32]>,
    previous: HashSet<[u8; 32]>,
    epoch: Option<Instant>,
}

impl Admission {
    fn inbound(&mut self, now: Instant) -> Result<()> {
        while self
            .inbound
            .front()
            .is_some_and(|&t| now.saturating_duration_since(t) >= Duration::from_secs(1))
        {
            self.inbound.pop_front();
        }
        if self.inbound.len() >= PER_SECOND / 2 {
            return Err(Error::Busy);
        }
        self.start(now)?;
        self.inbound.push_back(now);
        Ok(())
    }
    fn start(&mut self, now: Instant) -> Result<()> {
        while self
            .starts
            .front()
            .is_some_and(|&t| now.saturating_duration_since(t) >= Duration::from_secs(1))
        {
            self.starts.pop_front();
        }
        if self.starts.len() >= PER_SECOND {
            return Err(Error::Busy);
        }
        self.starts.push_back(now);
        Ok(())
    }

    fn remember(&mut self, x: [u8; 32], now: Instant) -> Result<()> {
        let elapsed = now.saturating_duration_since(*self.epoch.get_or_insert(now));
        if elapsed >= WINDOW {
            self.previous.clear();
            if elapsed >= 2 * WINDOW {
                self.seen.clear();
            } else {
                std::mem::swap(&mut self.seen, &mut self.previous);
            }
            self.epoch = Some(now);
        }
        if self.seen.len() >= REPLAYS {
            return Err(Error::Busy);
        }
        if self.previous.contains(&x) || !self.seen.insert(x) {
            return Err(Error::Replay);
        }
        Ok(())
    }
}

pub(crate) fn wall(env: &impl Env) -> Result<u64> {
    env.wall_millis().ok_or(Error::Date)
}

#[cfg(test)]
use std::time::UNIX_EPOCH;

fn seconds(env: &impl Env) -> Result<u32> {
    (wall(env)?.saturating_add(500) / 1000)
        .try_into()
        .map_err(|_| Error::Date)
}

impl Tcp {
    /// Only the route for which this identity was committed can use it.
    pub async fn new(
        net: Arc<dyn RouterNet>,
        route: RouteKey,
        env: &impl Env,
        budget: Budget,
        limits: Limits,
        local: Bytes,
        key: X25519,
    ) -> Result<Self> {
        let workers = Arc::new(worker::Workers::new(budget.clone())?);
        Self::with_workers(net, route, env, (budget, workers), limits, local, key).await
    }

    pub(crate) async fn with_workers(
        net: Arc<dyn RouterNet>,
        route: RouteKey,
        env: &impl Env,
        resources: (Budget, Arc<worker::Workers>),
        limits: Limits,
        local: Bytes,
        key: X25519,
    ) -> Result<Self> {
        let (budget, workers) = resources;
        let network = crate::NETWORK;
        if !(8..=2000).contains(&limits.links) {
            return Err(Error::Limits);
        }
        if local.len() > ROUTER_INFO_MAX {
            return Err(Error::Signature);
        }
        let caps = net.capabilities();
        let snapshot = caps.borrow().clone();
        let route = Route {
            retired: watch::channel(false).0,
            caps,
            generation: snapshot.generation,
            key: route,
        };
        route.check()?;
        let control = budget.charge(Class::Control, CONTROL_BYTES)?;
        let now = wall(env)?;
        let public = key.public_key().map_err(|_| Error::Identity)?;
        let wire = local.clone();
        let (hash, incoming) = route
            .guard_job(workers.run(route.generation, 8192, move || -> Result<_> {
                let ri = record::signed(&wire, network, now)?;
                let hash = record::bind(&ri, &public, None)?;
                let incoming = record::local(&ri, network, &snapshot)?;
                Ok((hash, incoming))
            }))
            .await??;
        let shared = Arc::new(Shared {
            udp_slots: Arc::new(Semaphore::new(4000)),
            udp_inbound: Arc::new(Semaphore::new(2000)),
            udp_fragments: Default::default(),
            sockets: std::array::from_fn(|_| Arc::new(Semaphore::new(1))),
            metrics: Default::default(),
            route,
            budget,
            input: Meter::new(env.now(), limits.inbound_kib)?,
            output: Meter::new(env.now(), limits.outbound_kib)?,
            udp_handshake: [
                Meter::new(env.now(), Some(crate::udp::HANDSHAKE_KIB))?,
                Meter::new(env.now(), Some(crate::udp::HANDSHAKE_KIB))?,
            ],
            udp_token: [
                Meter::new(env.now(), Some(crate::udp::HANDSHAKE_KIB))?,
                Meter::new(env.now(), Some(crate::udp::HANDSHAKE_KIB))?,
            ],
            transit: crate::relay::WireLimit::new(env.now()),
        });
        Ok(Self {
            net,
            network,
            local: watch::channel(local).0,
            hash,
            key,
            incoming,
            shared,
            workers,
            slots: Arc::new(Semaphore::new(usize::from(limits.links))),
            inbound: Arc::new(Semaphore::new(usize::from(limits.links) / 2)),
            opening: Arc::new(Semaphore::new((usize::from(limits.links) / 2).clamp(1, 64))),
            opening_limit: (usize::from(limits.links) / 2).clamp(1, 64),
            sources: Default::default(),
            admission: Mutex::new(Admission::default()),
            _control: control,
        })
    }

    pub fn hash(&self) -> RouterHash {
        self.hash
    }

    pub(crate) fn refresh(&self, signed: Bytes) {
        self.local.send_replace(signed);
    }

    pub(crate) fn next_accept(&self, now: Instant) -> Instant {
        let Ok(admission) = self.admission.lock() else {
            return now + Duration::from_secs(1);
        };
        [
            (PER_SECOND / 2, &admission.inbound),
            (PER_SECOND, &admission.starts),
        ]
        .into_iter()
        .filter(|(limit, starts)| starts.len() >= *limit)
        .filter_map(|(_, starts)| starts.front().map(|at| *at + Duration::from_secs(1)))
        .chain(admission.accept_pause.map(|(until, _)| until))
        .fold(now, Instant::max)
    }

    /// A transient accept failure pauses accepting: one second, doubling
    /// on each further failure up to thirty.
    pub(crate) fn accept_failed(&self, now: Instant) {
        if let Ok(mut admission) = self.admission.lock() {
            let pause = admission
                .accept_pause
                .map_or(Duration::from_secs(1), |(_, last)| {
                    (last * 2).min(Duration::from_secs(30))
                });
            admission.accept_pause = Some((now + pause, pause));
        }
    }

    /// A link arrived, so the next failure starts the pause again at one
    /// second.
    pub(crate) fn accept_succeeded(&self) {
        if let Ok(mut admission) = self.admission.lock() {
            admission.accept_pause = None;
        }
    }

    pub fn accepted_bytes(&self) -> u64 {
        self.shared.input.bytes.load(Ordering::Relaxed)
    }
    pub fn sent_bytes(&self) -> u64 {
        self.shared.output.bytes.load(Ordering::Relaxed)
    }

    fn admit(&self, now: Instant) -> Result<(OwnedSemaphorePermit, Charge)> {
        self.admit_direction(now, false)
    }
    fn admit_direction(
        &self,
        now: Instant,
        inbound: bool,
    ) -> Result<(OwnedSemaphorePermit, Charge)> {
        self.shared.route.check()?;
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let charge = self.shared.budget.handshake(64 * 1024, inbound)?;
        let mut limiter = self.admission.lock().map_err(|_| Error::Worker)?;
        if inbound {
            limiter.inbound(now)?
        } else {
            limiter.start(now)?
        }
        Ok((slot, charge))
    }
}
