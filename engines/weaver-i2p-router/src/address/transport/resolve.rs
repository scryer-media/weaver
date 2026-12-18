// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A referral is only a hint. Obtain the referenced RouterInfo through
//! the address's tunnels, then verify and retain it only for that address.

use super::*;
use crate::address::records::Validated;
use crate::{
    BoxFuture,
    directory::{
        AddressDirectory,
        lookup::{Checked, Tunnel, Tunnels},
    },
};
use futures::{StreamExt, stream::FuturesUnordered};
use std::num::NonZeroU32;

const MAX_PROBES: usize = 8;
const MAX_JOBS: usize = PENDING;

#[derive(Clone, Copy)]
struct Hint {
    source: RouterHash,
    target: RouterHash,
    expires: Instant,
}

struct Probe {
    request: Tunnel,
    serial: u64,
    until: Instant,
    inbound: NonZeroU32,
}

pub(super) enum Completion {
    Router(RouterHash, u64, Option<Checked<Tunnel>>),
    Lease(
        [u8; 8],
        u64,
        Option<(mpsc::OwnedPermit<Input>, Box<Validated>)>,
    ),
}

#[derive(Default)]
pub(super) struct Resolver {
    records: Option<AddressDirectory>,
    queued: VecDeque<Hint>,
    pending: HashMap<RouterHash, Probe>,
    serial: u64,
    retry: Option<Instant>,
    deadlines: BTreeSet<(Instant, RouterHash)>,
    jobs: FuturesUnordered<BoxFuture<'static, Completion>>,
    pub(super) ready: Option<Completion>,
}

impl Resolver {
    pub(super) fn outstanding(&self, hash: RouterHash, serial: u64, now: Instant) -> bool {
        self.pending
            .get(&hash)
            .is_some_and(|p| p.serial == serial && p.until > now)
    }

    pub(super) fn suggest(&mut self, source: RouterHash, target: RouterHash, expires: Instant) {
        if source != target
            && self.queued.len() + self.pending.len() < MAX_PROBES
            && !self.pending.contains_key(&target)
            && !self.queued.iter().any(|h| h.target == target)
        {
            self.queued.push_back(Hint {
                source,
                target,
                expires,
            });
        }
    }

    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> bool {
        if self.ready.is_none()
            && let Poll::Ready(result) = self.jobs.poll_next_unpin(cx)
        {
            self.ready = result;
        }
        self.ready.is_some() || (self.retry.is_none() && !self.queued.is_empty())
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.deadlines
            .first()
            .map(|p| p.0)
            .into_iter()
            .chain(self.retry)
            .min()
    }

    pub(super) fn expire(&mut self, now: Instant) {
        if self.retry.is_some_and(|at| at <= now) {
            self.retry = None;
        }
        while let Some(&(at, hash)) = self.deadlines.first() {
            if at > now {
                break;
            }
            self.cancel(hash);
        }
    }

    fn cancel(&mut self, hash: RouterHash) {
        let p = self.pending.remove(&hash).unwrap();
        self.deadlines.remove(&(p.until, hash));
        let _ = self.records.as_mut().unwrap().cancel_lookup(&p.request);
    }

    pub(super) fn retain_paths(&mut self, live: &HashSet<TunnelId>) {
        let ids: HashSet<_> = live.iter().map(|id| id.get()).collect();
        let stale: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(&hash, p)| (!ids.contains(&p.inbound)).then_some(hash))
            .collect();
        for hash in stale {
            self.cancel(hash);
        }
    }

    pub(super) fn closest(&mut self, target: DestHash, seconds: u64) -> Vec<RouterHash> {
        self.records
            .as_mut()
            .and_then(|r| r.closest(target.as_bytes(), seconds, 8).ok())
            .unwrap_or_default()
    }

    pub(super) fn key(&self, dir: &Directory, hash: RouterHash, now_ms: u64) -> Option<[u8; 32]> {
        dir.get(&hash)
            .filter(|r| r.is_floodfill() && crate::directory::fresh(r.published_ms(), now_ms))
            .map(|r| *r.view().encryption_key())
            .or_else(|| self.records.as_ref()?.floodfill_key(&hash, now_ms))
    }

    fn start(
        &mut self,
        budget: &Budget,
        path: Tunnels,
        hint: Hint,
        id: u32,
        now: Instant,
        now_ms: u64,
    ) -> Result<Bytes> {
        if self.records.is_none() {
            self.records = Some(
                AddressDirectory::new(path.owner, path.generation, budget.clone())
                    .map_err(|_| Error::Busy)?,
            );
        }
        let records = self.records.as_mut().unwrap();
        let request = records
            .tunnel_lookup(path, hint.source, hint.target, id, now_ms)
            .map_err(|_| Error::Busy)?;
        let (_, wire) = request
            .delivery(path, now_ms)
            .map_err(|_| Error::Unreachable)?;
        let wire = Bytes::copy_from_slice(wire);
        self.serial = self.serial.wrapping_add(1);
        let until = hint.expires.min(now + ATTEMPT);
        self.deadlines.insert((until, hint.target));
        self.pending.insert(
            hint.target,
            Probe {
                request,
                serial: self.serial,
                inbound: path.inbound,
                until,
            },
        );
        Ok(wire)
    }

    pub(super) fn receive(
        &mut self,
        workers: &Arc<Workers>,
        path: (DestHash, Generation, NonZeroU32),
        msg: Message<'_>,
        now: Instant,
        now_ms: u64,
    ) -> Result<()> {
        let hash = RouterHash::new(*msg.payload.first_chunk().ok_or(Error::Unreachable)?);
        let probe = self.pending.get_mut(&hash).ok_or(Error::Unreachable)?;
        if probe.until <= now || probe.inbound != path.2 {
            return Err(Error::Unreachable);
        }
        if self.jobs.len() >= MAX_JOBS {
            return Err(Error::Busy);
        }
        let wire = msg
            .encode(Header::Standard, 8192)
            .map_err(|_| Error::Unreachable)?;
        let reply = probe
            .request
            .reply(path.0, path.1, path.2, &wire, now_ms)
            .map_err(|_| Error::Unreachable)?;
        let serial = probe.serial;
        let workers = workers.clone();
        self.jobs.push(Box::pin(async move {
            Completion::Router(hash, serial, reply.verify_wait(&workers).await.ok())
        }));
        Ok(())
    }

    pub(super) fn complete(
        &mut self,
        hash: RouterHash,
        serial: u64,
        result: Option<Checked<Tunnel>>,
        generation: Generation,
        now: Instant,
        now_ms: u64,
    ) {
        if self.pending.get(&hash).is_none_or(|p| p.serial != serial) {
            return;
        }
        let pending = self.pending.remove(&hash).unwrap();
        self.deadlines.remove(&(pending.until, hash));
        let records = self.records.as_mut().unwrap();
        if pending.until > now
            && let Some(checked) = result
        {
            // A negative answer to a RouterInfo probe never recursively
            // expands the set of hints supplied by the original search.
            let _ = records.finish_lookup(checked, generation, now_ms);
        } else {
            let _ = records.cancel_lookup(&pending.request);
        }
    }

    pub(super) fn validate(
        &mut self,
        transport: (&Arc<Workers>, Generation, &Budget, &mpsc::Sender<Input>),
        query: &Query,
        tag: [u8; 8],
        record: &[u8],
        now: u32,
    ) -> Result<()> {
        if self.jobs.len() >= MAX_JOBS {
            return Err(Error::Busy);
        }
        let (workers, generation, budget, input) = transport;
        let charge = budget
            .charge(Class::Directory, 2304)
            .map_err(|_| Error::Busy)?;
        let scratch = budget
            .charge(Class::Directory, record.len())
            .map_err(|_| Error::Busy)?;
        let workers = workers.clone();
        let input = input.clone();
        let wire = Bytes::copy_from_slice(record);
        let target = query.target;
        let serial = query.serial;
        self.jobs.push(Box::pin(async move {
            let checked = workers
                .run_wait(generation, 16 * 1024, move || {
                    let _scratch = scratch;
                    Ok(Validated::verify(target, &wire, now, charge)
                        .ok()
                        .map(Box::new))
                })
                .await;
            let item = match checked {
                Ok(done) if done.generation == generation => done.value,
                _ => None,
            };
            let result = if let Some(validated) = item {
                input
                    .reserve_owned()
                    .await
                    .ok()
                    .map(|permit| (permit, validated))
            } else {
                None
            };
            Completion::Lease(tag, serial, result)
        }));
        Ok(())
    }
}

impl Transport {
    pub(super) fn probe(
        &mut self,
        pool: &Pool,
        dir: &Directory,
        env: &mut impl Env,
    ) -> Result<Option<Outgoing>> {
        if self.resolver.retry.is_some() {
            return Ok(None);
        }
        let now = env.now();
        let now_ms = u64::from(seconds(env)?) * 1000;
        while let Some(hint) = self.resolver.queued.pop_front() {
            if hint.expires <= now
                || dir.contains(&hint.target)
                || self
                    .resolver
                    .records
                    .as_ref()
                    .is_some_and(|d| d.contains(&hint.target))
                || self.resolver.key(dir, hint.source, now_ms).is_none()
            {
                continue;
            }
            let mut make = || -> Result<Outgoing> {
                let owner = self.owner();
                let via = choose(&self.outbound, draw(env), |id| {
                    pool.details(id, owner, false, now).is_ok()
                })?;
                let first = pool
                    .details(via, owner, false, now)
                    .map_err(|_| Error::Unreachable)?
                    .0
                    .router;
                let inbound = choose(&self.inbound, draw(env), |id| {
                    pool.gateway(id, owner, now).is_ok()
                })?;
                let back = pool
                    .gateway(inbound, owner, now)
                    .map_err(|_| Error::Unreachable)?;
                let path = Tunnels {
                    owner: self.port.owner,
                    generation: self.route.generation,
                    outbound: via.get(),
                    inbound: inbound.get(),
                    gateway: back.router,
                    gateway_tunnel: back.tunnel.get(),
                };
                let charge = self
                    .budget
                    .charge(Class::Directory, 512)
                    .map_err(|_| Error::Busy)?;
                let wire = self
                    .resolver
                    .start(&self.budget, path, hint, draw(env), now, now_ms)?;
                self.counts.directory.queued(wire.len());
                Ok(Outgoing {
                    pending: Pending::Probe(hint.target, self.resolver.serial),
                    via,
                    owner,
                    first,
                    delivery: Delivery::Router(hint.source),
                    wire: crate::tunnels::Standard::parse(wire).map_err(|_| Error::Unreachable)?,
                    _charge: charge,
                })
            };
            let result = make();
            if result.is_err() {
                self.resolver.queued.push_front(hint);
                self.resolver.retry = Some(now + RETRY);
            }
            return result.map(Some);
        }
        Ok(None)
    }
}
