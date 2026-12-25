// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A referral is only a hint. Obtain the referenced RouterInfo through
//! the address's tunnels, then verify and retain it only for that address.

use super::*;
use crate::address::records::{Validated, verify_scratch};
use crate::{
    BoxFuture,
    directory::{
        AddressDirectory, Error as DirectoryError,
        lookup::{Checked, Seal, Tunnel, Tunnels},
    },
};
use futures::{StreamExt, stream::FuturesUnordered};

const MAX_PROBES: usize = 8;

// Validation jobs: one per lease-set lookup the address may have out, and
// one per router probe.
fn max_jobs(budget: &Budget) -> usize {
    budget.lookups_per_address() + MAX_PROBES
}

#[derive(Clone, Copy)]
struct Hint {
    source: RouterHash,
    target: RouterHash,
    expires: Instant,
    retried: bool,
}

struct Probe {
    request: Tunnel,
    serial: u64,
    until: Instant,
    inbound: TunnelId,
    hint: Hint,
}

type Verification = std::result::Result<Checked<Tunnel>, DirectoryError>;

pub(super) enum Completion {
    Router(RouterHash, u64, Verification),
    // A refusal names why the record cannot be used; none, that the pump
    // has closed.
    Lease(
        [u8; 8],
        u64,
        std::result::Result<(mpsc::OwnedPermit<Input>, Box<Validated>), Option<Refusal>>,
    ),
}

#[derive(Default)]
pub(super) struct Resolver {
    records: Option<AddressDirectory>,
    queued: VecDeque<Hint>,
    pending: HashMap<RouterHash, Probe>,
    // Reply tag of each pending probe, to its target.
    tags: HashMap<[u8; 8], RouterHash>,
    serial: u64,
    retry: Option<Instant>,
    deadlines: BTreeSet<(Instant, RouterHash)>,
    jobs: FuturesUnordered<BoxFuture<'static, Completion>>,
    pub(super) ready: Option<Completion>,
}

impl Resolver {
    #[cfg(test)]
    pub(super) fn secret(&self, hash: RouterHash) -> ([u8; 32], [u8; 8]) {
        let request = &self.pending[&hash].request;
        (request.reply_key(), request.tag())
    }

    pub(super) fn claims(&self, tag: &[u8; 8]) -> bool {
        self.tags.contains_key(tag)
    }

    /// Whether the record of a referred router is still being fetched.
    pub(super) fn fetching(&self, hash: RouterHash) -> bool {
        self.pending.contains_key(&hash) || self.queued.iter().any(|h| h.target == hash)
    }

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
                retried: false,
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

    /// Ends the probes past their time, and gives back their reply tags.
    pub(super) fn expire(&mut self, now: Instant) -> Vec<[u8; 8]> {
        let mut ended = Vec::new();
        if self.retry.is_some_and(|at| at <= now) {
            self.retry = None;
        }
        while let Some(&(at, hash)) = self.deadlines.first() {
            if at > now {
                break;
            }
            ended.push(self.cancel(hash));
        }
        ended
    }

    fn cancel(&mut self, hash: RouterHash) -> [u8; 8] {
        let p = self.pending.remove(&hash).unwrap();
        self.deadlines.remove(&(p.until, hash));
        let tag = p.request.tag();
        self.tags.remove(&tag);
        let _ = self.records.as_mut().unwrap().cancel_lookup(&p.request);
        tag
    }

    /// Ends the probes whose reply tunnel is gone, as `expire` does.
    pub(super) fn retain_paths(&mut self, live: &HashSet<TunnelId>) -> Vec<[u8; 8]> {
        let stale: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(&hash, p)| (!live.contains(&p.inbound)).then_some(hash))
            .collect();
        stale.into_iter().map(|hash| self.cancel(hash)).collect()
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
        seal: Seal,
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
            .tunnel_lookup(path, hint.source, hint.target, seal, now_ms)
            .map_err(|_| Error::Busy)?;
        let (_, wire) = request
            .delivery(path, now_ms)
            .map_err(|_| Error::Unreachable)?;
        let wire = Bytes::copy_from_slice(wire);
        self.serial = self.serial.wrapping_add(1);
        let until = hint.expires.min(now + ATTEMPT);
        self.deadlines.insert((until, hint.target));
        self.tags.insert(request.tag(), hint.target);
        self.pending.insert(
            hint.target,
            Probe {
                request,
                serial: self.serial,
                inbound: path.inbound,
                until,
                hint,
            },
        );
        Ok(wire)
    }

    pub(super) fn receive(
        &mut self,
        (workers, budget): (&Arc<Workers>, &Budget),
        path: (DestHash, Generation, TunnelId),
        tag: [u8; 8],
        msg: Message<'_>,
        now: Instant,
        now_ms: u64,
    ) -> Result<()> {
        let hash = *self.tags.get(&tag).ok_or(Error::Unreachable)?;
        let probe = self.pending.get_mut(&hash).ok_or(Error::Unreachable)?;
        if probe.until <= now || probe.inbound != path.2 {
            return Err(Error::Unreachable);
        }
        if self.jobs.len() >= max_jobs(budget) {
            return Err(Error::Busy);
        }
        let reply = probe
            .request
            .reply(path.0, path.1, path.2, &msg, now_ms)
            .map_err(|_| Error::Unreachable)?;
        let serial = probe.serial;
        let workers = workers.clone();
        self.jobs.push(Box::pin(async move {
            Completion::Router(hash, serial, reply.verify(&workers).await)
        }));
        Ok(())
    }

    /// Ends the probe `serial` with its result, and gives back its reply
    /// tag; none when it had ended before.
    pub(super) fn complete(
        &mut self,
        hash: RouterHash,
        serial: u64,
        result: Verification,
        generation: Generation,
        now: Instant,
        now_ms: u64,
    ) -> Option<[u8; 8]> {
        if self.pending.get(&hash).is_none_or(|p| p.serial != serial) {
            return None;
        }
        let pending = self.pending.remove(&hash).unwrap();
        self.deadlines.remove(&(pending.until, hash));
        let tag = pending.request.tag();
        self.tags.remove(&tag);
        let records = self.records.as_mut().unwrap();
        match result {
            Ok(checked) if pending.until > now => {
                // A negative answer never recursively expands the search.
                let _ = records.finish_lookup(checked, generation, now_ms);
            }
            outcome => {
                let _ = records.cancel_lookup(&pending.request);
                // Retry only local admission failures, once, within the
                // original hint lifetime. Recheck paths before sending.
                if matches!(outcome, Err(DirectoryError::Worker))
                    && !pending.hint.retried
                    && now + RETRY < pending.until
                {
                    self.queued.push_back(Hint {
                        retried: true,
                        ..pending.hint
                    });
                    self.retry.get_or_insert(now + RETRY);
                }
            }
        }
        Some(tag)
    }

    pub(super) fn validate(
        &mut self,
        transport: (&Arc<Workers>, Generation, &Budget, &mpsc::Sender<Input>),
        query: &Query,
        tag: [u8; 8],
        record: &[u8],
        now: u32,
    ) -> Result<()> {
        let (workers, generation, budget, input) = transport;
        if self.jobs.len() >= max_jobs(budget) {
            return Err(Error::Busy);
        }
        // The record's wire bytes, held until its row is charged in the
        // cache.
        let charge = budget
            .charge(Class::Directory, record.len())
            .map_err(|_| Error::Records)?;
        let workers = workers.clone();
        let input = input.clone();
        let wire = Bytes::copy_from_slice(record);
        let target = query.target;
        let serial = query.serial;
        self.jobs.push(Box::pin(async move {
            // A paused address may stop polling these jobs. Never retain a
            // pending scratch or admission permit. A miss follows the same
            // bounded lookup retry as any other failed sibling.
            let checked = workers
                .run(generation, verify_scratch(wire.len()), move || {
                    Validated::verify(target, &wire, now, charge).map(Box::new)
                })
                .await;
            let item = match checked {
                Ok(done) if done.generation == generation => done.value.map_err(Some),
                _ => Err(None),
            };
            let result = match item {
                Ok(validated) => input
                    .reserve_owned()
                    .await
                    .map(|permit| (permit, validated))
                    .map_err(|_| None),
                Err(refusal) => Err(refusal),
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
            {
                continue;
            }
            let Some(router_key) = self.resolver.key(dir, hint.source, now_ms) else {
                continue;
            };
            let mut make = || -> Result<Outgoing> {
                let owner = self.owner();
                let via = choose(&self.outbound, draw(env), 0, |id| {
                    pool.details(id, owner, false, now).is_ok()
                })?;
                let first = pool
                    .details(via, owner, false, now)
                    .map_err(|_| Error::Unreachable)?
                    .0
                    .router;
                let inbound = choose(&self.inbound, draw(env), 0, |id| {
                    pool.gateway(id, owner, now).is_ok()
                })?;
                let back = pool
                    .gateway(inbound, owner, now)
                    .map_err(|_| Error::Unreachable)?;
                let path = Tunnels {
                    owner: self.port.owner,
                    generation: self.route.generation,
                    outbound: via,
                    inbound,
                    gateway: back.router,
                    gateway_tunnel: back.tunnel.get(),
                };
                let charge = self
                    .budget
                    .charge(Class::Directory, 512)
                    .map_err(|_| Error::Busy)?;
                let mut seal = Seal {
                    router_key,
                    ephemeral: Zeroizing::new([0; 32]),
                    key: Zeroizing::new([0; 32]),
                    tag: [0; 8],
                    id: draw(env),
                    padding: draw(env) as u8,
                };
                env.fill(&mut seal.ephemeral[..]);
                env.fill(&mut seal.key[..]);
                env.fill(&mut seal.tag);
                if self.lookups.contains_key(&seal.tag) || self.resolver.claims(&seal.tag) {
                    return Err(Error::Busy);
                }
                let wire = self
                    .resolver
                    .start(&self.budget, path, hint, seal, now, now_ms)?;
                self.counts.directory.queued(wire.len());
                Ok(Outgoing {
                    receipt: None,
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
