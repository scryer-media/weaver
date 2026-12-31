// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! netDb requests for one address. A lookup keeps up to three queries in
//! flight and replaces each as it answers or lapses. Each floodfill
//! receives fresh reply credentials. One verified answer completes it.

use super::*;
use crate::events::VerifyMiss;
use weaver_i2p_proto::routing;

impl Transport {
    /// A query that takes no answer any more: its tag alone is kept, so an
    /// answer on its way is known for what it is.
    pub(super) fn spend(&mut self, tag: [u8; 8], now: Instant) {
        let limit = MAX_ASKED * self.budget.lookups_per_address();
        self.spent.keep(&self.budget, limit, tag, now + LATE_ANSWER);
    }

    /// Ends a lookup: every query of it takes no answer any more.
    pub(super) fn take_batch(&mut self, target: DestHash, now: Instant) -> Batch {
        let batch = self.batches.remove(&target).unwrap();
        self.lookup_deadlines.remove(&(batch.wake, target));
        for tag in batch.tags.iter().chain(&batch.lapsed) {
            if let Some(query) = self.lookups.remove(tag) {
                self.query_deadlines.remove(&(query.until, *tag));
                self.spend(*tag, now);
            }
        }
        batch
    }

    /// Gives the lookup a turn to send queries, once until it takes it.
    pub(super) fn refill(&mut self, target: DestHash) {
        if let Some(batch) = self.batches.get_mut(&target)
            && !batch.filling
        {
            batch.filling = true;
            self.fill.push_back(target);
        }
    }

    /// A floodfill answered a query: the query cannot lapse any more, and
    /// its first answer, late or not, times the reply path.
    pub(super) fn answered(&mut self, tag: [u8; 8], now: Instant) {
        let Some(query) = self.lookups.get_mut(&tag) else {
            return;
        };
        self.query_deadlines.remove(&(query.until, tag));
        if let Some(sent) = query.sent.take() {
            self.rtt.sample(now.saturating_duration_since(sent));
            self.heard.push((query.router, false));
            if let Some(batch) = self.batches.get_mut(&query.target)
                && batch.lapsed.contains(&tag)
            {
                batch.tally.late = batch.tally.late.saturating_add(1);
            }
        }
    }

    /// A query in flight went unanswered for its time: another floodfill
    /// takes its place, and its answer still counts if it comes.
    pub(super) fn lapse(&mut self, tag: [u8; 8]) {
        let Some(query) = self.lookups.get(&tag) else {
            return;
        };
        let target = query.target;
        let batch = self.batches.get_mut(&target).unwrap();
        if let Some(at) = batch.tags.iter().position(|t| *t == tag) {
            batch.tags.remove(at);
            batch.lapsed.push(tag);
            batch.tally.lapsed = batch.tally.lapsed.saturating_add(1);
            self.heard.push((query.router, true));
            self.counts
                .lease(crate::driver::metrics::LeaseEvent::TimedOut, 1);
            self.refill(target);
        }
    }

    pub(super) fn outstanding(&self, pending: &Pending, now: Instant) -> bool {
        match pending {
            Pending::Stream(until) => *until > now,
            Pending::Probe(hash, serial) => self.resolver.outstanding(*hash, *serial, now),
            Pending::Lookup(tag) => self.lookups.contains_key(tag),
            Pending::Store(token) => self
                .published
                .as_ref()
                .is_some_and(|p| p.until > now && p.tokens.iter().any(|(t, _)| t == token)),
            Pending::Verify(tag) => self
                .verify
                .as_ref()
                .and_then(|v| v.query.as_ref())
                .is_some_and(|q| q.tag == *tag && q.until > now),
        }
    }

    pub(super) fn complete(&mut self, env: &impl Env) -> Result<()> {
        let Some(result) = self.resolver.ready.take() else {
            return Ok(());
        };
        let now = env.now();
        match result {
            Completion::Router(hash, serial, checked) => {
                let ended = self.resolver.complete(
                    hash,
                    serial,
                    checked,
                    self.route.generation,
                    now,
                    u64::from(seconds(env)?) * 1000,
                );
                if let Some(tag) = ended {
                    self.spend(tag, now);
                }
                // A lookup that named it asks it as soon as it is held, in
                // the next free place by distance. At most the address's
                // lookup limit.
                let waiting: Vec<DestHash> = (self.batches.iter())
                    .filter(|(_, b)| b.attempt.referrals.contains(&hash))
                    .map(|(target, _)| *target)
                    .collect();
                for target in waiting {
                    self.refill(target);
                }
            }
            Completion::Lease(tag, serial, result) => {
                let Some(q) = self.lookups.get(&tag) else {
                    return Ok(());
                };
                let target = q.target;
                if serial != q.serial {
                    return Ok(());
                }
                match result {
                    Ok((permit, record)) => {
                        self.counts
                            .lease(crate::driver::metrics::LeaseEvent::Found, 1);
                        let batch = self.take_batch(target, now);
                        let end = crate::events::LookupEnd::Found;
                        self.lookup_ended(&batch.attempt, batch.tally, end, now);
                        self.misses.found(&target);
                        permit.send(Input::Lookup(target, Ok(record)));
                    }
                    Err(refusal) => self.refused(tag, refusal, now),
                }
            }
        }
        Ok(())
    }

    /// A floodfill sent a lease set that cannot be used. One of a type or
    /// with keys this router does not support is what every floodfill
    /// holds, so the lookup asks no more. One that failed verification may
    /// be a single floodfill's, so the lookup goes on.
    pub(super) fn refused(&mut self, tag: [u8; 8], refusal: Option<Refusal>, now: Instant) {
        let target = self.lookups[&tag].target;
        let answers = &mut self.batches.get_mut(&target).unwrap().attempt.answers;
        let event = match refusal {
            Some(refusal @ (Refusal::Format(_) | Refusal::Keys)) => {
                answers.refused = Some(refusal);
                crate::driver::metrics::LeaseEvent::Unsupported
            }
            Some(refusal @ (Refusal::Invalid | Refusal::Expired)) => {
                answers.rejected = Some(refusal);
                crate::driver::metrics::LeaseEvent::Invalid
            }
            None => crate::driver::metrics::LeaseEvent::Invalid,
        };
        self.counts.lease(event, 1);
        self.negative(tag, &[], now);
    }

    /// A query was answered without a usable lease set. The floodfills it
    /// names are fetched, to be asked in turn, and its place is taken.
    pub(super) fn negative(&mut self, tag: [u8; 8], hints: &[RouterHash], now: Instant) {
        self.answered(tag, now);
        let query = self.lookups.remove(&tag).unwrap();
        self.spend(tag, now);
        let batch = self.batches.get_mut(&query.target).unwrap();
        batch.tags.retain(|t| *t != tag);
        batch.lapsed.retain(|t| *t != tag);
        let a = &mut batch.attempt;
        for &hash in hints {
            if a.referrals.len() == 8 {
                break;
            }
            if !a.referrals.contains(&hash) && !a.tried.contains(&hash) {
                a.referrals.push(hash);
                self.resolver
                    .suggest(query.router, hash, a.until.min(now + ATTEMPT));
            }
        }
        self.refill(query.target);
    }

    /// Starts a lookup. A second one for the same destination, or one past
    /// the pending bound, waits its turn.
    pub(super) fn start(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
        attempt: Attempt,
        target: DestHash,
    ) -> Result<Option<Outgoing>> {
        let now = env.now();
        let full = self.batches.len() >= self.budget.lookups_per_address();
        let charge = if full || self.batches.contains_key(&target) {
            None
        } else {
            (self.budget)
                .charge(Class::Directory, crate::budget::LOOKUP_BYTES)
                .ok()
        };
        let Some(charge) = charge else {
            self.retries.push_back((now + RETRY, attempt));
            return Ok(None);
        };
        let wake = attempt.until;
        self.lookup_deadlines.insert((wake, target));
        self.batches.insert(
            target,
            Batch {
                tags: Vec::new(),
                lapsed: Vec::new(),
                wake,
                filling: false,
                attempt,
                tally: Tally::default(),
                _charge: charge,
            },
        );
        self.top_up(pool, dir, env, target)
    }

    /// Sends a lookup as many queries as it has room for. It ends when it
    /// was refused, at its time, or with nothing in flight, nothing still
    /// owed an answer and no floodfill left to ask.
    pub(super) fn top_up(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
        target: DestHash,
    ) -> Result<Option<Outgoing>> {
        let now = env.now();
        let Some(mut batch) = self.batches.remove(&target) else {
            return Ok(None);
        };
        batch.filling = false;
        let a = &batch.attempt;
        let room = (PARALLEL.saturating_sub(batch.tags.len()))
            .min(MAX_ASKED.saturating_sub(a.tried.len()));
        let waiting = !batch.tags.is_empty() || !batch.lapsed.is_empty();
        let result = if a.answers.refused.is_some() || now >= a.until {
            return self.end(target, batch, now);
        } else if room == 0 {
            Err(Error::Open(a.answers.cause()))
        } else {
            self.build(pool, dir, env, &mut batch.attempt, target, room)
        };
        let mut retry = None;
        let first = match result {
            Ok(built) => {
                let timeout = self.rtt.timeout();
                for BuiltQuery {
                    tag,
                    secret,
                    inbound,
                    router,
                } in built.queries
                {
                    self.serial = self.serial.wrapping_add(1);
                    let until = now + timeout;
                    self.lookups.insert(
                        tag,
                        Query {
                            key: Some(secret),
                            inbound,
                            target,
                            router,
                            serial: self.serial,
                            sent: Some(now),
                            until,
                        },
                    );
                    self.query_deadlines.insert((until, tag));
                    batch.tags.push(tag);
                }
                self.counts.lease(
                    crate::driver::metrics::LeaseEvent::QuerySent,
                    built.packets.len(),
                );
                batch.attempt.answers.sent = true;
                let mut packets = built.packets.into_iter().map(|(router, len, packet)| {
                    self.counts.directory.queued(len);
                    if batch.attempt.referrals.contains(&router) {
                        batch.tally.referred = batch.tally.referred.saturating_add(1);
                    }
                    batch.attempt.tried.push(router);
                    packet
                });
                let first = packets.next();
                self.parallel.extend(packets);
                first
            }
            // Nothing left to ask: wait for what is owed, else end.
            Err(Error::Open(_)) if waiting => None,
            Err(Error::Open(_)) => return self.end(target, batch, now),
            Err(error) => {
                if !waiting {
                    retry = Some(now + RETRY);
                }
                if !matches!(error, Error::Busy | Error::Unreachable) {
                    self.keep(target, batch, retry);
                    return Err(error);
                }
                None
            }
        };
        self.keep(target, batch, retry);
        Ok(first)
    }

    // Puts a lookup back, to wake at `retry` if given, else at its end.
    fn keep(&mut self, target: DestHash, mut batch: Batch, retry: Option<Instant>) {
        let wake = retry.map_or(batch.attempt.until, |at| at.min(batch.attempt.until));
        if wake != batch.wake {
            self.lookup_deadlines.remove(&(batch.wake, target));
            self.lookup_deadlines.insert((wake, target));
            batch.wake = wake;
        }
        self.batches.insert(target, batch);
    }

    // Ends a lookup taken out of `batches` with what its floodfills said.
    fn end(&mut self, target: DestHash, batch: Batch, now: Instant) -> Result<Option<Outgoing>> {
        self.batches.insert(target, batch);
        let batch = self.take_batch(target, now);
        let end = match batch.attempt.answers.missed() {
            Some(missed) => {
                self.misses.missed(&self.budget, target, missed, now);
                crate::events::LookupEnd::Missed(missed)
            }
            None => crate::events::LookupEnd::NoTunnels,
        };
        self.lookup_ended(&batch.attempt, batch.tally, end, now);
        let cause = batch.attempt.answers.cause();
        self.give_up(batch.attempt, cause, now)
    }

    /// Reports a lookup that ended, with what it met on its way.
    pub(super) fn lookup_ended(
        &mut self,
        attempt: &Attempt,
        tally: Tally,
        end: crate::events::LookupEnd,
        now: Instant,
    ) {
        self.events.emit(super::lease_event(super::LeaseSet::Lookup(
            crate::events::LeaseLookup {
                end,
                ms: super::millis(now.saturating_duration_since(attempt.began)),
                asked: u8::try_from(attempt.tried.len()).unwrap_or(u8::MAX),
                referred: tally.referred,
                lapsed: tally.lapsed,
                late: tally.late,
            },
        )));
    }

    fn candidates(
        &mut self,
        dir: &mut Directory,
        attempt: &mut Attempt,
        target: DestHash,
        wall: u32,
        now: Instant,
        excluded: Option<RouterHash>,
    ) -> Result<Vec<RouterHash>> {
        let seconds = u64::from(wall);
        // For a lookup, floodfills already asked do not take the place of
        // new ones.
        let lookup = matches!(attempt.item, Out::Lookup(_));
        let asked = if lookup { attempt.tried.len() } else { 0 };
        let window = (8 + asked).min(routing::MAX_RESULTS);
        let mut closest = dir
            .closest(target.as_bytes(), UnixSeconds(seconds), window)
            .map_err(|_| Error::Unreachable)?;
        closest.extend(self.resolver.closest(target, seconds));
        closest.extend(
            attempt
                .referrals
                .iter()
                .copied()
                .filter(|&hash| self.resolver.key(dir, hash, seconds * 1000).is_some()),
        );
        if lookup {
            closest.retain(|hash| !attempt.tried.contains(hash));
        }
        let mut ranked = routing::closest(target.as_bytes(), seconds, &closest, 16)
            .map_err(|_| Error::Unreachable)?;
        // A sole return gateway can never be a usable candidate. Do
        // this before deciding whether all alternatives were tried.
        ranked.retain(|hash| Some(*hash) != excluded);
        // A lookup never asks a floodfill twice, as i2pd's and Java's
        // exclusion sets. A publication starts over once all were asked.
        if !lookup
            && (ranked.iter().all(|h| attempt.tried.contains(h)) || attempt.tried.len() >= 15)
        {
            attempt.tried.clear();
        }
        ranked.retain(|hash| !attempt.tried.contains(hash));
        // Recently silent floodfills, and those whose record is over three
        // hours old, go after the others, by distance. Java's lookups and
        // stores rank in the same tiers (FloodfillPeerSelector, StoreJob).
        let at = UnixSeconds(seconds);
        ranked.sort_by_cached_key(|hash| dir.demoted(hash, now) || dir.stale(hash, at));
        if lookup && ranked.is_empty() {
            // Before anything was sent, wait for floodfills to be known.
            // After, wait for a referral still being fetched, else end
            // with what the floodfills said.
            let fetching = attempt
                .referrals
                .iter()
                .any(|&hash| self.resolver.fetching(hash));
            return Err(if fetching || !attempt.answers.sent {
                Error::Unreachable
            } else {
                Error::Open(attempt.answers.cause())
            });
        }
        Ok(ranked)
    }

    pub(super) fn prepare(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
        attempt: &mut Attempt,
    ) -> Result<Outgoing> {
        let now = env.now();
        let target = self.port.owner;
        let built = self.build(pool, dir, env, attempt, target, PARALLEL)?;
        attempt.answers.sent = true;
        let mut packets = built.packets.into_iter().map(|(router, len, packet)| {
            self.counts.directory.queued(len);
            attempt.tried.push(router);
            packet
        });
        let first = packets.next().unwrap();
        self.parallel.extend(packets);
        let attempt = std::mem::replace(attempt, Attempt::new(Out::Lookup(target), now));
        self.counts
            .lease(crate::driver::metrics::LeaseEvent::PublishSent, 1);
        self.events
            .emit(super::lease_event(super::LeaseSet::Published {
                trigger: attempt.trigger,
            }));
        self.published = Some(Publication {
            tokens: built.tokens,
            sent: now,
            until: now + ATTEMPT,
            attempt,
            jitter: Duration::from_millis(u64::from(draw(env) % (VERIFY_JITTER_MS + 1))),
        });
        Ok(first)
    }

    /// Builds up to `want` queries or stores of `attempt`, each to its own
    /// floodfill. Nothing is committed to the transport here.
    fn build(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
        attempt: &mut Attempt,
        target: DestHash,
        want: usize,
    ) -> Result<Built> {
        let now = env.now();
        let wall = seconds(env)?;
        let owner = self.owner();
        if self.outbound.is_empty() || self.inbound.is_empty() {
            return Err(Error::Unreachable);
        }
        let mut queries = Vec::new();
        let mut tokens = Vec::new();
        let mut built = Vec::new();
        let mut failed = Error::Unreachable;
        let mut gateways = self
            .inbound
            .iter()
            .filter_map(|&id| pool.gateway(id, owner, now).ok().map(|back| back.router));
        let gateway = gateways.next().ok_or(Error::Unreachable)?;
        let excluded = gateways.all(|h| h == gateway).then_some(gateway);
        for router in self.candidates(dir, attempt, target, wall, now, excluded)? {
            let Some(key) = self.resolver.key(dir, router, u64::from(wall) * 1000) else {
                continue;
            };
            // Java may dispatch a lookup locally instead of encrypting
            // its reply if the floodfill is also the response gateway.
            let Ok(inbound) = choose(&self.inbound, draw(env), 0, |id| {
                pool.gateway(id, owner, now)
                    .is_ok_and(|back| back.router != router)
            }) else {
                continue;
            };
            let Ok(via) = choose(&self.outbound, draw(env), 0, |id| {
                pool.details(id, owner, false, now).is_ok()
            }) else {
                break;
            };
            let Ok((gateway, _, _)) = pool.details(via, owner, false, now) else {
                break;
            };
            let Ok(back) = pool.gateway(inbound, owner, now) else {
                continue;
            };
            let tunnel = back.tunnel.get().get();
            let expiration = (u64::from(wall) + 60) * 1000;
            let mut ephemeral = Zeroizing::new([0; 32]);
            env.fill(&mut ephemeral[..]);
            let mut pending = None;
            let mut published = None;
            let inner = match &attempt.item {
                Out::Lookup(peer) => {
                    let mut tag = [0; 8];
                    let mut key = Zeroizing::new([0; 32]);
                    env.fill(&mut tag);
                    env.fill(&mut key[..]);
                    let taken = queries.iter().any(|q: &BuiltQuery| q.tag == tag);
                    if taken || self.lookups.contains_key(&tag) {
                        continue;
                    }
                    let reply = lease::LookupReply {
                        gateway: back.router,
                        tunnel,
                        key: *key,
                        tag,
                    };
                    pending = Some((tag, key));
                    lease::lookup(*peer, reply, &attempt.tried, draw(env), expiration)
                }
                Out::Store(_, Some(record)) => {
                    let token = draw(env);
                    if tokens.iter().any(|(t, _)| *t == token) {
                        continue;
                    }
                    let reply = lease::Reply {
                        gateway: back.router,
                        tunnel,
                        token,
                    };
                    published = Some(token);
                    lease::store(record, Some(reply), draw(env), expiration)
                }
                _ => unreachable!(),
            };
            let Ok(inner) = inner.map(Zeroizing::new) else {
                continue;
            };
            let padding = [0; 63];
            let Ok(wire) = lease::wrap(
                &inner,
                &key,
                &ephemeral,
                wall,
                draw(env),
                expiration,
                &padding[..(draw(env) & 63) as usize],
            ) else {
                continue;
            };
            let len = wire.len();
            let Ok(charge) = self.budget.charge(Class::Directory, query_bytes(len)) else {
                failed = Error::Busy;
                break;
            };
            let Ok(wire) = crate::tunnels::Standard::parse(wire.into()) else {
                continue;
            };
            let pending = if let Some((tag, secret)) = pending {
                queries.push(BuiltQuery {
                    tag,
                    secret,
                    inbound,
                    router,
                });
                Pending::Lookup(tag)
            } else {
                let token = published.unwrap();
                tokens.push((token, inbound));
                Pending::Store(token)
            };
            let packet = Outgoing {
                receipt: None,
                pending,
                via,
                owner,
                first: gateway.router,
                delivery: Delivery::Router(router),
                wire,
                _charge: charge,
            };
            built.push((router, len, packet));
            if built.len() == want {
                break;
            }
        }
        if built.is_empty() {
            return Err(failed);
        }
        Ok(Built {
            queries,
            tokens,
            packets: built,
        })
    }
}

/// What a built query of `len` wire bytes holds until it is sent: its wire
/// and the packet carrying it.
const fn query_bytes(len: usize) -> usize {
    len + size_of::<Outgoing>()
}

/// One query a turn built: its reply tag and key, the tunnel its reply
/// comes in on, and the router asked.
struct BuiltQuery {
    tag: [u8; 8],
    secret: Zeroizing<[u8; 32]>,
    inbound: TunnelId,
    router: RouterHash,
}

/// What one turn of a lookup or publication built.
struct Built {
    queries: Vec<BuiltQuery>,
    tokens: Vec<(u32, TunnelId)>,
    packets: Vec<(RouterHash, usize, Outgoing)>,
}

impl Transport {
    /// Ask one floodfill that was not sent the record for it, as Java's
    /// store verification does.
    pub(super) fn verify_next(
        &mut self,
        pool: &Pool,
        dir: &mut Directory,
        env: &mut impl Env,
    ) -> Result<Option<Outgoing>> {
        let now = env.now();
        let Some(verify) = &self.verify else {
            return Ok(None);
        };
        if verify.query.is_some() || verify.at > now {
            return Ok(None);
        }
        if verify.revision != self.port.revision() {
            self.verify = None;
            return Ok(None);
        }
        let wall = seconds(env)?;
        let seconds = u64::from(wall);
        let owner = self.owner();
        let target = self.port.owner;
        let window = (8 + verify.stored.len() + verify.unanswered.len()).min(routing::MAX_RESULTS);
        let mut closest = dir
            .closest(target.as_bytes(), UnixSeconds(seconds), window)
            .map_err(|_| Error::Unreachable)?;
        closest.extend(self.resolver.closest(target, seconds));
        closest.retain(|hash| !verify.stored.contains(hash) && !verify.unanswered.contains(hash));
        let mut ranked = routing::closest(target.as_bytes(), seconds, &closest, 16)
            .map_err(|_| Error::Unreachable)?;
        // As for a lookup, and as Java's choice of the floodfill to verify
        // on: the silent and the stale go last.
        let at = UnixSeconds(seconds);
        ranked.sort_by_cached_key(|hash| dir.demoted(hash, now) || dir.stale(hash, at));
        // With no floodfill outside the stored set there is nothing to
        // learn now; with no path to one, try again shortly.
        let mut wait = VERIFY_EVERY;
        for router in ranked {
            let Some(key) = self.resolver.key(dir, router, seconds * 1000) else {
                continue;
            };
            wait = RETRY;
            let Ok(inbound) = choose(&self.inbound, draw(env), 0, |id| {
                pool.gateway(id, owner, now)
                    .is_ok_and(|back| back.router != router)
            }) else {
                continue;
            };
            let Ok(via) = choose(&self.outbound, draw(env), 0, |id| {
                pool.details(id, owner, false, now).is_ok()
            }) else {
                break;
            };
            let (Ok((gateway, _, _)), Ok(back)) = (
                pool.details(via, owner, false, now),
                pool.gateway(inbound, owner, now),
            ) else {
                break;
            };
            let expiration = (seconds + 60) * 1000;
            let mut tag = [0; 8];
            let mut secret = Zeroizing::new([0; 32]);
            let mut ephemeral = Zeroizing::new([0; 32]);
            env.fill(&mut tag);
            env.fill(&mut secret[..]);
            env.fill(&mut ephemeral[..]);
            let reply = lease::LookupReply {
                gateway: back.router,
                tunnel: back.tunnel.get().get(),
                key: *secret,
                tag,
            };
            let Ok(inner) = lease::lookup(target, reply, &[], draw(env), expiration) else {
                break;
            };
            let inner = Zeroizing::new(inner);
            let padding = [0; 63];
            let Ok(wire) = lease::wrap(
                &inner,
                &key,
                &ephemeral,
                wall,
                draw(env),
                expiration,
                &padding[..(draw(env) & 63) as usize],
            ) else {
                break;
            };
            let len = wire.len();
            let Ok(charge) = self.budget.charge(Class::Directory, query_bytes(len)) else {
                break;
            };
            let Ok(wire) = crate::tunnels::Standard::parse(wire.into()) else {
                break;
            };
            self.counts.directory.queued(len);
            self.verify.as_mut().unwrap().query = Some(VerifyQuery {
                tag,
                key: secret,
                inbound,
                router,
                until: now + ATTEMPT,
            });
            return Ok(Some(Outgoing {
                receipt: None,
                pending: Pending::Verify(tag),
                via,
                owner,
                first: gateway.router,
                delivery: Delivery::Router(router),
                wire,
                _charge: charge,
            }));
        }
        self.verify.as_mut().unwrap().at = now + wait;
        Ok(None)
    }

    /// Only the record that was stored, byte for byte, verifies it. A
    /// referral or any other record sends it again.
    pub(super) fn verify_reply(
        &mut self,
        env: &impl Env,
        id: TunnelId,
        tag: [u8; 8],
        msg: Message<'_>,
        now: u32,
    ) -> Result<()> {
        let verify = self.verify.as_ref().unwrap();
        let query = verify.query.as_ref().unwrap();
        if id != query.inbound || query.until <= env.now() {
            return Err(Error::Unreachable);
        }
        let decoded = lease::open_reply(&msg, &query.key, &tag, now)?;
        let inner =
            Message::parse(Header::Standard, &decoded, 9216).map_err(|_| Error::Unreachable)?;
        if !inner.payload.starts_with(self.port.owner.as_bytes()) {
            return Err(Error::Unreachable);
        }
        let miss = match inner.kind {
            MessageType::DatabaseSearchReply => {
                let n = usize::from(*inner.payload.get(32).ok_or(Error::Unreachable)?);
                if inner.payload.len() != 65 + n * 32
                    || !inner.payload.ends_with(query.router.as_bytes())
                {
                    return Err(Error::Unreachable);
                }
                Some(VerifyMiss::NotFound)
            }
            MessageType::DatabaseStore => {
                let record = inner.payload.get(37..).ok_or(Error::Unreachable)?;
                if inner.payload[33..37] != [0; 4] {
                    return Err(Error::Unreachable);
                }
                let held = inner.payload[32] & 15 == 3 && record == &verify.record[..];
                (!held).then_some(VerifyMiss::Different)
            }
            _ => return Err(Error::Unreachable),
        };
        self.counts
            .directory
            .received(msg.payload.len() + Header::Standard.size());
        if let Some(cause) = miss {
            self.verify_failed(env.now(), cause);
        } else {
            self.counts
                .lease(crate::driver::metrics::LeaseEvent::Verified, 1);
            let verify = self.verify.as_mut().unwrap();
            verify.query = None;
            verify.at = env.now() + VERIFY_EVERY;
            let ms = super::millis(env.now().saturating_duration_since(verify.sent));
            self.events
                .emit(super::lease_event(super::LeaseSet::Verified { ms }));
            self.spend(tag, env.now());
        }
        Ok(())
    }

    /// The floodfill asked did not answer in time: as Java's verification
    /// does, another is asked at once, and after `VERIFY_TRIES` the record
    /// is sent again.
    pub(super) fn verify_lapsed(&mut self, now: Instant) {
        let verify = self.verify.as_mut().unwrap();
        let query = verify.query.take().unwrap();
        self.heard.push((query.router, true));
        verify.unanswered.push(query.router);
        if verify.unanswered.len() < VERIFY_TRIES {
            verify.at = now;
        } else {
            self.verify_failed(now, VerifyMiss::Unanswered);
        }
        self.spend(query.tag, now);
    }

    /// Send the record again at once, to floodfills not yet sent it.
    fn verify_failed(&mut self, now: Instant, cause: VerifyMiss) {
        let Some(verify) = self.verify.take() else {
            return;
        };
        if let Some(query) = &verify.query {
            self.spend(query.tag, now);
        }
        self.counts.verify_failed(cause);
        self.events
            .emit(super::lease_event(super::LeaseSet::VerifyFailed { cause }));
        if verify.revision != self.port.revision() {
            return;
        }
        self.acknowledged = false;
        self.last_publish = Some(now);
        self.ready.push_back(Attempt {
            tried: verify.stored,
            trigger: crate::events::Trigger::VerifyFailed,
            ..Attempt::new(Out::Store(verify.revision, Some(verify.record)), now)
        });
    }
}
