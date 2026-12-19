// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Parallel netDb requests for one address. Each floodfill receives
//! fresh reply credentials. One verified answer completes the batch.

use super::*;
use weaver_i2p_proto::routing;

impl Transport {
    pub(super) fn take_batch(&mut self, target: DestHash) -> Batch {
        let batch = self.batches.remove(&target).unwrap();
        self.lookup_deadlines.remove(&(batch.until, target));
        for tag in batch.tags.iter().chain(&batch.lapsed) {
            self.lookups.remove(tag);
        }
        batch
    }

    /// Ends a round and returns its attempt, and how many of the round's
    /// queries went unanswered. Every query still unanswered goes with the
    /// attempt, to be answerable again once the next round is out.
    pub(super) fn end_round(&mut self, target: DestHash) -> (Attempt, usize) {
        let batch = self.batches.remove(&target).unwrap();
        self.lookup_deadlines.remove(&(batch.until, target));
        let mut attempt = batch.attempt;
        for tag in batch.tags.iter().chain(&batch.lapsed) {
            if let Some(query) = self.lookups.remove(tag) {
                attempt.lapsed.push((*tag, query));
            }
        }
        (attempt, batch.tags.len())
    }

    pub(super) fn outstanding(&self, pending: &Pending, now: Instant) -> bool {
        match pending {
            Pending::Stream(until) => *until > now,
            Pending::Probe(hash, serial) => self.resolver.outstanding(*hash, *serial, now),
            Pending::Lookup(tag) => self
                .lookups
                .get(tag)
                .is_some_and(|q| self.batches[&q.target].until > now),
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
                self.resolver.complete(
                    hash,
                    serial,
                    checked,
                    self.route.generation,
                    now,
                    u64::from(seconds(env)?) * 1000,
                );
            }
            Completion::Lease(tag, serial, result) => {
                let Some(q) = self.lookups.get(&tag) else {
                    return Ok(());
                };
                let target = q.target;
                if serial != q.serial || self.batches[&target].until <= now {
                    return Ok(());
                }
                match result {
                    Ok((permit, record)) => {
                        self.counts
                            .lease(crate::driver::metrics::LeaseEvent::Found, 1);
                        self.take_batch(target);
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
    /// holds, so the lookup asks no further round. One that failed
    /// verification may be a single floodfill's, so the lookup goes on.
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

    pub(super) fn negative(&mut self, tag: [u8; 8], hints: &[RouterHash], now: Instant) {
        let query = self.lookups.remove(&tag).unwrap();
        let batch = self.batches.get_mut(&query.target).unwrap();
        // An earlier round's answer counts toward the cause only. The
        // round out now still waits for its own floodfills.
        if batch.lapsed.contains(&tag) {
            batch.lapsed.retain(|t| *t != tag);
            return;
        }
        batch.tags.retain(|t| *t != tag);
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
        if batch.tags.is_empty() {
            let (attempt, _) = self.end_round(query.target);
            // A refused record ends the lookup without another round.
            let at = if attempt.answers.refused.is_some() {
                now
            } else {
                now + RETRY
            };
            self.retries.push_back((at, attempt));
        }
    }

    fn candidates(
        &mut self,
        dir: &mut Directory,
        attempt: &mut Attempt,
        target: DestHash,
        wall: u32,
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
        let wall = seconds(env)?;
        let owner = self.owner();
        if self.outbound.is_empty() || self.inbound.is_empty() {
            return Err(Error::Unreachable);
        }
        let target = match &attempt.item {
            Out::Lookup(peer) => *peer,
            _ => self.port.owner,
        };
        let reserve = if matches!(attempt.item, Out::Lookup(_)) {
            if self.batches.len() >= PENDING || self.batches.contains_key(&target) {
                return Err(Error::Busy);
            }
            Some(
                self.budget
                    .charge(Class::Directory, 2048)
                    .map_err(|_| Error::Busy)?,
            )
        } else {
            None
        };
        // Nothing is committed to the transport until every packet of the
        // batch is built: a failure leaves no tag without its batch.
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
        for router in self.candidates(dir, attempt, target, wall, excluded)? {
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
            let Ok(charge) = self.budget.charge(Class::Directory, 16384) else {
                failed = Error::Busy;
                break;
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
                    let taken = queries.iter().any(|q: &(_, _, _, _)| q.0 == tag)
                        || attempt.lapsed.iter().any(|(t, _)| *t == tag);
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
            let Ok(wire) = crate::tunnels::Standard::parse(wire.into()) else {
                continue;
            };
            let pending = if let Some((tag, secret)) = pending {
                queries.push((tag, secret, inbound, router));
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
            if built.len() == PARALLEL {
                break;
            }
        }
        if built.is_empty() {
            return Err(failed);
        }
        let mut tags = Vec::with_capacity(queries.len());
        for (tag, secret, inbound, router) in queries {
            self.serial = self.serial.wrapping_add(1);
            self.lookups.insert(
                tag,
                Query {
                    key: Some(secret),
                    inbound,
                    target,
                    router,
                    serial: self.serial,
                },
            );
            tags.push(tag);
        }
        attempt.answers.sent = true;
        let mut packets = built.into_iter().map(|(router, len, packet)| {
            self.counts.directory.queued(len);
            attempt.tried.push(router);
            packet
        });
        let first = packets.next().unwrap();
        self.parallel.extend(packets);
        attempt.tries = attempt.tries.saturating_add(1);
        let mut attempt = std::mem::replace(attempt, Attempt::new(Out::Lookup(target), now));
        let until = now + ATTEMPT;
        if let Some(charge) = reserve {
            let mut lapsed = Vec::with_capacity(attempt.lapsed.len());
            for (tag, query) in attempt.lapsed.drain(..) {
                self.lookups.insert(tag, query);
                lapsed.push(tag);
            }
            self.counts
                .lease(crate::driver::metrics::LeaseEvent::QuerySent, tags.len());
            let until = until.min(attempt.until);
            self.lookup_deadlines.insert((until, target));
            self.batches.insert(
                target,
                Batch {
                    tags,
                    lapsed,
                    until,
                    attempt,
                    _charge: charge,
                },
            );
        } else {
            self.counts
                .lease(crate::driver::metrics::LeaseEvent::PublishSent, 1);
            self.events
                .emit(super::lease_event(super::LeaseSet::Published {
                    trigger: attempt.trigger,
                }));
            self.published = Some(Publication {
                tokens,
                sent: now,
                until,
                attempt,
                jitter: Duration::from_millis(u64::from(draw(env) % (VERIFY_JITTER_MS + 1))),
            });
        }
        Ok(first)
    }
}

impl Transport {
    /// Ask one floodfill that was not sent the record for it, as i2pd's
    /// and Java's store verification do.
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
        let window = (8 + verify.stored.len()).min(routing::MAX_RESULTS);
        let mut closest = dir
            .closest(target.as_bytes(), UnixSeconds(seconds), window)
            .map_err(|_| Error::Unreachable)?;
        closest.extend(self.resolver.closest(target, seconds));
        closest.retain(|hash| !verify.stored.contains(hash));
        let ranked = routing::closest(target.as_bytes(), seconds, &closest, 16)
            .map_err(|_| Error::Unreachable)?;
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
            let Ok(charge) = self.budget.charge(Class::Directory, 16384) else {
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
    /// referral, any other record or no answer sends it again.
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
        let held = match inner.kind {
            MessageType::DatabaseSearchReply => {
                let n = usize::from(*inner.payload.get(32).ok_or(Error::Unreachable)?);
                if inner.payload.len() != 65 + n * 32
                    || !inner.payload.ends_with(query.router.as_bytes())
                {
                    return Err(Error::Unreachable);
                }
                false
            }
            MessageType::DatabaseStore => {
                let record = inner.payload.get(37..).ok_or(Error::Unreachable)?;
                if inner.payload[33..37] != [0; 4] {
                    return Err(Error::Unreachable);
                }
                inner.payload[32] & 15 == 3 && record == &verify.record[..]
            }
            _ => return Err(Error::Unreachable),
        };
        self.counts
            .directory
            .received(msg.payload.len() + Header::Standard.size());
        if held {
            self.counts
                .lease(crate::driver::metrics::LeaseEvent::Verified, 1);
            let verify = self.verify.as_mut().unwrap();
            let ms = super::millis(env.now().saturating_duration_since(verify.sent));
            self.events
                .emit(super::lease_event(super::LeaseSet::Verified { ms }));
            verify.query = None;
            verify.at = env.now() + VERIFY_EVERY;
        } else {
            self.verify_failed(env.now());
        }
        Ok(())
    }

    /// Send the record again at once, to floodfills not yet sent it.
    pub(super) fn verify_failed(&mut self, now: Instant) {
        let Some(verify) = self.verify.take() else {
            return;
        };
        self.counts
            .lease(crate::driver::metrics::LeaseEvent::VerifyFailed, 1);
        self.events
            .emit(super::lease_event(super::LeaseSet::VerifyFailed));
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
