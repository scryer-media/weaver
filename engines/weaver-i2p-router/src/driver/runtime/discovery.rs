// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Directory exploration, bootstrap, and route-scoped link selection.
use super::*;
use crate::directory::Transport as Kind;

impl StateLoop {
    pub(super) fn connected(&mut self, peer: RouterHash, env: &impl Env) {
        let now = env.now();
        // A link is not a tunnel. Only build results shape hop history.
        self.links.connecting.remove(&peer);
        self.links.attempts.remove(&peer);
        self.owners.connected(peer, now);
    }
    pub(super) fn want(&mut self, peer: RouterHash) {
        if self.wanted.len() < 64
            && !self.wanted.contains(&peer)
            && !self.lookups.contains_key(&peer)
        {
            self.wanted.push_back(peer)
        }
    }
    // A compatible record can still point at an offline router. Allow
    // three normal exploration intervals without a verified reply before
    // falling back to the accepted sources. Idle time never counts.
    pub(super) fn directory_stalled(&mut self, now: Instant) -> bool {
        if self.idle.is_some() {
            self.unanswered_since = None;
            return false;
        }
        let since = *self.unanswered_since.get_or_insert(now);
        now.saturating_duration_since(since) >= Duration::from_secs(3 * 45)
    }

    pub(super) fn explore(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        dial: &mut Vec<RouterHash>,
    ) -> Result<()> {
        let now = env.now();
        if self.explore > now {
            return Ok(());
        }
        let ms = tcp::wall(env)?;
        self.lookups.retain(|_, (request, expires)| {
            if *expires > now {
                return true;
            }
            let _ = a.directory.cancel_lookup(request);
            false
        });
        // A sparse directory is urgent only while serving demand. Keep
        // idle exploration on the normal cadence even below the target.
        let urgent = self.idle.is_none() && (a.current() < MIN_KNOWN || !self.wanted.is_empty());
        self.explore = now + Duration::from_secs(if urgent { 3 } else { 45 });
        if self.lookups.len() >= 16 || a.known() == 0 {
            return Ok(());
        }
        // A wanted router is looked up by its hash; otherwise a random key
        // is explored.
        let wanted = self.wanted.pop_front();
        let target = wanted.unwrap_or_else(|| {
            let mut hash = [0; 32];
            env.fill(&mut hash);
            RouterHash::new(hash)
        });
        let local = a.hash();
        let peers = a
            .directory
            .exploration_peers(target.as_bytes(), UnixSeconds(ms / 1000), 8, |hash| {
                self.links.ports.contains_key(hash)
            })
            .unwrap_or_default();
        for hash in peers {
            if self.links.banned(hash, now) {
                continue;
            }
            let Some(mut port) = self.links.ports.get(&hash).cloned() else {
                dial.push(hash);
                continue;
            };
            let peer = lookup::Peer {
                hash,
                generation: a.generation,
            };
            let id = random(env);
            let count = &a.tcp.shared.metrics.direct_directory;
            let enqueue = |wire: Vec<u8>| {
                let n = wire.len();
                port.enqueue(env, wire).map_err(|_| {
                    count.discarded(n);
                    directory::Error::Full
                })?;
                count.queued(n);
                Ok(())
            };
            let queued = if wanted.is_some() {
                a.directory.queue_on(peer, local, target, id, ms, enqueue)
            } else {
                a.directory.explore_on(peer, local, target, id, ms, enqueue)
            };
            if let Ok(request) = queued {
                self.lookups
                    .insert(target, (request, now + Duration::from_secs(20)));
                return Ok(());
            }
        }
        if wanted.is_some() {
            self.want(target);
        }
        Ok(())
    }
    pub(super) fn seed(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        now_ms: u64,
        signers: &Arc<Vec<Signer>>,
    ) {
        self.seeding = true;
        let sources = bootstrap::shuffled(a.owner.port.sources(), env);
        let fetch = a.fetch_seed(now_ms, signers.clone(), sources);
        self.links
            .jobs
            .push(Box::pin(async move { Event::Seed(fetch.await) }))
    }

    pub(super) fn dial<E: Env + Sync + Clone>(
        &mut self,
        a: &Active<'_>,
        env: &mut E,
        hubs: &mut [Option<network::Network>; 2],
        wanted: Vec<RouterHash>,
    ) {
        let now = env.now();
        self.links
            .connecting
            .retain(|_, dial| now.saturating_duration_since(dial.since) < Duration::from_secs(35));
        let caps = a.caps.borrow().clone();
        let udp = hubs.iter().any(Option::is_some);
        // A fallback not started at the cap waits for the next pass. Every
        // entry is a dial that ended, dials are capped, and the list is
        // drained before any new first dial starts.
        let mut fallback = std::mem::take(&mut self.links.fallback).into_iter();
        let mut wanted = wanted.into_iter();
        'peers: loop {
            if self.links.connecting.len() >= 12 {
                self.links.fallback.extend(fallback);
                break;
            }
            let (peer, next) = match fallback.next() {
                Some((peer, transport)) => (peer, Some(transport)),
                None => match wanted.next() {
                    Some(peer) => (peer, None),
                    None => break,
                },
            };
            if peer == a.hash()
                || self.links.ports.contains_key(&peer)
                || self.links.banned(peer, now)
                || self.links.connecting.contains_key(&peer)
            {
                continue;
            }
            let Some(ri) = a.directory.get(&peer) else {
                self.want(peer);
                continue;
            };
            // A router reachable on both transports is dialled first on the
            // one that last worked, else on either at random, so first dials
            // spread over both. A failed first dial moves to the other.
            let (first, last) = match next {
                Some(transport) => (transport, true),
                None if !udp => (Kind::Ntcp2, true),
                None if !crate::tcp::record::dialable(ri, &caps) => (Kind::Ssu2, false),
                None => (
                    a.directory.worked(&peer).unwrap_or_else(|| {
                        let mut draw = [0];
                        env.fill(&mut draw);
                        if draw[0] & 1 == 0 {
                            Kind::Ntcp2
                        } else {
                            Kind::Ssu2
                        }
                    }),
                    false,
                ),
            };
            self.links.connecting.insert(
                peer,
                links::Dial {
                    since: now,
                    last,
                    fallback: next.is_some(),
                },
            );
            if first == Kind::Ssu2 {
                for net in hubs.iter_mut().flatten() {
                    if let Ok(id) = net.hub.start_connect(env, ri, None) {
                        self.links.pending.insert((net.hub.family(), id), peer);
                        continue 'peers;
                    }
                    if net.introduce(a, env, ri, self) {
                        continue 'peers;
                    }
                }
                a.tcp
                    .shared
                    .metrics
                    .dialed(Kind::Ssu2, next.is_some(), false);
                if last {
                    self.links.connecting.remove(&peer);
                    self.links.failed(&a.owner.budget, peer, now);
                    continue;
                }
                // SSU2 could not start, so NTCP2 is this router's last try.
                self.links.connecting.insert(
                    peer,
                    links::Dial {
                        since: now,
                        last: true,
                        fallback: true,
                    },
                );
            }
            let tcp = a.tcp.clone();
            let record = ri.for_dial();
            let entropy = Entropy::draw(env);
            let clock = env.clone();
            self.links.jobs.push(Box::pin(async move {
                Event::Open(
                    Some(peer),
                    Box::new(tcp.connect_verified(&clock, &record, entropy).await),
                )
            }));
        }
    }
}
