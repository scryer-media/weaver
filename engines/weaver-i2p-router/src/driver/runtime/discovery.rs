// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Directory exploration, bootstrap, and route-scoped link selection.
use super::*;
use crate::directory::Transport as Kind;
use weaver_i2p_proto::routing::MAX_RESULTS;

// i2pd's floor for a usable directory: NETDB_MIN_ROUTERS and
// NETDB_MIN_FLOODFILLS. Below either, exploration runs every URGENT.
pub(super) const MIN_ROUTERS: usize = 90;
const MIN_FLOODFILLS: usize = 5;
const URGENT: Duration = Duration::from_secs(3);
const MAX_ROUND: usize = 9;
const LOOKUPS: usize = 16;
// One full round of answers waits to be fetched; more are dropped.
pub(super) const WANTED: usize = MAX_ROUND * MAX_RESULTS;

// The directory is stalled after this many direct lookups in a row end
// without an answer, the first at least `STALL_AFTER` ago: three normal
// exploration intervals of a sparse directory.
const STALL_MISSES: u32 = 3;
const STALL_AFTER: Duration = Duration::from_secs(3 * 45);

/// How long a router lookup waits for its answer.
pub(super) const LOOKUP_WAIT: Duration = Duration::from_secs(20);

/// How long an exploratory target waits for one of its nearest floodfills
/// to link before it goes to the nearest linked one: the handshake bound
/// of either transport (`tcp/handshake.rs` HANDSHAKE, SSU2's establish
/// TIMEOUT). i2pd queues the request on its dial, which ends within 10 s
/// on NTCP2 and 5 s on SSU2 (NTCP2.h:40, SSU2Session.h:30).
pub(super) const DIALLED: Duration = Duration::from_secs(15);

/// A lookup that ended at `now`; it was sent `LOOKUP_WAIT` before
/// `expires`.
pub(super) fn lookup_ended(
    kind: crate::events::LookupKind,
    expires: Instant,
    now: Instant,
    result: crate::events::Lookup,
) -> crate::events::Event {
    let sent = expires.checked_sub(LOOKUP_WAIT).unwrap_or(now);
    let ms = now.saturating_duration_since(sent).as_millis();
    crate::events::Event::NetDb(crate::events::NetDb::LookupEnded {
        kind,
        ms: u32::try_from(ms).unwrap_or(u32::MAX),
        result,
    })
}

/// Exploratory lookups per round: 800 / known routers, 1 to 9, as i2pd.
pub(super) fn rounds(known: usize) -> usize {
    (800 / known.max(1)).clamp(1, MAX_ROUND)
}

/// The time to the next round, as i2pd: 27 to 54 s below 2,500 known
/// routers, else 55 to 224 s.
pub(super) fn interval(known: usize, draw: u32) -> Duration {
    let draw = u64::from(draw);
    Duration::from_secs(if known < 2500 {
        (55 + draw % 55) / 2
    } else {
        55 + draw % 170
    })
}

impl StateLoop {
    pub(super) fn connected(&mut self, peer: RouterHash, env: &impl Env) {
        let now = env.now();
        // A link is not a tunnel. Only build results shape hop history.
        self.links.connecting.remove(&peer);
        self.links.attempts.remove(&peer);
        self.owners.connected(peer, now);
        self.relinked = !self.exploring.is_empty();
    }
    pub(super) fn want(&mut self, peer: RouterHash) {
        if self.wanted.len() < WANTED
            && !self.wanted.contains(&peer)
            && !self.lookups.contains_key(&peer)
        {
            self.wanted.push_back(peer)
        }
    }
    // A compatible record can still point at an offline router. The
    // accepted sources are asked again only once lookups that were asked
    // went unanswered, so a schedule that asks nothing for a while is no
    // stall. Idle time never counts.
    pub(super) fn directory_stalled(&mut self, now: Instant) -> bool {
        if self.idle.is_some() {
            self.unanswered = None;
            return false;
        }
        self.unanswered.is_some_and(|(since, misses)| {
            misses >= STALL_MISSES && now.saturating_duration_since(since) >= STALL_AFTER
        })
    }

    pub(super) fn answered(&mut self) {
        self.unanswered = None;
    }

    // `n` direct lookups ended without a usable answer, or found no linked
    // floodfill to ask.
    pub(super) fn missed(&mut self, now: Instant, n: u32) {
        if self.idle.is_some() || n == 0 {
            return;
        }
        let (_, misses) = self.unanswered.get_or_insert((now, 0));
        *misses = misses.saturating_add(n);
    }

    /// Exploration and referral fetches. A round of exploratory lookups
    /// runs on i2pd's schedule; the routers they name are fetched one at
    /// a time on a short timer while serving demand, else one per round.
    pub(super) fn explore(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        dial: &mut Vec<RouterHash>,
    ) -> Result<()> {
        let now = env.now();
        let round = self.explore <= now;
        let fetch =
            !self.wanted.is_empty() && (round || (self.idle.is_none() && self.fetch <= now));
        // A held exploratory target is asked again when a link comes up,
        // and at its bound.
        let held = self.relinked || self.exploring.iter().any(|&(_, by)| by <= now);
        if !round && !fetch && !held {
            return Ok(());
        }
        let ms = tcp::wall(env)?;
        let mut timed_out = 0;
        self.lookups.retain(|_, (request, expires, kind)| {
            if *expires > now {
                return true;
            }
            let _ = a.directory.cancel_lookup(request);
            env.emit(&lookup_ended(
                *kind,
                *expires,
                now,
                crate::events::Lookup::TimedOut,
            ));
            timed_out += 1;
            false
        });
        self.missed(now, timed_out);
        let known = a.known();
        if held {
            self.relinked = false;
            for (target, by) in std::mem::take(&mut self.exploring) {
                if self.lookups.len() < LOOKUPS && known != 0 {
                    self.explore_to(a, env, dial, target, by, ms);
                }
            }
        }
        if round {
            // A sparse directory is urgent only while serving demand. Keep
            // idle exploration on the normal cadence even below the target.
            let urgent = self.idle.is_none()
                && (a.current() < MIN_ROUTERS || a.directory.current_floodfills() < MIN_FLOODFILLS);
            self.explore = now
                + if urgent {
                    URGENT
                } else {
                    interval(known, random(env))
                };
            // A held target is one of the round's lookups.
            for _ in self.exploring.len()..rounds(known) {
                if self.lookups.len() >= LOOKUPS || known == 0 {
                    break;
                }
                let mut hash = [0; 32];
                env.fill(&mut hash);
                self.explore_to(a, env, dial, RouterHash::new(hash), now + DIALLED, ms);
            }
        }
        if fetch {
            self.fetch = now + Duration::from_millis(360 + u64::from(random(env) % 540));
            if self.lookups.len() < LOOKUPS && known != 0 {
                let target = self.wanted.pop_front().expect("wanted");
                if !self.ask(a, env, dial, target, false, ms) {
                    // No floodfill is linked yet: the dials just queued
                    // need time, so wait as long as an urgent round.
                    self.fetch = now + URGENT;
                    self.want(target);
                }
            }
        }
        Ok(())
    }

    // One exploratory lookup of `target` from one of its nearest
    // floodfills. While they are dialled the target is held, and once `by`
    // passes it goes to the nearest linked floodfill instead.
    fn explore_to(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        dial: &mut Vec<RouterHash>,
        target: RouterHash,
        by: Instant,
        ms: u64,
    ) {
        if self.ask(a, env, dial, target, true, ms) {
            return;
        }
        let now = env.now();
        if by > now {
            self.exploring.push((target, by));
            return;
        }
        let links = &self.links;
        let nearest =
            a.directory
                .nearest_linked(target.as_bytes(), UnixSeconds(ms / 1000), |hash| {
                    links.ports.contains_key(hash) && !links.banned(*hash, now)
                });
        if !nearest.is_some_and(|hash| self.send(a, env, hash, target, true, ms)) {
            self.missed(now, 1);
        }
    }

    // One lookup of `target` from the nearest linked floodfill. The
    // unlinked ones are dialled for a later lookup.
    fn ask(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        dial: &mut Vec<RouterHash>,
        target: RouterHash,
        explore: bool,
        ms: u64,
    ) -> bool {
        let now = env.now();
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
            if !self.links.ports.contains_key(&hash) {
                dial.push(hash);
                continue;
            }
            if self.send(a, env, hash, target, explore, ms) {
                return true;
            }
        }
        false
    }

    // One lookup of `target` from linked floodfill `hash`.
    fn send(
        &mut self,
        a: &mut Active<'_>,
        env: &mut impl Env,
        hash: RouterHash,
        target: RouterHash,
        explore: bool,
        ms: u64,
    ) -> bool {
        let now = env.now();
        let local = a.hash();
        let Some(mut port) = self.links.ports.get(&hash).cloned() else {
            return false;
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
        let queued = if explore {
            a.directory.explore_on(peer, local, target, id, ms, enqueue)
        } else {
            a.directory.queue_on(peer, local, target, id, ms, enqueue)
        };
        let Ok(request) = queued else {
            return false;
        };
        let kind = if explore {
            crate::events::LookupKind::Exploratory
        } else {
            crate::events::LookupKind::Router
        };
        self.lookups
            .insert(target, (request, now + LOOKUP_WAIT, kind));
        env.emit(&crate::events::Event::NetDb(
            crate::events::NetDb::LookupSent { kind },
        ));
        true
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
            let dial = links::Dial {
                since: now,
                last,
                fallback: next.is_some(),
            };
            self.links.dialing(peer, dial, first, env);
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
                dial.ended(
                    Kind::Ssu2,
                    crate::events::Dial::Failed(crate::events::LinkError::Unstarted),
                    env,
                );
                if last {
                    self.links.connecting.remove(&peer);
                    self.links.failed(&a.owner.budget, peer, now);
                    continue;
                }
                // SSU2 could not start, so NTCP2 is this router's last try.
                self.links.dialing(
                    peer,
                    links::Dial {
                        since: now,
                        last: true,
                        fallback: true,
                    },
                    Kind::Ntcp2,
                    env,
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
