// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Directory exploration, bootstrap, and route-scoped link selection.
use super::*;

impl StateLoop {
    pub(super) fn connected(
        &mut self,
        a: &mut Active<'_>,
        peer: RouterHash,
        env: &impl Env,
    ) -> Result<()> {
        let now = env.now();
        if let Some(start) = self.links.connecting.remove(&peer) {
            let rtt = now
                .saturating_duration_since(start)
                .as_millis()
                .min(u32::MAX as u128);
            a.run.observe(
                &a.directory,
                peer,
                UnixSeconds(tcp::wall(env)? / 1000),
                Some(rtt as u32),
            )?;
        }
        self.links.attempts.remove(&peer);
        self.owners.connected(peer, now);
        Ok(())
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
        let urgent = self.idle.is_none() && (a.known() < MIN_KNOWN || !self.wanted.is_empty());
        self.explore = now + Duration::from_secs(if urgent { 3 } else { 45 });
        if self.lookups.len() >= 16 || a.known() == 0 {
            return Ok(());
        }
        let target = self.wanted.pop_front().unwrap_or_else(|| {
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
            if let Ok(request) =
                a.directory
                    .queue_on(peer, local, target, random(env), ms, |wire| {
                        let n = wire.len();
                        let count = &a.tcp.shared.metrics.direct_directory;
                        port.enqueue(env, wire).map_err(|_| {
                            count.discarded(n);
                            directory::Error::Full
                        })?;
                        count.queued(n);
                        Ok(())
                    })
            {
                self.lookups
                    .insert(target, (request, now + Duration::from_secs(20)));
                return Ok(());
            }
        }
        self.want(target);
        Ok(())
    }
    pub(super) fn seed(&mut self, a: &mut Active<'_>, now_ms: u64, signers: &Arc<Vec<Signer>>) {
        self.seeding = true;
        let fetch = a.fetch_seed(now_ms, signers.clone());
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
            .retain(|_, t| now.saturating_duration_since(*t) < Duration::from_secs(35));
        let fallback = std::mem::take(&mut self.links.fallback);
        'peers: for (peer, tcp_only) in fallback
            .into_iter()
            .map(|p| (p, true))
            .chain(wanted.into_iter().map(|p| (p, false)))
        {
            if self.links.connecting.len() >= 12 {
                break;
            }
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
            self.links.connecting.insert(peer, now);
            if !tcp_only {
                for net in hubs.iter_mut().flatten() {
                    if let Ok(id) = net.hub.start_connect(env, ri, None) {
                        self.links.pending.insert((net.hub.family(), id), peer);
                        continue 'peers;
                    }
                    if net.introduce(a, env, ri, self) {
                        continue 'peers;
                    }
                }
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
