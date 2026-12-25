// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

impl Link {
    pub(crate) fn version(&self) -> u8 {
        self.endpoint.target.version
    }
}

impl Hub {
    /// The Retry token this router sends `addr` now, for a request whose
    /// connection IDs, as this router reads them, are `ids`.
    pub(in super::super::super) fn retry_token(
        &mut self,
        env: &mut impl Env,
        addr: SocketAddr,
        ids: Ids,
    ) -> u64 {
        let now = env.now();
        self.core.admission.minter.rotate(env, now);
        self.core.admission.minter.mint(addr, ids, now).unwrap()
    }

    /// Runs the upkeep each turn of `next` begins with.
    pub(in super::super::super) fn upkeep_now(&mut self, env: &impl Env) {
        self.upkeep(env, env.now());
    }

    /// What the hub's tables and queues are charged.
    pub(in super::super::super) fn storage(&self) -> usize {
        self.storage.bytes()
    }

    /// Whether no new handshake begins for want of Control bytes.
    pub(in super::super::super) fn short(&self) -> bool {
        self.core.short
    }

    /// Keeps the pending ids below `len` of `made`, as when the rest of
    /// `made` flights ended.
    pub(in super::super::super) fn pend(&mut self, made: u64, len: u64) {
        let addr = SocketAddr::from(([10, 0, 0, 1], 1));
        for id in 0..made {
            self.core.pending.insert(id, addr);
            self.core.rooms.pending.grown(&self.core.pending);
        }
        for id in len..made {
            self.core.pending.remove(&id);
        }
    }

    /// Counts one Retry towards `ip`'s prefix, as a spoofed source would.
    pub(in super::super::super) fn track_prefix(&mut self, ip: IpAddr, now: Instant) {
        self.core.admission.prefixes.allow(ip, now);
    }

    /// Handles one datagram from `from` as the socket would.
    pub(in super::super::super) fn receive_one(
        &mut self,
        env: &mut impl Env,
        from: SocketAddr,
        wire: Bytes,
    ) -> Result<()> {
        self.process(env, from, wire)
    }

    /// Datagrams waiting to be sent.
    pub(in super::super::super) fn outgoing(&self) -> usize {
        self.core.out.len()
    }

    /// The New Token this router last issued to `addr`.
    pub(in super::super::super) fn session_token(&self, addr: SocketAddr) -> Option<u64> {
        self.core.admission.sessions.get(addr)
    }

    /// Whether one datagram from `from` began key agreement. The flight
    /// it began is dropped, so the next datagram from `from` is new.
    pub(in super::super::super) fn admits(
        &mut self,
        env: &mut impl Env,
        from: SocketAddr,
        wire: Bytes,
    ) -> bool {
        let _ = self.process(env, from, wire);
        let admitted = self.jobs.remove(&from).is_some();
        self.core.take(from);
        admitted
    }

    /// Receives one batch through the gates `next` uses and handles the
    /// handshake input they admitted, without polling any job.
    pub(in super::super::super) async fn receive_gated(&mut self, env: &mut impl Env) {
        let Ready::Received(count) = self.socket.drive(env, &[], true).await.unwrap() else {
            unreachable!("only reading");
        };
        let (core, inbox, target) = (&mut self.core, &mut self.inbox, &self.local.target);
        self.socket.deliver(count, env.now(), |addr, wire, gates| {
            admit(core, inbox, target, env, addr, wire, gates)
        });
        while let Some((from, wire)) = self.inbox.pop_front() {
            let _ = self.process(env, from, wire);
        }
    }

    /// The meters of handshake input before and after a source proved
    /// its address, for this socket's family.
    pub(in super::super::super) fn lanes(&self) -> (&tcp::Meter, &tcp::Meter) {
        let family = usize::from(self.core.limit.family == Family::V6);
        (
            &self.core.shared.udp_handshake[family],
            &self.core.shared.udp_token[family],
        )
    }

    /// Whether a datagram from `from` began key agreement.
    pub(in super::super::super) fn agreeing(&self, from: SocketAddr) -> bool {
        self.jobs.contains_key(&from)
    }

    /// Stop after admission, before polling the verification job.
    pub(in super::super::super) async fn admit_one(
        &mut self,
        env: &mut impl Env,
        source: SocketAddr,
    ) {
        let mut packet = None;
        self.socket
            .receive(env, |addr, wire, _| {
                assert_eq!(addr, source);
                assert!(packet.replace(Bytes::copy_from_slice(wire)).is_none());
                Some(Gate::Handshake)
            })
            .await
            .unwrap();
        self.process(env, source, packet.unwrap()).unwrap();
        assert!(self.jobs.contains_key(&source));
    }

    pub(in super::super::super) fn grants(&self) -> usize {
        self.core.admission.grants()
    }
    /// Moves due output into the queue and lists, per queued datagram,
    /// its address and the link it names.
    pub(in super::super::super) fn queued(
        &mut self,
        env: &mut impl Env,
    ) -> Vec<(SocketAddr, Option<u64>)> {
        self.core.drain(env).unwrap();
        self.core.out.iter().map(|d| (d.to, d.link)).collect()
    }
    /// New Tokens this router holds for its next sessions.
    pub(in super::super::super) fn held(&self) -> usize {
        self.core.held.len()
    }

    /// The bytes this route dropped, as its metrics count them.
    pub(in super::super::super) fn discarded_bytes(&self) -> u64 {
        self.core.shared.metrics.discarded()
    }

    /// Writes everything due, an introduced dial's first datagram with it.
    pub(crate) async fn flush(&mut self, env: &mut impl Env) -> Result<()> {
        self.check_route()?;
        loop {
            self.core.drain(env)?;
            self.jobs
                .retain(|addr, _| self.core.flights.contains_key(addr));
            if self.core.out.is_empty() {
                // An introduced dial's first datagram is produced by a
                // worker. An explicit flush includes that write, but never
                // waits for an inbound handshake or for a peer response.
                if let Some(deadline) = self
                    .core
                    .flights
                    .values()
                    .filter(|f| f.charge.1.inbound.is_none() && f.wire.is_empty())
                    .map(|f| f.deadline)
                    .min()
                {
                    tokio::select! {
                        (addr,result)=establish::completion(&mut self.jobs)=>self.complete(env,addr,result)?,
                        _=tokio::time::sleep(deadline.saturating_duration_since(env.now()))=>{}
                    }
                    continue;
                }
                return Ok(());
            }
            let batch: Vec<_> = self
                .core
                .out
                .iter()
                .take(BATCH)
                .map(Datagram::outgoing)
                .collect();
            let n = self.socket.send(env, &batch).await?;
            self.lower_oversized();
            self.core.out.drain(..n);
        }
    }
}

#[test]
fn rotating_challenge_shares_admit_a_late_network_under_sustained_pressure() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(7);
    let start = env.now();
    let mut admission = Admission::default();
    let sender = |network| SocketAddr::from(([192, 0, network, 1], 14000));
    let mut admitted = 0;
    for epoch in 0..128 {
        let now = start + Duration::from_secs(epoch);
        for network in 1..=16 {
            admission.challenge(&mut env, sender(network), now);
        }
        if admission.challenge(&mut env, sender(17), now) {
            admitted += 1;
        }
        assert!((15..=PER_SECOND).contains(&admission.challenges.0.len()));
        assert!(!admission.challenge(&mut env, sender(1), now));
    }
    assert!(admitted > 0 && admitted < 128);
}

#[test]
fn challenge_shares_group_prefixes_until_the_window_expires() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(3);
    let start = env.now();
    for family in [Family::V4, Family::V6] {
        let source = |host: u8| match family {
            Family::V4 => SocketAddr::from(([192, 0, 2, host], 14000)),
            Family::V6 => {
                SocketAddr::from(([0x2001, 0xdb8, 1, 2, 3, 0, 0, u16::from(host)], 14000))
            }
        };
        let mut a = Admission::default();
        for host in 1..=15 {
            assert!(a.challenge(&mut env, source(host), start));
        }
        assert!(!a.challenge(&mut env, source(16), start + Duration::from_millis(999)));
        assert!(a.challenge(&mut env, source(16), start + SECOND));
    }
}

#[test]
fn sustained_admission_never_evicts_a_live_replay_key_or_fills_the_cache() {
    let start = crate::sim::Simulation::new(std::time::UNIX_EPOCH)
        .env(1)
        .now();
    let source = |i: usize| SocketAddr::from(([192, 0, 2, 1 + i as u8], 14000));
    let key = |i: usize| {
        let mut x = [0; 32];
        x[..4].copy_from_slice(&(i as u32).to_be_bytes());
        x
    };
    let mut a = Admission::default();
    for second in 0..2 * REPLAY_SECONDS {
        let now = start + Duration::from_secs(second as u64);
        for i in 0..PER_SECOND {
            a.remember(source(i), key(second * PER_SECOND + i), now)
                .unwrap();
        }
        assert!(matches!(
            a.remember(source(PER_SECOND), key(0), now),
            Err(Error::Full)
        ));
        let windows = (second + 1).min(REPLAY_SECONDS);
        assert_eq!(a.seen.len(), windows * PER_SECOND);
        assert_eq!(a.replay.len(), a.seen.len());
        assert!(a.seen.contains(&key((second + 1 - windows) * PER_SECOND)));
    }
    let now = start + Duration::from_secs(2 * REPLAY_SECONDS as u64);
    let last = key(2 * REPLAY_SECONDS * PER_SECOND - 1);
    assert!(matches!(
        a.remember(source(1), last, now),
        Err(Error::Handshake)
    ));
    a.remember(source(1), key(REPLAY_SECONDS * PER_SECOND), now)
        .unwrap();
}
