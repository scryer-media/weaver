// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Test paths in pairs. Only a reply on the chosen inbound tunnel can
//! confirm a test, and only a returned test proves an outbound tunnel; an
//! inbound tunnel that delivered a message this round takes no strike. Rotate the pairing to distinguish a broken return
//! path from an outbound failure. Local backpressure does not count.
//! A test is garlic under a one-time key and tag held here for the owner,
//! so the routers on either path see only a garlic message.
use super::*;
use std::collections::HashSet;
use weaver_i2p_proto::{ratchet::payload::Block, tunnel::Delivery};
use zeroize::Zeroizing;

struct Test {
    outbound: TunnelId,
    key: Zeroizing<[u8; 32]>,
    // Wall seconds when sent. The reply's date and expiry are ours.
    sent: u32,
}

pub(super) struct Probes {
    next: Instant,
    rotation: usize,
    pending: HashMap<(TunnelId, [u8; 8]), Test>,
    expires: Option<Instant>,
    confirmed: HashSet<TunnelId>,
    // The demand sample: cells each tunnel carried this round, our own
    // sends included, and the most any one carried.
    flowed: HashMap<TunnelId, u32>,
    busiest: u32,
    // Inbound tunnels that delivered a message this round. Only arrival
    // proves a tunnel: a send into an outbound tunnel proves nothing about
    // its far hops, which only a returned test does.
    delivered: HashSet<TunnelId>,
    missed: HashSet<TunnelId>,
}
impl Paths {
    pub(in super::super) fn received(
        &mut self,
        id: TunnelId,
        msg: &Message<'_>,
        now: Instant,
    ) -> bool {
        if msg.kind == MessageType::Garlic && self.probes.ack(id, msg, now) {
            return true;
        }
        self.probes.arrived(id);
        false
    }
}
impl Probes {
    pub fn new(now: Instant) -> Self {
        Self {
            next: now + Duration::from_secs(40),
            rotation: 0,
            pending: HashMap::new(),
            expires: None,
            confirmed: HashSet::new(),
            flowed: HashMap::new(),
            busiest: 0,
            delivered: HashSet::new(),
            missed: HashSet::new(),
        }
    }
    pub fn deadline(&self) -> Instant {
        self.expires.map_or(self.next, |at| self.next.min(at))
    }
    /// Counts `cells` carried by tunnel `id` in the demand sample.
    pub fn flow(&mut self, id: TunnelId, cells: u8) {
        let count = self.flowed.entry(id).or_default();
        *count = count.saturating_add(u32::from(cells));
        self.busiest = self.busiest.max(*count);
    }
    /// A message arrived through inbound tunnel `id`: it is counted in the
    /// demand sample and is alive this round.
    fn arrived(&mut self, id: TunnelId) {
        self.flow(id, 0);
        self.delivered.insert(id);
        self.missed.remove(&id);
    }
    // Only a new probe round resets activity. Reply timeouts and
    // individual path changes must not shorten the demand sample.
    pub fn outbound_sample(&self, now: Instant) -> Option<u64> {
        (now >= self.next).then_some(u64::from(self.busiest) * 1024)
    }
    pub(super) fn detach(&mut self, id: TunnelId) {
        self.pending
            .retain(|&(inbound, _), test| inbound != id && test.outbound != id);
        if self.pending.is_empty() {
            self.expires = None;
        }
        self.flowed.remove(&id);
        self.delivered.remove(&id);
        self.confirmed.remove(&id);
        self.missed.remove(&id);
    }
    fn ack(&mut self, id: TunnelId, msg: &Message<'_>, now: Instant) -> bool {
        if self.expires.is_none_or(|at| at <= now) {
            return false;
        }
        let Some(&tag) = msg.payload.get(4..12).and_then(|t| t.first_chunk::<8>()) else {
            return false;
        };
        let Some(test) = self.pending.get(&(id, tag)) else {
            return false;
        };
        let opened = weaver_i2p_proto::lease::open_reply(msg, &test.key, &tag, test.sent);
        if !opened.is_ok_and(|inner| {
            Message::parse(Header::Standard, &inner, 128)
                .is_ok_and(|m| m.kind == MessageType::DeliveryStatus)
        }) {
            return false;
        }
        let outbound = self.pending.remove(&(id, tag)).unwrap().outbound;
        self.missed.remove(&id);
        self.missed.remove(&outbound);
        self.confirmed.extend([id, outbound]);
        if self.pending.is_empty() {
            self.expires = None;
        }
        true
    }
    /// Runs a probe round when one is due. Returns the tunnels that
    /// failed their tests; the caller retires them.
    pub fn update(
        &mut self,
        owner: Owner,
        live: &[Vec<TunnelId>; 2],
        pool: &mut tunnels::Pool,
        links: &Links,
        env: &mut impl Env,
        requests: &mut Vec<RouterHash>,
    ) -> Vec<TunnelId> {
        let mut failed = Vec::new();
        let now = env.now();
        if now < self.deadline() {
            return failed;
        }
        // A path used in multiple probes in a single round receives at
        // most one strike. A good reply on any pairing outweighs a loss.
        if self.expires.is_some_and(|at| at <= now) {
            self.expires = None;
            let mut tried = HashSet::new();
            for ((inbound, _), test) in self.pending.drain() {
                for (id, direction) in [
                    (inbound, crate::events::Direction::Inbound),
                    (test.outbound, crate::events::Direction::Outbound),
                ] {
                    if tried.insert(id)
                        && !self.delivered.contains(&id)
                        && !self.confirmed.contains(&id)
                    {
                        if self.missed.insert(id) {
                            env.emit(&crate::events::Event::Tunnel(
                                crate::events::Tunnel::TestMissed { direction },
                            ));
                        } else {
                            failed.push(id);
                        }
                    }
                }
            }
        }
        if now < self.next {
            return failed;
        }
        self.confirmed.clear();
        self.next = now + Duration::from_secs(40 + u64::from(random(env) % 14));
        let [ins, outs] = live;
        let active: HashSet<_> = ins.iter().chain(outs).copied().collect();
        self.missed.retain(|id| active.contains(id));
        self.flowed.clear();
        self.delivered.clear();
        self.busiest = 0;
        if ins.is_empty() || outs.is_empty() {
            return failed;
        }
        let Ok(ms) = tcp::wall(env) else {
            return failed;
        };
        // Every pairing is tested: an outbound tunnel is proved only by a
        // test that returns, however much we send into it.
        for (inbound, outbound) in pairings(ins, outs, self.rotation) {
            let Ok(back) = pool.gateway(inbound, owner, now) else {
                continue;
            };
            let Ok((first, _, _)) = pool.details(outbound, owner, false, now) else {
                continue;
            };
            let Some(port) = links.ports.get(&first.router) else {
                requests.push(first.router);
                continue;
            };
            let Sealed {
                tag,
                key,
                sent,
                wire,
            } = seal(env, ms);
            if self.pending.contains_key(&(inbound, tag)) {
                continue;
            }
            let delivery = Delivery::Tunnel {
                gateway: back.router,
                id: back.tunnel.get().get(),
            };
            let size = wire.as_ref().map_or(Header::Standard.size(), Vec::len);
            if let Some(wire) = wire
                && let Ok(mut packets) = pool.packets(owner, outbound, now, delivery, &wire)
                && port.batch(env, &mut packets).is_ok()
            {
                pool.maintenance.queued(size);
                self.pending.insert(
                    (inbound, tag),
                    Test {
                        outbound,
                        key,
                        sent,
                    },
                );
                self.expires = Some(now + Duration::from_secs(15));
            } else {
                pool.maintenance.discarded(size);
            }
        }
        self.rotation = self.rotation.wrapping_add(1);
        failed
    }
}

/// A round's test pairings: every live tunnel is in at least one, and the
/// inbound side rotates each round. Both lists are non-empty.
fn pairings<'a>(
    ins: &'a [TunnelId],
    outs: &'a [TunnelId],
    rotation: usize,
) -> impl Iterator<Item = (TunnelId, TunnelId)> + 'a {
    (0..ins.len().max(outs.len())).map(move |index| {
        (
            ins[(index + rotation) % ins.len()],
            outs[index % outs.len()],
        )
    })
}

#[test]
fn idle_tunnels_and_early_probe_expiry_do_not_reduce_renewal_demand() {
    let sim = crate::sim::Simulation::new(UNIX_EPOCH);
    let mut env = sim.env(31);
    let mut probes = Probes::new(env.now());
    let mut demand = Demand::new(env.now());
    let mut pool = tunnels::Pool::new(
        RouterHash::new([1; 32]),
        Generation(1),
        Budget::new(64).unwrap(),
        8,
    )
    .unwrap();
    let live = [
        vec![TunnelId::fixture(1)],
        (2..=4).map(TunnelId::fixture).collect(),
    ];
    let links = Links::default();
    let mut requests = Vec::new();
    let mut now = env.now();
    let mut update = |probes: &mut Probes| {
        probes.update(
            Owner::Router,
            &live,
            &mut pool,
            &links,
            &mut env,
            &mut requests,
        );
    };
    for &active in &live[1][..2] {
        let round = probes.next - now;
        // One sticky sender sustains 300 cells/s. A different path has
        // a little traffic and the third is idle.
        for _ in 0..round.as_secs() * 3 {
            probes.flow(active, 50);
        }
        probes.expires = Some(now + Duration::from_secs(15));
        sim.advance(Duration::from_secs(15));
        update(&mut probes);
        assert!(
            probes
                .outbound_sample(now + Duration::from_secs(15))
                .is_none()
        );
        for _ in 0..round.as_secs() * 3 {
            probes.flow(active, 50);
        }
        probes.flow(live[1][2], 2);
        sim.advance(round - Duration::from_secs(15));
        now += round;
        demand.sample(now, 0, 1, probes.outbound_sample(now).unwrap());
        assert_eq!(demand.per_tunnel[1], 300 * 1024);
        update(&mut probes);
        assert!(probes.outbound_sample(now).is_none());
    }
    assert_eq!(probes.outbound_sample(probes.next), Some(0));
}

/// A test message: a DeliveryStatus clove sealed under a fresh one-time
/// key and tag, as standard I2NP garlic.
struct Sealed {
    tag: [u8; 8],
    key: Zeroizing<[u8; 32]>,
    sent: u32,
    /// None when the message could not be encoded.
    wire: Option<Vec<u8>>,
}

fn seal(env: &mut impl Env, ms: u64) -> Sealed {
    let mut tag = [0; 8];
    let mut key = Zeroizing::new([0; 32]);
    env.fill(&mut tag);
    env.fill(&mut key[..]);
    let sent = (ms / 1000) as u32;
    let expiration_ms = ms.saturating_add(15000);
    let mut status = [0; 12];
    env.fill(&mut status[..4]);
    status[4..].copy_from_slice(&ms.to_be_bytes());
    let mut padding = [0; 31];
    let pad = (random(env) % 32) as usize;
    env.fill(&mut padding[..pad]);
    let clove = Message {
        kind: MessageType::DeliveryStatus,
        id: random(env),
        expiration_ms,
        payload: &status,
    };
    let blocks = [
        Block::DateTime(sent),
        Block::Clove(clove),
        Block::Padding(&padding[..pad]),
    ];
    let id = random(env);
    let wire = weaver_i2p_proto::ratchet::one_time(&key, &tag, &blocks)
        .ok()
        .and_then(|sealed| {
            let mut body = (sealed.len() as u32).to_be_bytes().to_vec();
            body.extend_from_slice(&sealed);
            Message {
                kind: MessageType::Garlic,
                id,
                expiration_ms,
                payload: &body,
            }
            .encode(Header::Standard, 256)
            .ok()
        });
    Sealed {
        tag,
        key,
        sent,
        wire,
    }
}

#[test]
fn a_tunnel_test_is_garlic_that_only_its_own_key_confirms() {
    let sim = crate::sim::Simulation::new(UNIX_EPOCH);
    let mut env = sim.env(5);
    let now = env.now();
    let ms = tcp::wall(&env).unwrap();
    let Sealed {
        tag,
        key,
        sent,
        wire,
    } = seal(&mut env, ms);
    let wire = wire.unwrap();
    let msg = Message::parse(Header::Standard, &wire, 256).unwrap();
    assert_eq!(msg.kind, MessageType::Garlic);
    // Nothing of the status or its token is visible in the wire.
    assert!(!wire.windows(8).any(|w| w == ms.to_be_bytes()));
    let mut probes = Probes::new(now);
    let inbound = TunnelId::fixture(1);
    let outbound = TunnelId::fixture(2);
    probes.expires = Some(now + Duration::from_secs(15));
    let wrong = Zeroizing::new([key[0] ^ 1; 32]);
    probes.pending.insert(
        (inbound, tag),
        Test {
            outbound,
            key: wrong,
            sent,
        },
    );
    assert!(!probes.ack(inbound, &msg, now));
    probes.pending.insert(
        (inbound, tag),
        Test {
            outbound,
            key,
            sent,
        },
    );
    assert!(probes.ack(inbound, &msg, now));
    assert!(probes.confirmed.contains(&outbound));
}

#[cfg(test)]
fn sealed(key: &[u8; 32], tag: [u8; 8], kind: MessageType) -> Vec<u8> {
    let expiration_ms = 1_015_000;
    let inner = Message {
        kind,
        id: 1,
        expiration_ms,
        payload: &[2; 12],
    };
    let sealed = weaver_i2p_proto::ratchet::one_time(key, &tag, &[Block::Clove(inner)]).unwrap();
    let mut body = (sealed.len() as u32).to_be_bytes().to_vec();
    body.extend_from_slice(&sealed);
    Message {
        kind: MessageType::Garlic,
        id: 2,
        expiration_ms,
        payload: &body,
    }
    .encode(Header::Standard, 256)
    .unwrap()
}

#[test]
fn only_a_correlated_reply_on_the_expected_live_path_clears_a_strike() {
    let now = crate::sim::Simulation::new(UNIX_EPOCH).env(1).now();
    let mut probes = Probes::new(now);
    let inbound = TunnelId::fixture(1);
    let outbound = TunnelId::fixture(2);
    let expires = now + Duration::from_secs(15);
    let test = || Test {
        outbound,
        key: Zeroizing::new([3; 32]),
        sent: 1000,
    };
    probes.pending.insert((inbound, [1; 8]), test());
    probes.expires = Some(expires);
    probes.missed.extend([inbound, outbound]);
    let good = sealed(&[3; 32], [1; 8], MessageType::DeliveryStatus);
    let good = Message::parse(Header::Standard, &good, 256).unwrap();
    let forged = sealed(&[4; 32], [1; 8], MessageType::DeliveryStatus);
    let forged = Message::parse(Header::Standard, &forged, 256).unwrap();
    let other = sealed(&[3; 32], [9; 8], MessageType::DeliveryStatus);
    let other = Message::parse(Header::Standard, &other, 256).unwrap();
    assert!(!probes.ack(outbound, &good, now));
    assert!(!probes.ack(inbound, &forged, now));
    assert!(!probes.ack(inbound, &other, now));
    assert!(!probes.ack(inbound, &good, expires));
    assert_eq!(probes.missed.len(), 2);
    assert!(probes.ack(inbound, &good, now));
    assert!(probes.missed.is_empty());
    assert!(!probes.ack(inbound, &good, now));
}

#[test]
fn a_plaintext_delivery_status_confirms_no_test() {
    let sim = crate::sim::Simulation::new(UNIX_EPOCH);
    let now = sim.env(1).now();
    let mut probes = Probes::new(now);
    let inbound = TunnelId::fixture(1);
    probes.pending.insert(
        (inbound, [1; 8]),
        Test {
            outbound: TunnelId::fixture(2),
            key: Zeroizing::new([3; 32]),
            sent: 1000,
        },
    );
    probes.expires = Some(now + Duration::from_secs(15));
    // The plaintext a test used to carry: the tag bytes in clear.
    let mut payload = [0; 12];
    payload[4..].copy_from_slice(&[1; 8]);
    let plain = Message {
        kind: MessageType::DeliveryStatus,
        id: 1,
        expiration_ms: 1_015_000,
        payload: &payload,
    };
    assert!(!probes.ack(inbound, &plain, now));
    assert_eq!(probes.pending.len(), 1);
}

#[cfg(test)]
mod liveness {
    use super::*;

    struct Rig {
        sim: crate::sim::Simulation,
        env: crate::sim::SimEnv,
        probes: Probes,
        pool: tunnels::Pool,
        live: [Vec<TunnelId>; 2],
        links: Links,
        requests: Vec<RouterHash>,
    }

    impl Rig {
        fn new(live: [Vec<TunnelId>; 2]) -> Self {
            let sim = crate::sim::Simulation::new(UNIX_EPOCH);
            let env = sim.env(7);
            let probes = Probes::new(env.now());
            let pool = tunnels::Pool::new(
                RouterHash::new([1; 32]),
                Generation(1),
                Budget::new(64).unwrap(),
                8,
            )
            .unwrap();
            Self {
                sim,
                env,
                probes,
                pool,
                live,
                links: Links::default(),
                requests: Vec::new(),
            }
        }

        fn update(&mut self) -> Vec<TunnelId> {
            self.probes.update(
                Owner::Router,
                &self.live,
                &mut self.pool,
                &self.links,
                &mut self.env,
                &mut self.requests,
            )
        }

        // Opens the next round, then stands in for the test it sends:
        // `inbound` paired with `outbound`, under `key`.
        fn open_round(&mut self, inbound: TunnelId, outbound: TunnelId, tag: [u8; 8]) {
            self.sim.advance(self.probes.next - self.env.now());
            assert!(self.update().is_empty());
            self.probes.pending.insert(
                (inbound, tag),
                Test {
                    outbound,
                    key: Zeroizing::new([3; 32]),
                    sent: 1000,
                },
            );
            self.probes.expires = Some(self.env.now() + Duration::from_secs(15));
        }

        // The round's test lapses unanswered.
        fn lapse(&mut self) -> Vec<TunnelId> {
            self.sim.advance(Duration::from_secs(15));
            self.update()
        }
    }

    #[test]
    fn an_outbound_tunnel_carrying_only_our_sends_is_marked_then_retired() {
        let (inbound, outbound) = (TunnelId::fixture(1), TunnelId::fixture(2));
        let mut rig = Rig::new([vec![inbound], vec![outbound]]);
        for round in 0..2u8 {
            rig.open_round(inbound, outbound, [round; 8]);
            // We keep sending into the outbound tunnel, and the inbound
            // one keeps delivering.
            for _ in 0..30 {
                rig.probes.flow(outbound, 50);
                rig.probes.arrived(inbound);
            }
            let failed = rig.lapse();
            assert!(!rig.probes.missed.contains(&inbound));
            if round == 0 {
                assert!(failed.is_empty());
                assert!(rig.probes.missed.contains(&outbound));
            } else {
                assert!(failed == [outbound]);
            }
        }
    }

    #[test]
    fn an_inbound_tunnel_that_delivers_nothing_is_marked() {
        let (inbound, outbound) = (TunnelId::fixture(1), TunnelId::fixture(2));
        let mut rig = Rig::new([vec![inbound], vec![outbound]]);
        rig.open_round(inbound, outbound, [1; 8]);
        assert!(rig.lapse().is_empty());
        assert!(rig.probes.missed.contains(&inbound));
        assert!(rig.probes.missed.contains(&outbound));
    }

    #[test]
    fn a_send_clears_no_mark_and_a_returned_test_does() {
        let (inbound, outbound) = (TunnelId::fixture(1), TunnelId::fixture(2));
        let mut rig = Rig::new([vec![inbound], vec![outbound]]);
        rig.open_round(inbound, outbound, [1; 8]);
        assert!(rig.lapse().is_empty());
        assert!(rig.probes.missed.contains(&outbound));
        rig.open_round(inbound, outbound, [2; 8]);
        rig.probes.flow(outbound, 50);
        assert!(rig.probes.missed.contains(&outbound));
        let reply = sealed(&[3; 32], [2; 8], MessageType::DeliveryStatus);
        let reply = Message::parse(Header::Standard, &reply, 256).unwrap();
        let now = rig.env.now();
        assert!(rig.probes.ack(inbound, &reply, now));
        assert!(rig.probes.missed.is_empty());
        assert!(rig.lapse().is_empty());
        assert!(rig.probes.missed.is_empty());
    }

    #[test]
    fn every_live_tunnel_is_in_a_round_pairing() {
        let ins: Vec<_> = (1..=2).map(TunnelId::fixture).collect();
        let outs: Vec<_> = (3..=5).map(TunnelId::fixture).collect();
        for rotation in 0..4 {
            let pairs: Vec<_> = pairings(&ins, &outs, rotation).collect();
            assert_eq!(pairs.len(), 3);
            for id in ins.iter().chain(&outs) {
                assert!(pairs.iter().any(|&(i, o)| i == *id || o == *id));
            }
        }
    }

    // The demand sample as it was kept before arrival and sends were told
    // apart: every send and every arrival counted, cleared each round.
    #[derive(Default)]
    struct Before {
        flowed: HashMap<TunnelId, u32>,
        busiest: u32,
    }

    impl Before {
        fn flow(&mut self, id: TunnelId, cells: u8) {
            let count = self.flowed.entry(id).or_default();
            *count = count.saturating_add(u32::from(cells));
            self.busiest = self.busiest.max(*count);
        }
    }

    #[test]
    fn the_demand_sample_is_the_same_as_before_for_the_same_traffic() {
        let ids: Vec<_> = (1..=6).map(TunnelId::fixture).collect();
        let mut rig = Rig::new([ids[..3].to_vec(), ids[3..].to_vec()]);
        let mut before = Before::default();
        let mut seed = 0x9e37_79b9_u32;
        for step in 0..2000 {
            seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            let id = ids[(seed >> 8) as usize % ids.len()];
            let cells = (seed >> 16) as u8;
            match (seed >> 24) % 16 {
                0..=8 => {
                    rig.probes.flow(id, cells);
                    before.flow(id, cells);
                }
                9..=13 => {
                    rig.probes.arrived(id);
                    before.flow(id, 0);
                }
                14 => {
                    rig.probes.detach(id);
                    before.flowed.remove(&id);
                }
                _ => {
                    let due = rig.probes.next;
                    rig.sim.advance(due - rig.env.now());
                    assert_eq!(
                        rig.probes.outbound_sample(due),
                        Some(u64::from(before.busiest) * 1024),
                        "step {step}"
                    );
                    rig.update();
                    before = Before::default();
                }
            }
            assert!(rig.probes.flowed == before.flowed, "step {step}");
            assert_eq!(rig.probes.busiest, before.busiest, "step {step}");
        }
    }
}
