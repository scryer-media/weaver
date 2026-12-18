// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Test idle paths in pairs. Only a reply on the chosen inbound tunnel
//! can confirm a test. Rotate the pairing to distinguish a broken return
//! path from an outbound failure. Local backpressure does not count.
use super::*;
use std::collections::HashSet;
use weaver_i2p_proto::tunnel::Delivery;
pub(super) struct Probes {
    next: Instant,
    rotation: usize,
    pending: HashMap<(TunnelId, [u8; 12]), TunnelId>,
    expires: Option<Instant>,
    confirmed: HashSet<TunnelId>,
    flowed: HashSet<TunnelId>,
    missed: HashSet<TunnelId>,
}
impl Paths {
    pub(in super::super) fn received(
        &mut self,
        id: TunnelId,
        msg: &Message<'_>,
        now: Instant,
    ) -> bool {
        if msg.kind == MessageType::DeliveryStatus {
            return self.probes.ack(id, msg.payload, now);
        }
        self.probes.flow(id);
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
            flowed: HashSet::new(),
            missed: HashSet::new(),
        }
    }
    pub fn deadline(&self) -> Instant {
        self.expires.map_or(self.next, |at| self.next.min(at))
    }
    pub fn flow(&mut self, id: TunnelId) {
        self.flowed.insert(id);
        self.missed.remove(&id);
    }
    pub(super) fn detach(&mut self, id: TunnelId) {
        self.pending
            .retain(|&(inbound, _), outbound| inbound != id && *outbound != id);
        if self.pending.is_empty() {
            self.expires = None;
        }
        self.flowed.remove(&id);
        self.confirmed.remove(&id);
        self.missed.remove(&id);
    }
    fn ack(&mut self, id: TunnelId, payload: &[u8], now: Instant) -> bool {
        if self.expires.is_none_or(|at| at <= now) {
            return false;
        }
        let Ok(token) = <[u8; 12]>::try_from(payload) else {
            return false;
        };
        let Some(outbound) = self.pending.remove(&(id, token)) else {
            return false;
        };
        self.missed.remove(&id);
        self.missed.remove(&outbound);
        self.confirmed.extend([id, outbound]);
        if self.pending.is_empty() {
            self.expires = None;
        }
        true
    }
    pub fn update(
        &mut self,
        owner: Owner,
        live: &[Vec<TunnelId>; 2],
        pool: &mut tunnels::Pool,
        links: &Links,
        env: &mut impl Env,
        requests: &mut Vec<RouterHash>,
    ) -> bool {
        let now = env.now();
        if now < self.deadline() {
            return false;
        }
        // A path used in multiple probes in a single round receives at
        // most one strike. A good reply on any pairing outweighs a loss.
        let mut retired = false;
        if self.expires.is_some_and(|at| at <= now) {
            self.expires = None;
            let mut tried = HashSet::new();
            for ((inbound, _), outbound) in self.pending.drain() {
                for id in [inbound, outbound] {
                    if tried.insert(id)
                        && !self.flowed.contains(&id)
                        && !self.confirmed.contains(&id)
                        && !self.missed.insert(id)
                    {
                        pool.remove(id);
                        retired = true;
                    }
                }
            }
        }
        if now < self.next {
            return retired;
        }
        self.confirmed.clear();
        self.next = now + Duration::from_secs(40 + u64::from(random(env) % 14));
        let [ins, outs] = live;
        let active: HashSet<_> = ins.iter().chain(outs).copied().collect();
        self.missed.retain(|id| active.contains(id));
        let used = std::mem::take(&mut self.flowed);
        if ins.is_empty() || outs.is_empty() {
            return retired;
        }
        let Ok(ms) = tcp::wall(env) else {
            return retired;
        };
        for index in 0..ins.len().max(outs.len()) {
            let inbound = ins[(index + self.rotation) % ins.len()];
            let outbound = outs[index % outs.len()];
            if used.contains(&inbound) && used.contains(&outbound) {
                continue;
            }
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
            let mut payload = [0; 12];
            env.fill(&mut payload[..4]);
            payload[4..].copy_from_slice(&ms.to_be_bytes());
            let delivery = Delivery::Tunnel {
                gateway: back.router,
                id: back.tunnel.get().get(),
            };
            let msg = Message {
                kind: MessageType::DeliveryStatus,
                id: random(env),
                expiration_ms: ms.saturating_add(15000),
                payload: &payload,
            };
            if let Ok(wire) = msg.encode(Header::Standard, 128)
                && let Ok(mut packets) = pool.packets(owner, outbound, now, delivery, &wire)
                && port.batch(env, &mut packets).is_ok()
            {
                pool.maintenance.queued(wire.len());
                self.pending.insert((inbound, payload), outbound);
                self.expires = Some(now + Duration::from_secs(15));
            } else {
                pool.maintenance
                    .discarded(Header::Standard.size() + payload.len());
            }
        }
        self.rotation = self.rotation.wrapping_add(1);
        retired
    }
}

#[test]
fn only_a_correlated_reply_on_the_expected_live_path_clears_a_strike() {
    let now = crate::sim::Simulation::new(UNIX_EPOCH).env(1).now();
    let mut probes = Probes::new(now);
    let inbound = TunnelId::fixture(1);
    let outbound = TunnelId::fixture(2);
    let expires = now + Duration::from_secs(15);
    probes.pending.insert((inbound, [1; 12]), outbound);
    probes.expires = Some(expires);
    probes.missed.extend([inbound, outbound]);
    assert!(!probes.ack(outbound, &[1; 12], now));
    assert!(!probes.ack(inbound, &[0; 12], now));
    assert!(!probes.ack(inbound, &[1; 12], expires));
    assert_eq!(probes.missed.len(), 2);
    assert!(probes.ack(inbound, &[1; 12], now));
    assert!(probes.missed.is_empty());
    assert!(!probes.ack(inbound, &[1; 12], now));
}
