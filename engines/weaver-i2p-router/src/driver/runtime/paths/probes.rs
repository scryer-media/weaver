// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Test paths in pairs. Only a reply on the chosen inbound tunnel can
//! confirm a test, and only a returned test proves an outbound tunnel; an
//! inbound tunnel that delivered a message this round takes no strike. Rotate the pairing to distinguish a broken return
//! path from an outbound failure. Local backpressure does not count.
//! A test is garlic under a one-time key and tag held here for the owner,
//! so the routers on either path see only a garlic message.
#[cfg(test)]
mod tests;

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
            delivered: HashSet::new(),
            missed: HashSet::new(),
        }
    }
    pub fn deadline(&self) -> Instant {
        self.expires.map_or(self.next, |at| self.next.min(at))
    }
    /// A message arrived through inbound tunnel `id`: it is alive this
    /// round.
    fn arrived(&mut self, id: TunnelId) {
        self.delivered.insert(id);
        self.missed.remove(&id);
    }
    pub(super) fn detach(&mut self, id: TunnelId) {
        self.pending
            .retain(|&(inbound, _), test| inbound != id && test.outbound != id);
        if self.pending.is_empty() {
            self.expires = None;
        }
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
        self.delivered.clear();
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
