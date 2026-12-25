// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! How a router with no exploratory tunnel gets its first ones, on the
//! simulated clock. Builds are read from the link queues and answered by
//! the hops themselves.

use super::*;
use crate::{
    AddressSource,
    events::{Built, Direction, Event},
};
use weaver_i2p_proto::{
    build::{Code, participate},
    noise::X25519,
};

struct Hop {
    hash: RouterHash,
    key: X25519,
}

/// One build as its first hop received it.
struct Sent {
    gateway: RouterHash,
    wire: Bytes,
    at: Duration,
}

struct Lab<'a> {
    sim: Simulation,
    clock: Clock,
    active: Active<'a>,
    links: links::Links,
    paths: Paths,
    hops: Vec<Hop>,
    start: Instant,
    sent: Vec<Sent>,
}

const STEP: Duration = Duration::from_millis(250);
const ROUTERS: u8 = 14;

async fn lab<'a>(sim: Simulation, mut clock: Clock, configured: &'a mut Configured) -> Lab<'a> {
    let mut active = configured
        .activate(&mut clock, Demand::default(), false)
        .await
        .unwrap()
        .unwrap();
    let mut hops = Vec::new();
    for host in 0..ROUTERS {
        // Each router in a /16 of its own, so any two share a path.
        let addr = ([20 + host, 0, 2, 1], 14444).into();
        let net = sim.router(
            addr,
            RouteKey([1; 32]),
            FamilyCaps {
                udp_payload_max: Some(1360),
                inbound: Some((addr, AddressSource::Configured)),
                ..Default::default()
            },
        );
        let caps = crate::RouterNet::capabilities(&net).borrow().clone();
        let (signed, _, key) = crate::recovery::tests::relay_identity(&mut clock, &caps);
        let record = Verified::parse(signed, tcp::wall(&clock).unwrap()).unwrap();
        hops.push(Hop {
            hash: record.hash(),
            key,
        });
        active.directory().bootstrap(record).unwrap();
    }
    let start = clock.now();
    Lab {
        sim,
        clock,
        active,
        links: StateLoop::new(start).links,
        paths: Paths::new(None, start),
        hops,
        start,
        sent: Vec::new(),
    }
}

impl Lab<'_> {
    fn elapsed(&self) -> Duration {
        self.clock.now() - self.start
    }

    fn link(&mut self, peer: RouterHash) {
        let port = Port::new(&self.active, peer, None).unwrap();
        self.links.connecting.remove(&peer);
        self.links.ports.insert(peer, port);
        self.paths.wake(peer, self.clock.now());
    }

    fn link_all(&mut self) {
        for hash in self.hops.iter().map(|h| h.hash).collect::<Vec<_>>() {
            self.link(hash);
        }
    }

    /// Runs the paths as their owner does while they are due, and takes
    /// what reached the links. Returns the routers asked to be dialled.
    fn turn(&mut self) -> Vec<RouterHash> {
        let now = self.clock.now();
        self.active.tunnels.expire(now);
        let mut dial = Vec::new();
        while self.paths.needs_update(&self.active.tunnels, now, None) {
            self.paths
                .update(
                    &mut self.active,
                    &self.links,
                    &mut self.clock,
                    &mut dial,
                    None,
                    None,
                )
                .unwrap();
        }
        for peer in &dial {
            if !self.links.connecting.contains_key(peer) {
                let dial = links::Dial {
                    since: now,
                    last: true,
                    fallback: false,
                };
                self.links
                    .dialing(*peer, dial, crate::directory::Transport::Ntcp2, &self.clock);
            }
        }
        for hop in &self.hops {
            if let Some(port) = self.links.ports.get(&hop.hash) {
                while let Some(wire) = port.sent() {
                    self.sent.push(Sent {
                        gateway: hop.hash,
                        wire,
                        at: now - self.start,
                    });
                }
            }
        }
        dial
    }

    /// Turns every `STEP` up to and including `until` from the start.
    fn run(&mut self, until: Duration) {
        while self.elapsed() < until {
            self.sim.advance(STEP);
            self.turn();
        }
    }

    /// Passes a build along its hops, each of which agrees. Returns the
    /// last hop and the reply it sends.
    fn along(&self, sent: usize) -> (RouterHash, participate::Forward) {
        let ms = tcp::wall(&self.clock).unwrap();
        let build = &self.sent[sent];
        let mut at = build.gateway;
        let mut message = Message::parse(Header::Short, &build.wire, 4096).unwrap();
        let mut held;
        loop {
            let hop = self.hops.iter().find(|h| h.hash == at).unwrap();
            let forward = participate::Request::open(&message, at, &hop.key, ms)
                .unwrap()
                .respond_with_bandwidth(Code::Agree, &[7; 199], ms, 0)
                .unwrap();
            if forward.next == self.active.hash() || forward.tunnel.is_some() {
                return (at, forward);
            }
            at = forward.next;
            held = forward;
            message = Message {
                kind: held.kind,
                id: held.id,
                expiration_ms: ms + 60_000,
                payload: &held.payload,
            };
        }
    }

    /// The hops of a first inbound build agree and its reply reaches us.
    /// Returns the tunnel and the hop next to us.
    fn answer(&mut self, sent: usize) -> (tunnels::TunnelId, RouterHash) {
        let (near, reply) = self.along(sent);
        (self.reply(near, None, reply), near)
    }

    fn reply(
        &mut self,
        from: RouterHash,
        via: Option<tunnels::TunnelId>,
        reply: participate::Forward,
    ) -> tunnels::TunnelId {
        let reply = Message {
            kind: reply.kind,
            id: reply.id,
            expiration_ms: tcp::wall(&self.clock).unwrap() + 60_000,
            payload: &reply.payload,
        };
        let port = self.links.ports.get(&from).unwrap();
        self.active
            .tunnels
            .finish(&self.clock, port, via, &reply)
            .unwrap()
    }
}

#[tokio::test]
async fn a_first_hop_that_never_links_is_given_up_after_three_seconds() {
    let (sim, clock, _net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut lab = lab(sim, clock, &mut configured).await;
    // Every router the first paths ask for stays silent.
    let mut dead = lab.turn();
    while lab.elapsed() < Duration::from_secs(1) {
        lab.sim.advance(STEP);
        dead.extend(lab.turn());
    }
    assert!(!dead.is_empty());
    for hash in lab.hops.iter().map(|h| h.hash).collect::<Vec<_>>() {
        if !dead.contains(&hash) {
            lab.link(hash);
        }
    }
    lab.run(Duration::from_secs(3) - STEP);
    assert!(lab.sent.is_empty());
    lab.run(Duration::from_secs(3));
    assert_eq!(lab.sent.len(), 1);
    // The new path takes neither the hop next to us nor its gateway from
    // the routers still being dialled, and those dials run on.
    let (near, _) = lab.along(0);
    assert!(!dead.contains(&near) && !dead.contains(&lab.sent[0].gateway));
    assert!(dead.iter().all(|h| lab.links.connecting.contains_key(h)));
}

#[tokio::test]
async fn the_first_build_goes_over_two_linked_routers_without_a_dial() {
    let (sim, clock, _net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut lab = lab(sim, clock, &mut configured).await;
    let linked = [lab.hops[4].hash, lab.hops[9].hash];
    for hash in linked {
        lab.link(hash);
    }
    assert!(lab.turn().is_empty());
    assert_eq!(lab.sent.len(), 1);
    let (near, _) = lab.along(0);
    assert!(linked.contains(&near) && linked.contains(&lab.sent[0].gateway));
}

#[tokio::test]
async fn three_first_inbound_builds_go_out_together_through_three_hops() {
    let (sim, clock, _net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut lab = lab(sim, clock, &mut configured).await;
    lab.link_all();
    lab.turn();
    lab.run(Duration::from_secs(4));
    assert_eq!(lab.sent.len(), 3);
    assert!(lab.sent[2].at < Duration::from_secs(1));
    let near: std::collections::HashSet<_> = (0..3).map(|i| lab.along(i).0).collect();
    assert_eq!(near.len(), 3);
    // One answer ends the first builds: the next is the outbound tunnel.
    lab.answer(1);
    lab.turn();
    assert_eq!(lab.active.tunnels.snapshot().inbound, 1);
    assert_eq!(lab.active.tunnels.snapshot().pending, 3);
    assert_eq!(lab.sent.len(), 4);
}

#[tokio::test]
async fn an_unanswered_build_frees_its_slot_at_five_seconds_and_is_used_at_twenty() {
    let (sim, clock, _net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut lab = lab(sim, clock, &mut configured).await;
    lab.link_all();
    lab.turn();
    let first = lab.sent.len();
    assert_eq!(first, 1);
    lab.run(Duration::from_secs(5) - STEP);
    let before = lab.sent.len();
    lab.run(Duration::from_secs(5));
    assert_eq!(lab.sent.len(), before + 1);
    lab.run(Duration::from_secs(20));
    // Nothing answered: the pool still holds every build sent so far.
    let pending = lab.active.tunnels.snapshot().pending;
    assert_eq!(pending, lab.sent.len());
    assert!(pending <= 9, "{pending} pending");
    // A slow build marks no hop: only its end does, here as a success.
    let hops = [lab.along(0).0, lab.sent[0].gateway];
    let profiles = |lab: &Lab<'_>| {
        let now = lab.clock.now();
        let seconds = UnixSeconds(tcp::wall(&lab.clock).unwrap() / 1000);
        hops.map(|hop| lab.active.directory.standing(&hop, seconds, now).profile)
    };
    assert!(profiles(&lab).iter().all(Option::is_none));
    lab.sim.events();
    lab.answer(0);
    lab.turn();
    for profile in profiles(&lab) {
        let profile = profile.unwrap();
        assert!(profile.successes > 0 && profile.failures == 0);
    }
    assert_eq!(lab.active.tunnels.snapshot().inbound, 1);
    let built = lab.sim.events().into_iter().any(|event| {
        matches!(event, Event::Build(b)
            if b.direction == Direction::Inbound && b.result == Built::Built && b.ms == 20_000)
    });
    assert!(built);
}

#[tokio::test]
async fn once_both_directions_have_a_tunnel_the_next_hop_need_not_be_linked() {
    let (sim, clock, _net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut lab = lab(sim, clock, &mut configured).await;
    lab.link_all();
    lab.turn();
    let (inbound, near) = lab.answer(0);
    lab.turn();
    let (_, reply) = lab.along(1);
    lab.reply(near, Some(inbound), reply);
    let snapshot = lab.active.tunnels.snapshot();
    assert_eq!((snapshot.inbound, snapshot.outbound), (1, 1));
    // Besides the hop the next build is carried over, one link is left.
    let carrier = lab.sent[1].gateway;
    let other = lab.hops.iter().map(|h| h.hash).find(|h| *h != carrier);
    for hop in &lab.hops {
        if hop.hash != carrier && Some(hop.hash) != other {
            lab.links.ports.remove(&hop.hash);
        }
    }
    let dialled = lab.turn();
    assert_eq!(dialled.len(), 1);
    assert_eq!(lab.sent.len(), 2);
}
