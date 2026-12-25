// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    AddressSource, FamilyCaps, Generation, RouteKey, RouterNet,
    sim::{SimEnv, Simulation},
    tunnels::sealed,
};
use std::time::UNIX_EPOCH;
use weaver_i2p_proto::build::{self, Direction, Hop, Request};

mod scheduling;

const NOW: u64 = 1_800_000_000;
const PEER: RouterHash = RouterHash::new([9; 32]);
#[derive(Default)]
struct Capture {
    writes: Vec<Vec<u8>>,
    busy: bool,
    remote: Option<RouterHash>,
}

impl sealed::Authenticated for Capture {}
impl Transport for Capture {
    fn peer(&self) -> RouterHash {
        self.remote.unwrap_or(PEER)
    }
    fn generation(&self) -> Generation {
        Generation(1)
    }
    fn enqueue(
        &mut self,
        _: &impl Env,
        wire: Vec<u8>,
    ) -> std::result::Result<(), crate::tunnels::Error> {
        if self.busy {
            return Err(crate::tunnels::Error::Full);
        }
        self.writes.push(wire);
        Ok(())
    }
}

#[test]
fn build_bandwidth_offer_uses_decimal_kilobytes_of_the_smaller_share() {
    let policy = Options {
        share_percent: 50,
        ..Options::default()
    };
    let limits = Limits {
        links: 8,
        inbound_kib: Some(125),
        outbound_kib: Some(256),
    };
    assert_eq!(policy.available(limits), 64);
    assert_eq!(policy.tier(limits), b'M');
}

struct Lab {
    sim: Simulation,
    env: SimEnv,
    pool: Pool,
    relay: Relay,
    link: Capture,
    signed: Bytes,
    _tcp: Tcp,
}
impl Lab {
    async fn new(policy: Option<Options>) -> Self {
        let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(NOW));
        let mut env = sim.env(853);
        let addr = SocketAddr::from(([192, 0, 2, 1], 13131));
        let route = RouteKey([3; 32]);
        let net = Arc::new(sim.router(
            addr,
            route,
            FamilyCaps {
                udp_payload_max: Some(1400),
                inbound: Some((addr, AddressSource::Forwarded)),
                ..Default::default()
            },
        ));
        let caps = net.capabilities().borrow().clone();
        let (signed, key, secret) = crate::recovery::relay_identity(&mut env, &caps);
        let limits = Limits {
            links: 8,
            inbound_kib: Some(5),
            outbound_kib: Some(5),
        };
        let budget = Budget::new(64).unwrap();
        let tcp = Tcp::new(
            net,
            route,
            &env,
            budget.clone(),
            limits,
            signed.clone(),
            key,
        )
        .await
        .unwrap();
        let relay = Relay::new(&tcp, secret, policy, limits, env.now()).unwrap();
        let pool = Pool::new(tcp.hash(), relay.shared.route.generation, budget, 8).unwrap();
        Self {
            sim,
            env,
            pool,
            relay,
            link: Capture::default(),
            signed,
            _tcp: tcp,
        }
    }
    fn make_request(&mut self, id: u32) -> (Request, Vec<u8>) {
        let mut rng = [0; build::ENTROPY_LEN];
        self.env.fill(&mut rng);
        let hop = Hop {
            hash: self.relay.local,
            receive_id: id,
            public_key: self.relay.key.public_key().unwrap(),
        };
        Request::create(
            &[hop],
            Direction::Inbound {
                local: self.link.peer(),
                receive_id: 72,
            },
            NOW,
            233,
            4,
            &rng,
        )
        .unwrap()
    }
    async fn request(&mut self, id: u32, accepted: bool) {
        let (request, payload) = self.make_request(id);
        let msg = Message {
            kind: MessageType::ShortTunnelBuild,
            id: 221,
            expiration_ms: NOW * 1000 + 60_000,
            payload: &payload,
        };
        assert_eq!(
            self.relay
                .request(&mut self.env, &mut self.pool, &self.link, &msg)
                .await
                .unwrap(),
            accepted
        );
        assert!(matches!(
            self.relay
                .request(&mut self.env, &mut self.pool, &self.link, &msg)
                .await,
            Err(Error::Duplicate)
        ));
        assert!(self.relay.send(&self.env, &mut self.link).unwrap());
        let bytes = self.link.writes.pop().unwrap();
        let reply = Message::parse(Header::Short, &bytes, 2048).unwrap();
        let result = request.finish(&reply, NOW * 1000);
        if accepted {
            assert!(result.is_ok())
        } else {
            assert!(matches!(
                result,
                Err(build::Error::Rejected {
                    hop: 0,
                    code: build::Code::Bandwidth
                })
            ))
        }
    }
}

#[tokio::test]
async fn build_memory_follows_queued_and_checked_work_and_preserves_retries() {
    let mut l = Lab::new(None).await;
    let (_, payload) = l.make_request(27);
    let msg = Message {
        kind: MessageType::ShortTunnelBuild,
        id: 221,
        expiration_ms: NOW * 1000 + 60_000,
        payload: &payload,
    };
    let budget = l.relay.shared.budget.clone();
    let class = Class::Control;
    let base = budget.used(class);
    let queued = l
        .relay
        .prepare(&l.env, &mut l.pool, &l.link, &msg, false)
        .unwrap();
    let waiting = budget.used(class);
    assert!(waiting >= base + payload.len());
    // The start limiter holds the start for a second, and is charged for
    // it; later starts from the same peer fit in what it holds.
    let started = l.relay.start_bytes.bytes();
    assert!(started > 0);
    drop(queued);
    assert_eq!(budget.used(class), base + started);
    let checked = l
        .relay
        .prepare(&l.env, &mut l.pool, &l.link, &msg, false)
        .unwrap()
        .await
        .unwrap();
    assert_eq!(budget.used(class), waiting);
    let pressure = budget
        .charge(class, budget.general_limit(class) - waiting)
        .unwrap();
    assert!(matches!(
        l.relay.finish(&mut l.env, &mut l.pool, *checked),
        Err(Error::Budget(_))
    ));
    drop(pressure);
    assert_eq!(budget.used(class), base + started);
    // No replay key was burned when reply scratch was unavailable.
    assert!(
        !l.relay
            .request(&mut l.env, &mut l.pool, &l.link, &msg)
            .await
            .unwrap()
    );
    assert!(l.relay.send(&l.env, &mut l.link).unwrap());
    // The recorded key allocated the build filter's first array.
    let array = l.relay.duplicate.array_bytes();
    assert!(array > 0);
    assert_eq!(budget.used(class), base + array + started);
    // A second on, the limiter holds nothing.
    l.sim.advance(Duration::from_secs(1));
    l.relay.tick(&mut l.pool, l.env.now());
    assert_eq!(l.relay.start_bytes.bytes(), 0);
}

#[tokio::test]
async fn a_nested_build_uses_the_outer_input_credit_and_forwards_once() {
    let mut l = Lab::new(Some(Options {
        share_percent: 10,
        ..Options::default()
    }))
    .await;
    let now = l.env.now();
    let burst = 4 * weaver_i2p_proto::ssu2::packet::MAX_PACKET;
    assert!(l.relay.input.admit_build(now, burst));
    l.request(80, false).await;
    let (request, payload) = l.make_request(81);
    let message = Message {
        kind: MessageType::ShortTunnelBuild,
        id: 222,
        expiration_ms: NOW * 1000 + 60_000,
        payload: &payload,
    };
    assert!(
        l.relay
            .build(&mut l.env, &mut l.pool, &l.link, &message, true)
            .await
            .unwrap()
    );
    l.link.busy = true;
    assert!(matches!(
        l.relay.send(&l.env, &mut l.link),
        Err(Error::Full)
    ));
    l.link.busy = false;
    assert!(l.relay.send(&l.env, &mut l.link).unwrap());
    let bytes = l.link.writes.pop().unwrap();
    let reply = Message::parse(Header::Short, &bytes, 2048).unwrap();
    assert!(request.finish(&reply, NOW * 1000).is_ok());
    let remaining = burst - 2 * (bytes.len() + 64);
    assert!(l.relay.queues.output.admit_build(now, remaining));
    assert!(!l.relay.queues.output.admit_build(now, 1));
}

#[tokio::test]
async fn exhausted_build_output_cannot_leave_an_orphaned_tunnel() {
    let mut l = Lab::new(Some(Options::default())).await;
    let burst = 4 * weaver_i2p_proto::ssu2::packet::MAX_PACKET;
    assert!(l.relay.queues.output.admit_build(l.env.now(), burst));
    let (_, payload) = l.make_request(82);
    let message = Message {
        kind: MessageType::ShortTunnelBuild,
        id: 223,
        expiration_ms: NOW * 1000 + 60_000,
        payload: &payload,
    };
    assert!(matches!(
        l.relay
            .request(&mut l.env, &mut l.pool, &l.link, &message)
            .await,
        Err(Error::Full)
    ));
    assert_eq!(l.relay.active(), 0);
    assert!(
        l.pool
            .reserve_transit(l.relay.local, l.link.generation(), 82)
    );
    l.pool.release_transit(82);
}

#[tokio::test]
async fn hidden_refuses_without_publication_or_relay_memory() {
    let mut l = Lab::new(None).await;
    l.request(21, false).await;
    assert_eq!(
        l.relay
            .publish(&mut l.env, l.signed, &[PEER])
            .await
            .unwrap(),
        0
    );
    assert!(l.relay.next(l.env.now()).is_none());
    assert_eq!(l.relay.shared.budget.used(Class::Relay), 0);
    assert_eq!((l.relay.active(), l.relay.stats.refused), (0, 1));
    l.relay.begin_stop(l.env.now());
    assert!(l.relay.stopped());
}

#[tokio::test]
async fn publish_signed_record_and_drain_only_to_operator_limit() {
    let policy = Options {
        max_tunnels: 1,
        stop_after: Duration::from_secs(12),
        ..Default::default()
    };
    let mut l = Lab::new(Some(policy)).await;
    assert_eq!(
        l.relay
            .publish(&mut l.env, l.signed.clone(), &[PEER])
            .await
            .unwrap(),
        1
    );
    assert!(!l.relay.publication_due(l.env.now()));
    assert!(l.relay.publication_due(l.env.now() + REFRESH));
    l.relay.send(&l.env, &mut l.link).unwrap();
    let publication = l.link.writes.pop().unwrap();
    let msg = Message::parse(Header::Short, &publication, 4096).unwrap();
    let mut record = [0; crate::ROUTER_INFO_MAX];
    assert_eq!(
        weaver_i2p_proto::router_store::decode(&msg, &mut record)
            .unwrap()
            .verify()
            .unwrap()
            .wire(),
        l.signed
    );
    let retry = l.env.now() + Duration::from_secs(60);
    assert!(l.relay.publication_due(retry));
    let mut payload = [0; 12];
    let status = |bytes| Message {
        kind: MessageType::DeliveryStatus,
        id: 111,
        expiration_ms: NOW * 1000 + 10_000,
        payload: bytes,
    };
    assert!(
        !l.relay
            .acknowledge(&l.env, &l.link, &status(&[0; 12]))
            .unwrap()
    );
    payload[..4].copy_from_slice(&msg.payload[33..37]);
    assert!(
        l.relay
            .acknowledge(&l.env, &l.link, &status(&payload))
            .unwrap()
    );
    assert!(
        !l.relay
            .acknowledge(&l.env, &l.link, &status(&payload))
            .unwrap()
    );
    assert!(!l.relay.publication_due(retry));
    let direct = l.relay.shared.metrics.direct_directory.read();
    assert_eq!(direct.queued, publication.len() as u64);
    assert_eq!(
        direct.received,
        (Header::Short.size() + payload.len()) as u64
    );
    assert_eq!(l.relay.shared.metrics.transit.read().received, 0);
    l.request(71, true).await;
    l.request(72, false).await;
    l.relay.begin_stop(l.env.now());
    assert!(!l.relay.publication_due(l.env.now() + REFRESH));
    l.request(73, false).await;
    l.sim.advance(Duration::from_secs(11));
    l.relay.tick(&mut l.pool, l.env.now());
    assert_eq!(l.relay.active(), 1);
    l.sim.advance(Duration::from_secs(1));
    l.relay.tick(&mut l.pool, l.env.now());
    assert!(l.relay.stopped());
    assert!(
        l.pool
            .reserve_transit(l.relay.local, l.link.generation(), 71)
    );
}

#[tokio::test]
async fn pressure_drops_transit_before_own_and_control_keeps_priority() {
    let mut l = Lab::new(Some(Options::default())).await;
    l.request(7, true).await;
    // Start the transit saturation check after the build debit refills.
    l.sim.advance(Duration::from_secs(1));
    let now = l.env.now();
    let relay = &mut l.relay;
    let initial = relay.shared.metrics.transit.read();
    let payload = [0; 12];
    let encode = |id| {
        Bytes::from(
            Message {
                kind: MessageType::DeliveryStatus,
                id,
                expiration_ms: NOW * 1000 + 10_000,
                payload: &payload,
            }
            .encode(Header::Short, 1024)
            .unwrap(),
        )
    };
    let ttl = Duration::from_secs(10);
    for n in 9..13 {
        let peer = RouterHash::new([n; 32]);
        for _ in 0..64 {
            relay
                .queues
                .push(
                    now,
                    Priority::Transit,
                    peer,
                    Bytes::from(vec![0; 1037]),
                    ttl,
                )
                .unwrap();
        }
        assert!(matches!(
            relay
                .queues
                .push(now, Priority::Transit, peer, encode(3), ttl),
            Err(Error::Full)
        ));
    }
    assert!(matches!(
        relay.queues.push(
            now,
            Priority::Transit,
            RouterHash::new([13; 32]),
            encode(3),
            ttl
        ),
        Err(Error::Full)
    ));
    relay.enqueue(&l.env, PEER, false, encode(2)).unwrap();
    relay.enqueue(&l.env, PEER, true, encode(1)).unwrap();
    for _ in 0..3 {
        assert!(relay.send(&l.env, &mut l.link).unwrap());
    }
    assert_eq!(l.link.writes[0], encode(1));
    assert_eq!(l.link.writes[1], encode(2));
    while let Some((_, peer)) = relay.next(now) {
        l.link.remote = Some(peer);
        assert!(relay.send(&l.env, &mut l.link).unwrap());
    }
    l.link.remote = None;
    assert_eq!(relay.stats.sent, 1037);
    assert_eq!(relay.stats.dropped, 255);
    let transit = relay.shared.metrics.transit.read();
    assert_eq!(transit.queued - initial.queued, 256 * 1037);
    assert_eq!(transit.discarded - initial.discarded, 255 * 1037);
    l.sim.advance(Duration::from_secs(1));
    l.link.busy = true;
    relay
        .queues
        .push(l.env.now(), Priority::Transit, PEER, encode(3), ttl)
        .unwrap();
    relay.send(&l.env, &mut l.link).unwrap();
    assert_eq!(relay.stats.dropped, 256);
    assert_eq!(
        relay.shared.metrics.transit.read().discarded - transit.discarded,
        encode(3).len() as u64
    );
    l.sim.advance(LIFE);
    relay.tick(&mut l.pool, l.env.now());
    assert_eq!(relay.active(), 0);
}

// Transits and the traffic queued for them are given back once the
// tunnels expire and the queue drains: every class returns to what the
// quiet relay held.
#[tokio::test]
async fn a_relay_whose_transits_expired_holds_its_idle_bytes_again() {
    let mut l = Lab::new(Some(Options::default())).await;
    let budget = l.relay.shared.budget.clone();
    let used = || Class::ALL.map(|class| budget.used(class));
    let idle = used();
    for id in 7..11 {
        l.request(id, true).await;
    }
    let now = l.env.now();
    for n in 9..13 {
        for _ in 0..16 {
            (l.relay.queues)
                .push(
                    now,
                    Priority::Transit,
                    RouterHash::new([n; 32]),
                    Bytes::from(vec![0; 1037]),
                    Duration::from_secs(10),
                )
                .unwrap();
        }
    }
    let grown = used();
    assert!(grown[Class::Relay as usize] > idle[Class::Relay as usize]);
    assert_eq!(l.relay.active(), 4);
    l.sim.advance(LIFE);
    l.relay.tick(&mut l.pool, l.env.now());
    assert_eq!(l.relay.active(), 0);
    // The build filter keeps its array until a window after it stopped.
    while let Some(at) = l.relay.duplicate.next_release() {
        l.sim.advance(at.saturating_duration_since(l.env.now()));
        l.relay.tick(&mut l.pool, l.env.now());
    }
    assert_eq!(used(), idle);
}
