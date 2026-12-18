// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    RouteKey, RouterHash,
    sim::{SimEnv, Simulation},
};
use std::task::{Context, Waker};
use weaver_i2p_proto::i2np::{Header, Message, MessageType};

const NOW: u32 = 1_800_000_000;

struct Fixture {
    pump: Pump<SimEnv>,
    port: Port,
    sim: Simulation,
    budget: Budget,
    _caps: watch::Sender<Capabilities>,
    _handle: AddressHandle,
}

fn lease(expires: u32) -> [Lease; 1] {
    [Lease {
        gateway: RouterHash::new([3; 32]),
        tunnel: 2,
        expires,
    }]
}

impl Fixture {
    async fn new() -> Self {
        let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(u64::from(NOW)));
        let budget = Budget::new(64).unwrap();
        let (_caps, rx) = watch::channel(Capabilities {
            generation: Generation(3),
            route: Some(RouteKey([1; 32])),
            ipv4: None,
            ipv6: None,
        });
        let (router, mut opens) = RouterHandle::bind(budget.clone(), rx, Generation(3), 1).unwrap();
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        let mut opening = Box::pin(router.open_address(Options::default()));
        assert!(
            opening
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let (mut pump, port) = Pump::start(
            opens.recv().await.unwrap(),
            sim.env(83),
            &router,
            workers,
            Arc::default(),
        )
        .await
        .unwrap();
        pump.crypto
            .as_mut()
            .unwrap()
            .publish(&lease(NOW + 600), NOW)
            .unwrap();
        pump.event(Input::Published).await.unwrap();
        let _handle = opening.await.unwrap();
        Self {
            pump,
            port,
            sim,
            budget,
            _caps,
            _handle,
        }
    }
    async fn dial(&mut self, peer: DestHash) -> oneshot::Receiver<Result<Stream>> {
        let (reply, rx) = oneshot::channel();
        self.pump
            .command(
                Command::Connect {
                    peer,
                    port: 9,
                    reply,
                },
                NOW,
            )
            .await
            .unwrap();
        rx
    }
}

#[tokio::test]
async fn unreadable_packets_never_count_as_stream_traffic() {
    let mut f = Fixture::new().await;
    let wire = || {
        crate::tunnels::Standard::encode(Message {
            kind: MessageType::Garlic,
            id: 1,
            expiration_ms: u64::from(NOW) * 1000,
            payload: &[0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0],
        })
        .unwrap()
    };
    let len = wire().len();
    let packet = || Input::Packet(wire(), f.budget.charge(Class::Reassembly, len).unwrap());
    let baseline = f.budget.used(Class::Reassembly);
    for _ in 0..9 {
        f.port.input.try_send(packet()).unwrap();
    }
    f.port.input.try_send(Input::Published).unwrap();
    f.port.input.try_send(packet()).unwrap();
    f.pump.event(packet()).await.unwrap();
    assert_eq!(f.pump.counts.unclassified.read().discarded, 8 * len as u64);
    assert_eq!(f.budget.used(Class::Reassembly), baseline + 3 * len);
    let next = f.pump.input.try_recv().unwrap();
    f.pump.event(next).await.unwrap();
    assert_eq!(f.pump.counts.unclassified.read().discarded, 10 * len as u64);
    assert!(matches!(
        f.pump.buffered.pop_front(),
        Some(Input::Published)
    ));
    assert!(matches!(f.pump.input.try_recv(), Ok(Input::Packet(..))));
    assert_eq!(f.budget.used(Class::Reassembly), baseline);
    assert_eq!(f.pump.counts.streams.read().received, 0);
    assert_eq!(f.pump.counts.directory.read().received, 0);
}

#[tokio::test]
async fn rejected_renewal_preserves_address_and_accepts_the_next_lease() {
    let mut f = Fixture::new().await;
    let previous = f.pump.crypto.as_ref().unwrap().local.clone();
    f.pump.event(Input::Leases(Vec::new())).await.unwrap();
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Store(record)) if record.is_empty()));
    assert_eq!(f.pump.crypto.as_ref().unwrap().local, previous);
    f.pump
        .event(Input::Leases(lease(NOW + 500).to_vec()))
        .await
        .unwrap();
    assert!(
        matches!(f.port.out.try_recv(), Ok(Out::Store(record)) if !record.is_empty() && record != previous)
    );
    assert!(f._handle.local().is_ok());
}

#[tokio::test]
async fn stalled_lookup_coalesces_dials_and_expiry_returns_every_slot() {
    let mut f = Fixture::new().await;
    let peer = DestHash::new([4; 32]);
    let mut replies = Vec::new();
    for _ in 0..PENDING {
        replies.push(f.dial(peer).await);
    }
    assert!(matches!(f.port.out.try_recv(),Ok(Out::Lookup(h)) if h==peer));
    assert!(f.port.out.try_recv().is_err());
    assert!(matches!(f.dial(peer).await.await, Ok(Err(Error::Busy))));
    f.sim.advance(DIAL_TIMEOUT);
    f.pump.expire_dials(f.pump.env.as_ref().unwrap().now());
    assert_eq!(f.pump.queued, 0);
    assert!(f.pump.waiting.is_empty());
    for rx in replies {
        assert!(matches!(rx.await, Ok(Err(Error::Unreachable))));
    }
    let retry = f.dial(peer).await;
    assert!(matches!(f.port.out.try_recv(),Ok(Out::Lookup(h)) if h==peer));
    f.pump
        .event(Input::Lookup(peer, Err(Error::Unreachable)))
        .await
        .unwrap();
    assert!(matches!(retry.await, Ok(Err(Error::Unreachable))));
}

#[tokio::test]
async fn batching_preserves_seeded_packet_order_and_link_charges() {
    for batch in [true, false] {
        let mut f = Fixture::new().await;
        let mut dials = Vec::new();
        let mut items = Vec::new();
        let mut expected = Vec::new();
        for seed in 311..315 {
            let keys = Keys::generate(&mut f.sim.env(seed)).unwrap();
            let wire = keys.sign(&lease(NOW + 600), NOW).unwrap();
            let record = weaver_i2p_proto::lease::LeaseSet::parse(&wire)
                .unwrap()
                .verify(NOW)
                .unwrap();
            f.pump
                .crypto
                .as_mut()
                .unwrap()
                .cache
                .insert(&f.budget, &record, NOW)
                .unwrap();
            dials.push(f.dial(keys.hash).await);
            let item = f.pump.next_stream().await.unwrap().unwrap();
            expected.push((
                keys.hash,
                item.0.data.clone(),
                Crypto::new(keys, f.budget.clone()).unwrap(),
            ));
            items.push(item);
        }
        let before = f.budget.used(Class::Links);
        if batch {
            f.pump.send_batch(items).await.unwrap();
        } else {
            for (item, path) in items {
                f.pump
                    .transmit_on(item.peer, Some(item), path)
                    .await
                    .unwrap();
            }
        }
        let charged = f.budget.used(Class::Links) - before;
        let mut bytes = 0;
        for (peer, data, mut receiver) in expected {
            let Out::Packet(packet, _) = f.port.out.try_recv().unwrap() else {
                panic!("missing packet")
            };
            assert_eq!(packet.peer, peer);
            assert_eq!(packet.gateway, lease(NOW + 600)[0]);
            bytes += packet.wire.len();
            let message = Message::parse(Header::Standard, &packet.wire, 65535).unwrap();
            assert_eq!(receiver.receive(message, NOW).unwrap().data, [data]);
        }
        assert_eq!(charged, bytes);
        assert_eq!(f.budget.used(Class::Links), before);
    }
}

#[tokio::test]
async fn stream_path_can_only_override_the_gateway_with_a_current_signed_lease() {
    let mut f = Fixture::new().await;
    let keys = Keys::generate(&mut f.sim.env(311)).unwrap();
    let first = lease(NOW + 600)[0];
    let second = Lease { tunnel: 3, ..first };
    let wire = keys.sign(&[first, second], NOW).unwrap();
    let record = weaver_i2p_proto::lease::LeaseSet::parse(&wire)
        .unwrap()
        .verify(NOW)
        .unwrap();
    let crypto = f.pump.crypto.as_mut().unwrap();
    crypto.cache.insert(&f.budget, &record, NOW).unwrap();
    let via = crate::tunnels::TunnelId::fixture(123);
    for requested in [first, second, Lease { tunnel: 4, ..first }] {
        let path = crate::streaming::Path {
            via,
            lease: requested,
        };
        f.pump
            .transmit_on(keys.hash, None, Some(path))
            .await
            .unwrap();
        let Out::Packet(packet, _) = f.port.out.try_recv().unwrap() else {
            panic!("missing garlic packet")
        };
        assert!(packet.via == Some(via));
        if requested.tunnel == 4 {
            assert!([first, second].contains(&packet.gateway));
        } else {
            assert_eq!(packet.gateway, requested);
        }
    }
}

#[tokio::test]
async fn expired_lease_refreshes_once_and_deferred_send_survives_control_pressure() {
    let mut f = Fixture::new().await;
    let keys = Keys::generate(&mut f.sim.env(311)).unwrap();
    let first = keys.sign(&lease(NOW + 60), NOW).unwrap();
    let record = weaver_i2p_proto::lease::LeaseSet::parse(&first)
        .unwrap()
        .verify(NOW)
        .unwrap();
    f.pump
        .crypto
        .as_mut()
        .unwrap()
        .cache
        .insert(&f.budget, &record, NOW)
        .unwrap();
    f.sim.advance(Duration::from_secs(60));
    for _ in 0..2 {
        f.pump.transmit(keys.hash, None).await.unwrap();
    }
    assert!(matches!(f.port.out.try_recv(),Ok(Out::Lookup(h)) if h==keys.hash));
    assert!(f.port.out.try_recv().is_err());
    let now = NOW + 60;
    let wire = keys.sign(&lease(now + 600), now).unwrap();
    let charge = f.budget.charge(Class::Directory, 2304).unwrap();
    let checked = Validated::verify(keys.hash, &wire, now, charge).unwrap();
    let hold = f
        .budget
        .charge(
            Class::Control,
            f.budget.limit(Class::Control) - f.budget.used(Class::Control),
        )
        .unwrap();
    let mut event = Box::pin(
        f.pump
            .event(Input::Lookup(keys.hash, Ok(Box::new(checked)))),
    );
    assert!(
        event
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    drop(hold);
    event.await.unwrap();
    assert!(f.pump.refresh.is_empty());
    assert!(matches!(f.port.out.try_recv(),Ok(Out::Packet(packet,_)) if packet.peer==keys.hash));
    assert!(f.port.out.try_recv().is_err());
}
