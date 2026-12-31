// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::driver::metrics::Discard;
use crate::events::{Event, Stream};
use crate::{
    RouteKey, RouterHash,
    sim::{SimEnv, Simulation},
};
use std::{
    task::{Context, Waker},
    time::UNIX_EPOCH,
};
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
        Self::with_budget(Budget::new(64).unwrap()).await
    }

    async fn with_budget(budget: Budget) -> Self {
        let (mut pump, port, sim, _caps, opening) = Self::opening(budget.clone()).await;
        pump.crypto
            .as_mut()
            .unwrap()
            .publish(&lease(NOW + 600), NOW)
            .unwrap();
        pump.opened().unwrap();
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

    /// A started pump whose open has not been answered.
    async fn opening(
        budget: Budget,
    ) -> (
        Pump<SimEnv>,
        Port,
        Simulation,
        watch::Sender<Capabilities>,
        Pin<Box<dyn Future<Output = Result<AddressHandle>>>>,
    ) {
        let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(u64::from(NOW)));
        let (_caps, rx) = watch::channel(Capabilities {
            generation: Generation(3),
            route: Some(RouteKey([1; 32])),
            ipv4: None,
            ipv6: None,
        });
        let (router, mut opens) = RouterHandle::bind(budget.clone(), rx, Generation(3), 1).unwrap();
        let workers = Arc::new(Workers::new(budget.clone()).unwrap());
        let opener = router.clone();
        let mut opening: Pin<Box<dyn Future<Output = Result<AddressHandle>>>> =
            Box::pin(async move { opener.open_address(Options::default()).await });
        assert!(
            opening
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let (pump, port) = Pump::start(
            opens.recv().await.unwrap(),
            sim.env(83),
            &router,
            workers,
            Arc::default(),
        )
        .await
        .unwrap();
        (pump, port, sim, _caps, opening)
    }
    /// The peer reads our opening, the packet next out, and answers it.
    async fn answer(&mut self, remote: &mut Crypto, seed: u64) -> Vec<bytes::Bytes> {
        let data = self.deliver(remote);
        self.reply_to(remote, seed).await;
        data
    }

    /// The peer reads the packet next out.
    fn deliver(&mut self, remote: &mut Crypto) -> Vec<bytes::Bytes> {
        let Ok(Out::Packet(packet, _)) = self.port.out.try_recv() else {
            panic!("missing packet")
        };
        let now = seconds(self.pump.env.as_ref().unwrap()).unwrap();
        remote.receive(packet.wire.message(), now).unwrap().data
    }

    /// The peer's garlic, with nothing for a stream, reaches the pump.
    async fn reply_to(&mut self, remote: &mut Crypto, seed: u64) {
        let mut env = self.sim.env(seed);
        let now = seconds(&env).unwrap();
        let us = self.pump.crypto.as_ref().unwrap().keys.hash;
        let sent = remote.send(&mut env, us, None, now).unwrap();
        let wire = crate::tunnels::Standard::encode(sent.wire.message()).unwrap();
        let charge = self.budget.charge(Class::Reassembly, wire.len()).unwrap();
        self.pump.event(Input::Packet(wire, charge)).await.unwrap();
        // What the reply itself draws is read, so the next is the caller's.
        while let Ok(Out::Packet(packet, _)) = self.port.out.try_recv() {
            remote.receive(packet.wire.message(), now).unwrap();
        }
    }

    async fn dial(&mut self, peer: DestHash) -> Caller {
        let (reply, rx) = oneshot::channel();
        let (waiting, gone) = oneshot::channel();
        self.pump
            .command(
                Command::Connect {
                    peer,
                    port: 9,
                    caller: weaver_i2p_proto::session::Caller::SHARED,
                    first: bytes::Bytes::new(),
                    reply,
                    gone,
                },
                NOW,
            )
            .await
            .unwrap();
        Caller {
            answer: rx,
            _waiting: waiting,
        }
    }
}

// A dial's caller: dropping it is the caller leaving.
struct Caller {
    answer: oneshot::Receiver<Result<Opened>>,
    _waiting: oneshot::Sender<()>,
}

impl std::future::IntoFuture for Caller {
    type Output = std::result::Result<Result<Opened>, oneshot::error::RecvError>;
    type IntoFuture = Pin<Box<dyn Future<Output = Self::Output>>>;
    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let _waiting = self._waiting;
            self.answer.await
        })
    }
}

#[tokio::test]
async fn driver_queues_keep_their_reservation_after_the_pump_exits() {
    let f = Fixture::new().await;
    drop(f.pump);
    let retained = f.budget.used(Class::Control);
    drop(f.port);
    assert_eq!(retained - f.budget.used(Class::Control), PUMP_BYTES);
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
    f.port
        .input
        .try_send(Input::Lookup(f.port.owner, Err(Error::Unreachable)))
        .unwrap();
    f.port.input.try_send(packet()).unwrap();
    f.pump.event(packet()).await.unwrap();
    assert_eq!(f.pump.counts.unclassified.read().discarded, 8 * len as u64);
    assert_eq!(f.budget.used(Class::Reassembly), baseline + 3 * len);
    let next = f.pump.input.try_recv().unwrap();
    f.pump.event(next).await.unwrap();
    assert_eq!(f.pump.counts.unclassified.read().discarded, 10 * len as u64);
    // A tag no session holds, too short to open one.
    let discards = f.pump.counts.unclassified.discards();
    assert_eq!(discards.messages(Discard::NoSession), 10);
    assert_eq!(discards.bytes(Discard::NoSession), 10 * len as u64);
    assert!(matches!(
        f.pump.buffered.pop_front(),
        Some(Input::Lookup(..))
    ));
    assert!(matches!(f.pump.input.try_recv(), Ok(Input::Packet(..))));
    assert_eq!(f.budget.used(Class::Reassembly), baseline);
    assert_eq!(f.pump.counts.streams.read().received, 0);
    assert_eq!(f.pump.counts.directory.read().received, 0);
}

#[tokio::test]
async fn an_open_is_answered_once_its_first_signed_store_is_sent_and_never_before() {
    let budget = Budget::new(64).unwrap();
    let (mut pump, mut port, _sim, _caps, mut opening) = Fixture::opening(budget).await;
    let mut cx = Context::from_waker(Waker::noop());
    // No lease set yet: nothing to answer with.
    pump.apply_leases().await.unwrap();
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    // A set that cannot be signed stores nothing, so the open still waits.
    port.renew(Vec::new()).unwrap();
    pump.apply_leases().await.unwrap();
    assert!(matches!(port.out.try_recv(), Ok(Out::Store(1, None))));
    assert!(opening.as_mut().poll(&mut cx).is_pending());
    assert!(pump.reply.is_some());
    // The first signed store goes to the transport and the open is
    // answered with it: no floodfill has acknowledged anything.
    port.renew(lease(NOW + 600).to_vec()).unwrap();
    pump.apply_leases().await.unwrap();
    assert!(matches!(port.out.try_recv(), Ok(Out::Store(2, Some(_)))));
    assert!(pump.reply.is_none());
    let handle = opening.await.unwrap();
    assert_eq!(
        handle.local().unwrap().0,
        &pump.crypto.as_ref().unwrap().keys.destination[..]
    );
}

#[tokio::test]
async fn rejected_renewal_preserves_address_and_accepts_the_next_lease() {
    let mut f = Fixture::new().await;
    let previous = f.pump.crypto.as_ref().unwrap().local.clone();
    f.port.renew(Vec::new()).unwrap();
    f.pump.apply_leases().await.unwrap();
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Store(1, None))));
    assert_eq!(f.pump.crypto.as_ref().unwrap().local, previous);
    f.port.renew(lease(NOW + 500).to_vec()).unwrap();
    f.pump.apply_leases().await.unwrap();
    assert!(
        matches!(f.port.out.try_recv(), Ok(Out::Store(2, Some(record))) if !record.is_empty() && record != previous)
    );
    assert!(f._handle.local().is_ok());
}

#[tokio::test]
async fn publication_burst_retries_only_the_last_set_when_the_clock_catches_up() {
    let mut f = Fixture::new().await;
    let leases = |tunnel| {
        let mut set = lease(NOW + 600);
        set[0].tunnel = tunnel;
        set.to_vec()
    };
    for tunnel in 1..=17 {
        f.port.renew(leases(tunnel)).unwrap();
        f.pump.apply_leases().await.unwrap();
        if tunnel == 17 {
            assert!(f.pump.renewal.is_some());
            assert!(f.port.out.try_recv().is_err());
            break;
        }
        let Out::Store(revision, Some(wire)) = f.port.out.try_recv().unwrap() else {
            panic!()
        };
        assert_eq!(revision, u64::from(tunnel));
        let record = weaver_i2p_proto::lease::LeaseSet::parse(&wire)
            .unwrap()
            .verify(NOW)
            .unwrap();
        assert_eq!(record.leases().next().unwrap().tunnel, tunnel);
        assert_eq!(record.published(), NOW + tunnel);
    }
    f.port.renew(leases(18)).unwrap();
    f.port.renew(leases(19)).unwrap();
    f.sim.advance(Duration::from_secs(1));
    let out = tokio::select! {
        _ = f.pump.drive() => panic!("unexpected closure"),
        out = f.port.out.recv() => out.unwrap(),
    };
    let Out::Store(19, Some(wire)) = out else {
        panic!()
    };
    let record = weaver_i2p_proto::lease::LeaseSet::parse(&wire)
        .unwrap()
        .verify(NOW + 1)
        .unwrap();
    assert_eq!(record.leases().next().unwrap().tunnel, 19);
    assert_eq!(record.published(), NOW + 17);
}

// The pending table holds the address's share of the Control bytes held
// for dials. One more is refused at once; the pending ones are untouched,
// and expiry answers every one and frees its charge.
#[tokio::test]
async fn stalled_lookup_coalesces_dials_and_expiry_returns_every_slot() {
    let mut f = Fixture::new().await;
    let peer = DestHash::new([4; 32]);
    let limit = f.budget.dials_per_address();
    let before = f.budget.used(Class::Control);
    let mut replies = Vec::new();
    for _ in 0..limit {
        replies.push(f.dial(peer).await);
    }
    let held = f.budget.used(Class::Control) - before;
    let tables = f.pump.lookup_tables.bytes();
    assert_eq!(tables, f.pump.lookup_bytes(None));
    assert_eq!(held, limit * DIAL_BYTES + tables);
    const { assert!(DIAL_BYTES <= 1024) };
    assert!(matches!(f.port.out.try_recv(),Ok(Out::Lookup(h)) if h==peer));
    assert!(f.port.out.try_recv().is_err());
    assert!(matches!(f.dial(peer).await.await, Ok(Err(Error::Busy))));
    assert_eq!(f.pump.dials.len(), limit);
    f.sim.advance(DIAL_TIMEOUT);
    f.pump.expire_dials(f.pump.env.as_ref().unwrap().now());
    assert!(f.pump.dials.is_empty());
    assert!(f.pump.deadlines.is_empty());
    // The lookup still out keeps its entry, with no dial, until answered.
    assert!(f.pump.looking[&peer].dials.is_empty());
    assert_eq!(
        f.budget.used(Class::Control),
        before + f.pump.lookup_tables.bytes()
    );
    for rx in replies {
        assert!(matches!(rx.await, Ok(Err(Error::Open(Unreached::NoReply)))));
    }
    // The lookup still out answers into an empty wait, and the next dial
    // asks again.
    f.pump
        .event(Input::Lookup(peer, Err(Error::Unreachable)))
        .await
        .unwrap();
    assert!(f.pump.looking.is_empty());
    assert_eq!(f.budget.used(Class::Control), before);
    let retry = f.dial(peer).await;
    assert!(matches!(f.port.out.try_recv(),Ok(Out::Lookup(h)) if h==peer));
    f.pump
        .event(Input::Lookup(peer, Err(Error::Unreachable)))
        .await
        .unwrap();
    assert!(matches!(retry.await, Ok(Err(Error::Unreachable))));
}

// Lookups go out at most the address's lookup limit at a time; the rest
// wait in arrival order and go out as answers come back.
#[tokio::test]
async fn lookups_beyond_the_window_wait_in_order() {
    let mut f = Fixture::new().await;
    let window = f.budget.lookups_per_address();
    let peer = |n: usize| {
        let mut hash = [7; 32];
        hash[..8].copy_from_slice(&(n as u64).to_be_bytes());
        DestHash::new(hash)
    };
    let mut callers = Vec::new();
    let mut sent = Vec::new();
    for n in 0..window + 2 {
        callers.push(f.dial(peer(n)).await);
        // The transport takes each lookup as it goes out.
        while let Ok(out) = f.port.out.try_recv() {
            match out {
                Out::Lookup(h) => sent.push(h),
                _ => panic!("only lookups go out"),
            }
        }
    }
    assert_eq!(sent, (0..window).map(peer).collect::<Vec<_>>());
    assert_eq!(f.pump.lookups, window);
    // A caller that leaves while queued gives up its turn.
    drop(callers.remove(window));
    let left = loop {
        let id = f.pump.gone.next().await.unwrap();
        if f.pump.dials.contains_key(&id) {
            break id;
        }
    };
    f.pump.end(left);
    f.pump
        .event(Input::Lookup(peer(0), Err(Error::Unreachable)))
        .await
        .unwrap();
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == peer(window + 1)));
    assert!(f.port.out.try_recv().is_err());
    assert!(matches!(
        callers.remove(0).await,
        Ok(Err(Error::Unreachable))
    ));
    assert_eq!(f.pump.lookups, window);
}

// A dial that ends while its lookup waits takes its destination's entry
// and turn with it, or only itself from a lookup already out; the tables
// stay as large as the live dials, and their charge follows them.
#[tokio::test]
async fn a_dial_that_ends_while_its_lookup_waits_leaves_no_entry_or_turn() {
    let mut f = Fixture::new().await;
    let window = f.budget.lookups_per_address();
    let peer = |n: usize| {
        let mut hash = [9; 32];
        hash[..8].copy_from_slice(&(n as u64).to_be_bytes());
        DestHash::new(hash)
    };
    let start = f.budget.used(Class::Control);
    let mut held = Vec::new();
    for n in 0..window {
        held.push(f.dial(peer(n)).await);
        // The transport takes each lookup as it goes out.
        while f.port.out.try_recv().is_ok() {}
    }
    assert_eq!(f.pump.lookups, window);
    let cycle = async |f: &mut Fixture, peer: DestHash| {
        drop(f.dial(peer).await);
        let id = f.pump.gone.next().await.unwrap();
        f.pump.end(id);
    };
    cycle(&mut f, peer(window)).await;
    cycle(&mut f, peer(0)).await;
    let after_one = f.budget.used(Class::Control);
    for n in 1..500 {
        cycle(&mut f, peer(window + n)).await;
        cycle(&mut f, peer(0)).await;
    }
    assert!(f.port.out.try_recv().is_err());
    assert_eq!(f.pump.looking.len(), window);
    assert_eq!(f.pump.looking[&peer(0)].dials.len(), 1);
    assert_eq!(f.pump.turns.queued, 0);
    assert!(f.pump.turns.queues.len() <= 1);
    assert_eq!(f.budget.used(Class::Control), after_one);
    assert_eq!(f.pump.lookup_tables.bytes(), f.pump.lookup_bytes(None));
    // The answers end the lookups out; the tables give their bytes back.
    for n in 0..window {
        f.pump
            .event(Input::Lookup(peer(n), Err(Error::Unreachable)))
            .await
            .unwrap();
    }
    for caller in held {
        assert!(matches!(caller.await, Ok(Err(Error::Unreachable))));
    }
    assert!(f.pump.looking.is_empty() && f.pump.turns.queues.is_empty());
    assert_eq!(f.pump.lookup_tables.bytes(), 0);
    assert_eq!(f.budget.used(Class::Control), start);
}

// A dial whose lookup tables cannot be charged is refused, and nothing of
// it is left in them.
#[tokio::test]
async fn a_dial_whose_lookup_entry_cannot_be_charged_is_refused_and_leaves_nothing() {
    let mut f = Fixture::new().await;
    let peer = DestHash::new([5; 32]);
    let free = f.budget.general_limit(Class::Control) - f.budget.used(Class::Control);
    let fill = f.budget.charge(Class::Control, free - DIAL_BYTES).unwrap();
    assert!(matches!(f.dial(peer).await.await, Ok(Err(Error::Busy))));
    assert!(f.pump.dials.is_empty() && f.pump.looking.is_empty());
    assert!(f.pump.turns.queues.is_empty());
    assert!(f.port.out.try_recv().is_err());
    drop(fill);
    let _caller = f.dial(peer).await;
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == peer));
}

#[tokio::test]
async fn batching_preserves_seeded_packet_order_and_link_charges() {
    let mut reference = Vec::new();
    for batch in [false, true] {
        let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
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
            let peer = keys.hash;
            // Remote endpoints own their own packet reserves.
            let mut receiver = Crypto::new(keys, Budget::configured(64).unwrap()).unwrap();
            // Mix established sessions and new handshakes in the same batch.
            if seed < 313 {
                receiver.publish(&lease(NOW + 600), NOW).unwrap();
                let sender = f.pump.crypto.as_mut().unwrap();
                let env = f.pump.env.as_mut().unwrap();
                let open = sender.send(env, peer, None, NOW).unwrap();
                receiver.receive(open.wire.message(), NOW).unwrap();
                let reply = receiver.send(env, sender.keys.hash, None, NOW).unwrap();
                sender.receive(reply.wire.message(), NOW).unwrap();
                assert!(sender.can_seal_inline(peer, NOW));
            }
            expected.push((peer, item.0.data.clone(), receiver));
            items.push(item);
        }
        // Both forms of sealed output charge the class only while the frames
        // of one more largest packet stay free.
        let frames = f.budget.general_limit(Class::Links)
            - f.budget.used(Class::Links)
            - crate::budget::PACKET_FRAMES
            - 64 * 1024;
        let _full = f.budget.charge(Class::Links, frames).unwrap();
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
        assert!(f.budget.free(Class::Links) >= crate::budget::PACKET_FRAMES);
        let mut bytes = 0;
        let mut packets = Vec::new();
        for (peer, data, mut receiver) in expected {
            let Out::Packet(packet, _) = f.port.out.try_recv().unwrap() else {
                panic!("missing packet")
            };
            assert_eq!(packet.peer, peer);
            assert_eq!(packet.gateway, lease(NOW + 600)[0]);
            bytes += packet.wire.len();
            let message = Message::parse(Header::Standard, &packet.wire, 65535).unwrap();
            let received = receiver.receive(message, NOW).unwrap();
            assert_eq!(received.data, [data]);
            // Hybrid encapsulation has independent randomness. Compare the
            // authenticated bytes, selected path and wire size across runs.
            packets.push((
                packet.peer,
                packet.gateway,
                packet.wire.len(),
                received.data,
            ));
        }
        if batch {
            assert_eq!(reference, packets);
        } else {
            reference = packets;
        }
        assert_eq!(charged, bytes);
        assert_eq!(f.budget.used(Class::Links), before);
    }
}

// A sealed packet that finds Links short waits under a Control charge of
// its own size, and is dropped as lost when Control cannot hold it either.
#[tokio::test]
async fn a_sealed_packet_waiting_for_links_is_charged_to_control() {
    for control in [true, false] {
        let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
        let keys = Keys::generate(&mut f.sim.env(311)).unwrap();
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
        let _caller = f.dial(keys.hash).await;
        let (item, path) = f.pump.next_stream().await.unwrap().unwrap();
        let links = f
            .budget
            .charge(Class::Links, f.budget.free(Class::Links))
            .unwrap();
        let held = (!control).then(|| {
            f.budget
                .charge(Class::Control, f.budget.free(Class::Control))
                .unwrap()
        });
        let packet = Pump::seal(
            f.pump.crypto.as_mut().unwrap(),
            f.pump.env.as_mut().unwrap(),
            NOW,
            item.peer,
            Some(item),
            path,
        )
        .unwrap();
        let len = packet.wire.len();
        let idle = f.budget.used(Class::Control);
        let mut cx = Context::from_waker(Waker::noop());
        let mut send = Box::pin(f.pump.enqueue(packet));
        let first = send.as_mut().poll(&mut cx);
        if control {
            assert!(first.is_pending());
            assert_eq!(f.budget.used(Class::Control), idle + len);
            drop(links);
            send.await.unwrap();
            assert_eq!(f.budget.used(Class::Control), idle);
            assert!(matches!(f.port.out.try_recv(), Ok(Out::Packet(..))));
        } else {
            assert!(matches!(first, std::task::Poll::Ready(Ok(()))));
            drop(send);
            assert_eq!(f.budget.used(Class::Control), idle);
            assert!(f.port.out.try_recv().is_err());
            drop((links, held));
        }
    }
}

#[tokio::test]
async fn paced_packets_require_the_exact_current_signed_lease() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let first = lease(NOW + 600)[0];
    let second = Lease { tunnel: 3, ..first };
    let mut remote = remote_peer_on(&mut f, 311, &[first, second]);
    let peer = remote.keys.hash;
    f.pump.transmit(peer, None).await.unwrap();
    f.answer(&mut remote, 312).await;
    let via = crate::tunnels::TunnelId::fixture(123);
    f.port.outbound.send_replace(Arc::new(Offer {
        ids: vec![via],
        ..Offer::default()
    }));
    for requested in [first, second] {
        let path = crate::streaming::Path {
            via,
            lease: requested,
        };
        f.pump
            .transmit_on(peer, None, Some(Dispatch::fixture(path)))
            .await
            .unwrap();
        let Out::Packet(packet, _) = f.port.out.try_recv().unwrap() else {
            panic!("missing garlic packet")
        };
        assert!(packet.via == Some(via));
        assert_eq!(packet.gateway, requested);
        assert!(packet.receipt.is_some());
    }
    for requested in [
        Lease { tunnel: 4, ..first },
        Lease {
            expires: NOW + 1,
            ..first
        },
    ] {
        let path = crate::streaming::Path {
            via,
            lease: requested,
        };
        f.pump
            .transmit_on(peer, None, Some(Dispatch::fixture(path)))
            .await
            .unwrap();
        assert!(f.port.out.try_recv().is_err());
    }
}

// A paced packet whose path the driver withdrew is held before sealing:
// it spends no tag and is counted. Offered again, the next packet seals
// on the very next tag.
#[tokio::test]
async fn a_paced_packet_for_a_withdrawn_path_spends_no_tag() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let mut remote = remote_peer(&mut f, 402);
    let mut env = f.sim.env(403);
    let local = f.pump.crypto.as_mut().unwrap();
    let open = remote.send(&mut env, local.keys.hash, None, NOW).unwrap();
    assert!(local.receive(open.wire.message(), NOW).unwrap().reply);
    let reply = local.send(&mut env, remote.keys.hash, None, NOW).unwrap();
    remote.receive(reply.wire.message(), NOW).unwrap();
    let peer = remote.keys.hash;
    let via = crate::tunnels::TunnelId::fixture(123);
    let path = crate::streaming::Path {
        via,
        lease: lease(NOW + 600)[0],
    };
    let offer = |ids: &[crate::tunnels::TunnelId]| {
        Arc::new(Offer {
            ids: ids.to_vec(),
            ..Offer::default()
        })
    };
    let next = |f: &Fixture| f.pump.crypto.as_ref().unwrap().next_message(peer).unwrap();
    f.port.outbound.send_replace(offer(&[via]));
    let (generation, first) = next(&f);
    f.pump
        .transmit_on(peer, None, Some(Dispatch::fixture(path)))
        .await
        .unwrap();
    let Out::Packet(packet, _) = f.port.out.try_recv().unwrap() else {
        panic!("missing garlic packet")
    };
    assert!(packet.via == Some(via));
    remote.receive(packet.wire.message(), NOW).unwrap();
    assert_eq!(next(&f), (generation, first + 1));
    // Withdrawn: nothing sealed, no tag spent, counted.
    f.port.outbound.send_replace(offer(&[]));
    f.pump
        .transmit_on(peer, None, Some(Dispatch::fixture(path)))
        .await
        .unwrap();
    assert!(f.port.out.try_recv().is_err());
    assert_eq!(next(&f), (generation, first + 1));
    assert_eq!(f.pump.counts.take_held_unoffered(), 1);
    // Offered again: sealed as before, on the next tag.
    f.port.outbound.send_replace(offer(&[via]));
    f.pump
        .transmit_on(peer, None, Some(Dispatch::fixture(path)))
        .await
        .unwrap();
    let Out::Packet(packet, _) = f.port.out.try_recv().unwrap() else {
        panic!("missing garlic packet")
    };
    remote.receive(packet.wire.message(), NOW).unwrap();
    assert_eq!(next(&f), (generation, first + 2));
    assert_eq!(f.pump.counts.take_held_unoffered(), 0);
}

#[tokio::test]
async fn expired_dispatch_coalesces_lookup_without_replaying_the_old_segment() {
    let mut f = Fixture::new().await;
    let keys = Keys::generate(&mut f.sim.env(312)).unwrap();
    let first = lease(NOW + 60);
    let wire = keys.sign(&first, NOW).unwrap();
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
    let _dial = f.dial(keys.hash).await;
    let (item, _) = f.pump.next_stream().await.unwrap().unwrap();
    let token = Dispatch::fixture(crate::streaming::Path {
        via: crate::tunnels::TunnelId::fixture(123),
        lease: first[0],
    });
    f.sim.advance(Duration::from_secs(60));
    f.pump.request_refresh(keys.hash).await.unwrap();
    f.pump
        .transmit_on(keys.hash, Some(item), Some(token))
        .await
        .unwrap();
    assert_eq!(f.pump.deferred, 0);
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == keys.hash));
    assert!(f.port.out.try_recv().is_err());
    let now = NOW + 60;
    let wire = keys.sign(&lease(now + 600), now).unwrap();
    let charge = f.budget.charge(Class::Directory, wire.len()).unwrap();
    let checked = Validated::verify(keys.hash, &wire, now, charge).unwrap();
    f.pump
        .event(Input::Lookup(keys.hash, Ok(Box::new(checked))))
        .await
        .unwrap();
    assert!(f.pump.looking.is_empty());
    assert!(f.port.out.try_recv().is_err());
}

impl Fixture {
    fn remote(&mut self, seed: u64, expires: u32) -> Keys {
        let keys = Keys::generate(&mut self.sim.env(seed)).unwrap();
        let wire = keys.sign(&lease(expires), NOW).unwrap();
        let record = weaver_i2p_proto::lease::LeaseSet::parse(&wire)
            .unwrap()
            .verify(NOW)
            .unwrap();
        let crypto = self.pump.crypto.as_mut().unwrap();
        crypto.cache.insert(&self.budget, &record, NOW).unwrap();
        keys
    }

    // Opens a stream and sends its first segment `after` seconds later.
    async fn stream_send(&mut self, peer: DestHash, after: u64) {
        let _dial = self.dial(peer).await;
        let segment = self.pump.next_stream().await.unwrap().unwrap();
        self.sim.advance(Duration::from_secs(after));
        self.pump.send_batch(vec![segment]).await.unwrap();
        assert!(matches!(self.port.out.try_recv(), Ok(Out::Packet(p, _)) if p.peer == peer));
    }

    // A control packet to `peer` now, and the lease it went to.
    async fn control(&mut self, peer: DestHash) -> Option<Lease> {
        self.pump.transmit(peer, None).await.unwrap();
        match self.port.out.try_recv() {
            Ok(Out::Packet(packet, _)) => Some(packet.gateway),
            _ => None,
        }
    }
}

#[tokio::test]
async fn a_stream_near_the_lease_end_refreshes_before_it() {
    let mut f = Fixture::new().await;
    let keys = f.remote(321, NOW + 60);
    // At 50 seconds from the end, inside the 51 second lead.
    f.stream_send(keys.hash, 10).await;
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == keys.hash));
    assert!(f.port.out.try_recv().is_err());
    let now = NOW + 10;
    let wire = keys.sign(&lease(now + 600), now).unwrap();
    let charge = f.budget.charge(Class::Directory, wire.len()).unwrap();
    let checked = Validated::verify(keys.hash, &wire, now, charge).unwrap();
    f.pump
        .event(Input::Lookup(keys.hash, Ok(Box::new(checked))))
        .await
        .unwrap();
    assert!(f.pump.looking.is_empty());
    // Past the old end, sending goes on to the new leases.
    f.sim.advance(Duration::from_secs(60));
    assert_eq!(f.control(keys.hash).await.unwrap().expires, now + 600);
}

#[tokio::test]
async fn a_slow_refresh_keeps_sending_on_the_newest_lease_for_the_grace() {
    let mut f = Fixture::new().await;
    let keys = f.remote(322, NOW + 60);
    f.stream_send(keys.hash, 10).await;
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == keys.hash));
    // 30 seconds past the lease's end, the lookup still unanswered.
    f.sim.advance(Duration::from_secs(80));
    let used = f.control(keys.hash).await.unwrap();
    assert_eq!(used.gateway, lease(0)[0].gateway);
    assert_eq!(used.expires, NOW + 60 + records::GRACE);
    // Only the one lookup is in flight.
    assert!(f.port.out.try_recv().is_err());
    // Past the grace the lease is gone, and nothing is sent to it.
    f.sim
        .advance(Duration::from_secs(u64::from(records::GRACE)));
    assert!(f.control(keys.hash).await.is_none());
}

#[tokio::test]
async fn a_destination_without_a_stream_is_not_looked_up() {
    let mut f = Fixture::new().await;
    let idle = f.remote(323, NOW + 60);
    let busy = f.remote(324, NOW + 60);
    f.stream_send(busy.hash, 30).await;
    assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == busy.hash));
    assert!(f.port.out.try_recv().is_err());
    assert!(!f.pump.looking.contains_key(&idle.hash));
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
    let charge = f.budget.charge(Class::Directory, wire.len()).unwrap();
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
    assert!(f.pump.looking.is_empty());
    assert!(matches!(f.port.out.try_recv(),Ok(Out::Packet(packet,_)) if packet.peer==keys.hash));
    assert!(f.port.out.try_recv().is_err());
}

#[tokio::test]
async fn an_existing_session_message_delivered_twice_reaches_the_streams_once() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let mut env = f.sim.env(401);
    let mut remote = Crypto::new(
        Keys::generate(&mut env).unwrap(),
        Budget::configured(64).unwrap(),
    )
    .unwrap();
    remote.publish(&lease(NOW + 600), NOW).unwrap();
    let local = f.pump.crypto.as_mut().unwrap();
    let record = weaver_i2p_proto::lease::LeaseSet::parse(&local.local)
        .unwrap()
        .verify(NOW)
        .unwrap();
    remote.cache.insert(&remote.budget, &record, NOW).unwrap();
    // The remote opens a session and the address answers it.
    let open = remote.send(&mut env, local.keys.hash, None, NOW).unwrap();
    assert!(local.receive(open.wire.message(), NOW).unwrap().reply);
    let reply = local.send(&mut env, remote.keys.hash, None, NOW).unwrap();
    remote.receive(reply.wire.message(), NOW).unwrap();
    assert!(remote.can_seal_inline(local.keys.hash, NOW));
    let mut data = vec![0x5a; 124];
    data[..4].copy_from_slice(&120u32.to_be_bytes());
    let sent = remote
        .send(&mut env, local.keys.hash, Some(&data), NOW)
        .unwrap();
    let len = sent.wire.len();
    let packet = || {
        Input::Packet(
            crate::tunnels::Standard::encode(sent.wire.message()).unwrap(),
            f.budget.charge(Class::Reassembly, len).unwrap(),
        )
    };
    let baseline = f.budget.used(Class::Reassembly);
    f.pump.event(packet()).await.unwrap();
    assert_eq!(f.pump.counts.streams.read().received, len as u64);
    assert_eq!(f.pump.counts.unclassified.read().discarded, 0);
    // The copy finds its tag spent: it is discarded before the streams.
    f.pump.event(packet()).await.unwrap();
    assert_eq!(f.pump.counts.streams.read().received, len as u64);
    assert_eq!(f.pump.counts.unclassified.read().discarded, len as u64);
    let discards = f.pump.counts.unclassified.discards();
    assert_eq!(discards.bytes(Discard::NoSession), len as u64);
    assert_eq!(discards.bytes(Discard::SessionFailed), 0);
    assert_eq!(f.budget.used(Class::Reassembly), baseline);
    // The session still carries the next message.
    let next = remote
        .send(
            &mut env,
            f.pump.crypto.as_ref().unwrap().keys.hash,
            Some(&data),
            NOW,
        )
        .unwrap();
    let next_len = next.wire.len();
    let charge = f.budget.charge(Class::Reassembly, next_len).unwrap();
    f.pump
        .event(Input::Packet(next.wire, charge))
        .await
        .unwrap();
    assert_eq!(
        f.pump.counts.streams.read().received,
        (len + next_len) as u64
    );
}

// A peer whose lease set is cached, and its own end of the garlic sessions.
fn remote_peer(f: &mut Fixture, seed: u64) -> Crypto {
    remote_peer_on(f, seed, &lease(NOW + 600))
}

fn remote_peer_on(f: &mut Fixture, seed: u64, leases: &[Lease]) -> Crypto {
    let keys = Keys::generate(&mut f.sim.env(seed)).unwrap();
    let wire = keys.sign(leases, NOW).unwrap();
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
    let mut remote = Crypto::new(keys, Budget::configured(64).unwrap()).unwrap();
    remote.publish(&lease(NOW + 600), NOW).unwrap();
    let ours = weaver_i2p_proto::lease::LeaseSet::parse(&f.pump.crypto.as_ref().unwrap().local)
        .unwrap()
        .verify(NOW)
        .unwrap();
    remote.cache.insert(&remote.budget, &ours, NOW).unwrap();
    remote
}

// What the peer reads from one garlic packet the address sent it.
fn received_stream_packet(
    f: &Fixture,
    remote: &mut Crypto,
    out: Out,
) -> weaver_i2p_proto::streaming::Packet {
    let Out::Packet(packet, _) = out else {
        panic!("missing packet")
    };
    let message = Message::parse(Header::Standard, &packet.wire, 65535).unwrap();
    let data = remote.receive(message, NOW).unwrap().data;
    let keys = &f.pump.crypto.as_ref().unwrap().keys;
    let us = weaver_i2p_proto::streaming::Verifier::destination(&keys.destination).unwrap();
    weaver_i2p_proto::streaming::decode(&data[0])
        .unwrap()
        .verify(keys.hash, remote.keys.hash, Some(&us), u64::from(NOW))
        .unwrap()
        .packet
}

#[tokio::test]
async fn a_dial_whose_caller_left_before_the_answer_resets_the_peer_and_frees_the_stream() {
    let mut f = Fixture::new().await;
    let mut remote = remote_peer(&mut f, 321);
    let caller = f.dial(remote.keys.hash).await;
    let id = *f.pump.by_stream.keys().next().unwrap();
    // The SYN has left; its answer has not arrived.
    let (syn, _) = f.pump.next_stream().await.unwrap().unwrap();
    assert!(!syn.data.is_empty());
    // The caller gives up (the torrent connect bound) and drops its side.
    drop(caller);
    let out = tokio::select! {
        _ = f.pump.drive() => panic!("unexpected closure"),
        out = f.port.out.recv() => out.unwrap(),
    };
    let reset = received_stream_packet(&f, &mut remote, out);
    assert!(reset.reset);
    assert_eq!((reset.send_id, reset.receive_id), (0, id));
    assert!(f.pump.by_stream.is_empty() && f.pump.dials.is_empty());
    assert_eq!(f.pump.streams.stream_count(), 0);
    assert!(f.port.out.try_recv().is_err());
}

#[tokio::test]
async fn a_stream_answered_after_its_caller_left_is_reset_not_kept_open() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let mut remote = remote_peer(&mut f, 322);
    let mut env = f.sim.env(323);
    let caller = f.dial(remote.keys.hash).await;
    let id = *f.pump.by_stream.keys().next().unwrap();
    let (syn, _) = f.pump.next_stream().await.unwrap().unwrap();
    // The peer accepts the SYN and answers it.
    let budget = Budget::configured(64).unwrap();
    let mut peer = Streams::new(
        remote.keys.destination.clone(),
        remote.keys.signing.clone(),
        budget.clone(),
        Arc::new(Workers::new(budget).unwrap()),
        Generation(3),
    )
    .unwrap();
    peer.listen(0).unwrap();
    let us = f.pump.crypto.as_ref().unwrap().keys.hash;
    peer.input(&mut env, us, syn.data).await.unwrap();
    let _accepted = peer.accept().unwrap();
    let answer = peer.output(&env).await.unwrap().unwrap();
    let sent = remote.send(&mut env, us, Some(&answer.data), NOW).unwrap();
    let wire = crate::tunnels::Standard::encode(sent.wire.message()).unwrap();
    let charge = f.budget.charge(Class::Reassembly, wire.len()).unwrap();
    // The caller left before the pump saw it go.
    drop(caller);
    // The answer completes the dial; the pump finds the caller gone and
    // answers the peer's new session with the reset at once.
    f.pump.event(Input::Packet(wire, charge)).await.unwrap();
    assert!(f.pump.by_stream.is_empty() && f.pump.dials.is_empty());
    assert_eq!(f.pump.streams.stream_count(), 0);
    let out = f.port.out.try_recv().unwrap();
    let reset = received_stream_packet(&f, &mut remote, out);
    assert!(reset.reset);
    assert_eq!(reset.receive_id, id);
    assert_ne!(reset.send_id, 0);
}

#[tokio::test]
async fn an_unanswered_syn_moves_to_the_next_lease_and_is_answered_there() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let leases: Vec<Lease> = (0..3u8)
        .map(|n| Lease {
            gateway: RouterHash::new([40 + n; 32]),
            tunnel: 20 + u32::from(n),
            expires: NOW + 600,
        })
        .collect();
    let mut remote = remote_peer_on(&mut f, 324, &leases);
    let mut env = f.sim.env(325);
    let caller = f.dial(remote.keys.hash).await;
    let us = f.pump.crypto.as_ref().unwrap().keys.hash;
    // Each send of the SYN, by the lease and turn it left on.
    let mut sends = Vec::new();
    let mut dead = None;
    let answer = loop {
        let segment = loop {
            if let Some(segment) = f.pump.next_stream().await.unwrap() {
                break segment;
            }
            f.sim.advance(Duration::from_secs(1));
        };
        let (syn, path) = segment;
        assert!(path.is_none());
        f.pump.transmit_on(syn.peer, Some(syn), None).await.unwrap();
        let Ok(Out::Packet(packet, _)) = f.port.out.try_recv() else {
            panic!("missing packet")
        };
        sends.push((packet.gateway.tunnel, packet.turn));
        // The lease the first send took is dead: nothing on it arrives.
        let lease = *dead.get_or_insert(packet.gateway.tunnel);
        if packet.gateway.tunnel != lease {
            let message = Message::parse(Header::Standard, &packet.wire, 65535).unwrap();
            break remote.receive(message, NOW).unwrap().data.remove(0);
        }
        assert!(sends.len() < 3, "never left the dead lease: {sends:?}");
    };
    // Answered on the second send, after the lease changed.
    assert_eq!(sends.len(), 2);
    assert_ne!(sends[0].0, sends[1].0);
    assert_eq!((sends[0].1, sends[1].1), (0, 1));
    let budget = Budget::configured(64).unwrap();
    let mut peer = Streams::new(
        remote.keys.destination.clone(),
        remote.keys.signing.clone(),
        budget.clone(),
        Arc::new(Workers::new(budget).unwrap()),
        Generation(3),
    )
    .unwrap();
    peer.listen(0).unwrap();
    peer.input(&mut env, us, answer).await.unwrap();
    let _accepted = peer.accept().unwrap();
    let reply = peer.output(&env).await.unwrap().unwrap();
    let sent = remote.send(&mut env, us, Some(&reply.data), NOW).unwrap();
    let wire = crate::tunnels::Standard::encode(sent.wire.message()).unwrap();
    let charge = f.budget.charge(Class::Reassembly, wire.len()).unwrap();
    f.pump.event(Input::Packet(wire, charge)).await.unwrap();
    assert!(caller.await.unwrap().is_ok());
    // The dial's end goes with the stream counts at their next report.
    f.sim.advance(crate::streaming::REPORT_EVERY);
    let _ = f.pump.next_stream().await.unwrap();
    assert!(f.sim.events().contains(&Event::Stream(Stream::Dialled {
        end: DialEnd::Opened,
        count: 1
    })));
}

// The peer's end of the streams, listening.
fn peer_streams(remote: &Crypto) -> Streams {
    let budget = Budget::configured(64).unwrap();
    let mut peer = Streams::new(
        remote.keys.destination.clone(),
        remote.keys.signing.clone(),
        budget.clone(),
        Arc::new(Workers::new(budget).unwrap()),
        Generation(3),
    )
    .unwrap();
    peer.listen(0).unwrap();
    peer
}

// Send everything the streams have ready.
async fn send_ready(f: &mut Fixture) {
    while f.pump.send_turn().await.unwrap() {}
}

// The peer accepts each SYN and its answer reaches the pump.
async fn accept(
    f: &mut Fixture,
    remote: &mut Crypto,
    peer: &mut Streams,
    env: &mut SimEnv,
    syns: Vec<bytes::Bytes>,
) -> Vec<(DestHash, Opened)> {
    let mut accepted = Vec::new();
    let us = f.pump.crypto.as_ref().unwrap().keys.hash;
    for syn in syns {
        peer.input(env, us, syn).await.unwrap();
        accepted.push(peer.accept().unwrap());
        let answer = peer.output(env).await.unwrap().unwrap();
        let now = seconds(env).unwrap();
        let sent = remote.send(env, us, Some(&answer.data), now).unwrap();
        let wire = crate::tunnels::Standard::encode(sent.wire.message()).unwrap();
        let charge = f.budget.charge(Class::Reassembly, wire.len()).unwrap();
        f.pump.event(Input::Packet(wire, charge)).await.unwrap();
    }
    accepted
}

#[tokio::test]
async fn five_streams_to_one_destination_share_its_first_opening() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let mut remote = remote_peer(&mut f, 330);
    let mut peer = peer_streams(&remote);
    let mut env = f.sim.env(331);
    let mut callers = Vec::new();
    for _ in 0..5 {
        callers.push(f.dial(remote.keys.hash).await);
    }
    send_ready(&mut f).await;
    // One new session message; the other four SYNs wait for its answer.
    let first = f.deliver(&mut remote);
    assert_eq!(first.len(), 1);
    assert!(f.port.out.try_recv().is_err());
    assert_eq!(f.pump.deferred, 4);
    let _one = accept(&mut f, &mut remote, &mut peer, &mut env, first).await;
    f.pump.resume().await.unwrap();
    assert_eq!((f.pump.deferred, f.pump.held.len()), (0, 0));
    let mut rest = Vec::new();
    while let Ok(Out::Packet(packet, _)) = f.port.out.try_recv() {
        rest.extend(remote.receive(packet.wire.message(), NOW).unwrap().data);
    }
    assert_eq!(rest.len(), 4);
    // All on the one session.
    assert_eq!(
        remote.sessions_with(&f.pump.crypto.as_ref().unwrap().keys.hash),
        1
    );
    let _rest = accept(&mut f, &mut remote, &mut peer, &mut env, rest).await;
    for caller in callers {
        assert!(caller.await.unwrap().is_ok());
    }
}

#[tokio::test]
async fn a_late_answer_to_the_first_opening_carries_every_stream() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let mut remote = remote_peer(&mut f, 332);
    let to = remote.keys.hash;
    let mut peer = peer_streams(&remote);
    let mut env = f.sim.env(333);
    let mut callers = Vec::new();
    for _ in 0..5 {
        callers.push(f.dial(to).await);
    }
    send_ready(&mut f).await;
    let first = f.deliver(&mut remote);
    // Unanswered for as long as three resends: one opening each.
    for n in 2..=4 {
        f.sim
            .advance(Duration::from_secs(u64::from(OPENING_RESEND)));
        f.pump.resume().await.unwrap();
        send_ready(&mut f).await;
        assert!(matches!(f.port.out.try_recv(), Ok(Out::Packet(p, _)) if p.peer == to));
        assert!(f.port.out.try_recv().is_err());
        assert_eq!(f.pump.crypto.as_ref().unwrap().openings_held(&to).0, n);
    }
    let mut accepted = accept(&mut f, &mut remote, &mut peer, &mut env, first).await;
    // Each stream's SYN goes on the session, held or sent again.
    while accepted.len() < 5 {
        f.pump.resume().await.unwrap();
        send_ready(&mut f).await;
        let now = seconds(&env).unwrap();
        let us = f.pump.crypto.as_ref().unwrap().keys.hash;
        while let Ok(Out::Packet(packet, _)) = f.port.out.try_recv() {
            for data in remote.receive(packet.wire.message(), now).unwrap().data {
                peer.input(&mut env, us, data).await.unwrap();
            }
        }
        while let Some(stream) = peer.accept() {
            accepted.push(stream);
        }
        while let Some(answer) = peer.output(&env).await.unwrap() {
            let sent = remote.send(&mut env, us, Some(&answer.data), now).unwrap();
            let wire = crate::tunnels::Standard::encode(sent.wire.message()).unwrap();
            let charge = f.budget.charge(Class::Reassembly, wire.len()).unwrap();
            f.pump.event(Input::Packet(wire, charge)).await.unwrap();
        }
        f.sim.advance(Duration::from_secs(1));
    }
    assert_eq!(
        remote.sessions_with(&f.pump.crypto.as_ref().unwrap().keys.hash),
        1
    );
    for caller in callers {
        assert!(caller.await.unwrap().is_ok());
    }
}

// Ten thousand first packets to one peer, again at every resend for longer
// than an opening lives, none answered.
#[tokio::test]
async fn first_packets_to_a_silent_peer_hold_bounded_memory() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let to = remote_peer(&mut f, 334).keys.hash;
    let _caller = f.dial(to).await;
    let (syn, _) = f.pump.next_stream().await.unwrap().unwrap();
    let bound = f.budget.dials_per_address();
    assert!(bound < 10_000);
    let control = f.budget.used(Class::Control);
    let mut most = (0, 0);
    let mut one = None;
    for _ in 0..2 * sessions::tests::MAX_OPENINGS {
        for _ in 0..10_000 {
            f.pump.transmit(to, Some(syn.clone())).await.unwrap();
            assert!(f.port.out.len() <= 1);
        }
        // One opening left, whatever was sent.
        assert!(matches!(f.port.out.try_recv(), Ok(Out::Packet(p, _)) if p.peer == to));
        assert!(f.port.out.try_recv().is_err());
        assert_eq!(f.pump.deferred, bound);
        assert!(f.budget.used(Class::Control) - control <= bound * HELD_BYTES);
        let held = f.pump.crypto.as_ref().unwrap().openings_held(&to);
        one.get_or_insert(held.1);
        most = most.max(held);
        // Unanswered: the first packet held starts the next.
        f.sim
            .advance(Duration::from_secs(u64::from(OPENING_RESEND)));
        f.pump.resume().await.unwrap();
    }
    assert_eq!(most.0, sessions::tests::MAX_OPENINGS);
    assert_eq!(most.1, sessions::tests::MAX_OPENINGS * one.unwrap());
    // Nothing more is sent: what waits and the openings go.
    f.sim
        .advance(Duration::from_secs(u64::from(OPENING_RESEND)) * 20);
    f.pump.resume().await.unwrap();
    let now = seconds(f.pump.env.as_ref().unwrap()).unwrap();
    f.pump.crypto.as_mut().unwrap().expire(now);
    assert_eq!((f.pump.deferred, f.pump.held.len()), (0, 0));
    assert_eq!(f.budget.used(Class::Control), control);
    assert_eq!(f.pump.crypto.as_ref().unwrap().openings_held(&to), (0, 0));
}

// Each way a dial ends is counted once, typed, on the stream counts.
#[tokio::test]
async fn each_dial_end_is_counted_by_its_cause() {
    let mut f = Fixture::new().await;
    let peer = |n: usize| {
        let mut hash = [9; 32];
        hash[..8].copy_from_slice(&(n as u64).to_be_bytes());
        DestHash::new(hash)
    };
    let drain = |f: &mut Fixture| while f.port.out.try_recv().is_ok() {};
    // A lookup that fails ends its dial on the lease set.
    let lost = f.dial(peer(0)).await;
    drain(&mut f);
    f.pump
        .event(Input::Lookup(peer(0), Err(Error::Unreachable)))
        .await
        .unwrap();
    assert!(matches!(lost.await, Ok(Err(Error::Unreachable))));
    // A caller that leaves ends its dial.
    drop(f.dial(peer(1)).await);
    let left = loop {
        let id = f.pump.gone.next().await.unwrap();
        if f.pump.dials.contains_key(&id) {
            break id;
        }
    };
    f.pump.end(left);
    // Past the sessions' promise room a dial is refused: the class holds
    // a few quiet sessions' bytes beyond the reserve.
    let spare = 8 * super::super::sessions::SESSION_QUIET;
    let free = f.budget.free(Class::Sessions);
    let _pressure = f.budget.charge(Class::Sessions, free - spare).unwrap();
    let room = f.pump.crypto.as_ref().unwrap().promise_room();
    let mut callers = Vec::new();
    for n in 0..room {
        callers.push(f.dial(peer(2 + n)).await);
        drain(&mut f);
    }
    let refused = f.dial(peer(2 + room)).await;
    assert!(matches!(refused.await, Ok(Err(Error::Sessions))));
    // The rest reach their deadline with no SYN sent.
    f.sim.advance(DIAL_TIMEOUT);
    f.pump.expire_dials(f.pump.env.as_ref().unwrap().now());
    let _ = f.pump.next_stream().await.unwrap();
    let dialled: Vec<_> = (f.sim.events().into_iter())
        .filter_map(|event| match event {
            Event::Stream(Stream::Dialled { end, count }) => Some((end, count)),
            _ => None,
        })
        .collect();
    assert_eq!(
        dialled,
        [
            (DialEnd::Sessions, 1),
            (DialEnd::Lease, 1),
            (DialEnd::NoReply, room as u32),
            (DialEnd::Left, 1),
        ]
    );
}

mod datagram_ports {
    use super::*;
    use crate::address::datagrams::Outgoing;
    use crate::address::{Received, Sender};
    use crate::events::{Datagram as Moved, DatagramLoss, Event};
    use weaver_i2p_proto::datagram::{self, Datagram1, Datagram2, Datagram3, Kind};
    use weaver_i2p_proto::session::{DatagramKind, DatagramKinds};

    async fn bind(f: &mut Fixture, port: u16) -> mpsc::Receiver<Received> {
        bind_for(f, port, DatagramKinds::NONE.with(DatagramKind::Raw)).await
    }

    async fn bind_for(
        f: &mut Fixture,
        port: u16,
        takes: DatagramKinds,
    ) -> mpsc::Receiver<Received> {
        let (incoming, rx) = mpsc::channel(f.budget.datagrams_per_address());
        let (reply, bound) = oneshot::channel();
        f.pump
            .command(
                Command::BindDatagrams {
                    port,
                    takes,
                    incoming,
                    reply,
                },
                NOW,
            )
            .await
            .unwrap();
        bound.await.unwrap().unwrap();
        rx
    }

    async fn send(f: &mut Fixture, peer: DestHash, from_port: u16, sender: Sender) {
        let charge = f.budget.charge(Class::Streams, 7).unwrap();
        let item = Outgoing::new(peer, (from_port, 6969), sender, b"request", charge);
        f.pump
            .command(Command::SendDatagram(item), NOW)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_datagram_goes_out_from_its_port_raw_signed_or_hashed() {
        let mut f = Fixture::new().await;
        let mut remote = remote_peer(&mut f, 611);
        let peer = remote.keys.hash;
        let ours = f.pump.crypto.as_ref().unwrap().keys.hash;
        let _rx = bind(&mut f, 7000).await;
        for sender in [
            Sender::Raw,
            Sender::Repliable,
            Sender::Signed,
            Sender::Hashed,
        ] {
            send(&mut f, peer, 7000, sender).await;
            let Ok(Out::Packet(packet, _)) = f.port.out.try_recv() else {
                panic!("missing packet")
            };
            let message = Message::parse(Header::Standard, &packet.wire, 65535).unwrap();
            let data = remote.receive(message, NOW).unwrap().data;
            let mut envelope = datagram::unwrap(&data[0]).unwrap();
            assert_eq!((envelope.from_port, envelope.to_port), (7000, 6969));
            if sender == Sender::Raw {
                f.reply_to(&mut remote, 612).await;
            }
            match sender {
                Sender::Raw => {
                    assert_eq!(envelope.kind, Kind::Raw);
                    assert_eq!(envelope.body, b"request");
                }
                Sender::Repliable => {
                    assert_eq!(envelope.kind, Kind::Datagram1);
                    let signed = Datagram1::verify(&envelope.body).unwrap();
                    assert_eq!((signed.from_hash, signed.payload), (ours, &b"request"[..]));
                }
                Sender::Signed => {
                    assert_eq!(envelope.kind, Kind::Datagram2);
                    let signed = Datagram2::verify(&mut envelope.body, peer).unwrap();
                    assert_eq!((signed.from_hash, signed.payload), (ours, &b"request"[..]));
                }
                Sender::Hashed => {
                    assert_eq!(envelope.kind, Kind::Datagram3);
                    let hashed = Datagram3::decode(&envelope.body).unwrap();
                    assert_eq!((hashed.from, hashed.payload), (ours, &b"request"[..]));
                }
            }
        }
        // A port that is not bound sends nothing.
        send(&mut f, peer, 7001, Sender::Hashed).await;
        assert!(f.port.out.try_recv().is_err());
        assert_eq!(f.pump.ports.unreported(DatagramLoss::Unbound), 1);
    }

    #[tokio::test]
    async fn a_raw_datagram_reaches_its_bound_port_and_other_kinds_are_dropped() {
        let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
        let mut env = f.sim.env(612);
        let mut remote = remote_peer(&mut f, 613);
        let local = f.pump.crypto.as_mut().unwrap();
        let ours = local.keys.hash;
        let open = remote.send(&mut env, ours, None, NOW).unwrap();
        local.receive(open.wire.message(), NOW).unwrap();
        let reply = local.send(&mut env, remote.keys.hash, None, NOW).unwrap();
        remote.receive(reply.wire.message(), NOW).unwrap();
        let mut rx = bind(&mut f, 7000).await;
        let raw = |to_port| datagram::wrap(Kind::Raw, 6969, to_port, b"peers").unwrap();
        // Protocol 17 with a body too short to be a Datagram1.
        let mut misshapen = raw(7000).to_vec();
        misshapen[13] = 17;
        for data in [
            raw(7000),
            datagram::wrap(Kind::Datagram3, 6969, 7000, b"x").unwrap(),
            raw(7001),
            misshapen.into(),
        ] {
            let sent = remote.send(&mut env, ours, Some(&data), NOW).unwrap();
            let charge = f.budget.charge(Class::Reassembly, sent.wire.len()).unwrap();
            f.pump
                .event(Input::Packet(sent.wire, charge))
                .await
                .unwrap();
        }
        let got = rx.try_recv().unwrap();
        assert_eq!(
            (got.peer, got.from_port, &got.payload[..]),
            (Origin::Known(remote.keys.hash), 6969, &b"peers"[..])
        );
        assert!(rx.try_recv().is_err());
        for loss in [
            DatagramLoss::Unexpected,
            DatagramLoss::Unbound,
            DatagramLoss::Malformed,
        ] {
            assert_eq!(f.pump.ports.unreported(loss), 1, "{loss:?}");
        }
        assert_eq!(f.pump.counts.unclassified.read().discarded, 0);
    }

    // A DHT query port takes Datagram1: one signed by the destination whose
    // session carried it arrives with that destination as its peer; one
    // another destination signed, sent on in that session, and a raw
    // datagram to the same port do not.
    #[tokio::test]
    async fn a_datagram1_reaches_a_port_bound_for_it_from_its_signer_only() {
        let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
        let mut env = f.sim.env(615);
        let mut remote = remote_peer(&mut f, 616);
        let local = f.pump.crypto.as_mut().unwrap();
        let ours = local.keys.hash;
        let open = remote.send(&mut env, ours, None, NOW).unwrap();
        local.receive(open.wire.message(), NOW).unwrap();
        let reply = local.send(&mut env, remote.keys.hash, None, NOW).unwrap();
        remote.receive(reply.wire.message(), NOW).unwrap();
        let mut rx = bind_for(
            &mut f,
            7000,
            DatagramKinds::NONE.with(DatagramKind::Datagram1),
        )
        .await;
        let signer = |keys: &Keys| Local::new(keys.destination.clone(), &keys.signing).unwrap();
        let theirs = signer(&remote.keys);
        let other = signer(&Keys::generate(&mut f.sim.env(617)).unwrap());
        let signed = |local: &Local| {
            let body = Datagram1::encode(local, b"ping").unwrap();
            datagram::wrap(Kind::Datagram1, 6881, 7000, &body).unwrap()
        };
        for data in [
            signed(&theirs),
            signed(&other),
            datagram::wrap(Kind::Raw, 6881, 7000, b"ping").unwrap(),
        ] {
            let sent = remote.send(&mut env, ours, Some(&data), NOW).unwrap();
            let charge = f.budget.charge(Class::Reassembly, sent.wire.len()).unwrap();
            f.pump
                .event(Input::Packet(sent.wire, charge))
                .await
                .unwrap();
        }
        let got = rx.try_recv().unwrap();
        assert_eq!(
            (got.kind, got.peer, got.from_port, &got.payload[..]),
            (
                DatagramKind::Datagram1,
                Origin::Known(remote.keys.hash),
                6881,
                &b"ping"[..]
            )
        );
        assert!(rx.try_recv().is_err());
        for loss in [DatagramLoss::Relayed, DatagramLoss::Unexpected] {
            assert_eq!(f.pump.ports.unreported(loss), 1, "{loss:?}");
        }
        assert_eq!(f.pump.counts.unclassified.read().discarded, 0);
    }

    #[tokio::test]
    async fn datagrams_behind_an_unanswered_opening_go_on_its_session_or_are_counted_lost() {
        let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
        let mut remote = remote_peer(&mut f, 615);
        let peer = remote.keys.hash;
        let _rx = bind(&mut f, 7000).await;
        for _ in 0..3 {
            send(&mut f, peer, 7000, Sender::Hashed).await;
        }
        assert_eq!(f.deliver(&mut remote).len(), 1);
        assert!(f.port.out.try_recv().is_err());
        assert_eq!(f.pump.deferred_datagrams, 2);
        // Unanswered: the first one held starts the next opening.
        f.sim
            .advance(Duration::from_secs(u64::from(OPENING_RESEND)));
        f.pump.resume().await.unwrap();
        assert!(matches!(f.port.out.try_recv(), Ok(Out::Packet(p, _)) if p.turn == 1));
        assert!(f.port.out.try_recv().is_err());
        // The other waits no longer than that one opening.
        assert_eq!((f.pump.deferred_datagrams, f.pump.held.len()), (0, 0));
        assert_eq!(f.pump.ports.unreported(DatagramLoss::Unreachable), 1);
        // The first opening's answer still opens the session.
        f.reply_to(&mut remote, 616).await;
        for _ in 0..3 {
            send(&mut f, peer, 7000, Sender::Hashed).await;
            assert_eq!(f.deliver(&mut remote).len(), 1);
        }
    }

    #[tokio::test]
    async fn a_datagram_to_a_destination_without_a_lease_set_waits_for_one_lookup() {
        let mut f = Fixture::new().await;
        let _rx = bind(&mut f, 7000).await;
        let keys = Keys::generate(&mut f.sim.env(614)).unwrap();
        for _ in 0..2 {
            send(&mut f, keys.hash, 7000, Sender::Hashed).await;
        }
        assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == keys.hash));
        assert!(f.port.out.try_recv().is_err());
        assert_eq!(f.pump.deferred_datagrams, 2);
        f.pump
            .event(Input::Lookup(keys.hash, Err(Error::Unreachable)))
            .await
            .unwrap();
        assert_eq!(f.pump.deferred_datagrams, 0);
        assert!(f.pump.looking.is_empty());
        let events = f.pump.crypto.as_mut().unwrap().events.take();
        assert!(events.contains(&Event::Datagram(Moved::Dropped {
            loss: DatagramLoss::Unreachable,
            count: 2
        })));
        // The next send looks up again, and goes once the lease set comes.
        send(&mut f, keys.hash, 7000, Sender::Hashed).await;
        assert!(matches!(f.port.out.try_recv(), Ok(Out::Lookup(h)) if h == keys.hash));
        let wire = keys.sign(&lease(NOW + 600), NOW).unwrap();
        let charge = f.budget.charge(Class::Directory, wire.len()).unwrap();
        let checked = Validated::verify(keys.hash, &wire, NOW, charge).unwrap();
        f.pump
            .event(Input::Lookup(keys.hash, Ok(Box::new(checked))))
            .await
            .unwrap();
        assert!(matches!(f.port.out.try_recv(), Ok(Out::Packet(p, _)) if p.peer == keys.hash));
        assert_eq!(f.pump.deferred_datagrams, 0);
    }
}

// The stream table is the address's share of the Streams class: the
// open past it is refused and the streams already open stay.
#[tokio::test]
async fn the_stream_table_is_sized_from_the_streams_share() {
    for mib in [64, 128] {
        let budget = Budget::configured(mib).unwrap();
        let mut f = Fixture::with_budget(budget.clone()).await;
        let limit = budget.streams_per_address();
        assert!(limit > 256, "{mib} MiB gives {limit}");
        let mut env = f.sim.env(900);
        let mut held = Vec::new();
        for seed in 0..limit as u64 {
            let keys = Keys::generate(&mut f.sim.env(1000 + seed)).unwrap();
            held.push(
                f.pump
                    .streams
                    .open(&mut env, keys.destination, 0, 80)
                    .unwrap(),
            );
        }
        let keys = Keys::generate(&mut f.sim.env(999)).unwrap();
        assert!(
            f.pump
                .streams
                .open(&mut env, keys.destination, 0, 80)
                .is_err()
        );
        assert_eq!(f.pump.streams.stream_count(), limit);
    }
}

// A peer's sessions are pinned from its first live stream to its last.
#[tokio::test]
async fn a_peer_with_a_live_stream_has_its_sessions_pinned() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let mut env = f.sim.env(900);
    let keys = Keys::generate(&mut f.sim.env(901)).unwrap();
    let (id, _stream) = f
        .pump
        .streams
        .open(&mut env, keys.destination, 0, 80)
        .unwrap();
    f.pump.finish();
    assert!(f.pump.crypto.as_ref().unwrap().cache.pinned(&keys.hash));
    f.pump.streams.abandon(id);
    f.pump.finish();
    assert!(!f.pump.crypto.as_ref().unwrap().cache.pinned(&keys.hash));
}

// What an address grows with use (answered streams, their sessions, the
// peers' lease rows and a dial waiting on a lookup) is given back once
// the streams end and the rest expires: every class returns to what the
// quiet address held.
#[tokio::test]
async fn an_address_that_grew_and_went_quiet_holds_its_idle_bytes_again() {
    let mut f = Fixture::with_budget(Budget::configured(64).unwrap()).await;
    let used = |f: &Fixture| Class::ALL.map(|class| f.budget.used(class));
    let idle = used(&f);
    // A quiet address holds no Sessions bytes: nothing is set aside for
    // sessions it has not opened.
    assert_eq!(idle[Class::Sessions as usize], 0);
    assert_eq!(f.pump.crypto.as_ref().unwrap().held_bytes(), 0);
    let mut env = f.sim.env(400);
    let us = f.pump.crypto.as_ref().unwrap().keys.hash;
    let (mut open, mut ids) = (Vec::new(), Vec::new());
    for seed in 0..10 {
        let mut remote = remote_peer(&mut f, 401 + seed);
        let caller = f.dial(remote.keys.hash).await;
        ids.push(*f.pump.by_stream.keys().next().unwrap());
        let (syn, _) = f.pump.next_stream().await.unwrap().unwrap();
        let budget = Budget::configured(64).unwrap();
        let mut peer = Streams::new(
            remote.keys.destination.clone(),
            remote.keys.signing.clone(),
            budget.clone(),
            Arc::new(Workers::new(budget).unwrap()),
            Generation(3),
        )
        .unwrap();
        peer.listen(0).unwrap();
        peer.input(&mut env, us, syn.data).await.unwrap();
        let accepted = peer.accept().unwrap();
        let answer = peer.output(&env).await.unwrap().unwrap();
        let sent = remote.send(&mut env, us, Some(&answer.data), NOW).unwrap();
        let wire = crate::tunnels::Standard::encode(sent.wire.message()).unwrap();
        let charge = f.budget.charge(Class::Reassembly, wire.len()).unwrap();
        f.pump.event(Input::Packet(wire, charge)).await.unwrap();
        f.pump.finish();
        let stream = caller.await.unwrap().unwrap();
        open.push((stream, peer, accepted, remote));
    }
    let waiting = f.dial(DestHash::new([4; 32])).await;
    let grown = used(&f);
    for class in [Class::Streams, Class::Sessions, Class::Directory] {
        assert!(grown[class as usize] > idle[class as usize], "{class:?}");
    }
    // The streams end; the dial, the sessions and the rows run out.
    for id in ids {
        f.pump.streams.abandon(id);
    }
    drop(open);
    // The resets go out, and with the last the transient slots go back.
    while f.pump.next_stream().await.unwrap().is_some() {}
    f.pump.finish();
    f.sim.advance(Duration::from_secs(3600));
    let now = f.pump.env.as_ref().unwrap().now();
    f.pump.expire_dials(now);
    f.pump.crypto.as_mut().unwrap().expire(NOW + 3600);
    drop(waiting);
    // The router takes what the address queued: the SYNs, the resets and
    // the lookup, which is answered.
    while f.port.out.try_recv().is_ok() {}
    f.pump
        .event(Input::Lookup(
            DestHash::new([4; 32]),
            Err(Error::Unreachable),
        ))
        .await
        .unwrap();
    assert_eq!(f.pump.streams.stream_count(), 0);
    assert_eq!(used(&f), idle);
    assert_eq!(f.pump.crypto.as_ref().unwrap().held_bytes(), 0);
}

// Waiting lookups take turns across callers, each caller's in the order
// it asked, and the tables give their memory back when they drain.
#[test]
fn waiting_lookups_take_turns_across_callers() {
    use weaver_i2p_proto::session::Caller;
    let peer = |n: u64| {
        let mut hash = [7; 32];
        hash[..8].copy_from_slice(&n.to_be_bytes());
        DestHash::new(hash)
    };
    let (a, b) = (Caller::of_index(1), Caller::of_index(2));
    let mut turns = Turns::default();
    for n in 1..=3 {
        turns.push(a, n, peer(n));
    }
    turns.push(b, 11, peer(11));
    turns.push(b, 12, peer(12));
    let order: Vec<_> = std::iter::from_fn(|| turns.pop()).collect();
    assert_eq!(order, [1, 11, 2, 12, 3].map(peer));
    assert!(turns.queues.is_empty() && turns.order.is_empty());
    // A removed turn is skipped, and its emptied caller goes at its turn.
    turns.push(a, 1, peer(1));
    turns.push(b, 2, peer(2));
    turns.push(a, 3, peer(3));
    turns.remove((b, 2));
    turns.remove((a, 1));
    assert_eq!(turns.queued, 1);
    let order: Vec<_> = std::iter::from_fn(|| turns.pop()).collect();
    assert_eq!(order, [peer(3)]);
    assert!(turns.queues.is_empty() && turns.order.is_empty());
    for n in 0..4096 {
        turns.push(Caller::of_index(n), n as u64, peer(1));
    }
    assert_eq!(turns.queues.len(), 4096);
    while turns.pop().is_some() {}
    assert!(turns.queues.capacity() <= 16, "{}", turns.queues.capacity());
    assert!(turns.order.capacity() <= 16, "{}", turns.order.capacity());
}

impl Backlog for VecDeque<(DestHash, Opened)> {
    fn waiting(&self) -> bool {
        !self.is_empty()
    }

    fn take(&mut self) -> Option<(DestHash, Opened)> {
        self.pop_front()
    }
}

fn waiting(n: u8) -> VecDeque<(DestHash, Opened)> {
    (0..n)
        .map(|i| {
            let (stream, _) = tokio::io::duplex(8);
            let opened = Opened {
                stream: Box::new(stream),
                read_mark: Default::default(),
            };
            (DestHash::new([i; 32]), opened)
        })
        .collect()
}

fn handoff(budget: &Budget) -> (Handoff, mpsc::UnboundedReceiver<(DestHash, Opened)>) {
    let (tx, rx) = mpsc::unbounded_channel();
    (Handoff::new(tx, Arc::default(), budget).unwrap(), rx)
}

// Half the share goes out; the rest stay in the backlog, and only the
// channel's blocks are charged.
#[test]
fn a_listener_is_handed_its_share_and_the_rest_wait_in_the_backlog() {
    let budget = Budget::new(64).unwrap();
    let base = budget.used(Class::Streams);
    let (mut out, mut rx) = handoff(&budget);
    assert_eq!(budget.used(Class::Streams), base + HANDED_BLOCK);
    let mut backlog = waiting(5);
    out.run(&budget, 2, &mut backlog);
    out.run(&budget, 2, &mut backlog);
    assert_eq!(backlog.len(), 3);
    assert_eq!(out.handed.count(), 2);
    assert_eq!(budget.used(Class::Streams), base + 2 * HANDED_BLOCK);
    // The block header, then 32 places of the peer's hash, the boxed
    // stream and its read mark.
    #[cfg(target_pointer_width = "64")]
    assert_eq!(HANDED_BLOCK, 32 + 32 * 56);
    assert_eq!(rx.try_recv().unwrap().0, DestHash::new([0; 32]));
    assert_eq!(rx.try_recv().unwrap().0, DestHash::new([1; 32]));
    assert!(rx.try_recv().is_err());
}

// The channel's blocks follow what is out: emptied ones stay charged while
// it may keep them for reuse, and all of them go with the listener.
#[test]
fn handed_blocks_are_given_back_as_the_listener_takes_them() {
    let budget = Budget::new(64).unwrap();
    let base = budget.used(Class::Streams);
    let (mut out, mut rx) = handoff(&budget);
    let mut backlog = waiting(3);
    out.run(&budget, 2, &mut backlog);
    rx.try_recv().unwrap();
    out.handed.taken();
    out.run(&budget, 2, &mut backlog);
    assert_eq!(out.handed.count(), 2);
    assert!(backlog.is_empty());
    rx.try_recv().unwrap();
    out.handed.taken();
    rx.try_recv().unwrap();
    out.handed.taken();
    out.run(&budget, 2, &mut backlog);
    assert_eq!(budget.used(Class::Streams), base + 2 * HANDED_BLOCK);
    // A burst spans more blocks; once taken, the tail and three spares stay.
    let mut backlog = waiting(100);
    out.run(&budget, 100, &mut backlog);
    assert_eq!(out.handed.count(), 100);
    assert_eq!(budget.used(Class::Streams), base + 5 * HANDED_BLOCK);
    while rx.try_recv().is_ok() {
        out.handed.taken();
    }
    out.run(&budget, 100, &mut backlog);
    assert_eq!(budget.used(Class::Streams), base + 4 * HANDED_BLOCK);
    drop(rx);
    out.run(&budget, 2, &mut backlog);
    drop(out);
    assert_eq!(budget.used(Class::Streams), base);
}

// After a burst, the take that lets the channel free a block rings the
// pump, which gives that block back; other takes ring nothing.
#[test]
fn the_take_that_frees_a_block_rings_the_pump() {
    let budget = Budget::new(64).unwrap();
    let base = budget.used(Class::Streams);
    let (mut out, mut rx) = handoff(&budget);
    let mut backlog = waiting(200);
    out.run(&budget, 200, &mut backlog);
    // 200 out span eight blocks; all but four go as they are taken.
    assert_eq!(budget.used(Class::Streams), base + 8 * HANDED_BLOCK);
    let mut rang = Vec::new();
    while rx.try_recv().is_ok() {
        if out.handed.taken() {
            rang.push(out.handed.count());
            out.run(&budget, 200, &mut backlog);
        }
    }
    assert_eq!(rang, [96, 64, 32, 0]);
    assert_eq!(budget.used(Class::Streams), base + 4 * HANDED_BLOCK);
}

// With no room in Streams for its place, a stream stays in the backlog
// uncounted, and goes once the room is back, which wakes the pump.
#[tokio::test]
async fn a_stream_whose_place_is_refused_waits_in_the_backlog() {
    let budget = Budget::new(64).unwrap();
    let (mut out, mut rx) = handoff(&budget);
    let mut backlog = waiting(1);
    let full = budget
        .charge(Class::Streams, budget.free(Class::Streams))
        .unwrap();
    out.run(&budget, 2, &mut backlog);
    assert_eq!(backlog.len(), 1);
    assert_eq!(out.handed.count(), 0);
    assert!(rx.try_recv().is_err());
    // The returning bytes ring the pump.
    let mut released = std::pin::pin!(out.refused.take().unwrap());
    assert!(futures::poll!(&mut released).is_pending());
    drop(full);
    released.await;
    out.run(&budget, 2, &mut backlog);
    assert!(out.refused.is_none());
    assert!(backlog.is_empty());
    assert_eq!(out.handed.count(), 1);
    assert!(rx.try_recv().is_ok());
}
