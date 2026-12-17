// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A minimum-budget router under sustained queue and fragment pressure.
//! All peers and clocks are simulated. Measure CPU and resident memory
//! externally, separately from the budget's charged bytes.

use crate::{
    AddressSource, Env, FamilyCaps, RouteKey, RouterNet,
    address::transport::Requests,
    budget::{Budget, Class, Error, Snapshot},
    directory::{Directory, Verified},
    relay::Relay,
    sim::Simulation,
    streaming::Streams,
    tcp::{Limits, Tcp},
    udp::data::{self, Data},
};
use bytes::Bytes;
use std::{
    net::SocketAddr,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};
use tokio::sync::watch;
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType},
    lease,
    ssu2::packet::{self, Block},
};

const NOW: u64 = 1_800_000_000_000;
const MIB: usize = 1024 * 1024;

fn check(snapshot: &Snapshot) -> usize {
    let mut total = 0;
    for usage in snapshot.classes {
        assert!(usage.used <= usage.high_water);
        assert!(usage.high_water <= usage.limit);
        total += usage.used;
    }
    assert!(total <= 64 * MIB);
    total
}

fn message(id: u32) -> Bytes {
    sized_message(id, 65535 - Header::Short.size() - 4)
}

fn sized_message(id: u32, size: usize) -> Bytes {
    let mut payload = vec![0x52; size + 4];
    payload[..4].copy_from_slice(&(size as u32).to_be_bytes());
    Message {
        kind: MessageType::Data,
        id,
        expiration_ms: NOW + 120_000,
        payload: &payload,
    }
    .encode(Header::Short, 65535)
    .unwrap()
    .into()
}

// Count only complete, verified I2NP messages. Both ends of the SSU2
// data session run here, including authenticated ACKs, without socket I/O.
#[test]
#[ignore = "cross-platform CPU and throughput measurement"]
fn authenticated_delivery_profile() {
    const MESSAGES: u32 = 65_536;
    const PAYLOAD: usize = 2800;
    let budget = Budget::new(64).unwrap();
    let now = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW))
        .env(1)
        .now();
    let mut sender = Data::new(budget.clone(), 1232, 1, 1).unwrap();
    let mut receiver = Data::new(budget, 1232, 1, 1).unwrap();
    let forward = packet::Data::new(&[1; 32], &[2; 32], &[3; 32]).unwrap();
    let reverse = packet::Data::new(&[4; 32], &[5; 32], &[6; 32]).unwrap();
    let deliver = |target: &mut Data, key: &packet::Data, out: data::Output| {
        let mut wire = key
            .seal_payload(7, out.number, out.immediate, &out.payload)
            .unwrap();
        let packet = key.open(&mut wire).unwrap();
        target
            .input(packet.number, packet.immediate, &packet.blocks, now, NOW)
            .unwrap()
    };
    for id in 1..=MESSAGES {
        let bytes = sized_message(id, PAYLOAD);
        sender.queue(bytes.clone(), now, NOW).unwrap();
        let mut received = 0;
        while let Some(out) = sender.output(now, NOW).unwrap() {
            for msg in deliver(&mut receiver, &forward, out) {
                assert_eq!(msg.bytes, bytes);
                received += 1;
            }
        }
        assert_eq!(received, 1);
        let ack = receiver.output(now, NOW).unwrap().unwrap();
        assert!(deliver(&mut sender, &reverse, ack).is_empty());
    }
    assert!(sender.next_deadline().is_none());
    assert_eq!(sender.discarded() + receiver.discarded(), 0);
    eprintln!("verified={MESSAGES} payload_bytes_per_message={PAYLOAD}");
}

// Enqueue complete messages, then exercise ordinary refusal and reclamation
// across links. Each full message occupies 55 of a link's 256 packet slots.
fn pressure(budget: &Budget, sim: &Simulation, env: &impl Env, rounds: u32) -> Snapshot {
    let new_link = || Data::new(budget.clone(), 1232, 1, 1).unwrap();
    // Exercise both per-peer admission and the shared hub's oldest-first
    // eviction. One peer alone is capped well below the reassembly pool.
    const PEERS: usize = 8;
    let fragments = data::Fragments::default();
    let _scratch = budget
        .charge(Class::Control, packet::MAX_PACKET + 128)
        .unwrap();
    let mut receivers: Vec<_> = (0..PEERS)
        .map(|_| {
            let mut link = new_link();
            link.bind(&fragments);
            link
        })
        .collect();
    let mut links: Vec<_> = (0..64).map(|_| new_link()).collect();
    let mut queued = 0;
    'fill: for link in &mut links {
        for _ in 0..4 {
            match link.queue(message(queued + 1), env.now(), NOW) {
                Ok(()) => queued += 1,
                Err(data::Error::Budget(Error::Exhausted(Class::Links))) => break 'fill,
                Err(e) => panic!("unexpected queue rejection {e:?}"),
            }
        }
    }
    let full_links = queued as usize / 4;
    assert!((1..links.len()).contains(&full_links));
    let baseline = budget.snapshot();
    assert_eq!(baseline.get(Class::Links).refusals, 1);
    let mut max_sample = check(&baseline);
    let mut numbers = [1u32; PEERS];
    let mut accepted = queued;
    let mut wire = message(1).to_vec();
    for round in 0..rounds {
        sim.advance(Duration::from_millis(1));
        let now = env.now();
        let wall = NOW + u64::from(round) + 1;
        if round.is_multiple_of(8) {
            // Drop the previous link before acquiring the replacement.
            let slot = round as usize / 8 % full_links;
            links.swap_remove(slot);
            let mut replacement = new_link();
            for _ in 0..4 {
                accepted += 1;
                replacement.queue(message(accepted), now, wall).unwrap();
            }
            let last = links.len();
            links.push(replacement);
            links.swap(slot, last);
        }
        let peer = round as usize % PEERS;
        let incoming = &mut receivers[peer];
        let mut number = numbers[peer];
        assert!(matches!(
            incoming.queue(message(round + 1), now, wall),
            Err(data::Error::Budget(Error::Exhausted(Class::Links)))
        ));
        // Withhold the tail from each independent message. The receiver
        // must evict old assemblies and stay within its own pool.
        let id = round + 1;
        wire[1..5].copy_from_slice(&id.to_be_bytes());
        for (i, data) in wire.as_chunks::<1192>().0.iter().enumerate() {
            let block = if i == 0 {
                Block::First(data)
            } else {
                Block::Follow {
                    id,
                    number: i as u8,
                    last: false,
                    data,
                }
            };
            assert!(
                incoming
                    .input(number, true, &[block], now, wall)
                    .unwrap()
                    .is_empty()
            );
            number += 1;
        }
        let ack = incoming.output(now, wall).unwrap().unwrap();
        let blocks = packet::blocks(&ack.payload).unwrap();
        let [Block::Ack { through, .. }] = blocks.as_slice() else {
            panic!("expected an acknowledgement under pressure");
        };
        assert_eq!(*through, number - 1);
        numbers[peer] = number;
        let snapshot = budget.snapshot();
        assert_eq!(
            snapshot.get(Class::Links).used,
            baseline.get(Class::Links).used
        );
        assert_eq!(snapshot.get(Class::Links).refusals, u64::from(round) + 2);
        max_sample = max_sample.max(check(&snapshot));
    }
    let measured = budget.snapshot();
    assert!(measured.classes.iter().all(|usage| usage.used > 0));
    for class in [Class::Links, Class::Reassembly] {
        let usage = measured.get(class);
        assert!(usage.high_water > usage.limit * 99 / 100);
        assert!(usage.refusals > 0);
    }
    let evictions: u64 = receivers.iter().map(Data::discarded).sum();
    assert!(evictions > 0);
    eprintln!(
        "queued={accepted} frames={} evictions={} peak_sample_bytes={max_sample} {measured:?}",
        numbers.iter().map(|n| n - 1).sum::<u32>(),
        evictions
    );
    sim.advance(Duration::from_secs(11));
    let wall = crate::tcp::wall(env).unwrap();
    for incoming in &mut receivers {
        assert!(incoming.output(env.now(), wall).unwrap().is_none());
    }
    assert_eq!(budget.snapshot().get(Class::Reassembly).used, 0);
    drop(links);
    receivers[0]
        .queue(message(accepted + 1), env.now(), wall)
        .unwrap();
    measured
}

#[tokio::test]
async fn sustained_pressure_keeps_control_available_then_releases_all_classes() {
    exercise(256).await;
}

// Use the same fixed workload for external CPU and peak RSS measurements
// on each target. Each round processes 54 fragments and emits one ACK.
#[tokio::test]
#[ignore = "longer run for cross-platform pressure measurements"]
async fn sustained_pressure_profile() {
    exercise(65_536).await;
}

async fn exercise(rounds: u32) {
    let budget = Budget::new(64).unwrap();
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(63);
    let address = SocketAddr::from(([192, 0, 2, 35], 14000));
    let route = RouteKey([4; 32]);
    let net = Arc::new(sim.router(
        address,
        route,
        FamilyCaps {
            udp_payload_max: Some(1400),
            inbound: Some((address, AddressSource::Forwarded)),
        },
    ));
    let caps = net.capabilities().borrow().clone();
    let (record, key, secret) = crate::recovery::relay_identity(&mut env, &caps);
    let limits = Limits::default();
    let tcp = Tcp::new(
        net.clone(),
        route,
        &env,
        budget.clone(),
        limits,
        record.clone(),
        key,
    )
    .await
    .unwrap();
    let relay = Relay::new(&tcp, secret, Some(Default::default()), limits, env.now()).unwrap();
    let mut directory = Directory::new(budget.clone()).unwrap();
    directory
        .direct(Verified::parse(record, NOW).unwrap())
        .unwrap();
    let (_running, rx) = watch::channel(());
    let (handle, mut requests) = Requests::bind(
        budget.clone(),
        net.capabilities(),
        caps.generation,
        1,
        tcp.workers.clone(),
        rx,
    )
    .unwrap();
    // Keep a real address pump and session tables pending publication.
    let opening = handle.open_address(Default::default());
    tokio::pin!(opening);
    let destination = tokio::select! {
        biased;
        _=&mut opening=>panic!("unpublished destination"),
        result=requests.next(sim.env(91))=>result.unwrap(),
    };
    let local = lease::destination(&[3; 32], &[8; 352]).unwrap();
    let remote: Vec<_> = (4..12)
        .map(|seed| Bytes::copy_from_slice(&lease::destination(&[seed; 32], &[9; 352]).unwrap()))
        .collect();
    let mut streams = Streams::new(
        Bytes::copy_from_slice(&local),
        [3; 32].into(),
        budget.clone(),
        tcp.workers.clone(),
        caps.generation,
        256,
    )
    .unwrap();
    let handles: Vec<_> = (0..256)
        .map(|port| {
            streams
                .open(&mut env, remote[usize::from(port / 32)].clone(), port, 80)
                .unwrap()
                .1
        })
        .collect();
    let measured = pressure(&budget, &sim, &env, rounds);
    assert_eq!(budget.snapshot().get(Class::Links).used, 0);
    streams.revoke();
    drop((handles, streams, directory, relay, tcp, destination));
    assert!(matches!(opening.await, Err(crate::address::Error::Down)));
    // Worker result delivery can precede release of its scratch permit.
    // Use full availability as a completion barrier after measuring peaks.
    drop(
        budget
            .wait(Class::Control, budget.limit(Class::Control))
            .await
            .unwrap(),
    );
    for usage in budget.snapshot().classes {
        assert_eq!(usage.used, 0);
        assert_eq!(budget.used(usage.class), 0);
        assert_eq!(usage.refusals, measured.get(usage.class).refusals);
    }
}
