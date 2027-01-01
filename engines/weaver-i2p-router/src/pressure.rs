// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A minimum-budget router under sustained queue and fragment pressure.
//! All peers and clocks are simulated. Measure CPU and resident memory
//! externally, separately from the budget's charged bytes.

use crate::{
    AddressSource, BoxFuture, Capabilities, Datagrams, Env, Family, FamilyCaps, Listener, MayOpen,
    RouteFault, RouteKey, Routed, RouterNet, RouterStore, Stream,
    bootstrap::tests::{Files, NOW, signer},
    budget::{Budget, Class, Error, Snapshot},
    driver::{
        Configured, Settings, Shutdown,
        metrics::Ssu2Discard,
        steps::{self, Seed},
    },
    recovery::tests::Fake,
    sim::{SimNet, Simulation},
    streaming::Streams,
    tcp::Limits,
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

const MIB: usize = 1024 * 1024;

fn check(snapshot: &Snapshot) -> usize {
    assert!(
        snapshot
            .classes
            .iter()
            .map(|usage| usage.limit)
            .sum::<usize>()
            <= 64 * MIB
    );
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
    let fragments = data::Fragments::default();
    let mut sender = Data::new(budget.clone(), 1232, 1, &fragments).unwrap();
    let mut receiver = Data::new(budget, 1232, 1, &fragments).unwrap();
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
    assert_eq!(fragments.discards(), Default::default());
    eprintln!("verified={MESSAGES} payload_bytes_per_message={PAYLOAD}");
}

#[test]
#[ignore = "manual hardware profile of tunnel layers and checksums"]
fn three_hop_layer_profile() {
    use weaver_i2p_proto::tunnel::{Delivery, Fragment, Layer, pack, parse};

    let layers = [1, 2, 3].map(|key| Layer::new(&[key; 32], &[key + 10; 32]).unwrap());
    let mut env = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW)).env(74);
    let mut body = [0; 1024];
    let mut payload = [0; 992];
    const COUNT: u32 = 262_144;
    for id in 0..COUNT {
        payload[..4].copy_from_slice(&id.to_be_bytes());
        let expected = Fragment::First {
            delivery: Delivery::Local,
            id: None,
            data: &payload,
        };
        pack(&[expected], &mut body, |bytes| env.fill(bytes)).unwrap();
        for layer in layers.iter().rev() {
            layer.decrypt(&mut body).unwrap();
        }
        for layer in &layers {
            layer.encrypt(&mut body).unwrap();
        }
        assert!(parse(&body).unwrap().eq([expected]));
    }
    eprintln!("verified={COUNT} tunnel_bytes_per_message=1024 hops=3");
}

// Enqueue complete messages, then exercise ordinary refusal and reclamation
// across links. Each full message occupies 55 of a link's 256 packet slots.
fn pressure(budget: &Budget, sim: &Simulation, env: &impl Env, rounds: u32) -> Snapshot {
    let fragments = data::Fragments::default();
    let new_link = || Data::new(budget.clone(), 1232, 1, &fragments).unwrap();
    // Exercise both per-peer admission and the shared hub's oldest-first
    // eviction. One peer alone is capped well below the reassembly pool.
    const PEERS: usize = 8;
    // Destinations queue 1 MiB of sealed packets while links fill the rest.
    let _queued_packets: Vec<_> = (0..64)
        .map(|_| budget.address_packet(16 * 1024).unwrap())
        .collect();
    let _scratch = budget
        .charge(Class::Control, packet::MAX_PACKET + 128)
        .unwrap();
    let mut receivers: Vec<_> = (0..PEERS).map(|_| new_link()).collect();
    let mut links: Vec<_> = (0..64).map(|_| new_link()).collect();
    let mut queued = 0;
    let empty = budget.used(Class::Links);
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
    // What one queued message holds, so the fill ends within one of the limit.
    let message_bytes = (budget.used(Class::Links) - empty) / queued as usize;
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
    // The addresses have opened no session, so they hold no Sessions bytes.
    assert!(
        measured
            .classes
            .iter()
            .all(|usage| (usage.used > 0) == (usage.class != Class::Sessions))
    );
    let frames = measured.get(Class::Links);
    assert!(frames.high_water + message_bytes > frames.limit);
    let reassembly = measured.get(Class::Reassembly);
    assert!(reassembly.high_water > reassembly.limit * 99 / 100);
    for usage in [frames, reassembly] {
        assert!(usage.refusals > 0);
    }
    let evictions = fragments.discards().get(Ssu2Discard::Memory);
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

struct Dual {
    v4: SimNet,
    v6: SimNet,
    caps: watch::Sender<Capabilities>,
}

impl Dual {
    fn new(sim: &Simulation) -> Self {
        let route = RouteKey([4; 32]);
        let node = |address| {
            sim.router(
                address,
                route,
                FamilyCaps {
                    udp_payload_max: Some(1400),
                    inbound: Some((address, AddressSource::Forwarded)),
                },
            )
        };
        let v4 = node(([192, 0, 2, 35], 14000).into());
        let v6 = node(([0x2001, 0xdb8, 0, 0, 0, 0, 0, 35], 14000).into());
        let mut caps = v4.capabilities().borrow().clone();
        caps.ipv6 = v6.capabilities().borrow().ipv6.clone();
        Self {
            v4,
            v6,
            caps: watch::Sender::new(caps),
        }
    }
}

impl RouterNet for Dual {
    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }
    fn connect(
        &self,
        _: SocketAddr,
    ) -> BoxFuture<'_, std::result::Result<Routed<Stream>, RouteFault>> {
        panic!("bootstrap must not dial a peer")
    }
    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        self.v4.listen()
    }
    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        match family {
            Family::V4 => self.v4.udp(family),
            Family::V6 => self.v6.udp(family),
        }
    }
}

#[tokio::test]
async fn cold_start_and_reseed_with_maximum_indices_and_pending_addresses() {
    exercise(0).await;
}

// A part of the profiled lifecycle, in the order the report lists them.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Phase {
    Checkpoint,
    ColdStart,
    RenewFour,
    RenewFourWithReseed,
    Reseed,
    ResumeDuringReseed,
    ResumeIdle,
    WorkerAfterReseedSubmit,
    WorkerIdle,
}

impl Phase {
    fn as_str(self) -> &'static str {
        match self {
            Self::Checkpoint => "checkpoint",
            Self::ColdStart => "cold_start",
            Self::RenewFour => "renew_four",
            Self::RenewFourWithReseed => "renew_four_with_reseed",
            Self::Reseed => "reseed",
            Self::ResumeDuringReseed => "resume_during_reseed",
            Self::ResumeIdle => "resume_idle",
            Self::WorkerAfterReseedSubmit => "worker_after_reseed_submit",
            Self::WorkerIdle => "worker_idle",
        }
    }
}

/// One fresh simulated router per observation. Only the measurements use
/// real time. Completion and correctness depend on replies and stored rows.
#[tokio::test]
#[ignore = "offline optimized lifecycle and shared-worker latency profile"]
async fn router_lifecycle_profile() {
    use crate::address::loopback::Network;
    use std::time::Instant;

    const WARMUP: usize = 4;
    const SAMPLES: usize = 128;
    let mut timings = std::collections::BTreeMap::<_, Vec<Duration>>::new();
    let signers = [signer()];
    for iteration in 0..WARMUP + SAMPLES {
        let mut record = |phase: Phase, elapsed: Duration| {
            if iteration >= WARMUP {
                timings.entry(phase).or_default().push(elapsed);
            }
        };
        let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
        let mut env = sim.env(75);
        let net = Arc::new(Dual::new(&sim));
        let store = Arc::new(Fake::default());
        let settings = Settings {
            memory_mib: 64,
            workers: 1,
            addresses: 4,
            ipv6: true,
            ..Default::default()
        };
        let start = Instant::now();
        let mut configured =
            Configured::new(net, Arc::new(Files(&[1])), store.clone(), settings).unwrap();
        let budget = configured.budget();
        let mut active = configured.activate(&mut env, false).await.unwrap();
        record(Phase::ColdStart, start.elapsed());

        let start = Instant::now();
        let seed = steps::seed(&mut active, &env, &signers).await.unwrap();
        record(Phase::Reseed, start.elapsed());
        assert!(matches!(seed, Seed::Imported { added: 1 }));
        sim.advance(Duration::from_secs(600));
        let start = Instant::now();
        steps::checkpoint(&mut active, &env).await.unwrap();
        record(Phase::Checkpoint, start.elapsed());
        let saved = store
            .load_routers(None, crate::recovery::PAGE)
            .await
            .unwrap();
        assert_eq!(saved.rows.len(), 1);
        assert!(!saved.more);

        let workers = active.workers();
        let generation = active.generation();
        let network = Network::with_workers(budget.clone(), workers.clone());
        let handle = network.handle();
        let mut owners = Vec::new();
        for _ in 0..settings.addresses {
            owners.push(handle.open_address(Default::default()).await.unwrap());
        }
        let renew = async || {
            let start = Instant::now();
            futures::future::join_all(
                owners
                    .iter()
                    .map(|owner| network.renew(owner.local().unwrap().1)),
            )
            .await;
            start.elapsed()
        };
        // Timestamp the same no-op at submission, on the FIFO worker, and
        // on return to the driver task. This separates queue/admission delay
        // from the cost of resuming the caller without instrumenting either.
        let probe = async || {
            let start = Instant::now();
            let ran = workers
                .run_wait(generation, 0, Instant::now)
                .await
                .unwrap()
                .value;
            (ran.duration_since(start), ran.elapsed())
        };
        let (queue, resume) = probe().await;
        record(Phase::WorkerIdle, queue);
        record(Phase::ResumeIdle, resume);
        network.advance_wall(300);
        record(Phase::RenewFour, renew().await);
        network.advance_wall(300);
        // Poll the in-memory reseed first so its verification is submitted
        // ahead of the probe. Never assume how quickly the worker takes it.
        let (seed, (queue, resume), renewed) = tokio::join!(
            biased;
            steps::seed(&mut active, &env, &signers),
            probe(),
            renew(),
        );
        assert!(matches!(seed.unwrap(), Seed::Imported { added: 0 }));
        record(Phase::WorkerAfterReseedSubmit, queue);
        record(Phase::ResumeDuringReseed, resume);
        record(Phase::RenewFourWithReseed, renewed);
        network.stop_forwarding().await;
        for owner in &owners {
            owner.closed().await;
        }
        drop((owners, handle, network));
        probe().await;
        assert!(matches!(
            active.shutdown(&env).await.unwrap(),
            Shutdown::Stopped
        ));
        assert_eq!(check(&budget.snapshot()), 0);
    }
    for (phase, mut samples) in timings {
        assert_eq!(samples.len(), SAMPLES);
        samples.sort_unstable();
        let percentile = |p: usize| samples[(SAMPLES * p).div_ceil(100) - 1].as_nanos();
        eprintln!(
            "phase={} samples={SAMPLES} p50_ns={} p95_ns={}",
            phase.as_str(),
            percentile(50),
            percentile(95)
        );
    }
}

// Keep several streams on the same ratchet, on two independent pairs
// of destinations. Only the floodfill and tunnel delivery are simulated.
#[tokio::test]
async fn active_ratchets_renew_and_checkpoint_when_other_sessions_fill_the_pool() {
    use crate::address::loopback::Network;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(75);
    let net = Arc::new(Dual::new(&sim));
    let store = Arc::new(Fake::default());
    let mut configured = Configured::new(
        net,
        Arc::new(Files(&[1])),
        store.clone(),
        Settings {
            memory_mib: 64,
            addresses: 4,
            workers: 1,
            ipv6: true,
            ..Default::default()
        },
    )
    .unwrap();
    let budget = configured.budget();
    let mut active = configured.activate(&mut env, false).await.unwrap();
    let workers = active.workers();
    let network = Network::with_workers(budget.clone(), workers.clone());
    let handle = network.handle();
    let mut owners = Vec::new();
    let mut channels = Vec::new();
    for _ in 0..2 {
        let a = handle.open_address(Default::default()).await.unwrap();
        let b = handle.open_address(Default::default()).await.unwrap();
        let mut listener = b.listen().await.unwrap();
        for port in 80..84 {
            let tx = a
                .connect_first(
                    b.local().unwrap().1,
                    port,
                    weaver_i2p_proto::session::Caller::SHARED,
                    weaver_i2p_proto::session::FirstBytes::NONE,
                )
                .await
                .unwrap();
            let (remote, rx) = listener.accept().await.unwrap();
            assert_eq!(remote, a.local().unwrap().1);
            channels.push((tx.stream, rx.stream));
        }
        owners.extend([a, b]);
    }
    // Other sessions take the rest of the pool.
    let full = budget
        .charge(Class::Sessions, budget.free(Class::Sessions))
        .unwrap();
    assert!(budget.charge(Class::Sessions, 1).is_err());
    assert_eq!(budget.used(Class::Sessions), budget.limit(Class::Sessions));
    for cycle in 0..4 {
        for (index, (tx, rx)) in channels.iter_mut().enumerate() {
            let packet = [cycle * 16 + index as u8; 512];
            let mut read = [0; 512];
            tx.write_all(&packet).await.unwrap();
            rx.read_exact(&mut read).await.unwrap();
            assert_eq!(packet, read);
            rx.write_all(&packet).await.unwrap();
            tx.read_exact(&mut read).await.unwrap();
            assert_eq!(packet, read);
        }
        // Cross the first LeaseSet's expiry with live streams. Keep the
        // packet clock independent of the simulated wall-clock steps.
        // The router's clock moves past the longest reseed back-off, so a
        // pass is due in every cycle.
        network.advance_wall(300);
        sim.advance(Duration::from_secs(1800));
        let renew = futures::future::join_all(
            owners
                .iter()
                .map(|owner| network.renew(owner.local().unwrap().1)),
        );
        let signers = [signer()];
        let ((), seed) = tokio::join!(
            async {
                renew.await;
            },
            steps::seed(&mut active, &env, &signers)
        );
        assert!(matches!(seed.unwrap(), Seed::Imported { .. }));
        steps::checkpoint(&mut active, &env).await.unwrap();
        check(&budget.snapshot());
    }
    let saved = store
        .load_routers(None, crate::recovery::PAGE)
        .await
        .unwrap();
    assert_eq!(saved.rows.len(), 1);
    assert!(!saved.more);
    eprintln!(
        "shared_streams={} active={:?}",
        channels.len(),
        budget.snapshot()
    );
    network.stop_forwarding().await;
    for owner in &owners {
        owner.closed().await;
    }
    drop((channels, owners, handle, network, full));
    // With one worker, a FIFO fence follows even a cancelled pump's
    // result disposal. Address closure alone can precede that release.
    workers
        .run_wait(active.generation(), 0, || ())
        .await
        .unwrap();
    assert!(matches!(
        active.shutdown(&env).await.unwrap(),
        Shutdown::Stopped
    ));
    for usage in budget.snapshot().classes {
        assert_eq!(usage.used, 0, "{usage:?}");
    }
}

async fn exercise(rounds: u32) {
    #[cfg(target_os = "android")]
    assert_eq!(Settings::default().memory_mib, 64);
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
    let mut env = sim.env(63);
    let net = Arc::new(Dual::new(&sim));
    let settings = Settings {
        memory_mib: 64,
        limits: Limits {
            links: 2000,
            ..Default::default()
        },
        udp_links: 4000,
        addresses: 64,
        ipv6: true,
        relay: (rounds > 0).then(Default::default),
        ..Settings::default()
    };
    let mut configured = Configured::new(
        net.clone(),
        Arc::new(Files(&[1])),
        Arc::new(Fake::default()),
        settings,
    )
    .unwrap();
    let budget = configured.budget();
    let mut active = configured.activate(&mut env, false).await.unwrap();
    let mut hubs = Vec::new();
    let mut controllers = Vec::new();
    for family in [Family::V4, Family::V6] {
        controllers.push(active.reachability(family).unwrap());
        if !settings.relay.is_some_and(|policy| policy.family == family) {
            hubs.push(
                active
                    .udp(family, settings.udp_links)
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
    }
    assert_eq!(net.v4.bindings().udp, 1);
    assert_eq!(net.v6.bindings().udp, 1);
    let (handle, mut requests) = active.addresses(settings.addresses.into()).unwrap();
    // The server holds a full local name table alongside the address queues.
    let mut names = handle.names().unwrap();
    let local = lease::destination(&[3; 32], &[8; 352]).unwrap();
    let destination = crate::names::destination(&local).unwrap();
    let label = "a".repeat(60);
    let name = |i: usize| format!("{label}.{label}.{label}.{label}{i:03}.i2p");
    for i in 0..1000 {
        names.set(&name(i), destination).unwrap();
    }
    let mut openings = Vec::new();
    for _ in 0..settings.addresses {
        let mut opening = Box::pin(handle.open_address(Default::default()));
        assert!(futures::poll!(&mut opening).is_pending());
        openings.push(opening);
    }
    // Eight full addresses waiting for publication, the rest still queued.
    let mut destinations = Vec::new();
    for seed in 91..99 {
        destinations.push(requests.next(sim.env(seed)).await.unwrap());
    }
    let before = budget.snapshot();
    assert!(matches!(
        steps::seed(&mut active, &env, &[signer()]).await.unwrap(),
        Seed::Imported { added: 1 }
    ));
    let seeded = budget.snapshot();
    check(&seeded);
    assert_eq!(
        seeded.get(Class::Control).high_water,
        before.get(Class::Control).used + crate::bootstrap::CONTROL_BYTES
    );
    // One source verified at a time, and only the kept records stay charged.
    let directory = seeded.get(Class::Directory).high_water - before.get(Class::Directory).used;
    assert!(directory > 0 && directory <= crate::bootstrap::DIRECTORY_BYTES / 2);
    assert!(seeded.classes.iter().all(|usage| usage.refusals == 0));
    eprintln!("cold_start={seeded:?}");
    let remote: Vec<_> = (4..12)
        .map(|seed| Bytes::copy_from_slice(&lease::destination(&[seed; 32], &[9; 352]).unwrap()))
        .collect();
    let mut streams = Streams::new(
        Bytes::copy_from_slice(&local),
        [3; 32].into(),
        budget.clone(),
        active.workers(),
        active.generation(),
    )
    .unwrap();
    // As many streams as the address's share admits, up to 32 a peer.
    let held = u16::try_from(streams.limit().min(256)).unwrap();
    assert!(held >= 64, "{held}");
    let handles: Vec<_> = (0..held)
        .map(|port| {
            streams
                .open(&mut env, remote[usize::from(port / 32)].clone(), port, 80)
                .unwrap()
                .1
        })
        .collect();
    let measured = if rounds > 0 {
        pressure(&budget, &sim, &env, rounds)
    } else {
        budget.snapshot()
    };
    // Both live UDP sockets retain their receive batches.
    assert_eq!(
        budget.snapshot().get(Class::Links).used,
        seeded.get(Class::Links).used
    );
    sim.advance(Duration::from_secs(600));
    assert!(matches!(
        steps::seed(&mut active, &env, &[signer()]).await.unwrap(),
        Seed::Imported { added: 0 }
    ));
    steps::checkpoint(&mut active, &env).await.unwrap();
    check(&budget.snapshot());
    streams.revoke();
    drop((handles, streams, destinations, requests, controllers, hubs));
    assert!(matches!(
        active.shutdown(&env).await.unwrap(),
        Shutdown::Stopped
    ));
    assert_eq!(names.resolve(&name(999)).unwrap(), destination);
    drop(names);
    for opening in openings {
        assert!(matches!(opening.await, Err(crate::address::Error::Down)));
    }
    assert_eq!(net.v4.bindings().udp + net.v6.bindings().udp, 0);
    for usage in budget.snapshot().classes {
        assert_eq!(usage.used, 0);
        assert_eq!(budget.used(usage.class), 0);
        assert_eq!(usage.refusals, measured.get(usage.class).refusals);
    }
}
