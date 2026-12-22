// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

pub(super) const MAPPED_PORT: u16 = 26_881;

pub(super) struct Noise {
    receiver: SocketAddr,
    frames: AtomicUsize,
    injected: AtomicUsize,
    largest: AtomicUsize,
}

impl Noise {
    fn new(receiver: SocketAddr) -> Self {
        Self {
            receiver,
            frames: Default::default(),
            injected: Default::default(),
            largest: Default::default(),
        }
    }

    // An initial burst larger than the stranger queue, then more packets
    // every sixteen large encrypted application datagrams, independent of time.
    // The driver recognises one source as the connected peer. The other
    // binding requests have no matching offer or connection.
    pub(super) fn insert(
        &self,
        tx: &mpsc::Sender<Packet>,
        from: SocketAddr,
        to: SocketAddr,
        data: &[u8],
    ) {
        if to != self.receiver || data.first() != Some(&23) || data.len() < 900 {
            return;
        }
        self.largest.fetch_max(data.len(), Relaxed);
        let frame = self.frames.fetch_add(1, Relaxed);
        if !frame.is_multiple_of(16) {
            return;
        }
        let count = if frame == 0 { 320u16 } else { 16 };
        for n in 0..count {
            let mut transaction = [0u8; 12];
            transaction[..2].copy_from_slice(&n.to_be_bytes());
            transaction[2..10].copy_from_slice(&(frame as u64).to_be_bytes());
            let packet = weaver_webrtc::stun::binding_request(transaction);
            if n.is_multiple_of(16) {
                tx.try_send((packet.clone(), from)).unwrap();
            }
            let stranger = SocketAddr::from(([11, 0, 1, 3], 12000 + n));
            tx.try_send((packet, stranger)).unwrap();
        }
        self.injected
            .fetch_add(usize::from(count + count / 16), Relaxed);
    }
}

async fn repeated_target_through_mapping(strict: bool) {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let target = SocketAddr::from(([11, 0, 0, 2], 6881));
    let mapped = SocketAddr::from(([11, 0, 0, 1], MAPPED_PORT));
    // Both torrents need this receive socket. Hold them open while
    // measuring the live candidates on each side of the exchange.
    let wire = Wire::new(Some(mapped));
    let a = session(&left, &wire, 1, Mode::Mapped { strict }).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    assert_ne!(a.listen_addr(), Some(mapped));
    let first = Transfer::new("primary", &a, &b).await;
    let second = Transfer::new("additional", &b, &a).await;

    assert_eq!(
        exchange(&a, &b, first.seed.info_hash(), false, None).await,
        Some(target)
    );
    wire.held.notified().await;
    assert!(a.webrtc_metrics().contains(&("address_mapping", 1)));
    assert!(b.webrtc_metrics().contains(&("address_route", 1)));
    let extra = exchange(&a, &b, second.seed.info_hash(), false, None)
        .await
        .unwrap();
    assert_ne!(extra.port(), target.port());
    // The offerer reuses its mapping. The answerer's extra socket
    // contributes a second public route candidate only while in use.
    assert!(a.webrtc_metrics().contains(&("address_mapping", 1)));
    assert!(b.webrtc_metrics().contains(&("address_route", 2)));
    wire.release.add_permits(1);
    tokio::join!(first.verify(), second.verify());

    // A strict gateway never accepts an inbound packet from a new port
    // before the local peer sends there, even on the same remote IP.
    assert_eq!(
        wire.ports.lock()[&mapped].contacts,
        strict.then(|| HashSet::from([target, extra]))
    );
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn open_nat_allows_an_extra_remote_socket() {
    repeated_target_through_mapping(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn strict_nat_requires_a_fresh_check_for_the_extra_remote_port() {
    repeated_target_through_mapping(true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_mapped_routers_keep_private_extra_ports_out_of_sdp() {
    for (strict, remote_strict) in [(false, false), (false, true), (true, false), (true, true)] {
        let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let target = SocketAddr::from(([11, 0, 0, 2], MAPPED_PORT));
        let wire = Wire::new(Some(target));
        let a = session(&left, &wire, 1, Mode::Mapped { strict }).await;
        let b = session(
            &right,
            &wire,
            2,
            Mode::Mapped {
                strict: remote_strict,
            },
        )
        .await;
        let first = Transfer::new("mapped", &a, &b).await;
        let second = Transfer::new("private_extra", &b, &a).await;
        assert_eq!(
            exchange(&a, &b, first.seed.info_hash(), false, None).await,
            Some(target)
        );
        wire.held.notified().await;
        // Only the main port has a forwarding rule. A check from the
        // extra socket is the sole way its address can become known.
        let before: HashSet<_> = wire.ports.lock().keys().copied().collect();
        let candidates = relay(&a, &b, second.seed.info_hash(), false, None, None)
            .await
            .unwrap();
        assert!(candidates.is_empty());
        for session in [&a, &b] {
            let metrics = session.webrtc_metrics();
            assert!(metrics.contains(&("address_mapping", 1)));
            assert!(metrics.contains(&("address_route", 0)));
        }
        let after: HashSet<_> = wire.ports.lock().keys().copied().collect();
        let added: Vec<_> = after.difference(&before).copied().collect();
        assert_eq!(added.len(), 1);
        let extra = added[0];
        assert_eq!(extra.ip(), target.ip());
        let mapped = SocketAddr::from(([11, 0, 0, 1], MAPPED_PORT));
        wire.release.add_permits(1);
        if strict {
            // A port-restricted offerer has no destination for a reciprocal
            // check. Observe the actual refusal and cancel that setup.
            while !wire.filtered.lock().contains(&(extra, mapped)) {
                tokio::task::yield_now().await;
            }
            assert_eq!(
                wire.ports.lock()[&mapped].contacts,
                Some(HashSet::from([target]))
            );
            assert!(!wire.sent.lock().contains(&(extra, 23)));
            assert_eq!(second.download.totals().downloaded_bytes, 0);
            for session in [&a, &b] {
                session.rtc.as_ref().unwrap().end(second.seed.info_hash());
            }
            first.verify().await;
        } else {
            tokio::join!(first.verify(), second.verify());
            assert!(wire.sent.lock().contains(&(extra, 23)));
        }
        assert_eq!(
            wire.ports.lock()[&extra].contacts,
            remote_strict.then(|| HashSet::from([mapped]))
        );
        a.stop().await;
        b.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run alone, measures the process-wide offer and signalling grants"]
async fn shared_transfer_with_ten_pending_offers_measures_queue_depths() {
    use crate::webtorrent::Shared;
    use weaver_webrtc::budget::Class;

    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    let transfer = Transfer::new("queue_depths", &a, &b).await;
    let hash = transfer.seed.info_hash();
    let watch = async |session: &Session| {
        Shared::measure_ingress(async {
            let endpoint = session.rtc.as_ref().unwrap();
            let id = rtc_peer_id(session.identity().peer_id);
            endpoint.prepare(hash, id).await.unwrap();
        })
        .await
    };
    let seed = watch(&a).await;
    let download = watch(&b).await;

    // Keep one tracker's full set of offers outstanding while the other
    // relays the exchange. Check the charges by reserving the exact balance.
    let endpoint = a.rtc.as_ref().unwrap();
    let tracker = "wss://offers.invalid".parse().unwrap();
    let offers = endpoint.offers(hash, &tracker, 10).unwrap();
    assert_eq!(offers.len(), 10);
    let largest = offers
        .iter()
        .map(|o| {
            assert_eq!(o.description.candidates.len(), 1);
            o.description.encode().len()
        })
        .max()
        .unwrap();
    let budget = &endpoint.signalling().budget;
    for (class, remaining) in [
        (Class::Offer, 16_384 - offers.len()),
        (Class::Signalling, (16 << 20) - 1024 * offers.len()),
    ] {
        let _balance = budget.reserve(class, remaining).unwrap();
        assert!(budget.reserve(class, 1).is_none());
    }
    exchange(&a, &b, hash, false, None).await.unwrap();
    transfer.verify().await;
    let data_ports: HashSet<_> = wire
        .sent
        .lock()
        .iter()
        .filter_map(|&(addr, kind)| (kind == 23).then_some(addr))
        .collect();
    assert_eq!(
        data_ports,
        HashSet::from([a.listen_addr().unwrap(), b.listen_addr().unwrap()])
    );
    eprintln!(
        "{} verified bytes on two shared ports, 10 offers, 10240 signalling bytes, largest SDP {largest}",
        transfer.expected.len()
    );
    for (side, sample) in [("seed", seed), ("download", download)] {
        let packets = sample.encrypted.load(Relaxed);
        assert!(packets > 0 && sample.peer.load(Relaxed) > 0);
        let per_poll = sample.per_poll.load(Relaxed);
        assert!((1..=64).contains(&per_poll));
        eprintln!(
            "{side} received {packets} application datagrams, peak processed per peer poll {per_poll}/64, largest {}/1500 bytes, peak queue slots regular {}/4096, setup {}/256, strangers {}/256, peer {}/64",
            sample.largest.load(Relaxed),
            sample.regular.load(Relaxed),
            sample.setup.load(Relaxed),
            sample.strangers.load(Relaxed),
            sample.peer.load(Relaxed),
        );
    }
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "measure concurrent ingress on one shared port across eight sessions"]
async fn shared_listener_receives_seven_concurrent_torrents() {
    use crate::webtorrent::Shared;
    use futures::future::join_all;

    let wire = Wire::new(None);
    let home = TempDir::new().unwrap();
    let receiver = session(&home, &wire, 1, Mode::Shared).await;
    let mut sources = Vec::new();
    for id in 2..=8 {
        let dir = TempDir::new().unwrap();
        let seed = session(&dir, &wire, id, Mode::Shared).await;
        let transfer = Transfer::new(&format!("concurrent_{id}"), &seed, &receiver).await;
        sources.push((dir, seed, transfer));
    }
    let sample = Shared::measure_ingress(async {
        let endpoint = receiver.rtc.as_ref().unwrap();
        let id = rtc_peer_id(receiver.identity().peer_id);
        endpoint
            .prepare(sources[0].2.seed.info_hash(), id)
            .await
            .unwrap();
    })
    .await;
    let receive = async |seed: &Session, transfer: &Transfer| {
        exchange(seed, &receiver, transfer.seed.info_hash(), false, None)
            .await
            .unwrap();
        transfer.verify().await;
    };
    join_all(sources.iter().map(|(_, s, t)| receive(s, t))).await;
    let ports: HashSet<_> = wire
        .sent
        .lock()
        .iter()
        .filter_map(|&(addr, kind)| (kind == 23).then_some(addr))
        .collect();
    assert_eq!(ports.len(), 8);
    assert!(ports.contains(&receiver.listen_addr().unwrap()));
    let per_poll = sample.per_poll.load(Relaxed);
    assert!((1..=64).contains(&per_poll));
    eprintln!(
        "verified {} bytes, peak per poll {per_poll}/64, regular {}/4096, setup {}/256, strangers {}/256, peer {}/64",
        sources
            .iter()
            .map(|(_, _, t)| t.expected.len())
            .sum::<usize>(),
        sample.regular.load(Relaxed),
        sample.setup.load(Relaxed),
        sample.strangers.load(Relaxed),
        sample.peer.load(Relaxed),
    );
    for (_, seed, _) in &sources {
        seed.stop().await;
    }
    receiver.stop().await;
}

/// Answers each large application datagram of one sender with several
/// small ones from the peer it was sent to, as a receiver that acknowledges
/// often does. They fail authentication, so only their arrival counts.
pub(super) struct Echo {
    sender: IpAddr,
    answered: AtomicUsize,
    // The session that takes back its permit for the peer while the first
    // batch of several application datagrams is on its way out.
    withdraws: std::sync::OnceLock<std::sync::Weak<Session>>,
    // That batch's length, and what left from its first datagram on.
    batch: AtomicUsize,
    left: AtomicUsize,
}

impl Echo {
    const EACH: usize = 4;
    // Only an open channel carries application datagrams this large.
    const DATA: usize = 900;

    fn new() -> Self {
        Self {
            sender: IpAddr::from([11, 0, 0, 1]),
            answered: Default::default(),
            withdraws: Default::default(),
            batch: Default::default(),
            left: Default::default(),
        }
    }

    pub(super) fn withdraw(&self, from: SocketAddr, bytes: &[u8], parts: &[(usize, SocketAddr)]) {
        if from.ip() == self.sender
            && bytes.first() == Some(&23)
            && matches!(parts, [(first, _), _, ..] if *first >= Self::DATA)
            && let Some(session) = self.withdraws.get().and_then(std::sync::Weak::upgrade)
            && self
                .batch
                .compare_exchange(0, parts.len(), Relaxed, Relaxed)
                .is_ok()
        {
            session.hold_ip_filter(crate::IpFilter {
                blocked: Arc::new(crate::IpRanges::new(
                    std::iter::once(Ipv4Addr::new(11, 0, 0, 2)..Ipv4Addr::new(11, 0, 0, 3)),
                    [],
                )),
                no_privileged_ports: false,
                trackers: true,
            });
        }
    }

    pub(super) fn count(&self, from: SocketAddr) {
        if from.ip() == self.sender && self.batch.load(Relaxed) != 0 {
            self.left.fetch_add(1, Relaxed);
        }
    }

    pub(super) fn answer(
        &self,
        tx: &mpsc::Sender<Packet>,
        from: SocketAddr,
        to: SocketAddr,
        data: &[u8],
    ) {
        if from.ip() != self.sender || data.first() != Some(&23) || data.len() < Self::DATA {
            return;
        }
        for _ in 0..Self::EACH {
            // The socket's own queue may be full. That loss is upstream of
            // the queue under test and has no counter here.
            if tx.try_send((vec![23; 64], to)).is_ok() {
                self.answered.fetch_add(1, Relaxed);
            }
        }
    }
}

// A sender with a full window has more to send after every batch. What the
// other side returns meanwhile must reach the core and not overflow the
// peer's own queue.
#[tokio::test(flavor = "multi_thread")]
async fn a_busy_sender_takes_every_packet_that_arrives_between_its_batches() {
    use crate::session_stats::webrtc::WebRtcFamily;

    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let mut wire = Wire::new(None);
    Arc::get_mut(&mut wire).unwrap().echo = Some(Echo::new());
    let a = session(&left, &wire, 1, Mode::Dedicated).await;
    let b = session(&right, &wire, 2, Mode::Dedicated).await;
    let transfer = Transfer::sized("busy_sender", 8 << 20, &a, &b).await;
    exchange(&a, &b, transfer.seed.info_hash(), false, None)
        .await
        .unwrap();
    transfer.verify().await;
    let answered = wire.echo.as_ref().unwrap().answered.load(Relaxed);
    let dropped: Vec<_> = a
        .webrtc_snapshot()
        .into_iter()
        .filter(|(metric, _)| metric.descriptor().1 == WebRtcFamily::PacketDrop("peer_queue"))
        .map(|(_, n)| n)
        .collect();
    assert!(answered > 64, "{answered}");
    assert_eq!(dropped, [0], "of {answered} packets");
    a.stop().await;
    b.stop().await;
}

// The batch on its way out is the last thing the peer gets, on a socket
// shared with uTP as on one of WebRTC's own.
#[tokio::test(flavor = "multi_thread")]
async fn a_permit_taken_back_during_a_batch_holds_every_later_packet() {
    permit_taken_back(|| Mode::Dedicated).await;
    permit_taken_back(|| Mode::Shared).await;
}

async fn permit_taken_back(mode: impl Fn() -> Mode) {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let mut wire = Wire::new(None);
    Arc::get_mut(&mut wire).unwrap().echo = Some(Echo::new());
    let a = session(&left, &wire, 1, mode()).await;
    let b = session(&right, &wire, 2, mode()).await;
    let echo = wire.echo.as_ref().unwrap();
    assert!(echo.withdraws.set(Arc::downgrade(&a)).is_ok());
    let transfer = Transfer::sized("withdrawn", 8 << 20, &a, &b).await;
    exchange(&a, &b, transfer.seed.info_hash(), false, None)
        .await
        .unwrap();
    while !a.webrtc_metrics().contains(&("ended_refused", 1)) {
        tokio::task::yield_now().await;
    }
    a.stop().await;
    b.stop().await;
    let (batch, left) = (echo.batch.load(Relaxed), echo.left.load(Relaxed));
    assert!((2..=16).contains(&batch), "{batch}");
    assert_eq!(left, batch);
}

#[tokio::test(flavor = "multi_thread")]
async fn download_survives_unmatched_packets_on_the_shared_listener() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let mut wire = Wire::new(None);
    let receiver = SocketAddr::from(([11, 0, 0, 2], 6881));
    Arc::get_mut(&mut wire).unwrap().noise = Some(Noise::new(receiver));
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    let transfer = Transfer::new("under_load", &a, &b).await;
    let dropped = || packets_dropped(&b);
    let before = dropped();
    exchange(&a, &b, transfer.seed.info_hash(), false, None)
        .await
        .unwrap();
    transfer.verify().await;
    assert!(wire.noise.as_ref().unwrap().injected.load(Relaxed) >= 340);
    assert!(dropped() > before);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "run alone, consumes process-wide packet and signalling credits"]
async fn verified_transfer_with_saturated_hub_and_packet_pressure() {
    use crate::webtorrent::SOCKET_SPACE;
    use weaver_webrtc::budget::Class;
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let receiver = SocketAddr::from(([11, 0, 0, 2], 6881));
    let mut wire = Wire::new(Some(receiver));
    Arc::get_mut(&mut wire).unwrap().noise = Some(Noise::new(receiver));
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    wire.hold_when_open.set(Arc::downgrade(&b)).unwrap();
    let transfer = Transfer::new("pressure", &a, &b).await;
    let hash = transfer.seed.info_hash();
    exchange(&a, &b, hash, false, None).await.unwrap();
    wire.held.notified().await;
    assert_eq!(transfer.download.totals().downloaded_bytes, 0);

    // Freeze only the test tracker's upgrade. Both sessions and their
    // drivers continue running until the file has been verified.
    let endpoint = b.rtc.as_ref().unwrap().clone();
    let (ready, full) = tokio::sync::oneshot::channel();
    let (release, done) = tokio::sync::oneshot::channel();
    let hub = tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(async move {
                let _clock = crate::upnp::tests::hold_clock();
                let signal = endpoint.signalling();
                let _pressure = signal.hub.saturate(signal.budget.clone()).await;
                // Both sockets need full message credit, even during upgrade.
                // Leave room for exactly one offer beside them.
                let budget = &signal.budget;
                let held = budget
                    .reserve(Class::Signalling, (16 << 20) - 2 * SOCKET_SPACE - 1024)
                    .unwrap();
                let tracker = "wss://pressure.invalid".parse().unwrap();
                let cert = Identity::generate(1_800_000_000).unwrap();
                let offers = signal.offers(hash, &tracker, &cert, 10).unwrap();
                assert_eq!(offers.len(), 1);
                assert!(signal.offers(hash, &tracker, &cert, 10).unwrap().is_empty());
                let priority = budget.reserve(Class::Signalling, SOCKET_SPACE).unwrap();
                ready.send(()).unwrap();
                let _ = done.await;
                drop((priority, held));
                assert!(signal.take(hash, &tracker, offers[0].id).is_some());
                assert_eq!(signal.offers(hash, &tracker, &cert, 10).unwrap().len(), 10);
            })
    });
    full.await.unwrap();
    let budget = &b.rtc.as_ref().unwrap().signalling().budget;
    assert!(budget.reserve(Class::Signalling, 1).is_none());
    let packets = budget.reserve(Class::Packet, 7 << 20).unwrap();
    assert!(
        budget
            .reserve_with_headroom(Class::Packet, 1, 1 << 20)
            .is_none()
    );
    let drops = || packets_dropped(&b);
    let before = drops();
    wire.release.add_permits(1);
    transfer.verify().await;
    let dropped = drops() - before;
    let noise = wire.noise.as_ref().unwrap();
    let injected = noise.injected.load(Relaxed);
    let largest = noise.largest.load(Relaxed);
    assert!(injected > 340 && dropped > 340);
    assert!(largest <= 1500);
    eprintln!(
        "{} verified bytes, {injected} injected, {dropped} dropped, largest data datagram {largest}/1500",
        transfer.expected.len()
    );
    assert!(budget.reserve(Class::Signalling, 1).is_none());
    drop(packets);
    release.send(()).unwrap();
    hub.await.unwrap();
    a.stop().await;
    b.stop().await;
}

pub(super) async fn tcp_seed(
    seed_dir: &TempDir,
    torrent: &TestTorrent,
) -> (Arc<Session>, ManagedTorrentHandle, SocketAddr) {
    // The seed has just a task-owned TCP loopback listener. No discovery
    // or tracker is enabled and only the middle session learns its address.
    let seed = Session::new_with_opts(
        seed_dir.path().into(),
        SessionOptions {
            encryption: EncryptionPolicy::Require,
            disable_pex: true,
            connect: Some(crate::ConnectionOptions {
                enable_utp: Some(false),
                ..Default::default()
            }),
            ..isolated_session_opts(true)
        },
    )
    .await
    .unwrap();
    let held = MemoryStorageFactory::holding(vec![torrent.content.clone()]);
    let seeding = seed
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(held.clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    seeding.wait_until_completed().await.unwrap();
    assert!(!seed.uses_utp());
    assert!(!seeding.networks().holds(Network::Rtc));
    let addr = seed.listen_addr().unwrap();
    assert!(addr.ip().is_loopback());
    (seed, seeding, addr)
}

pub(super) async fn start_relay(middle: &ManagedTorrentHandle, addr: SocketAddr) {
    while !middle
        .peers()
        .iter()
        .any(|peer| peer.connection == crate::ConnectionKind::Rtc)
    {
        tokio::task::yield_now().await;
    }
    assert_eq!(middle.totals().downloaded_bytes, 0);
    middle
        .live()
        .unwrap()
        .add_peer(addr, crate::PeerSourceFlag::Tracker);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tcp_only_seed_reaches_a_web_rtc_only_downloader_through_a_mixed_peer() {
    let seed_dir = TempDir::new().unwrap();
    let relay_dir = TempDir::new().unwrap();
    let end_dir = TempDir::new().unwrap();
    let torrent = TestTorrent::new("mixed", 128 * 1024 + 119, 16 * 1024)
        .await
        .unwrap();
    let (seed, seeding, addr) = tcp_seed(&seed_dir, &torrent).await;

    let mut wire = Wire::new(None);
    Arc::get_mut(&mut wire).unwrap().tcp_seed = Some(addr);
    let relay = session(&relay_dir, &wire, 1, Mode::Dedicated).await;
    let end = session(&end_dir, &wire, 2, Mode::Dedicated).await;
    let relay_store = MemoryStorageFactory::default();
    let end_store = MemoryStorageFactory::default();
    let middle = add(&relay, &torrent, &relay_store).await;
    let final_peer = add(&end, &torrent, &end_store).await;
    exchange(&end, &relay, middle.info_hash(), false, None)
        .await
        .unwrap();
    start_relay(&middle, addr).await;
    middle.wait_until_completed().await.unwrap();
    final_peer.wait_until_completed().await.unwrap();
    assert_eq!(relay_store.log.file_contents(0), torrent.content);
    assert_eq!(end_store.log.file_contents(0), torrent.content);
    assert!(seeding.totals().uploaded_bytes > 0);
    assert!(middle.totals().uploaded_bytes > 0);
    assert!(final_peer.resume_peers().unwrap().peers.is_empty());
    end.stop().await;
    relay.stop().await;
    seed.stop().await;
}
