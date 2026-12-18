// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

pub(super) const MAPPED_PORT: u16 = 26_881;

pub(super) struct Noise {
    receiver: SocketAddr,
    sent: std::sync::atomic::AtomicBool,
}

impl Noise {
    fn new(receiver: SocketAddr) -> Self {
        Self {
            receiver,
            sent: Default::default(),
        }
    }

    // One batch before the first large encrypted application datagram.
    // The driver recognises one source as the connected peer. The other
    // binding requests have no matching offer or connection.
    pub(super) fn insert(
        &self,
        tx: &mpsc::Sender<Packet>,
        from: SocketAddr,
        to: SocketAddr,
        data: &[u8],
    ) {
        if to != self.receiver
            || data.first() != Some(&23)
            || data.len() < 900
            || self.sent.swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        for n in 0..320u16 {
            let mut transaction = [0u8; 12];
            transaction[..2].copy_from_slice(&n.to_be_bytes());
            let packet = weaver_webrtc::stun::binding_request(transaction);
            if n.is_multiple_of(16) {
                tx.try_send((packet.clone(), from)).unwrap();
            }
            let stranger = SocketAddr::from(([11, 0, 1, 3], 12000 + n));
            tx.try_send((packet, stranger)).unwrap();
        }
    }
}

async fn repeated_target_through_mapping(strict: bool) {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let target = SocketAddr::from(([11, 0, 0, 2], 6881));
    let mapped = SocketAddr::from(([11, 0, 0, 1], MAPPED_PORT));
    let wire = Wire::new(Some(target));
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
    let extra = exchange(&a, &b, second.seed.info_hash(), false, None)
        .await
        .unwrap();
    assert_ne!(extra.port(), target.port());
    wire.release.add_permits(1);
    tokio::join!(first.verify(), second.verify());

    // A strict gateway never accepts an inbound packet from a new port
    // before the local peer sends there, even on the same remote IP.
    assert_eq!(
        wire.ports.lock()[&mapped].contacts,
        strict.then(|| HashSet::from([target, extra]))
    );
    assert!(
        a.webrtc_metrics()
            .iter()
            .any(|&(name, count)| name == "address_mapping" && count >= 2)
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
async fn download_survives_unmatched_packets_on_the_shared_listener() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let mut wire = Wire::new(None);
    let receiver = SocketAddr::from(([11, 0, 0, 2], 6881));
    Arc::get_mut(&mut wire).unwrap().noise = Some(Noise::new(receiver));
    let a = session(&left, &wire, 1, Mode::Shared).await;
    let b = session(&right, &wire, 2, Mode::Shared).await;
    let transfer = Transfer::new("under_load", &a, &b).await;
    let dropped = || {
        b.webrtc_metrics()
            .into_iter()
            .find(|(name, _)| *name == "packets_dropped")
            .unwrap()
            .1
    };
    let before = dropped();
    exchange(&a, &b, transfer.seed.info_hash(), false, None)
        .await
        .unwrap();
    transfer.verify().await;
    assert!(
        wire.noise
            .as_ref()
            .unwrap()
            .sent
            .load(std::sync::atomic::Ordering::Acquire)
    );
    assert!(dropped() > before);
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
