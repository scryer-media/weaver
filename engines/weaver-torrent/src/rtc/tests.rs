// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::net::SocketAddr;

use crate::{
    AddTorrent, AddTorrentOptions, EncryptionPolicy, Session, SessionOptions,
    listen::Accept,
    peer_handle::{Candidate, PeerHandle, TrackerPeerId},
    peer_info_reader::tests::halves,
    peer_protocol::Handshake,
    storage::StorageFactory,
    stream_connect::{ConnectionKind, Link},
    tests::embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
    torrent_state::ManagedTorrentHandle,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, DuplexStream},
    sync::{Mutex, mpsc},
};

/// Each session has only this accept queue. The test pairs two endpoints
/// directly, taking the place of the tracker and the ICE and DTLS exchanges.
pub(crate) struct FakeRtc {
    session: std::sync::OnceLock<std::sync::Weak<Session>>,
    signalling: Signalling,
    mappings: std::sync::OnceLock<crate::tracker::ListenPort>,
    tx: mpsc::Sender<anyhow::Result<Link>>,
    rx: Mutex<mpsc::Receiver<anyhow::Result<Link>>>,
    ended: parking_lot::Mutex<Vec<Id20>>,
    finished: parking_lot::Mutex<Vec<Id20>>,
}

impl Accept for FakeRtc {
    const KIND: ConnectionKind = ConnectionKind::Rtc;

    async fn accept(&self) -> anyhow::Result<Link> {
        self.rx
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("endpoint closed"))?
    }
}

impl Fixture for FakeRtc {
    fn room(&self) -> Option<usize> {
        Some(self.tx.capacity())
    }

    fn signal(&self) -> &Signalling {
        &self.signalling
    }

    fn watch(&self, mappings: crate::tracker::ListenPort) {
        assert!(self.mappings.set(mappings).is_ok());
    }

    fn finished(&self, hash: Id20) {
        self.signalling.end(hash, None);
        self.finished.lock().push(hash);
    }

    fn ended(&self, hash: Id20) {
        self.signalling.end(hash, None);
        self.ended.lock().push(hash);
    }
}

#[tokio::test(start_paused = true)]
async fn offers_accept_early_checks_and_end_on_answer_expiry_or_revocation() {
    use weaver_webrtc::{
        ice::{Ice, SentOffer},
        sdp::{Allowed, Description},
    };
    let (tx, rx) = mpsc::channel(4);
    let rtc = FakeRtc {
        session: Default::default(),
        tx,
        rx: Mutex::new(rx),
        signalling: Default::default(),
        mappings: Default::default(),
        ended: Default::default(),
        finished: Default::default(),
    };
    let hash = Id20::new([1; 20]);
    let url = "wss://tracker.invalid".parse().unwrap();
    let other = "wss://other.invalid".parse().unwrap();
    let offers = rtc.offers(hash, &url, 3).unwrap();
    let offer = &offers[0];
    let peer = Id20::new([8; 20]);
    let answer = |index: usize| crate::webtorrent::Remote {
        peer,
        id: offers[index].id,
        description: Description::local([6; 24], [9; 32], Some(&offers[index].description), &[]),
    };
    let mut remote = offer.description.clone();
    let addr = Allowed::check("11.0.0.1:4444".parse().unwrap(), |_| true).unwrap();
    remote.candidates.push(weaver_webrtc::sdp::Candidate {
        address: addr.addr(),
        priority: 1,
    });
    let now = tokio::time::Instant::now().into_std();
    let mut ice = Ice::new(
        SentOffer::new(answer(0).description),
        remote,
        false,
        [7; 32],
        now,
        Default::default(),
        |_| true,
    );
    let mut check = vec![];
    assert_eq!(ice.check(&mut check, now), Some(addr));
    let mut response = vec![];
    assert!(
        rtc.signalling
            .early(offer.description.ufrag(), &check, addr, &mut response)
    );
    assert!(!response.is_empty());
    assert!(!rtc.answered(hash, &other, answer(0)));
    assert!(!rtc.answered(peer, &url, answer(0)));
    tokio::time::advance(std::time::Duration::from_secs(119)).await;
    assert!(rtc.answered(hash, &url, answer(0)));
    assert!(!rtc.answered(hash, &url, answer(0)));
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    assert!(!rtc.answered(hash, &url, answer(1)));
    let revoked = rtc.offers(hash, &url, 1).unwrap().pop().unwrap();
    rtc.end(hash);
    assert!(!rtc.answered(
        hash,
        &url,
        crate::webtorrent::Remote {
            id: revoked.id,
            ..answer(2)
        }
    ));
}

impl FakeRtc {
    pub(crate) fn push(
        &self,
        stream: DuplexStream,
        addr: SocketAddr,
        hash: Id20,
        ours: bool,
    ) -> Arc<std::sync::atomic::AtomicBool> {
        self.ready().unwrap();
        let (reader, writer) = halves(stream);
        let mut link = Link::new(
            ConnectionKind::Rtc,
            PeerHandle::Rtc(addr.into()),
            reader,
            writer,
            None,
        );
        let checked = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let session = self.session.get().unwrap().upgrade().unwrap();
        let offered_by = if ours { OfferedBy::Us } else { OfferedBy::Peer };
        let Some(reservation) =
            session.reserve_rtc(hash, TrackerPeerId(Id20::new([0; 20])), offered_by)
        else {
            return checked;
        };
        link.rtc = Some(Offer {
            hash,
            ours,
            reservation: Box::new(reservation),
            checked: checked.clone(),
        });
        self.tx.try_send(Ok(link)).unwrap();
        checked
    }

    fn probe(&self, addr: SocketAddr, hash: Id20) -> DuplexStream {
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        self.push(ours, addr, hash, false);
        theirs
    }
}

pub(crate) async fn session(dir: &TempDir, id: u8) -> (Arc<Session>, Arc<FakeRtc>) {
    let (tx, rx) = mpsc::channel(8);
    let rtc = Arc::new(FakeRtc {
        session: Default::default(),
        tx,
        rx: Mutex::new(rx),
        signalling: Signalling::default(),
        mappings: Default::default(),
        ended: Default::default(),
        finished: Default::default(),
    });
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            rtc: Some(rtc.clone()),
            identity: Some(crate::Identity {
                peer_id: Id20::new([id; 20]),
                version: "Test/1.0".into(),
                ..Default::default()
            }),
            encryption: EncryptionPolicy::Require,
            peer_limit: Some(1),
            ..isolated_session_opts(false)
        },
    )
    .await
    .unwrap();
    rtc.session.set(Arc::downgrade(&session)).unwrap();
    (session, rtc)
}

#[tokio::test]
async fn torrent_rule_can_disable_the_session_endpoint() {
    let dir = TempDir::new().unwrap();
    let (session, _) = session(&dir, 1).await;
    let torrent = TestTorrent::new("rtc_disabled", 2048, 1024).await.unwrap();
    let mut options = weaver_json::to_value(&AddTorrentOptions::default()).unwrap();
    options
        .as_object_mut()
        .unwrap()
        .insert("disable_webrtc", true);
    let mut options: AddTorrentOptions = weaver_json::from_value(options).unwrap();
    options.storage_factory = Some(MemoryStorageFactory::default().clone_box());
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(options),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    assert!(!handle.networks().holds(crate::peer_handle::Network::Rtc));
    session.stop().await;
}

async fn add(
    session: &Arc<Session>,
    torrent: &TestTorrent,
    storage: &MemoryStorageFactory,
) -> ManagedTorrentHandle {
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    handle
}

#[tokio::test]
async fn rtc_ordinary_pause_requests_a_graceful_finish() {
    let dir = TempDir::new().unwrap();
    let (session, rtc) = session(&dir, 1).await;
    let torrent = TestTorrent::new("ordinary_pause", 2048, 1024)
        .await
        .unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    session.pause(&handle).await.unwrap();
    assert!(rtc.finished.lock().contains(&handle.info_hash()));
    assert!(!rtc.ended.lock().contains(&handle.info_hash()));
    session.stop().await;
}

#[tokio::test]
async fn rtc_permits_answer_while_the_torrent_lock_is_held() {
    let dir = TempDir::new().unwrap();
    let (session, _) = session(&dir, 1).await;
    let torrent = TestTorrent::new("rtc_unlocked", 2048, 1024).await.unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    let hash = handle.info_hash();
    let banned: SocketAddr = "192.0.2.7:5000".parse().unwrap();
    handle.ban_peers(&[banned.ip()]).unwrap();
    {
        let _held = handle.locked.write();
        assert!(session.rtc_permits(hash, Candidate::Ip("192.0.2.1:5000".parse().unwrap())));
        assert!(!session.rtc_permits(hash, Candidate::Ip(banned)));
    }
    session.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_sessions_trade_a_torrent_and_a_magnet_over_rtc() {
    trade_over_rtc().await;
}

// Capture all spawned tasks on the same thread as the scoped subscriber.
#[tokio::test]
async fn rtc_transfer_logs_keep_peer_and_content_identifiers_private() {
    let logs = crate::tests::test_util::LogLines::default();
    // Synthetic fixture creation itself prints its temporary directory.
    let _capture = logs
        .capture_at("weaver_torrent=trace,weaver_torrent::tests=off,weaver_torrent::create=off");
    let hashes = trade_over_rtc().await;
    let text = logs.text();
    assert!(text.contains("added torrent"));
    let mut sensitive = vec![
        "192.0.2.",
        "rtc_magnet",
        "rtc_file",
        "0.data",
        "peer_id:",
        "Handshake {",
        "UtMetadata(",
    ];
    sensitive.extend(hashes.iter().map(String::as_str));
    let leaked: Vec<_> = text
        .lines()
        .filter(|line| sensitive.iter().any(|s| line.contains(s)))
        .collect();
    assert!(leaked.is_empty(), "{}", leaked.join("\n"));
    assert!(text.contains("received handshake"));
}

async fn trade_over_rtc() -> Vec<String> {
    let mut hashes = Vec::new();
    let (seed_dir, fetch_dir) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let (seed, a) = session(&seed_dir, 1).await;
    let (fetch, b) = session(&fetch_dir, 2).await;
    for magnet in [false, true] {
        let torrent = TestTorrent::new(
            if magnet { "rtc_magnet" } else { "rtc_file" },
            64 * 1024,
            16 * 1024,
        )
        .await
        .unwrap();
        let held = MemoryStorageFactory::holding(vec![torrent.content.clone()]);
        let seeding = add(&seed, &torrent, &held).await;
        seeding.wait_until_completed().await.unwrap();
        let hash = seeding.info_hash();
        hashes.push(hash.as_string());
        let join = || {
            let (left, right) = tokio::io::duplex(1 << 16);
            a.push(left, ([192, 0, 2, 2], 5002).into(), hash, !magnet);
            b.push(right, ([192, 0, 2, 1], 5001).into(), hash, magnet);
        };
        let fetched = MemoryStorageFactory::default();
        let downloading = if magnet {
            let (tx, rx) = tokio::sync::oneshot::channel();
            let adding = fetch.add_torrent(
                AddTorrent::from_url(format!("magnet:?xt=urn:btih:{}", hash.as_string())),
                Some(AddTorrentOptions {
                    metadata_fetch: Some(tx),
                    storage_factory: Some(fetched.clone_box()),
                    ..Default::default()
                }),
            );
            let (result, ()) = tokio::join!(adding, async {
                rx.await.unwrap();
                join();
            });
            result.unwrap().into_handle().unwrap()
        } else {
            let added = add(&fetch, &torrent, &fetched).await;
            join();
            added
        };
        downloading.wait_until_completed().await.unwrap();
        assert_eq!(fetched.log.file_contents(0), torrent.content);
        assert!(downloading.resume_peers().unwrap().peers.is_empty());
        assert!(seeding.resume_peers().unwrap().peers.is_empty());
    }
    let metrics: std::collections::HashMap<_, _> = seed.webrtc_metrics().into_iter().collect();
    assert_eq!(metrics.get("bt_accepted"), Some(&2));
    assert_eq!(metrics.get("bt_handshake_failed"), Some(&0));
    fetch.stop().await;
    seed.stop().await;
    hashes
}

#[tokio::test]
async fn rtc_application_outcomes_exclude_other_transports() {
    use crate::session_stats::{Transport, incoming::IncomingEnd};
    let dir = TempDir::new().unwrap();
    let (session, _) = session(&dir, 1).await;
    for kind in [Transport::Rtc, Transport::Tcp, Transport::Utp] {
        for end in [
            IncomingEnd::Handshake,
            IncomingEnd::AlreadyConnected,
            IncomingEnd::Banned,
        ] {
            session.stats.incoming.ended(kind, end);
        }
    }
    let counts: std::collections::HashMap<_, _> = session.webrtc_metrics().into_iter().collect();
    assert_eq!(counts.get("bt_handshake_failed"), Some(&1));
    assert_eq!(counts.get("bt_duplicate"), Some(&1));
    assert_eq!(counts.get("bt_refused"), Some(&1));
    assert_eq!(counts.get("bt_accepted"), Some(&0));
    assert_eq!(counts.get("bt_live_peer_closed"), Some(&0));
    session.stop().await;
}

#[tokio::test]
async fn rtc_greets_a_hybrid_by_the_offered_hash_and_advertises_v2_on_v1() {
    use crate::core::v2_test_torrent::{TestTorrent, payload};
    let dir = TempDir::new().unwrap();
    let (session, rtc) = session(&dir, 1).await;
    let mut torrent = TestTorrent::new(vec![("a", payload(40000, 1))], 16384);
    torrent.hybrid = true;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent_bytes()),
            Some(AddTorrentOptions {
                peer_limit: Some(2),
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    let hashes = handle.info_hashes();
    for hash in hashes.ids20() {
        let (ours, mut stream) = tokio::io::duplex(1 << 16);
        let checked = rtc.push(ours, ([192, 0, 2, 3], 5000).into(), hash, false);
        let mut buf = [0; 68];
        stream.read_exact(&mut buf).await.unwrap();
        let (ours, _) = Handshake::deserialize(&buf).unwrap();
        assert_eq!(ours.info_hash, hash);
        assert_eq!(&ours.peer_id.0[..3], b"-WV");
        assert_eq!(&ours.peer_id.0[8..], &handle.shared().peer_id.0[8..]);
        assert_eq!(ours.offers_v2(), hashes.v1 == Some(hash));
        // A reflection of our native greeting is still a self connection
        // even if the configured client has a different prefix.
        stream.write_all(&buf).await.unwrap();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        assert!(!checked.load(std::sync::atomic::Ordering::Relaxed));
    }
    session.stop().await;
}

#[tokio::test(start_paused = true)]
async fn rtc_retries_a_temporary_accept_error_and_cancels_a_blocked_greeting() {
    let dir = TempDir::new().unwrap();
    let (session, rtc) = session(&dir, 1).await;
    let torrent = TestTorrent::new("rtc_write", 2048, 1024).await.unwrap();
    let handle = add(&session, &torrent, &MemoryStorageFactory::default()).await;

    // The next channel still reaches the listener after the route recovers.
    rtc.tx
        .try_send(Err(anyhow::anyhow!("UDP unavailable")))
        .unwrap();
    let (ours, mut remote) = tokio::io::duplex(1);
    rtc.push(
        ours,
        ([192, 0, 2, 3], 5000).into(),
        handle.info_hash(),
        false,
    );
    assert_eq!(remote.read_u8().await.unwrap(), 19);
    // With only one byte of room the greeting cannot finish before the mark.
    handle.mark_i2p();
    let mut rest = Vec::new();
    remote.read_to_end(&mut rest).await.unwrap();
    assert!(rest.len() <= 1);
    session.stop().await;
}

#[tokio::test]
async fn ssl_metadata_ends_rtc_before_the_hook_and_refuses_late_greetings() {
    rtc_during_metadata_hook(true).await;
}

#[tokio::test]
async fn private_magnet_takes_rtc_during_the_hook_without_sharing_metadata_or_peers() {
    rtc_during_metadata_hook(false).await;
}

async fn rtc_during_metadata_hook(ssl: bool) {
    use crate::{
        core::hash_id::InfoHashes,
        peer_info_reader::tests::MockPeer,
        sha1w::{ISha1, Sha1},
    };
    // The hook ends the add before a CA is parsed. The presence of the
    // field alone must retire the fetch's plain connections.
    let mut info = b"d6:lengthi1e4:name1:a12:piece lengthi16384e6:pieces20:".to_vec();
    info.extend_from_slice(&[0; 20]);
    info.extend_from_slice(b"7:privatei1e");
    if ssl {
        info.extend_from_slice(b"8:ssl-cert2:ca");
    }
    info.push(b'e');
    let info = bytes::Bytes::from(info);
    let mut sha1 = Sha1::new();
    sha1.update(&info);
    let hash = Id20::new(sha1.finish());
    let hashes = InfoHashes {
        v1: Some(hash),
        v2: None,
    };
    let dir = TempDir::new().unwrap();
    let (session, rtc) = session(&dir, 1).await;
    let (hook, learned, answer) = crate::test_support::gated_hook();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let adding = session.add_torrent(
        AddTorrent::from_url(format!("magnet:?xt=urn:btih:{}", hash.as_string())),
        Some(AddTorrentOptions {
            metadata_fetch: Some(tx),
            metadata_hook: Some(hook),
            ..Default::default()
        }),
    );
    let (result, ()) = tokio::join!(adding, async {
        rx.await.unwrap();
        let addr = ([192, 0, 2, 2], 5002).into();
        let (ours, stream) = tokio::io::duplex(1 << 16);
        let checked = rtc.push(ours, addr, hash, false);
        let mut peer = MockPeer::greet(stream, hashes).await;
        assert_eq!(
            &peer.our_peer_id.0[..8],
            &crate::core::peer_id::weaver_prefix(crate::version())
        );
        peer.send_extended_handshake(u32::try_from(info.len()).unwrap())
            .await;
        let (_, piece) = peer.read_until_metadata_request().await;
        assert!(checked.load(std::sync::atomic::Ordering::Relaxed));
        peer.send_piece(&info, piece.unwrap()).await;
        learned.await.unwrap();
        assert_eq!(rtc.ended.lock().contains(&hash), ssl);
        let mut late = rtc.probe(([192, 0, 2, 3], 5003).into(), hash);
        if ssl {
            let _ = peer.read_until(|_| false).await;
            assert_eq!(late.read(&mut [0]).await.unwrap(), 0);
        } else {
            use crate::peer_protocol::{Message, extended::ExtendedMessage};
            let mut late = MockPeer::greet_as(late, hashes, Id20::new([8; 20])).await;
            assert_eq!(late.our_peer_id, peer.our_peer_id);
            let (_, greeted) = late
                .read_until(|msg| {
                    let Message::Extended(ExtendedMessage::Handshake(h)) = msg else {
                        return false;
                    };
                    assert_eq!(
                        h.v.as_ref().unwrap().0,
                        crate::client_name_and_version().as_bytes()
                    );
                    assert!(h.metadata_size.is_none());
                    assert!(h.m.ut_pex.is_none());
                    assert!(h.m.ut_holepunch.is_none());
                    true
                })
                .await;
            assert!(greeted);
        }
        drop(answer);
    });
    assert!(result.is_err());
    session.stop().await;
}

#[tokio::test]
async fn rtc_rejects_blocked_hosts_privileged_ports_crossed_hashes_and_i2p() {
    let dir = TempDir::new().unwrap();
    let (session, rtc) = session(&dir, 1).await;
    let torrent = TestTorrent::new("rtc_checks", 2048, 1024).await.unwrap();
    let other = TestTorrent::new("rtc_other", 1024, 1024).await.unwrap();
    let first = add(&session, &torrent, &MemoryStorageFactory::default()).await;
    let second = add(&session, &other, &MemoryStorageFactory::default()).await;
    let hash = first.info_hash();
    session.set_ip_filter(crate::IpFilter {
        blocked: Arc::new(crate::IpRanges::new(
            std::iter::once("192.0.2.3".parse().unwrap().."192.0.2.4".parse().unwrap()),
            [],
        )),
        no_privileged_ports: true,
        trackers: true,
    });
    for addr in ["192.0.2.3:5000", "192.0.2.1:80"] {
        let mut stream = rtc.probe(addr.parse().unwrap(), hash);
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    }
    let addr = "192.0.2.1:5000".parse().unwrap();
    let mut stream = rtc.probe(addr, hash);
    let mut buf = [0; 68];
    stream.read_exact(&mut buf).await.unwrap();
    assert_eq!(Handshake::deserialize(&buf).unwrap().0.info_hash, hash);
    let len =
        Handshake::new(second.info_hash(), Id20::new([8; 20])).serialize_unchecked_len(&mut buf);
    stream.write_all(&buf[..len]).await.unwrap();
    assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
    assert!(second.peers().is_empty());

    // The channel still waiting for the remote greeting occupies the
    // torrent's only place, so an answer to our offer starts nothing. The
    // I2P mark cancels it at once.
    let mut pending = rtc.probe(addr, second.info_hash());
    pending.read_exact(&mut buf).await.unwrap();
    let (ours, mut full) = tokio::io::duplex(1 << 16);
    rtc.push(
        ours,
        "192.0.2.2:5000".parse().unwrap(),
        second.info_hash(),
        true,
    );
    assert_eq!(full.read(&mut [0]).await.unwrap(), 0);
    second.mark_i2p();
    assert_eq!(pending.read(&mut [0]).await.unwrap(), 0);
    first.mark_i2p();
    assert!(rtc.ended.lock().contains(&hash));
    let mut refused = rtc.probe(addr, hash);
    assert_eq!(refused.read(&mut [0]).await.unwrap(), 0);
    session.stop().await;
}
