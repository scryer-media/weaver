// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Run this test alone with --ignored --exact and --nocapture. RTC_OFFER
//! and RTC_SEED select Weaver's roles (0 or 1). RTC_RELAY=1 sources the
//! seed's bytes from a second, TCP-only session on loopback. Otherwise all
//! transports are simulated below the socket factory.
//!
//! After READY, prefix every frame with a big-endian u32 length. First
//! comes JSON with the torrent, hash, peer ID (hex), size and roles. The
//! file's byte at i is i % 251. Exchange SDP (one loopback IPv4 candidate)
//! in offer/answer order, then one raw datagram per frame. The downloader
//! sends VERIFIED after checking every byte. If Weaver downloads, the
//! adapter echoes VERIFIED before closing the pipe.
//! An adapter may signal premature closure with CLOSED.
use super::*;
use crate::{
    CreateTorrentOptions, SourceReads, TorrentFormat, TorrentMeta, create_torrent,
    spawn_utils::BlockingSpawner,
};
use std::io::{Read, Write};

fn send(frame: &[u8]) {
    let mut out = io::stdout().lock();
    out.write_all(&u32::try_from(frame.len()).unwrap().to_be_bytes())
        .unwrap();
    out.write_all(frame).unwrap();
    out.flush().unwrap();
}

fn signal(description: &Description) {
    send(
        description
            .encode()
            .replace("11.0.0.1", "127.0.0.1")
            .as_bytes(),
    );
}

async fn fixture(size: usize) -> TestTorrent {
    let (dir, content) = tokio::task::spawn_blocking(move || {
        let dir = TempDir::new().unwrap();
        std::fs::create_dir(dir.path().join("fixture")).unwrap();
        let content: Vec<_> = (0u8..=250).cycle().take(size).collect();
        std::fs::write(dir.path().join("fixture/0.data"), &content).unwrap();
        (dir, content)
    })
    .await
    .unwrap();
    let torrent = create_torrent(
        SourceReads::AtOnce,
        &dir.path().join("fixture"),
        CreateTorrentOptions {
            format: TorrentFormat::V1,
            piece_length: Some(16384),
            meta: TorrentMeta {
                trackers: vec![vec!["ws://127.0.0.1:9367/announce".into()]],
                ..Default::default()
            },
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await
    .unwrap()
    .torrent_bytes();
    TestTorrent {
        dir,
        content,
        torrent,
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a paired offline client on stdin and stdout"]
async fn offline_client() {
    let size = std::env::var("RTC_SIZE").map_or(262263, |s| s.parse::<usize>().unwrap());
    assert!((1..=64 * 1024 * 1024).contains(&size));
    let seed = std::env::var("RTC_SEED").unwrap() == "1";
    let offer = std::env::var("RTC_OFFER").unwrap() == "1";
    let mut wire = Wire::new(None);
    let dir = TempDir::new().unwrap();
    let torrent = fixture(size).await;
    let upstream = if std::env::var("RTC_RELAY").as_deref() == Ok("1") {
        assert!(seed);
        let (tcp, seeding, addr) = acceptance::tcp_seed(&torrent.dir, &torrent).await;
        Arc::get_mut(&mut wire).unwrap().tcp_seed = Some(addr);
        Some((tcp, seeding, addr))
    } else {
        None
    };
    let session = session(&dir, &wire, 1, Mode::Shared).await;
    let store = if seed && upstream.is_none() {
        MemoryStorageFactory::holding(vec![torrent.content.clone()])
    } else {
        MemoryStorageFactory::default()
    };
    let handle = add(&session, &torrent, &store).await;
    if seed && upstream.is_none() {
        handle.wait_until_completed().await.unwrap()
    }
    let hash = handle.info_hash();
    let local = crate::core::peer_id::rtc_peer_id(handle.shared().peer_id);
    let endpoint = session.rtc.as_ref().unwrap();
    endpoint.prepare(hash, local).await.unwrap();
    let url = "wss://tracker.invalid/".parse().unwrap();
    let (tx, mut input) = mpsc::channel(256);
    std::thread::spawn(move || {
        let mut source = io::stdin().lock();
        let mut header = [0u8; 4];
        while source.read_exact(&mut header).is_ok() {
            let n = usize::try_from(u32::from_be_bytes(header)).unwrap();
            assert!((1..=65536).contains(&n));
            let mut frame = vec![0; n];
            source.read_exact(&mut frame).unwrap();
            if tx.blocking_send(frame).is_err() {
                break;
            }
        }
    });
    println!("READY");
    let config = serde_json::json!({
        "peer": hex::encode(local.0),
        "hash": hex::encode(hash.0),
        "size": size,
        "seed": seed,
        "offer": offer,
        "torrent": hex::encode(&torrent.torrent),
    });
    send(config.to_string().as_bytes());
    let id = if offer {
        let cert = Identity::generate(1_800_000_000).unwrap();
        let local = endpoint
            .offers(hash, &url, &cert, 1)
            .unwrap()
            .pop()
            .unwrap();
        signal(&local.description);
        local.id
    } else {
        Id20::new([3; 20])
    };
    let sdp = String::from_utf8(input.recv().await.expect("peer closed before SDP"))
        .unwrap()
        .replace("127.0.0.1", "11.0.0.2");
    let description = Description::parse(&sdp, offer).unwrap();
    let remote = description.candidates[0].address;
    assert_eq!(remote.ip(), IpAddr::from([11, 0, 0, 2]));
    assert_eq!(description.candidates.len(), 1);
    let (tx, mut outgoing) = mpsc::channel(512);
    let here = session.listen_addr().unwrap();
    let inbound = {
        let mut ports = wire.ports.lock();
        ports.insert(remote, Binding { tx, contacts: None });
        ports[&here].tx.clone()
    };
    let peer = Remote {
        peer: Id20::new([2; 20]),
        id,
        description,
    };
    if offer {
        assert!(endpoint.answered(hash, &url, peer));
    } else {
        signal(&endpoint.receive_offer(hash, &url, peer).await.unwrap());
    }
    let mut relay = upstream.as_ref().map(|(_, _, addr)| *addr);
    // The Linux idle measurement releases the TCP seed only after it
    // observes consent responses on the established WebRTC connection.
    let mut held = relay.is_some() && std::env::var_os("RTC_HOLD_RELAY").is_some();
    let mut done = seed;
    let completion = handle.wait_until_completed();
    tokio::pin!(completion);
    loop {
        tokio::select! {
            () = async { acceptance::start_relay(&handle, relay.unwrap()).await }, if relay.is_some() && !held => {
                relay = None;
            }
            Some((bytes, source)) = outgoing.recv() => {
                assert_eq!(source, here);
                send(&bytes);
            }
            data = input.recv() => {
                let data = data.unwrap_or_default();
                assert!(!data.is_empty() && data != b"CLOSED", "peer exited before verification {:?}", session.webrtc_metrics());
                if held && data == b"START_RELAY" {
                    assert_eq!(handle.totals().downloaded_bytes, 0);
                    held = false;
                    continue;
                }
                if data == b"VERIFIED" {
                    assert!(done);
                    break;
                }
                assert!(data.len() <= 1500);
                inbound.send((data, remote)).await.unwrap();
            }
            result = &mut completion, if !done => {
                result.unwrap();
                assert!(store.log.file_contents(0) == torrent.content);
                done = true;
                send(b"VERIFIED");
            }
        }
    }
    let totals = handle.totals();
    eprintln!(
        "seed={seed} offer={offer} verified={size} down={} up={} {:?}",
        totals.downloaded_bytes,
        totals.uploaded_bytes,
        session.webrtc_metrics()
    );
    assert!(
        if seed {
            totals.uploaded_bytes
        } else {
            totals.downloaded_bytes
        } >= u64::try_from(size).unwrap()
    );
    if let Some((tcp, seeding, _)) = upstream {
        assert!(relay.is_none());
        assert_eq!(store.log.file_contents(0), torrent.content);
        assert!(seeding.totals().uploaded_bytes >= u64::try_from(size).unwrap());
        tcp.stop().await;
    }
    session.stop().await;
}
