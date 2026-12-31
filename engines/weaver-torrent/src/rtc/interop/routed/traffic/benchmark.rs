// SPDX-License-Identifier: GPL-3.0-or-later
//! File-backed endpoint for e2e/webtorrent/head_to_head.py. The test
//! factory maps one ICE candidate onto one real loopback UDP socket.
//! Only setup and completion signals cross the process boundary.
use super::*;

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires the isolated Linux head-to-head fixture"]
async fn file_peer() {
    let seed = std::env::var("RTC_SEED").unwrap() == "1";
    let (torrent, offer) = tokio::task::spawn_blocking(|| {
        let mut interfaces = std::fs::read_dir("/sys/class/net").unwrap();
        assert_eq!(interfaces.next().unwrap().unwrap().file_name(), "lo");
        assert!(interfaces.next().is_none());
        let read = |path| {
            assert!(std::fs::metadata(path).unwrap().len() <= 1 << 20);
            std::fs::read(path).unwrap()
        };
        (
            read("/tmp/test.torrent"),
            String::from_utf8(read("/tmp/offer.sdp")).unwrap(),
        )
    })
    .await
    .unwrap();
    let mut description =
        Description::parse(&offer.replace("127.0.0.1", "11.0.0.2"), false).unwrap();
    assert_eq!(description.candidates.len(), 1);
    let candidate = &mut description.candidates[0].address;
    assert_eq!(candidate.ip(), PEER.ip());
    let relay = (Ipv4Addr::LOCALHOST, candidate.port()).into();
    *candidate = PEER;
    let socket = crate::test_support::loopback_udp().await;
    let port = socket.bind_addr().port();
    let link = Arc::new(Observed {
        socket,
        local: CLIENT,
        peer: PEER,
        relay,
    });
    let dir = TempDir::new().unwrap();
    let session = endpoint(&dir, link, None, 1).await;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent),
            Some(AddTorrentOptions {
                output_folder: Some("/tmp/data".into()),
                overwrite: seed,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    if seed {
        handle.wait_until_completed().await.unwrap();
    }
    let hash = handle.info_hash();
    let rtc = session.rtc.as_ref().unwrap();
    rtc.prepare(hash, rtc_peer_id(handle.shared().peer_id))
        .await
        .unwrap();
    let remote = Remote {
        peer: Id20::new(*b"-PI0001-012345678901"),
        id: Id20::new([3; 20]),
        description,
    };
    let tracker = "ws://127.0.0.1:9367/announce".parse().unwrap();
    let answer = rtc.receive_offer(hash, &tracker, remote).await.unwrap();
    let sdp = answer
        .encode()
        .replace("11.0.0.1 5001", &format!("127.0.0.1 {port}"));
    println!("ANSWER {}", weaver_json::to_string(&sdp).unwrap());
    if !seed {
        handle.wait_until_completed().await.unwrap();
        println!("COMPLETE");
    }
    tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        std::io::stdin().read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "DONE");
    })
    .await
    .unwrap();
    let totals = handle.totals();
    let moved = if seed {
        totals.uploaded_bytes
    } else {
        totals.downloaded_bytes
    };
    assert!(moved >= 64 << 20);
    eprintln!(
        "METRICS {}",
        weaver_json::to_string(&session.webrtc_metrics()).unwrap()
    );
    session.stop().await;
}
