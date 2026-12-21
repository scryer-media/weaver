// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A complete torrent and its tracker use in-memory I2P destinations.
//! Only the server's HTTP bridge opens a socket, on loopback.

use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weaver_tunnel::{
    i2p::contract::destination_of,
    pipe::{DialedStream, InboundListener},
};

async fn request(listener: &dyn InboundListener, event: &str) -> DialedStream {
    let mut stream = listener.accept().await.unwrap().stream;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        assert!(head.len() < 16384);
        head.push(stream.read_u8().await.unwrap());
    }
    let line = std::str::from_utf8(&head).unwrap().lines().next().unwrap();
    let query = line
        .strip_prefix("GET /announce?")
        .unwrap()
        .split(' ')
        .next()
        .unwrap();
    assert!(query.split('&').any(|v| v == "left=0"));
    let expected = format!("event={event}");
    assert!(query.split('&').any(|v| v == expected));
    stream
}

async fn answer(mut stream: DialedStream) {
    let body = b"d8:intervali1800e5:peers0:e";
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
    stream.shutdown().await.unwrap();
}

#[tokio::test]
async fn seeding_and_an_unanswered_stop_keep_the_address_until_idle_then_reopen() {
    let network = address::loopback::Network::new();
    let harness = Harness::new(network.handle());
    let tracker = harness.leg(harness.options());
    tracker.route.prepare().await.unwrap();
    harness.add_name("tracker.i2p", destination_of(&tracker));
    let listener = tracker.leg.listen().await.unwrap();
    let local = harness.leg(harness.options());
    let stage: Arc<dyn Dialer> = Arc::new(SessionHop {
        sockets: Default::default(),
        capacity: Default::default(),
        activity: Default::default(),
        id: 1,
        provider: local.route.clone(),
        inner: Arc::new(weaver_tunnel::test_support::loopback::egress(
            1,
            Duration::from_secs(30),
        )),
        transport: None,
        path: Default::default(),
        endpoint: None,
        timeout: Duration::from_secs(90),
        naming: Naming::ProxyOnly { suffix: ".i2p" },
        tunnel_dns: Vec::new(),
        resolver: None,
        forwarding: Default::default(),
        failure: Default::default(),
    });
    let dir = tempfile::tempdir().unwrap();
    let content = [vec![b'A'; 16384], vec![b'B'; 16384]].concat();
    tokio::fs::write(dir.path().join("lab.data"), content)
        .await
        .unwrap();
    let mut previous = None;
    for _ in 0..2 {
        stage.prepare().await.unwrap();
        let hash = destination_of(&local).hash();
        assert_ne!(previous, Some(hash));
        previous = Some(hash);
        let path = PathBridge::onto(Arc::new(TorrentProvider::new(
            stage.clone(),
            Purpose::TorrentHttp,
        )))
        .unwrap();
        let clients =
            tracker_client(&LegKind::Ladder, stage.clone(), Some(path.clone()), None).unwrap();
        let session = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                dht: None,
                disable_pex: true,
                disable_local_service_discovery: true,
                resolver: Some(Arc::new(LegNames(stage.clone()))),
                http_client: Some(clients),
                ..SessionOptions::new(Arc::new(LegSockets::new(stage.clone(), &LegKind::Ladder)))
            },
        )
        .await
        .unwrap();
        let torrent = session
            .add_torrent(
                AddTorrent::from_bytes(SMALL.metainfo()),
                Some(AddTorrentOptions {
                    overwrite: true,
                    ..Default::default()
                }),
            )
            .await
            .unwrap()
            .into_handle()
            .unwrap();
        torrent.wait_until_completed().await.unwrap();
        harness.accepting(hash).await;
        answer(request(&*listener, "started").await).await;
        let mut status = torrent.tracker_status().unwrap().subscribe();
        let rows = status
            .wait_for(|rows| rows.len() == 1 && rows[0].last.is_some())
            .await
            .unwrap();
        assert!(rows[0].last.as_ref().unwrap().result.is_ok());
        drop(rows);
        // An initial seed has no downloads. Its inbound listener holds the address.
        assert!(!stage.retire_idle().await);
        assert_eq!(destination_of(&local).hash(), hash);

        {
            let stop = session.stop();
            tokio::pin!(stop);
            let stream = tokio::select! {
                () = &mut stop => panic!("session stopped without the tracker"),
                stream = request(&*listener, "stopped") => stream,
            };
            // The swarm is gone but the tracker still has its request open.
            session.swarm_stopped().await;
            assert!(status.borrow()[0].in_flight);
            assert!(futures::poll!(&mut stop).is_pending());
            assert!(!stage.retire_idle().await);
            assert_eq!(destination_of(&local).hash(), hash);
            answer(stream).await;
            stop.await;
            let rows = status.borrow();
            assert!(!rows[0].in_flight);
            assert!(rows[0].last.as_ref().unwrap().result.is_ok());
        }
        drop(status);
        drop(torrent);
        drop(session);
        path.revoke().await;
        harness.not_accepting(hash).await;
        assert!(stage.retire_idle().await);
        assert_eq!(*local.leg.session_state().borrow(), SessionState::Down);
        // The network has eight slots. Only the tracker's should still be held.
        address::bridge::released(&network.handle(), 7).await;
    }
    drop(listener);
    tracker.route.shutdown().await;
    address::bridge::released(&network.handle(), 8).await;
}
