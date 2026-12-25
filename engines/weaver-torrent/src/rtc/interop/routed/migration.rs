// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Move a live download between two SOCKS5 exits. Each proxy carries both
//! its WebSocket upgrade and its UDP association. Only the tracker and the
//! translation between ICE addresses and loopback are test doubles.

use super::*;
use crate::tracker::{ws_handshake, ws_message};
use futures::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
use weaver_json::{Value, json};

type Stream = WebSocketStream<TcpStream>;

async fn send(stream: &mut Stream, message: Value) {
    stream
        .send(Message::Text(message.to_string().into()))
        .await
        .unwrap();
}

async fn announce(
    listener: &TcpListener,
    session: &Arc<Session>,
    torrent: &TestTorrent,
    storage: &MemoryStorageFactory,
    options: AddTorrentOptions,
) -> (ManagedTorrentHandle, Stream, Value) {
    let url = format!("ws://{}/announce", listener.local_addr().unwrap());
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(AddTorrentOptions {
                trackers: Some(vec![url]),
                storage_factory: Some(storage.clone_box()),
                ..options
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    let mut updates = handle.tracker_status().unwrap().subscribe();
    let mut stream = tokio::select! {
        socket = ws_handshake(listener) => socket,
        failure = updates.wait_for(|rows| rows.iter().any(|r| r.last.is_some())) => {
            panic!("tracker never upgraded: {failure:?}");
        }
    };
    let announce = ws_message(&mut stream).await;
    send(
        &mut stream,
        json!({
            "action": "announce", "info_hash": announce["info_hash"], "interval": 1800,
        }),
    )
    .await;
    updates
        .wait_for(|rows| rows[0].last.as_ref().is_some_and(|a| a.result.is_ok()))
        .await
        .unwrap();
    (handle, stream, announce)
}

async fn relay_offer(client: &mut Stream, start: &Value, other: &mut Stream, peer: &Value) {
    assert_eq!(start["info_hash"], peer["info_hash"]);
    let offer = &start["offers"][0];
    let description = Description::parse(offer["offer"]["sdp"].as_str().unwrap(), false).unwrap();
    assert!(
        description.candidates.is_empty(),
        "host address behind SOCKS"
    );
    send(
        other,
        json!({
            "action": "announce", "info_hash": start["info_hash"], "peer_id": start["peer_id"],
            "offer_id": offer["offer_id"], "offer": offer["offer"],
        }),
    )
    .await;
    let answer = ws_message(other).await;
    assert_eq!(answer["peer_id"], peer["peer_id"]);
    assert_eq!(answer["to_peer_id"], start["peer_id"]);
    assert_eq!(answer["offer_id"], offer["offer_id"]);
    let description = Description::parse(answer["answer"]["sdp"].as_str().unwrap(), true).unwrap();
    assert_eq!(description.candidates[0].address, PEER);
    send(client, answer).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn websocket_download_moves_between_socks5_exits() {
    const PIECE: usize = 16 * 1024;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let tracker = listener.local_addr().unwrap();
    let destination = (tracker.ip().to_string(), tracker.port());
    let url = format!("ws://{tracker}/announce").parse().unwrap();
    let torrent = TestTorrent::new("migrating", 2 * PIECE, u32::try_from(PIECE).unwrap())
        .await
        .unwrap();
    let storage = MemoryStorageFactory::default();
    let mut resume = AddTorrentOptions::default();
    let mut previous = None;
    let dir = TempDir::new().unwrap();
    let proxies = [
        ProxyServerDouble::start_with_udp(HashMap::from([(destination.clone(), tracker)])).await,
        ProxyServerDouble::start_with_udp(HashMap::from([(destination.clone(), tracker)])).await,
    ];
    for (generation, proxy) in proxies.iter().enumerate() {
        let first = generation == 0;
        let leg = Arc::new(Revocable::new(Arc::new(pipe::Fallback::new(vec![socks(
            proxy,
        )]))));
        let carrier = leg.clone().datagrams().unwrap();
        let socket = carrier.bind(([0, 0, 0, 0], 0).into()).await.unwrap();
        let outside = Arc::new(Outside {
            listener: crate::test_support::loopback_udp().await,
            relay: Mutex::new(None),
            bytes: Default::default(),
        });
        let target = outside.listener.bind_addr();
        let addr = proxy.addr;
        let client = endpoint_with_options(
            &dir,
            Arc::new(Inside(socket.clone(), target)),
            None,
            1 + u8::try_from(generation).unwrap(),
            SessionOptions {
                disable_trackers: false,
                http_client: Some(Arc::new(crate::test_support::Loopback::with(move || {
                    reqwest::Client::builder()
                        .no_proxy()
                        .proxy(reqwest::Proxy::all(format!("socks5h://{addr}")).unwrap())
                }))),
                ..isolated_session_opts(false)
            },
        )
        .await;
        let (download, mut stream, start) = announce(
            &listener,
            &client,
            &torrent,
            &storage,
            std::mem::take(&mut resume),
        )
        .await;
        assert_eq!(
            proxy.targets.lock().unwrap().as_slice(),
            std::slice::from_ref(&destination)
        );
        assert_eq!(start["downloaded"], generation * PIECE);
        assert_eq!(start["left"], (2 - generation) * PIECE);
        if let Some(id) = previous.take() {
            assert_eq!(start["peer_id"], id);
            assert!(start.get("event").is_none());
        } else {
            assert_eq!(start["event"], "started");
        }

        // The first peer holds just one verified piece. It cannot finish
        // the download before the move, regardless of task scheduling.
        let peer_dir = TempDir::new().unwrap();
        let peer = endpoint_with_options(
            &peer_dir,
            outside.clone(),
            None,
            3 + u8::try_from(generation).unwrap(),
            SessionOptions {
                disable_trackers: false,
                ..isolated_session_opts(false)
            },
        )
        .await;
        let mut bytes = torrent.content.clone();
        if first {
            bytes[PIECE] ^= 1;
        }
        let (_seed, mut other, remote) = announce(
            &listener,
            &peer,
            &torrent,
            &MemoryStorageFactory::holding(vec![bytes]),
            AddTorrentOptions {
                naming: Some(crate::TorrentNaming {
                    http_clients: crate::test_support::loopback(),
                    ..peer.naming()
                }),
                ..Default::default()
            },
        )
        .await;
        relay_offer(&mut stream, &start, &mut other, &remote).await;
        if first {
            while download.totals().downloaded_bytes < PIECE as u64
                || storage.log.completed_pieces().is_empty()
            {
                tokio::task::yield_now().await;
            }
            assert_eq!(storage.log.completed_pieces(), [0]);
            assert_eq!(
                &storage.log.file_contents(0)[..PIECE],
                &torrent.content[..PIECE]
            );
            assert!(client.webrtc_metrics().contains(&("connections_open", 1)));
            resume.identity = Some(download.shared().identity());
            resume.totals = download.totals();
            previous = Some(start["peer_id"].clone());
            let announcing = download.shared().identity().announcing;
            download.hand_over(announcing.leaving());
        } else {
            download.wait_until_completed().await.unwrap();
            assert_eq!(storage.log.file_contents(0), torrent.content);
            assert_eq!(storage.log.written_pieces(), [0, 1]);
            let done = ws_message(&mut stream).await;
            assert_eq!(done["event"], "completed");
            assert_eq!(done["downloaded"], 2 * PIECE);
            assert_eq!(done["left"], 0);
            send(
                &mut stream,
                json!({"action":"announce","info_hash":start["info_hash"],"interval":1800}),
            )
            .await;
        }
        assert_eq!(*outside.relay.lock(), Some(proxy.relay_outbound().unwrap()));
        client.delete(download.id().into(), false).await.unwrap();
        let stop = ws_message(&mut stream).await;
        assert_eq!(stop["event"], "stopped");
        assert_eq!(stop["peer_id"], start["peer_id"]);
        assert_eq!(stop["downloaded"], (generation + 1) * PIECE);
        if first {
            use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
            // This was the only torrent on its socket. Both paths must end
            // before the fixture revokes the carrier or stops the session.
            assert!(matches!(
                stream.next().await,
                None | Some(Ok(Message::Close(_)))
                    | Some(Err(Error::Protocol(
                        ProtocolError::ResetWithoutClosingHandshake
                    )))
            ));
            // A transition can briefly show zero in both state gauges.
            // A terminal event belongs to the old channel and cannot vanish.
            loop {
                let metrics = client.webrtc_metrics();
                if metrics
                    .iter()
                    .any(|(name, n)| name.starts_with("ended_") && *n > 0)
                    && metrics
                        .iter()
                        .all(|(name, n)| !name.starts_with("connections_") || *n == 0)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        }
        let stale = start["offers"][1]["offer_id"]
            .as_str()
            .unwrap()
            .chars()
            .map(|c| u8::try_from(c).unwrap())
            .collect::<Vec<_>>();
        let rtc = client.rtc.as_ref().unwrap();
        assert_eq!(rtc.capacity(), None);
        assert!(
            rtc.signalling()
                .take(
                    download.info_hash(),
                    &url,
                    Id20::new(stale.try_into().unwrap())
                )
                .is_none()
        );
        leg.revoke();
        assert!(socket.send_to(b"revoked", target).await.is_err());
        assert!(carrier.bind(([0, 0, 0, 0], 0).into()).await.is_err());
        assert!(leg.resolve(NAME).await.is_err());
        client.stop().await;
        peer.stop().await;
    }
}
