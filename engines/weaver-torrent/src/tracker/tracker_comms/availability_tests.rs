// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::tests::{identity, no_vote, op, reach_all, v1_hash};
use super::*;
use crate::{
    AddTorrent, AddTorrentOptions, Session, SessionOptions,
    listen::Accept,
    rtc::Fixture,
    storage::StorageFactory,
    stream_connect::{ConnectionKind, Link},
    tests::embedder_util::{MemoryStorageFactory, isolated_session_opts},
    webtorrent::Signalling,
};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct NoUdp(Signalling);

impl Accept for NoUdp {
    const KIND: ConnectionKind = ConnectionKind::Rtc;
    async fn accept(&self) -> anyhow::Result<Link> {
        std::future::pending().await
    }
}

impl Fixture for NoUdp {
    fn room(&self) -> Option<usize> {
        None
    }
    fn signal(&self) -> &Signalling {
        &self.0
    }
    fn watch(&self, _: ListenPort) {}
    fn ended(&self, _: Id20) {}
}

fn ws() -> Url {
    "wss://tracker.invalid/announce".parse().unwrap()
}

async fn task(access: crate::rtc::Access, token: &CancellationToken) -> TrackerTask {
    let protocols = TrackerProtocols::new(TrackerNet {
        i2p_caller: weaver_tunnel::i2p::session::Caller::SHARED,
        timeouts: Default::default(),
        http_clients: crate::test_support::loopback(),
        reachable: reach_all(),
        udp_client: UdpTrackerClient::new_with_socket(
            token.clone(),
            crate::test_support::loopback_udp().await,
            None,
        ),
        http_announces: Default::default(),
        allow_idna: false,
        contributions: AnnounceContributions::default().with_rtc(access),
    });
    TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity(),
        tiers: op(vec![vec![ws()]]),
        stats: Box::new(()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::default()).1,
        vote: no_vote(),
        protocols,
        stopped: Default::default(),
        counts: Default::default(),
    })
}

fn untouched(status: &TrackerStatus, why: crate::rtc::Unavailable) {
    let rows = status.announces();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(row.unannounced, Some(Unannounced::Rtc(why)));
    assert!(!row.in_flight);
    assert_eq!(row.fails, 0);
    assert!(row.last.is_none());
    assert!(row.next_announce.is_none());
    assert!(
        status
            .counted()
            .announces
            .iter()
            .flatten()
            .flatten()
            .all(|n| *n == 0)
    );
    assert!(!status.reannounce(Duration::ZERO, Some(&ws()), true));
    assert!(status.runs()[0].list.lock().next_due().is_none());
}

#[tokio::test]
async fn a_plaintext_websocket_tracker_is_used() {
    let token = CancellationToken::new();
    let task = task(Ok(Arc::new(NoUdp::default())), &token).await;
    let url = Url::parse("ws://tracker.invalid/announce").unwrap();
    task.status.replace(op(vec![vec![url.clone()]]));
    assert!(task.status.announces()[0].unannounced.is_none());
    token.cancel();
}

#[tokio::test]
async fn disabled_websocket_trackers_are_visible_but_never_scheduled() {
    let token = CancellationToken::new();
    let mut task = task(Err(crate::rtc::Unavailable::Disabled), &token).await;
    assert!(task.peers.next().now_or_never().is_none());
    untouched(&task.status, crate::rtc::Unavailable::Disabled);
    // An edit cannot put a disabled tracker back into the tier walk.
    let plain: Url = "ws://other.invalid/announce".parse().unwrap();
    let http: Url = "http://working.invalid/announce".parse().unwrap();
    task.status
        .replace(op(vec![vec![ws(), plain.clone(), http.clone()]]));
    let run = &task.status.runs()[0];
    let mut list = run.list.lock();
    let due = list.start_due(Instant::now(), ToldPorts::default(), &Default::default());
    assert_eq!(
        due.iter().map(|(t, _)| t.url()).collect::<Vec<_>>(),
        vec![&http]
    );
    assert_eq!(
        list.entries
            .iter()
            .map(|e| e.tracker.url())
            .collect::<Vec<_>>(),
        vec![&ws(), &plain, &http]
    );
    drop(list);
    token.cancel();
}

#[tokio::test]
async fn a_route_move_retires_the_old_websocket_without_reporting_webrtc_disabled() {
    let token = CancellationToken::new();
    let task = task(Ok(Arc::new(NoUdp::default())), &token).await;
    let announcing = crate::Announcing::default();
    let leave = announcing.leaving();
    let status = &task.status;
    assert!(status.hand_over(&announcing, leave, Id20::default(), Default::default()));
    untouched(&task.status, crate::rtc::Unavailable::Moved);
    token.cancel();
}

#[test]
fn web_only_magnets_need_a_tracker_when_webrtc_is_off() {
    use crate::analysis::{RedFlag, analyze_magnet_link};
    for scheme in ["ws", "wss"] {
        let link = format!(
            "magnet:?xt=urn:btih:0123456789012345678901234567890123456789&tr={scheme}://tracker.invalid/announce"
        );
        let report = analyze_magnet_link(&link, 0).unwrap();
        assert!(report.red_flags.contains(&RedFlag::NoTrackers));
        assert!(
            report
                .red_flags
                .contains(&RedFlag::UnusableTrackers { trackers: 1 })
        );
    }
}

async fn restricted(i2p: bool) {
    let dir = tempfile::TempDir::new().unwrap();
    let extra: Url = "ws://extra.invalid/announce".parse().unwrap();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            rtc: Some(Arc::new(NoUdp::default())),
            trackers: [extra].into_iter().collect(),
            disable_trackers: false,
            http_client: Some(crate::test_support::loopback()),
            ..isolated_session_opts(false)
        },
    )
    .await
    .unwrap();
    let mut bytes = b"d4:infod6:lengthi1e4:name1:a12:piece lengthi16384e6:pieces20:".to_vec();
    bytes.extend_from_slice(&[0; 20]);
    bytes.extend_from_slice(b"7:privatei1eee");
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                i2p,
                tracker_tiers: Some(op(vec![vec![ws()]]).tiers),
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    let status = handle.tracker_status().unwrap();
    let rows = status.announces();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].url, ws().as_str());
    if i2p {
        untouched(&status, crate::rtc::Unavailable::I2p);
    } else {
        let mut changes = status.subscribe();
        let current = changes
            .wait_for(|rows| rows[0].last.is_some())
            .await
            .unwrap();
        let row = &current[0];
        assert!(row.unannounced.is_none());
        let reason = row.last.as_ref().unwrap().result.as_ref().unwrap_err();
        assert_eq!(reason.kind, AnnounceErrorKind::Skipped);
        assert!(reason.message().contains("UDP"));
        assert_eq!(row.fails, 0);
        assert!(row.next_announce.is_none());
        assert!(
            status
                .counted()
                .announces
                .iter()
                .flatten()
                .flatten()
                .all(|n| *n == 0)
        );
    }
    session.stop().await;
}

#[tokio::test]
async fn i2p_retains_a_websocket_row_without_using_it() {
    restricted(true).await;
}

#[tokio::test]
async fn private_torrent_tracker_eligibility_excludes_session_trackers_and_waits_for_udp() {
    restricted(false).await;
}
