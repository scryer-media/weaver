// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_torrents::torrents::service::cross_seed::CrossSeedRefusal;

use super::*;
use crate::jobs::class::CrossSeedAsker;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use crate::settings::repository::SettingsRepositoryQueries;
use crate::torrents::cross_seed::Reached;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::queries::TorrentsQueries;
use crate::torrents::saved_peers::{PeersDelta, PeersSaved};
use crate::torrents::service::cause::{InvalidCause, RestoreHeld, Sealed, ShownTracker};

// The save of `peers` as all of `job_id`'s, as one over nothing known
// writes it.
fn whole(job_id: JobId, peers: &ResumePeers) -> PeersDelta {
    PeersSaved::unknown()
        .delta(i64::try_from(job_id.0).unwrap(), peers)
        .unwrap()
        .0
}

// The list of torrents carries each torrent's trackers, the same rows its
// own view does, and no other torrent's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_list_carries_each_torrents_trackers() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let add = |name: &'static str, seed| {
        rig.service.add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain(name, seed)))
        })
    };
    let tracked = add("tracked", 1).await.unwrap();
    let bare = add("bare", 2).await.unwrap();
    rig.service
        .add_trackers(
            tracked,
            vec![
                vec!["http://127.0.0.1:1/announce".to_owned()],
                vec!["http://127.0.0.1:2/announce".to_owned()],
            ],
        )
        .await
        .unwrap();

    let own = rig.service.torrent(tracked).await.unwrap().trackers;
    assert_eq!(
        own.iter()
            .map(|tracker| (tracker.tier, tracker.url.as_str()))
            .collect::<Vec<_>>(),
        [
            (0, "http://127.0.0.1:1/announce"),
            (1, "http://127.0.0.1:2/announce")
        ]
    );
    let listed: Vec<(JobId, Vec<TorrentTracker>)> = rig
        .service
        .torrents(None)
        .await
        .into_iter()
        .map(|view| (view.job_id, view.trackers))
        .collect();
    assert_eq!(listed, [(tracked, own), (bare, Vec::new())]);
    assert_eq!(
        rig.service.torrent(bare).await.unwrap().trackers,
        Vec::new()
    );
    rig.service.stop().await;
}

// A tracker reads as the torrent's session last heard it: updating while an
// announce waits, working with its counts once it answers and once its
// `stopped` is answered as the torrent pauses, and not working once it
// stops answering.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_trackers_status_follows_its_announces() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;

    let mut started = heard_announce(&listener).await;
    let trackers = rig.service.torrent(job_id).await.unwrap().trackers;
    assert_eq!(
        trackers
            .iter()
            .map(|tracker| (
                tracker.tier,
                tracker.url.as_str(),
                tracker.status,
                tracker.updating
            ))
            .collect::<Vec<_>>(),
        [(0, url.as_str(), TrackerStatus::NotContacted, true)]
    );

    let answer = |complete: u32| {
        let body = format!("d8:completei{complete}e10:incompletei5e8:intervali1800e5:peers0:e");
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    };
    started.write_all(answer(3).as_bytes()).await.unwrap();
    let trackers = trackers_once(&rig.service, job_id, |announces| {
        announces[0].last.is_some()
    })
    .await;
    let working = &trackers[0];
    assert_eq!(working.status, TrackerStatus::Working);
    assert!(!working.updating);
    assert_eq!((working.seeders, working.leechers), (Some(3), Some(5)));
    assert_eq!((working.message.as_deref(), working.fails), (None, 0));
    let at = working.last_announce_ms.unwrap();
    assert_eq!(working.next_announce_ms, Some(at + 1_800_000));

    // Paused, the stopped announce is the row's last outcome: nothing is
    // due until the torrent runs again, and no floor stands for a next
    // announce.
    rig.service.pause(job_id).await.unwrap();
    let mut stopped = heard_announce(&listener).await;
    stopped.write_all(answer(7).as_bytes()).await.unwrap();
    let trackers = trackers_once(&rig.service, job_id, |announces| {
        !announces[0].in_flight
            && announces[0]
                .last
                .as_ref()
                .and_then(|last| last.result.as_ref().ok())
                .is_some_and(|accepted| accepted.seeders == Some(7))
    })
    .await;
    let paused = &trackers[0];
    assert_eq!(paused.status, TrackerStatus::Working);
    assert!(!paused.updating);
    assert_eq!(
        (
            paused.next_announce_ms,
            paused.min_announce_ms,
            paused.fails
        ),
        (None, None, 0)
    );
    assert_eq!((paused.seeders, paused.peers), (Some(7), Some(0)));
    assert!(paused.last_announce_ms >= Some(at));

    // The tracker is gone: the next run's first announce finds no tracker.
    drop(listener);
    rig.service.resume(job_id).await.unwrap();
    let trackers = trackers_once(&rig.service, job_id, |announces| {
        !announces[0].in_flight
            && announces[0]
                .last
                .as_ref()
                .is_some_and(|last| last.result.is_err())
    })
    .await;
    let failed = &trackers[0];
    assert_eq!(failed.status, TrackerStatus::NotWorking);
    assert!(failed.message.is_some());
    assert_eq!((failed.seeders, failed.leechers), (None, None));
    assert!(failed.last_announce_ms.is_some());
    rig.service.stop().await;
}

// A torrent under a tracker rule that names a client names itself as that
// client to its peers and trackers; a torrent under no rule names itself as
// Weaver. The route both run on names the client of the torrent that opened
// it, the rule's, though the second torrent names another.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tracker_rules_client_names_its_torrents() {
    use crate::torrents::identity::IDENTITY;

    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    rig.db
        .insert_tracker_rule(
            &TrackerRule {
                transports: Default::default(),
                archive_passwords: Default::default(),
                bound: None,
                id: 0,
                name: "*.test".into(),
                host_patterns: vec!["*.test".into()],
                seeding: None,
                never_pause: false,
                unpack: None,
                client: Some(Client::QBittorrent),
                torrent_route: false,
                dht: None,
                webrtc: None,
                pex: None,
                lsd: None,
                encryption: None,
                upload_cap: Default::default(),
                forced: false,
                ssl: None,
            },
            EPOCH_MS,
        )
        .unwrap();
    rig.service.reload_tracker_rules().await.unwrap();
    let kept = rig
        .service
        .add_opened(request(AddSource::Metainfo(announcing(
            &plain("kept", 1),
            "http://tracker.test/announce",
        ))))
        .await
        .unwrap();
    let plain = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("plain", 2))))
        .await
        .unwrap();

    let named = |identity: weaver_torrent::Identity| {
        (
            identity.peer_id.0[..8].to_vec(),
            identity.user_agent,
            identity.version,
        )
    };
    let qbittorrent = Client::QBittorrent.name();
    assert_eq!(
        named(handle_of(&rig.service, kept).await.shared().identity()),
        (
            qbittorrent.prefix().to_vec(),
            qbittorrent.user_agent().to_owned(),
            qbittorrent.version().to_owned()
        )
    );
    assert_eq!(
        named(handle_of(&rig.service, plain).await.shared().identity()),
        (
            IDENTITY.prefix().to_vec(),
            IDENTITY.user_agent().to_owned(),
            IDENTITY.version().to_owned()
        )
    );
    let session = session_of(&rig.service, kept).await;
    assert!(Arc::ptr_eq(
        &session,
        &session_of(&rig.service, plain).await
    ));
    assert_eq!(
        named(session.identity().clone()),
        (
            qbittorrent.prefix().to_vec(),
            qbittorrent.user_agent().to_owned(),
            qbittorrent.version().to_owned()
        )
    );
}

// libtorrent `torrent::write_resume_data` and `read_resume_data`: the peers
// and bans a torrent saved come back when it next starts, before it runs,
// and it saves them again as it stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrents_saved_peers_and_bans_outlive_a_restart() {
    use weaver_torrent::ResumePeers;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    assert_eq!(
        handle_of(&rig.service, job_id).await.resume_peers(),
        Some(ResumePeers::default())
    );
    rig.service.stop().await;
    assert_eq!(
        rig.db.torrent_peers(job_id).unwrap(),
        ResumePeers::default()
    );
    let saved = ResumePeers {
        peers: vec!["127.0.0.2:6881".parse().unwrap()],
        banned: vec![weaver_torrent::Ban::Address("127.0.0.3".parse().unwrap())],
        found: Vec::new(),
    };
    assert!(
        rig.db
            .save_torrent_peers(job_id, &whole(job_id, &saved))
            .unwrap()
    );

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(
        handle_of(&again, job_id).await.resume_peers(),
        Some(saved.clone())
    );
    again.stop().await;
    assert_eq!(rig.db.torrent_peers(job_id).unwrap(), saved);
}

// libtorrent `torrent_handle::get_peer_info` lists a torrent's connections:
// none while it is paused, and a torrent the service does not hold has none
// to list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_paused_torrents_peers_are_none_and_an_unknown_ones_are_not_found() {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    assert!(rig.service.peers(job_id).await.unwrap().is_empty());
    let unknown = JobId(job_id.0 + 100);
    assert!(matches!(
        rig.service.peers(unknown).await,
        Err(ActionError::NotFound(id)) if id == unknown
    ));
    assert!(matches!(
        rig.service
            .ban_peers(unknown, &["127.0.0.3".parse().unwrap()])
            .await,
        Err(ActionError::NotFound(id)) if id == unknown
    ));
    rig.service.stop().await;
}

// libtorrent `torrent::ban_peer` bans the address on the torrent's peer
// list, and `write_resume_data` saves it with the bans: a ban made in a
// session, and one made while the torrent is in none, are both on the list
// its next start begins with, its saved peer at a banned address gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_banned_peer_stays_banned_across_a_restart() {
    use std::net::IpAddr;
    use weaver_torrent::ResumePeers;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    let in_session: IpAddr = "127.0.0.3".parse().unwrap();
    rig.service.ban_peers(job_id, &[in_session]).await.unwrap();
    let held = handle_of(&rig.service, job_id)
        .await
        .resume_peers()
        .unwrap();
    assert_eq!(held.banned, [weaver_torrent::Ban::Operator(in_session)]);
    assert_eq!(
        rig.db.torrent_peers(job_id).unwrap().banned,
        [weaver_torrent::Ban::Operator(in_session)]
    );
    rig.service.stop().await;
    // Two peers it knows of when it next starts, beside the ban written.
    let mut known = rig.db.torrent_peers(job_id).unwrap();
    known.peers = vec![
        "127.0.0.4:6881".parse().unwrap(),
        "127.0.0.5:6881".parse().unwrap(),
    ];
    assert!(
        rig.db
            .save_torrent_peers(job_id, &whole(job_id, &known))
            .unwrap()
    );

    // The ban made in the session holds in the next one.
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(
        handle_of(&again, job_id)
            .await
            .resume_peers()
            .unwrap()
            .banned,
        [weaver_torrent::Ban::Operator(in_session)]
    );

    // In no session: torrents are off.
    let mut settings = again.settings();
    settings.torrent.enabled = false;
    again.set_settings(settings).await;
    assert!(again.peers(job_id).await.unwrap().is_empty());
    let off: IpAddr = "127.0.0.4".parse().unwrap();
    again.ban_peers(job_id, &[off]).await.unwrap();
    let saved = ResumePeers {
        peers: vec!["127.0.0.5:6881".parse().unwrap()],
        banned: vec![
            weaver_torrent::Ban::Operator(in_session),
            weaver_torrent::Ban::Operator(off),
        ],
        found: Vec::new(),
    };
    assert_eq!(rig.db.torrent_peers(job_id).unwrap(), saved);
    again.stop().await;

    let third = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&third).await;
    assert_eq!(
        handle_of(&third, job_id).await.resume_peers(),
        Some(saved.clone())
    );
    third.stop().await;
    assert_eq!(rig.db.torrent_peers(job_id).unwrap(), saved);
}

// A ban made while the torrent is in no session is on its list once it is
// in one: attach hands the session the bans the torrent holds, with no
// read of the database between.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ban_made_in_no_session_holds_once_the_torrent_is_in_one() {
    use std::net::IpAddr;

    let rig = rig(set_clock());
    rig.routes.set_down(Some("down"));
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("set", 1)))
        })
        .await
        .unwrap();
    let early: IpAddr = "127.0.0.6".parse().unwrap();
    rig.service.ban_peers(job_id, &[early]).await.unwrap();
    assert_eq!(
        rig.db.torrent_peers(job_id).unwrap().banned,
        [weaver_torrent::Ban::Operator(early)]
    );
    rig.routes.set_down(None);
    on_loopback(&rig.routes);
    rig.service.attach(job_id).await;
    assert_eq!(
        handle_of(&rig.service, job_id)
            .await
            .resume_peers()
            .unwrap()
            .banned,
        [weaver_torrent::Ban::Operator(early)]
    );
    rig.service.stop().await;
}

// The operator holds at most MAX_OPERATOR_BANS addresses banned on a
// torrent. A ban of one torrent, or of many, that would pass it on any of
// them is refused as invalid input naming the bound, and nothing of it is
// banned or written on any torrent; in a session or in none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_operators_bans_past_the_bound_are_refused_whole() {
    use std::net::IpAddr;
    use weaver_torrent::MAX_OPERATOR_BANS;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let mut jobs = Vec::new();
    for (name, n) in [("set", 1), ("other", 2)] {
        jobs.push(
            rig.service
                .add_opened(AddRequest {
                    paused: true,
                    ..request(AddSource::Metainfo(plain(name, n)))
                })
                .await
                .unwrap(),
        );
    }
    let (full, other) = (jobs[0], jobs[1]);
    let ip = |n: usize| -> IpAddr {
        std::net::Ipv4Addr::from(0x0a00_0000 + u32::try_from(n).unwrap()).into()
    };
    let first: Vec<IpAddr> = (0..MAX_OPERATOR_BANS - 1).map(ip).collect();
    rig.service.ban_peers(full, &first).await.unwrap();
    let held = rig.db.torrent_peers(full).unwrap();
    assert_eq!(held.banned.len(), MAX_OPERATOR_BANS - 1);
    let refused = |result: Result<(), ActionError>| match result {
        Err(ActionError::Invalid(why)) => {
            assert!(why.to_string().contains(&MAX_OPERATOR_BANS.to_string()))
        }
        other => panic!("not refused: {other:?}"),
    };

    let two = [ip(MAX_OPERATOR_BANS), ip(MAX_OPERATOR_BANS + 1)];
    refused(rig.service.ban_peers(full, &two).await);
    refused(rig.service.ban_peers_many(&jobs, &two).await);
    for (job_id, banned) in [(full, held.banned.len()), (other, 0)] {
        let handle = handle_of(&rig.service, job_id).await;
        assert_eq!(handle.resume_peers().unwrap().banned.len(), banned);
        assert_eq!(rig.db.torrent_peers(job_id).unwrap().banned.len(), banned);
    }
    // Within the bound, every torrent named is banned.
    rig.service.ban_peers_many(&jobs, &two[..1]).await.unwrap();
    assert_eq!(
        rig.db.torrent_peers(full).unwrap().banned.len(),
        MAX_OPERATOR_BANS
    );
    assert_eq!(
        rig.db.torrent_peers(other).unwrap().banned,
        [weaver_torrent::Ban::Operator(two[0])]
    );

    // In no session the saved list is held to the same bound.
    let mut settings = rig.service.settings();
    settings.torrent.enabled = false;
    rig.service.set_settings(settings).await;
    refused(rig.service.ban_peers(full, &two[1..]).await);
    assert_eq!(
        rig.db.torrent_peers(full).unwrap().banned.len(),
        MAX_OPERATOR_BANS
    );
    rig.service.ban_peers(full, &two[..1]).await.unwrap();
    rig.service.stop().await;
}

// A ban of many torrents counts each one's bans as its session holds them:
// with a ban the session holds and the service has not taken from it, a
// ban past the bound is refused with nothing banned on any torrent, the
// one checked first included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ban_of_many_counts_the_sessions_bans() {
    use std::net::IpAddr;
    use weaver_torrent::MAX_OPERATOR_BANS;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let mut jobs = Vec::new();
    for (name, n) in [("other", 2), ("set", 1)] {
        jobs.push(
            rig.service
                .add_opened(AddRequest {
                    paused: true,
                    ..request(AddSource::Metainfo(plain(name, n)))
                })
                .await
                .unwrap(),
        );
    }
    let (other, full) = (jobs[0], jobs[1]);
    let ip = |n: usize| -> IpAddr {
        std::net::Ipv4Addr::from(0x0a00_0000 + u32::try_from(n).unwrap()).into()
    };
    let first: Vec<IpAddr> = (0..MAX_OPERATOR_BANS - 1).map(ip).collect();
    rig.service.ban_peers(full, &first).await.unwrap();
    // One more made on the session alone: it holds the bound.
    handle_of(&rig.service, full)
        .await
        .try_ban_peers(&[ip(MAX_OPERATOR_BANS)])
        .unwrap();

    let result = rig
        .service
        .ban_peers_many(&jobs, &[ip(MAX_OPERATOR_BANS + 1)])
        .await;
    assert!(
        matches!(&result, Err(ActionError::Invalid(why)) if why.to_string().contains(&MAX_OPERATOR_BANS.to_string())),
        "{result:?}"
    );
    for (job_id, banned) in [(other, 0), (full, MAX_OPERATOR_BANS)] {
        let held = handle_of(&rig.service, job_id)
            .await
            .resume_peers()
            .unwrap();
        assert_eq!(held.banned.len(), banned);
    }
    assert!(rig.db.torrent_peers(other).unwrap().banned.is_empty());
    assert_eq!(
        rig.db.torrent_peers(full).unwrap().banned.len(),
        MAX_OPERATOR_BANS - 1
    );
    rig.service.stop().await;
}

// The torrent's trackers as the service lists them: tier, URL and who
// named it.
async fn listed_trackers(service: &TorrentService, job_id: JobId) -> Vec<(u32, String, NamedBy)> {
    service
        .trackers(job_id)
        .await
        .unwrap()
        .into_iter()
        .map(|tracker| (tracker.tier, tracker.url, tracker.named_by))
        .collect()
}

// A torrent file that names one tracker twice in a tier is kept with it
// once, in the table and in memory alike: the list held is the list
// written, at the add and after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tracker_a_torrent_names_twice_is_held_as_it_is_stored() {
    use super::super::once_a_tier;
    let (a, b) = ("http://a.invalid/announce", "http://b.invalid/announce");
    let entry = |tier: u32, url: &str| TrackerEntry {
        tier,
        url: url.to_owned(),
        named_by: NamedBy::Torrent,
    };
    // Once in a tier, the first kept; another tier is another row.
    assert_eq!(
        once_a_tier(&[entry(0, a), entry(0, b), entry(0, a), entry(1, a)]),
        [entry(0, a), entry(0, b), entry(1, a)]
    );

    // d 8:announce <a> 13:announce-list l l <a> <b> <a> e e ...
    let rest = plain("twice", 7);
    let mut bytes = b"d".to_vec();
    bstr(&mut bytes, b"announce");
    bstr(&mut bytes, a.as_bytes());
    bstr(&mut bytes, b"announce-list");
    bytes.extend_from_slice(b"ll");
    for url in [a, b, a] {
        bstr(&mut bytes, url.as_bytes());
    }
    bytes.extend_from_slice(b"ee");
    bytes.extend_from_slice(&rest[1..]);

    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(bytes))
        })
        .await
        .unwrap();
    let held = |service: &TorrentService| {
        let service = service.clone();
        async move {
            let live = service.inner.live.lock().await;
            live.get(&job_id).unwrap().trackers.to_vec()
        }
    };
    let stored = |db: &Database| {
        let mut stored = db.list_torrent_trackers(job_id).unwrap();
        stored.sort_by(|a, b| (a.tier, &a.url).cmp(&(b.tier, &b.url)));
        stored
    };
    let at_add = held(&rig.service).await;
    assert_eq!(at_add, [entry(0, a), entry(0, b)]);
    assert_eq!(at_add, stored(&rig.db));
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.open().await.unwrap();
    assert_eq!(held(&again).await, at_add);
    assert_eq!(stored(&rig.db), at_add);
    again.stop().await;
}

// Each torrent's trackers are held with it, and a boot reads the last
// torrent's key, then, once a page of torrents, the bytes each takes and
// each torrent table a restore and an attach read: the torrents' rows,
// their attributes and file names, their metainfo, the web seeds the
// operator named, their trackers', their counters', their files' times,
// their history's and what each cross-seed was made from. A boot of no
// torrent reads the key alone. From then on publishing, listing, viewing
// and matching the tracker rules again read none, whether one torrent is
// live or fifty.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torrents_list_their_trackers_from_memory_after_one_boot_read() {
    // Fewer torrents than a page holds, so one page.
    const BOOT_READS: usize = 13;
    let a = "http://a.invalid/announce";
    let reads = |db: &Database| db.torrent_reads.load(std::sync::atomic::Ordering::Relaxed);
    for count in [1, 50] {
        let rig = rig(set_clock());
        rig.service.open().await.unwrap();
        assert_eq!(reads(&rig.db), 1, "the boot of no torrent");
        let mut jobs = Vec::new();
        for seed in 0..count {
            let name = format!("listed-{seed}");
            let job_id = rig
                .service
                .add_opened(AddRequest {
                    paused: true,
                    ..request(AddSource::Metainfo(announcing(&plain(&name, seed), a)))
                })
                .await
                .unwrap();
            jobs.push(job_id);
        }
        let first = jobs[0];
        // Two in one tier, given out of their bytes' order.
        let (b, z) = ("http://b.invalid/announce", "http://z.invalid/announce");
        rig.service
            .add_trackers(first, vec![vec![z.into(), b.into()]])
            .await
            .unwrap();
        // A magnet resolved: its trackers and its metainfo's, each tier in
        // the URLs' bytes' order.
        let bytes = announcing(&plain("magnet-listed", 200), a);
        let v1 = parse(&bytes).unwrap().hashes.v1.unwrap().0;
        let hash: String = v1.iter().map(|byte| format!("{byte:02x}")).collect();
        let magnet = rig
            .service
            .add_opened(AddRequest {
                paused: true,
                ..request(AddSource::Magnet(format!(
                    "magnet:?xt=urn:btih:{hash}&tr=http%3A%2F%2Fy.invalid%2Fannounce"
                )))
            })
            .await
            .unwrap();
        rig.service
            .resolved(magnet, Bytes::from(bytes), &[], Default::default())
            .await
            .unwrap();
        jobs.push(magnet);
        // One in seed mode, whose attach takes the pieces it checked.
        let (metainfo, data) = placed_torrent();
        let save = rig.dir.path().join("seeded");
        std::fs::create_dir_all(save.join("placed")).unwrap();
        std::fs::write(save.join("placed/a.bin"), &data).unwrap();
        let seeded = rig
            .service
            .add_opened(AddRequest {
                paused: true,
                placement: Placement {
                    save_path: Some(save.to_string_lossy().into_owned()),
                    seed_mode: true,
                    ..Placement::default()
                },
                ..request(AddSource::Metainfo(metainfo))
            })
            .await
            .unwrap();
        jobs.push(seeded);

        let added = reads(&rig.db);
        rig.service.publish().await;
        rig.service.tick().await;
        rig.service.restored().await;
        rig.service.reload_tracker_rules().await.unwrap();
        let listed = rig.service.torrents(None).await;
        let with_files = rig.service.torrents_with_files().await;
        let one = rig.service.torrent(first).await.unwrap();
        let support = rig.service.support(first).await.unwrap();
        rig.service.reannounce_tracker(first, a).await.unwrap();
        assert_eq!(reads(&rig.db), added, "{count} torrents, after the adds");

        let entries = |view: &TorrentView| -> Vec<(u32, String, NamedBy)> {
            view.trackers
                .iter()
                .map(|tracker| (tracker.tier, tracker.url.clone(), tracker.named_by))
                .collect()
        };
        let stored = |job_id: JobId| -> Vec<(u32, String, NamedBy)> {
            rig.db
                .list_torrent_trackers(job_id)
                .unwrap()
                .into_iter()
                .map(|tracker| (tracker.tier, tracker.url, tracker.named_by))
                .collect()
        };
        let (torrent, operator) = (NamedBy::Torrent, NamedBy::Operator);
        assert_eq!(
            entries(&one),
            [
                (0, a.to_owned(), torrent),
                (1, b.to_owned(), operator),
                (1, z.to_owned(), operator)
            ]
        );
        assert_eq!(entries(&support.view), entries(&one));
        assert_eq!(
            entries(&rig.service.torrent(magnet).await.unwrap()),
            [
                (0, a.to_owned(), torrent),
                (0, "http://y.invalid/announce".to_owned(), torrent)
            ]
        );
        // What each lists is what its rows hold, read apart from it.
        assert_eq!(listed.len(), jobs.len());
        let mut held = HashMap::new();
        for view in listed.iter().chain(&with_files) {
            assert_eq!(entries(view), stored(view.job_id), "{count} torrents");
            held.insert(view.job_id, entries(view));
        }
        // The rows read apart count too.
        let before = reads(&rig.db);
        rig.service.stop().await;

        // A restart that brings every torrent back and attaches it reads
        // each torrent table once, and lists each as it was listed before.
        let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
        again.open().await.unwrap();
        again.tick().await;
        again.restored().await;
        for &job_id in &jobs {
            handle_of(&again, job_id).await;
        }
        assert_eq!(
            reads(&rig.db),
            before + BOOT_READS,
            "{count} torrents, after a restart"
        );
        for job_id in jobs {
            assert_eq!(
                entries(&again.torrent(job_id).await.unwrap()),
                held[&job_id],
                "{count} torrents"
            );
        }
        again.stop().await;
    }
}

// The trackers a metainfo or a magnet link names are the torrent's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_trackers_a_torrent_comes_with_are_the_torrents() {
    let a = "http://a.invalid/announce";
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let metainfo = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(announcing(&plain("named", 3), a)))
        })
        .await
        .unwrap();
    let magnet = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!(
                "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2Fa.invalid%2Fannounce&tr=udp%3A%2F%2Fb.invalid%3A80",
                "ab".repeat(20)
            )))
        })
        .await
        .unwrap();
    assert_eq!(
        listed_trackers(&rig.service, metainfo).await,
        [(0, a.into(), NamedBy::Torrent)]
    );
    assert_eq!(
        listed_trackers(&rig.service, magnet).await,
        [
            (0, a.into(), NamedBy::Torrent),
            (1, "udp://b.invalid:80".into(), NamedBy::Torrent)
        ]
    );
    // As stored.
    let stored: Vec<_> = rig
        .service
        .inner
        .db
        .list_torrent_trackers(magnet)
        .unwrap()
        .into_iter()
        .map(|tracker| tracker.named_by)
        .collect();
    assert_eq!(stored, [NamedBy::Torrent, NamedBy::Torrent]);
    rig.service.stop().await;
}

// Added, replaced and removed trackers are written where the torrent's
// trackers live, reach its session, and are what a restart starts with. A
// tracker an edit names that the torrent did not list is the operator's; one
// it listed is theirs once they add it, and keeps who named it when the list
// is replaced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tracker_edits_outlive_a_restart() {
    let a = "http://a.invalid/announce";
    let b = "http://b.invalid/announce";
    let c = "udp://c.invalid:80";
    let d = "http://d.invalid/announce";
    let (torrent, operator) = (NamedBy::Torrent, NamedBy::Operator);
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    // Paused, it announces to none of them.
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(announcing(&plain("edited", 3), a)))
        })
        .await
        .unwrap();

    // The whole list given back with one more names only the one more.
    rig.service
        .replace_trackers(job_id, vec![(0, a.into()), (1, b.into())])
        .await
        .unwrap();
    assert_eq!(
        listed_trackers(&rig.service, job_id).await,
        [(0, a.into(), torrent), (1, b.into(), operator)]
    );
    rig.service
        .remove_trackers(job_id, &[b.into()])
        .await
        .unwrap();
    assert_eq!(
        listed_trackers(&rig.service, job_id).await,
        [(0, a.into(), torrent)]
    );

    // Added tiers go after the last; a tracker it lists stays where it is,
    // and is the operator's.
    rig.service
        .add_trackers(
            job_id,
            vec![vec![b.into(), a.into()], vec![], vec![c.into()]],
        )
        .await
        .unwrap();
    assert_eq!(
        listed_trackers(&rig.service, job_id).await,
        [
            (0, a.into(), operator),
            (1, b.into(), operator),
            (2, c.into(), operator)
        ]
    );

    rig.service
        .replace_trackers(
            job_id,
            vec![(1, a.into()), (0, c.into()), (0, c.into()), (2, d.into())],
        )
        .await
        .unwrap();
    assert_eq!(
        listed_trackers(&rig.service, job_id).await,
        [
            (0, c.into(), operator),
            (1, a.into(), operator),
            (2, d.into(), operator)
        ]
    );

    rig.service
        .remove_trackers(job_id, &[a.into(), d.into()])
        .await
        .unwrap();
    assert_eq!(
        listed_trackers(&rig.service, job_id).await,
        [(0, c.into(), operator)]
    );
    let only_c = [vec![weaver_torrent::tracker::Tracker::operator(
        weaver_torrent::Url::parse(c).unwrap(),
    )]];
    assert_eq!(
        handle_of(&rig.service, job_id)
            .await
            .shared()
            .tracker_tiers(),
        only_c
    );

    // An edit naming no URL changes nothing.
    assert!(matches!(
        rig.service
            .add_trackers(job_id, vec![vec!["not a tracker".into()]])
            .await,
        Err(ActionError::Invalid(_))
    ));
    // Its error names no passkey: the tracker shows as scheme, host and
    // port, or not at all when it is no URL.
    for named in [
        "https://tracker.example:bad/announce?passkey=secret",
        "https://user:secret@/announce",
    ] {
        let Err(ActionError::Invalid(said)) = rig
            .service
            .add_trackers(job_id, vec![vec![named.into()]])
            .await
        else {
            panic!("{named} was taken");
        };
        assert!(!said.to_string().contains("secret"), "{said}");
        assert!(!format!("{said:?}").contains("secret"), "{said:?}");
    }
    assert_eq!(
        rig.service
            .add_trackers(JobId(9_999), vec![vec![b.into()]])
            .await,
        Err(ActionError::NotFound(JobId(9_999)))
    );
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(
        listed_trackers(&again, job_id).await,
        [(0, c.into(), operator)]
    );
    assert_eq!(
        handle_of(&again, job_id).await.shared().tracker_tiers(),
        only_c
    );
    again.stop().await;
}

// A tracker at a private address that the torrent's file names is the
// operator's once they add it: listed once and where it was, so written and
// so held by its session, and so after a restart. The others stay the
// torrent's, and neither the whole list given back nor what another file of
// the torrent names changes who named any.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listed_tracker_the_operator_adds_is_theirs() {
    let own = "http://192.168.7.7:6969/announce";
    let other = "http://192.168.7.8:6969/announce";
    let (torrent, operator) = (NamedBy::Torrent, NamedBy::Operator);
    // d 8:announce <own> 13:announce-list l l <own> <other> e e ...
    let rest = plain("listed", 9);
    let mut bytes = b"d".to_vec();
    bstr(&mut bytes, b"announce");
    bstr(&mut bytes, own.as_bytes());
    bstr(&mut bytes, b"announce-list");
    bytes.extend_from_slice(b"ll");
    bstr(&mut bytes, own.as_bytes());
    bstr(&mut bytes, other.as_bytes());
    bytes.extend_from_slice(b"ee");
    bytes.extend_from_slice(&rest[1..]);
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(bytes.clone()))
        })
        .await
        .unwrap();
    let as_filed = [(0, own.into(), torrent), (0, other.into(), torrent)];
    assert_eq!(listed_trackers(&rig.service, job_id).await, as_filed);

    // The same URL, written otherwise.
    rig.service
        .add_trackers(
            job_id,
            vec![vec![" HTTP://192.168.7.7:6969/announce ".into()]],
        )
        .await
        .unwrap();
    let taken = [(0, own.into(), operator), (0, other.into(), torrent)];
    assert_eq!(listed_trackers(&rig.service, job_id).await, taken);

    rig.service
        .replace_trackers(job_id, vec![(0, own.into()), (0, other.into())])
        .await
        .unwrap();
    assert_eq!(listed_trackers(&rig.service, job_id).await, taken);
    // Its file offered again, which names both.
    let offered = rig
        .service
        .cross_seed_asked(bytes, None, CrossSeedAsker::OPERATOR, Reached::default())
        .await;
    assert!(
        matches!(offered.came, Err(CrossSeedRefusal::AlreadyHeld(held)) if held == job_id),
        "{:?}",
        offered.came
    );
    assert_eq!(listed_trackers(&rig.service, job_id).await, taken);

    let tracker = |url: &str| weaver_torrent::Url::parse(url).unwrap();
    let held = [vec![
        weaver_torrent::tracker::Tracker::operator(tracker(own)),
        weaver_torrent::tracker::Tracker::torrent(tracker(other)),
    ]];
    assert_eq!(
        handle_of(&rig.service, job_id)
            .await
            .shared()
            .tracker_tiers(),
        held
    );
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(listed_trackers(&again, job_id).await, taken);
    // Several torrents at once, as one add.
    let outcome = again
        .add_trackers_many(&[job_id], &[vec![other.into()]])
        .await;
    assert_eq!(outcome.get(&job_id), Some(&Ok(())));
    assert_eq!(
        listed_trackers(&again, job_id).await,
        [(0, own.into(), operator), (0, other.into(), operator)]
    );
    again.stop().await;
}

// A tracker on loopback that the torrent's file names hears nothing. Once
// the operator adds it, it hears one `started`, and `stopped` as the
// torrent stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_tracker_the_operator_adds_hears_one_started() {
    let peer = std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 9);
    let (url, answered) = answering_tracker(peer).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(announcing(
            &plain("refused", 4),
            &url,
        ))))
        .await
        .unwrap();
    trackers_once(&rig.service, job_id, |announces| announces[0].fails > 0).await;
    assert!(answered.borrow().is_empty());

    rig.service
        .add_trackers(job_id, vec![vec![url.clone()]])
        .await
        .unwrap();
    assert_eq!(
        listed_trackers(&rig.service, job_id).await,
        [(0, url, NamedBy::Operator)]
    );
    rig.service.reannounce(job_id).await.unwrap();
    announces_answered(&rig.service, job_id).await;
    rig.service.reannounce(job_id).await.unwrap();
    answered
        .clone()
        .wait_for(|answered| answered.len() == 2)
        .await
        .unwrap();
    announces_answered(&rig.service, job_id).await;
    rig.service.stop().await;
    let heard: Vec<Told> = answered.borrow().iter().map(|(event, _)| *event).collect();
    assert_eq!(heard, [Told::Started, Told::Regular, Told::Stopped]);
}

// A tracker edit picks the rule the torrent's trackers now match, and a
// restart reads that rule, not the one its first trackers matched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rule_a_tracker_edit_picks_is_the_one_a_restart_reads() {
    let a = "http://a.invalid/announce";
    let b = "http://b.invalid/announce";
    let rig = rig(set_clock());
    let rule = rig
        .db
        .insert_tracker_rule(
            &TrackerRule {
                transports: Default::default(),
                archive_passwords: Default::default(),
                bound: None,
                id: 0,
                name: "b.invalid".into(),
                host_patterns: vec!["b.invalid".into()],
                seeding: None,
                never_pause: false,
                unpack: None,
                client: None,
                torrent_route: false,
                dht: None,
                webrtc: None,
                pex: None,
                lsd: None,
                encryption: None,
                upload_cap: Default::default(),
                forced: false,
                ssl: None,
            },
            EPOCH_MS,
        )
        .unwrap();
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(announcing(&plain("ruled", 5), a)))
        })
        .await
        .unwrap();
    let rule_of = async |service: &TorrentService| service.inner.live.lock().await[&job_id].rule_id;
    assert_eq!(rule_of(&rig.service).await, None);

    rig.service
        .replace_trackers(job_id, vec![(0, b.into())])
        .await
        .unwrap();
    assert_eq!(rule_of(&rig.service).await, Some(rule.id));
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(rule_of(&again).await, Some(rule.id));
    again.stop().await;
}

// A tracker edit that lands after the attach read the list and before the
// session took the torrent reaches the session: the torrent runs on the
// edited list, not the one the attach read. The attach is polled by hand on
// a runtime with no other worker, so the edit lands at that one point, while
// the attach waits for its route's session.
#[tokio::test(flavor = "current_thread")]
async fn a_tracker_edit_racing_an_attach_reaches_the_session() {
    tracker_edit_during_attach(false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_tracker_added_and_removed_during_attach_still_puts_the_session_on_i2p() {
    tracker_edit_during_attach(true).await;
}

async fn tracker_edit_during_attach(i2p: bool) {
    use std::task::Poll;

    let a = "http://a.invalid/announce";
    let b = "http://b.invalid/announce";
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(announcing(&plain("raced", 6), a)))
        })
        .await
        .unwrap();
    {
        let mut live = rig.service.inner.live.lock().await;
        let torrent = live.get_mut(&job_id).unwrap();
        rig.service.detach(torrent).await;
        torrent.route.clear();
    }
    // Its route's session goes with it, so the attach waits for a new one,
    // whose leg has not answered yet.
    rig.service.drop_idle_sessions().await;
    rig.routes.unanswered.send_replace(true);

    let mut attach = std::pin::pin!(rig.service.attach(job_id));
    let first = std::future::poll_fn(|cx| Poll::Ready(attach.as_mut().poll(cx))).await;
    assert!(first.is_pending(), "the session took the torrent at once");
    assert!(
        rig.service.inner.live.lock().await[&job_id]
            .attached
            .is_none(),
        "the attach finished before the edit"
    );
    if i2p {
        rig.service
            .add_trackers(job_id, vec![vec!["http://tracker.i2p/announce".into()]])
            .await
            .unwrap();
    }
    rig.service
        .replace_trackers(job_id, vec![(0, b.into())])
        .await
        .unwrap();
    rig.routes.unanswered.send_replace(false);
    attach.await;

    assert_eq!(handle_of(&rig.service, job_id).await.is_i2p(), i2p);
    assert_eq!(
        handle_of(&rig.service, job_id)
            .await
            .shared()
            .tracker_tiers(),
        [vec![weaver_torrent::tracker::Tracker::operator(
            weaver_torrent::Url::parse(b).unwrap(),
        )]]
    );
    rig.service.stop().await;
}

// A reannounce reaches the tracker now, long before the interval it set
// is up, for every tracker or for the one named.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reannounce_reaches_the_tracker_now() {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("again", 4))))
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    let body = b"d8:completei3e10:incompletei5e8:intervali1800e12:min intervali1800e5:peers0:e";
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let answer = [head.as_bytes(), body].concat();
    // The announce table once an answer other than `before` has landed.
    let answered = |before: Option<std::time::SystemTime>| {
        move |announces: &[TrackerAnnounce]| {
            !announces[0].in_flight
                && announces[0]
                    .last
                    .as_ref()
                    .is_some_and(|last| last.result.is_ok() && Some(last.at) != before)
        }
    };
    let last_at = |service: &TorrentService| {
        let service = service.clone();
        async move {
            handle_of(&service, job_id).await.tracker_announces()[0]
                .last
                .as_ref()
                .map(|last| last.at)
        }
    };

    let mut started = heard_announce(&listener).await;
    started.write_all(&answer).await.unwrap();
    trackers_once(&rig.service, job_id, answered(None)).await;
    let first = last_at(&rig.service).await;

    // The tracker asked for 30 minutes between announces.
    rig.service.reannounce(job_id).await.unwrap();
    let mut again = heard_announce(&listener).await;
    again.write_all(&answer).await.unwrap();
    let second = trackers_once(&rig.service, job_id, answered(first)).await;
    assert_eq!(second[0].status, TrackerStatus::Working);

    assert!(matches!(
        rig.service
            .reannounce_tracker(job_id, "http://other.invalid/announce")
            .await,
        Err(ActionError::Invalid(_))
    ));
    // Nor does one naming a tracker the torrent does not list.
    assert_eq!(
        rig.service
            .reannounce_tracker(job_id, "http://other.invalid/announce?passkey=secret")
            .await,
        Err(ActionError::Invalid(InvalidCause::NoTracker(
            ShownTracker::of("http://other.invalid/announce?passkey=secret")
        )))
    );
    rig.service.reannounce_tracker(job_id, &url).await.unwrap();
    let mut once_more = heard_announce(&listener).await;
    once_more.write_all(&answer).await.unwrap();

    rig.service.dht_announce(job_id).await.unwrap();
    assert_eq!(
        rig.service.reannounce(JobId(9_999)).await,
        Err(ActionError::NotFound(JobId(9_999)))
    );
    rig.service.stop().await;
}

// An announce a tracker heard: its event, the torrent's key and peer id,
// and the counters it carried.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Heard {
    pub(super) event: Told,
    key: String,
    peer_id: String,
    pub(super) downloaded: u64,
    pub(super) uploaded: u64,
    pub(super) left: u64,
}

impl Heard {
    pub(super) fn of(query: &str) -> Self {
        let field = |name: &str| {
            query
                .split('&')
                .find_map(|kv| kv.strip_prefix(name)?.strip_prefix('='))
                .map(str::to_owned)
        };
        let count = |name: &str| field(name).unwrap().parse().unwrap();
        Self {
            event: Told::of(field("event").as_deref()),
            key: field("key").unwrap(),
            peer_id: field("peer_id").unwrap(),
            downloaded: count("downloaded"),
            uploaded: count("uploaded"),
            left: count("left"),
        }
    }

    pub(super) fn identity(&self) -> (&str, &str) {
        (&self.key, &self.peer_id)
    }
}

// A tracker on loopback that names `peers` to every announce and hands the
// test each announce in the order it read them.
pub(super) async fn heard_tracker(
    peers: &[std::net::SocketAddrV4],
) -> (String, tokio::sync::mpsc::UnboundedReceiver<Heard>) {
    heard_tracker_naming(Arc::new(std::sync::Mutex::new(peers.to_vec()))).await
}

// As [`heard_tracker`], naming the peers `peers` holds when each announce
// is read.
async fn heard_tracker_naming(
    peers: Arc<std::sync::Mutex<Vec<std::net::SocketAddrV4>>>,
) -> (String, tokio::sync::mpsc::UnboundedReceiver<Heard>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (heard, announces) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let heard = heard.clone();
            let peers = Arc::clone(&peers);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buf = [0u8; 1024];
                while !request.array_windows::<4>().any(|end| end == b"\r\n\r\n") {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(read) => request.extend_from_slice(&buf[..read]),
                    }
                }
                let request = String::from_utf8_lossy(&request);
                let path = request.split(' ').nth(1).unwrap();
                let (_, query) = path.split_once('?').unwrap();
                let _ = heard.send(Heard::of(query));
                let peers = locked(&peers).clone();
                let mut body = format!("d8:intervali1800e5:peers{}:", peers.len() * 6).into_bytes();
                for peer in peers {
                    body.extend_from_slice(&peer.ip().octets());
                    body.extend_from_slice(&peer.port().to_be_bytes());
                }
                body.push(b'e');
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                if let Err(error) = stream.write_all(&[head.as_bytes(), &body].concat()).await {
                    tracing::debug!(error = %error, "a client hung up before its answer");
                }
            });
        }
    });
    (url, announces)
}

// Once the torrent's session has the answer to its `started`: a tracker is
// owed `stopped` only once it accepted `started`.
pub(super) async fn started_accepted(service: &TorrentService, job_id: JobId) {
    trackers_once(service, job_id, |announces| {
        announces.iter().any(|announce| {
            announce
                .last
                .as_ref()
                .is_some_and(|last| last.result.is_ok())
        })
    })
    .await;
}

// What a tracker hears of a seed whose move kept someone else's file at the
// new place, its pieces not forgotten for the move. The torrent stays
// moving until the check the move owes has forgotten them: a recheck asked
// for in between is refused, so none ends early on files not read and
// tells the tracker of a start the move's check then stops. The tracker
// hears one `stopped`, of the run that ended when the pieces were
// forgotten, and one `started`, of the run after the check; then the
// `stopped` of the shutdown, and nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_that_kept_a_file_is_one_stopped_and_one_started_to_a_tracker() {
    use super::moves::{move_held_before_its_check, seeding_beside_a_taken_name, strangers};
    let (url, mut announces) = heard_tracker(&[]).await;
    let (rig, job_id, data, _, _) = seeding_beside_a_taken_name().await;
    tracked(&rig.service, job_id, &url).await;
    assert_eq!(next_event(&mut announces).await.event, Told::Started);
    announces_answered(&rig.service, job_id).await;

    let free = rig.dir.path().join("free");
    std::fs::create_dir_all(&free).unwrap();
    {
        let (at, theirs) = (free.join("a.bin"), strangers(&data));
        *locked(&rig.service.inner.holds.seams.move_begin_meets) =
            Some(Box::new(move || std::fs::write(at, theirs).unwrap()));
    }
    let held = move_held_before_its_check(&rig, job_id, &free).await;
    assert_eq!(rig.service.recheck(job_id).await, Err(ActionError::Moving));
    held.release.send(()).unwrap();
    held.moving.await.unwrap().unwrap();
    let handle = handle_of(&rig.service, job_id).await;
    handle.wait_until_initialized().await.unwrap();
    assert_eq!(handle.stats().progress_bytes, 0);

    // The run that ended and the run that began each tell the tracker on
    // their own, so it may read the two in either order.
    let mut between = [
        next_event(&mut announces).await.event,
        next_event(&mut announces).await.event,
    ];
    between.sort();
    assert_eq!(between, [Told::Started, Told::Stopped]);
    announces_answered(&rig.service, job_id).await;
    rig.service.stop().await;
    let mut after = Vec::new();
    while let Ok(heard) = announces.try_recv() {
        after.extend(heard.event.named());
    }
    assert_eq!(after, [Told::Stopped], "only the shutdown's");
}

// The next announce heard that carries an event.
pub(super) async fn next_event(
    announces: &mut tokio::sync::mpsc::UnboundedReceiver<Heard>,
) -> Heard {
    loop {
        let heard = announces.recv().await.unwrap();
        if heard.event != Told::Regular {
            return heard;
        }
    }
}

// A torrent paused and resumed announces as the same torrent: one key and
// one peer id from its `started` through its `stopped` to its next
// `started`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_and_resumed_torrent_keeps_its_key_and_peer_id() {
    let (url, mut announces) = heard_tracker(&[]).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("kept", 7)))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    started_accepted(&rig.service, job_id).await;

    rig.service.pause(job_id).await.unwrap();
    let stopped = next_event(&mut announces).await;
    assert_eq!(stopped.event, Told::Stopped);
    rig.service.resume(job_id).await.unwrap();
    let again = next_event(&mut announces).await;
    assert_eq!(again.event, Told::Started);

    assert_eq!(stopped.identity(), started.identity());
    assert_eq!(again.identity(), started.identity());
    rig.service.stop().await;
}

// A tracker rule saved while a torrent runs takes that torrent at once. When
// the rule names another client, the tracker hears the torrent stop under
// its old peer id and start again under the new client's, with the same
// key, and no restart is needed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rule_saved_later_renames_a_running_torrent() {
    let (url, mut announces) = heard_tracker(&[]).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("renamed", 8)))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    assert!(started.peer_id.starts_with("-WV"), "{started:?}");
    // No announce waits for its answer, so the stop below owes `stopped`.
    announces_answered(&rig.service, job_id).await;

    let rule = rig
        .db
        .insert_tracker_rule(
            &TrackerRule {
                transports: Default::default(),
                archive_passwords: Default::default(),
                bound: None,
                id: 0,
                name: "loopback".into(),
                host_patterns: vec!["127.0.0.1".into()],
                seeding: None,
                never_pause: false,
                unpack: None,
                client: Some(Client::QBittorrent),
                torrent_route: false,
                dht: None,
                webrtc: None,
                pex: None,
                lsd: None,
                encryption: None,
                upload_cap: Default::default(),
                forced: false,
                ssl: None,
            },
            EPOCH_MS,
        )
        .unwrap();
    rig.service.reload_tracker_rules().await.unwrap();
    assert_eq!(
        rig.service.inner.live.lock().await[&job_id].rule_id,
        Some(rule.id)
    );
    rig.service.follow_routes().await;

    let stopped = next_event(&mut announces).await;
    assert_eq!(stopped.event, Told::Stopped);
    assert_eq!(stopped.identity(), started.identity());
    let again = next_event(&mut announces).await;
    assert_eq!(again.event, Told::Started);
    assert!(again.peer_id.starts_with("-qB5300-"), "{again:?}");
    // The torrent's own bytes after the prefix are kept; the two shapes
    // escape them differently, so they are compared unescaped.
    let unescaped = |id: &str| {
        let mut bytes = Vec::new();
        let mut rest = id.as_bytes();
        while let Some((&byte, tail)) = rest.split_first() {
            if byte == b'%' {
                let hex = std::str::from_utf8(&tail[..2]).unwrap();
                bytes.push(u8::from_str_radix(hex, 16).unwrap());
                rest = &tail[2..];
            } else {
                bytes.push(byte);
                rest = tail;
            }
        }
        bytes
    };
    assert_eq!(
        unescaped(&again.peer_id)[8..],
        unescaped(&started.peer_id)[8..]
    );
    rig.service.stop().await;
}

// A private torrent whose every file is on the unwanted list is added with
// nothing wanted, as qBittorrent adds it (`applyFilenameFilter`), and is
// finished at once (libtorrent `piece_picker::is_finished` with every piece
// filtered). Its tracker hears `started` with every byte left and nothing
// moved, and then only the `stopped` of the shutdown: the torrent never
// becomes a seed, so it never sends `completed` (libtorrent
// `torrent::finished` calls `completed` only `if (is_seed())`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_with_every_file_unwanted_starts_and_stops_and_never_completes() {
    let (url, mut announces) = heard_tracker(&[]).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    rig.db
        .save_post_processing_settings(&PostProcessingSettings {
            unacceptable_extensions: vec!["exe".into()],
            ..PostProcessingSettings::default()
        })
        .unwrap();
    let files: [(&str, &[u8]); 2] = [("pack/setup.exe", &[1; 100]), ("pack/readme.exe", &[2; 60])];
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(metainfo("pack", &files, 64, true)))
        })
        .await
        .unwrap();
    assert_eq!(
        rig.db.torrent_file_priorities(job_id).unwrap(),
        [FilePriority::Ignored, FilePriority::Ignored]
    );
    tracked(&rig.service, job_id, &url).await;
    let mut published = rig.service.inner.published.subscribe();
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    assert_eq!(
        (started.left, started.downloaded, started.uploaded),
        (160, 0, 0)
    );
    started_accepted(&rig.service, job_id).await;
    published
        .wait_for(|_| {
            rig.db
                .get_torrent(job_id)
                .unwrap()
                .unwrap()
                .completed_at_ms
                .is_some()
        })
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!((view.wanted_bytes, view.downloaded_bytes), (0, 0));
    announces_answered(&rig.service, job_id).await;

    rig.service.stop().await;
    let mut after = Vec::new();
    while let Ok(heard) = announces.try_recv() {
        after.push(heard);
    }
    let events: Vec<_> = after
        .iter()
        .filter_map(|heard| heard.event.named())
        .collect();
    assert_eq!(events, [Told::Stopped], "{after:?}");
    let stopped = after
        .iter()
        .find(|heard| heard.event != Told::Regular)
        .unwrap();
    assert_eq!(
        (stopped.left, stopped.downloaded, stopped.uploaded),
        (160, 0, 0)
    );
    assert_eq!(stopped.identity(), started.identity());
}

// A private torrent of two files of whole pieces, `a` and `b`, run against
// a sharer holding only `a`: once `a` is whole, `b` is set ignored, which
// leaves nothing it wants missing. Returns once the torrent completed for
// that, with what its tracker heard so far, the list of peers the tracker
// names and the bytes of both files.
struct FinishedByIgnoring {
    rig: Rig,
    job_id: JobId,
    meta: Vec<u8>,
    data: Vec<u8>,
    peers: Arc<std::sync::Mutex<Vec<std::net::SocketAddrV4>>>,
    announces: tokio::sync::mpsc::UnboundedReceiver<Heard>,
    started: Heard,
    sharer: Arc<Session>,
    _seeds: tempfile::TempDir,
}

const IGNORED_PIECE: usize = 16_384;

async fn finished_by_ignoring() -> FinishedByIgnoring {
    let data: Vec<u8> = (0..4 * IGNORED_PIECE as u32)
        .map(|at| (at * 7 % 251) as u8)
        .collect();
    let half = 2 * IGNORED_PIECE;
    let files = [("set/a.bin", &data[..half]), ("set/b.bin", &data[half..])];
    let meta = metainfo("set", &files, IGNORED_PIECE, true);
    let seeds = tempfile::tempdir().unwrap();
    let (sharer, shared) = sharing(seeds.path(), &meta, &files[..1]).await;
    shared.wait_until_initialized().await.unwrap();
    let std::net::SocketAddr::V4(peer) = sharer.listen_addr().unwrap() else {
        panic!("the sharer listens on IPv4 loopback");
    };
    let peers = Arc::new(std::sync::Mutex::new(vec![peer]));
    let (url, mut announces) = heard_tracker_naming(Arc::clone(&peers)).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            // Nothing to unpack: its content reads as ready once it seeds.
            unpack: Some(false),
            ..request(AddSource::Metainfo(meta.clone()))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    let store = rig.service.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();
    let mut settled = rig.service.inner.settled.subscribe();
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    assert_eq!(
        (started.left, started.downloaded, started.uploaded),
        (data.len() as u64, 0, 0)
    );
    started_accepted(&rig.service, job_id).await;
    // `a` whole, as the settle after its last piece saw it.
    settled
        .wait_for(|_| store.has_files(|file| file == 0))
        .await
        .unwrap();
    assert!(
        rig.db
            .get_torrent(job_id)
            .unwrap()
            .unwrap()
            .completed_at_ms
            .is_none()
    );

    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Ignored)])
        .await
        .unwrap();
    settled
        .wait_for(|_| {
            rig.db
                .get_torrent(job_id)
                .unwrap()
                .unwrap()
                .completed_at_ms
                .is_some()
        })
        .await
        .unwrap();
    FinishedByIgnoring {
        rig,
        job_id,
        meta,
        data,
        peers,
        announces,
        started,
        sharer,
        _seeds: seeds,
    }
}

// A torrent left with nothing it wants missing because the operator set
// its missing files ignored is finished at once: it completes and seeds
// (libtorrent `torrent::prioritize_pieces` -> `update_peer_interest` ->
// `finished()`; qBittorrent `handleTorrentFinished` on the
// `torrent_finished_alert`). It is not a seed, so its tracker hears no
// `completed` (libtorrent `finished()` calls `completed()` only
// `if (is_seed())`), only the `stopped` of the shutdown, with `left` the
// bytes of the ignored file (libtorrent `torrent::bytes_left`: the whole
// torrent's size less the pieces had, whatever is wanted).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_whose_missing_files_are_set_ignored_finishes_without_completed() {
    let FinishedByIgnoring {
        rig,
        job_id,
        data,
        mut announces,
        started,
        sharer,
        ..
    } = finished_by_ignoring().await;
    let half = data.len() as u64 / 2;
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.state, TorrentState::Seeding);
    assert_eq!((view.wanted_bytes, view.downloaded_bytes), (half, half));
    announces_answered(&rig.service, job_id).await;

    rig.service.stop().await;
    sharer.stop().await;
    let mut after = Vec::new();
    while let Ok(heard) = announces.try_recv() {
        after.push(heard);
    }
    let events: Vec<_> = after
        .iter()
        .filter_map(|heard| heard.event.named())
        .collect();
    assert_eq!(events, [Told::Stopped], "{after:?}");
    let stopped = after
        .iter()
        .find(|heard| heard.event != Told::Regular)
        .unwrap();
    assert_eq!((stopped.left, stopped.downloaded), (half, half));
    assert_eq!(stopped.identity(), started.identity());
}

// A torrent finished by ignoring its missing files, the ignored file then
// wanted again, downloads it: it is no longer finished (libtorrent
// `update_peer_interest` -> `resume_download()`; qBittorrent
// `prioritizeFiles` clears `m_hasFinishedStatus`). Its tracker hears no
// second `started`, and `completed` once it becomes a seed, in this run,
// which began short of one (libtorrent `torrent::completed` from
// `finished()` once `is_seed()`; `announce_with_tracker` sends `completed`
// while `!m_complete_sent && is_seed()`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ignored_file_wanted_again_downloads_and_completes_once() {
    let FinishedByIgnoring {
        rig,
        job_id,
        meta,
        data,
        peers,
        mut announces,
        started,
        sharer,
        ..
    } = finished_by_ignoring().await;
    let files = [
        ("set/a.bin", &data[..data.len() / 2]),
        ("set/b.bin", &data[data.len() / 2..]),
    ];
    let full = tempfile::tempdir().unwrap();
    let seeding = seeder(full.path(), &meta, &files).await;
    let std::net::SocketAddr::V4(seed) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    locked(&peers).push(seed);
    announces_answered(&rig.service, job_id).await;

    let first = rig
        .db
        .get_torrent(job_id)
        .unwrap()
        .unwrap()
        .completed_at_ms
        .unwrap();
    assert!(rig.service.torrent(job_id).await.unwrap().content_ready);
    let mut settled = rig.service.inner.settled.subscribe();
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Normal)])
        .await
        .unwrap();
    // Its job is short of complete again, as stored and as shown: it is
    // downloading, not seeding, and its content is not ready.
    assert_eq!(
        rig.db.get_torrent(job_id).unwrap().unwrap().completed_at_ms,
        None
    );
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.completed_at_ms, None);
    assert!(!view.content_ready);
    assert_ne!(view.state, TorrentState::Seeding);
    assert!(matches!(
        job_status(&view),
        JobStatus::Downloading | JobStatus::Stalled
    ));
    rig.service.reannounce(job_id).await.unwrap();
    let handle = handle_of(&rig.service, job_id).await;
    handle.wait_until_completed().await.unwrap();
    let completed = next_event(&mut announces).await;
    assert_eq!(completed.event, Told::Completed);
    assert_eq!(
        (completed.left, completed.downloaded),
        (0, data.len() as u64)
    );
    assert_eq!(completed.identity(), started.identity());
    announces_answered(&rig.service, job_id).await;
    // It completes again once it has the file, and seeds.
    settled
        .wait_for(|_| {
            rig.db
                .get_torrent(job_id)
                .unwrap()
                .unwrap()
                .completed_at_ms
                .is_some()
        })
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert!(view.completed_at_ms.is_some_and(|at| at >= first));
    assert_eq!(view.state, TorrentState::Seeding);
    assert!(view.content_ready);
    assert_eq!(job_status(&view), JobStatus::Seeding);

    rig.service.stop().await;
    sharer.stop().await;
    seeding.stop().await;
    let mut after = Vec::new();
    while let Ok(heard) = announces.try_recv() {
        after.extend(heard.event.named());
    }
    assert_eq!(after, [Told::Stopped], "only the shutdown's");
}

// A private torrent with nothing in hand, every file then set ignored, has
// every piece it wants: its job completes (libtorrent `prioritize_pieces`
// -> `update_peer_interest` -> `finished()`; qBittorrent
// `handleTorrentFinished`), and its tracker hears no `completed`, for it is
// no seed (libtorrent `finished()` calls `completed()` only
// `if (is_seed())`). Every file wanted again, it is short of complete and
// downloads them; once a seed in this run, which began short of one, its
// tracker hears `completed` once, its job completes again and raises
// TORRENT_DOWNLOADED once, for the bytes it downloaded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_that_wants_nothing_completes_without_completed_and_completes_again() {
    let data: Vec<u8> = (0..4 * IGNORED_PIECE as u32)
        .map(|at| (at * 11 % 251) as u8)
        .collect();
    let half = 2 * IGNORED_PIECE;
    let files = [("set/a.bin", &data[..half]), ("set/b.bin", &data[half..])];
    let meta = metainfo("set", &files, IGNORED_PIECE, true);
    let peers = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (url, mut announces) = heard_tracker_naming(Arc::clone(&peers)).await;

    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    on_loopback(&rig.routes);
    rig.service.publish_to(queue());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(meta.clone()))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    let mut settled = rig.service.inner.settled.subscribe();
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    assert_eq!((started.left, started.downloaded), (data.len() as u64, 0));
    started_accepted(&rig.service, job_id).await;

    rig.service
        .set_file_priorities(
            job_id,
            &[(0, FilePriority::Ignored), (1, FilePriority::Ignored)],
        )
        .await
        .unwrap();
    let completed_at = |rig: &Rig| rig.db.get_torrent(job_id).unwrap().unwrap().completed_at_ms;
    settled
        .wait_for(|_| completed_at(&rig).is_some())
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(
        (view.state, view.wanted_bytes, view.downloaded_bytes),
        (TorrentState::Seeding, 0, 0)
    );
    assert_eq!(job_status(&view), JobStatus::Seeding);
    announces_answered(&rig.service, job_id).await;

    // Wanted again, with a seed to fetch from.
    let full = tempfile::tempdir().unwrap();
    let seeding = seeder(full.path(), &meta, &files).await;
    let std::net::SocketAddr::V4(seed) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    locked(&peers).push(seed);
    rig.service
        .set_file_priorities(
            job_id,
            &[(0, FilePriority::Normal), (1, FilePriority::Normal)],
        )
        .await
        .unwrap();
    assert_eq!(completed_at(&rig), None);
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_ne!(view.state, TorrentState::Seeding);
    rig.service.reannounce(job_id).await.unwrap();
    handle_of(&rig.service, job_id)
        .await
        .wait_until_completed()
        .await
        .unwrap();
    let completed = next_event(&mut announces).await;
    assert_eq!(completed.event, Told::Completed);
    assert_eq!(
        (completed.left, completed.downloaded),
        (0, data.len() as u64)
    );
    assert_eq!(completed.identity(), started.identity());
    announces_answered(&rig.service, job_id).await;
    settled
        .wait_for(|_| completed_at(&rig).is_some())
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.state, TorrentState::Seeding);
    assert_eq!(job_status(&view), JobStatus::Seeding);
    rig.db
        .queued_script_events_once(
            crate::post_processing::model::QueueEvent::TorrentDownloaded,
            1,
        )
        .await;

    rig.service.stop().await;
    seeding.stop().await;
    let mut after = Vec::new();
    while let Ok(heard) = announces.try_recv() {
        after.extend(heard.event.named());
    }
    assert_eq!(after, [Told::Stopped], "only the shutdown's");
    rig.db.admitted_so_far().await;
    assert_eq!(
        rig.db
            .queued_script_events(crate::post_processing::model::QueueEvent::TorrentDownloaded)
            .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_replacement_preserves_the_run_during_a_resume_write() {
    let (url, mut announces) = heard_tracker(&[]).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("active", 3)))
        })
        .await
        .unwrap();
    tracked(&rig.service, job, &url).await;
    rig.service.resume(job).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    announces_answered(&rig.service, job).await;

    let mut settings = rig.service.settings();
    settings.torrent.webrtc = true;
    settings.torrent.stun_server.clear();
    rig.service.set_settings(settings).await;
    rig.service.inner.sessions.settled().await;
    let key = rig.routes.plan(TorrentScope::Default).key;
    assert!(rig.service.inner.sessions.outdated().await.contains(&key));

    let (reached, at) = tokio::sync::oneshot::channel();
    let (go_on, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.intents.set(reached, released);
    let service = rig.service.clone();
    let resume = tokio::spawn(async move {
        service
            .act_many(vec![(job, crate::jobs::handle::QueueAction::Resume)])
            .await
    });
    at.await.unwrap();
    rig.service.follow_routes().await;
    assert!(
        rig.service
            .inner
            .sessions
            .running()
            .await
            .contains_key(&key),
        "the old session closed before the running torrent could hand over"
    );
    go_on.send(()).unwrap();
    assert!(matches!(resume.await.unwrap().get(&job), Some(Ok(()))));
    rig.service.follow_routes().await;
    rig.service.reannounce(job).await.unwrap();
    let next = announces.recv().await.unwrap();
    assert_eq!(next.event, Told::Regular);
    assert_eq!(next.identity(), started.identity());
    rig.service.stop().await;
}

// A torrent whose route changes while its old leg stands goes on over the
// new one as the same torrent: no `stopped` over the old leg, no `started`
// again over the new one, and its counters go on from where they were: the
// new session's totals are the old session's, and the trackers hear them so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moved_to_a_new_route_keeps_its_identity_and_counters() {
    let data: Vec<u8> = (0..65_536u32).map(|at| (at % 251) as u8).collect();
    let files = [("set/a.bin", data.as_slice())];
    let private = metainfo("set", &files, 16_384, true);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &private, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let (url, mut announces) = heard_tracker(&[peer]).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(private.to_vec()))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    let old = handle_of(&rig.service, job_id).await;
    old.wait_until_completed().await.unwrap();
    let before = old.totals();
    assert_eq!(before.downloaded_bytes, data.len() as u64);
    // The old session's `completed` is answered before the move, so the new
    // session owes none and nothing of the old one's is under way.
    let completed = next_event(&mut announces).await;
    assert_eq!(completed.event, Told::Completed);
    announces_answered(&rig.service, job_id).await;

    rig.routes.route(TorrentScope::Default, 2);
    rig.service.follow_routes().await;

    // A move is not a start: the old session sends no `stopped`, and the
    // new one, its tracker having answered `started`, goes on with a plain
    // announce counted on from the same start. The tracker's interval goes on
    // too, so nothing is sent before it but what is asked for.
    assert!(announces.try_recv().is_err());
    rig.service.reannounce(job_id).await.unwrap();
    let again = announces.recv().await.unwrap();
    assert_eq!(again.event, Told::Regular);
    assert_eq!(again.identity(), started.identity());
    assert_eq!(
        (again.downloaded, again.uploaded),
        (before.downloaded_bytes, before.uploaded_bytes)
    );

    // The new session starts from the old one's totals as they ended; only
    // the bytes of its own connections move after, and no payload does.
    let ended = old.totals();
    let now = handle_of(&rig.service, job_id).await.totals();
    assert_eq!(
        (now.downloaded_bytes, now.uploaded_bytes, now.fetched_bytes),
        (
            ended.downloaded_bytes,
            ended.uploaded_bytes,
            ended.fetched_bytes
        )
    );
    assert_eq!(
        (ended.downloaded_bytes, ended.uploaded_bytes),
        (before.downloaded_bytes, before.uploaded_bytes)
    );
    assert!(now.fetched_protocol_bytes >= ended.fetched_protocol_bytes);
    assert!(now.uploaded_protocol_bytes >= ended.uploaded_protocol_bytes);

    // Its one `stopped` is the shutdown's, from the new session, counted on;
    // the stop waits for every session's, so all are heard by now. A
    // tracker whose last announce still waits for its answer is sent none,
    // so the new session's announce is answered first.
    announces_answered(&rig.service, job_id).await;
    rig.service.stop().await;
    let mut stopped = Vec::new();
    while let Ok(heard) = announces.try_recv() {
        if heard.event == Told::Stopped {
            stopped.push(heard);
        }
    }
    let [stopped] = <[Heard; 1]>::try_from(stopped).unwrap();
    assert_eq!(stopped.identity(), started.identity());
    assert_eq!(stopped.downloaded, before.downloaded_bytes);
}

// A torrent whose ladder exit fails goes on over the next exit as the same
// torrent, as one moved between pool members does: the failed exit sends no
// `stopped`, the next exit sends no second `started`, and its announce carries
// the same peer id and key and the counters as they stood. Its one `stopped`
// is the remove's, from the new exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moved_to_its_ladders_next_exit_keeps_its_identity_and_counters() {
    use crate::torrents::sessions::tests::FakeExit;

    let data: Vec<u8> = (0..65_536u32).map(|at| (at % 251) as u8).collect();
    let files = [("set/a.bin", data.as_slice())];
    let private = metainfo("set", &files, 16_384, true);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &private, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let (url, mut announces) = heard_tracker(&[peer]).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.routes.route_ladder(
        TorrentScope::Default,
        &[FakeExit::Proxy(1), FakeExit::Proxy(2)],
    );
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(private.to_vec()))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    let old = handle_of(&rig.service, job_id).await;
    old.wait_until_completed().await.unwrap();
    let before = old.totals();
    assert_eq!(before.downloaded_bytes, data.len() as u64);
    let completed = next_event(&mut announces).await;
    assert_eq!(completed.event, Told::Completed);
    announces_answered(&rig.service, job_id).await;
    let first = session_of(&rig.service, job_id).await;

    rig.routes.set_proxy_down(1, true);
    rig.service.follow_routes().await;
    assert!(!Arc::ptr_eq(
        &session_of(&rig.service, job_id).await,
        &first
    ));

    assert!(announces.try_recv().is_err());
    rig.service.reannounce(job_id).await.unwrap();
    let again = announces.recv().await.unwrap();
    assert_eq!(again.event, Told::Regular);
    assert_eq!(again.identity(), started.identity());
    assert_eq!(
        (again.downloaded, again.uploaded),
        (before.downloaded_bytes, before.uploaded_bytes)
    );
    announces_answered(&rig.service, job_id).await;

    rig.service.remove(job_id, false).await.unwrap();
    let stopped = next_event(&mut announces).await;
    assert_eq!(stopped.event, Told::Stopped);
    assert_eq!(stopped.identity(), started.identity());
    assert_eq!(stopped.downloaded, before.downloaded_bytes);
    rig.service.stop().await;
    while let Ok(heard) = announces.try_recv() {
        assert_eq!(
            heard.event,
            Told::Regular,
            "the tracker heard more: {heard:?}"
        );
    }
}

// A torrent whose route changes while its old leg is out of quota says
// nothing more over that leg: the tracker hears the new session go on as the
// same torrent, with no second `started`, and no `stopped` until the torrent
// is removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moved_off_a_spent_leg_sends_no_stopped_over_it() {
    let (url, mut announces) = heard_tracker(&[]).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("spent", 8)))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    started_accepted(&rig.service, job_id).await;

    // A move is not a start: the tracker answered `started`, so the new
    // session goes on with a plain announce.
    rig.routes.spend(0);
    rig.routes.route(TorrentScope::Default, 2);
    rig.service.follow_routes().await;
    rig.service.reannounce(job_id).await.unwrap();
    let again = announces.recv().await.unwrap();
    assert_eq!(again.event, Told::Regular);
    assert_eq!(again.identity(), started.identity());
    started_accepted(&rig.service, job_id).await;

    // The one `stopped` the tracker hears is the new session's, at the
    // remove.
    rig.service.remove(job_id, false).await.unwrap();
    let stopped = next_event(&mut announces).await;
    assert_eq!(stopped.event, Told::Stopped);
    assert_eq!(stopped.identity(), started.identity());
    rig.service.stop().await;
    while let Ok(heard) = announces.try_recv() {
        assert_eq!(
            heard.event,
            Told::Regular,
            "the tracker heard more: {heard:?}"
        );
    }
}

// A torrent whose leg is revoked under its session, as saving its proxy's
// profile again revokes it, moves to a session on the leg its route has now:
// the tracker hears the new session go on as the same torrent, with no second
// `started`, and no `stopped` from the old session, which the revocation
// withheld, until the torrent is removed. The old leg's sockets still reach the tracker, so a
// `stopped` the old session sent would be heard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_moved_off_a_revoked_leg_sends_no_stopped_over_it() {
    let (url, mut announces) = heard_tracker(&[]).await;
    let rig = rig(set_clock());
    let (db, network) = on_network(&rig.routes);
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(plain("revoked", 10)))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let started = next_event(&mut announces).await;
    assert_eq!(started.event, Told::Started);
    started_accepted(&rig.service, job_id).await;
    let before = session_of(&rig.service, job_id).await;

    save_again(&db, &network).await;
    rig.service.follow_routes().await;
    rig.service.reannounce(job_id).await.unwrap();
    let again = announces.recv().await.unwrap();
    assert_eq!(again.event, Told::Regular);
    assert_eq!(again.identity(), started.identity());
    assert!(!Arc::ptr_eq(
        &session_of(&rig.service, job_id).await,
        &before
    ));
    started_accepted(&rig.service, job_id).await;
    before.cancellation_token().cancelled().await;

    // The one `stopped` the tracker hears is the new session's, at the
    // remove.
    rig.service.remove(job_id, false).await.unwrap();
    let stopped = next_event(&mut announces).await;
    assert_eq!(stopped.event, Told::Stopped);
    assert_eq!(stopped.identity(), started.identity());
    rig.service.stop().await;
    while let Ok(heard) = announces.try_recv() {
        assert_eq!(
            heard.event,
            Told::Regular,
            "the tracker heard more: {heard:?}"
        );
    }
    network.shutdown().await;
}

// A torrent removed and added again is a new torrent to its trackers: a new
// key and a new peer id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_removed_and_added_again_takes_a_new_identity() {
    let (url, mut announces) = heard_tracker(&[]).await;
    let bytes = plain("again", 9);
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(bytes.clone()))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let first = next_event(&mut announces).await;
    assert_eq!(first.event, Told::Started);
    started_accepted(&rig.service, job_id).await;
    rig.service.remove(job_id, false).await.unwrap();
    let stopped = next_event(&mut announces).await;
    assert_eq!(stopped.event, Told::Stopped);

    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(bytes))
        })
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    rig.service.resume(job_id).await.unwrap();
    let second = next_event(&mut announces).await;
    assert_eq!(second.event, Told::Started);
    assert_ne!(second.key, first.key);
    assert_ne!(second.peer_id, first.peer_id);
    rig.service.stop().await;
}

// Trackers named `count` ways over three tiers, some twice, some not URLs,
// some with spaces about them: what a long edit or a big metainfo gives.
fn many_trackers(count: usize, named_by: NamedBy) -> Vec<TrackerEntry> {
    (0..count)
        .map(|index| {
            let url = match index % 7 {
                0 => format!("http://host{}.invalid/announce", index / 2),
                1 => "not a url".to_owned(),
                2 => format!("  udp://host{index}.invalid:80/announce "),
                _ => format!("http://host{index}.invalid/announce"),
            };
            TrackerEntry {
                tier: (index % 3) as u32,
                url,
                named_by,
            }
        })
        .collect()
}

// `tidy_trackers` keeps the same trackers, in the same order, as it did
// when it looked for each URL in every tracker kept before it.
#[test]
fn tidy_trackers_keeps_what_the_scan_kept() {
    fn by_scan(trackers: Vec<TrackerEntry>) -> Vec<TrackerEntry> {
        let mut tidy: Vec<TrackerEntry> = Vec::with_capacity(trackers.len());
        for entry in trackers {
            let url = entry.url.trim();
            if weaver_torrent::Url::parse(url).is_err() {
                continue;
            }
            if tidy.iter().all(|known| known.url != url) {
                tidy.push(TrackerEntry {
                    tier: entry.tier,
                    url: url.to_owned(),
                    named_by: entry.named_by,
                });
            }
        }
        tidy.sort_by_key(|entry| entry.tier);
        tidy
    }
    let mut trackers = many_trackers(3_000, NamedBy::Torrent);
    trackers.extend(many_trackers(1_000, NamedBy::Operator));
    let tidy = tidy_trackers(trackers.clone());
    assert!(tidy.len() > 2_000);
    assert_eq!(tidy, by_scan(trackers));
}

// An edit names each tracker as whoever first named it in the list it
// edits, and the operator any other, as the search of the list did.
#[test]
fn an_edit_names_trackers_as_the_search_named_them() {
    use crate::torrents::service::trackers::named_as_listed;
    let mut listed = many_trackers(2_000, NamedBy::Torrent);
    listed.extend(many_trackers(500, NamedBy::Operator));
    let edited = tidy_trackers(many_trackers(3_000, NamedBy::Operator));
    let by_search: Vec<TrackerEntry> = edited
        .clone()
        .into_iter()
        .map(|tracker| TrackerEntry {
            named_by: listed
                .iter()
                .find(|known| known.url == tracker.url)
                .map_or(NamedBy::Operator, |known| known.named_by),
            ..tracker
        })
        .collect();
    let named = named_as_listed(&listed, edited, NamedBy::Operator);
    assert!(
        named
            .iter()
            .any(|tracker| tracker.named_by == NamedBy::Torrent)
    );
    assert!(
        named
            .iter()
            .any(|tracker| tracker.named_by == NamedBy::Operator)
    );
    assert_eq!(named, by_search);
}

// A removal of many URLs leaves the trackers the search of the URLs left.
#[test]
fn a_removal_leaves_what_the_search_left() {
    use crate::torrents::service::trackers::without_urls;
    let trackers = tidy_trackers(many_trackers(3_000, NamedBy::Torrent));
    let urls: Vec<String> = trackers
        .iter()
        .step_by(3)
        .map(|tracker| format!(" {} ", tracker.url))
        .chain(["http://absent.invalid/announce".to_owned()])
        .collect();
    let mut by_search = trackers.clone();
    by_search.retain(|tracker| !urls.iter().any(|url| url.trim() == tracker.url));
    let left = without_urls(trackers.clone(), &urls);
    assert!(!left.is_empty() && left.len() < trackers.len());
    assert_eq!(left, by_search);
}

// A tracker the operator names by its whole destination, `<base64>.i2p`,
// is announced to by the destination's hash, and listed as the operator
// named it, in its own tier and as the operator's, while it runs: the URL
// listed is the one that removes it, and its redacted form names the hash.
#[test]
fn a_tracker_named_by_its_destination_lists_and_removes_as_named() {
    use crate::torrents::service::trackers::without_urls;
    use crate::torrents::status::trackers;
    let destination = weaver_tunnel::i2p::fixture::destination(7);
    let named = format!("http://{}.i2p/announce?passkey=Ab", destination.as_base64());
    let hashed = format!(
        "http://{}/announce?passkey=Ab",
        weaver_tunnel::i2p::B32Host::b32_host(&destination.hash())
    );
    assert_eq!(
        weaver_torrent::tracker_url(&named).unwrap().as_str(),
        hashed
    );
    let entry = |tier: u32, url: &str, named_by| TrackerEntry {
        tier,
        url: url.to_owned(),
        named_by,
    };
    let own = "http://a.invalid/announce";
    let listed = tidy_trackers(vec![
        entry(0, own, NamedBy::Torrent),
        entry(1, &named, NamedBy::Operator),
    ]);
    assert_eq!(listed.len(), 2);
    // The run's rows, as its session names its trackers.
    let announces: Vec<TrackerAnnounce> = [own, hashed.as_str()]
        .into_iter()
        .map(|url| TrackerAnnounce {
            url: url.to_owned(),
            ..Default::default()
        })
        .collect();
    let shown: Vec<(u32, String, NamedBy)> = trackers(listed.clone(), &announces, None)
        .into_iter()
        .map(|tracker| (tracker.tier, tracker.url, tracker.named_by))
        .collect();
    assert_eq!(
        shown,
        [
            (0, own.to_owned(), NamedBy::Torrent),
            (1, named.clone(), NamedBy::Operator)
        ]
    );
    assert_eq!(
        without_urls(listed.clone(), &[shown[1].1.clone()]),
        [entry(0, own, NamedBy::Torrent)]
    );
    assert_eq!(
        weaver_torrent::tracker::redacted_tracker_url(&named),
        weaver_torrent::tracker::redacted_tracker_url(&hashed)
    );
}

// A private tracker's URL is sealed at rest, and a restart opens it: the
// torrent comes back with its tracker, and its announce carries the URL as
// the torrent was added with it, passkey and all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_torrent_announces_its_sealed_tracker_url() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://{}/announce?passkey=f00dfacecafe",
        listener.local_addr().unwrap()
    );
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(announcing(&plain("sealed", 7), &url)))
        })
        .await
        .unwrap();
    // The operator names it, as a loopback tracker the torrent names alone
    // is not announced to; a loopback one is asked only at /announce, so
    // its passkey rides in the query.
    tracked(&rig.service, job_id, &url).await;
    let before = listed_trackers(&rig.service, job_id).await;
    assert!(before.iter().any(|(_, listed, _)| *listed == url));
    rig.service.stop().await;
    let datastore = rig.db.datastore();
    let stored = rig
        .db
        .run_sql_blocking_read(async move {
            crate::persistence::sql_runtime::SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT url FROM torrent_trackers",
                &[],
            )
            .await?
            .iter()
            .map(|row| row.text("url"))
            .collect::<Result<Vec<_>, _>>()
        })
        .unwrap();
    assert_eq!(stored.len(), before.len());
    assert!(stored.iter().all(|url| !url.contains("f00dfacecafe")));

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    assert_eq!(listed_trackers(&again, job_id).await, before);
    again.resume(job_id).await.unwrap();
    let (stream, heard) = heard_request(&listener).await;
    let line = heard.lines().next().unwrap();
    assert!(line.starts_with("GET /announce?"), "{line}");
    assert!(line.contains("&passkey=f00dfacecafe "), "{line}");
    drop(stream);
    again.stop().await;
}

// A torrent whose stored secrets do not decrypt with the instance key, as
// after a key that was replaced, is held at start with why: it stays in
// the table, unrestored and unfetched, and fails nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_whose_secrets_do_not_decrypt_is_held_with_why() {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(announcing(
            &plain("other key", 3),
            "http://a.invalid/f00dfacecafe/announce",
        ))))
        .await
        .unwrap();
    rig.service.stop().await;
    let other = crate::persistence::encryption::EncryptionKey::generate();
    let foreign = crate::torrents::sealed::seal_metainfo(Some(&other), b"d4:infodee").unwrap();
    let datastore = rig.db.datastore();
    rig.db
        .run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrent_metainfo SET metainfo = {} WHERE job_id = {}",
                &[SqlArg::Bytes(foreign), SqlArg::I64(job_id.0 as i64)],
            )
            .await
        })
        .unwrap();

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    let written = again.written();
    reopen(&again).await;
    {
        let live = again.inner.live.lock().await;
        let torrent = &live[&job_id];
        assert!(
            matches!(
                torrent.restore_held,
                Some(RestoreHeld::Sealed(Sealed::Unopened(..)))
            ),
            "{:?}",
            torrent.restore_held
        );
        assert!(torrent.store.is_none() && torrent.layout.is_none());
        assert!(torrent.fetching.is_none() && torrent.resolving.is_none());
    }
    assert_eq!(written.borrow().checkpoints_read, 0);
    assert_eq!(
        again.torrent(job_id).await.unwrap().state,
        TorrentState::Stopped
    );
    assert!(rig.db.get_torrent(job_id).unwrap().is_some());
    // Its trackers are not changed while it is held: an edit would write
    // the list back without whatever did not open.
    let kept = rig.db.list_torrent_trackers(job_id).unwrap();
    let refused = again
        .add_trackers(job_id, vec![vec!["http://b.invalid/announce".into()]])
        .await
        .unwrap_err();
    assert!(
        matches!(
            &refused,
            ActionError::Invalid(InvalidCause::TrackersHeld(Sealed::Unopened(..)))
        ),
        "{refused:?}"
    );
    assert_eq!(rig.db.list_torrent_trackers(job_id).unwrap(), kept);
    again.stop().await;
}

// Each change of a torrent's I2P mark in its row, counted by a trigger: a
// statement that changes no row's mark counts none.
fn count_i2p_writes(db: &Database) {
    use crate::persistence::sql_runtime::SqlRuntime;

    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "CREATE TABLE i2p_writes (job_id INTEGER NOT NULL)",
            &[],
        )
        .await?;
        SqlRuntime::execute(
            datastore.write_exec(),
            "CREATE TRIGGER count_i2p_writes AFTER UPDATE OF i2p ON torrents \
             BEGIN INSERT INTO i2p_writes (job_id) VALUES (NEW.job_id); END",
            &[],
        )
        .await?;
        Ok(())
    })
    .unwrap();
}

fn i2p_writes(db: &Database) -> i64 {
    use crate::persistence::sql_runtime::SqlRuntime;

    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        let row = SqlRuntime::fetch_optional(
            datastore.read_exec(),
            "SELECT COUNT(*) AS n FROM i2p_writes",
            &[],
        )
        .await?
        .expect("a count");
        row.i64("n")
    })
    .unwrap()
}

// A tracker on I2P an edit adds puts the torrent on I2P in its row, once;
// an edit that leaves the mark as it is writes nothing. Restarted after
// that tracker is removed, it joins its session on I2P all the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_put_on_i2p_by_a_tracker_edit_stays_on_it_across_a_restart() {
    let a = "http://a.invalid/announce";
    let b = "http://b.invalid/announce";
    let hidden = "http://tracker.i2p/announce";
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(announcing(&plain("marked", 3), a)))
        })
        .await
        .unwrap();
    count_i2p_writes(&rig.db);
    let marked = || rig.db.get_torrent(job_id).unwrap().unwrap().i2p;
    assert!(!marked());

    // A tracker off I2P leaves it off.
    rig.service
        .add_trackers(job_id, vec![vec![b.into()]])
        .await
        .unwrap();
    assert!(!handle_of(&rig.service, job_id).await.is_i2p());
    assert!(!marked());
    assert_eq!(i2p_writes(&rig.db), 0);

    rig.service
        .add_trackers(job_id, vec![vec![hidden.into()]])
        .await
        .unwrap();
    assert!(handle_of(&rig.service, job_id).await.is_i2p());
    assert!(marked());
    assert_eq!(i2p_writes(&rig.db), 1);

    // Marked already, neither edit writes it again.
    rig.service
        .remove_trackers(job_id, &[hidden.into()])
        .await
        .unwrap();
    rig.service
        .add_trackers_many(&[job_id], &[vec!["http://other.i2p/announce".into()]])
        .await;
    rig.service
        .remove_trackers_many(&[job_id], &["http://other.i2p/announce".into()])
        .await;
    assert!(marked());
    assert_eq!(i2p_writes(&rig.db), 1);
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    let listed: Vec<String> = listed_trackers(&again, job_id)
        .await
        .into_iter()
        .map(|(_, url, _)| url)
        .collect();
    assert_eq!(listed, [a, b]);
    assert!(handle_of(&again, job_id).await.is_i2p());
    again.stop().await;
}

// Edits of many torrents put on I2P only those a tracker on I2P reached,
// in one write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tracker_edit_of_many_marks_only_the_torrents_it_puts_on_i2p() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let mut job_ids = Vec::new();
    for seed in [4, 5] {
        job_ids.push(
            rig.service
                .add_opened(AddRequest {
                    paused: true,
                    ..request(AddSource::Metainfo(plain(&format!("many{seed}"), seed)))
                })
                .await
                .unwrap(),
        );
    }
    count_i2p_writes(&rig.db);
    let outcome = rig
        .service
        .add_trackers_many(&job_ids[..1], &[vec!["http://tracker.i2p/announce".into()]])
        .await;
    assert_eq!(outcome.get(&job_ids[0]), Some(&Ok(())));
    assert!(rig.db.get_torrent(job_ids[0]).unwrap().unwrap().i2p);
    assert!(!rig.db.get_torrent(job_ids[1]).unwrap().unwrap().i2p);
    assert_eq!(i2p_writes(&rig.db), 1);
    rig.service.stop().await;
}
