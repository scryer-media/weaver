// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A magnet's metadata is fetched and its torrent run by one add to its
// route's session. Its tracker hears one torrent from the fetch to the run:
// `started` once, and no `stopped` unless the torrent is really held as its
// run is built.

use std::sync::atomic::AtomicU64;
use weaver_server_disk::store::Location;

use super::disk_room::{NEVER, disk_env};
use super::*;
use crate::settings::TorrentEncryption;
use crate::settings::model::TrackerCertificate;
use crate::settings::repository::SettingsRepositoryQueries;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use weaver_server_disk::operations::disk::{DiskSpace, StorageCapacity, StorageRoot};

// What the disk reads free: room for anything these tests fetch.
const ROOM: u64 = 1 << 40;

// An announce a tracker heard: what it told, and its `left`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Heard {
    event: Told,
    left: Option<u64>,
}

// What a tracker has heard, in the order it heard it.
type Hearing = tokio::sync::watch::Receiver<Vec<Heard>>;

// A tracker on loopback that answers every announce with `peer`, and keeps
// each announce it heard.
async fn hearing_tracker(peer: std::net::SocketAddrV4) -> (String, Hearing) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (heard, hearing) = tokio::sync::watch::channel(Vec::new());
    let heard = Arc::new(heard);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let heard = Arc::clone(&heard);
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
                let query = request
                    .lines()
                    .next()
                    .and_then(|line| line.split(' ').nth(1))
                    .and_then(|path| path.split_once('?'))
                    .map_or_default(|(_, query)| query.to_owned());
                let field = |name: &str| {
                    query
                        .split('&')
                        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
                        .map(str::to_owned)
                };
                heard.send_modify(|heard| {
                    heard.push(Heard {
                        event: Told::of(field("event").as_deref()),
                        left: field("left").and_then(|left| left.parse().ok()),
                    })
                });
                let mut body = b"d8:intervali1800e5:peers6:".to_vec();
                body.extend_from_slice(&peer.ip().octets());
                body.extend_from_slice(&peer.port().to_be_bytes());
                body.push(b'e');
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(&[head.as_bytes(), &body].concat()).await;
            });
        }
    });
    (url, hearing)
}

// The events heard, in order.
fn events(hearing: &Hearing) -> Vec<Told> {
    hearing.borrow().iter().map(|heard| heard.event).collect()
}

// Until the tracker has heard `event`.
async fn heard_event_named(hearing: &mut Hearing, event: Told) {
    hearing
        .wait_for(|heard| heard.iter().any(|heard| heard.event == event))
        .await
        .unwrap();
}

// A seeder of a torrent of four 16 KiB pieces, and a rig whose disks are
// read as the daemon's are, so a magnet's folder's disk is looked up once
// its metadata is in hand. The rig's sessions run no DHT and no local
// discovery.
struct Scene {
    rig: Rig,
    capacity: Arc<StorageCapacity>,
    seeding: Arc<Session>,
    peer: std::net::SocketAddrV4,
    hash: String,
    queue: SchedulerHandle,
    _seeds: tempfile::TempDir,
}

async fn scene() -> Scene {
    scene_of("set", "set/a.bin").await
}

// The same, its torrent named `name` with its one file at `path`.
async fn scene_of(name: &str, path: &str) -> Scene {
    let data: Vec<u8> = (0..65_536u32).map(|at| (at % 251) as u8).collect();
    let files = [(path, data.as_slice())];
    let plain = metainfo(name, &files, 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &plain, &files).await;
    staged(&plain, seeding, seeds).await
}

// The scene of `seeding`, the seeder of `plain` from `seeds`.
async fn staged(plain: &[u8], seeding: Arc<Session>, seeds: tempfile::TempDir) -> Scene {
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };

    let read = Arc::new(AtomicU64::new(ROOM));
    let probe = move |_: &Location| {
        Ok(DiskSpace {
            total_bytes: 1 << 41,
            available_bytes: read.load(Ordering::Acquire),
        })
    };
    let roots = [0, 1, 2].map(|_| Location::local(seeds.path()));
    let capacity = Arc::new(StorageCapacity::with_probe(roots, NEVER, Arc::new(probe)));
    for root in StorageRoot::ALL {
        capacity.wait_for_probes(root, 1);
    }
    let rig = rig_with(set_clock(), disk_env(&capacity));
    on_loopback(&rig.routes);
    let queue = queue();
    rig.service.publish_to(queue.clone());
    without_discovery(&rig.service).await;
    rig.service.open().await.unwrap();
    Scene {
        rig,
        capacity,
        seeding,
        peer,
        hash: parse(plain).unwrap().hashes.v1.unwrap().as_string(),
        queue,
        _seeds: seeds,
    }
}

// `service`'s sessions run no DHT and no local discovery.
async fn without_discovery(service: &TorrentService) {
    let mut settings = service.settings();
    settings.torrent.dht = false;
    settings.torrent.lsd = false;
    service.set_settings(settings).await;
}

impl Scene {
    // Adds `magnet`, holding every torrent by the operator's pause first
    // when `held`. With `tracker`, it is added paused, given `tracker` as one
    // the operator names, then resumed; without, it is added running, so
    // its fetch starts from the link itself.
    async fn add(&self, magnet: String, tracker: Option<&str>, held: bool) -> JobId {
        if held {
            let mut set = HoldSet::default();
            set.hold(Hold::manual(HoldOwner::Class(crate::torrents::CLASS)));
            self.queue.state().restore_holds(set);
        }
        let job_id = self
            .rig
            .service
            .add_opened(AddRequest {
                paused: tracker.is_some(),
                ..request(AddSource::Magnet(magnet))
            })
            .await
            .unwrap();
        if let Some(url) = tracker {
            tracked(&self.rig.service, job_id, url).await;
            self.rig.service.resume(job_id).await.unwrap();
        }
        job_id
    }

    // Adds `magnet` paused, names `tracker`, if any, as the operator's, and resumes
    // it with its gate held, so its add stops there once its metadata is in
    // and its store made: the gate, held until it is dropped.
    async fn add_at_gate(
        &self,
        magnet: String,
        tracker: Option<&str>,
    ) -> (JobId, tokio::sync::OwnedMutexGuard<()>) {
        let service = &self.rig.service;
        let job_id = service
            .add_opened(AddRequest {
                paused: true,
                ..request(AddSource::Magnet(magnet))
            })
            .await
            .unwrap();
        if let Some(tracker) = tracker {
            tracked(service, job_id, tracker).await;
        }
        let gate = Arc::clone(&service.inner.live.lock().await[&job_id].gate);
        let gate = gate.lock_owned().await;
        service.resume(job_id).await.unwrap();
        (job_id, gate)
    }

    // Lifts the operator's pause of every torrent.
    fn release(&self) {
        self.queue.state().restore_holds(HoldSet::default());
    }
}

struct WithTracker {
    scene: Scene,
    hearing: Hearing,
}

// The scene's magnet with one tracker, which the operator names and which
// answers with the seeder, as does the magnet itself (`x.pe`). With `held`,
// the operator's pause of every torrent holds it from its resume, and the
// magnet names no `x.pe`: its tracker's answer is its only peer, so the
// fetch has read the answer to its `started` before any metadata comes
// (`TrackerComms::announce_recorded` takes the answer before it hands on
// its peers), and the held run's stop owes that tracker `stopped`.
async fn with_tracker(held: bool) -> WithTracker {
    let scene = scene().await;
    let (url, hearing) = hearing_tracker(scene.peer).await;
    let encoded = url.replace(':', "%3A").replace('/', "%2F");
    let named = match held {
        true => String::new(),
        false => format!("&x.pe={}", scene.peer),
    };
    let magnet = format!("magnet:?xt=urn:btih:{}&tr={encoded}{named}", scene.hash);
    scene.add(magnet, Some(&url), held).await;
    WithTracker { scene, hearing }
}

// The scene's magnet with one tracker, which the operator names and which
// answers with the seeder; its add stops at the torrent's gate, held, once
// its metadata is in.
struct AtGate {
    scene: Scene,
    hearing: Hearing,
    job_id: JobId,
    gate: tokio::sync::OwnedMutexGuard<()>,
}

async fn at_gate(scene: Scene) -> AtGate {
    let (url, hearing) = hearing_tracker(scene.peer).await;
    let encoded = url.replace(':', "%3A").replace('/', "%2F");
    let magnet = format!("magnet:?xt=urn:btih:{}&tr={encoded}", scene.hash);
    let (job_id, gate) = scene.add_at_gate(magnet, Some(&url)).await;
    adding(&scene.rig.service, job_id).await;
    AtGate {
        scene,
        hearing,
        job_id,
        gate,
    }
}

// Until `job_id`'s add has its metainfo stored and is being built.
async fn adding(service: &TorrentService, job_id: JobId) {
    loop {
        if service
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .is_some_and(|torrent| {
                matches!(torrent.resolving, Some(Resolving::Adding))
                    && torrent.record.metainfo.is_some()
            })
        {
            return;
        }
        tokio::task::yield_now().await;
    }
}

// Whether no session of `service` holds a torrent.
async fn in_no_session(service: &TorrentService) -> bool {
    service
        .inner
        .sessions
        .running()
        .await
        .values()
        .all(|session| session.with_torrents(|torrents| torrents.count()) == 0)
}

// The scene's magnet naming the seeder only as its `x.pe` peer: no tracker,
// and no DHT or local discovery to find it by.
async fn named_by_x_pe_alone(held: bool) -> (Scene, JobId) {
    let scene = scene().await;
    let magnet = format!("magnet:?xt=urn:btih:{}&x.pe={}", scene.hash, scene.peer);
    let job_id = scene.add(magnet, None, held).await;
    (scene, job_id)
}

// Until `job_id` is in its session, its place there.
async fn joined(service: &TorrentService, job_id: JobId) -> Arc<ManagedTorrent> {
    loop {
        if let Some(attached) = service
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .and_then(|torrent| torrent.attached.as_ref())
        {
            return Arc::clone(&attached.handle);
        }
        tokio::task::yield_now().await;
    }
}

// Until `job_id` runs in its session, then until it has every piece.
async fn completes(service: &TorrentService, job_id: JobId) {
    loop {
        let handle = joined(service, job_id).await;
        if !handle.is_paused() {
            handle.wait_until_completed().await.unwrap();
            return;
        }
        tokio::task::yield_now().await;
    }
}

// A magnet whose metadata is fetched and whose folder's disk is looked up
// as it joins its session is one torrent to its tracker: `started` from the
// fetch, no `stopped`, and `completed` once the run has every piece, with
// nothing left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_run_after_its_fetch_announces_started_once_with_its_disk_looked_up() {
    let mut adds = with_tracker(false).await;
    heard_event_named(&mut adds.hearing, Told::Completed).await;
    assert_eq!(events(&adds.hearing), [Told::Started, Told::Completed]);
    assert_eq!(adds.hearing.borrow()[1].left, Some(0));
    adds.scene.rig.service.stop().await;
    adds.scene.seeding.stop().await;
}

// A magnet held by the operator's pause of every torrent still fetches its
// metadata, and its run joins paused: the fetch's `started`, then its
// `stopped`, and nothing more while the hold stands. Lifted, the run starts:
// `started` again, from nothing had, then `completed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_held_as_its_run_joins_sends_stopped_and_starts_again_when_released() {
    let mut adds = with_tracker(true).await;
    heard_event_named(&mut adds.hearing, Told::Stopped).await;
    assert_eq!(events(&adds.hearing), [Told::Started, Told::Stopped]);

    adds.scene.release();
    heard_event_named(&mut adds.hearing, Told::Completed).await;
    assert_eq!(
        events(&adds.hearing),
        [Told::Started, Told::Stopped, Told::Started, Told::Completed]
    );
    assert_eq!(adds.hearing.borrow()[2].left, Some(65_536));
    adds.scene.rig.service.stop().await;
    adds.scene.seeding.stop().await;
}

// A magnet only its `x.pe` peer names, with no tracker, DHT or local
// discovery, fetches its metadata from that peer and its run, which takes
// the fetch over, downloads from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_named_by_its_x_pe_peer_alone_completes() {
    let (scene, job_id) = named_by_x_pe_alone(false).await;
    completes(&scene.rig.service, job_id).await;
    scene.rig.service.stop().await;
    scene.seeding.stop().await;
}

// The same magnet held by the operator's pause of every torrent: its fetch
// gets the metadata and its run joins paused, taking nothing of the fetch
// over. The peer the fetch knew is saved with the metainfo and the run's
// list begins with it; released, the run dials it from there and
// completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_magnet_named_by_its_x_pe_peer_alone_completes_once_released() {
    let (scene, job_id) = named_by_x_pe_alone(true).await;
    let seeder = std::net::SocketAddr::V4(scene.peer);
    let handle = joined(&scene.rig.service, job_id).await;
    assert!(handle.is_paused());
    assert_eq!(scene.rig.db.torrent_peers(job_id).unwrap().peers, [seeder]);
    assert_eq!(handle.resume_peers().unwrap().peers, [seeder]);

    scene.release();
    completes(&scene.rig.service, job_id).await;
    scene.rig.service.stop().await;
    scene.seeding.stop().await;
}

// The same held magnet, its service restarted once its metainfo is stored
// and before any run of it started: the restart reads the saved peer back,
// and released, the run dials it and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_named_by_its_x_pe_peer_alone_completes_after_a_restart_before_its_first_run() {
    let (scene, job_id) = named_by_x_pe_alone(true).await;
    let seeder = std::net::SocketAddr::V4(scene.peer);
    assert!(joined(&scene.rig.service, job_id).await.is_paused());
    scene.rig.service.stop().await;
    assert_eq!(scene.rig.db.torrent_peers(job_id).unwrap().peers, [seeder]);

    let again = service_on(
        &scene.rig.db,
        scene.rig.dir.path(),
        &scene.rig.routes,
        disk_env(&scene.capacity),
        set_clock(),
    );
    again.publish_to(scene.queue.clone());
    without_discovery(&again).await;
    reopen(&again).await;
    let handle = joined(&again, job_id).await;
    assert!(handle.is_paused());
    assert_eq!(handle.resume_peers().unwrap().peers, [seeder]);

    scene.release();
    completes(&again, job_id).await;
    again.stop().await;
    scene.seeding.stop().await;
}

// While a magnet's add is built, following the routes leaves it be: it is
// not put in its session a second time, and its tracker hears it as one
// torrent, `started` once and then `completed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn following_the_routes_while_a_magnets_add_is_built_leaves_it_be() {
    let mut at = at_gate(scene().await).await;
    let service = &at.scene.rig.service;
    service.follow_routes().await;
    {
        let live = service.inner.live.lock().await;
        assert!(live[&at.job_id].attached.is_none());
        assert!(matches!(
            live[&at.job_id].resolving,
            Some(Resolving::Adding)
        ));
    }
    drop(at.gate);
    heard_event_named(&mut at.hearing, Told::Completed).await;
    assert_eq!(events(&at.hearing), [Told::Started, Told::Completed]);
    completes(service, at.job_id).await;
    service.stop().await;
    at.scene.seeding.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_metadata_handoff_follows_new_tracker_naming_on_the_same_session() {
    let mut at = at_gate(scene().await).await;
    let rig = &at.scene.rig;
    assert_eq!(
        *rig.routes.last_naming.lock().unwrap(),
        Some(TorrentScope::Default)
    );
    let rule = rig
        .db
        .insert_tracker_rule(
            &TrackerRule {
                id: 0,
                name: "local".into(),
                host_patterns: vec!["127.0.0.1".into()],
                torrent_route: true,
                ..chain().1
            },
            EPOCH_MS,
        )
        .unwrap();
    rig.service.reload_tracker_rules().await.unwrap();
    let scope = TorrentScope::TrackerRule(rule.id);
    assert_eq!(
        rig.routes.plan(scope).key,
        rig.routes.plan(TorrentScope::Default).key
    );
    drop(at.gate);
    heard_event_named(&mut at.hearing, Told::Completed).await;
    assert_eq!(events(&at.hearing), [Told::Started, Told::Completed]);
    assert_eq!(*rig.routes.last_naming.lock().unwrap(), Some(scope));
    rig.service.stop().await;
    at.scene.seeding.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_metadata_handoff_refuses_a_down_route_even_on_an_open_session() {
    let mut at = at_gate(scene().await).await;
    let rig = &at.scene.rig;
    rig.routes.set_down(Some("tunnel gone"));
    drop(at.gate);
    rig.service.fetches_ended(1).await;
    heard_event_named(&mut at.hearing, Told::Stopped).await;
    assert_eq!(events(&at.hearing), [Told::Started, Told::Stopped]);
    assert!(in_no_session(&rig.service).await);
    assert!(matches!(
        rig.service.inner.live.lock().await[&at.job_id].held,
        Some(Held::RouteDown(_))
    ));
    rig.service.stop().await;
    at.scene.seeding.stop().await;
}

// A magnet removed with its files while its add is built leaves nothing
// behind: no torrent, no file, nothing in a session, and its tracker hears
// `started` once and last `stopped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_removed_while_its_add_is_built_leaves_nothing() {
    let mut at = at_gate(scene().await).await;
    let service = at.scene.rig.service.clone();
    let dir = service.inner.live.lock().await[&at.job_id]
        .record
        .storage_dir
        .clone()
        .unwrap();
    let job_id = at.job_id;
    let removing = tokio::spawn({
        let service = service.clone();
        async move { service.remove(job_id, true).await }
    });
    drop(at.gate);
    removing.await.unwrap().unwrap();
    heard_event_named(&mut at.hearing, Told::Stopped).await;
    let heard = events(&at.hearing);
    assert_eq!(heard.first(), Some(&Told::Started));
    assert_eq!(
        heard
            .iter()
            .filter(|event| **event == Told::Started)
            .count(),
        1
    );
    assert_eq!(heard.last(), Some(&Told::Stopped));
    assert!(service.torrent(job_id).await.is_none());
    assert_eq!(files_under(Path::new(&dir)), Vec::<PathBuf>::new());
    assert!(in_no_session(&service).await);
    service.stop().await;
    at.scene.seeding.stop().await;
}

// The engine keeps its fetch alive while the metadata hook is preparing
// the store. A network edit cannot commit while those IP peers are held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_i2p_edit_waits_for_the_metadata_hook_before_its_write_claim() {
    use super::magnet_metadata::{edits_waiting, waits_so_far};
    use crate::torrents::queries::TorrentsQueries;

    let scene = scene().await;
    let service = scene.rig.service.clone();
    let (prepared, at_prepare) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    service.inner.holds.prepare.set(prepared, released);
    let magnet = format!("magnet:?xt=urn:btih:{}&x.pe={}", scene.hash, scene.peer);
    let job_id = scene.add(magnet, None, true).await;
    at_prepare.await.unwrap();
    let waits = waits_so_far(&service);
    let editing = tokio::spawn({
        let service = service.clone();
        async move {
            service
                .add_trackers(job_id, vec![vec!["http://tracker.i2p/announce".into()]])
                .await
        }
    });
    edits_waiting(&service, waits + 1).await;
    assert!(!scene.rig.db.get_torrent(job_id).unwrap().unwrap().i2p);
    assert!(!service.inner.live.lock().await[&job_id].in_unlocked_step());
    release.send(()).unwrap();
    editing.await.unwrap().unwrap();
    assert!(handle_of(&service, job_id).await.is_i2p());
    assert!(scene.rig.db.get_torrent(job_id).unwrap().unwrap().i2p);
    service.stop().await;
    scene.seeding.stop().await;
}

// A magnet whose metadata is kept only once its removal has begun, the
// removal held before its mark is written, ends its add as gone: its
// claimed folder is given back, and no metainfo is kept for it, held or
// stored. Let go, the removal ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_whose_metadata_comes_as_it_is_removed_ends_its_add_as_gone() {
    let scene = scene().await;
    let service = scene.rig.service.clone();
    let (prepared, at_prepare) = tokio::sync::oneshot::channel();
    let (let_prepare, prepare_released) = tokio::sync::oneshot::channel();
    service.inner.holds.prepare.set(prepared, prepare_released);
    let magnet = format!("magnet:?xt=urn:btih:{}&x.pe={}", scene.hash, scene.peer);
    let job_id = scene.add(magnet, None, false).await;
    at_prepare.await.unwrap();
    let complete = service.settings().complete_dir;
    let claimed: Vec<PathBuf> = std::fs::read_dir(&complete)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(claimed.len(), 1, "{claimed:?}");

    let (marking, at_mark) = tokio::sync::oneshot::channel();
    let (let_mark, mark_released) = tokio::sync::oneshot::channel();
    service.inner.holds.mark.set(marking, mark_released);
    let removing = tokio::spawn({
        let service = service.clone();
        async move { service.remove(job_id, true).await }
    });
    at_mark.await.unwrap();

    let ended = tokio::spawn({
        let service = service.clone();
        async move { service.fetches_ended(1).await }
    });
    let_prepare.send(()).unwrap();
    // Until its add has ended, or its metainfo was kept.
    while !ended.is_finished()
        && service.inner.live.lock().await[&job_id]
            .record
            .metainfo
            .is_none()
    {
        tokio::task::yield_now().await;
    }
    {
        let live = service.inner.live.lock().await;
        let torrent = &live[&job_id];
        assert!(torrent.record.metainfo.is_none());
        assert!(torrent.record.storage_dir.is_none());
        assert!(torrent.resolving.is_none());
    }
    let stored = scene.rig.db.get_torrent(job_id).unwrap().unwrap();
    assert!(stored.metainfo.is_none());
    assert!(stored.storage_dir.is_none());
    assert!(!claimed[0].exists(), "{:?}", claimed[0]);

    let_mark.send(()).unwrap();
    removing.await.unwrap().unwrap();
    assert!(service.torrent(job_id).await.is_none());
    assert!(in_no_session(&service).await);
    service.stop().await;
    scene.seeding.stop().await;
}

// A magnet paused while its add is built is let go and kept paused: its
// tracker hears `started`, then `stopped`, and the torrent is in its session
// paused. Resumed, it starts again and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_paused_while_its_add_is_built_is_kept_paused() {
    let mut at = at_gate(scene().await).await;
    let service = &at.scene.rig.service;
    service.pause(at.job_id).await.unwrap();
    drop(at.gate);
    heard_event_named(&mut at.hearing, Told::Stopped).await;
    assert_eq!(events(&at.hearing), [Told::Started, Told::Stopped]);
    assert!(joined(service, at.job_id).await.is_paused());

    service.resume(at.job_id).await.unwrap();
    heard_event_named(&mut at.hearing, Told::Completed).await;
    assert_eq!(
        events(&at.hearing),
        [Told::Started, Told::Stopped, Told::Started, Told::Completed]
    );
    service.stop().await;
    at.scene.seeding.stop().await;
}

// A magnet whose route moves while its add is built is let go on its old
// session, `stopped` there, and runs on the new route's, where it starts
// again and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_whose_route_moves_while_its_add_is_built_runs_on_the_new_route() {
    let mut at = at_gate(scene().await).await;
    let service = &at.scene.rig.service;
    at.scene.rig.routes.route(TorrentScope::Default, 2);
    let new = at.scene.rig.routes.plan(TorrentScope::Default).key;
    service.follow_routes().await;
    assert!(matches!(
        service.inner.live.lock().await[&at.job_id].resolving,
        Some(Resolving::Adding)
    ));
    drop(at.gate);
    heard_event_named(&mut at.hearing, Told::Completed).await;
    assert_eq!(
        events(&at.hearing),
        [Told::Started, Told::Stopped, Told::Started, Told::Completed]
    );
    completes(service, at.job_id).await;
    assert_eq!(
        service.inner.live.lock().await[&at.job_id].route.key(),
        Some(&new)
    );
    service.stop().await;
    at.scene.seeding.stop().await;
}

// A magnet whose metadata admission refuses, here a lone executable, fails
// and leaves nothing: no torrent, nothing in a session, and its tracker
// hears `started` then `stopped`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_whose_metadata_is_refused_leaves_nothing() {
    let scene = scene_of("setup.exe", "setup.exe").await;
    let (url, mut hearing) = hearing_tracker(scene.peer).await;
    let encoded = url.replace(':', "%3A").replace('/', "%2F");
    let magnet = format!("magnet:?xt=urn:btih:{}&tr={encoded}", scene.hash);
    let job_id = scene.add(magnet, Some(&url), false).await;
    heard_event_named(&mut hearing, Told::Stopped).await;
    assert_eq!(events(&hearing), [Told::Started, Told::Stopped]);
    let service = &scene.rig.service;
    while service.torrent(job_id).await.is_some() {
        tokio::task::yield_now().await;
    }
    assert!(in_no_session(service).await);
    service.stop().await;
    scene.seeding.stop().await;
}

// A magnet only its `x.pe` peer names, added paused and then resumed, with
// no tracker, DHT or local discovery: the peer was saved at the add, and the
// fetch starts from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_named_by_its_x_pe_peer_alone_added_paused_completes_once_resumed() {
    let scene = scene().await;
    let seeder = std::net::SocketAddr::V4(scene.peer);
    let magnet = format!("magnet:?xt=urn:btih:{}&x.pe={}", scene.hash, scene.peer);
    let service = &scene.rig.service;
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(magnet))
        })
        .await
        .unwrap();
    assert_eq!(scene.rig.db.torrent_peers(job_id).unwrap().peers, [seeder]);
    service.resume(job_id).await.unwrap();
    completes(service, job_id).await;
    service.stop().await;
    scene.seeding.stop().await;
}

// The same, its service restarted before any fetch: the restart reads the
// saved peer back, and resumed, the fetch starts from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_named_by_its_x_pe_peer_alone_completes_after_a_restart_before_its_fetch() {
    let scene = scene().await;
    let seeder = std::net::SocketAddr::V4(scene.peer);
    let magnet = format!("magnet:?xt=urn:btih:{}&x.pe={}", scene.hash, scene.peer);
    let job_id = scene
        .rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(magnet))
        })
        .await
        .unwrap();
    scene.rig.service.stop().await;
    assert_eq!(scene.rig.db.torrent_peers(job_id).unwrap().peers, [seeder]);

    let again = service_on(
        &scene.rig.db,
        scene.rig.dir.path(),
        &scene.rig.routes,
        disk_env(&scene.capacity),
        set_clock(),
    );
    again.publish_to(scene.queue.clone());
    without_discovery(&again).await;
    reopen(&again).await;
    again.resume(job_id).await.unwrap();
    completes(&again, job_id).await;
    again.stop().await;
    scene.seeding.stop().await;
}

// A peer on loopback that gives a magnet's fetch `info`, the info dict, in
// plain BitTorrent (BEP 9), and has none of its pieces. Any other
// connection, an SSL one included, it drops.
async fn metadata_peer(info: Vec<u8>, hash: [u8; 20]) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let info = Arc::new(info);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let info = Arc::clone(&info);
            tokio::spawn(async move {
                let mut theirs = [0u8; 68];
                if stream.read_exact(&mut theirs).await.is_err()
                    || theirs[..20] != *b"\x13BitTorrent protocol"
                    || theirs[28..48] != hash
                {
                    return;
                }
                let mut ours = theirs;
                ours[20..28].copy_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
                ours[48..].copy_from_slice(b"-XX0001-metadatapeer");
                let mut said = ours.to_vec();
                let handshake = format!("d1:md11:ut_metadatai1ee13:metadata_sizei{}ee", info.len());
                said.extend_from_slice(&(2 + handshake.len() as u32).to_be_bytes());
                said.extend_from_slice(&[20, 0]);
                said.extend_from_slice(handshake.as_bytes());
                if stream.write_all(&said).await.is_err() {
                    return;
                }
                // Their ut_metadata id, from their extended handshake.
                let mut theirs_id = None;
                loop {
                    let mut len = [0u8; 4];
                    if stream.read_exact(&mut len).await.is_err() {
                        return;
                    }
                    let mut message = vec![0u8; u32::from_be_bytes(len) as usize];
                    if stream.read_exact(&mut message).await.is_err() {
                        return;
                    }
                    let [20, ext, payload @ ..] = message.as_slice() else {
                        continue;
                    };
                    let text = String::from_utf8_lossy(payload);
                    if *ext == 0 {
                        theirs_id = text
                            .split_once("11:ut_metadatai")
                            .and_then(|(_, rest)| rest.split_once('e'))
                            .and_then(|(id, _)| id.parse::<u8>().ok());
                    } else if *ext == 1 && text.contains("8:msg_typei0e") {
                        let Some(id) = theirs_id else { return };
                        let head =
                            format!("d8:msg_typei1e5:piecei0e10:total_sizei{}ee", info.len());
                        let mut data = Vec::new();
                        data.extend_from_slice(
                            &(2 + head.len() as u32 + info.len() as u32).to_be_bytes(),
                        );
                        data.extend_from_slice(&[20, id]);
                        data.extend_from_slice(head.as_bytes());
                        data.extend_from_slice(&info);
                        if stream.write_all(&data).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    addr
}

// An SSL magnet: its metadata comes from a peer that speaks plain
// BitTorrent and has no piece, and its one seeder takes SSL connections
// alone. The fetch's connections are not the run's, an SSL torrent's
// connections being SSL; the peers the link named are saved at the add and
// the run dials them, the seeder over SSL, and completes. Its tracker names
// only the metadata peer, and hears `completed` once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ssl_magnet_completes_from_the_peers_saved_at_its_add() {
    use base64::Engine;

    // One certificate is the torrent's CA and each end's own, issued to the
    // torrent's name.
    let certificate = weaver_tunnel::test_support::tls::loopback_certificate();
    let key_pem = format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        base64::engine::general_purpose::STANDARD.encode(&certificate.key_pkcs8_der)
    );
    let identity = || {
        weaver_torrent::SslIdentity::from_pem(certificate.cert_pem.as_bytes(), key_pem.as_bytes())
            .unwrap()
    };

    let data: Vec<u8> = (0..65_536u32).map(|at| (at % 251) as u8).collect();
    let files = [("localhost/a.bin", data.as_slice())];
    let mut torrent = metainfo("localhost", &files, 16_384, false);
    // `ssl-cert` sorts last in the info dict, which ends one byte before
    // the metainfo does.
    let pem = certificate.cert_pem.as_bytes();
    let at = torrent.len() - 2;
    let ssl_cert = [format!("8:ssl-cert{}:", pem.len()).as_bytes(), pem].concat();
    torrent.splice(at..at, ssl_cert);
    let info = torrent[b"d4:info".len()..torrent.len() - 1].to_vec();
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder_under(seeds.path(), &torrent, &files, Some(identity())).await;
    let ssl_seeder = seeding.ssl_listen_addr().unwrap();
    let scene = staged(&torrent, seeding, seeds).await;
    let hash = parse(&torrent).unwrap().hashes.v1.unwrap();
    let source = metadata_peer(info, hash.0).await;

    let service = &scene.rig.service;
    // Its connections are plain BitTorrent, as the metadata peer speaks.
    let mut settings = service.settings();
    settings.torrent.encryption = TorrentEncryption::Disabled;
    service.set_settings(settings).await;
    service.inner.sessions.settled().await;
    // The tracker's rule holds the certificate the torrent's connections
    // are made under.
    scene
        .rig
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
                client: None,
                torrent_route: false,
                dht: None,
                webrtc: None,
                pex: None,
                lsd: None,
                encryption: None,
                upload_cap: Default::default(),
                forced: false,
                ssl: Some(TrackerCertificate {
                    certificate_pem: certificate.cert_pem.clone(),
                    private_key_pem: key_pem.clone(),
                }),
            },
            EPOCH_MS,
        )
        .unwrap();
    service.reload_tracker_rules().await.unwrap();

    let std::net::SocketAddr::V4(named) = source else {
        panic!("the metadata peer listens on IPv4 loopback");
    };
    let (url, mut hearing) = hearing_tracker(named).await;
    let encoded = url.replace(':', "%3A").replace('/', "%2F");
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr={encoded}&x.pe={source}&x.pe={ssl_seeder}",
        hash.as_string()
    );
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(magnet))
        })
        .await
        .unwrap();
    tracked(service, job_id, &url).await;
    service.resume(job_id).await.unwrap();
    completes(service, job_id).await;
    let saved = scene.rig.db.torrent_peers(job_id).unwrap().peers;
    assert!(saved.contains(&ssl_seeder), "{saved:?}");
    assert!(joined(service, job_id).await.is_ssl());
    heard_event_named(&mut hearing, Told::Completed).await;
    assert_eq!(events(&hearing), [Told::Started, Told::Completed]);
    service.stop().await;
    scene.seeding.stop().await;
}

// A magnet only its `x.pe` peer names, its service stopped once its
// metainfo is stored and before its run exists: the restart reads the
// metainfo and the saved peer back, and the run dials it and completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_named_by_its_x_pe_peer_alone_completes_after_a_restart_before_its_run_exists() {
    let scene = scene().await;
    let seeder = std::net::SocketAddr::V4(scene.peer);
    let magnet = format!("magnet:?xt=urn:btih:{}&x.pe={}", scene.hash, scene.peer);
    let (job_id, gate) = scene.add_at_gate(magnet, None).await;
    adding(&scene.rig.service, job_id).await;
    let stopping = tokio::spawn({
        let service = scene.rig.service.clone();
        async move { service.stop().await }
    });
    drop(gate);
    stopping.await.unwrap();
    assert_eq!(scene.rig.db.torrent_peers(job_id).unwrap().peers, [seeder]);

    let again = service_on(
        &scene.rig.db,
        scene.rig.dir.path(),
        &scene.rig.routes,
        disk_env(&scene.capacity),
        set_clock(),
    );
    again.publish_to(scene.queue.clone());
    without_discovery(&again).await;
    reopen(&again).await;
    completes(&again, job_id).await;
    again.stop().await;
    scene.seeding.stop().await;
}

// Web seeds a magnet holds before its metadata. They sit on loopback, so
// no run asks them: a seed is asked at a public address only.
const SEED_ONE: &str = "http://127.0.0.1:9/one";
const SEED_TWO: &str = "http://127.0.0.1:9/two";
const SEED_THREE: &str = "http://127.0.0.1:9/three";

// The magnet of `scene`'s torrent, naming its seeder and `more` after it.
fn seeded_magnet(scene: &Scene, more: &str) -> String {
    format!(
        "magnet:?xt=urn:btih:{}&x.pe={}{more}",
        scene.hash, scene.peer
    )
}

// The web seeds of `job_id` as the service lists them.
async fn web_seeds_listed(service: &TorrentService, job_id: JobId) -> Vec<String> {
    service
        .web_seeds_of(&[job_id])
        .await
        .remove(&job_id)
        .unwrap()
}

// The URLs of the stored metainfo's `url-list`.
fn stored_url_list(db: &Database, job_id: JobId) -> Vec<String> {
    let metainfo = db.get_torrent(job_id).unwrap().unwrap().metainfo.unwrap();
    weaver_server_torrent_store::torrents::metainfo::url_list(&metainfo)
        .unwrap()
        .0
        .into_iter()
        .map(|url| String::from_utf8(url.to_vec()).unwrap())
        .collect()
}

// The URLs of the pending rows of `job_id`, in their order, with who named
// each.
fn pending_rows(db: &Database, job_id: JobId) -> Vec<(String, weaver_torrent::NamedBy)> {
    db.torrent_pending_web_seeds(job_id)
        .unwrap()
        .into_iter()
        .map(|seed| (seed.url, seed.named_by))
        .collect()
}

// The web seeds `job_id`'s run was built with, with who named each.
async fn run_seeds(
    service: &TorrentService,
    job_id: JobId,
) -> Vec<(String, weaver_torrent::NamedBy)> {
    handle_of(service, job_id)
        .await
        .web_seeds()
        .into_iter()
        .map(|seed| (seed.url, seed.named_by))
        .collect()
}

// A magnet added paused keeps its link's web seed until its metadata: the
// fetch its resume begins writes the seed into the stored metainfo, the
// run has it, and no pending row is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_added_paused_keeps_its_links_web_seed_into_its_metainfo() {
    use weaver_torrent::NamedBy;
    let scene = scene().await;
    let service = &scene.rig.service;
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(seeded_magnet(
                &scene,
                &format!("&ws={SEED_ONE}"),
            )))
        })
        .await
        .unwrap();
    assert_eq!(
        pending_rows(&scene.rig.db, job_id),
        [(SEED_ONE.to_owned(), NamedBy::Torrent)]
    );
    assert_eq!(web_seeds_listed(service, job_id).await, [SEED_ONE]);
    service.resume(job_id).await.unwrap();
    completes(service, job_id).await;
    assert_eq!(stored_url_list(&scene.rig.db, job_id), [SEED_ONE]);
    assert!(pending_rows(&scene.rig.db, job_id).is_empty());
    assert_eq!(
        run_seeds(service, job_id).await,
        [(SEED_ONE.to_owned(), NamedBy::Torrent)]
    );
    assert_eq!(web_seeds_listed(service, job_id).await, [SEED_ONE]);
    service.stop().await;
    scene.seeding.stop().await;
}

// The same, its service restarted between the add and the metadata: the
// restart reads the seed back, lists it, and the fetch after it writes it
// into the stored metainfo.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnets_web_seed_is_kept_across_a_restart_before_its_metadata() {
    let scene = scene().await;
    let job_id = scene
        .rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(seeded_magnet(
                &scene,
                &format!("&ws={SEED_ONE}"),
            )))
        })
        .await
        .unwrap();
    scene.rig.service.stop().await;

    let again = service_on(
        &scene.rig.db,
        scene.rig.dir.path(),
        &scene.rig.routes,
        disk_env(&scene.capacity),
        set_clock(),
    );
    again.publish_to(scene.queue.clone());
    without_discovery(&again).await;
    reopen(&again).await;
    assert_eq!(web_seeds_listed(&again, job_id).await, [SEED_ONE]);
    again.resume(job_id).await.unwrap();
    completes(&again, job_id).await;
    assert_eq!(stored_url_list(&scene.rig.db, job_id), [SEED_ONE]);
    assert!(pending_rows(&scene.rig.db, job_id).is_empty());
    again.stop().await;
    scene.seeding.stop().await;
}

// The operator's web seeds before a magnet's metadata are listed at once,
// edited and removed as after it, refused past their bounds with nothing
// written, and in the stored metainfo and the run once the metadata is in,
// named by the operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operators_web_seeds_before_a_magnets_metadata_reach_its_metainfo() {
    use weaver_torrent::NamedBy;
    let scene = scene().await;
    let service = &scene.rig.service;
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(seeded_magnet(
                &scene,
                &format!("&ws={SEED_ONE}"),
            )))
        })
        .await
        .unwrap();

    service
        .add_web_seeds(job_id, values(&[SEED_TWO, SEED_ONE]))
        .await
        .unwrap();
    assert_eq!(
        web_seeds_listed(service, job_id).await,
        [SEED_ONE, SEED_TWO]
    );
    // Its link's own seed is the operator's now that they add it, and
    // stays theirs when a tracker's copy names it again.
    let theirs = [
        (SEED_ONE.to_owned(), NamedBy::Operator),
        (SEED_TWO.to_owned(), NamedBy::Operator),
    ];
    assert_eq!(pending_rows(&scene.rig.db, job_id), theirs);
    service
        .add_torrent_named_web_seeds(job_id, values(&[SEED_ONE]))
        .await
        .unwrap();
    assert_eq!(pending_rows(&scene.rig.db, job_id), theirs);
    // A duplicate add changes nothing.
    service
        .add_web_seeds(job_id, values(&[SEED_TWO]))
        .await
        .unwrap();
    assert_eq!(
        web_seeds_listed(service, job_id).await,
        [SEED_ONE, SEED_TWO]
    );
    service
        .edit_web_seed(job_id, SEED_TWO.to_owned(), SEED_THREE.to_owned())
        .await
        .unwrap();
    assert_eq!(
        web_seeds_listed(service, job_id).await,
        [SEED_ONE, SEED_THREE]
    );
    assert!(matches!(
        service
            .edit_web_seed(job_id, SEED_TWO.to_owned(), SEED_ONE.to_owned())
            .await,
        Err(ActionError::Conflict(_))
    ));
    service
        .remove_web_seeds(job_id, values(&[SEED_ONE]))
        .await
        .unwrap();
    assert_eq!(web_seeds_listed(service, job_id).await, [SEED_THREE]);

    // Past either bound the add is refused whole, and nothing is written.
    let long = format!("http://127.0.0.1:9/{}", "a".repeat(8_192));
    let refused = service
        .add_web_seeds(job_id, vec![SEED_TWO.to_owned(), long])
        .await;
    assert!(
        matches!(&refused, Err(ActionError::Invalid(why)) if why.to_string().contains("8192")),
        "{refused:?}"
    );
    let many: Vec<String> = (0..100)
        .map(|n| format!("http://127.0.0.1:9/{n}"))
        .collect();
    let refused = service.add_web_seeds(job_id, many).await;
    assert!(
        matches!(&refused, Err(ActionError::Invalid(why)) if why.to_string().contains("100")),
        "{refused:?}"
    );
    assert_eq!(web_seeds_listed(service, job_id).await, [SEED_THREE]);
    assert_eq!(
        pending_rows(&scene.rig.db, job_id),
        [(SEED_THREE.to_owned(), NamedBy::Operator)]
    );

    service.resume(job_id).await.unwrap();
    completes(service, job_id).await;
    assert_eq!(stored_url_list(&scene.rig.db, job_id), [SEED_THREE]);
    assert!(pending_rows(&scene.rig.db, job_id).is_empty());
    assert_eq!(
        run_seeds(service, job_id).await,
        [(SEED_THREE.to_owned(), NamedBy::Operator)]
    );
    service.stop().await;
    scene.seeding.stop().await;
}

// A magnet removed before its metadata leaves no pending web seed row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_magnet_removed_before_its_metadata_leaves_no_pending_web_seed() {
    let scene = scene().await;
    let service = &scene.rig.service;
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(seeded_magnet(
                &scene,
                &format!("&ws={SEED_ONE}"),
            )))
        })
        .await
        .unwrap();
    service
        .add_web_seeds(job_id, values(&[SEED_TWO]))
        .await
        .unwrap();
    assert_eq!(pending_rows(&scene.rig.db, job_id).len(), 2);
    let mut retired = service.retired();
    let before = *retired.borrow_and_update();
    service.remove(job_id, true).await.unwrap();
    // Its job reached history: its row is gone.
    retired.wait_for(|retired| *retired > before).await.unwrap();
    assert!(service.torrent(job_id).await.is_none());
    assert!(scene.rig.db.get_torrent(job_id).unwrap().is_none());
    assert!(pending_rows(&scene.rig.db, job_id).is_empty());
    service.stop().await;
    scene.seeding.stop().await;
}

// The operator's web seed added before a magnet's metadata stays theirs:
// its run asks it on loopback once the metadata is in, and again after a
// restart, which reads it back from its row. The metadata comes from a peer
// with no piece, so the double hears the run, not a peer's race.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operators_web_seed_before_a_magnets_metadata_is_asked_after_it_and_a_restart() {
    use weaver_torrent::NamedBy;
    let data: Vec<u8> = (0..65_536u32).map(|at| (at % 251) as u8).collect();
    let torrent = metainfo("set", &[("set/a.bin", data.as_slice())], 16_384, false);
    let info = torrent[b"d4:info".len()..torrent.len() - 1].to_vec();
    let hash = parse(&torrent).unwrap().hashes.v1.unwrap();
    let source = metadata_peer(info, hash.0).await;
    let mut double = super::web_seeds::seed_double(Vec::new()).await;
    let seed = format!("http://{}/m", double.addr);

    let scene = scene().await;
    let service = &scene.rig.service;
    let mut settings = service.settings();
    settings.torrent.encryption = TorrentEncryption::Disabled;
    service.set_settings(settings).await;
    service.inner.sessions.settled().await;
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!(
                "magnet:?xt=urn:btih:{}&x.pe={source}",
                hash.as_string()
            )))
        })
        .await
        .unwrap();
    service
        .add_web_seeds(job_id, vec![seed.clone()])
        .await
        .unwrap();
    service.resume(job_id).await.unwrap();
    assert!(double.paths.recv().await.unwrap().starts_with("/m"));
    assert_eq!(
        stored_url_list(&scene.rig.db, job_id),
        std::slice::from_ref(&seed)
    );
    assert_eq!(
        scene.rig.db.torrent_operator_web_seed_rows(job_id).unwrap(),
        1
    );
    assert_eq!(
        run_seeds(service, job_id).await,
        [(seed.clone(), NamedBy::Operator)]
    );
    service.stop().await;

    let again = service_on(
        &scene.rig.db,
        scene.rig.dir.path(),
        &scene.rig.routes,
        disk_env(&scene.capacity),
        set_clock(),
    );
    again.publish_to(scene.queue.clone());
    without_discovery(&again).await;
    reopen(&again).await;
    assert!(double.paths.recv().await.unwrap().starts_with("/m"));
    assert_eq!(run_seeds(&again, job_id).await, [(seed, NamedBy::Operator)]);
    again.stop().await;
    scene.seeding.stop().await;
}
