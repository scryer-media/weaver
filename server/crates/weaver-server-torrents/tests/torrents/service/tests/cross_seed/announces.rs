// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the trackers of a cross-seed that holds every byte hear of it, read
// from their side: when it pauses, moves to another route, loses its route,
// restarts and leaves, and when the torrent it is of leaves. One that lacks
// files and waits says nothing until it is resumed.

use weaver_server_torrents::torrents::service::cross_seed::CrossSeedStart;

use super::partial::{lacking, with_one_more};
use super::reader::Reader;
use super::*;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::handler_fixture::ToldEvents;
use crate::post_processing::model::QueueEvent;
use crate::settings::model::TorrentEncryption;
use crate::settings::repository::SettingsRepositoryQueries;

const WHOLE: u64 = 100_000;

// What an announce says: its event, then uploaded, downloaded and left.
type Said = (Told, u64, u64, u64);

fn told(request: &str) -> Said {
    let count = |name| said(request, name).unwrap().parse().unwrap();
    (
        event(request),
        count("uploaded"),
        count("downloaded"),
        count("left"),
    )
}

fn as_seed(event: Told, uploaded: u64) -> Said {
    (event, uploaded, 0, 0)
}

// Who an announce is from: its peer id, key and torrent.
fn from(request: &str) -> [String; 3] {
    ["peer_id", "key", "info_hash"].map(|name| said(request, name).unwrap().to_owned())
}

// A tracker's answer that names `peer`.
fn naming(peer: &Session) -> Vec<u8> {
    let std::net::SocketAddr::V4(at) = peer.listen_addr().unwrap() else {
        panic!("the peer listens on IPv4 loopback");
    };
    let mut body = b"d8:intervali1800e5:peers6:".to_vec();
    body.extend_from_slice(&at.ip().octets());
    body.extend_from_slice(&at.port().to_be_bytes());
    body.push(b'e');
    body
}

// A tracker that answers every announce with `body` once it is kept.
async fn tracker_answering(body: Vec<u8>) -> (String, watch::Receiver<Vec<String>>) {
    tracker_told(Arc::new(std::sync::Mutex::new(body))).await
}

// The same, with what `body` holds as each announce is answered.
async fn tracker_told(
    body: Arc<std::sync::Mutex<Vec<u8>>>,
) -> (String, watch::Receiver<Vec<String>>) {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (tell, heard) = watch::channel(Vec::new());
    tokio::spawn(async move {
        loop {
            let (mut stream, request) = heard_request(&listener).await;
            tell.send_modify(|heard| heard.push(request));
            let body = body.lock().unwrap().clone();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(&[head.as_bytes(), &body].concat())
                .await
                .unwrap();
        }
    });
    (url, heard)
}

// A cross-seed that has sent its tracker's one peer every byte.
struct Announced {
    held: Held,
    job_id: JobId,
    // What its tracker hears, the `started` it began with first.
    heard: watch::Receiver<Vec<String>>,
    started: String,
    // Payload bytes sent since that `started`.
    sent: u64,
    peer: Arc<Session>,
    _peer_dir: tempfile::TempDir,
}

impl Announced {
    async fn new(private: bool) -> Self {
        Self::beside(private, HARD_LINKS, None).await
    }

    // The same, its files placed by `links`.
    async fn placed(links: Mount) -> Self {
        Self::beside(false, links, None).await
    }

    // The same, `other` a tracker of an earlier tier than its own.
    async fn beside(
        private: bool,
        links: Mount,
        other: Option<(&str, &mut watch::Receiver<Vec<String>>)>,
    ) -> Self {
        Self::over(Held::new().await, private, links, other).await
    }

    // The same, over the torrent `held` has.
    async fn over(
        held: Held,
        private: bool,
        links: Mount,
        other: Option<(&str, &mut watch::Receiver<Vec<String>>)>,
    ) -> Self {
        let service = &held.rig.service;
        let [a, b] = content();
        let peer_dir = tempfile::tempdir().unwrap();
        // The tracker's address is no part of what a peer is asked for.
        let same = renamed(&a, &b, private, None);
        let (peer, fetched) = sharing(peer_dir.path(), &same, &[]).await;
        let (url, mut heard) = tracker_answering(naming(&peer)).await;

        let candidate = renamed(&a, &b, private, Some(&url));
        let added = service
            .cross_seed_by(candidate, Mode::default(), Arc::new(links))
            .await
            .unwrap();
        assert_eq!(added.link == LinkKind::InPlace, links == NO_LINKS);
        let job_id = added.job_id;
        if let Some((other, others)) = other {
            let tier = vec![vec![other.to_owned()]];
            service.add_trackers(job_id, tier).await.unwrap();
            heard_past(others, 0).await;
        }
        tracked(service, job_id, &url).await;
        let started = heard_past(&mut heard, 0).await;
        fetched.wait_until_completed().await.unwrap();
        announces_answered(service, job_id).await;
        // The peer may have the last block before its sender counts it.
        let handle = handle_of(service, job_id).await;
        while handle.totals().uploaded_bytes < WHOLE {
            tokio::task::yield_now().await;
        }
        let sent = handle.totals().uploaded_bytes;
        assert_eq!(events(&heard), [Told::Started]);
        assert_eq!(told(&started), as_seed(Told::Started, 0), "{started}");
        Self {
            job_id,
            heard,
            started,
            sent,
            peer,
            _peer_dir: peer_dir,
            held,
        }
    }

    fn service(&self) -> &TorrentService {
        &self.held.rig.service
    }

    // The announce its tracker hears after the first `count`.
    async fn after(&mut self, count: usize) -> String {
        heard_past(&mut self.heard, count).await
    }

    // The service stopped, which waits for every `stopped` owed: the events
    // the cross-seed's tracker heard in all, and the last announce of them.
    async fn stop(self) -> (Vec<Told>, String) {
        self.held.rig.service.stop().await;
        self.peer.stop().await;
        self.held.assert_held_whole();
        let last = self.heard.borrow().last().unwrap().clone();
        (events(&self.heard), last)
    }
}

// A pause is told to the tracker that accepted `started`, with what this run
// sent, and not to the one that refused it. The next run is a start of its
// own: `started` with nothing sent, and no `completed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_paused_and_resumed() {
    paused_and_resumed(HARD_LINKS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_in_place_paused_and_resumed() {
    paused_and_resumed(NO_LINKS).await;
}

async fn paused_and_resumed(links: Mount) {
    let refusal = b"d14:failure reason2:noe".to_vec();
    let (refusing, mut refused) = tracker_answering(refusal).await;
    let mut seed = Announced::beside(false, links, Some((&refusing, &mut refused))).await;
    seed.service().pause(seed.job_id).await.unwrap();
    let stopped = seed.after(1).await;
    assert_eq!(
        told(&stopped),
        as_seed(Told::Stopped, seed.sent),
        "{stopped}"
    );
    assert_eq!(from(&stopped), from(&seed.started));

    seed.service().resume(seed.job_id).await.unwrap();
    let again = seed.after(2).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    assert_eq!(from(&again), from(&seed.started));
    announces_answered(seed.service(), seed.job_id).await;
    let (events_heard, last) = seed.stop().await;
    assert_eq!(
        events_heard,
        [Told::Started, Told::Stopped, Told::Started, Told::Stopped]
    );
    assert_eq!(told(&last), as_seed(Told::Stopped, 0), "{last}");
    assert!(
        events(&refused).iter().all(|event| *event == Told::Started),
        "{refused:?}"
    );
}

// What stops a seed that has met what was asked of it.
#[derive(Clone, Copy)]
enum StoppedBy {
    Goal,
    Call,
}

// A seed its goal stops tells the tracker that accepted `started` that it
// stopped, with what this run sent, and not the one that refused it. The
// next run is a start of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_its_goal_stopped() {
    stopped_and_resumed(StoppedBy::Goal).await;
}

// Asked to stop seeding, it tells its trackers what a goal's stop tells.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_asked_to_stop_seeding() {
    stopped_and_resumed(StoppedBy::Call).await;
}

async fn stopped_and_resumed(by: StoppedBy) {
    let refusal = b"d14:failure reason2:noe".to_vec();
    let (refusing, mut refused) = tracker_answering(refusal).await;
    let mut seed = Announced::beside(false, HARD_LINKS, Some((&refusing, &mut refused))).await;
    let goal = |ratio| {
        Some(SeedingPolicy {
            seed_time_counting: Default::default(),
            ratio_goal: ratio,
            seed_time_goal_minutes: Leaf::Off,
            inactive_goal_minutes: Leaf::Off,
            mode: Leaf::Set(SeedingGoalMode::Any),
            action: Leaf::Set(SeedingAction::Stop),
        })
    };
    match by {
        StoppedBy::Goal => {
            let service = seed.service();
            service
                .set_policy_override(seed.job_id, goal(Leaf::Set(0.0)))
                .await
                .unwrap();
            service.tick().await;
            // Let on again by the resume below.
            service
                .set_policy_override(seed.job_id, goal(Leaf::Off))
                .await
                .unwrap();
        }
        StoppedBy::Call => {
            let outcome = seed.service().stop_seeding(&[seed.job_id]).await;
            assert_eq!(outcome[&seed.job_id], Ok(()));
        }
    }
    let row = seed.held.rig.db.get_torrent(seed.job_id).unwrap().unwrap();
    assert_eq!(row.kept, KeptIntent::Intent(TorrentIntent::Stopped));
    let stopped = seed.after(1).await;
    assert_eq!(
        told(&stopped),
        as_seed(Told::Stopped, seed.sent),
        "{stopped}"
    );
    assert_eq!(from(&stopped), from(&seed.started));

    seed.service().resume(seed.job_id).await.unwrap();
    let again = seed.after(2).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    announces_answered(seed.service(), seed.job_id).await;
    let (events_heard, last) = seed.stop().await;
    assert_eq!(
        events_heard,
        [Told::Started, Told::Stopped, Told::Started, Told::Stopped]
    );
    assert_eq!(told(&last), as_seed(Told::Stopped, 0), "{last}");
    assert!(
        events(&refused).iter().all(|event| *event == Told::Started),
        "{refused:?}"
    );
}

// A move to another route is no start: no `stopped`, no second `started`,
// the counters go on under the same peer id and key, and the tracker is asked
// no sooner than it would have been.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_moved_to_another_route() {
    let mut seed = Announced::new(false).await;
    let before = session_of(seed.service(), seed.job_id).await;
    let routes = &seed.held.rig.routes;
    routes.route(TorrentScope::Category(1), 2);
    seed.service().follow_routes().await;
    let now = session_of(seed.service(), seed.job_id).await;
    assert!(!Arc::ptr_eq(&now, &before));
    assert_eq!(events(&seed.heard), [Told::Started]);

    seed.service().reannounce(seed.job_id).await.unwrap();
    let next = seed.after(1).await;
    assert_eq!(told(&next), as_seed(Told::Regular, seed.sent), "{next}");
    assert_eq!(from(&next), from(&seed.started));
    announces_answered(seed.service(), seed.job_id).await;
    let (started, sent) = (seed.started.clone(), seed.sent);
    let (events_heard, last) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Regular, Told::Stopped]);
    assert_eq!(told(&last), as_seed(Told::Stopped, sent), "{last}");
    assert_eq!(from(&last), from(&started));
}

// The route down, the torrent out of its session, and its trackers told
// nothing of it.
async fn route_down(rig: &Rig, job_id: JobId) {
    let before = session_of(&rig.service, job_id).await;
    rig.routes.set_down(Some("tunnel gone"));
    rig.service.follow_routes().await;
    // The session has ended once it cancels, past any `stopped` of its own.
    before.cancellation_token().cancelled().await;
}

async fn route_up(rig: &Rig) {
    rig.routes.set_down(None);
    rig.service.follow_routes().await;
}

// A route that goes down carries no `stopped`, and its return is no start:
// the cross-seed announces on, its counters, peer id and key as they were,
// and its tracker is asked no sooner than it would have been.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_whose_route_went_down() {
    let mut seed = Announced::new(false).await;
    route_down(&seed.held.rig, seed.job_id).await;
    assert_eq!(events(&seed.heard), [Told::Started]);

    route_up(&seed.held.rig).await;
    assert_eq!(events(&seed.heard), [Told::Started]);
    seed.service().reannounce(seed.job_id).await.unwrap();
    let next = seed.after(1).await;
    assert_eq!(told(&next), as_seed(Told::Regular, seed.sent), "{next}");
    assert_eq!(from(&next), from(&seed.started));
    announces_answered(seed.service(), seed.job_id).await;
    let (started, sent) = (seed.started.clone(), seed.sent);
    let (events_heard, last) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Regular, Told::Stopped]);
    assert_eq!(told(&last), as_seed(Told::Stopped, sent), "{last}");
    assert_eq!(from(&last), from(&started));
}

// A pause made while the route is down is a pause: the run after it is a
// start, its counters from zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_paused_while_its_route_was_down() {
    let mut seed = Announced::new(false).await;
    route_down(&seed.held.rig, seed.job_id).await;
    seed.service().pause(seed.job_id).await.unwrap();
    seed.service().resume(seed.job_id).await.unwrap();

    route_up(&seed.held.rig).await;
    let again = seed.after(1).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    assert_eq!(from(&again), from(&seed.started));
    announces_answered(seed.service(), seed.job_id).await;
    let (events_heard, _) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Started, Told::Stopped]);
}

// A pause that lands as the route goes down, the torrent out of its session
// and that session yet to let it go, is a pause too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_paused_as_its_route_went_down() {
    let mut seed = Announced::new(false).await;
    let service = seed.service().clone();
    let (taken, was_taken) = tokio::sync::oneshot::channel();
    let (let_go, go) = tokio::sync::oneshot::channel();
    service.inner.holds.let_go.set(taken, go);
    let before = session_of(&service, seed.job_id).await;
    seed.held.rig.routes.set_down(Some("tunnel gone"));
    let pass = tokio::spawn({
        let service = service.clone();
        async move { service.follow_routes().await }
    });
    was_taken.await.unwrap();
    service.pause(seed.job_id).await.unwrap();
    let_go.send(()).unwrap();
    pass.await.unwrap();
    before.cancellation_token().cancelled().await;
    let heard = seed.heard.borrow().len();

    service.resume(seed.job_id).await.unwrap();
    route_up(&seed.held.rig).await;
    let again = seed.after(heard).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    assert_eq!(from(&again), from(&seed.started));
    announces_answered(&service, seed.job_id).await;
    seed.stop().await;
}

// A seeding goal met while the route is down stops the torrent as a pause
// does: resumed once the route is back, it starts, its counters from zero.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_whose_goal_was_met_while_its_route_was_down() {
    let mut seed = Announced::new(false).await;
    let service = seed.service().clone();
    route_down(&seed.held.rig, seed.job_id).await;
    let goal = super::super::pass::done_then(SeedingAction::Stop);
    service
        .set_policy_override(seed.job_id, goal)
        .await
        .unwrap();
    service.tick().await;
    let view = service.torrent(seed.job_id).await.unwrap();
    assert_eq!(view.state, TorrentState::Stopped);

    service
        .set_policy_override(seed.job_id, None)
        .await
        .unwrap();
    service.resume(seed.job_id).await.unwrap();
    route_up(&seed.held.rig).await;
    let again = seed.after(1).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    announces_answered(&service, seed.job_id).await;
    let (events_heard, _) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Started, Told::Stopped]);
}

// So does a wind-down: torrents turned on again and the route back, it
// starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_wound_down_while_its_route_was_down() {
    use crate::torrents::service::settings::WindDown;

    let mut seed = Announced::new(false).await;
    let service = seed.service().clone();
    route_down(&seed.held.rig, seed.job_id).await;
    let mut wind_downs = service.wind_downs();
    service
        .wind_down_when_off(Some(WindDown::FinishDownloads))
        .await;
    let mut settings = service.settings();
    settings.torrent.enabled = false;
    service.set_settings(settings).await;
    service.tick().await;
    service.restored().await;
    wind_downs
        .wait_for(|wind_down| wind_down.is_none())
        .await
        .unwrap();

    seed.held.rig.routes.set_down(None);
    let mut settings = service.settings();
    settings.torrent.enabled = true;
    service.set_settings(settings).await;
    service.restored().await;
    let again = seed.after(1).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    announces_answered(&service, seed.job_id).await;
    let (events_heard, _) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Started, Told::Stopped]);
}

// Another client is another peer to a tracker: one chosen while the route
// is down starts anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_under_another_client_once_its_route_is_back() {
    let mut seed = Announced::new(false).await;
    route_down(&seed.held.rig, seed.job_id).await;
    seed.held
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
    seed.service().reload_tracker_rules().await.unwrap();

    route_up(&seed.held.rig).await;
    let again = seed.after(1).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    assert_ne!(from(&again)[0], from(&seed.started)[0]);
    announces_answered(seed.service(), seed.job_id).await;
    let (events_heard, _) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Started, Told::Stopped]);
}

// A torrent that downloads when its route goes down goes on when it is
// back: the tracker that answered `started` hears no second one, what came
// before and after the outage is told once, and its one `completed` is sent.
// The tracker that refused `started` is still asked to take it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_torrent_whose_route_went_down_while_it_downloaded() {
    let (a, b) = (bytes(2 * PIECE as u32, 3), bytes(3 * PIECE as u32, 5));
    let whole = (a.len() + b.len()) as u64;
    let set = metainfo("set", &[("a.bin", &a), ("b.bin", &b)], PIECE, false);
    let first_dir = tempfile::tempdir().unwrap();
    let (first, _) = sharing(first_dir.path(), &set, &[("a.bin", &a)]).await;
    let second_dir = tempfile::tempdir().unwrap();
    let files: [(&str, &[u8]); 2] = [("a.bin", &a), ("b.bin", &b)];
    let (second, _) = sharing(second_dir.path(), &set, &files).await;

    let answer = Arc::new(std::sync::Mutex::new(naming(&first)));
    let (url, mut heard) = tracker_told(Arc::clone(&answer)).await;
    let (refusing, mut refused) = tracker_answering(b"d14:failure reason2:noe".to_vec()).await;
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    let service = &rig.service;
    service.open().await.unwrap();
    let job_id = service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(set))
        })
        .await
        .unwrap();
    for url in [&refusing, &url] {
        let tier = vec![vec![url.clone()]];
        service.add_trackers(job_id, tier).await.unwrap();
    }
    service.resume(job_id).await.unwrap();
    let started = heard_past(&mut heard, 0).await;
    assert_eq!(told(&started), (Told::Started, 0, 0, whole));
    announces_answered(service, job_id).await;
    let handle = handle_of(service, job_id).await;
    while handle.stats().progress_bytes < a.len() as u64 {
        tokio::task::yield_now().await;
    }
    route_down(&rig, job_id).await;
    first.stop().await;
    let refused_before = refused.borrow().len();

    *answer.lock().unwrap() = naming(&second);
    route_up(&rig).await;
    // Neither tracker is asked before it would have been.
    assert_eq!(events(&heard), [Told::Started]);
    assert_eq!(refused.borrow().len(), refused_before);
    service.reannounce(job_id).await.unwrap();
    let next = heard_past(&mut heard, 1).await;
    let (had, lacks) = (a.len() as u64, b.len() as u64);
    assert_eq!(told(&next), (Told::Regular, 0, had, lacks), "{next}");
    assert_eq!(from(&next), from(&started));
    let done = heard_past(&mut heard, 2).await;
    assert_eq!(told(&done), (Told::Completed, 0, whole, 0), "{done}");
    announces_answered(service, job_id).await;
    heard_past(&mut refused, refused_before).await;
    service.stop().await;
    second.stop().await;
    assert_eq!(
        events(&heard),
        [Told::Started, Told::Regular, Told::Completed, Told::Stopped]
    );
    let last = heard.borrow().last().unwrap().clone();
    assert_eq!(told(&last), (Told::Stopped, 0, whole, 0), "{last}");
    assert!(
        events(&refused).iter().all(|event| *event == Told::Started),
        "{refused:?}"
    );
}

// What a torrent moves between its ledger's last reading and its leaving
// its session as its route goes down is in its kept totals before the pass
// ends: the outage may outlast the process.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_a_route_goes_down_are_kept_through_the_outage() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let service = seed.service().clone();
    let (db, job_id) = (seed.held.rig.db.clone(), seed.job_id);
    let [a, b] = content();
    let hash = hash_of(&renamed(&a, &b, false, None));
    let addr = session_of(&service, job_id).await.listen_addr().unwrap();
    // One address, one connection: the peer it seeded to leaves first.
    seed.peer.stop().await;
    let mut peer = Reader::of(addr, hash).await;

    let (taken, was_taken) = tokio::sync::oneshot::channel();
    let (let_go, go) = tokio::sync::oneshot::channel();
    service.inner.holds.let_go.set(taken, go);
    seed.held.rig.routes.set_down(Some("tunnel gone"));
    let pass = tokio::spawn({
        let service = service.clone();
        async move { service.follow_routes().await }
    });
    was_taken.await.unwrap();
    assert_eq!(peer.piece(0, PIECE).await.unwrap().len(), PIECE);
    let_go.send(()).unwrap();
    pass.await.unwrap();

    let kept = db.get_torrent_counters(job_id).unwrap().unwrap();
    assert_eq!(kept.uploaded_bytes, seed.sent + PIECE as u64);
    seed.stop().await;
}

// Has a peer take a piece of `seed` after the last reading `act` takes of it
// in its session and before it leaves that one, then lets `act` end: what
// the torrent sent in all.
async fn sending_as_it_leaves<F>(
    seed: &Announced,
    act: impl FnOnce(TorrentService, JobId) -> F,
) -> u64
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let service = seed.service().clone();
    let [a, b] = content();
    let hash = hash_of(&renamed(&a, &b, false, None));
    let addr = session_of(&service, seed.job_id)
        .await
        .listen_addr()
        .unwrap();
    // One address, one connection: the peer it seeded to leaves first.
    seed.peer.stop().await;
    let mut peer = Reader::of(addr, hash).await;

    let (taken, was_taken) = tokio::sync::oneshot::channel();
    let (let_go, go) = tokio::sync::oneshot::channel();
    service.inner.holds.let_go.set(taken, go);
    let acting = tokio::spawn(act(service, seed.job_id));
    was_taken.await.unwrap();
    assert_eq!(peer.piece(0, PIECE).await.unwrap().len(), PIECE);
    let_go.send(()).unwrap();
    acting.await.unwrap();
    seed.sent + PIECE as u64
}

fn kept_uploaded(seed: &Announced) -> u64 {
    let kept = seed.held.rig.db.get_torrent_counters(seed.job_id);
    kept.unwrap().unwrap().uploaded_bytes
}

// The same of a torrent that leaves its session as torrents are turned off.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_torrents_are_turned_off_are_kept() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let sent = sending_as_it_leaves(&seed, |service, _| async move { service.run(false).await });
    let sent = sent.await;
    assert_eq!(kept_uploaded(&seed), sent);
    seed.stop().await;
}

// The same of one that moves to another route scope with its category, which
// goes on from them as it is added anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_a_category_moves_a_torrent_are_kept_and_go_on_with_it() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let before = handle_of(seed.service(), seed.job_id).await;
    let sent = sending_as_it_leaves(&seed, |service, job_id| async move {
        service.set_category(job_id, None).await.unwrap();
    })
    .await;
    assert_eq!(kept_uploaded(&seed), sent);
    seed.service().opened(seed.job_id).await;
    let handle = handle_of(seed.service(), seed.job_id).await;
    assert_eq!(handle.totals().uploaded_bytes, sent);
    assert!(!Arc::ptr_eq(&before, &handle), "it left and was added anew");
    drop((handle, before));
    seed.stop().await;
}

// The same of one whose category changes in a batch of updates.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_a_batch_moves_a_torrent_are_kept_and_go_on_with_it() {
    use crate::jobs::handle::QueueAction;
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let before = handle_of(seed.service(), seed.job_id).await;
    let sent = sending_as_it_leaves(&seed, |service, job_id| async move {
        let update = QueueAction::Update(JobUpdate {
            category: FieldUpdate::Clear,
            ..JobUpdate::default()
        });
        let outcome = service.act_many(vec![(job_id, update)]).await;
        assert!(outcome[&job_id].is_ok());
    })
    .await;
    assert_eq!(kept_uploaded(&seed), sent);
    seed.service().opened(seed.job_id).await;
    let handle = handle_of(seed.service(), seed.job_id).await;
    assert_eq!(handle.totals().uploaded_bytes, sent);
    assert!(!Arc::ptr_eq(&before, &handle), "it left and was added anew");
    drop((handle, before));
    seed.stop().await;
}

// The same of one put on I2P by a tracker edit, whose rule sets other terms
// for its peers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_a_tracker_edit_moves_a_torrent_are_kept() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let rule = TrackerRule {
        transports: Default::default(),
        archive_passwords: Default::default(),
        bound: None,
        id: 0,
        name: "tracker.i2p".into(),
        host_patterns: vec!["tracker.i2p".into()],
        seeding: None,
        never_pause: false,
        unpack: None,
        client: None,
        torrent_route: false,
        dht: None,
        webrtc: None,
        pex: None,
        lsd: None,
        encryption: Some(TorrentEncryption::Require),
        upload_cap: Default::default(),
        forced: false,
        ssl: None,
    };
    let db = &seed.held.rig.db;
    db.insert_tracker_rule(&rule, EPOCH_MS).unwrap();
    seed.service().reload_tracker_rules().await.unwrap();
    let sent = sending_as_it_leaves(&seed, |service, job_id| async move {
        let hidden = "http://tracker.i2p/announce".to_owned();
        let tiers = vec![vec![hidden]];
        service.add_trackers(job_id, tiers).await.unwrap();
    })
    .await;
    assert_eq!(kept_uploaded(&seed), sent);
    seed.service().stop().await;
}

// The same of one the service stops with.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_the_service_stops_are_kept() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let sent = sending_as_it_leaves(&seed, |service, _| async move { service.stop().await }).await;
    assert_eq!(kept_uploaded(&seed), sent);
}

// The same of one removed, whose ledger ends in what the usage of each day
// reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_a_torrent_is_removed_are_in_the_usage_it_leaves() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let sent = sending_as_it_leaves(&seed, |service, job_id| async move {
        service.remove(job_id, false).await.unwrap();
    })
    .await;
    let usage = seed.service().take_usage();
    let left = usage.iter().find(|usage| usage.job_id == seed.job_id);
    assert_eq!(left.unwrap().now.uploaded_bytes, sent);
    seed.service().stop().await;
}

// The waits for last runs `service` began so far, each of one bound.
fn last_waits(service: &TorrentService) -> usize {
    service.inner.holds.seams.last_waits.load(Ordering::SeqCst)
}

// A torrent removed after its route's pass took it out of its session, and
// before that session let it go: the removal waits for it to be let go, and
// what a peer took meanwhile is in the usage the torrent leaves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytes_moved_as_a_torrent_removed_leaves_with_its_route_are_in_the_usage_it_leaves() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let service = seed.service().clone();
    let job_id = seed.job_id;
    let [a, b] = content();
    let hash = hash_of(&renamed(&a, &b, false, None));
    let addr = session_of(&service, job_id).await.listen_addr().unwrap();
    // One address, one connection: the peer it seeded to leaves first.
    seed.peer.stop().await;
    let mut peer = Reader::of(addr, hash).await;

    let (taken, was_taken) = tokio::sync::oneshot::channel();
    let (let_go, go) = tokio::sync::oneshot::channel();
    service.inner.holds.let_go.set(taken, go);
    seed.held.rig.routes.set_down(Some("tunnel gone"));
    let pass = tokio::spawn({
        let service = service.clone();
        async move { service.follow_routes().await }
    });
    was_taken.await.unwrap();
    let waits = last_waits(&service);
    let removing = tokio::spawn({
        let service = service.clone();
        async move { service.remove(job_id, false).await }
    });
    // Out of the live torrents, and at its last reading.
    while last_waits(&service) == waits {
        tokio::task::yield_now().await;
    }
    assert_eq!(peer.piece(0, PIECE).await.unwrap().len(), PIECE);
    let_go.send(()).unwrap();
    pass.await.unwrap();
    removing.await.unwrap().unwrap();

    let usage = service.take_usage();
    let left = usage.iter().find(|usage| usage.job_id == job_id);
    assert_eq!(left.unwrap().now.uploaded_bytes, seed.sent + PIECE as u64);
    service.stop().await;
}

// The ends of the runs of torrents removed together are waited for once, of
// one bound however many they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn torrents_removed_together_share_one_wait_for_their_runs() {
    let seed = Announced::new(false).await;
    let service = seed.service();
    let removals = [(seed.held.source, false), (seed.job_id, false)];
    for (job_id, _) in removals {
        // In a session, whose run ends with the removal.
        handle_of(service, job_id).await;
    }
    let waits = last_waits(service);
    let outcome = service.remove_many(&removals, true).await;
    assert!(outcome.values().all(Result::is_ok), "{outcome:?}");
    assert_eq!(last_waits(service), waits + 1);
    let usage = service.take_usage();
    let left = usage.iter().find(|usage| usage.job_id == seed.job_id);
    assert_eq!(left.unwrap().now.uploaded_bytes, seed.sent);
    service.stop().await;
    seed.peer.stop().await;
}

// SEEDING_STOPPED of a torrent that ends by `act` tells the ratio its last
// reading makes, with what a peer took as it left its session.
async fn told_as_it_ends<F>(act: impl FnOnce(TorrentService, JobId) -> F, reason: &str)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let mut told = ToldEvents::of(&seed.held.rig.db);
    let sent = sending_as_it_leaves(&seed, act).await;
    let stopped = told.next_of(QueueEvent::SeedingStopped).await;
    assert_eq!(stopped.job_id, Some(seed.job_id.0));
    assert_eq!(stopped.facts["reason"], reason);
    let ratio = (sent as f64 / WHOLE as f64 * 1000.0).round() / 1000.0;
    assert_eq!(stopped.facts["ratio"], ratio);
    // Its tracker is told as it was in its session.
    assert!(stopped.facts["tracker"].is_string(), "{:?}", stopped.facts);
    seed.service().stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_seed_is_told_stopped_with_its_last_ratio() {
    told_as_it_ends(
        |service, job_id| async move { service.remove(job_id, false).await.unwrap() },
        "removed",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_seed_is_told_stopped_with_its_last_ratio() {
    told_as_it_ends(
        |service, job_id| async move { service.fail(job_id, "no room".into()).await },
        "failed",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_seed_is_told_stopped_with_its_last_ratio() {
    told_as_it_ends(
        |service, job_id| async move { service.pause(job_id).await.unwrap() },
        "paused",
    )
    .await;
}

// SEEDING_FINISHED of a seed whose goal, met at a tick, does `action` tells
// the ratio its last reading makes, with what a peer took after the goal was
// met and before its run ended, and is told once.
async fn told_as_its_goal_ends_it(action: SeedingAction) {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let mut told = ToldEvents::of(&seed.held.rig.db);
    let sent = sending_as_it_leaves(&seed, move |service, job_id| async move {
        let goal = super::super::pass::done_then(action);
        service.set_policy_override(job_id, goal).await.unwrap();
        service.tick().await;
    })
    .await;
    let finished = told.next_of(QueueEvent::SeedingFinished).await;
    assert_eq!(finished.job_id, Some(seed.job_id.0));
    assert_eq!(finished.facts["action"], action.as_str());
    let ratio = (sent as f64 / WHOLE as f64 * 1000.0).round() / 1000.0;
    assert_eq!(finished.facts["ratio"], ratio);
    // Its tracker is told as it was in its session.
    assert!(
        finished.facts["tracker"].is_string(),
        "{:?}",
        finished.facts
    );
    seed.service().tick().await;
    seed.service().stop().await;
    seed.held.rig.db.admitted_so_far().await;
    loop {
        let after = told.next().await.event;
        assert_ne!(after, QueueEvent::SeedingFinished, "told once");
        if after == QueueEvent::UrlCompleted {
            break;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seed_its_goal_stops_is_told_finished_with_its_last_ratio() {
    told_as_its_goal_ends_it(SeedingAction::Stop).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seed_its_goal_removes_is_told_finished_with_its_last_ratio() {
    told_as_its_goal_ends_it(SeedingAction::Remove).await;
}

// A seed removed before its pause has read its run for the last time: the
// removal tells of the pause, once, with the ratio its own reading makes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seed_removed_as_it_pauses_is_told_paused_once() {
    let seed = Announced::over(bound(|_| {}).await, false, HARD_LINKS, None).await;
    let mut told = ToldEvents::of(&seed.held.rig.db);
    let (service, job_id) = (seed.service().clone(), seed.job_id);
    let [a, b] = content();
    let hash = hash_of(&renamed(&a, &b, false, None));
    let addr = session_of(&service, job_id).await.listen_addr().unwrap();
    // One address, one connection: the peer it seeded to leaves first.
    seed.peer.stop().await;
    let mut peer = Reader::of(addr, hash).await;

    let (taken, was_taken) = tokio::sync::oneshot::channel();
    let (let_go, go) = tokio::sync::oneshot::channel();
    service.inner.holds.let_go.set(taken, go);
    let pausing = tokio::spawn({
        let service = service.clone();
        async move { service.pause(job_id).await }
    });
    was_taken.await.unwrap();
    assert_eq!(peer.piece(0, PIECE).await.unwrap().len(), PIECE);
    service.remove(job_id, false).await.unwrap();
    let_go.send(()).unwrap();
    pausing.await.unwrap().unwrap();

    let sent = seed.sent + PIECE as u64;
    let stopped = told.next_of(QueueEvent::SeedingStopped).await;
    assert_eq!(stopped.facts["reason"], "paused");
    let ratio = (sent as f64 / WHOLE as f64 * 1000.0).round() / 1000.0;
    assert_eq!(stopped.facts["ratio"], ratio);
    seed.held.rig.db.admitted_so_far().await;
    loop {
        let after = told.next().await.event;
        assert_ne!(after, QueueEvent::SeedingStopped, "told once");
        if after == QueueEvent::UrlCompleted {
            break;
        }
    }
    service.stop().await;
}

// A cross-seed removed tells its own tracker as a pause does. The tracker of
// the torrent it is of hears nothing of it, and goes on hearing that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_removed() {
    removed(HARD_LINKS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_in_place_removed() {
    removed(NO_LINKS).await;
}

async fn removed(links: Mount) {
    let mut seed = Announced::placed(links).await;
    let source = seed.held.source;
    let (source_url, mut source_heard) = hearing_tracker().await;
    tracked(seed.service(), source, &source_url).await;
    let of_source = heard_past(&mut source_heard, 0).await;
    announces_answered(seed.service(), source).await;
    let count = source_heard.borrow().len();

    seed.service().remove(seed.job_id, true).await.unwrap();
    let stopped = seed.after(1).await;
    assert_eq!(
        told(&stopped),
        as_seed(Told::Stopped, seed.sent),
        "{stopped}"
    );
    assert_eq!(from(&stopped), from(&seed.started));

    // The next its source's tracker hears is what is asked for here.
    seed.service().reannounce(source).await.unwrap();
    let next = heard_past(&mut source_heard, count).await;
    assert_eq!(from(&next), from(&of_source));
    announces_answered(seed.service(), source).await;
    let (events_heard, _) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Stopped]);
    // It became a seed in this run, before it had a tracker to tell.
    assert_eq!(
        events(&source_heard),
        [Told::Started, Told::Completed, Told::Stopped]
    );
    for request in source_heard.borrow().iter() {
        assert_eq!(from(request), from(&of_source), "{request}");
    }
}

// The torrent a cross-seed is of leaves: its own tracker alone hears so, and
// the cross-seed announces on, its counters, peer id and key as they were.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_whose_source_is_removed() {
    source_removed(HARD_LINKS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_in_place_whose_source_is_removed() {
    source_removed(NO_LINKS).await;
}

async fn source_removed(links: Mount) {
    let mut seed = Announced::placed(links).await;
    let source = seed.held.source;
    let (source_url, mut source_heard) = hearing_tracker().await;
    tracked(seed.service(), source, &source_url).await;
    heard_past(&mut source_heard, 0).await;
    announces_answered(seed.service(), source).await;
    let count = source_heard.borrow().len();

    // The files in place are the cross-seed's too, and stay for it.
    let files = links == NO_LINKS;
    seed.service().remove(source, files).await.unwrap();
    let left = heard_past(&mut source_heard, count).await;
    assert_eq!(event(&left), Told::Stopped);
    seed.service().reannounce(seed.job_id).await.unwrap();
    let next = seed.after(1).await;
    assert_eq!(told(&next), as_seed(Told::Regular, seed.sent), "{next}");
    assert_eq!(from(&next), from(&seed.started));
    announces_answered(seed.service(), seed.job_id).await;
    let (started, sent) = (seed.started.clone(), seed.sent);
    let (events_heard, last) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Regular, Told::Stopped]);
    assert_eq!(told(&last), as_seed(Told::Stopped, sent), "{last}");
    assert_eq!(from(&last), from(&started));
    assert_eq!(events(&source_heard), [Told::Started, Told::Stopped]);
}

// A private cross-seed starts as a seed, never completes, and stops with the
// service. It is on no DHT, local discovery or peer exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_private_cross_seed() {
    let seed = Announced::new(true).await;
    let handle = handle_of(seed.service(), seed.job_id).await;
    assert!(handle.is_private());
    assert!(!handle.speaks_pex());
    assert_eq!(
        handle.discovery(),
        weaver_torrent::Discovery {
            dht: false,
            lsd: false,
            i2p_dht: false,
        }
    );
    drop(handle);
    let (started, sent) = (seed.started.clone(), seed.sent);
    let (events_heard, last) = seed.stop().await;
    assert_eq!(events_heard, [Told::Started, Told::Stopped]);
    assert_eq!(told(&last), as_seed(Told::Stopped, sent), "{last}");
    assert_eq!(from(&last), from(&started));
}

// A cross-seed the next run of the service restores starts from nothing
// sent, as another peer, and says no `completed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_after_a_restart() {
    after_a_restart(HARD_LINKS).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_cross_seed_in_place_after_a_restart() {
    after_a_restart(NO_LINKS).await;
}

async fn after_a_restart(links: Mount) {
    let mut seed = Announced::placed(links).await;
    seed.service().stop().await;
    let stopped = seed.after(1).await;
    assert_eq!(
        told(&stopped),
        as_seed(Told::Stopped, seed.sent),
        "{stopped}"
    );

    let rig = &seed.held.rig;
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&restarted).await;
    let again = seed.after(2).await;
    assert_eq!(told(&again), as_seed(Told::Started, 0), "{again}");
    let [peer_id, key, hash] = from(&again);
    let [old_peer_id, old_key, old_hash] = from(&seed.started);
    assert_eq!(hash, old_hash);
    assert_ne!((peer_id, key), (old_peer_id, old_key));
    announces_answered(&restarted, seed.job_id).await;
    restarted.stop().await;
    assert_eq!(
        events(&seed.heard),
        [Told::Started, Told::Stopped, Told::Started, Told::Stopped]
    );
    seed.peer.stop().await;
}

// A private cross-seed that lacks more than one fetches unasked says nothing
// to its tracker while it is checked and while it waits. Its first resume is
// its start, with what it lacks left, and it never completes meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn announces_of_a_private_partial_cross_seed_that_waits() {
    let held = Held::new().await;
    held.starts_with(1_999).await;
    let service = &held.rig.service;
    let (url, mut heard) = hearing_tracker().await;
    let candidate = with_one_more("Waits", &lacking(), true, Some(&url));
    let added = held.partly(candidate, HARD_LINKS).await.unwrap();
    let job_id = added.job_id;
    assert_eq!(added.start, CrossSeedStart::Waits { left: 2_000 });
    tracked(service, job_id, &url).await;
    held.decided(job_id).await;
    view_once(service, job_id, |view| view.state == TorrentState::Paused).await;
    assert!(heard.borrow().is_empty(), "{heard:?}");

    // What it says first is what is heard first, whatever it was kept from
    // saying before.
    service.resume(job_id).await.unwrap();
    let started = heard_past(&mut heard, 0).await;
    let lacks = |event: Told| -> Said { (event, 0, 0, 2_000) };
    assert_eq!(told(&started), lacks(Told::Started), "{started}");
    announces_answered(service, job_id).await;
    service.pause(job_id).await.unwrap();
    let stopped = heard_past(&mut heard, 1).await;
    assert_eq!(told(&stopped), lacks(Told::Stopped), "{stopped}");
    assert_eq!(from(&stopped), from(&started));
    service.stop().await;
    assert_eq!(events(&heard), [Told::Started, Told::Stopped]);
    held.assert_held_whole();
}

// A WebSocket tracker on loopback that accepts every announce, with each as
// it came. It says nothing of its own but its answers.
async fn websocket_tracker() -> (String, watch::Receiver<Vec<weaver_json::Value>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/announce", listener.local_addr().unwrap());
    let (tell, heard) = watch::channel(Vec::new());
    tokio::spawn(async move {
        loop {
            let (stream, request) = heard_request(&listener).await;
            tokio::spawn(answer_websocket(stream, request, tell.clone()));
        }
    });
    (url, heard)
}

// Answers the announces of one socket until it ends.
async fn answer_websocket(
    mut stream: tokio::net::TcpStream,
    request: String,
    tell: watch::Sender<Vec<weaver_json::Value>>,
) -> std::io::Result<()> {
    use base64::Engine;
    use sha1::{Digest, Sha1};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let key = request
        .lines()
        .filter_map(|line| line.split_once(": "))
        .find(|(name, _)| name.eq_ignore_ascii_case("sec-websocket-key"))
        .unwrap()
        .1;
    let accept = base64::engine::general_purpose::STANDARD.encode(Sha1::digest(format!(
        "{}258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
        key.trim()
    )));
    let head = format!(
        "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await?;
    loop {
        // One frame: a client's are whole messages, each under a mask.
        let first = stream.read_u8().await?;
        let len = match stream.read_u8().await? & 0x7f {
            126 => u64::from(stream.read_u16().await?),
            127 => stream.read_u64().await?,
            len => u64::from(len),
        };
        let mask = stream.read_u32().await?.to_be_bytes();
        let mut text = vec![0; usize::try_from(len).unwrap()];
        stream.read_exact(&mut text).await?;
        for (at, byte) in text.iter_mut().enumerate() {
            *byte ^= mask[at % 4];
        }
        // Text; a ping or a close wants nothing of the test.
        if first & 0x0f != 1 {
            continue;
        }
        let said: weaver_json::Value = weaver_json::from_slice(&text).unwrap();
        let answer = weaver_json::json!({
            "action": "announce", "info_hash": said["info_hash"], "interval": 1800,
        })
        .to_string();
        tell.send_modify(|heard| heard.push(said));
        let mut frame = vec![0x81, 126];
        frame.extend_from_slice(&u16::try_from(answer.len()).unwrap().to_be_bytes());
        frame.extend_from_slice(answer.as_bytes());
        stream.write_all(&frame).await?;
    }
}

// A WebSocket tracker whose socket the outage ended hears no `stopped`, and
// over the new socket the same peer going on: no second `started`, and its
// counters as they were. It hears `stopped` once the service stops.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_websocket_tracker_hears_a_torrent_go_on_after_an_outage() {
    // WebRTC wants a leg that carries datagrams.
    let held = bound(|settings| {
        settings.torrent.webrtc = true;
        settings.torrent.stun_server.clear();
    })
    .await;
    let mut seed = Announced::over(held, false, HARD_LINKS, None).await;
    let service = seed.service().clone();
    let (url, mut heard) = websocket_tracker().await;
    service
        .add_trackers(seed.job_id, vec![vec![url.clone()]])
        .await
        .unwrap();
    let said = |heard: &weaver_json::Value| {
        let count = |name: &str| heard[name].as_u64().unwrap();
        (
            Told::of(heard["event"].as_str()),
            count("uploaded"),
            count("downloaded"),
            count("left"),
        )
    };
    let started = heard.wait_for(|heard| !heard.is_empty()).await.unwrap()[0].clone();
    assert_eq!(said(&started).0, Told::Started, "{started}");
    announces_answered(&service, seed.job_id).await;

    route_down(&seed.held.rig, seed.job_id).await;
    route_up(&seed.held.rig).await;
    assert_eq!(heard.borrow().len(), 1);
    service.reannounce_tracker(seed.job_id, &url).await.unwrap();
    let next = heard.wait_for(|heard| heard.len() > 1).await.unwrap()[1].clone();
    assert_eq!(said(&next), as_seed(Told::Regular, seed.sent), "{next}");
    assert_eq!(next["peer_id"], started["peer_id"]);
    announces_answered(&service, seed.job_id).await;
    let sent = seed.sent;
    seed.heard.borrow_and_update();
    seed.stop().await;
    let events: Vec<_> = heard.borrow().iter().map(|heard| said(heard).0).collect();
    assert_eq!(events, [Told::Started, Told::Regular, Told::Stopped]);
    assert_eq!(
        said(heard.borrow().last().unwrap()),
        as_seed(Told::Stopped, sent)
    );
}
