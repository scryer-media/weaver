// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds that lack a file of their own: checked whole first, then
// started or left waiting by what is left, and nothing written to the files
// that are the source's too.

use std::sync::atomic::AtomicUsize;

use weaver_server_torrents::torrents::service::cross_seed::CrossSeedStart;

use super::*;
use crate::torrents::model::KeptIntent;
use crate::torrents::store::TorrentStore;

// Both held files end on a piece's end of this, so one that follows them
// shares no piece with either.
const SMALL: usize = 1_000;

// The file not held, of two pieces.
pub(super) fn lacking() -> Vec<u8> {
    bytes(2_000, 13)
}

// The files held, with one more that is not.
pub(super) fn with_one_more(
    name: &str,
    lacking: &[u8],
    private: bool,
    tracker: Option<&str>,
) -> Vec<u8> {
    let [a, b] = content();
    let files: &[(&str, &[u8])] = &[("x/two.bin", &b), ("one.bin", &a), ("y/new.bin", lacking)];
    let plain = metainfo(name, files, SMALL, private);
    match tracker {
        Some(url) => announcing(&plain, url),
        None => plain,
    }
}

// What a file and its times are, as any write to it would change.
fn stamped(path: &Path) -> (Vec<u8>, std::time::SystemTime, u64) {
    let of = std::fs::metadata(path).unwrap();
    (
        std::fs::read(path).unwrap(),
        of.modified().unwrap(),
        of.len(),
    )
}

impl Held {
    fn stamps(&self) -> [(Vec<u8>, std::time::SystemTime, u64); 2] {
        ["a.bin", "sub/b.bin"].map(|file| stamped(&self.dir.join(file)))
    }

    pub(super) async fn partly(
        &self,
        metainfo: Vec<u8>,
        links: impl Links + 'static,
    ) -> Result<CrossSeeded, CrossSeedRefusal> {
        let service = &self.rig.service;
        service
            .cross_seed_by(metainfo, Mode::Partial, Arc::new(links))
            .await
    }

    // One that lacks more than starts by itself does not start.
    pub(super) fn starts_with(&self, most: u64) {
        let seams = &self.rig.service.inner.holds.seams;
        *seams.most_left_to_start.lock().unwrap() = Some(most);
    }

    // The torrent's check ended, and what it does next was decided. A wait
    // that ends paused shows nothing new, and is told of apart.
    pub(super) async fn decided(&self, job_id: JobId) {
        let inner = &self.rig.service.inner;
        loop {
            let mut left_running = std::pin::pin!(inner.left_running.notified());
            left_running.as_mut().enable();
            if inner.live.lock().await[&job_id].record.kept != KeptIntent::AwaitingCheck {
                return;
            }
            left_running.await;
        }
    }

    fn intent(&self, job_id: JobId) -> KeptIntent {
        self.rig.db.get_torrent(job_id).unwrap().unwrap().kept
    }
}

pub(super) async fn store_of(service: &TorrentService, job_id: JobId) -> Arc<TorrentStore> {
    let live = service.inner.live.lock().await;
    live[&job_id].store.clone().unwrap()
}

// A peer with the file not held and nothing else of the torrent.
async fn peer_with(
    dir: &Path,
    metainfo: &[u8],
    lacking: &[u8],
) -> (Arc<Session>, std::net::SocketAddrV4) {
    let files: &[(&str, &[u8])] = &[("y/new.bin", lacking)];
    let (session, handle) = sharing(dir, metainfo, files).await;
    handle.wait_until_initialized().await.unwrap();
    let std::net::SocketAddr::V4(addr) = session.listen_addr().unwrap() else {
        panic!("the peer listens on IPv4 loopback");
    };
    (session, addr)
}

fn events(heard: &watch::Receiver<Vec<String>>) -> Vec<String> {
    let heard = heard.borrow();
    let events = heard.iter().map(|request| said(request, "event"));
    events
        .map(|event| event.unwrap_or_default().to_owned())
        .collect()
}

const COUNTERS: [&str; 4] = ["event", "uploaded", "downloaded", "left"];

// Little enough is left, so it starts once it is checked: it fetches the
// file it lacks from the peer its own tracker names, tells that tracker what
// it lacked and what it fetched, completes once, and leaves the files it
// was made of as they were. It is private, and offers no peer exchange.
// Started again whole, it completes no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_cross_seed_fetches_what_it_lacks_and_completes_once() {
    let held = Held::new().await;
    on_loopback(&held.rig.routes);
    let service = &held.rig.service;
    let lacking = lacking();
    let candidate = with_one_more("Partial", &lacking, true, None);
    let peers = tempfile::tempdir().unwrap();
    let (_peer, addr) = peer_with(peers.path(), &candidate, &lacking).await;
    let (url, mut heard) = hearing_tracker_naming(Some(addr)).await;
    let before = held.stamps();
    service.publish_to(queue());

    let added = held.partly(candidate, HARD_LINKS).await.unwrap();
    let job_id = added.job_id;
    assert_eq!(added.start, CrossSeedStart::Fetches { left: 2_000 });
    assert_eq!(added.link, LinkKind::HardLinked);
    let record = held.rig.db.get_torrent(job_id).unwrap().unwrap();
    assert!(record.private && !record.seed_mode);
    view_once(service, job_id, |view| view.have_bytes == 100_000).await;
    tracked(service, job_id, &url).await;

    let started = heard_past(&mut heard, 0).await;
    assert_eq!(
        COUNTERS.map(|name| said(&started, name)),
        [Some("started"), Some("0"), Some("0"), Some("2000")],
        "{started}"
    );
    // Its state and what it has are read one after the other, so it can show
    // as seeding a piece short of whole.
    let view = view_once(service, job_id, |view| {
        view.state == TorrentState::Seeding && view.have_bytes == 102_000
    })
    .await;
    assert_eq!(view.downloaded_bytes, 2_000);
    let completed = heard
        .wait_for(|requests| {
            requests
                .iter()
                .any(|request| said(request, "event") == Some("completed"))
        })
        .await
        .unwrap()
        .iter()
        .find(|request| said(request, "event") == Some("completed"))
        .unwrap()
        .clone();
    assert_eq!(
        ["downloaded", "left"].map(|name| said(&completed, name)),
        [Some("2000"), Some("0")],
        "{completed}"
    );
    assert_eq!(
        held.intent(job_id),
        KeptIntent::Intent(TorrentIntent::Resumed)
    );
    let dir = PathBuf::from(view.storage_dir.unwrap());
    announces_answered(service, job_id).await;
    service.stop().await;
    assert_placed(&dir);
    assert_eq!(std::fs::read(dir.join("y/new.bin")).unwrap(), lacking);
    assert_eq!(held.stamps(), before);
    let ran = events(&heard);
    assert_eq!(
        ran.iter().filter(|event| *event == "completed").count(),
        1,
        "{ran:?}"
    );
    assert_eq!(ran.last().map(String::as_str), Some("stopped"), "{ran:?}");

    let past = heard.borrow().len();
    let rig = &held.rig;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    let started = heard_past(&mut heard, past).await;
    // The peer may ask for a piece before the tracker is.
    assert_eq!(
        ["event", "downloaded", "left"].map(|name| said(&started, name)),
        [Some("started"), Some("0"), Some("0")],
        "{started}"
    );
    announces_answered(&again, job_id).await;
    again.stop().await;
    assert!(!events(&heard)[past..].contains(&"completed".to_owned()));
}

// More is left than one fetches unasked: checked, it waits, with nothing
// said to its tracker, until it is started by hand.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_cross_seed_that_lacks_too_much_waits_to_be_started() {
    let held = Held::new().await;
    on_loopback(&held.rig.routes);
    held.starts_with(1_999);
    let service = &held.rig.service;
    let lacking = lacking();
    let candidate = with_one_more("Waits", &lacking, false, None);
    let peers = tempfile::tempdir().unwrap();
    let (_peer, addr) = peer_with(peers.path(), &candidate, &lacking).await;
    let (url, mut heard) = hearing_tracker_naming(Some(addr)).await;
    service.publish_to(queue());

    let added = held.partly(candidate, HARD_LINKS).await.unwrap();
    let job_id = added.job_id;
    assert_eq!(added.start, CrossSeedStart::Waits { left: 2_000 });
    tracked(service, job_id, &url).await;
    held.decided(job_id).await;
    assert_eq!(
        held.intent(job_id),
        KeptIntent::Intent(TorrentIntent::Paused)
    );
    let view = view_once(service, job_id, |view| view.state == TorrentState::Paused).await;
    assert_eq!((view.have_bytes, view.total_bytes), (100_000, 102_000));
    assert!(heard.borrow().is_empty());

    service.resume(job_id).await.unwrap();
    let started = heard_past(&mut heard, 0).await;
    assert_eq!(
        COUNTERS.map(|name| said(&started, name)),
        [Some("started"), Some("0"), Some("0"), Some("2000")],
        "{started}"
    );
    // Its state and what it has are read one after the other, so it can show
    // as seeding a piece short of whole.
    let view = view_once(service, job_id, |view| {
        view.state == TorrentState::Seeding && view.have_bytes == 102_000
    })
    .await;
    assert_eq!(view.downloaded_bytes, 2_000);
    service.stop().await;
    held.assert_held_whole();
}

// Stopped with part of what it lacked fetched, it still may not write the
// files that are links, and still may write the one that is not. Which are
// links not read back, it may write none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_which_files_are_links() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let lacking = lacking();
    let candidate = with_one_more("Restarts", &lacking, false, None);
    let whole = [&content()[1][..], &content()[0], &lacking].concat();
    let before = held.stamps();
    let job_id = held.partly(candidate, HARD_LINKS).await.unwrap().job_id;
    let handle = handle_of(service, job_id).await;
    handle.wait_until_initialized().await.unwrap();
    drop(handle);
    fetch_pieces(service, job_id, &whole, Some(&[100]), |_| {}).await;
    assert_eq!(store_of(service, job_id).await.left(), 1_000);
    service.stop().await;

    let rig = &held.rig;
    let of = |piece: usize| Bytes::from(whole[piece * SMALL..][..SMALL].to_vec());
    let refused = |store: &TorrentStore, piece: usize| {
        let refused = store.verified(piece as u32, &of(piece)).unwrap_err();
        assert_eq!(
            refused.downcast_ref::<LinkedFault>(),
            Some(&LinkedFault::Write)
        );
    };
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&again).await;
    let store = store_of(&again, job_id).await;
    assert!(matches!(store.policy(), WritePolicy::PartlyLinked(_)));
    assert_eq!(store.left(), 1_000);
    assert!(store.verified(101, &of(101)).is_ok());
    refused(&store, 0);
    drop(store);
    again.stop().await;
    assert_eq!(held.stamps(), before);

    let datastore = rig.db.datastore();
    rig.db
        .run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrent_cross_seeds SET linked_files = {}",
                &[SqlArg::Bytes(vec![250, 1])],
            )
            .await?;
            Ok(())
        })
        .unwrap();
    let last = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&last).await;
    let store = store_of(&last, job_id).await;
    assert!(store.policy() == WritePolicy::Linked);
    refused(&store, 101);
    drop(store);
    last.stop().await;
    assert_eq!(held.stamps(), before);
}

// Hard links, the source changed in its first byte once `left` are made.
struct Spoiled {
    left: AtomicUsize,
}

impl Links for Spoiled {
    fn clone_file(&self, _: &DiskFile, _: &Location) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }

    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
        let linked = hard_link_exclusive(source, to)?;
        if self.left.fetch_sub(1, Ordering::AcqRel) == 1 {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new().write(true).open(to)?;
            file.write_all(&[0xff])?;
        }
        Ok(linked)
    }
}

// A file changed after it was proven: the check finds the piece of it, and
// the torrent stops for that, with nothing written and nothing said to its
// tracker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_linked_file_found_changed_by_the_check_stops_a_partial_cross_seed() {
    let held = Held::new().await;
    on_loopback(&held.rig.routes);
    let service = &held.rig.service;
    let (url, heard) = hearing_tracker().await;
    let spoiled = Spoiled {
        left: AtomicUsize::new(2),
    };
    let candidate = with_one_more("Spoiled", &lacking(), false, None);
    let job_id = held.partly(candidate, spoiled).await.unwrap().job_id;
    tracked(service, job_id, &url).await;
    let view = view_once(service, job_id, |view| {
        view.stated == Some(Stated::Linked(LinkedFault::Changed { piece: 40 }))
    })
    .await;
    assert_eq!(view.state, TorrentState::Stopped);
    let dir = PathBuf::from(view.storage_dir.unwrap());
    let changed = stamped(&held.dir.join("a.bin"));
    assert_eq!(changed.0[0], 0xff);
    // The placement made it, with nothing in it.
    assert_eq!(std::fs::read(dir.join("y/new.bin")).unwrap(), b"");
    service.stop().await;
    assert_eq!(stamped(&held.dir.join("a.bin")), changed);
    assert!(heard.borrow().is_empty());
}

// What is refused of one that lacks a file: too much of it, and a piece
// that would write to a hard link. A clone is its own to write, and takes
// the second. Any other match refuses both for the file with no partner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partial_cross_seed_is_refused_past_its_bounds() {
    let held = Held::new().await;
    let more = with_one_more("More", &bytes(3_000, 13), false, None);
    assert_eq!(
        held.partly(more, HARD_LINKS).await,
        Err(CrossSeedRefusal::NoMatch {
            source_job: held.source,
            refusal: matcher::Refusal::TooMuchMissing {
                missing: 3_000,
                total: 103_000,
            },
            more: false,
        })
    );
    let [a, b] = content();
    let lacking = bytes(1_500, 13);
    let files: &[(&str, &[u8])] = &[("one.bin", &a), ("two.bin", &b), ("new.bin", &lacking)];
    let shares = metainfo("Shares", files, PIECE, false);
    assert_eq!(
        held.partly(shares.clone(), HARD_LINKS).await,
        Err(CrossSeedRefusal::NotPlaced {
            source_job: held.source,
            refusal: cross_place::Refusal::SharedPiece {
                linked: 1,
                missing: 2,
            },
            more: false,
        })
    );
    assert_eq!(
        held.refused(shares, HARD_LINKS).await,
        CrossSeedRefusal::NoMatch {
            source_job: held.source,
            refusal: matcher::Refusal::NoPartner { file: 2 },
            more: false,
        }
    );
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
}
