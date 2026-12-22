// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds from a held torrent's files: matched, proven, linked and
// seeded under their own identity, and refused with nothing left behind.

use std::fs::File;
use std::io;

use weaver_server_cross_seed::matcher::{self, Mode};
use weaver_server_cross_seed::prover::{self, Proof};
use weaver_server_disk::runtime::fs::{Linked, clone_exclusive, hard_link_exclusive};
use weaver_server_torrent_store::torrents::cross_place::{self, Links};
use weaver_server_torrent_store::torrents::model::{
    CrossSeed, CrossSeedOrigin, LinkKind, WritePolicy,
};
use weaver_server_torrents::torrents::service::cross_seed::{CrossSeedRefusal, CrossSeeded};
use weaver_server_torrents::torrents::status::Stated;
use weaver_server_torrents::torrents::store::LinkedFault;

use super::*;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;

const PIECE: usize = 16_384;

// A mount that makes the links it says it does.
struct Mount {
    clones: bool,
    hard_links: bool,
}

impl Links for Mount {
    fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked> {
        if self.clones {
            clone_exclusive(source, to)
        } else {
            Ok(Linked::Unsupported)
        }
    }

    fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
        if self.hard_links {
            hard_link_exclusive(source, to)
        } else {
            Ok(Linked::Unsupported)
        }
    }
}

const HARD_LINKS: Mount = Mount {
    clones: false,
    hard_links: true,
};

fn bytes(len: u32, step: u32) -> Vec<u8> {
    (0..len).map(|at| (at / step % 251) as u8).collect()
}

// The two files held, `a.bin` and `sub/b.bin` in the torrent that has them.
fn content() -> [Vec<u8>; 2] {
    [bytes(60_000, 7), bytes(40_000, 11)]
}

// Another torrent of `a` and `b`, under other names in the other order.
fn renamed(a: &[u8], b: &[u8], private: bool, tracker: Option<&str>) -> Vec<u8> {
    let plain = metainfo("Other", &[("x/two.bin", b), ("one.bin", a)], PIECE, private);
    match tracker {
        Some(url) => announcing(&plain, url),
        None => plain,
    }
}

// An open rig with the content held, whole, by a torrent of category `tv`.
struct Held {
    rig: Rig,
    source: JobId,
    dir: PathBuf,
}

impl Held {
    async fn new() -> Self {
        let rig = rig(set_clock());
        on_loopback(&rig.routes);
        rig.service.open().await.unwrap();
        let [a, b] = content();
        let source = rig
            .service
            .add_opened(AddRequest {
                category: Some("tv".into()),
                unpack: Some(false),
                ..request(AddSource::Metainfo(metainfo(
                    "held",
                    &[("a.bin", &a), ("sub/b.bin", &b)],
                    PIECE,
                    false,
                )))
            })
            .await
            .unwrap();
        fetch_every_piece(&rig.service, source, &[a, b].concat()).await;
        let dir = rig.service.torrent(source).await.unwrap().storage_dir;
        Self {
            dir: PathBuf::from(dir.unwrap()),
            source,
            rig,
        }
    }

    // Where cross-seeds of the torrent held go.
    fn place(&self) -> PathBuf {
        self.dir.parent().unwrap().join("cross-seed")
    }

    // The renamed torrent of the content cross-seeded by `links`, once it
    // seeds.
    async fn seeded(&self, links: Mount, private: bool) -> (CrossSeeded, PathBuf) {
        let [a, b] = content();
        let queue = queue();
        let mut changes = queue.state().subscribe_job_changes();
        self.rig.service.publish_to(queue);
        let added = self
            .rig
            .service
            .cross_seed_by(
                renamed(&a, &b, private, None),
                Mode::default(),
                Arc::new(links),
            )
            .await
            .unwrap();
        let view = seeding_view(&self.rig.service, &mut changes, added.job_id).await;
        (added, PathBuf::from(view.storage_dir.unwrap()))
    }

    async fn refused(&self, metainfo: Vec<u8>, links: Mount) -> CrossSeedRefusal {
        self.rig
            .service
            .cross_seed_by(metainfo, Mode::default(), Arc::new(links))
            .await
            .unwrap_err()
    }

    // Only the torrent held is here, and nothing was placed.
    async fn assert_nothing_added(&self) {
        let live = self.rig.service.inner.live.lock().await;
        assert_eq!(live.keys().copied().collect::<Vec<_>>(), [self.source]);
        assert!(!self.place().exists());
        self.assert_held_whole();
    }

    fn assert_held_whole(&self) {
        let [a, b] = content();
        assert_eq!(std::fs::read(self.dir.join("a.bin")).unwrap(), a);
        assert_eq!(std::fs::read(self.dir.join("sub/b.bin")).unwrap(), b);
    }
}

fn assert_placed(dir: &Path) {
    let [a, b] = content();
    assert_eq!(std::fs::read(dir.join("one.bin")).unwrap(), a);
    assert_eq!(std::fs::read(dir.join("x/two.bin")).unwrap(), b);
}

// Every announce heard, each answered with no peers once it is kept.
async fn hearing_tracker() -> (String, watch::Receiver<Vec<String>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (tell, heard) = watch::channel(Vec::new());
    tokio::spawn(async move {
        loop {
            let (stream, request) = heard_request(&listener).await;
            tell.send_modify(|heard| heard.push(request));
            answer_no_peers(stream).await;
        }
    });
    (url, heard)
}

async fn heard_past(heard: &mut watch::Receiver<Vec<String>>, count: usize) -> String {
    heard
        .wait_for(|requests| requests.len() > count)
        .await
        .unwrap()[count]
        .clone()
}

// What `request` says of `name`; none when it does not.
fn said<'a>(request: &'a str, name: &str) -> Option<&'a str> {
    let query = request.split(' ').nth(1)?.split_once('?')?.1;
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value)
}

// A torrent of the held files under other names is a seed at once: its
// tracker hears it start with every counter at zero and nothing left, and
// never that it completed. It goes by its own peer id and key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_starts_as_a_seed_of_its_own_and_never_completes() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (source_url, mut source_heard) = hearing_tracker().await;
    tracked(service, held.source, &source_url).await;
    let of_source = heard_past(&mut source_heard, 0).await;

    let [a, b] = content();
    let (url, mut heard) = hearing_tracker().await;
    let queue = queue();
    let mut changes = queue.state().subscribe_job_changes();
    service.publish_to(queue);
    let added = service
        .cross_seed(renamed(&a, &b, false, Some(&url)), Mode::default())
        .await
        .unwrap();
    assert_eq!(added.source, held.source);
    assert!(matches!(added.proof, Proof::ByReading { pieces } if pieces > 0));
    let view = seeding_view(service, &mut changes, added.job_id).await;
    assert_eq!(
        (view.have_bytes, view.downloaded_bytes, view.uploaded_bytes),
        (100_000, 0, 0)
    );
    assert_eq!(view.category.as_deref(), Some("tv"));
    // Its tracker's host alone names the folder.
    let dir = PathBuf::from(view.storage_dir.unwrap());
    assert_eq!(dir, held.place().join("127.0.0.1").join("Other"));
    assert_placed(&dir);
    let record = held.rig.db.get_torrent(added.job_id).unwrap().unwrap();
    assert!(record.seed_mode);
    assert_eq!(
        record.cross_seed,
        Some(CrossSeed {
            source: Some(held.source),
            link: Some(added.link),
            origin: Some(CrossSeedOrigin::Operator),
            origin_id: None,
        })
    );

    tracked(service, added.job_id, &url).await;
    let started = heard_past(&mut heard, 0).await;
    let counters = ["event", "uploaded", "downloaded", "left"];
    assert_eq!(
        counters.map(|name| said(&started, name)),
        [Some("started"), Some("0"), Some("0"), Some("0")],
        "{started}"
    );
    for name in ["peer_id", "key", "info_hash"] {
        assert!(said(&started, name).is_some(), "{started}");
        assert_ne!(said(&started, name), said(&of_source, name), "{name}");
    }
    announces_answered(service, added.job_id).await;
    service.reannounce(added.job_id).await.unwrap();
    let next = heard_past(&mut heard, 1).await;
    assert_eq!(
        counters.map(|name| said(&next, name).filter(|said| !said.is_empty())),
        [None, Some("0"), Some("0"), Some("0")],
        "{next}"
    );
    announces_answered(service, added.job_id).await;
    announces_answered(service, held.source).await;
    // Its stop is the last its tracker hears.
    service.stop().await;
    let events: Vec<_> = heard
        .borrow()
        .iter()
        .map(|request| said(request, "event").unwrap_or_default().to_owned())
        .collect();
    assert_eq!(events, ["started", "", "stopped"]);
    held.assert_held_whole();
}

// Files of the right lengths and other bytes: refused at the piece that
// says so, with no torrent to ask a tracker and no folder made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_not_proven_reaches_no_tracker_and_leaves_no_folder() {
    let held = Held::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let [mut a, b] = content();
    a[0] ^= 1;
    let refused = held
        .refused(renamed(&a, &b, false, Some(&url)), HARD_LINKS)
        .await;
    assert!(
        matches!(
            refused,
            CrossSeedRefusal::NotProven {
                source_job,
                refusal: prover::Refusal::Mismatch { .. },
                more: false,
            } if source_job == held.source
        ),
        "{refused:?}"
    );
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
    // Everything that could have dialled has ended, so a request would be
    // waiting to be taken.
    let listener = listener.into_std().unwrap();
    let waiting = listener.accept().map(|_| ()).unwrap_err();
    assert_eq!(waiting.kind(), io::ErrorKind::WouldBlock);
}

// A refusal of each other stage is that stage's own, and leaves nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_refused_says_which_stage_refused_it() {
    let held = Held::new().await;
    let [a, b] = content();
    // The torrent held.
    let same = metainfo("held", &[("a.bin", &a), ("sub/b.bin", &b)], PIECE, false);
    assert_eq!(
        held.refused(same, HARD_LINKS).await,
        CrossSeedRefusal::AlreadyHeld(held.source)
    );
    assert!(matches!(
        held.refused(b"d4:spam4:eggse".to_vec(), HARD_LINKS).await,
        CrossSeedRefusal::Add(AddError::Invalid(_))
    ));
    let larger = metainfo("Larger", &[("a.bin", &bytes(70_000, 7))], PIECE, false);
    assert_eq!(
        held.refused(larger, HARD_LINKS).await,
        CrossSeedRefusal::NothingAlike { more: false }
    );
    let one_more = metainfo(
        "More",
        &[("a.bin", &a), ("b.bin", &b), ("c.bin", &b[..999])],
        PIECE,
        false,
    );
    assert_eq!(
        held.refused(one_more, HARD_LINKS).await,
        CrossSeedRefusal::NoMatch {
            source_job: held.source,
            refusal: matcher::Refusal::NoPartner { file: 2 },
            more: false,
        }
    );
    let none = Mount {
        clones: false,
        hard_links: false,
    };
    assert_eq!(
        held.refused(renamed(&a, &b, false, None), none).await,
        CrossSeedRefusal::NotPlaced {
            source_job: held.source,
            refusal: cross_place::Refusal::NoLink,
        }
    );
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
}

// A torrent still short of a piece is no source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_incomplete_torrent_is_no_source() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let [a, b] = content();
    let source = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "held",
            &[("a.bin", &a), ("sub/b.bin", &b)],
            PIECE,
            false,
        ))))
        .await
        .unwrap();
    let whole = [&a[..], &b[..]].concat();
    fetch_pieces(&rig.service, source, &whole, Some(&[0, 1, 2]), |_| {}).await;
    assert_eq!(
        rig.service
            .cross_seed(renamed(&a, &b, false, None), Mode::default())
            .await,
        Err(CrossSeedRefusal::NotProven {
            source_job: source,
            refusal: prover::Refusal::Incomplete,
            more: false,
        })
    );
    rig.service.stop().await;
}

// A cross-seed serves pieces it has not all checked, so none is made from
// it until it has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_is_a_source_once_it_checked_every_piece() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (first, dir) = held.seeded(HARD_LINKS, false).await;
    service.remove(held.source, false).await.unwrap();
    let [a, b] = content();
    let third = metainfo("Third", &[("1.bin", &a), ("2.bin", &b)], PIECE, false);
    assert_eq!(
        held.refused(third.clone(), HARD_LINKS).await,
        CrossSeedRefusal::NotProven {
            source_job: first.job_id,
            refusal: prover::Refusal::SeedModeUnchecked,
            more: false,
        }
    );
    let handle = handle_of(service, first.job_id).await;
    tokio::task::spawn_blocking(move || {
        for piece in 0..7 {
            assert!(handle.check_seeded(piece).unwrap().unwrap());
        }
    })
    .await
    .unwrap();
    let added = service
        .cross_seed_by(third, Mode::default(), Arc::new(HARD_LINKS))
        .await
        .unwrap();
    assert_eq!(added.source, first.job_id);
    assert_placed(&dir);
    service.stop().await;
}

// A private cross-seed asks its trackers alone: not the DHT, not local
// discovery, not peer exchange.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_private_cross_seed_is_on_no_discovery() {
    let held = Held::new().await;
    let (added, _) = held.seeded(HARD_LINKS, true).await;
    let handle = handle_of(&held.rig.service, added.job_id).await;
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
    let record = held.rig.db.get_torrent(added.job_id).unwrap().unwrap();
    assert!(record.private);
    // It names no tracker.
    let dir = PathBuf::from(record.storage_dir.unwrap());
    assert_eq!(dir, held.place().join("no-tracker").join("Other"));
    held.rig.service.stop().await;
}

// The removal of a cross-seed takes its links and the folders made for it,
// and leaves the torrent it is of whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seed_removed_leaves_its_source_whole() {
    let held = Held::new().await;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    assert_eq!(added.link, LinkKind::HardLinked);
    assert_placed(&dir);
    held.rig.service.remove(added.job_id, true).await.unwrap();
    assert_eq!(files_under(&held.place()), Vec::<PathBuf>::new());
    held.rig.service.stop().await;
    assert!(!held.place().exists());
    held.assert_held_whole();
}

// The removal of its source leaves a cross-seed whole and seeding, of no
// source from then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_removed_leaves_its_cross_seed_whole() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    service.remove(held.source, true).await.unwrap();
    assert_eq!(files_under(&held.dir), Vec::<PathBuf>::new());
    assert_placed(&dir);
    let handle = handle_of(service, added.job_id).await;
    let checked = tokio::task::spawn_blocking(move || handle.check_seeded(0))
        .await
        .unwrap();
    assert!(checked.unwrap().unwrap());
    service.stop().await;
    let kept = held.rig.db.get_torrent(added.job_id).unwrap().unwrap();
    assert_eq!(kept.cross_seed.unwrap().source, None);
    assert_eq!(
        WritePolicy::of(kept.cross_seed.as_ref()),
        WritePolicy::Linked
    );
}

// A move by rename leaves a cross-seed's files its source's too; one to
// another disk copies them, and they are its own from then on: written to,
// now and after a restart, with the source's left as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hard_linked_cross_seed_copied_by_a_move_is_written_to() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (added, _) = held.seeded(HARD_LINKS, false).await;
    let job_id = added.job_id;
    let link_kept = || {
        let kept = held.rig.db.get_torrent(job_id).unwrap().unwrap();
        kept.cross_seed.unwrap().link
    };
    let piece = Bytes::from(content().concat()[..PIECE].to_vec());
    let store = service.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();

    let near = held.rig.dir.path().join("near");
    let parent = near.to_string_lossy().into_owned();
    service.set_location(job_id, parent).await.unwrap();
    assert_eq!(link_kept(), Some(LinkKind::HardLinked));
    assert!(store.policy() == WritePolicy::Linked);
    held.assert_held_whole();

    let seams = &service.inner.holds.seams;
    seams.move_crosses_disks.store(true, Ordering::Release);
    let far = held.rig.dir.path().join("far");
    let parent = far.to_string_lossy().into_owned();
    service.set_location(job_id, parent).await.unwrap();
    assert!(!seams.move_crosses_disks.load(Ordering::Acquire));
    assert_eq!(link_kept(), Some(LinkKind::Copied));
    assert!(store.policy() == WritePolicy::Writable);
    drop(store);
    service.stop().await;

    let rig = &held.rig;
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&restarted).await;
    let (store, live_link) = {
        let live = restarted.inner.live.lock().await;
        let torrent = &live[&job_id];
        let link = torrent.record.cross_seed.unwrap().link;
        (torrent.store.clone().unwrap(), link)
    };
    assert_eq!(live_link, Some(LinkKind::Copied));
    assert!(store.verified(0, &piece).is_ok());
    drop(store);
    restarted.stop().await;
    held.assert_held_whole();
}

// A hard-linked file changed under a cross-seed: the piece fails its check,
// and the torrent stops for that. Nothing is written over the file, which is
// its source's too, then or after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_linked_file_that_changed_stops_its_cross_seed_and_is_not_written() {
    let held = Held::new().await;
    let service = &held.rig.service;
    let (added, dir) = held.seeded(HARD_LINKS, false).await;
    let job_id = added.job_id;
    let [_, mut b] = content();
    b[0] ^= 1;
    {
        use std::io::Write;
        let file = dir.join("x/two.bin");
        let mut file = std::fs::OpenOptions::new().write(true).open(file).unwrap();
        file.write_all(&b[..1]).unwrap();
    }
    let changed = LinkedFault::Changed { piece: 0 }.to_string();
    let handle = handle_of(service, job_id).await;
    let checked = tokio::task::spawn_blocking(move || handle.check_seeded(0))
        .await
        .unwrap();
    assert!(!matches!(checked, Some(Ok(true))), "{checked:?}");
    let stopped = |view: &TorrentView| {
        view.state == TorrentState::Stopped
            && view.stated == Some(Stated::Linked(LinkedFault::Changed { piece: 0 }))
            && view.detail.as_deref() == Some(&*changed)
    };
    view_once(service, job_id, stopped).await;
    let source_file = held.dir.join("sub/b.bin");
    assert_eq!(std::fs::read(&source_file).unwrap(), b);
    service.stop().await;

    let rig = &held.rig;
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    reopen(&restarted).await;
    view_once(&restarted, job_id, stopped).await;
    let store = restarted.inner.live.lock().await[&job_id]
        .store
        .clone()
        .unwrap();
    let piece = Bytes::from(content().concat()[..PIECE].to_vec());
    let refused = store.verified(0, &piece).unwrap_err();
    assert_eq!(
        refused.downcast_ref::<LinkedFault>(),
        Some(&LinkedFault::Write)
    );
    drop(store);
    assert_eq!(std::fs::read(&source_file).unwrap(), b);
    assert_eq!(std::fs::read(dir.join("x/two.bin")).unwrap(), b);
    restarted.stop().await;
}

// Hard links, the first made as another add of the same torrent is stored.
struct Overtaken {
    db: Database,
    first: Mutex<Option<TorrentRecord>>,
}

impl Links for Overtaken {
    fn clone_file(&self, _: &File, _: &Path) -> io::Result<Linked> {
        Ok(Linked::Unsupported)
    }

    fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
        if let Some(record) = self.first.lock().unwrap().take() {
            self.db.insert_torrent(&record, &[]).unwrap();
        }
        hard_link_exclusive(source, to)
    }
}

// An add that cannot be stored once its files are placed takes them away.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cross_seed_not_stored_is_undone() {
    let held = Held::new().await;
    let db = &held.rig.db;
    let [a, b] = content();
    let candidate = renamed(&a, &b, false, None);
    let other = JobId(9_000);
    let record = TorrentRecord {
        job_id: other,
        infohash_v1: parse(&candidate).unwrap().hashes.v1.map(|hash| hash.0),
        ..db.get_torrent(held.source).unwrap().unwrap()
    };
    let refused = held
        .rig
        .service
        .cross_seed_by(
            candidate,
            Mode::default(),
            Arc::new(Overtaken {
                db: db.clone(),
                first: Mutex::new(Some(record)),
            }),
        )
        .await;
    assert_eq!(refused, Err(CrossSeedRefusal::AlreadyHeld(other)));
    held.assert_nothing_added().await;
    held.rig.service.stop().await;
}

// Asked for early in a start, while the stored torrents load: the torrent it
// is of is brought back for it, and it is added.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_still_to_be_restored_is_restored_for_it() {
    let held = Held::new().await;
    held.rig.service.stop().await;
    let rig = &held.rig;
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.hold_load(true);
    again.start_loading().await.unwrap();
    assert!(again.loading());
    let [a, b] = content();
    let added = again
        .cross_seed(renamed(&a, &b, false, None), Mode::default())
        .await
        .unwrap();
    assert_eq!(added.source, held.source);
    again.hold_load(false);
    again.loaded().await;
    again.stop().await;
}

// The same, its restore held by a store that cannot be read: nothing is
// decided of the torrent asked for, and nothing of it is left. It is added
// once the store reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_whose_restore_is_held_decides_nothing() {
    let held = Held::new().await;
    held.rig.service.stop().await;
    let rig = &held.rig;
    let rename = |from: &'static str, to: &'static str| {
        let datastore = rig.db.datastore();
        rig.db
            .run_sql_blocking(async move {
                SqlRuntime::execute(
                    datastore.write_exec(),
                    &format!("ALTER TABLE {from} RENAME TO {to}"),
                    &[] as &[SqlArg],
                )
                .await?;
                Ok(())
            })
            .unwrap();
    };
    let [a, b] = content();
    let asked = renamed(&a, &b, false, None);
    let not_yet = CrossSeedRefusal::Add(AddError::State(format!(
        "the files of torrent {} could not be looked at yet",
        held.source
    )));
    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.hold_load(true);
    again.start_loading().await.unwrap();

    // Its rows do not read, so it is not brought back at all.
    rename("torrent_counters", "torrent_counters_away");
    let refused = again.cross_seed(asked.clone(), Mode::default()).await;
    assert_eq!(refused, Err(not_yet.clone()));
    assert!(!again.inner.live.lock().await.contains_key(&held.source));
    rename("torrent_counters_away", "torrent_counters");

    // Brought back, what it kept does not read: its restore is held.
    assert!(again.torrent(held.source).await.is_some());
    {
        let mut live = again.inner.live.lock().await;
        let source = live.get_mut(&held.source).unwrap();
        assert!(source.store.is_none());
        source.kept_at_boot = None;
    }
    rename("torrent_counters", "torrent_counters_away");
    let refused = again.cross_seed(asked.clone(), Mode::default()).await;
    assert_eq!(refused, Err(not_yet));
    assert!(
        again.inner.live.lock().await[&held.source]
            .restore_held
            .is_some()
    );
    rename("torrent_counters_away", "torrent_counters");

    assert!(!held.place().exists());
    assert_eq!(rig.db.list_torrents().unwrap().len(), 1);
    let added = again.cross_seed(asked, Mode::default()).await.unwrap();
    assert_eq!(added.source, held.source);
    again.hold_load(false);
    again.loaded().await;
    again.stop().await;
}

mod feeds;
