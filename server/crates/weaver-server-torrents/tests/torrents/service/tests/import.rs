// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent another client had, brought over with its files where they are.

use super::*;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::model::QueueEvent;
use crate::torrents::TorrentCounters;
use crate::torrents::service::import::{
    ImportAdd, ImportContent, ImportFinal, ImportFolder, ImportGoal, ImportName, ImportPriority,
    ImportRefusal, goal_with,
};

const COMPLETED_MS: i64 = 1_600_000_100_000;
const ADDED_MS: i64 = 1_600_000_000_000;
const PASSKEY: &str = "f00dfacecafe";

// Three files of a private torrent `set`, a piece each.
fn content() -> [(&'static str, Vec<u8>); 3] {
    [
        ("a.bin", vec![1; 16_384]),
        ("b.bin", vec![2; 16_384]),
        ("sub/c.bin", vec![3; 16_384]),
    ]
}

fn set() -> Vec<u8> {
    let content = content();
    let files: Vec<(&str, &[u8])> = content
        .iter()
        .map(|(name, bytes)| (*name, bytes.as_slice()))
        .collect();
    metainfo("set", &files, 16_384, true)
}

struct Import {
    rig: Rig,
    // Where the other client saved its torrents.
    dir: PathBuf,
}

impl Import {
    // The files of `set` on disk under `names`, each with its bytes.
    async fn new(names: [&str; 3]) -> Self {
        let rig = rig(set_clock());
        on_loopback(&rig.routes);
        rig.service.publish_to(queue());
        rig.service.open().await.unwrap();
        let dir = rig.dir.path().join("saved");
        std::fs::create_dir(&dir).unwrap();
        for (name, (_, bytes)) in names.iter().zip(content()) {
            write(&dir.join(name), &bytes);
        }
        Self { rig, dir }
    }

    // `set` as it was in the other client, its files there under `names`.
    fn add(&self, names: [(&str, &str); 3]) -> ImportAdd {
        ImportAdd {
            content: ImportContent::Metainfo {
                bytes: set().into(),
                names: names
                    .iter()
                    .map(|(on_disk, clean)| {
                        Some(ImportName {
                            on_disk: (*on_disk).to_owned(),
                            clean: (*clean).to_owned(),
                        })
                    })
                    .collect(),
                priorities: Vec::new(),
            },
            files_dir: Some(Location::local(&self.dir)),
            final_dir: ImportFinal::InPlace,
            name: None,
            category_id: None,
            tags: vec!["kept".to_owned()],
            trackers: vec![
                vec![
                    format!("https://one.example.test/{PASSKEY}/announce"),
                    "udp://two.example.test:6969/announce".to_owned(),
                ],
                vec!["https://three.example.test/announce".to_owned()],
            ],
            web_seeds: Vec::new(),
            seeding: SeedingPolicy::default(),
            upload_limit: Some(1000),
            download_limit: Some(2000),
            sequential: true,
            first_last_piece_first: true,
            super_seeding: false,
            forced: false,
            totals: totals(),
            added_at_ms: Some(ADDED_MS),
            completed_at_ms: Some(COMPLETED_MS),
        }
    }

    fn own(&self) -> ImportAdd {
        self.add(same(OWN))
    }

    // The import of `add`, once its first check is judged.
    async fn checked(&self, add: ImportAdd) -> JobId {
        let mut judged = self.rig.service.inner.checks_judged.subscribe();
        let at = *judged.borrow_and_update();
        let job_id = self.rig.service.import(add).await.unwrap();
        judged.wait_for(|judged| *judged > at).await.unwrap();
        job_id
    }

    async fn renamed(&self, job_id: JobId) -> Vec<(u32, String)> {
        self.rig.service.inner.live.lock().await[&job_id]
            .renamed
            .iter()
            .map(|(at, name)| (*at, name.clone()))
            .collect()
    }

    async fn no_torrents(&self) {
        assert!(self.rig.service.inner.live.lock().await.is_empty());
        // Nor a folder made for one.
        let made = std::fs::read_dir(self.rig.dir.path().join("complete"));
        assert_eq!(made.map_or(0, Iterator::count), 0);
    }
}

const OWN: [&str; 3] = ["set/a.bin", "set/b.bin", "set/sub/c.bin"];
const MARKED: [&str; 3] = ["set/a.bin.!qB", "set/.unwanted/b.bin", "set/sub/c.bin.!qB"];

fn same(names: [&str; 3]) -> [(&str, &str); 3] {
    names.map(|name| (name, name))
}

fn marked() -> [(&'static str, &'static str); 3] {
    std::array::from_fn(|at| (MARKED[at], OWN[at]))
}

fn totals() -> TorrentCounters {
    TorrentCounters {
        uploaded_bytes: 98_304,
        downloaded_bytes: 49_152,
        active_duration_s: 7200,
        finished_duration_s: 3600,
        ..TorrentCounters::default()
    }
}

fn write(path: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, bytes).unwrap();
}

// Every file and folder under `dir`, with a file's length and both times.
fn listing(dir: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let entry = entry.unwrap();
        // Asked of the entry itself: a listing on Windows holds times that may
        // be behind.
        let meta = std::fs::symlink_metadata(entry.path()).unwrap();
        let length = if meta.is_dir() {
            found.extend(listing(&entry.path()));
            0
        } else {
            meta.len()
        };
        found.push((entry.path(), length, meta.modified().unwrap()));
    }
    found.sort();
    found
}

fn named(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = files_under(dir)
        .iter()
        .map(|path| {
            path.strip_prefix(dir)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect();
    names.sort();
    names
}

fn expected(names: &[&str]) -> Vec<String> {
    let mut names = values(names);
    names.sort();
    names
}

// A finished torrent is added stopped and complete, over files that are only
// read. What it did elsewhere is in its totals here; its announces start at
// zero, and no script hears of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finished_torrent_is_brought_over_where_its_files_are() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let db = &import.rig.db;
    db.enable_queue_scripts_for_test(import.rig.dir.path());
    let before = listing(&import.dir);

    let look = service.import_look(import.own()).await.unwrap();
    assert_eq!(look.folder, ImportFolder::Usable);
    assert_eq!((look.files_found, look.files_total), (3, 3));
    assert_eq!(look.unfinished_names, 0);
    assert_eq!(look.size_bytes, Some(49_152));
    assert_eq!(look.refusal, None);
    import.no_torrents().await;

    let job_id = import.checked(import.own()).await;
    assert_eq!(listing(&import.dir), before);

    let view = service.torrent(job_id).await.unwrap();
    assert_eq!(view.completed_at_ms, Some(COMPLETED_MS));
    assert_eq!(view.state, TorrentState::Paused);
    assert!(view.private);
    assert_eq!(view.tags, ["kept"]);
    assert_eq!(view.pieces.unwrap().have, 3);
    let record = db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(
        record.files_dir,
        Some(import.dir.to_string_lossy().into_owned())
    );
    assert_eq!(record.storage_dir, None);
    let complete = import.rig.dir.path().join("complete");
    assert!(names_in(&complete).is_empty(), "no folder is made for it");
    assert_eq!(record.added_at_ms, ADDED_MS);
    assert_eq!(record.completed_at_ms, Some(COMPLETED_MS));
    assert_eq!(
        (record.upload_limit, record.download_limit),
        (Some(1000), Some(2000))
    );
    assert!(record.sequential && record.first_last_piece_first && !record.seed_mode);
    assert_eq!(record.unpack, Some(false));
    let kept = db.get_torrent_counters(job_id).unwrap().unwrap();
    assert_eq!(
        (
            kept.uploaded_bytes,
            kept.downloaded_bytes,
            kept.finished_duration_s
        ),
        (98_304, 49_152, 3600)
    );
    assert_eq!(
        service.inner.live.lock().await[&job_id].seen,
        Default::default()
    );

    db.admitted_so_far().await;
    for event in [QueueEvent::TorrentAdded, QueueEvent::TorrentDownloaded] {
        assert!(db.queued_script_events(event).is_empty(), "{event:?}");
    }
    service.stop().await;
}

// The first announce, made once the torrent is started, tells the tracker
// nothing of what it did in the other client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_announce_counts_from_zero() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let mut add = import.own();
    add.trackers = Vec::new();
    let job_id = import.checked(add).await;
    // A loopback tracker is announced to only when the operator names it.
    tracked(service, job_id, &url).await;
    service.resume(job_id).await.unwrap();
    let (stream, heard) = heard_request(&listener).await;
    let line = heard.lines().next().unwrap();
    assert_eq!(Told::in_request(line), Told::Started, "{line}");
    for told in ["&uploaded=0&", "&downloaded=0&", "&left=0&"] {
        assert!(line.contains(told), "{told}: {line}");
    }
    drop(stream);
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn its_trackers_are_the_torrents_own_and_keep_their_tiers() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let job_id = import.checked(import.own()).await;
    let trackers: Vec<_> = service.inner.live.lock().await[&job_id]
        .trackers
        .iter()
        .map(|tracker| (tracker.tier, tracker.url.clone(), tracker.named_by))
        .collect();
    let own = |tier, url: &str| (tier, url.to_owned(), NamedBy::Torrent);
    assert_eq!(
        trackers,
        [
            own(0, &format!("https://one.example.test/{PASSKEY}/announce")),
            own(0, "udp://two.example.test:6969/announce"),
            own(1, "https://three.example.test/announce"),
        ]
    );
    service.stop().await;
}

// Its files are checked however finished it was, and one that is short is
// unfinished again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finished_torrent_short_of_a_file_is_unfinished_again() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    std::fs::remove_file(import.dir.join("set/b.bin")).unwrap();
    let look = service.import_look(import.own()).await.unwrap();
    assert_eq!((look.files_found, look.files_total), (2, 3));

    let job_id = import.checked(import.own()).await;
    let view = service.torrent(job_id).await.unwrap();
    assert_eq!(view.completed_at_ms, None);
    assert_eq!(view.state, TorrentState::Paused);
    assert_eq!(view.pieces.unwrap().have, 2);
    assert!(!import.dir.join("set/b.bin").exists());
    service.stop().await;
}

// A finished torrent whose files Weaver stopped before checking is judged by
// the check of the next run: one short of a file is unfinished again, and a
// whole one stays complete, with no script told that it finished.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_before_the_first_check_ends_judges_the_check_after_it() {
    for short in [false, true] {
        let import = Import::new(OWN).await;
        let Rig {
            service,
            routes,
            db,
            dir,
        } = &import.rig;
        db.enable_queue_scripts_for_test(dir.path());
        if short {
            std::fs::remove_file(import.dir.join("set/b.bin")).unwrap();
        }
        // No session takes it, so its check never begins in this run.
        routes.set_down(Some("down"));
        let job_id = service.import(import.own()).await.unwrap();
        service.stop().await;
        assert!(db.torrent_pieces(job_id).unwrap().is_none());
        let stored = db.get_torrent(job_id).unwrap().unwrap();
        assert_eq!(stored.completed_at_ms, Some(COMPLETED_MS));

        routes.set_down(None);
        let again = service_on(db, dir.path(), routes, job_env(), set_clock());
        again.publish_to(queue());
        let mut judged = again.inner.checks_judged.subscribe();
        reopen(&again).await;
        judged.wait_for(|judged| *judged > 0).await.unwrap();

        let (completed, have) = if short {
            (None, 2)
        } else {
            (Some(COMPLETED_MS), 3)
        };
        let view = again.torrent(job_id).await.unwrap();
        assert_eq!(view.completed_at_ms, completed, "short: {short}");
        assert_eq!(view.state, TorrentState::Paused);
        assert_eq!(view.pieces.unwrap().have, have);
        again.stop().await;
        let stored = db.get_torrent(job_id).unwrap().unwrap();
        assert_eq!(stored.completed_at_ms, completed, "short: {short}");
        db.admitted_so_far().await;
        for event in [QueueEvent::TorrentAdded, QueueEvent::TorrentDownloaded] {
            assert!(db.queued_script_events(event).is_empty(), "{event:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_torrent_that_was_not_finished_completes_here() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let mut add = import.own();
    add.completed_at_ms = None;
    let job_id = service.import(add).await.unwrap();
    let view = view_once(service, job_id, |view| view.completed_at_ms.is_some()).await;
    assert_eq!(view.completed_at_ms, Some(EPOCH_MS));
    service.stop().await;
}

// An unfinished torrent the other client kept apart until it was finished
// goes where that client would have put it, with its last piece.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unfinished_torrent_moves_to_its_final_folder_with_its_last_piece() {
    let import = Import::new(MARKED).await;
    let Rig {
        service, db, dir, ..
    } = &import.rig;
    let foreign = import.dir.join("another.bin");
    write(&foreign, b"another torrent's");
    // Its second piece is still to come.
    write(&import.dir.join(MARKED[1]), &[0; 16_384]);
    let last = dir.path().join("done").join("tv");
    let last_text = last.to_string_lossy().into_owned();
    let mut add = import.add(marked());
    add.trackers = Vec::new();
    add.completed_at_ms = None;
    add.final_dir = ImportFinal::MovesTo(Location::local(&last));

    let job_id = service.import(add).await.unwrap();
    // Its files are checked.
    view_once(service, job_id, |view| {
        view.pieces.as_ref().is_some_and(|pieces| pieces.have == 2)
    })
    .await;
    let record = db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(record.move_to.as_deref(), Some(last_text.as_str()));
    assert_eq!(record.completed_at_ms, None);
    assert!(!last.exists(), "the move makes it");
    assert!(import.dir.join("set/a.bin").exists());

    service.resume(job_id).await.unwrap();
    let whole: Vec<u8> = content().into_iter().flat_map(|(_, bytes)| bytes).collect();
    fetch_pieces(service, job_id, &whole, Some(&[1]), |_| {}).await;
    view_once(service, job_id, |view| {
        view.files_dir.as_deref() == Some(last_text.as_str())
    })
    .await;
    assert_eq!(named(&last), expected(&OWN));
    for (name, (_, bytes)) in OWN.iter().zip(content()) {
        assert_eq!(std::fs::read(last.join(name)).unwrap(), bytes, "{name}");
    }
    assert_eq!(named(&import.dir), ["another.bin"]);
    assert_eq!(std::fs::read(&foreign).unwrap(), b"another torrent's");

    let record = db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(record.files_dir.as_deref(), Some(last_text.as_str()));
    assert_eq!(record.save_path.as_deref(), Some(last_text.as_str()));
    assert_eq!(record.move_to, None);
    assert!(record.completed_at_ms.is_some());
    service.stop().await;
}

// A finished torrent whose files are not where the other client would have them
// goes there once its first check has found it whole. Its tracker hears nothing
// of that, then a start from zero and a stop, and no script hears any of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finished_torrent_found_whole_moves_to_its_final_folder() {
    let import = Import::new(MARKED).await;
    let Rig {
        service, db, dir, ..
    } = &import.rig;
    db.enable_queue_scripts_for_test(dir.path());
    let foreign = import.dir.join("another.bin");
    write(&foreign, b"another torrent's");
    let last = dir.path().join("done").join("tv");
    let last_text = last.to_string_lossy().into_owned();
    let mut add = import.add(marked());
    add.trackers = Vec::new();
    add.final_dir = ImportFinal::MovesTo(Location::local(&last));

    // Its move waits until its tracker is one it can announce to.
    let (reached, moving) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    service.inner.holds.moving.set(reached, released);
    let job_id = import.checked(add).await;
    moving.await.unwrap();
    let (url, mut heard) = super::cross_seed::hearing_tracker().await;
    tracked(service, job_id, &url).await;
    release.send(()).unwrap();
    let view = view_once(service, job_id, |view| {
        view.files_dir.as_deref() == Some(last_text.as_str()) && view.state != TorrentState::Moving
    })
    .await;
    assert_eq!(view.state, TorrentState::Paused);
    assert_eq!(view.pieces.unwrap().have, 3);
    assert!(heard.borrow().is_empty(), "the move is told to no tracker");

    assert_eq!(named(&last), expected(&OWN));
    for (name, (_, bytes)) in OWN.iter().zip(content()) {
        assert_eq!(std::fs::read(last.join(name)).unwrap(), bytes, "{name}");
    }
    assert_eq!(named(&import.dir), ["another.bin"]);
    assert_eq!(std::fs::read(&foreign).unwrap(), b"another torrent's");
    let record = db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(record.files_dir.as_deref(), Some(last_text.as_str()));
    assert_eq!(record.save_path.as_deref(), Some(last_text.as_str()));
    assert_eq!(record.move_to, None);
    assert_eq!(record.completed_at_ms, Some(COMPLETED_MS));
    assert_eq!(record.download_ends, 0);

    service.resume(job_id).await.unwrap();
    heard.wait_for(|heard| !heard.is_empty()).await.unwrap();
    announces_answered(service, job_id).await;
    service.stop().await;
    let heard = heard.borrow().clone();
    let lines: Vec<&str> = heard
        .iter()
        .map(|heard| heard.lines().next().unwrap())
        .collect();
    let [started, stopped] = lines[..] else {
        panic!("{lines:?}");
    };
    assert_eq!(Told::in_request(started), Told::Started, "{started}");
    for told in ["&uploaded=0&", "&downloaded=0&", "&left=0&"] {
        assert!(started.contains(told), "{told}: {started}");
    }
    assert_eq!(Told::in_request(stopped), Told::Stopped, "{stopped}");
    db.admitted_so_far().await;
    for event in [QueueEvent::TorrentAdded, QueueEvent::TorrentDownloaded] {
        assert!(db.queued_script_events(event).is_empty(), "{event:?}");
    }
}

// One its first check finds short stays, its move owed to the end of its
// download. One whose move cannot be made stays too, saying why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finished_torrent_that_cannot_move_stays_where_it_is() {
    for short in [true, false] {
        let import = Import::new(OWN).await;
        let Rig {
            service, db, dir, ..
        } = &import.rig;
        let last = dir.path().join("done");
        if short {
            std::fs::remove_file(import.dir.join("set/b.bin")).unwrap();
        } else {
            write(&last, b"in the way");
        }
        let before = listing(&import.dir);
        let mut add = import.own();
        add.trackers = Vec::new();
        add.final_dir = ImportFinal::MovesTo(Location::local(&last));
        let job_id = import.checked(add).await;
        if !short {
            // Why is shown as it seeds.
            service.resume(job_id).await.unwrap();
            view_once(service, job_id, |view| {
                view.state == TorrentState::Seeding && view.detail.is_some()
            })
            .await;
        }
        assert_eq!(listing(&import.dir), before, "short: {short}");
        assert_eq!(last.exists(), !short);
        // It waits for any move under way.
        service.stop().await;
        assert_eq!(last.exists(), !short);
        let record = db.get_torrent(job_id).unwrap().unwrap();
        assert_eq!(
            record.move_to.as_deref(),
            Some(last.to_string_lossy().as_ref())
        );
        assert_eq!(record.completed_at_ms.is_some(), !short);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_whose_final_folder_is_not_known_here_is_refused() {
    let import = Import::new(MARKED).await;
    let service = &import.rig.service;
    let before = listing(&import.dir);
    let mut add = import.add(marked());
    add.completed_at_ms = None;
    add.final_dir = ImportFinal::NotMapped;
    let look = service.import_look(add.clone()).await.unwrap();
    assert_eq!(look.folder, ImportFolder::Usable);
    assert_eq!(look.refusal, Some(ImportRefusal::FinalNotMapped));
    assert_eq!(
        service.import(add).await,
        Err(ImportRefusal::FinalNotMapped)
    );
    import.no_torrents().await;
    assert_eq!(listing(&import.dir), before);
    service.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_that_is_not_there_is_refused_and_not_made() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let missing = import.dir.join("gone");
    for (dir, folder, refusal) in [
        (
            Some(missing.clone()),
            ImportFolder::Missing,
            ImportRefusal::FolderMissing,
        ),
        (
            Some(import.dir.join("set/a.bin")),
            ImportFolder::NotAFolder,
            ImportRefusal::NotAFolder,
        ),
        (None, ImportFolder::NotMapped, ImportRefusal::NotMapped),
    ] {
        let mut add = import.own();
        add.files_dir = dir.map(Location::local);
        let look = service.import_look(add.clone()).await.unwrap();
        assert_eq!((look.folder, look.refusal), (folder, Some(refusal)));
        assert_eq!(service.import(add).await, Err(refusal));
        import.no_torrents().await;
    }
    assert!(!missing.exists());
    service.stop().await;
}

// Every name the other client added to is taken off, the file moved out of
// its folder for unwanted ones and that folder gone once empty. The bytes
// stay, and the torrent's own names need no entry of theirs but for their
// folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfinished_and_unwanted_files_get_their_own_names() {
    let import = Import::new(MARKED).await;
    let service = &import.rig.service;
    let before = listing(&import.dir);
    let look = service.import_look(import.add(marked())).await.unwrap();
    assert_eq!((look.files_found, look.unfinished_names), (3, 3));
    assert_eq!(listing(&import.dir), before);

    let job_id = import.checked(import.add(marked())).await;
    assert_eq!(named(&import.dir), expected(&OWN));
    assert!(!import.dir.join("set/.unwanted").exists());
    for (name, (_, bytes)) in OWN.iter().zip(content()) {
        assert_eq!(std::fs::read(import.dir.join(name)).unwrap(), bytes);
    }
    let renamed: Vec<(u32, String)> = (0..).zip(values(&OWN)).collect();
    assert_eq!(import.renamed(job_id).await, renamed);
    assert_eq!(
        service.torrent(job_id).await.unwrap().pieces.unwrap().have,
        3
    );

    // Sent again, it is the torrent that is here, and nothing moves.
    let after = listing(&import.dir);
    let again = service.import(import.add(marked())).await;
    assert_eq!(again, Err(ImportRefusal::AlreadyHere(job_id)));
    assert_eq!(listing(&import.dir), after);
    service.stop().await;
}

// The folder for unwanted files stays with a file no torrent lists in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unwanted_folder_that_holds_more_stays() {
    let import = Import::new(MARKED).await;
    write(&import.dir.join("set/.unwanted/other"), b"other");
    import.checked(import.add(marked())).await;
    let mut names = OWN.to_vec();
    names.push("set/.unwanted/other");
    assert_eq!(named(&import.dir), expected(&names));
    import.rig.service.stop().await;
}

// An import that ended between its renames and its row leaves clean names:
// the next takes them as they are.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn names_that_are_clean_already_are_taken_as_they_are() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let before = listing(&import.dir);
    let look = service.import_look(import.add(marked())).await.unwrap();
    assert_eq!((look.files_found, look.unfinished_names), (3, 0));
    let job_id = import.checked(import.add(marked())).await;
    assert_eq!(listing(&import.dir), before);
    assert_eq!(
        service.torrent(job_id).await.unwrap().pieces.unwrap().have,
        3
    );
    service.stop().await;
}

// A clean name with a file at it is never written over: the torrent is
// refused, and every file keeps its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clean_name_that_is_taken_refuses_every_rename() {
    let import = Import::new(MARKED).await;
    let service = &import.rig.service;
    write(&import.dir.join("set/sub/c.bin"), b"another");
    let before = listing(&import.dir);
    let refused = service.import(import.add(marked())).await;
    assert_eq!(refused, Err(ImportRefusal::NameTaken));
    assert_eq!(listing(&import.dir), before);
    import.no_torrents().await;
    service.stop().await;
}

// A rename that fails part way gives the files renamed before it their
// names back, and so does a torrent whose row cannot be written.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failure_part_way_gives_every_file_its_name_back() {
    use std::os::unix::fs::PermissionsExt;

    let import = Import::new(MARKED).await;
    let service = &import.rig.service;
    let sub = import.dir.join("set/sub");
    let allow = |mode| {
        std::fs::set_permissions(&sub, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    allow(0o555);
    let refused = service.import(import.add(marked())).await;
    allow(0o755);
    assert_eq!(refused, Err(ImportRefusal::RenameFailed));
    assert_eq!(named(&import.dir), expected(&MARKED));
    import.no_torrents().await;

    let seams = &service.inner.holds.seams;
    seams.insert_refused.store(true, Ordering::SeqCst);
    let refused = service.import(import.add(marked())).await;
    assert_eq!(refused, Err(ImportRefusal::Failed));
    assert_eq!(named(&import.dir), expected(&MARKED));
    import.no_torrents().await;
    assert!(import.rig.db.list_torrents().unwrap().is_empty());
    service.stop().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_to_rename_behind_a_link_is_refused() {
    let import = Import::new(MARKED).await;
    let service = &import.rig.service;
    let outside = import.rig.dir.path().join("outside");
    std::fs::rename(import.dir.join("set/sub"), &outside).unwrap();
    std::os::unix::fs::symlink(&outside, import.dir.join("set/sub")).unwrap();
    let refused = service.import(import.add(marked())).await;
    assert_eq!(refused, Err(ImportRefusal::LinkedPath));
    assert_eq!(named(&outside), ["c.bin.!qB"]);
    assert!(import.dir.join("set/a.bin.!qB").exists());
    import.no_torrents().await;
    service.stop().await;
}

// A file to rename that another torrent here has stays as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_another_torrent_has_is_not_renamed() {
    let import = Import::new(MARKED).await;
    let service = &import.rig.service;
    let [(_, bytes), ..] = content();
    let mut other = import.own();
    other.content = ImportContent::Metainfo {
        bytes: metainfo("other", &[("other", &bytes)], 16_384, false).into(),
        names: vec![Some(ImportName {
            on_disk: MARKED[0].to_owned(),
            clean: MARKED[0].to_owned(),
        })],
        priorities: Vec::new(),
    };
    import.checked(other).await;
    let refused = service.import(import.add(marked())).await;
    assert_eq!(refused, Err(ImportRefusal::SharedFile));
    assert_eq!(named(&import.dir), expected(&MARKED));
    service.stop().await;
}

// A name the other client gave a file is read in place, and one that leaves
// the folder is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renamed_file_is_read_under_its_name_and_one_outside_is_refused() {
    let names = ["set/a.bin", "moved/second.bin", "set/sub/c.bin"];
    let import = Import::new(names).await;
    let service = &import.rig.service;
    let outside = import.add([
        (names[0], names[0]),
        ("../second.bin", "../second.bin"),
        (names[2], names[2]),
    ]);
    assert_eq!(
        service.import(outside).await,
        Err(ImportRefusal::InvalidName)
    );

    let before = listing(&import.dir);
    let job_id = import.checked(import.add(same(names))).await;
    assert_eq!(listing(&import.dir), before);
    assert_eq!(
        service.torrent(job_id).await.unwrap().pieces.unwrap().have,
        3
    );
    let renamed: Vec<(u32, String)> = (0..).zip(values(&names)).collect();
    assert_eq!(import.renamed(job_id).await, renamed);
    service.stop().await;
}

// The files it was told to leave are left, and a level that is not known is
// not guessed at.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn file_priorities_come_over_and_an_unknown_one_is_refused() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let leveled = |level| {
        let mut add = import.own();
        if let ImportContent::Metainfo { priorities, .. } = &mut add.content {
            *priorities = vec![ImportPriority::High, level];
        }
        add
    };
    let unknown = leveled(ImportPriority::Unknown);
    let look = service.import_look(unknown.clone()).await.unwrap();
    assert_eq!(look.refusal, Some(ImportRefusal::UnknownFilePriority));
    let refused = service.import(unknown).await;
    assert_eq!(refused, Err(ImportRefusal::UnknownFilePriority));
    import.no_torrents().await;

    let job_id = import.checked(leveled(ImportPriority::Ignored)).await;
    let levels = import.rig.db.torrent_file_priorities(job_id).unwrap();
    use weaver_torrent::FilePriority::{High, Ignored};
    // Normal ones at the end are not kept.
    assert_eq!(levels, [High, Ignored]);
    service.stop().await;
}

// A magnet whose metadata never arrived is kept by its hash, stopped: it
// asks for nothing until it is started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_without_metadata_is_kept_stopped() {
    let import = Import::new(OWN).await;
    let service = &import.rig.service;
    let mut add = import.own();
    add.content = ImportContent::Unfetched {
        info_hash_v1: Some([7; 20]),
        info_hash_v2: None,
    };
    add.name = Some("waiting".to_owned());
    let look = service.import_look(add.clone()).await.unwrap();
    assert_eq!((look.size_bytes, look.refusal), (None, None));
    assert_eq!(look.name, "waiting");
    let job_id = service.import(add.clone()).await.unwrap();
    let record = import.rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(record.source, TorrentSource::Magnet);
    assert_eq!(record.completed_at_ms, None);
    assert_eq!(
        record.save_path,
        Some(import.dir.to_string_lossy().into_owned())
    );
    {
        let live = service.inner.live.lock().await;
        assert!(live[&job_id].attached.is_none());
        assert_eq!(live[&job_id].counters.uploaded_bytes, 98_304);
    }
    let again = service.import(add).await;
    assert_eq!(again, Err(ImportRefusal::AlreadyHere(job_id)));
    service.stop().await;
}

#[test]
fn a_goal_is_met_by_what_the_torrent_did_before() {
    let terms = |ratio, minutes, mode| Seeding {
        ratio_goal: ratio,
        seed_time_goal_minutes: minutes,
        mode,
        action: SeedingAction::Remove,
        ..Seeding::default()
    };
    let met = |terms: Seeding| {
        goal_with(&terms, &totals(), 49_152, EPOCH_MS).map(|goal| {
            assert_eq!(
                goal,
                ImportGoal {
                    met: goal.met,
                    action: SeedingAction::Remove
                }
            );
            goal.met
        })
    };
    // It sent twice what it holds, and seeded for an hour.
    assert_eq!(met(terms(None, None, SeedingGoalMode::Any)), None);
    assert_eq!(
        met(terms(Some(2.0), None, SeedingGoalMode::Any)),
        Some(true)
    );
    assert_eq!(
        met(terms(Some(2.5), None, SeedingGoalMode::Any)),
        Some(false)
    );
    assert_eq!(
        met(terms(Some(2.5), Some(60), SeedingGoalMode::Any)),
        Some(true)
    );
    assert_eq!(
        met(terms(Some(2.5), Some(60), SeedingGoalMode::All)),
        Some(false)
    );
}
