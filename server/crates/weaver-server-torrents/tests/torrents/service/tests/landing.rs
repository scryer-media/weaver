// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A complete torrent's move to its save folder outlives a stop, a restart
// and a failure, and a stop waits for the work on files that has begun.

use super::*;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::model::QueueEvent;
use crate::torrents::TorrentState;
use crate::torrents::status::{Engine, Observed};
use tokio::sync::oneshot;

fn data() -> Vec<u8> {
    (0..65_536u32).map(|at| (at % 233) as u8).collect()
}

// Where the torrent `show` of these tests downloads and is saved.
struct Places {
    job_id: JobId,
    folder: PathBuf,
    save: PathBuf,
}

impl Places {
    fn stored(&self, db: &Database) -> TorrentRecord {
        db.get_torrent(self.job_id).unwrap().unwrap()
    }

    // Its files in its download folder, its row there, its move owed.
    fn assert_owed(&self, db: &Database) {
        let stored = self.stored(db);
        let dir = self.folder.join("show");
        assert!(stored.completed_at_ms.is_some(), "it is complete");
        assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), data());
        assert_eq!(stored.storage_dir.as_deref(), dir.to_str());
        assert_eq!(stored.move_to.as_deref(), self.save.to_str());
    }

    // Its files in its save folder, its row there, nothing owed, and the
    // folder it downloaded in gone.
    fn assert_landed(&self, db: &Database) {
        self.assert_landed_as(db, "show");
    }

    // The same, in a folder there of the name `name`.
    fn assert_landed_as(&self, db: &Database, name: &str) {
        let stored = self.stored(db);
        let dir = self.save.join(name);
        assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), data());
        assert_eq!(stored.storage_dir.as_deref(), dir.to_str());
        assert_eq!(stored.move_to, None);
        assert!(!self.folder.exists(), "its download folder is gone");
    }
}

// `show`, added to download in the incomplete folder, short of every piece.
async fn downloading(service: &TorrentService, root: &Path) -> Places {
    let incomplete = root.join("incomplete");
    let mut settings = service.settings();
    settings.torrent.incomplete_dir = Some(incomplete.clone());
    service.set_settings(settings).await;
    let whole = data();
    let job_id = service
        .add_opened(AddRequest {
            category: Some("tv".into()),
            ..request(AddSource::Metainfo(metainfo(
                "show",
                &[("a.bin", &whole)],
                16_384,
                false,
            )))
        })
        .await
        .unwrap();
    Places {
        job_id,
        folder: incomplete.join(job_id.0.to_string()),
        save: root.join("complete").join("tv"),
    }
}

// Every piece of it fetched: its completion goes on from there by itself.
async fn fetched(service: &TorrentService, places: &Places) {
    fetch_pieces(service, places.job_id, &data(), None, |_| {}).await;
}

fn held(hold: &crate::torrents::service::Hold) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (reached, at) = oneshot::channel();
    let (release, released) = oneshot::channel();
    hold.set(reached, released);
    (at, release)
}

// A stop of `service` that has come to wait for the work on files.
async fn stopping(service: &TorrentService) -> tokio::task::JoinHandle<()> {
    let mut waited = service.inner.holds.seams.stops_waited.subscribe();
    let stopped = service.clone();
    let stop = tokio::spawn(async move { stopped.stop().await });
    waited.wait_for(|waited| *waited == 1).await.unwrap();
    assert!(!stop.is_finished(), "it waits for the work");
    stop
}

// The torrent's observed state once `wanted` holds of it.
pub(super) async fn seen(
    service: &TorrentService,
    job_id: JobId,
    wanted: impl Fn(&Live) -> bool,
) -> Observed {
    let mut published = service.inner.published.subscribe();
    loop {
        published.borrow_and_update();
        if let Some(torrent) = service.inner.live.lock().await.get(&job_id)
            && wanted(torrent)
        {
            return torrent.observed(Engine::Absent);
        }
        published.changed().await.unwrap();
    }
}

fn landed(torrent: &Live) -> bool {
    torrent.record.move_to.is_none() && torrent.moving.is_none()
}

fn ends(db: &Database) -> usize {
    db.queued_script_events(QueueEvent::TorrentDownloaded).len()
}

// A stop while a complete torrent moves to its save folder waits for the
// move, the delete of the folder it downloaded in and the event of its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_waits_for_a_complete_torrent_to_land() {
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let places = downloading(&rig.service, rig.dir.path()).await;
    let (moving, release) = held(&rig.service.inner.holds.moving);
    fetched(&rig.service, &places).await;
    moving.await.unwrap();

    let stop = stopping(&rig.service).await;
    places.assert_owed(&rig.db);
    assert_eq!(ends(&rig.db), 0, "its end is raised once it is there");
    release.send(()).unwrap();
    stop.await.unwrap();

    places.assert_landed(&rig.db);
    assert_eq!(ends(&rig.db), 1);
}

// A stop lets go of the files read for uploads, so a service started after it
// in the same process can move their folder on any host.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_lets_go_of_the_files_it_read() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let whole = data();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "show",
            &[("a.bin", &whole)],
            16_384,
            false,
        ))))
        .await
        .unwrap();
    fetch_every_piece(&rig.service, job_id, &whole).await;
    let read = upload_read(&rig.service, job_id).await.unwrap();
    assert_eq!(read, whole[..read.len()]);
    let store = {
        let live = rig.service.inner.live.lock().await;
        live[&job_id].store.clone().unwrap()
    };
    assert!(store.files().any_open(), "the read left its handle open");

    rig.service.stop().await;

    assert!(!store.files().any_open());
}

// Its session finished it and no settle completed it: a stop completes it,
// moves it and raises its end, so a start with torrents off reads it
// complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_completes_a_finished_torrent_no_settle_completed() {
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let places = downloading(&rig.service, rig.dir.path()).await;
    unsettled(&rig.service).await;
    fetched(&rig.service, &places).await;
    assert_eq!(places.stored(&rig.db).completed_at_ms, None);

    let again = super::settings::restarted_off(&rig).await;

    places.assert_landed(&rig.db);
    assert_eq!(places.stored(&rig.db).completed_at_ms, Some(EPOCH_MS));
    rig.db.admitted_so_far().await;
    assert_eq!(ends(&rig.db), 1);
    let (state, _, _, status) = super::settings::shown_off(&again, places.job_id).await;
    assert_eq!(
        (state, status),
        (TorrentState::Stopped, crate::jobs::JobStatus::Complete)
    );
    again.stop().await;
    assert_eq!(ends(&rig.db), 1);
}

// One with every piece whose unpacking has not ended is not completed by a
// stop: the next start with torrents on goes on with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_does_not_complete_a_torrent_still_unpacking() {
    let archive: &[u8] = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            unpack: Some(true),
            ..request(AddSource::Metainfo(metainfo(
                "packed",
                &[("set.rar", archive)],
                1024,
                false,
            )))
        })
        .await
        .unwrap();
    unsettled(&rig.service).await;
    fetch_every_piece(&rig.service, job_id, archive).await;
    {
        let live = rig.service.inner.live.lock().await;
        let torrent = &live[&job_id];
        assert!(torrent.download_over() && torrent.unpacking());
        assert!(torrent.store.as_ref().unwrap().tee().is_some());
    }

    rig.service.stop().await;

    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.completed_at_ms, None);
    assert!(!stored.unpack_over);
    rig.db.admitted_so_far().await;
    assert_eq!(ends(&rig.db), 0);
}

// The process ends while the move has begun and no file has moved: the next
// start moves the torrent, deletes the folder it downloaded in, and raises
// the end of its download, which was never raised.
#[test]
fn a_start_lands_what_a_run_that_ended_left_owed() {
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("weaver.db");
    let key = crate::persistence::encryption::EncryptionKey::generate();
    // The database as a run opens it, from its file.
    let open = || {
        let mut db = Database::open(&path).unwrap();
        db.set_encryption_key(key.clone());
        db.enable_queue_scripts_for_test(dir.path());
        db
    };
    let service = |db: &Database| {
        let routes = Arc::new(FakeRoutes::default());
        service_on(db, dir.path(), &routes, job_env(), set_clock())
    };

    let first = runtime();
    let (places, unreleased) = first.block_on(async {
        let db = open();
        let service = service(&db);
        service.open().await.unwrap();
        let places = downloading(&service, dir.path()).await;
        let (moving, unreleased) = held(&service.inner.holds.moving);
        fetched(&service, &places).await;
        moving.await.unwrap();
        places.assert_owed(&db);
        assert_eq!(ends(&db), 0);
        (places, unreleased)
    });
    drop(first);
    drop(unreleased);

    runtime().block_on(async {
        let db = open();
        places.assert_owed(&db);
        let service = service(&db);
        service.open().await.unwrap();
        let raised = db
            .queued_script_events_once(QueueEvent::TorrentDownloaded, 1)
            .await;
        assert_eq!(raised.len(), 1);
        service.stop().await;
        // The run that ended had made the folder it was to move to, and no
        // row says so: an empty folder that may be anyone's keeps its name.
        places.assert_landed_as(&db, &format!("show.#{}", places.job_id.0));
        assert_eq!(ends(&db), 1);
    });
}

// A move that cannot be made leaves the torrent complete and seeding where
// it is, saying why, its move owed and the end of its download raised. The
// next start moves it, and does not raise that end again; the start after
// that owes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_that_fails_is_made_at_the_next_start() {
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let places = downloading(&rig.service, rig.dir.path()).await;
    // A file where the category's folder goes.
    std::fs::create_dir_all(places.save.parent().unwrap()).unwrap();
    std::fs::write(&places.save, b"in the way").unwrap();
    fetched(&rig.service, &places).await;
    let observed = seen(&rig.service, places.job_id, |torrent| {
        torrent.move_failed.is_some()
    })
    .await;
    assert!(
        matches!(observed.move_failed, Some(ActionError::Invalid(_))),
        "{observed:?}"
    );
    let shown = rig.service.torrent(places.job_id).await.unwrap();
    assert_eq!(shown.state, TorrentState::Seeding);
    assert_eq!(
        shown.detail_words(),
        observed.move_failed.map(|error| error.to_string())
    );
    rig.service.stop().await;
    places.assert_owed(&rig.db);
    assert_eq!(ends(&rig.db), 1);

    std::fs::remove_file(&places.save).unwrap();
    for _ in 0..2 {
        let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
        again.open().await.unwrap();
        let observed = seen(&again, places.job_id, landed).await;
        assert_eq!(observed.move_failed, None);
        again.stop().await;
        places.assert_landed(&rig.db);
        assert_eq!(ends(&rig.db), 1, "its end was raised before the stop");
    }
}

// A move whose row cannot be written is undone: the torrent's folder is
// back where it was, as its row says, and the move is owed still.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_folders_move_that_cannot_be_recorded_puts_the_folder_back() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let places = downloading(&rig.service, rig.dir.path()).await;
    let seams = Arc::clone(&rig.service.inner.holds.seams);
    seams.move_record_fails.store(true, Ordering::Release);
    fetched(&rig.service, &places).await;
    let observed = seen(&rig.service, places.job_id, |torrent| {
        torrent.move_failed.is_some()
    })
    .await;
    assert!(
        matches!(observed.move_failed, Some(ActionError::State(_))),
        "{observed:?}"
    );
    assert!(!seams.move_record_fails.load(Ordering::Acquire));
    places.assert_owed(&rig.db);
    assert!(
        !places.save.join("show").exists(),
        "its claim is given back"
    );
    rig.service.stop().await;

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.open().await.unwrap();
    seen(&again, places.job_id, landed).await;
    again.stop().await;
    places.assert_landed(&rig.db);
}

// A location asked for of a complete torrent takes the place of the move it
// still owes: the next start leaves it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_location_asked_for_ends_the_move_a_complete_torrent_owes() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let places = downloading(&rig.service, rig.dir.path()).await;
    std::fs::create_dir_all(places.save.parent().unwrap()).unwrap();
    std::fs::write(&places.save, b"in the way").unwrap();
    fetched(&rig.service, &places).await;
    seen(&rig.service, places.job_id, |torrent| {
        torrent.move_failed.is_some()
    })
    .await;
    let elsewhere = rig.dir.path().join("elsewhere");
    rig.service
        .set_location(places.job_id, elsewhere.to_string_lossy().into_owned())
        .await
        .unwrap();
    let asked = Places {
        save: elsewhere,
        ..places
    };
    asked.assert_landed(&rig.db);
    rig.service.stop().await;
    std::fs::remove_file(rig.dir.path().join("complete/tv")).unwrap();

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.open().await.unwrap();
    again.stop().await;
    asked.assert_landed(&rig.db);
}

// A stop while a file is renamed waits for the rename: the file and its row
// have the new name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_waits_for_a_rename() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let before = files_under(&dir);
    let (renaming, release) = held(&rig.service.inner.holds.renaming);
    let service = rig.service.clone();
    let renamed = tokio::spawn(async move { service.rename_file(job_id, 0, "set/b.bin").await });
    renaming.await.unwrap();

    let stop = stopping(&rig.service).await;
    assert_eq!(files_under(&dir), before);
    release.send(()).unwrap();
    stop.await.unwrap();
    assert_eq!(files_under(&dir), [dir.join("set/b.bin")]);
    assert_eq!(
        rig.db.torrent_file_names(job_id).unwrap(),
        [(0, "set/b.bin".to_owned())].into()
    );
    renamed.await.unwrap().unwrap();
}

// A stop while a torrent is removed with its files waits for the removal:
// its files are gone and its row is in history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_waits_for_a_removal_with_files() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let (deleting, release) = held(&rig.service.inner.holds.deleting);
    let service = rig.service.clone();
    let removed = tokio::spawn(async move { service.remove(job_id, true).await });
    deleting.await.unwrap();

    let stop = stopping(&rig.service).await;
    assert_ne!(files_under(&dir), Vec::<PathBuf>::new());
    release.send(()).unwrap();
    stop.await.unwrap();
    assert!(!dir.exists(), "its folder is gone");
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    removed.await.unwrap().unwrap();
}

// Once the service stops, a move, a rename and a removal are refused, each
// alone and in a batch, and nothing on disk or in the row changes, though
// other work is still waited for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn work_on_files_asked_for_after_a_stop_began_is_refused() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (other, _) = with_every_piece_of(&rig, "other", 2).await;
    let (job_id, dir) = with_every_piece(&rig).await;
    let before = files_under(&dir);
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    let (moving, release) = held(&rig.service.inner.holds.moving);
    let service = rig.service.clone();
    let elsewhere = rig
        .dir
        .path()
        .join("elsewhere")
        .to_string_lossy()
        .into_owned();
    let to = elsewhere.clone();
    let moved = tokio::spawn(async move { service.set_location(other, to).await });
    moving.await.unwrap();
    let stop = stopping(&rig.service).await;

    let service = &rig.service;
    let refused = ActionError::Stopping;
    assert_eq!(
        service.set_location(job_id, elsewhere.clone()).await,
        Err(refused.clone())
    );
    assert_eq!(
        service.rename_file(job_id, 0, "set/b.bin").await,
        Err(refused.clone())
    );
    assert_eq!(service.remove(job_id, true).await, Err(refused.clone()));
    assert_eq!(
        service
            .set_location_many_as(
                weaver_server_auth::auth::CallerScope::Admin,
                &[job_id],
                &elsewhere,
            )
            .await[&job_id],
        Err(refused.clone())
    );
    assert_eq!(
        service.remove_many(&[(job_id, true)], true).await[&job_id],
        Err(refused)
    );
    release.send(()).unwrap();
    stop.await.unwrap();
    moved.await.unwrap().unwrap();
    assert_eq!(files_under(&dir), before);
    let after = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(after.storage_dir, stored.storage_dir);
}

// The torrent's completion, come while another move of its files is under
// way: its landing waits for that move, nothing raised yet.
async fn landing_held(service: &TorrentService) {
    let mut waiting = service.inner.holds.seams.landings_held.subscribe();
    waiting.wait_for(|held| *held == 1).await.unwrap();
}

// The save path `job_id` is shown by.
async fn save_path(service: &TorrentService, job_id: JobId) -> PathBuf {
    PathBuf::from(service.torrent(job_id).await.unwrap().paths().0)
}

// A torrent that completes while a file of it is renamed lands once the
// rename ends, in the same run, and its end is raised then, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_landing_waits_for_a_rename_under_way_and_follows_it() {
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let mut raised = rig.service.inner.finished.subscribe();
    let places = downloading(&rig.service, rig.dir.path()).await;
    let (renaming, release) = held(&rig.service.inner.holds.renaming);
    let (service, job_id) = (rig.service.clone(), places.job_id);
    let renamed = tokio::spawn(async move { service.rename_file(job_id, 0, "set/b.bin").await });
    renaming.await.unwrap();
    fetched(&rig.service, &places).await;
    landing_held(&rig.service).await;
    places.assert_owed(&rig.db);
    assert_eq!(ends(&rig.db), 0, "its end is raised once it is there");

    release.send(()).unwrap();
    renamed.await.unwrap().unwrap();
    let queued = rig
        .db
        .queued_script_events_once(QueueEvent::TorrentDownloaded, 1)
        .await;
    assert_eq!(
        queued[0].cwd, places.save,
        "raised where its files then are"
    );
    let there = places.save.join("show");
    let stored = places.stored(&rig.db);
    assert_eq!(stored.storage_dir.as_deref(), there.to_str());
    assert_eq!(stored.move_to, None);
    rig.service.stop().await;
    assert_eq!(files_under(&there), [there.join("set/b.bin")]);
    assert_eq!(std::fs::read(there.join("set/b.bin")).unwrap(), data());
    assert!(!places.folder.exists(), "its download folder is gone");
    assert_eq!(ends(&rig.db), 1);
    raised.recv().await.unwrap();
    assert!(raised.is_empty(), "raised once");
}

// The same while its folder is renamed, which moves its directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_landing_waits_for_a_folders_rename_and_follows_it() {
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let mut raised = rig.service.inner.finished.subscribe();
    let places = downloading(&rig.service, rig.dir.path()).await;
    let (moving, release) = held(&rig.service.inner.holds.moving);
    let (service, job_id) = (rig.service.clone(), places.job_id);
    let renamed = tokio::spawn(async move {
        service
            .rename_root_folder_as(
                weaver_server_auth::auth::CallerScope::Admin,
                job_id,
                "other",
            )
            .await
    });
    moving.await.unwrap();
    fetched(&rig.service, &places).await;
    landing_held(&rig.service).await;
    places.assert_owed(&rig.db);
    assert_eq!(ends(&rig.db), 0);

    release.send(()).unwrap();
    renamed.await.unwrap().unwrap();
    rig.db
        .queued_script_events_once(QueueEvent::TorrentDownloaded, 1)
        .await;
    rig.service.stop().await;
    places.assert_landed_as(&rig.db, "other");
    assert_eq!(ends(&rig.db), 1);
    raised.recv().await.unwrap();
    assert!(raised.is_empty(), "raised once");
}

// `show` with a second file, unwanted: complete without it, and its move to
// its save folder failed, so it is owed still.
async fn owed_short_of_a_file(rig: &Rig) -> (Places, Vec<u8>) {
    let mut settings = rig.service.settings();
    let incomplete = rig.dir.path().join("incomplete");
    settings.torrent.incomplete_dir = Some(incomplete.clone());
    rig.service.set_settings(settings).await;
    let (first, second) = (data(), vec![7_u8; 16_384]);
    let job_id = rig
        .service
        .add_opened(AddRequest {
            category: Some("tv".into()),
            ..request(AddSource::Metainfo(metainfo(
                "show",
                &[("a.bin", &first), ("b.bin", &second)],
                16_384,
                false,
            )))
        })
        .await
        .unwrap();
    let places = Places {
        job_id,
        folder: incomplete.join(job_id.0.to_string()),
        save: rig.dir.path().join("complete").join("tv"),
    };
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Ignored)])
        .await
        .unwrap();
    std::fs::create_dir_all(places.save.parent().unwrap()).unwrap();
    std::fs::write(&places.save, b"in the way").unwrap();
    let whole = [first, second].concat();
    fetch_pieces(&rig.service, job_id, &whole, Some(&[0, 1, 2, 3]), |_| {}).await;
    seen(&rig.service, job_id, |torrent| {
        torrent.move_failed.is_some()
    })
    .await;
    (places, whole)
}

// A torrent that completes again while the location an operator asked for
// is moved to: that move is the one it owed, so it is over with it, and the
// new end of its download is raised after it, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_landing_waits_for_an_operators_move_and_is_over_with_it() {
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let (places, whole) = owed_short_of_a_file(&rig).await;
    rig.db
        .queued_script_events_once(QueueEvent::TorrentDownloaded, 1)
        .await;
    let mut raised = rig.service.inner.finished.subscribe();
    let elsewhere = rig.dir.path().join("elsewhere");
    let (moving, release) = held(&rig.service.inner.holds.moving);
    let (service, job_id) = (rig.service.clone(), places.job_id);
    let to = elsewhere.to_string_lossy().into_owned();
    let moved = tokio::spawn(async move { service.set_location(job_id, to).await });
    moving.await.unwrap();
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Normal)])
        .await
        .unwrap();
    seen(&rig.service, job_id, |torrent| !torrent.complete()).await;
    fetch_pieces(&rig.service, job_id, &whole, Some(&[4]), |_| {}).await;
    landing_held(&rig.service).await;
    places.assert_owed(&rig.db);
    assert!(raised.is_empty(), "the new end is not raised yet");

    release.send(()).unwrap();
    moved.await.unwrap().unwrap();
    raised.recv().await.unwrap();
    rig.service.stop().await;
    let asked = Places {
        save: elsewhere.clone(),
        ..places
    };
    asked.assert_landed(&rig.db);
    assert_eq!(
        std::fs::read(elsewhere.join("show/b.bin")).unwrap(),
        whole[65_536..]
    );
    assert!(raised.is_empty(), "raised once");
    // The queue holds a job's last end only.
    rig.db.admitted_so_far().await;
    let queued = rig.db.queued_script_events(QueueEvent::TorrentDownloaded);
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].cwd, elsewhere);
}

// The service stops while the landing waits: the rename ends and nothing
// is begun after it, and the next start lands the torrent and raises its
// end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_landing_that_waits_when_the_service_stops_is_the_next_starts() {
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let raised = rig.service.inner.finished.subscribe();
    let places = downloading(&rig.service, rig.dir.path()).await;
    let (renaming, release) = held(&rig.service.inner.holds.renaming);
    let (service, job_id) = (rig.service.clone(), places.job_id);
    let renamed = tokio::spawn(async move { service.rename_file(job_id, 0, "b.bin").await });
    renaming.await.unwrap();
    fetched(&rig.service, &places).await;
    landing_held(&rig.service).await;
    let stop = stopping(&rig.service).await;
    release.send(()).unwrap();
    renamed.await.unwrap().unwrap();
    stop.await.unwrap();
    let stored = places.stored(&rig.db);
    let dir = places.folder.join("show");
    assert!(stored.completed_at_ms.is_some());
    assert_eq!(stored.storage_dir.as_deref(), dir.to_str());
    assert_eq!(stored.move_to.as_deref(), places.save.to_str());
    assert_eq!(files_under(&dir), [dir.join("b.bin")]);
    assert_eq!(ends(&rig.db), 0);
    assert!(raised.is_empty());

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.open().await.unwrap();
    rig.db
        .queued_script_events_once(QueueEvent::TorrentDownloaded, 1)
        .await;
    again.stop().await;
    let there = places.save.join("show");
    let stored = places.stored(&rig.db);
    assert_eq!(stored.storage_dir.as_deref(), there.to_str());
    assert_eq!(stored.move_to, None);
    assert_eq!(files_under(&there), [there.join("b.bin")]);
    assert!(!places.folder.exists());
    assert_eq!(ends(&rig.db), 1);
}

// A torrent that completes while its unpacked files are placed beside its
// own lands once they are, with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_landing_waits_for_the_placing_of_unpacked_files() {
    let archive: &[u8] = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let mut raised = rig.service.inner.finished.subscribe();
    let mut settings = rig.service.settings();
    settings.torrent.incomplete_dir = Some(rig.dir.path().join("incomplete"));
    rig.service.set_settings(settings).await;
    let job_id = rig
        .service
        .add_opened(AddRequest {
            category: Some("tv".into()),
            ..request(AddSource::Metainfo(metainfo(
                "set",
                &[("set.rar", archive)],
                128,
                false,
            )))
        })
        .await
        .unwrap();
    let (reached, placing) = oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let mut reached = Some(reached);
    *locked(&rig.service.inner.holds.seams.output_meets) = Some(Box::new(move |_: &Location| {
        if let Some(reached) = reached.take() {
            reached.send(()).unwrap();
            released.recv().unwrap();
        }
    }));
    fetch_pieces(&rig.service, job_id, archive, None, |_| {}).await;
    placing.await.unwrap();
    // The settle that placed them completes it once they are; one that
    // comes while they are placed is this.
    rig.service.completed_as_told(job_id).await;
    assert_eq!(
        *rig.service
            .inner
            .holds
            .seams
            .landings_held
            .subscribe()
            .borrow(),
        1
    );
    assert_eq!(ends(&rig.db), 0);
    release.send(()).unwrap();
    rig.db
        .queued_script_events_once(QueueEvent::TorrentDownloaded, 1)
        .await;
    rig.service.stop().await;
    let there = rig.dir.path().join("complete").join("tv").join("set");
    // A folder lists its files in no order.
    let mut landed = files_under(&there);
    landed.sort();
    assert_eq!(landed, [there.join("set.rar"), there.join("small.txt")]);
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.storage_dir.as_deref(), there.to_str());
    assert_eq!(stored.move_to, None);
    assert!(
        !rig.dir
            .path()
            .join(format!("incomplete/{}", job_id.0))
            .exists()
    );
    assert_eq!(ends(&rig.db), 1);
    raised.recv().await.unwrap();
    assert!(raised.is_empty(), "raised once");
}

// A location given to a torrent still downloading in its incomplete folder,
// alone or in a batch, moves nothing: it is where the torrent is shown to
// be saved from then, and where it lands once complete, and nowhere else.
async fn a_location_is_where_it_lands(batch: bool) {
    use weaver_server_auth::auth::CallerScope;
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let mut raised = rig.service.inner.finished.subscribe();
    let places = downloading(&rig.service, rig.dir.path()).await;
    let job_id = places.job_id;
    let service = &rig.service;
    assert_eq!(save_path(service, job_id).await, places.save);
    fetch_pieces(service, job_id, &data(), Some(&[0, 1]), |_| {}).await;
    let before = places.stored(&rig.db);
    let files = files_under(&places.folder);
    let content = service.torrent(job_id).await.unwrap().paths().1;
    let set = |to: String| async move {
        if batch {
            service
                .set_location_many_as(CallerScope::Admin, &[job_id], &to)
                .await
                .remove(&job_id)
                .unwrap()
        } else {
            service
                .set_location_as(CallerScope::Admin, job_id, to)
                .await
        }
    };

    // One that is no absolute path, or cannot be made, changes nothing.
    let in_the_way = rig.dir.path().join("in-the-way");
    std::fs::write(&in_the_way, b"a file").unwrap();
    for refused in [
        "elsewhere".to_owned(),
        in_the_way.join("under").to_string_lossy().into_owned(),
    ] {
        assert!(matches!(set(refused).await, Err(ActionError::Invalid(_))));
        assert_eq!(places.stored(&rig.db).move_to, before.move_to);
        assert_eq!(save_path(service, job_id).await, places.save);
    }

    let elsewhere = rig.dir.path().join("elsewhere");
    set(elsewhere.to_string_lossy().into_owned()).await.unwrap();
    let stored = places.stored(&rig.db);
    assert_eq!(stored.move_to.as_deref(), elsewhere.to_str());
    assert_eq!(stored.storage_dir, before.storage_dir);
    assert_eq!(stored.save_path, before.save_path, "where it downloads");
    assert_eq!(stored.completed_at_ms, None);
    assert_eq!(files_under(&places.folder), files, "no file moved");
    assert_eq!(files_under(&elsewhere), Vec::<PathBuf>::new());
    let shown = service.torrent(job_id).await.unwrap();
    assert_eq!(
        shown.paths(),
        (elsewhere.to_string_lossy().into_owned(), content)
    );

    fetch_pieces(service, job_id, &data(), Some(&[2, 3]), |_| {}).await;
    rig.db
        .queued_script_events_once(QueueEvent::TorrentDownloaded, 1)
        .await;
    assert_eq!(save_path(service, job_id).await, elsewhere);
    rig.service.stop().await;
    assert!(!places.save.exists(), "it never was where it was to go");
    let asked = Places {
        save: elsewhere,
        ..places
    };
    asked.assert_landed(&rig.db);
    assert_eq!(ends(&rig.db), 1);
    raised.recv().await.unwrap();
    assert!(raised.is_empty(), "raised once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_location_given_while_downloading_is_where_the_torrent_lands() {
    a_location_is_where_it_lands(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_location_given_in_a_batch_while_downloading_is_where_the_torrent_lands() {
    a_location_is_where_it_lands(true).await;
}
