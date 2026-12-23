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
        save: root.join("complete/tv"),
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
async fn seen(service: &TorrentService, job_id: JobId, wanted: impl Fn(&Live) -> bool) -> Observed {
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
        shown.detail,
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
