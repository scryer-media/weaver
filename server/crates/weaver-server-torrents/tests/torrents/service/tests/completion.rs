// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A finished torrent goes through the owners a finished NZB job goes
// through: its history and the archives of what it wrote.

use super::*;
use crate::history::delete_queue::HistoryDeleteQueueQueries;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryInternalQueries;
use crate::history::queries::HistoryQueries;
use crate::jobs::model::HistoryStatus;
use crate::jobs::repository::JobsRepositoryQueries;
use crate::operations::async_ops::OperationsAsyncOpsQueries;
use crate::persistence::WriteLabel;
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceLiveHeldPathsInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::persistence::{FolderRecord, OwedMove};
use crate::torrents::queries::TorrentsInternalQueries;
use crate::torrents::queries::TorrentsQueries;
use crate::torrents::service::cause::InvalidCause;
use weaver_server_disk::store::Location;
use weaver_server_torrent_store::torrents::relocate::Carried;

// A torrent removed while the database's disk has no room for its history
// row is not lost: its row is kept by the owner that keeps an NZB job's
// archive, the torrent's row with it, and the job reaches history once a
// pass writes it, the torrent leaving the torrents in the same write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_history_row_the_disk_has_no_room_for_waits_and_is_written() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let files: [(&str, &[u8]); 1] = [("ember.mkv", &[0x5a_u8; 300])];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "ember", &files, 128, false,
        ))))
        .await
        .unwrap();
    let retired = rig.service.retired();
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    rig.service.remove(job_id, false).await.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    assert_eq!(rig.db.kept_archive_jobs(), [job_id]);
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_none());
    assert!(
        rig.db.get_torrent(job_id).unwrap().is_some(),
        "kept with it"
    );
    assert_eq!(*retired.borrow(), 0, "not yet in history");

    let mut retired = retired;
    rig.db.retry_kept_archives(0);
    assert_eq!(
        heard.recv().await,
        Some(ArchiveNews::LetGo {
            job_id,
            written: true
        })
    );
    retired.wait_for(|retired| *retired >= 1).await.unwrap();
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(history.status, HistoryStatus::Cancelled);
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    assert!(rig.db.kept_archive_jobs().is_empty());
    rig.service.stop().await;
}

// A torrent removed while the database's disk has no room for its history
// row stays in the queue as an NZB job's retiring row does, with the
// disk-space wait, until the row is written; it then leaves the queue for
// the finished jobs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removed_torrent_whose_history_waits_shows_the_disk_space_wait() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    let queue = queue();
    let state = queue.state().clone();
    rig.service.publish_to(queue);
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let files: [(&str, &[u8]); 1] = [("ember.mkv", &[0x5a_u8; 300])];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "ember", &files, 128, false,
        ))))
        .await
        .unwrap();
    let mut retired = rig.service.retired();
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    rig.service.remove(job_id, false).await.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    // The tick publishes the torrents as they stand, and the retiring one
    // with them.
    rig.service.tick().await;
    let listed = state.list_jobs();
    let row = listed
        .iter()
        .find(|job| job.job_id == job_id)
        .expect("the retiring torrent stays in the queue");
    assert_eq!(
        row.download_wait_reason
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some(crate::jobs::wait_reason::WaitCode::DiskSpace.as_str())
    );

    rig.db.retry_kept_archives(0);
    assert_eq!(
        heard.recv().await,
        Some(ArchiveNews::LetGo {
            job_id,
            written: true
        })
    );
    retired.wait_for(|retired| *retired >= 1).await.unwrap();
    // Once, among the finished jobs, with no wait.
    let listed = state.list_jobs();
    let rows: Vec<_> = listed.iter().filter(|job| job.job_id == job_id).collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].download_wait_reason, None);
    rig.service.stop().await;
}

// A server stopped while a removed torrent's history row still waits for
// room: the next start archives the torrent with that row, as it archives
// an NZB job left terminal in the active table, and it does not come back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_whose_history_still_waits_at_a_stop_is_archived_by_the_next_start() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let files: [(&str, &[u8]); 1] = [("ember.mkv", &[0x5a_u8; 300])];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "ember", &files, 128, false,
        ))))
        .await
        .unwrap();
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    rig.service.remove(job_id, false).await.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    rig.service.stop().await;
    assert!(rig.db.get_torrent(job_id).unwrap().is_some());
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_none());

    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let recovered = crate::operations::recover_server_state(
        &rig.db,
        &data,
        &Location::local(rig.dir.path().join("work")),
    )
    .await
    .unwrap();
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(history.status, HistoryStatus::Cancelled);
    assert_eq!(history.name, "ember");
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    assert!(
        recovered
            .initial_history
            .iter()
            .any(|job| job.job_id == job_id)
    );
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    restarted.open().await.unwrap();
    assert!(restarted.torrent(job_id).await.is_none());
    restarted.stop().await;
}

// A torrent's unpacking folder carries its job's marker, and while the
// torrent's row stands it is live to every sweep: the start-up sweep of
// the intermediate folder, the staging sweep's recorded jobs, the failed
// sweep's page, and a history delete. None of them takes it, though a
// failed history row for the same job names it.
#[tokio::test]
async fn a_live_torrents_unpacking_folder_is_taken_by_no_sweep() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let files: [(&str, &[u8]); 1] = [("ember.mkv", &[0x5a_u8; 300])];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "ember", &files, 128, false,
        ))))
        .await
        .unwrap();
    rig.service.stop().await;
    assert!(rig.db.get_torrent(job_id).unwrap().is_some());

    let work = rig.dir.path().join("work");
    let unpacking = crate::jobs::working_dir::own_named_dir(
        &Location::local(&work),
        &format!("torrent-{}", job_id.0),
        job_id,
    );
    crate::jobs::working_dir::claim_named_working_dir(&Location::local(&work), &unpacking, job_id)
        .unwrap();
    std::fs::write(unpacking.join("set.part1.rar"), b"held").unwrap();
    rig.db
        .insert_job_history(&crate::JobHistoryRow {
            output_share: None,
            failure: None,
            job_id: job_id.0,
            job_hash: None,
            name: "ember".to_owned(),
            status: HistoryStatus::Failed,
            failure_cause: None,
            error_message: Some("unpacking failed".to_owned()),
            total_bytes: 300,
            downloaded_bytes: 300,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: Some(unpacking.display().to_string()),
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            protocol: crate::jobs::Protocol::Torrent,
            archived_at: None,
        })
        .unwrap();

    assert!(rig.db.recorded_job_ids().unwrap().contains(&job_id.0));
    assert!(
        rig.db
            .failed_job_history_page(i64::MAX, None, 50)
            .unwrap()
            .iter()
            .all(|(_, id, _)| *id != job_id),
        "the failed sweep passes a live torrent"
    );
    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    crate::operations::recover_server_state(&rig.db, &data, &Location::local(&work))
        .await
        .unwrap();
    assert!(
        unpacking.join("set.part1.rar").exists(),
        "the start keeps it"
    );

    let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
        &rig.db,
        &Location::local(&work),
        &[],
        std::collections::BTreeSet::from([job_id]),
        true,
        weaver_server_composition::DuplicateIdentityOnDelete::Forget,
    )
    .await;
    outcome.unwrap();
    assert!(deleted.contains(&job_id), "the history row goes");
    assert!(
        unpacking.join("set.part1.rar").exists(),
        "a history delete keeps it"
    );
    assert!(rig.db.get_torrent(job_id).unwrap().is_some());
}

// A torrent removed without its files lists them with its history row, and
// an archive from history takes exactly those: a file the torrent did not
// write, in the same folder, stays, and so does the folder its row records.
// The list goes with the row when the row is deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archive_of_a_removed_torrent_takes_exactly_the_files_it_listed() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let mut written = files_under(&dir);
    written.sort();
    let mine = dir.join("mine.txt");
    std::fs::write(&mine, b"not the torrent's").unwrap();
    rig.service.remove(job_id, false).await.unwrap();
    rig.service.stop().await;
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());

    let listed = rig.db.job_history_files(&[job_id]).unwrap();
    let mut paths: Vec<PathBuf> = listed[&job_id]
        .iter()
        .inspect(|file| assert!(!file.whole, "{file:?}"))
        .map(|file| PathBuf::from(&file.path))
        .collect();
    paths.sort();
    assert_eq!(paths, written);

    let work = rig.dir.path().join("work");
    let archived = crate::history::delete_files::archive_history(
        &rig.db,
        &Location::local(&work),
        &[],
        std::collections::BTreeSet::from([job_id]),
        5,
        50,
    )
    .await
    .unwrap();
    assert_eq!(
        archived[&job_id].outcome,
        crate::ArchiveHistoryOutcome::Archived,
        "{:?}",
        archived[&job_id].message
    );
    assert_eq!(files_under(&dir), vec![mine.clone()]);
    assert!(dir.is_dir(), "the folder its row records stays");
    assert_eq!(
        rig.db
            .get_job_history(job_id.0)
            .unwrap()
            .unwrap()
            .archived_at,
        Some(5)
    );

    let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
        &rig.db,
        &Location::local(&work),
        &[],
        std::collections::BTreeSet::from([job_id]),
        false,
        weaver_server_composition::DuplicateIdentityOnDelete::Forget,
    )
    .await;
    outcome.unwrap();
    assert!(deleted.contains(&job_id));
    assert!(rig.db.job_history_files(&[job_id]).unwrap().is_empty());
    assert!(mine.exists());
}

// A history delete with files of a removed torrent takes what it listed,
// as an archive does, and leaves what it did not write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_history_delete_with_files_of_a_removed_torrent_takes_what_it_listed() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let mine = dir.join("mine.txt");
    std::fs::write(&mine, b"not the torrent's").unwrap();
    rig.service.remove(job_id, false).await.unwrap();
    rig.service.stop().await;

    let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
        &rig.db,
        &Location::local(rig.dir.path().join("work")),
        &[],
        std::collections::BTreeSet::from([job_id]),
        true,
        weaver_server_composition::DuplicateIdentityOnDelete::Forget,
    )
    .await;
    outcome.unwrap();
    assert!(deleted.contains(&job_id));
    assert_eq!(files_under(&dir), vec![mine]);
    assert!(rig.db.job_history_files(&[job_id]).unwrap().is_empty());
}

// What a history row lists is removed only under the folder the row
// records: a path elsewhere, one that climbs out of it through `..`, a
// relative one, and the folder itself are never touched, and those that are
// there are not managed. A listed folder
// goes whole only when the list says it was made whole.
#[test]
fn a_listed_path_outside_its_folder_is_never_removed() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("torrent");
    std::fs::create_dir_all(dir.join("made/inner")).unwrap();
    std::fs::create_dir_all(dir.join("own")).unwrap();
    std::fs::write(dir.join("own/a.bin"), b"a").unwrap();
    std::fs::write(dir.join("made/inner/b.bin"), b"b").unwrap();
    std::fs::create_dir_all(dir.join("folder")).unwrap();
    std::fs::write(dir.join("folder/c.bin"), b"c").unwrap();
    let outside = root.path().join("outside.bin");
    std::fs::write(&outside, b"o").unwrap();
    let listed = |path: &Path, whole: bool| HistoryFile {
        path: path.to_string_lossy().into_owned(),
        whole,
    };
    let files = [
        listed(&dir.join("own/a.bin"), false),
        listed(&dir.join("made"), true),
        listed(&dir.join("folder"), false),
        listed(&outside, false),
        listed(&dir.join("../outside.bin"), false),
        listed(Path::new("outside.bin"), false),
        listed(&dir, true),
    ];
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), JobId(1))
        .unwrap();
    let removal = remove_history_files(
        JobId(1),
        &Location::local(root.path().join("work")),
        &Location::local(&dir),
        &Location::local(&dir),
        &files,
        &LiveHeld::default(),
        &Default::default(),
    );
    assert_eq!(removal.removed, 2, "the two under it that were there");
    assert_eq!(
        removal.not_managed,
        vec![root.path().to_path_buf()],
        "what it lists outside its folder is left, and said"
    );
    assert!(!dir.join("own").exists(), "its emptied folder goes with it");
    assert!(!dir.join("made").exists());
    assert!(
        dir.join("folder/c.bin").exists(),
        "a folder listed as a file stays"
    );
    assert!(outside.exists());
    assert!(dir.is_dir());
}

// A list past one statement's binds is written whole, in chunks, with its
// row: none of it is lost and the row is there once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_history_files_list_past_the_bind_limit_is_written_whole() {
    let rig = rig(set_clock());
    let job_id = JobId(7);
    let row = crate::JobHistoryRow {
        output_share: None,
        failure: None,
        job_id: job_id.0,
        job_hash: None,
        name: "many".to_owned(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 1,
        downloaded_bytes: 1,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: Some("/data/many".to_owned()),
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: Default::default(),
        server_attribution: None,
        protocol: crate::jobs::Protocol::Torrent,
        archived_at: None,
    };
    let count = 32_766 / 3 + 5;
    let files: Vec<HistoryFile> = (0..count)
        .map(|n| HistoryFile {
            path: format!("/data/many/{n:05}.bin"),
            whole: false,
        })
        .collect();
    let (written, _) = rig
        .db
        .queue_torrent_history(
            job_id,
            row.clone(),
            crate::jobs::model::CopiedHistoryStatus::from(row.status),
            false,
            files,
            None,
        )
        .unwrap();
    written.await.unwrap();
    assert_eq!(
        rig.db.job_history_files(&[job_id]).unwrap()[&job_id].len(),
        count
    );
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_some());
}

// An archive from history of a torrent's entry, by its job.
pub(super) async fn archive(rig: &Rig, job_id: JobId) -> crate::ArchiveHistoryResult {
    crate::history::delete_files::archive_history(
        &rig.db,
        &Location::local(rig.dir.path().join("work")),
        &[],
        std::collections::BTreeSet::from([job_id]),
        5,
        50,
    )
    .await
    .unwrap()
    .remove(&job_id)
    .unwrap()
}

// A history delete of a torrent's entry, with its files when `files`.
async fn delete_entry(rig: &Rig, job_id: JobId, files: bool) {
    let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
        &rig.db,
        &Location::local(rig.dir.path().join("work")),
        &[],
        std::collections::BTreeSet::from([job_id]),
        files,
        weaver_server_composition::DuplicateIdentityOnDelete::Forget,
    )
    .await;
    outcome.unwrap();
    assert!(deleted.contains(&job_id));
}

// A torrent removed with its files and added again lands in the folder the
// first one had, which now carries the new job's marker: an archive or a
// delete with files of the first one's entry takes none of the new one's
// files, and says the folder is not its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_entry_of_a_torrent_removed_with_its_files_takes_nothing_of_the_same_torrent_added_again()
 {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (old, dir) = with_every_piece(&rig).await;
    rig.service.remove(old, true).await.unwrap();
    assert!(
        rig.db.job_history_files(&[old]).unwrap().is_empty(),
        "it lists nothing its removal took"
    );
    let (new, again) = with_every_piece(&rig).await;
    assert_ne!(new, old);
    assert_eq!(again, dir);
    let files = files_under(&dir);

    let archived = archive(&rig, old).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::NotManaged,
        "{:?}",
        archived.message
    );
    assert_eq!(files_under(&dir), files);
    delete_entry(&rig, old, true).await;
    assert_eq!(files_under(&dir), files);
    assert!(rig.service.torrent(new).await.is_some());
    rig.service.stop().await;
}

// Retention that deletes entries with their files queues the first one's
// entry for its delete with files, and that delete takes nothing of the
// same torrent added again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retention_with_files_of_a_removed_torrents_entry_takes_nothing_of_the_one_added_again() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (old, dir) = with_every_piece(&rig).await;
    rig.service.remove(old, true).await.unwrap();
    let (_, again) = with_every_piece(&rig).await;
    assert_eq!(again, dir);
    let files = files_under(&dir);

    let with_files = Some(crate::bandwidth::PruneFiles { delete_files: true });
    rig.db
        .prune_history(with_files, with_files, with_files)
        .await
        .unwrap();
    let mut queued = Vec::new();
    for operation in rig.db.list_history_delete_operations(true).unwrap() {
        for target in rig
            .db
            .list_history_delete_operation_targets(operation.id, operation.delete_files)
            .unwrap()
        {
            queued.push((target.target_id, operation.delete_files));
        }
    }
    assert!(queued.contains(&(old.0, true)), "{queued:?}");
    for (job_id, files) in queued {
        delete_entry(&rig, JobId(job_id), files).await;
    }
    assert_eq!(files_under(&dir), files);
    rig.service.stop().await;
}

// A torrent removed keeping its files, and the same torrent added again at
// a save path over that folder: the new one takes the folder over, and the
// first one's entry takes none of the files the new one seeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_entry_of_a_torrent_removed_keeping_its_files_takes_nothing_of_one_added_over_them() {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let (old, dir) = with_every_piece(&rig).await;
    rig.service.remove(old, false).await.unwrap();
    let save = dir.parent().unwrap().to_path_buf();
    let (new, view) = seeding_placed(
        &rig,
        plain("set", 1),
        Placement {
            save_path: Some(save.to_string_lossy().into_owned()),
            ..Placement::default()
        },
    )
    .await;
    assert_eq!(
        view.storage_dir.as_deref(),
        Some(dir.to_string_lossy().as_ref())
    );
    let files = files_under(&dir);
    assert_ne!(files, Vec::<PathBuf>::new());

    let archived = archive(&rig, old).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::NotManaged,
        "{:?}",
        archived.message
    );
    assert_eq!(files_under(&dir), files);
    delete_entry(&rig, old, true).await;
    assert_eq!(files_under(&dir), files);
    assert!(rig.service.torrent(new).await.is_some());
    rig.service.stop().await;
}

// A torrent removed keeping its files, and another seeding one of them in
// place: an archive of the first one's entry takes its other files and
// leaves the one the live torrent holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_leaves_a_file_a_live_torrent_seeds_in_the_removed_ones_folder() {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let shared = [1_u8; 3000];
    let other = [2_u8; 3000];
    let whole: Vec<u8> = shared.iter().chain(other.iter()).copied().collect();
    let first = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set",
            &[("set/a.bin", &shared), ("set/b.bin", &other)],
            1000,
            false,
        ))))
        .await
        .unwrap();
    fetch_every_piece(&rig.service, first, &whole).await;
    let dir = PathBuf::from(
        rig.service
            .torrent(first)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    rig.service.remove(first, false).await.unwrap();
    let inner = dir.join("set");
    assert!(inner.join("a.bin").exists() && inner.join("b.bin").exists());

    let (seeder, _) = seeding_placed(
        &rig,
        metainfo("a.bin", &[("a.bin", &shared)], 1000, false),
        Placement {
            save_path: Some(inner.to_string_lossy().into_owned()),
            layout: Some(ContentLayout::Original),
            ..Placement::default()
        },
    )
    .await;

    let archived = archive(&rig, first).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::Archived,
        "{:?}",
        archived.message
    );
    assert_eq!(std::fs::read(inner.join("a.bin")).unwrap(), shared);
    assert!(!inner.join("b.bin").exists());
    assert!(rig.service.torrent(seeder).await.is_some());
    rig.service.stop().await;
}

// An archive of the entry of a torrent that still seeds removes nothing and
// is not stamped: its files are the live torrent's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archive_of_a_live_torrents_entry_is_not_managed_and_not_stamped() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    rig.db
        .insert_job_history(&crate::JobHistoryRow {
            output_share: None,
            failure: None,
            job_id: job_id.0,
            job_hash: None,
            name: "set".to_owned(),
            status: HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: 3000,
            downloaded_bytes: 3000,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: Some(dir.display().to_string()),
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            protocol: crate::jobs::Protocol::Torrent,
            archived_at: None,
        })
        .unwrap();
    let files = files_under(&dir);

    let archived = archive(&rig, job_id).await;
    assert_eq!(archived.outcome, crate::ArchiveHistoryOutcome::NotManaged);
    assert_eq!(archived.archived_at, None);
    assert_eq!(
        rig.db
            .get_job_history(job_id.0)
            .unwrap()
            .unwrap()
            .archived_at,
        None
    );
    assert_eq!(files_under(&dir), files);
    rig.service.stop().await;
}

// A torrent laid out with no folder of its own downloads into a shared save
// path, into a folder that was there before it, and none is made for it: an
// archive of its entry takes the file it lists there and the folder that
// empties. A file beside it stays, and so does the save path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archive_of_a_torrent_in_a_shared_folder_takes_its_files_there() {
    let data = [7_u8; 3000];
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(save.join("sub")).unwrap();
    std::fs::write(save.join("notes.txt"), b"notes").unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(save.to_string_lossy().into_owned()),
                layout: Some(ContentLayout::NoSubfolder),
                ..Placement::default()
            },
            ..request(AddSource::Metainfo(metainfo(
                "placed",
                &[("sub/a.bin", &data)],
                1000,
                false,
            )))
        })
        .await
        .unwrap();
    fetch_every_piece(&rig.service, job_id, &data).await;
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.storage_dir, None);
    assert!(names_in(&rig.dir.path().join("complete")).is_empty());
    assert_eq!(std::fs::read(save.join("sub/a.bin")).unwrap(), data);
    rig.service.remove(job_id, false).await.unwrap();
    assert!(
        rig.db.job_history_files(&[job_id]).unwrap()[&job_id]
            .iter()
            .any(|file| Path::new(&file.path) == save.join("sub/a.bin")),
        "its entry lists the file it wrote"
    );

    let archived = archive(&rig, job_id).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::Archived,
        "{:?}",
        archived.message
    );
    assert!(!save.join("sub").exists(), "emptied, it goes");
    assert_eq!(files_under(&save), vec![save.join("notes.txt")]);
    rig.service.stop().await;
}

// A removal with files stopped before it ran, of a torrent in a shared save
// path, finished at the next start: its files go, and the save path stays,
// with a file no torrent lists or with nothing left in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_finished_at_the_next_start_leaves_the_shared_folder() {
    let data = [7_u8; 3000];
    for beside in [true, false] {
        let rig = rig(set_clock());
        rig.service.open().await.unwrap();
        let save = rig.dir.path().join("flat");
        std::fs::create_dir_all(&save).unwrap();
        if beside {
            std::fs::write(save.join("notes.txt"), b"notes").unwrap();
        }
        let job_id = rig
            .service
            .add_opened(AddRequest {
                placement: Placement {
                    save_path: Some(save.to_string_lossy().into_owned()),
                    layout: Some(ContentLayout::NoSubfolder),
                    ..Placement::default()
                },
                ..request(AddSource::Metainfo(metainfo(
                    "placed",
                    &[("sub/a.bin", &data)],
                    1000,
                    false,
                )))
            })
            .await
            .unwrap();
        fetch_every_piece(&rig.service, job_id, &data).await;
        assert!(save.join("sub/a.bin").is_file());
        rig.service.stop().await;
        rig.db.mark_torrent_retiring(job_id, true).unwrap();
        let (db, work) = (rig.db.clone(), Location::local(rig.dir.path().join("work")));
        let finished = tokio::task::spawn_blocking(move || finish_retiring(&db, &work))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(finished.len(), 1);
        assert!(save.is_dir());
        let left: &[&str] = if beside { &["notes.txt"] } else { &[] };
        assert_eq!(names_in(&save), left);
    }
}

// Two torrents set straight into one save path, each over a file of its
// names that was there before it. A removal of the first with its files, and
// a history delete with files of its entry after a removal that kept them,
// take the files it lists and the folders that empties, whoever made them;
// the other's files in the same folder, a file no torrent lists and the save
// path stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_file_a_torrent_lists_goes_whoever_made_it() {
    for live in [true, false] {
        let rig = rig(set_clock());
        on_loopback(&rig.routes);
        rig.service.open().await.unwrap();
        let save = rig.dir.path().join("flat");
        std::fs::create_dir_all(save.join("sub/deep")).unwrap();
        let (mine, theirs) = ([1_u8; 3000], [2_u8; 3000]);
        std::fs::write(save.join("sub/a.bin"), mine).unwrap();
        std::fs::write(save.join("sub/deep/b.bin"), mine).unwrap();
        std::fs::write(save.join("sub/c.bin"), theirs).unwrap();
        std::fs::write(save.join("notes.txt"), b"notes").unwrap();
        let placement = || Placement {
            save_path: Some(save.to_string_lossy().into_owned()),
            layout: Some(ContentLayout::NoSubfolder),
            ..Placement::default()
        };
        let (first, _) = seeding_placed(
            &rig,
            metainfo(
                "first",
                &[("sub/a.bin", &mine), ("sub/deep/b.bin", &mine)],
                1000,
                false,
            ),
            placement(),
        )
        .await;
        let (second, _) = seeding_placed(
            &rig,
            metainfo("second", &[("sub/c.bin", &theirs)], 1000, false),
            placement(),
        )
        .await;

        if live {
            rig.service.remove(first, true).await.unwrap();
        } else {
            rig.service.remove(first, false).await.unwrap();
            assert!(save.join("sub/a.bin").exists());
            delete_entry(&rig, first, true).await;
        }
        let mut left = files_under(&save);
        left.sort();
        assert_eq!(left, [save.join("notes.txt"), save.join("sub/c.bin")]);
        assert!(!save.join("sub/deep").exists(), "emptied, it goes");
        assert!(rig.service.torrent(second).await.is_some());

        // With nothing else in it, the save path is emptied and stays.
        std::fs::remove_file(save.join("notes.txt")).unwrap();
        if live {
            rig.service.remove(second, true).await.unwrap();
        } else {
            rig.service.remove(second, false).await.unwrap();
            delete_entry(&rig, second, true).await;
        }
        assert_eq!(files_under(&save), Vec::<PathBuf>::new());
        assert!(save.is_dir() && !save.join("sub").exists());
        rig.service.stop().await;
    }
}

// A torrent removed before it had every piece, its files kept in a save
// path of others': its entry records no folder for them, and a history
// delete with files takes the ones it lists and nothing beside them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_history_delete_of_an_unfinished_torrent_takes_what_it_lists_in_a_shared_folder() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(save.join("first")).unwrap();
    std::fs::write(save.join("first/a.bin"), b"there before").unwrap();
    std::fs::write(save.join("notes.txt"), b"notes").unwrap();
    let files: [(&str, &[u8]); 2] = [("first/a.bin", &[1; 3000]), ("other/b.bin", &[2; 3000])];
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            placement: Placement {
                save_path: Some(save.to_string_lossy().into_owned()),
                layout: Some(ContentLayout::NoSubfolder),
                ..Placement::default()
            },
            ..request(AddSource::Metainfo(metainfo("set", &files, 1000, false)))
        })
        .await
        .unwrap();
    std::fs::create_dir_all(save.join("other")).unwrap();
    std::fs::write(save.join("other/b.bin"), b"part").unwrap();
    rig.service.remove(job_id, false).await.unwrap();
    delete_entry(&rig, job_id, true).await;
    assert_eq!(files_under(&save), vec![save.join("notes.txt")]);
    assert!(!save.join("first").exists() && !save.join("other").exists());
    rig.service.stop().await;
}

// A torrent's own folder that was there before it, and carries no marker,
// goes with the last file in it; one that still holds a file no torrent
// lists stays with it. A removal stopped before it ran, finished at the next
// start, takes the same. A delete with files of its entry takes its files
// and leaves the folder, empty: an entry's folder may be one the torrent
// shared, and only a marker says it was not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_folder_there_before_the_torrent_goes_once_its_files_empty_it() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum By {
        Removal,
        Start,
        Entry,
    }
    let ways = [By::Removal, By::Start, By::Entry];
    for (by, beside) in ways.into_iter().flat_map(|by| [(by, false), (by, true)]) {
        let (metainfo, data) = placed_torrent();
        let rig = rig(set_clock());
        on_loopback(&rig.routes);
        rig.service.open().await.unwrap();
        let save = rig.dir.path().join("placed-here");
        let own = save.join("placed");
        std::fs::create_dir_all(&own).unwrap();
        std::fs::write(own.join("a.bin"), &data).unwrap();
        if beside {
            std::fs::write(own.join("notes.txt"), b"notes").unwrap();
        }
        let (job_id, _) = seeding_placed(
            &rig,
            metainfo,
            Placement {
                save_path: Some(save.to_string_lossy().into_owned()),
                ..Placement::default()
            },
        )
        .await;
        match by {
            By::Removal => {
                rig.service.remove(job_id, true).await.unwrap();
                rig.service.stop().await;
            }
            By::Start => {
                rig.service.stop().await;
                rig.db.mark_torrent_retiring(job_id, true).unwrap();
                let (db, work) = (rig.db.clone(), rig.dir.path().join("work"));
                let finished = tokio::task::spawn_blocking(move || {
                    finish_retiring(&db, &Location::local(&work))
                })
                .await
                .unwrap()
                .unwrap();
                assert_eq!(finished.len(), 1);
            }
            By::Entry => {
                rig.service.remove(job_id, false).await.unwrap();
                delete_entry(&rig, job_id, true).await;
                rig.service.stop().await;
            }
        }
        assert!(!own.join("a.bin").exists(), "{by:?}");
        assert_eq!(own.join("notes.txt").exists(), beside, "{by:?}");
        assert_eq!(own.exists(), beside || by == By::Entry, "{by:?}");
        assert!(save.is_dir(), "the save path stays");
    }
}

// A listed file under a link inside the torrent's folder stays, and so does
// what the link points at.
#[cfg(unix)]
#[test]
fn a_listed_file_under_a_linked_folder_stays() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("torrent");
    let elsewhere = root.path().join("elsewhere");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::write(elsewhere.join("a.bin"), b"a").unwrap();
    std::fs::write(dir.join("b.bin"), b"b").unwrap();
    std::os::unix::fs::symlink(&elsewhere, dir.join("linked")).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), JobId(1))
        .unwrap();
    let listed = |path: PathBuf| HistoryFile {
        path: path.to_string_lossy().into_owned(),
        whole: false,
    };
    let removal = remove_history_files(
        JobId(1),
        &Location::local(root.path().join("work")),
        &Location::local(&dir),
        &Location::local(&dir),
        &[listed(dir.join("linked/a.bin")), listed(dir.join("b.bin"))],
        &LiveHeld::default(),
        &Default::default(),
    );
    assert_eq!(removal.removed, 1);
    assert!(elsewhere.join("a.bin").exists());
    assert!(!dir.join("b.bin").exists());
    assert!(dir.join("linked").exists());
}

// A torrent removed keeping its files keeps its unpacking folder with its
// entry: the start-up sweep of the intermediate folder leaves it, and an
// archive of the entry takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removed_torrents_kept_unpacking_folder_outlives_the_start_up_sweep() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let files: [(&str, &[u8]); 1] = [("ember.mkv", &[0x5a_u8; 300])];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "ember", &files, 128, false,
        ))))
        .await
        .unwrap();
    let work = rig.dir.path().join("work");
    let unpacking = unpacking_dir(&Location::local(&work), job_id);
    crate::jobs::working_dir::claim_named_working_dir(&Location::local(&work), &unpacking, job_id)
        .unwrap();
    std::fs::write(unpacking.join("set.part1.rar"), b"kept").unwrap();
    rig.service.remove(job_id, false).await.unwrap();
    rig.service.stop().await;
    assert!(
        rig.db.job_history_files(&[job_id]).unwrap()[&job_id]
            .iter()
            .any(|file| file.whole && *file.path == unpacking.to_string()),
        "its entry lists it"
    );

    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    crate::operations::recover_server_state(&rig.db, &data, &Location::local(&work))
        .await
        .unwrap();
    assert!(
        unpacking.join("set.part1.rar").exists(),
        "the start keeps it"
    );

    let archived = archive(&rig, job_id).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::Archived,
        "{:?}",
        archived.message
    );
    assert!(!unpacking.exists(), "the archive takes it");
}

// A start whose archive of a retiring torrent fails leaves that one
// retiring, never live, and archives the others; the next run shows it
// waiting and writes it through the kept archives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retiring_torrent_the_start_could_not_archive_is_shown_and_written_later() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let mut kept = Vec::new();
    for (name, byte) in [("ember", 0x5a_u8), ("ash", 0x3c_u8)] {
        let bytes = [byte; 300];
        let file = format!("{name}.mkv");
        let files: [(&str, &[u8]); 1] = [(&file, &bytes)];
        let job_id = rig
            .service
            .add_opened(request(AddSource::Metainfo(metainfo(
                name, &files, 128, false,
            ))))
            .await
            .unwrap();
        crate::persistence::connection::ARCHIVE_REFUSED
            .lock()
            .unwrap()
            .push_back(crate::StateError::OutOfSpace(
                crate::persistence::NoRoom::Full,
            ));
        rig.service.remove(job_id, false).await.unwrap();
        assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
        kept.push(job_id);
    }
    rig.service.stop().await;
    let (refused, archived) = (kept[0], kept[1]);

    crate::torrents::persistence::RETIRING_REFUSED
        .lock()
        .unwrap()
        .push(refused);
    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    crate::operations::recover_server_state(
        &rig.db,
        &data,
        &Location::local(rig.dir.path().join("work")),
    )
    .await
    .unwrap();
    crate::torrents::persistence::RETIRING_REFUSED
        .lock()
        .unwrap()
        .clear();
    assert!(rig.db.get_torrent(archived).unwrap().is_none());
    assert!(rig.db.get_job_history(archived.0).unwrap().is_some());
    assert!(
        rig.db.get_torrent(refused).unwrap().is_some(),
        "it stays retiring"
    );
    assert!(rig.db.get_job_history(refused.0).unwrap().is_none());

    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    let queue = queue();
    let state = queue.state().clone();
    restarted.publish_to(queue);
    let mut retired = restarted.retired();
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    restarted.open().await.unwrap();
    // The first run's kept rows are still in this database's memory, as a
    // new process's would not be: the retry lets the first run's go first.
    while heard.recv().await.expect("the writer's news") != ArchiveNews::Kept(refused) {}
    assert!(restarted.torrent(refused).await.is_none(), "never live");
    restarted.tick().await;
    let listed = state.list_jobs();
    let row = listed
        .iter()
        .find(|job| job.job_id == refused)
        .expect("shown while it waits");
    assert_eq!(
        row.download_wait_reason
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some(crate::jobs::wait_reason::WaitCode::DiskSpace.as_str())
    );

    rig.db.retry_kept_archives(0);
    while heard.recv().await.expect("the writer's news")
        != (ArchiveNews::LetGo {
            job_id: refused,
            written: true,
        })
    {}
    retired.wait_for(|retired| *retired >= 1).await.unwrap();
    assert!(rig.db.get_torrent(refused).unwrap().is_none());
    assert_eq!(
        rig.db.get_job_history(refused.0).unwrap().unwrap().status,
        HistoryStatus::Cancelled
    );
    restarted.stop().await;
}

// A history row of `protocol` for `job_id`, delivered to `dir`.
pub(super) fn history_row(
    job_id: JobId,
    dir: &Path,
    protocol: crate::jobs::Protocol,
) -> crate::JobHistoryRow {
    crate::JobHistoryRow {
        output_share: None,
        failure: None,
        job_id: job_id.0,
        job_hash: None,
        name: "set".to_owned(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 3000,
        downloaded_bytes: 3000,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: Some(dir.display().to_string()),
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: Default::default(),
        server_attribution: None,
        protocol,
        archived_at: None,
    }
}

// A torrent removed keeping its files, and another seeding one of them in
// place through the folder spelled as `spell` spells it: an archive of the
// first one's entry takes its other files and leaves the one the live
// torrent holds, whatever the spelling. Where the filesystem makes that
// spelling another folder (`same_place` false), the live torrent seeds a
// copy there, and the archive takes all of the first one's files.
async fn an_archive_leaves_what_a_torrent_seeds_through(
    spell: impl Fn(&Path) -> PathBuf,
    same_place: bool,
) {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let shared = [1_u8; 3000];
    let other = [2_u8; 3000];
    let whole: Vec<u8> = shared.iter().chain(other.iter()).copied().collect();
    let first = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set",
            &[("set/a.bin", &shared), ("set/b.bin", &other)],
            1000,
            false,
        ))))
        .await
        .unwrap();
    fetch_every_piece(&rig.service, first, &whole).await;
    let dir = PathBuf::from(
        rig.service
            .torrent(first)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    rig.service.remove(first, false).await.unwrap();
    let inner = dir.join("set");
    let spelled = spell(&inner);
    assert_ne!(spelled, inner);
    if !same_place {
        assert!(!spelled.exists(), "another folder");
        std::fs::create_dir_all(&spelled).unwrap();
        std::fs::write(spelled.join("a.bin"), shared).unwrap();
    }
    assert!(spelled.join("a.bin").exists());

    let (seeder, _) = seeding_placed(
        &rig,
        metainfo("a.bin", &[("a.bin", &shared)], 1000, false),
        Placement {
            save_path: Some(spelled.to_string_lossy().into_owned()),
            layout: Some(ContentLayout::NoSubfolder),
            ..Placement::default()
        },
    )
    .await;

    let archived = archive(&rig, first).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::Archived,
        "{:?}",
        archived.message
    );
    if same_place {
        assert_eq!(std::fs::read(inner.join("a.bin")).unwrap(), shared);
    } else {
        assert!(!inner.join("a.bin").exists(), "its own copy goes");
        assert_eq!(std::fs::read(spelled.join("a.bin")).unwrap(), shared);
    }
    assert!(!inner.join("b.bin").exists());
    assert!(rig.service.torrent(seeder).await.is_some());
    rig.service.stop().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_leaves_a_file_a_live_torrent_seeds_through_a_linked_folder() {
    an_archive_leaves_what_a_torrent_seeds_through(
        |inner| {
            let link = inner.parent().unwrap().parent().unwrap().join("linked-set");
            std::os::unix::fs::symlink(inner, &link).unwrap();
            link
        },
        true,
    )
    .await;
}

// Where the filesystem the test runs on ignores case, as told by that
// filesystem (a file made in one case found in the other), the other case
// is the same folder and its file stays; where it keeps case apart, it is
// another folder, and the archive takes the first torrent's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_leaves_a_file_a_live_torrent_seeds_through_another_case() {
    let probe = tempfile::tempdir().unwrap();
    std::fs::write(probe.path().join("case-probe"), b"").unwrap();
    let ignores_case = probe.path().join("CASE-PROBE").exists();
    an_archive_leaves_what_a_torrent_seeds_through(
        |inner| {
            let name = inner.file_name().unwrap().to_string_lossy().to_uppercase();
            inner.with_file_name(name)
        },
        ignores_case,
    )
    .await;
}

// A torrent added over a folder an NZB job delivered, whose marker names
// that job: the marker stays the NZB job's, so its entry's archive still
// takes the folder, and the torrent's own entry would not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_added_over_an_nzb_jobs_folder_leaves_it_the_nzb_jobs() {
    use crate::jobs::working_dir::{OutputDirOwner, output_dir_owner};
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let parent = rig.dir.path().join("complete");
    let dir = parent.join("set");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("movie.mkv"), b"nzb").unwrap();
    let nzb = JobId(9_000);
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), nzb).unwrap();
    rig.db
        .insert_job_history(&history_row(nzb, &dir, crate::jobs::Protocol::Nzb))
        .unwrap();
    let data = [3_u8; 3000];
    let job_id = rig
        .service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(parent.to_string_lossy().into_owned()),
                ..Placement::default()
            },
            paused: true,
            ..request(AddSource::Metainfo(metainfo(
                "set",
                &[("set/a.bin", &data), ("set/b.bin", &data)],
                1000,
                false,
            )))
        })
        .await
        .unwrap();
    assert_eq!(
        PathBuf::from(
            rig.service
                .torrent(job_id)
                .await
                .unwrap()
                .storage_dir
                .unwrap()
        ),
        dir
    );
    assert!(
        matches!(output_dir_owner(&Location::local(&dir)), Some(OutputDirOwner::Job(owner)) if owner == nzb),
        "the NZB job's marker stays"
    );
    rig.service.stop().await;

    let archived = archive(&rig, nzb).await;
    assert_eq!(
        archived.outcome,
        crate::ArchiveHistoryOutcome::Archived,
        "{:?}",
        archived.message
    );
    assert!(
        !dir.join("movie.mkv").exists(),
        "its archive takes its folder"
    );
}

// A removal whose mark the database refuses for a reason other than room
// fails, says so, and changes nothing: the torrent stays live with its
// files, its row unmarked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_whose_mark_is_refused_removes_nothing() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let files = files_under(&dir);
    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() =
        Some(crate::torrents::persistence::MarkRefusal::Failed);
    let removed = rig.service.remove(job_id, true).await;
    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() = None;
    let error = removed.expect_err("the removal fails");
    assert!(
        error.to_string().contains("could not be recorded"),
        "{error}"
    );
    assert_eq!(files_under(&dir), files, "nothing is deleted");
    assert!(rig.service.torrent(job_id).await.is_some(), "still live");
    assert!(rig.db.get_torrent(job_id).unwrap().is_some());
    assert_eq!(
        rig.db.torrent_rows().unwrap(),
        (vec![job_id], Vec::new()),
        "its row is not marked"
    );
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_none());
    rig.service.stop().await;
}

// A removal whose mark finds no room on the database's disk goes on, as a
// removal did before marks: its files go, and its history row waits for
// room through the kept archives and is written once there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_whose_mark_finds_no_room_goes_on() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let (job_id, dir) = with_every_piece(&rig).await;
    stored_complete(&rig, job_id).await;
    let mut retired = rig.service.retired();
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() =
        Some(crate::torrents::persistence::MarkRefusal::NoRoom);
    let removed = rig.service.remove(job_id, true).await;
    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() = None;
    removed.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    assert!(rig.service.torrent(job_id).await.is_none(), "not live");
    assert!(files_under(&dir).is_empty(), "its files went");
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_none());

    rig.db.retry_kept_archives(0);
    assert_eq!(
        heard.recv().await,
        Some(ArchiveNews::LetGo {
            job_id,
            written: true
        })
    );
    retired.wait_for(|retired| *retired >= 1).await.unwrap();
    assert_eq!(
        rig.db.get_job_history(job_id.0).unwrap().unwrap().status,
        HistoryStatus::Complete
    );
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    rig.service.stop().await;
}

// A removal with its files on a full disk: the mark lands first, the files
// go, then the history row finds no room, and the server stops. The next
// start archives it from its row, and it never comes back live to download
// again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_after_a_removals_files_went_brings_it_back_retiring() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let (job_id, dir) = with_every_piece(&rig).await;
    stored_complete(&rig, job_id).await;
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    rig.service.stop().await;
    assert!(files_under(&dir).is_empty(), "its files went");
    assert!(rig.db.get_torrent(job_id).unwrap().is_some());
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_none());

    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    crate::operations::recover_server_state(
        &rig.db,
        &data,
        &Location::local(rig.dir.path().join("work")),
    )
    .await
    .unwrap();
    assert_eq!(
        rig.db.get_job_history(job_id.0).unwrap().unwrap().status,
        HistoryStatus::Complete,
        "the status its row records"
    );
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    restarted.open().await.unwrap();
    assert!(restarted.torrent(job_id).await.is_none(), "never live");
    restarted.stop().await;
}

// A start whose read of the retiring torrents fails sweeps no folder of
// theirs: a retiring torrent's kept unpacking folder stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_that_cannot_read_the_retiring_torrents_keeps_their_unpacking_folders() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let files: [(&str, &[u8]); 1] = [("ember.mkv", &[0x5a_u8; 300])];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "ember", &files, 128, false,
        ))))
        .await
        .unwrap();
    let work = rig.dir.path().join("work");
    let unpacking = unpacking_dir(&Location::local(&work), job_id);
    crate::jobs::working_dir::claim_named_working_dir(&Location::local(&work), &unpacking, job_id)
        .unwrap();
    std::fs::write(unpacking.join("set.part1.rar"), b"kept").unwrap();
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    rig.service.remove(job_id, false).await.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    rig.service.stop().await;

    crate::torrents::persistence::RETIRING_READ_FAILS.store(true, Ordering::Relaxed);
    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let recovered =
        crate::operations::recover_server_state(&rig.db, &data, &Location::local(&work)).await;
    crate::torrents::persistence::RETIRING_READ_FAILS.store(false, Ordering::Relaxed);
    recovered.unwrap();
    assert!(
        unpacking.join("set.part1.rar").exists(),
        "the sweep leaves it"
    );
    assert!(
        rig.db.get_torrent(job_id).unwrap().is_some(),
        "still retiring"
    );
}

// A listed file under a link two folders down inside the torrent's folder
// stays, and so does what the link points at.
#[cfg(unix)]
#[test]
fn a_listed_file_under_a_link_two_folders_down_stays() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("torrent");
    let elsewhere = root.path().join("elsewhere");
    std::fs::create_dir_all(dir.join("a")).unwrap();
    std::fs::create_dir_all(elsewhere.join("c")).unwrap();
    std::fs::write(elsewhere.join("c/x.bin"), b"x").unwrap();
    std::fs::write(dir.join("a/own.bin"), b"o").unwrap();
    std::os::unix::fs::symlink(&elsewhere, dir.join("a/b")).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), JobId(1))
        .unwrap();
    let listed = |path: PathBuf, whole: bool| HistoryFile {
        path: path.to_string_lossy().into_owned(),
        whole,
    };
    let removal = remove_history_files(
        JobId(1),
        &Location::local(root.path().join("work")),
        &Location::local(&dir),
        &Location::local(&dir),
        &[
            listed(dir.join("a/b/c/x.bin"), false),
            listed(dir.join("a/b/c"), true),
            listed(dir.join("a/own.bin"), false),
        ],
        &LiveHeld::default(),
        &Default::default(),
    );
    assert_eq!(removal.removed, 1);
    assert!(elsewhere.join("c/x.bin").exists());
    assert!(!dir.join("a/own.bin").exists());
    assert!(dir.join("a/b").exists());
}

// A listed whole folder that is itself a link: the link may go, never what
// it points at.
#[cfg(unix)]
#[test]
fn a_listed_whole_folder_that_is_a_link_leaves_its_target() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("torrent");
    let elsewhere = root.path().join("elsewhere");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::write(elsewhere.join("x.bin"), b"x").unwrap();
    std::os::unix::fs::symlink(&elsewhere, dir.join("made")).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), JobId(1))
        .unwrap();
    remove_history_files(
        JobId(1),
        &Location::local(root.path().join("work")),
        &Location::local(&dir),
        &Location::local(&dir),
        &[HistoryFile {
            path: dir.join("made").to_string_lossy().into_owned(),
            whole: true,
        }],
        &LiveHeld::default(),
        &Default::default(),
    );
    assert!(elsewhere.join("x.bin").exists(), "its target stays whole");
}

// A recorded folder that is itself a link is not managed: nothing under it
// goes, and neither does what it points at.
#[cfg(unix)]
#[test]
fn a_recorded_folder_that_is_a_link_is_not_managed() {
    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("real");
    std::fs::create_dir_all(&real).unwrap();
    std::fs::write(real.join("a.bin"), b"a").unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&real), JobId(1))
        .unwrap();
    let dir = root.path().join("torrent");
    std::os::unix::fs::symlink(&real, &dir).unwrap();
    let removal = remove_history_files(
        JobId(1),
        &Location::local(root.path().join("work")),
        &Location::local(&dir),
        &Location::local(&dir),
        &[HistoryFile {
            path: dir.join("a.bin").to_string_lossy().into_owned(),
            whole: false,
        }],
        &LiveHeld::default(),
        &Default::default(),
    );
    assert_eq!(removal.removed, 0);
    assert_eq!(removal.not_managed, vec![dir.clone()]);
    assert!(real.join("a.bin").exists());
}

// A file also listed in a folder listed whole counts as removed when it is
// listed before the folder, and went with it when after; either way the files
// of other folders between them count.
#[test]
fn a_history_removal_counts_a_file_listed_before_its_whole_folder() {
    let removed = |order: [&str; 5]| {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("torrent");
        std::fs::create_dir_all(dir.join("made/in")).unwrap();
        std::fs::create_dir_all(dir.join("z")).unwrap();
        for file in ["made/a.bin", "made/in/b.bin", "top.bin", "z/c.bin"] {
            std::fs::write(dir.join(file), b"x").unwrap();
        }
        // With no marker its folder stays, and is not counted.
        let removal = remove_history_files(
            JobId(1),
            &Location::local(root.path().join("work")),
            &Location::local(&dir),
            &Location::local(&dir),
            &order.map(|name| HistoryFile {
                path: dir.join(name).to_string_lossy().into_owned(),
                whole: name == "made",
            }),
            &LiveHeld::default(),
            &Default::default(),
        );
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        removal.removed
    };
    let (a, b, top, c) = ("made/a.bin", "made/in/b.bin", "top.bin", "z/c.bin");
    assert_eq!(removed([a, b, "made", top, c]), 5);
    assert_eq!(removed([c, a, top, b, "made"]), 5);
    assert_eq!(removed([top, a, "made", b, c]), 4);
    assert_eq!(removed(["made", a, c, b, top]), 3);
}

// A removal of a history entry's files takes the hidden copies a move of
// its job left beside them, as a live removal does: a regular file under
// one of that job's own names, never another job's and never a folder of
// such a name. With them gone the folders empty and go.
#[test]
fn a_history_removal_sweeps_the_copies_its_jobs_moves_left() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("torrent");
    std::fs::create_dir_all(dir.join("a")).unwrap();
    std::fs::write(dir.join("a/own.bin"), b"o").unwrap();
    std::fs::write(dir.join("top.bin"), b"t").unwrap();
    let copy = |job, n| weaver_server_disk::runtime::fs::move_copy_name(job, n);
    std::fs::write(dir.join("a").join(copy(1, 0)), b"left").unwrap();
    std::fs::write(dir.join(copy(1, 3)), b"left").unwrap();
    std::fs::write(dir.join(copy(2, 0)), b"another job's").unwrap();
    std::fs::create_dir_all(dir.join(copy(1, 1))).unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&dir), JobId(1))
        .unwrap();
    let listed = |name: &str| HistoryFile {
        path: dir.join(name).to_string_lossy().into_owned(),
        whole: false,
    };
    let removal = remove_history_files(
        JobId(1),
        &Location::local(root.path().join("work")),
        &Location::local(&dir),
        &Location::local(&dir),
        &[listed("a/own.bin"), listed("top.bin")],
        &LiveHeld::default(),
        &Default::default(),
    );
    assert_eq!(removal.removed, 2);
    assert!(!dir.join("a").exists(), "emptied, it went");
    assert!(!dir.join(copy(1, 3)).exists());
    assert_eq!(
        std::fs::read(dir.join(copy(2, 0))).unwrap(),
        b"another job's"
    );
    assert!(dir.join(copy(1, 1)).is_dir());
}

// What `held_of` writes for a torrent whose files' top-level folder is
// `top`, over a folder already there as `on_disk`, as the history side
// reads it.
fn held_over(on_disk: &str, top: &str) -> (tempfile::TempDir, LiveHeld) {
    let base = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(base.path().join(on_disk)).unwrap();
    std::fs::write(base.path().join(on_disk).join("a.bin"), b"a").unwrap();
    let tops = std::collections::BTreeSet::from([top.to_owned()]);
    let written = held_of(base.path().to_str(), None, Some(&tops));
    let mut held = LiveHeld::default();
    for path in written.iter().map(|path| Location::from_text(path)) {
        held.above
            .extend(std::iter::successors(path.parent(), Location::parent));
        held.paths.insert(path);
    }
    (base, held)
}

// An adopted folder spelled `set` on disk, its metainfo naming it `Set`:
// where the filesystem ignores case it is the folder the torrent holds, as
// the filesystem spells it; where it keeps case apart, `Set` is another
// folder, and the one on disk is not held.
#[test]
fn an_adopted_top_level_name_in_another_case_is_held_where_case_is_ignored() {
    let (base, held) = held_over("set", "Set");
    let file = base.path().join("set").join("a.bin");
    let same = base.path().join("Set").exists();
    assert_eq!(held.holds(&Location::local(&file), false), same);
    assert_eq!(
        held.holds(&Location::local(base.path().join("set")), true),
        same
    );
}

// An adopted folder whose name is on disk decomposed (NFD), its metainfo
// naming it composed (NFC): where the filesystem finds one by the other it
// is the folder the torrent holds; where it keeps them apart, it is not.
#[test]
fn an_adopted_top_level_name_in_another_unicode_form_is_held_where_forms_are_one() {
    let (nfd, nfc) = ("e\u{301}te", "\u{e9}te");
    let (base, held) = held_over(nfd, nfc);
    let file = base.path().join(nfd).join("a.bin");
    let same = base.path().join(nfc).exists();
    assert_eq!(held.holds(&Location::local(&file), false), same);
    // And the other way about.
    let (base, held) = held_over(nfc, nfd);
    let file = base.path().join(nfc).join("a.bin");
    let same = base.path().join(nfd).exists();
    assert_eq!(held.holds(&Location::local(&file), false), same);
}

// A stop after a removal's mark landed and before anything of the torrent
// went (a crash between the two, the torrent's row marked and nothing
// else): the next start finishes the removal from the row. Asked with its
// files, its files and its unpacking folder go; kept, they stay, its kept
// unpacking folder listed on its history row so the start's sweep leaves
// it. Either way its history row is written from its torrents row, and it
// never comes back live.
async fn a_crash_after_the_mark_is_finished_at_the_next_start(delete_files: bool) {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let mut published = rig.service.inner.published.subscribe();
    let (job_id, dir) = with_every_piece(&rig).await;
    // Its row says it completed before the stop: the settle that writes
    // that runs on its own, and a stop ahead of it leaves a row the start
    // reads as cancelled.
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
    let files = files_under(&dir);
    let work = rig.dir.path().join("work");
    let unpacking = unpacking_dir(&Location::local(&work), job_id);
    crate::jobs::working_dir::claim_named_working_dir(&Location::local(&work), &unpacking, job_id)
        .unwrap();
    std::fs::write(unpacking.join("set.part1.rar"), b"kept").unwrap();
    rig.service.stop().await;
    rig.db.mark_torrent_retiring(job_id, delete_files).unwrap();

    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    crate::operations::recover_server_state(&rig.db, &data, &Location::local(&work))
        .await
        .unwrap();
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(
        history.status,
        HistoryStatus::Complete,
        "its row says it completed"
    );
    assert_eq!(history.protocol, crate::jobs::Protocol::Torrent);
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    let listed: Vec<PathBuf> = rig
        .db
        .job_history_files(&[job_id])
        .unwrap()
        .remove(&job_id)
        .unwrap_or_default()
        .into_iter()
        .map(|file| PathBuf::from(file.path))
        .collect();
    if delete_files {
        assert!(files_under(&dir).is_empty(), "its files went");
        assert!(!unpacking.exists(), "its unpacking folder went");
    } else {
        assert_eq!(files_under(&dir), files, "its files stay");
        assert!(
            unpacking.join("set.part1.rar").exists(),
            "the sweep leaves its kept unpacking folder"
        );
        let unpacking = std::fs::canonicalize(&unpacking).unwrap();
        assert!(
            listed
                .iter()
                .any(|path| std::fs::canonicalize(path).ok().as_ref() == Some(&unpacking)),
            "{listed:?}"
        );
    }
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    restarted.open().await.unwrap();
    assert!(restarted.torrent(job_id).await.is_none(), "never live");
    restarted.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_a_removals_mark_with_its_files_deletes_them_at_the_next_start() {
    a_crash_after_the_mark_is_finished_at_the_next_start(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_a_removals_mark_keeping_its_files_keeps_them_at_the_next_start() {
    a_crash_after_the_mark_is_finished_at_the_next_start(false).await;
}

// A start while another live torrent holds a file the retiring one's
// removal asked to go: that file stays, the rest go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_after_the_mark_leaves_what_a_live_torrent_holds() {
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let shared = [1_u8; 3000];
    let other = [2_u8; 3000];
    let whole: Vec<u8> = shared.iter().chain(other.iter()).copied().collect();
    let first = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set",
            &[("set/a.bin", &shared), ("set/b.bin", &other)],
            1000,
            false,
        ))))
        .await
        .unwrap();
    fetch_every_piece(&rig.service, first, &whole).await;
    let dir = PathBuf::from(
        rig.service
            .torrent(first)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    let inner = dir.join("set");
    let (seeder, _) = seeding_placed(
        &rig,
        metainfo("a.bin", &[("a.bin", &shared)], 1000, false),
        Placement {
            save_path: Some(inner.to_string_lossy().into_owned()),
            layout: Some(ContentLayout::NoSubfolder),
            ..Placement::default()
        },
    )
    .await;
    rig.service.stop().await;
    rig.db.mark_torrent_retiring(first, true).unwrap();

    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    crate::operations::recover_server_state(
        &rig.db,
        &data,
        &Location::local(rig.dir.path().join("work")),
    )
    .await
    .unwrap();
    assert!(rig.db.get_job_history(first.0).unwrap().is_some());
    assert_eq!(std::fs::read(inner.join("a.bin")).unwrap(), shared);
    assert!(!inner.join("b.bin").exists());
    assert!(rig.db.get_torrent(seeder).unwrap().is_some());
}

// A start while a live torrent whose files are not known has the folder the
// retiring one's files are in: it lists none of them, and they go, as on a
// live removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_after_the_mark_takes_the_files_a_magnet_beside_them_does_not_list() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (first, dir) = with_every_piece(&rig).await;
    rig.service.stop().await;
    let holder = TorrentRecord {
        job_id: JobId(first.0 + 1),
        infohash_v1: Some([7; 20]),
        infohash_v2: None,
        metainfo: None,
        ..rig.db.get_torrent(first).unwrap().unwrap()
    };
    rig.db.insert_torrent(&holder, &[]).unwrap();
    assert!(holds_all(&rig, &dir));
    rig.db.mark_torrent_retiring(first, true).unwrap();
    let (db, work) = (rig.db.clone(), rig.dir.path().join("work"));
    let finished =
        tokio::task::spawn_blocking(move || finish_retiring(&db, &Location::local(&work)))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(finished.len(), 1);
    assert_eq!(files_under(&dir), Vec::<PathBuf>::new());
}

// A folder listed to go whole stays while a live torrent holds anything in
// it; a file listed alone beside what one holds goes, as nothing here says
// that one lists it.
#[test]
fn a_whole_folder_a_live_torrent_holds_something_in_stays() {
    for below in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let dir = Location::local(root.path().join("set"));
        std::fs::create_dir_all(dir.join("made/in")).unwrap();
        for name in ["made/in/a.bin", "c.bin"] {
            std::fs::write(dir.join(name), b"x").unwrap();
        }
        let listed = [("made", true), ("c.bin", false)].map(|(name, whole)| HistoryFile {
            path: dir.join(name).to_string(),
            whole,
        });
        let mut held = LiveHeld::default();
        let at = dir.join(if below { "made/in" } else { "made" });
        held.above
            .extend(std::iter::successors(at.parent(), Location::parent));
        held.paths.insert(at);
        remove_history_files(
            JobId(1),
            &Location::local(root.path().join("work")),
            &dir,
            &dir,
            &listed,
            &held,
            &Default::default(),
        );
        assert!(dir.join("made/in/a.bin").exists(), "below {below}");
        assert!(!dir.join("c.bin").exists());
    }
}

// Whether the torrents row of `job_id` says its held paths are its own.
fn held_set(rig: &Rig, job_id: JobId) -> bool {
    rig.db
        .restored_torrents(&[job_id])
        .unwrap()
        .remove(0)
        .held_set
}

// Whether a live torrent holds every file under `dir`, as a history
// removal from `dir` reads it.
fn holds_all(rig: &Rig, dir: &Path) -> bool {
    let held = LiveHeld::under(&rig.db, &[Location::local(dir.to_path_buf())]).unwrap();
    let files = files_under(dir);
    !files.is_empty()
        && files
            .iter()
            .all(|file| held.holds(&Location::local(file), false))
}

// A magnet before its metainfo arrives holds its whole folder, and its row
// says its paths are not yet its own, so the next start writes them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_before_its_metainfo_holds_its_whole_folder() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    rig.routes.set_down(Some("tunnel gone"));
    let hash = "0123456789abcdef0123456789abcdef01234567";
    let magnet = format!("magnet:?xt=urn:btih:{hash}&tr=http%3A%2F%2F127.0.0.1%3A9%2Fannounce");
    let job_id = rig
        .service
        .add(request(AddSource::Magnet(magnet)))
        .await
        .unwrap();
    assert!(!held_set(&rig, job_id));
    if let Some(dir) = rig.db.get_torrent(job_id).unwrap().unwrap().storage_dir {
        let dir = PathBuf::from(dir);
        let held = LiveHeld::under(&rig.db, std::slice::from_ref(&Location::local(&dir))).unwrap();
        assert!(held.holds(&Location::local(dir.join("anything.bin")), false));
    }
    rig.service.stop().await;
}

// A torrent whose row knows its files and holds none of them (a crash
// between writes that once came apart, set up here by state): the next
// start writes what it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_with_its_files_known_and_no_held_paths_is_written_at_the_next_start() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    assert!(held_set(&rig, job_id));
    assert!(holds_all(&rig, &dir));
    rig.service.stop().await;
    rig.db.set_torrents_held(&[(job_id, Vec::new())]).unwrap();
    rig.db
        .record_torrent_dir_move(
            job_id,
            &dir.to_string_lossy(),
            Carried::Renamed,
            OwedMove::Stays,
            FolderRecord::AsFound,
        )
        .unwrap();
    assert!(!held_set(&rig, job_id), "a folder's write marks it");
    assert!(!holds_all(&rig, &dir));

    let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    again.open().await.unwrap();
    assert!(held_set(&rig, job_id));
    assert!(holds_all(&rig, &dir));
    again.stop().await;
}

// A move whose write of what the torrent holds after it fails: the
// destination was held before the first file moved there, and the row
// says its paths are to be written again at the next start, never rows
// marked good that are not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_whose_held_write_fails_leaves_the_destination_held_and_unset() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let elsewhere = rig.dir.path().join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    *locked(&rig.service.inner.holds.seams.sync_held_fails) = Some(HeldWrite::AfterMove);
    let moved = rig
        .service
        .set_location(job_id, elsewhere.to_string_lossy().into_owned())
        .await;
    *locked(&rig.service.inner.holds.seams.sync_held_fails) = None;
    moved.unwrap();
    let there = PathBuf::from(
        rig.service
            .torrent(job_id)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    assert_ne!(there, dir);
    assert!(there.starts_with(&elsewhere));
    assert!(!held_set(&rig, job_id));
    assert!(holds_all(&rig, &there));
    rig.service.stop().await;
}

// A move whose destination cannot be held before its files move there
// moves nothing and says so: a file reaches the destination only once the
// destination is held. The torrent can be moved again after.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_whose_destination_cannot_be_held_moves_nothing() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let files = files_under(&dir);
    let elsewhere = rig.dir.path().join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    *locked(&rig.service.inner.holds.seams.sync_held_fails) = Some(HeldWrite::BeforeMove);
    let moved = rig
        .service
        .set_location(job_id, elsewhere.to_string_lossy().into_owned())
        .await;
    *locked(&rig.service.inner.holds.seams.sync_held_fails) = None;
    let error = moved.expect_err("the move is refused");
    assert!(error.to_string().contains("not moved"), "{error}");
    assert_eq!(files_under(&dir), files, "nothing moved");
    assert!(files_under(&elsewhere).is_empty());
    assert_eq!(
        rig.service
            .torrent(job_id)
            .await
            .unwrap()
            .storage_dir
            .map(PathBuf::from),
        Some(dir.clone())
    );
    rig.service
        .set_location(job_id, elsewhere.to_string_lossy().into_owned())
        .await
        .unwrap();
    let there = PathBuf::from(
        rig.service
            .torrent(job_id)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    assert!(held_set(&rig, job_id));
    assert!(holds_all(&rig, &there));
    rig.service.stop().await;
}

// Holds the next removal's mark until the returned sender lets it go, once
// the removal has reached it.
async fn hold_the_mark(
    rig: &Rig,
    job_id: JobId,
    delete_files: bool,
) -> (
    tokio::task::JoinHandle<Result<(), ActionError>>,
    tokio::sync::oneshot::Sender<()>,
) {
    let (reached, at) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.mark.set(reached, released);
    let service = rig.service.clone();
    let removing = tokio::spawn(async move { service.remove(job_id, delete_files).await });
    at.await.unwrap();
    (removing, release)
}

// A move asked for while a removal writes its mark is refused, and the
// removal goes on: its files go, and it never moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_asked_while_a_removal_writes_its_mark_is_refused() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let elsewhere = rig.dir.path().join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let (removing, release) = hold_the_mark(&rig, job_id, true).await;

    let moved = rig
        .service
        .set_location(job_id, elsewhere.to_string_lossy().into_owned())
        .await;
    assert_eq!(moved, Err(ActionError::Invalid(InvalidCause::BeingRemoved)));
    release.send(()).unwrap();
    removing.await.unwrap().unwrap();
    assert!(files_under(&dir).is_empty(), "its files went");
    assert!(files_under(&elsewhere).is_empty(), "nothing moved");
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    rig.service.stop().await;
}

// A removal asked for while the torrent's files move is refused before it
// marks anything: the torrent stays live, its row unmarked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_asked_while_the_files_move_is_refused() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let files = files_under(&dir);
    // Its files moving, or unpacking placing its outputs beside them.
    for moving in [Moving::Files, Moving::Outputs] {
        rig.service
            .inner
            .live
            .lock()
            .await
            .get_mut(&job_id)
            .unwrap()
            .moving = Some(moving);

        let removed = rig.service.remove(job_id, true).await;
        assert!(
            matches!(
                &removed,
                Err(ActionError::Invalid(InvalidCause::MovingItsFiles))
            ),
            "{removed:?}"
        );
        assert_eq!(
            rig.db.torrent_rows().unwrap(),
            (vec![job_id], Vec::new()),
            "its row is not marked"
        );
        assert_eq!(files_under(&dir), files, "nothing is deleted");
    }
    rig.service
        .inner
        .live
        .lock()
        .await
        .get_mut(&job_id)
        .unwrap()
        .moving = None;
    rig.service.remove(job_id, true).await.unwrap();
    assert!(files_under(&dir).is_empty());
    rig.service.stop().await;
}

// A failure while a removal writes its mark leaves the torrent to the
// removal: it goes to history as removed, not failed, and no mark is left
// for a later start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_while_a_removal_writes_its_mark_leaves_it_to_the_removal() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let mut retired = rig.service.retired();
    let (removing, release) = hold_the_mark(&rig, job_id, true).await;

    rig.service.fail(job_id, "the disk went away".into()).await;
    assert!(
        rig.service.inner.live.lock().await.contains_key(&job_id),
        "the failure does not take it"
    );
    release.send(()).unwrap();
    removing.await.unwrap().unwrap();
    retired.wait_for(|retired| *retired >= 1).await.unwrap();
    assert!(files_under(&dir).is_empty(), "its files went");
    assert!(
        rig.db.get_torrent(job_id).unwrap().is_none(),
        "no mark is left"
    );
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_ne!(history.status, HistoryStatus::Failed);
    assert_eq!(history.error_message, None);
    rig.service.stop().await;
}

// An add of a torrent whose removal has not ended is refused as still
// being removed, at once, never as a duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_add_of_a_torrent_still_being_removed_says_so() {
    use crate::persistence::ArchiveNews;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let (job_id, _) = with_every_piece(&rig).await;
    assert_eq!(
        rig.service
            .add(request(AddSource::Metainfo(plain("set", 1))))
            .await,
        Err(AddError::Duplicate(job_id)),
        "a live torrent is a duplicate"
    );
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    assert!(
        rig.db.get_torrent(job_id).unwrap().is_some(),
        "still retiring"
    );

    let added = rig
        .service
        .add(request(AddSource::Metainfo(plain("set", 1))))
        .await;
    assert_eq!(added, Err(AddError::Refused(Refusal::Removing(job_id))));
    let said = added.unwrap_err().to_string();
    assert!(said.contains("still being removed"), "{said}");
    rig.service.stop().await;
}

// A torrent's top folder made in another case before its first write: from
// the next start, what the torrent holds is spelled as the filesystem
// spells the folder its files went into. Where the filesystem tells case
// apart, the torrent made its own folder and holds that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_torrent_holds_is_spelled_as_the_folder_its_files_went_into() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    let storage = PathBuf::from(
        rig.service
            .torrent(job_id)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    std::fs::create_dir_all(storage.join("SET")).unwrap();
    let ignores_case = storage.join("set").exists();
    fetch_every_piece(&rig.service, job_id, &[1; 3000]).await;
    rig.service.stop().await;

    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    restarted.open().await.unwrap();
    let spelled = if ignores_case { "SET" } else { "set" };
    let expected = resolved(&Location::local(&storage))
        .join(spelled)
        .to_string_lossy()
        .into_owned();
    assert_eq!(rig.db.held_rows(&[job_id]).unwrap(), [(job_id, expected)]);
    restarted.stop().await;
}

// A removal whose request is dropped while it writes its mark goes on all
// the same: once the mark is let go, the torrent is retired with its files
// gone, never left flagged as being removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_removal_whose_request_is_dropped_at_its_mark_still_ends() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let mut retired = rig.service.retired();
    let (reached, at) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.mark.set(reached, released);
    let mut asked = Box::pin(rig.service.remove(job_id, true));
    tokio::select! {
        biased;
        _ = at => {}
        ended = &mut asked => panic!("the removal ended before its mark: {ended:?}"),
    }
    drop(asked);

    release.send(()).unwrap();
    retired.wait_for(|retired| *retired >= 1).await.unwrap();
    assert!(rig.service.torrent(job_id).await.is_none(), "not live");
    assert!(
        rig.db.get_torrent(job_id).unwrap().is_none(),
        "no mark is left"
    );
    assert!(files_under(&dir).is_empty(), "its files went");
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_some());
    rig.service.stop().await;
}

// A move whose request is dropped while the torrent shows moving goes on
// all the same: once let go, its files are at the destination and the
// queue no longer shows it moving.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_whose_request_is_dropped_while_moving_still_ends() {
    let rig = rig(set_clock());
    let queue = queue();
    let state = queue.state().clone();
    rig.service.publish_to(queue);
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let files = files_under(&dir);
    let elsewhere = rig.dir.path().join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let moving = || {
        state
            .list_jobs()
            .iter()
            .find(|job| job.job_id == job_id)
            .map(|job| job.status == crate::jobs::JobStatus::Moving)
    };
    let (reached, at) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    rig.service.inner.holds.moving.set(reached, released);
    let mut asked = Box::pin(
        rig.service
            .set_location(job_id, elsewhere.to_string_lossy().into_owned()),
    );
    tokio::select! {
        biased;
        _ = at => {}
        ended = &mut asked => panic!("the move ended before it held: {ended:?}"),
    }
    assert_eq!(moving(), Some(true), "the queue shows it moving");
    let mut changes = state.subscribe_job_changes();
    drop(asked);

    release.send(()).unwrap();
    while moving() != Some(false) {
        changes.changed().await.unwrap();
    }
    let there = PathBuf::from(
        rig.service
            .torrent(job_id)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    assert_eq!(there.parent(), Some(elsewhere.as_path()));
    let relative = |under: &Path, found: Vec<PathBuf>| -> Vec<PathBuf> {
        found
            .iter()
            .map(|file| file.strip_prefix(under).unwrap().to_path_buf())
            .collect()
    };
    assert_eq!(
        relative(&there, files_under(&there)),
        relative(&dir, files),
        "its files are at the destination"
    );
    assert!(files_under(&dir).is_empty(), "none is left where they were");
    rig.service.stop().await;
}

// A failure while a removal writes its mark, and then the mark refused:
// the removal does not go ahead, and the failure it held fails the
// torrent, which goes to history as failed with that error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_held_by_a_removal_whose_mark_is_refused_fails_the_torrent() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    let files = files_under(&dir);
    let mut retired = rig.service.retired();
    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() =
        Some(crate::torrents::persistence::MarkRefusal::Failed);
    let (removing, release) = hold_the_mark(&rig, job_id, true).await;
    rig.service.fail(job_id, "the disk went away".into()).await;
    release.send(()).unwrap();
    let removed = removing.await.unwrap();
    *crate::torrents::persistence::MARK_REFUSED.lock().unwrap() = None;
    assert!(matches!(removed, Err(ActionError::State(_))), "{removed:?}");

    retired.wait_for(|retired| *retired >= 1).await.unwrap();
    assert!(rig.service.torrent(job_id).await.is_none(), "not live");
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    assert_eq!(history.status, HistoryStatus::Failed);
    assert_eq!(history.error_message.as_deref(), Some("the disk went away"));
    assert_eq!(files_under(&dir), files, "a failure keeps its data");
    rig.service.stop().await;
}

const SMALL_TXT: &[u8] = include_bytes!(concat!(
    std::env!("CARGO_MANIFEST_DIR"),
    "/../weaver-server-core/tests/fixtures/originals/small.txt"
));

// Adds a torrent of `set.rar`, which holds `small.txt`, and `sample.mkv`,
// downloads it whole with a file at each of `taken` already in its folder,
// each holding its own name, and waits for it to complete: its unpacked
// file is placed by then.
async fn unpacked_beside(taken: &[&str]) -> (Rig, JobId, PathBuf) {
    unpacked_beside_with(taken, |_| {}).await
}

// The same, `seams` set on the service before the torrent is added.
async fn unpacked_beside_with(
    taken: &[&str],
    seams: impl FnOnce(&crate::torrents::service::Seams),
) -> (Rig, JobId, PathBuf) {
    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    seams(&rig.service.inner.holds.seams);
    let sample = vec![0x5a_u8; 300];
    let files: [(&str, &[u8]); 2] = [("set.rar", archive), ("sample.mkv", &sample)];
    let bytes = metainfo("set", &files, 128, false);
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    let mut published = rig.service.inner.published.subscribe();
    let whole: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.to_vec()).collect();
    let mut dir = Location::local("");
    fetch_pieces(&rig.service, job_id, &whole, None, |torrent| {
        dir = torrent.store.as_ref().unwrap().files().dir();
        for name in taken {
            std::fs::write(dir.join(name), name.as_bytes()).unwrap();
        }
    })
    .await;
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
    (rig, job_id, dir.to_path_buf())
}

// Operator ruling, 2026-11-16 (PR 129 question 10): an unpacked file whose
// name is taken is placed under a numbered name, kept on the torrent's row,
// and the file that held the name stays as it was. A removal with the
// torrent's files takes the numbered file and leaves the one it never wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unpacked_file_whose_name_is_taken_lands_under_a_numbered_name() {
    let (rig, job_id, dir) = unpacked_beside(&["small.txt"]).await;
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"small.txt");
    assert_eq!(std::fs::read(dir.join("small (1).txt")).unwrap(), SMALL_TXT);
    assert_eq!(
        rig.db.torrent_outputs(job_id).unwrap(),
        ["small (1).txt".to_owned()]
    );
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_none());

    rig.service.remove(job_id, true).await.unwrap();
    assert!(!dir.join("small (1).txt").exists());
    assert!(!dir.join("set.rar").exists());
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"small.txt");
    rig.service.stop().await;
}

// A second collision takes the next number: "small.txt" and
// "small (1).txt" both held, the unpacked file lands as "small (2).txt".
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_collision_takes_the_next_number() {
    let (rig, job_id, dir) = unpacked_beside(&["small.txt", "small (1).txt"]).await;
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"small.txt");
    assert_eq!(
        std::fs::read(dir.join("small (1).txt")).unwrap(),
        b"small (1).txt"
    );
    assert_eq!(std::fs::read(dir.join("small (2).txt")).unwrap(), SMALL_TXT);
    assert_eq!(
        rig.db.torrent_outputs(job_id).unwrap(),
        ["small (2).txt".to_owned()]
    );
    rig.service.stop().await;
}

// A torrent `name` of `<name>.rar`, which holds `small.txt`, and
// `<name>.mkv`, laid flat in `save`: its job and its bytes.
async fn added_flat(rig: &Rig, name: &str, save: &Path) -> (JobId, Vec<u8>) {
    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let sample = vec![name.as_bytes()[0]; 300];
    let (rar, mkv) = (format!("{name}.rar"), format!("{name}.mkv"));
    let files: [(&str, &[u8]); 2] = [(&rar, archive), (&mkv, &sample)];
    let job_id = rig
        .service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(save.to_string_lossy().into_owned()),
                layout: Some(ContentLayout::NoSubfolder),
                ..Placement::default()
            },
            ..request(AddSource::Metainfo(metainfo(name, &files, 128, false)))
        })
        .await
        .unwrap();
    let whole = files.iter().flat_map(|(_, bytes)| bytes.to_vec()).collect();
    (job_id, whole)
}

// Fetches every piece of `job_id` and waits for it to complete.
async fn fetched_and_completed(rig: &Rig, job_id: JobId, whole: &[u8]) {
    fetch_pieces(&rig.service, job_id, whole, None, |_| {}).await;
    stored_complete(rig, job_id).await;
}

// Waits until `job_id`, every piece of it in, is stored complete: the
// settle after its last piece completes it, and one removed before that
// settle ends cancelled.
async fn stored_complete(rig: &Rig, job_id: JobId) {
    let mut published = rig.service.inner.published.subscribe();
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
}

// Every turn of the settle loop under way is over, and one begun since has
// looked at `job_id`: a turn may have taken what the torrent said before.
async fn settled_since(service: &TorrentService, job_id: JobId) {
    let mut settles = service.inner.settled.subscribe();
    for _ in 0..2 {
        service.inner.signal.look(job_id);
        settles.changed().await.unwrap();
    }
}

// Every piece of the torrent is in its store, its session short of one, and
// nothing says it is done: not its record, its row, nor its queue job.
async fn assert_still_downloading(rig: &Rig, jobs: &SchedulerHandle, job_id: JobId) {
    settled_since(&rig.service, job_id).await;
    rig.service.publish().await;
    {
        let live = rig.service.inner.live.lock().await;
        let torrent = &live[&job_id];
        assert!(torrent.store.as_ref().unwrap().has_files(|_| true));
        assert!(!torrent.attached.as_ref().unwrap().handle.stats().finished);
        assert_eq!(torrent.record.completed_at_ms, None);
    }
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.completed_at_ms, None);
    let row = rig.service.snapshot().row(job_id).unwrap();
    assert_ne!(row.view.state, TorrentState::Seeding);
    assert!(row.view.progress < 1.0);
    let job = jobs.state().get_job(job_id).unwrap();
    assert_ne!(job.status, crate::jobs::model::JobStatus::Seeding);
}

// The store counts a torrent's last piece before its session does. The
// torrent completes, and seeds, once both have: no row says it seeds while
// its figures are a piece short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_seeds_once_its_session_counts_its_last_piece() {
    let data = vec![0x5a_u8; 16_384];
    let files = [("last/a.bin", data.as_slice())];
    let bytes = metainfo("last", &files, 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &bytes, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let url = tracker(peer).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    let jobs = queue();
    rig.service.publish_to(jobs.clone());
    rig.service.open().await.unwrap();
    // The one piece's way back to the session waits here. A test that ends
    // early drops `open`, which lets it go.
    let (reached, at_gate) = tokio::sync::oneshot::channel();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    *locked(&rig.service.inner.holds.seams.piece_counted_meets) = Some(Box::new(move || {
        let _ = reached.send(());
        let _ = gate.recv();
    }));
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    at_gate.await.unwrap();
    assert_still_downloading(&rig, &jobs, job_id).await;

    let mut rows = rig.service.snapshot().subscribe();
    open.send(()).unwrap();
    let row = loop {
        rows.borrow_and_update();
        let row = rig.service.snapshot().row(job_id).unwrap();
        if row.view.state == TorrentState::Seeding {
            break row;
        }
        rows.changed().await.unwrap();
    };
    assert_eq!(row.view.progress, 1.0);
    assert_eq!(row.view.wanted_have_bytes, row.view.wanted_bytes);
    assert_eq!(row.view.have_bytes, data.len() as u64);
    stored_complete(&rig, job_id).await;
    rig.service.stop().await;
    seeding.stop().await;
}

// `answering_tracker` telling the query of each announce it answered, in
// order, as its event, `downloaded` and `left`.
async fn counting_tracker(
    peer: std::net::SocketAddrV4,
) -> (
    String,
    tokio::sync::mpsc::UnboundedReceiver<(Told, u64, u64)>,
) {
    telling_tracker(peer, |event, [_, downloaded, left]| {
        (event, downloaded, left)
    })
    .await
}

// `answering_tracker` telling what `read` makes of each announce it answered,
// in order: its event, and its `uploaded`, `downloaded` and `left`.
pub(super) async fn telling_tracker<T: Send + 'static>(
    peer: std::net::SocketAddrV4,
    read: fn(Told, [u64; 3]) -> T,
) -> (String, tokio::sync::mpsc::UnboundedReceiver<T>) {
    use tokio::io::AsyncWriteExt;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let (tell, told) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (mut stream, request) = heard_request(&listener).await;
            let query = request.split(['?', ' ']).nth(2).unwrap();
            let param = |name: &str| {
                query
                    .split('&')
                    .filter_map(|pair| pair.split_once('='))
                    .find_map(|(key, value)| (key == name).then_some(value))
            };
            let counts = ["uploaded", "downloaded", "left"]
                .map(|name| param(name).unwrap().parse().unwrap());
            let announce = read(Told::of(param("event")), counts);
            let mut body = b"d8:intervali1800e5:peers6:".to_vec();
            body.extend_from_slice(&peer.ip().octets());
            body.extend_from_slice(&peer.port().to_be_bytes());
            body.push(b'e');
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream
                .write_all(&[head.as_bytes(), &body].concat())
                .await
                .unwrap();
            let _ = tell.send(announce);
        }
    });
    (url, told)
}

// The operator pauses a torrent after its store wrote its last piece and
// before its session counted it. The session counts it all the same, and
// the torrent completes while it is paused, and stays paused. Resumed, it
// seeds: it asks its peer for nothing, and its tracker hears `started` with
// nothing left, then the `completed` it was owed at the next announce, once
// (libtorrent `torrent::send_tracker_request`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_paused_before_its_session_counts_its_last_piece_completes_paused() {
    let data = vec![0x5a_u8; 16_384];
    let size = data.len() as u64;
    let files = [("last/a.bin", data.as_slice())];
    let bytes = metainfo("last", &files, 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &bytes, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let (url, mut announces) = counting_tracker(peer).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    let jobs = queue();
    rig.service.publish_to(jobs.clone());
    rig.service.open().await.unwrap();
    // The one piece's way back to the session waits here. A test that ends
    // early drops `open`, which lets it go.
    let (reached, at_gate) = tokio::sync::oneshot::channel();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    *locked(&rig.service.inner.holds.seams.piece_counted_meets) = Some(Box::new(move || {
        let _ = reached.send(());
        let _ = gate.recv();
    }));
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    at_gate.await.unwrap();
    assert_eq!(announces.recv().await.unwrap(), (Told::Started, 0, size));
    let handle = handle_of(&rig.service, job_id).await;
    announces_answered(&rig.service, job_id).await;
    rig.service.pause(job_id).await.unwrap();
    assert!(handle.live().is_none());
    assert_still_downloading(&rig, &jobs, job_id).await;

    let mut rows = rig.service.snapshot().subscribe();
    open.send(()).unwrap();
    loop {
        rows.borrow_and_update();
        if rig.service.snapshot().row(job_id).unwrap().view.progress == 1.0 {
            break;
        }
        rows.changed().await.unwrap();
    }
    stored_complete(&rig, job_id).await;
    let row = rig.service.snapshot().row(job_id).unwrap();
    assert_eq!(row.view.state, TorrentState::Paused);
    assert_eq!(row.view.have_bytes, size);
    assert!(handle.stats().finished);
    assert!(handle.live().is_none(), "its completion resumed it");
    // What it lacked as it was paused.
    assert_eq!(announces.recv().await.unwrap(), (Told::Stopped, size, size));

    rig.service.resume(job_id).await.unwrap();
    assert_eq!(announces.recv().await.unwrap(), (Told::Started, 0, 0));
    announces_answered(&rig.service, job_id).await;
    for event in [Told::Completed, Told::Regular] {
        rig.service.reannounce(job_id).await.unwrap();
        assert_eq!(announces.recv().await.unwrap(), (event, 0, 0));
        announces_answered(&rig.service, job_id).await;
    }
    settled_since(&rig.service, job_id).await;
    rig.service.publish().await;
    let row = rig.service.snapshot().row(job_id).unwrap();
    assert_eq!(row.view.state, TorrentState::Seeding);
    rig.service.stop().await;
    assert_eq!(announces.recv().await.unwrap(), (Told::Stopped, 0, 0));
    assert_eq!(uploaded(&seeding), size, "the piece was asked for again");
    seeding.stop().await;
}

// A stop that completes a torrent its session had finished announces what a
// completion before the stop does: `completed`, which the session sent as it
// became a seed, is not sent again, and `stopped` is the last word.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_completion_run_at_a_stop_adds_no_announce() {
    let data = vec![0x5a_u8; 16_384];
    let size = data.len() as u64;
    let files = [("last/a.bin", data.as_slice())];
    let bytes = metainfo("last", &files, 16_384, false);
    let seeds = tempfile::tempdir().unwrap();
    let seeding = seeder(seeds.path(), &bytes, &files).await;
    let std::net::SocketAddr::V4(peer) = seeding.listen_addr().unwrap() else {
        panic!("the seeder listens on IPv4 loopback");
    };
    let (url, mut announces) = counting_tracker(peer).await;

    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    // The one piece's way back to the session waits here until no settle
    // runs any more. A test that ends early drops `open`, which lets it go.
    let (reached, at_gate) = tokio::sync::oneshot::channel();
    let (open, gate) = std::sync::mpsc::channel::<()>();
    *locked(&rig.service.inner.holds.seams.piece_counted_meets) = Some(Box::new(move || {
        let _ = reached.send(());
        let _ = gate.recv();
    }));
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(bytes)))
        .await
        .unwrap();
    tracked(&rig.service, job_id, &url).await;
    at_gate.await.unwrap();
    assert_eq!(announces.recv().await.unwrap(), (Told::Started, 0, size));
    announces_answered(&rig.service, job_id).await;
    unsettled(&rig.service).await;
    open.send(()).unwrap();
    assert_eq!(announces.recv().await.unwrap(), (Told::Completed, size, 0));
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(stored.completed_at_ms, None, "no settle completed it");

    rig.service.stop().await;

    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert!(stored.completed_at_ms.is_some());
    assert_eq!(announces.recv().await.unwrap(), (Told::Stopped, size, 0));
    assert!(announces.try_recv().is_err(), "nothing else was announced");
    seeding.stop().await;
}

// A torrent that leaves its session before the session counted its last
// piece is told nothing more by it: it completes by what its store has.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_out_of_its_session_completes_by_its_store() {
    let rig = rig(set_clock());
    let jobs = queue();
    rig.service.publish_to(jobs.clone());
    rig.service.open().await.unwrap();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(plain("set", 1))))
        .await
        .unwrap();
    store_pieces(&rig.service, job_id, &[1; 3000], None, |_| {}).await;
    assert_still_downloading(&rig, &jobs, job_id).await;

    rig.routes.set_down(Some("down"));
    rig.service.tick().await;
    assert!(
        rig.service.inner.live.lock().await[&job_id]
            .attached
            .is_none()
    );
    stored_complete(&rig, job_id).await;
    rig.service.stop().await;
}

// What `job_id` holds, as its rows say.
fn held_by(rig: &Rig, job_id: JobId) -> std::collections::HashSet<Location> {
    rig.db
        .held_rows(&[job_id])
        .unwrap()
        .into_iter()
        .map(|(_, path)| Location::from_text(&path))
        .collect()
}

// Two torrents unpack the same name into one folder: each ends with its
// own file, the one name on its row and among what it holds, and never the
// other's, and no folder is made for either. A removal of either with its
// files takes its own and leaves the other's as it was, and the folder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_torrents_unpacking_one_name_into_one_folder_each_own_their_file() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(&save).unwrap();
    let (first, first_bytes) = added_flat(&rig, "first", &save).await;
    let (second, second_bytes) = added_flat(&rig, "second", &save).await;
    fetched_and_completed(&rig, first, &first_bytes).await;
    fetched_and_completed(&rig, second, &second_bytes).await;
    assert_eq!(rig.db.torrent_outputs(first).unwrap(), ["small.txt"]);
    assert_eq!(rig.db.torrent_outputs(second).unwrap(), ["small (1).txt"]);
    for job_id in [first, second] {
        assert_eq!(
            rig.db.get_torrent(job_id).unwrap().unwrap().storage_dir,
            None
        );
    }
    assert!(names_in(&rig.dir.path().join("complete")).is_empty());
    let base = resolved(&Location::local(&save));
    let (firsts, seconds) = (base.join("small.txt"), base.join("small (1).txt"));
    assert_eq!(std::fs::read(&firsts).unwrap(), SMALL_TXT);
    assert_eq!(std::fs::read(&seconds).unwrap(), SMALL_TXT);
    let (held_first, held_second) = (held_by(&rig, first), held_by(&rig, second));
    assert!(held_first.contains(&firsts) && !held_first.contains(&seconds));
    assert!(held_second.contains(&seconds) && !held_second.contains(&firsts));

    rig.service.remove(second, true).await.unwrap();
    assert!(!seconds.exists(), "its own file goes");
    assert!(!save.join("second.rar").exists());
    assert_eq!(
        std::fs::read(&firsts).unwrap(),
        SMALL_TXT,
        "the other's stays"
    );
    assert!(save.join("first.rar").exists());
    rig.service.remove(first, true).await.unwrap();
    assert!(!firsts.exists());
    assert!(save.is_dir() && names_in(&save).is_empty());
    rig.service.stop().await;
}

// Two torrents that unpacked into one folder beside a file of nobody's: each
// lists its own files and what its unpacking placed, and finds no other by
// its path, live and by its history row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_of_two_torrents_in_one_folder_has_its_own_files_and_outputs_alone() {
    use crate::torrents::persistence::TorrentsPersistenceTorrentHistoryListsInternalQueries;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(&save).unwrap();
    std::fs::write(save.join("foreign.mkv"), b"nobody's").unwrap();
    let (first, first_bytes) = added_flat(&rig, "first", &save).await;
    let (second, second_bytes) = added_flat(&rig, "second", &save).await;
    let short = rig.service.output_files(first, 0, 10).await.unwrap();
    assert_eq!((short.root, short.files), (save.clone(), Vec::new()));
    fetched_and_completed(&rig, first, &first_bytes).await;
    fetched_and_completed(&rig, second, &second_bytes).await;
    let rar = first_bytes.len() as u64 - 300;
    let small = SMALL_TXT.len() as u64;
    let jobs = [
        (first, ["first.rar", "first.mkv", "small.txt"]),
        (second, ["second.rar", "second.mkv", "small (1).txt"]),
    ];
    let at = Location::local(&save);
    let named = |name: &str| Some((at.clone(), name.to_owned()));
    for (job_id, own) in jobs {
        let page = rig.service.output_files(job_id, 0, 10).await.unwrap();
        assert_eq!((&page.root, page.next), (&save, None));
        assert_eq!(
            page.files,
            [
                (0, own[0].to_owned(), rar),
                (1, own[1].to_owned(), 300),
                (2, own[2].to_owned(), small)
            ]
        );
        assert_eq!(
            rig.service.output_totals(job_id).await.unwrap(),
            (3, rar + 300 + small)
        );
        let find = async |path: String| rig.service.listed_file(job_id, path).await.unwrap();
        for name in own {
            assert_eq!(find(name.to_owned()).await, named(name));
            let whole = save.join(name).to_string_lossy().into_owned();
            assert_eq!(find(whole).await, named(name));
        }
        let others = jobs.iter().filter(|(other, _)| *other != job_id);
        for name in others.flat_map(|(_, names)| *names).chain([
            "foreign.mkv",
            "",
            ".",
            "../flat/first.rar",
            "FIRST.MKV",
        ]) {
            assert_eq!(find(name.to_owned()).await, None, "{name}");
        }
    }
    for (job_id, _) in jobs {
        rig.service.remove(job_id, false).await.unwrap();
    }
    for (job_id, own) in jobs {
        let listed = rig.db.history_completed_files_page(job_id.0, 0, 10);
        let names = listed.unwrap().unwrap().files.into_iter();
        assert_eq!(names.map(|(_, name)| name).collect::<Vec<_>>(), own);
        for (_, names) in jobs {
            for name in names {
                assert_eq!(
                    rig.db.history_file_named(job_id, name).unwrap(),
                    own.contains(&name).then(|| (at.clone(), name.to_owned())),
                    "{name}"
                );
            }
        }
        assert_eq!(
            rig.db.history_file_named(job_id, "foreign.mkv").unwrap(),
            None
        );
    }
    rig.service.stop().await;
}

// A torrent with a folder of its own lists and finds its files there, and
// not a file put beside them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_in_its_own_folder_has_its_own_files_alone() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = with_every_piece(&rig).await;
    std::fs::write(dir.join("foreign.mkv"), b"nobody's").unwrap();
    let page = rig.service.output_files(job_id, 0, 10).await.unwrap();
    assert_eq!(page.root, dir);
    assert!(!page.files.is_empty());
    for (_, name, length) in &page.files {
        assert_eq!(std::fs::metadata(dir.join(name)).unwrap().len(), *length);
        let found = rig.service.listed_file(job_id, name.clone()).await;
        assert_eq!(found.unwrap(), Some((Location::local(&dir), name.clone())));
    }
    assert!(page.files.iter().all(|(_, name, _)| name != "foreign.mkv"));
    let found = rig.service.listed_file(job_id, "foreign.mkv".to_owned());
    assert_eq!(found.await.unwrap(), None);
    rig.service.stop().await;
}

// Another writer's file, put at `name` the one time an output of the next
// placing is about to move there: after the look found the name free, and
// before the move.
fn another_takes(seams: &crate::torrents::service::Seams, name: &'static str) {
    let mut taken = false;
    *locked(&seams.output_meets) = Some(Box::new(move |to: &Location| {
        if !taken && to.ends_with(name) {
            taken = true;
            std::fs::write(to, b"another's").unwrap();
        }
    }));
}

// Another writer takes the output's name between the look and the move.
// The file is theirs: the output is placed under the next name, the row and
// what the torrent holds name that one only, and a removal with its files
// leaves the other writer's file as they wrote it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_another_writer_takes_before_the_move_is_never_on_the_torrents_row() {
    let (rig, job_id, dir) =
        unpacked_beside_with(&[], |seams| another_takes(seams, "small.txt")).await;
    assert_eq!(rig.db.torrent_outputs(job_id).unwrap(), ["small (1).txt"]);
    assert_eq!(std::fs::read(dir.join("small (1).txt")).unwrap(), SMALL_TXT);
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"another's");
    let base = resolved(&Location::local(&dir));
    let held = held_by(&rig, job_id);
    assert!(held.contains(&base.join("small (1).txt")), "{held:?}");
    assert!(!held.contains(&base.join("small.txt")), "{held:?}");
    rig.service.remove(job_id, true).await.unwrap();
    assert!(!dir.join("small (1).txt").exists());
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"another's");
    rig.service.stop().await;
}

// A row that will not be written keeps no output: the file that moved goes
// back to the torrent's unpacking folder, the row names none, the torrent
// holds none, and the file that held the name is as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outputs_the_row_did_not_keep_go_back_where_unpacking_made_them() {
    let (rig, job_id, dir) = unpacked_beside_with(&["small.txt"], |seams| {
        seams.keep_fails.store(true, Ordering::Release)
    })
    .await;
    assert!(rig.db.torrent_outputs(job_id).unwrap().is_empty());
    assert!(!dir.join("small (1).txt").exists(), "it went back");
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"small.txt");
    let work = rig.service.unpacking_dir(job_id);
    assert_eq!(std::fs::read(work.join("small.txt")).unwrap(), SMALL_TXT);
    let held = held_by(&rig, job_id);
    assert!(
        !held.contains(&resolved(&Location::local(&dir)).join("small (1).txt")),
        "{held:?}"
    );
    rig.service.stop().await;
}

// The same, with another writer's file met on the way: the row that was
// not written names neither file, the output is back in the unpacking
// folder, and a removal with the torrent's files leaves theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_another_writer_took_is_not_the_torrents_after_a_failed_row_write() {
    let (rig, job_id, dir) = unpacked_beside_with(&[], |seams| {
        another_takes(seams, "small.txt");
        seams.keep_fails.store(true, Ordering::Release);
    })
    .await;
    assert!(rig.db.torrent_outputs(job_id).unwrap().is_empty());
    assert!(!dir.join("small (1).txt").exists());
    let work = rig.service.unpacking_dir(job_id);
    assert_eq!(std::fs::read(work.join("small.txt")).unwrap(), SMALL_TXT);
    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"another's");
    rig.service.stop().await;
}

// A graph checkpoint of `job_id` that the database refuses, queued and
// waited on until it is held, from a blocking thread: the control that lets
// it go, and its end. Only its own node is refused.
pub(super) fn hold_graph_checkpoint(
    db: &Database,
    job_id: JobId,
) -> (
    crate::persistence::checkpoint_write::CheckpointControl,
    tokio::sync::oneshot::Receiver<Result<(), Arc<crate::StateError>>>,
) {
    use crate::jobs::graph_checkpoint::{Delta, NodeRow};
    use crate::jobs::graph_words::{NodeKind, NodeState};
    use crate::persistence::checkpoint_write::{CheckpointControl, CheckpointWrite};
    use crate::persistence::sql_runtime::SqlRuntime;

    const NODE: i64 = 999_999;
    let datastore = db.datastore();
    let refuse = format!(
        "CREATE TRIGGER refuse_graph_{job} BEFORE INSERT ON graph_nodes \
         WHEN NEW.job_id = {job} AND NEW.node_id = {NODE} \
         BEGIN SELECT RAISE(FAIL, 'refused'); END",
        job = job_id.0
    );
    db.run_sql_blocking(async move {
        SqlRuntime::execute(datastore.write_exec(), &refuse, &[]).await?;
        Ok(())
    })
    .unwrap();
    let control = CheckpointControl::default();
    let held = control.clone();
    let (blocked, refused) = std::sync::mpsc::channel();
    let (finished, ended) = tokio::sync::oneshot::channel();
    db.try_queue_graph_checkpoint(job_id, move || CheckpointWrite {
        delta: Some(Arc::new(Delta {
            whole: false,
            nodes: std::collections::BTreeMap::from([(
                NODE,
                Some(NodeRow {
                    node: NODE,
                    parent: None,
                    parent_member: None,
                    volumes: None,
                    window: None,
                    kind: NodeKind::Root.into(),
                    state: NodeState::Live.into(),
                    reason: None,
                    facts_version: 1,
                    facts: vec![0],
                    winning_password: None,
                }),
            )]),
            ..Delta::default()
        })),
        control: held,
        blocked: Box::new(move |_, _| {
            let _ = blocked.send(());
        }),
        finished: Box::new(move |result| {
            let _ = finished.send(result);
        }),
    })
    .unwrap();
    refused.recv().unwrap();
    (control, ended)
}

// Torrent A's graph checkpoint is held as its unpacked file moves beside
// it, so the write that records its placing waits behind it. The settle
// loop goes on: torrent B downloads, unpacks, records its placing and
// completes while A's write waits. A looked at again meanwhile is passed
// by and writes nothing, and a removal of it is refused while its files
// are claimed, as before. Once the hold ends, A's placing lands and it
// completes once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_torrents_unpacking_end_waits_and_the_settle_loop_goes_on() {
    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let sample = vec![0x5a_u8; 300];
    let files: [(&str, &[u8]); 2] = [("set.rar", archive), ("sample.mkv", &sample)];
    let whole: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.to_vec()).collect();
    let add = |name| {
        let bytes = metainfo(name, &files, 128, false);
        let service = rig.service.clone();
        async move {
            service
                .add_opened(request(AddSource::Metainfo(bytes)))
                .await
                .unwrap()
        }
    };
    let (held, other) = (add("held").await, add("other").await);
    let dir_of = |job_id| {
        let service = rig.service.clone();
        async move {
            service.inner.live.lock().await[&job_id]
                .store
                .as_ref()
                .unwrap()
                .files()
                .dir()
        }
    };
    let (held_dir, other_dir) = (dir_of(held).await, dir_of(other).await);
    // The hold is made as A's first output moves: after its tee's last
    // checkpoint, before the write that records its placing.
    let hold = Arc::new(Mutex::new(None));
    {
        let (db, hold, held_dir) = (rig.db.clone(), Arc::clone(&hold), held_dir.clone());
        *locked(&rig.service.inner.holds.seams.output_meets) =
            Some(Box::new(move |to: &Location| {
                if to.starts_with(&held_dir) && locked(&hold).is_none() {
                    *locked(&hold) = Some(hold_graph_checkpoint(&db, held));
                }
            }));
    }
    let completed_at = |job_id| rig.db.get_torrent(job_id).unwrap().unwrap().completed_at_ms;
    let mut published = rig.service.inner.published.subscribe();
    let mut settled = rig.service.inner.settled.subscribe();
    fetch_pieces(&rig.service, held, &whole, None, |_| {}).await;
    // The turn that placed A's output ends with its write out.
    settled.wait_for(|_| locked(&hold).is_some()).await.unwrap();
    assert!(held_dir.join("small.txt").exists());

    // B goes on to its end while A's write waits.
    fetch_pieces(&rig.service, other, &whole, None, |_| {}).await;
    stored_complete(&rig, other).await;
    assert_eq!(
        rig.db.torrent_outputs(other).unwrap(),
        ["small.txt".to_owned()]
    );
    assert!(other_dir.join("small.txt").exists());
    assert!(completed_at(held).is_none());
    assert!(rig.db.torrent_outputs(held).unwrap().is_empty());

    // B's completion is seen once its row is written, while the settle turn
    // that completed it may still be writing what follows (its resume, its
    // checkpoint due at completion). B looked at again is taken by a later
    // turn, so once that turn is over the one that completed B is too. The
    // tick is held from here, so the writes counted below are the settle
    // loop's alone.
    let tick = rig.service.hold_tick().await;
    let turn = *settled.borrow_and_update();
    rig.service.inner.signal.look(other);
    settled
        .wait_for(|now| *now > turn && !locked(&rig.service.inner.signal.dirty).contains(&other))
        .await
        .unwrap();

    // Looked at again while its write is out: passed by, no write of it.
    for _ in 0..3 {
        let taken = rig.db.writes_taken();
        let turn = *settled.borrow_and_update();
        rig.service.inner.signal.look(held);
        settled
            .wait_for(|now| *now > turn && !locked(&rig.service.inner.signal.dirty).contains(&held))
            .await
            .unwrap();
        assert_eq!(rig.db.writes_taken(), taken);
        assert!(completed_at(held).is_none());
    }
    drop(tick);
    // Its files are claimed by the placing until its write lands.
    assert!(rig.service.remove(held, false).await.is_err());

    // The hold ends: A's placing lands, and it completes once.
    let (control, ended) = locked(&hold).take().unwrap();
    control.cancel();
    assert!(ended.await.unwrap().is_err());
    published
        .wait_for(|_| completed_at(held).is_some())
        .await
        .unwrap();
    assert_eq!(
        rig.db.torrent_outputs(held).unwrap(),
        ["small.txt".to_owned()]
    );
    let row = rig.db.get_torrent(held).unwrap().unwrap();
    assert_eq!(row.download_ends, 1);
    assert!(row.unpack_over);
    assert!(rig.db.get_job_history(held.0).unwrap().is_none());
    rig.service.remove(held, false).await.unwrap();
    rig.service.stop().await;
}

// A torrent whose archive is refused marks its unpacking over with no
// placing, so no file of it is claimed. Its graph checkpoint held, that
// mark waits, and the torrent is removed meanwhile: the removal ends, and
// once the hold ends the mark's answer finds the torrent gone and ends
// with nothing more of it, the loop settled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_removed_while_its_unpacking_mark_waits_ends_cleanly() {
    held_unpacking_mark(true).await;
}

// The same mark failing once its hold ends is owed and written by the
// checkpoint its failure made due.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_unpacking_mark_that_fails_is_written_by_its_checkpoint() {
    held_unpacking_mark(false).await;
}

async fn held_unpacking_mark(remove: bool) {
    let archive: &[u8] = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    use crate::post_processing::settings::PostProcessingSettingsQueries;
    rig.db
        .save_post_processing_settings(&crate::post_processing::model::PostProcessingSettings {
            unacceptable_extensions: vec!["txt".into()],
            unwanted_extension_action:
                crate::post_processing::model::UnwantedExtensionAction::FailJob,
            ..Default::default()
        })
        .unwrap();
    let files: [(&str, &[u8]); 1] = [("set.rar", archive)];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set", &files, 128, false,
        ))))
        .await
        .unwrap();
    let db = rig.db.clone();
    let (control, ended) = tokio::task::spawn_blocking(move || hold_graph_checkpoint(&db, job_id))
        .await
        .unwrap();
    let settling = || {
        rig.service
            .inner
            .settling
            .load(std::sync::atomic::Ordering::SeqCst)
    };
    let mut settled = rig.service.inner.settled.subscribe();
    settled.borrow_and_update();
    fetch_pieces(&rig.service, job_id, archive, None, |_| {}).await;
    // A turn that ends still settling has the mark out.
    loop {
        settled.changed().await.unwrap();
        if settling() {
            break;
        }
    }
    let unpack_over = |job_id| {
        rig.db
            .get_torrent(job_id)
            .unwrap()
            .is_some_and(|row| row.unpack_over)
    };
    assert!(!unpack_over(job_id));

    if !remove {
        // The mark's write fails once the hold ends: the row stays owed,
        // and the checkpoint its failure made due writes the mark, and the
        // torrent completes once.
        let seams = &rig.service.inner.holds.seams;
        seams.unpack_over_fails.store(true, Ordering::Release);
        control.cancel();
        assert!(ended.await.unwrap().is_err());
        settled.wait_for(|_| unpack_over(job_id)).await.unwrap();
        assert!(!seams.unpack_over_fails.load(Ordering::Acquire));
        let row = rig.db.get_torrent(job_id).unwrap().unwrap();
        assert!(row.completed_at_ms.is_some());
        assert_eq!(row.download_ends, 1);
        let view = rig.service.torrent(job_id).await.unwrap();
        assert_eq!(view.unpack_end.unwrap().result, UnpackResult::Refused);
        rig.service.stop().await;
        return;
    }

    // The removal takes it out of the live torrents at once; its history
    // row waits on its lane behind the hold, which here is no checkpoint of
    // its tee for the removal to end.
    let mut published = rig.service.inner.published.subscribe();
    published.borrow_and_update();
    let removal = {
        let service = rig.service.clone();
        tokio::spawn(async move { service.remove(job_id, false).await })
    };
    while rig.service.torrent(job_id).await.is_some() {
        published.changed().await.unwrap();
    }
    // The mark lands first on its lane and finds the torrent gone; the
    // history row lands after it.
    control.cancel();
    assert!(ended.await.unwrap().is_err());
    removal.await.unwrap().unwrap();
    while settling() {
        settled.changed().await.unwrap();
    }
    assert!(rig.service.torrent(job_id).await.is_none());
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_some());
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    rig.service.stop().await;
}

// The rows and script events of one torrent that unpacks and completes
// with no hold, the events in the order they are written: the same as the
// settle loop wrote when it waited on each unpacking write in its turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_torrents_unpacking_writes_what_it_wrote_when_the_loop_waited() {
    use crate::persistence::sql_runtime::SqlRuntime;
    use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries as _;

    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.db.enable_queue_scripts_for_test(rig.dir.path());
    rig.service.open().await.unwrap();
    let sample = vec![0x5a_u8; 300];
    let files: [(&str, &[u8]); 2] = [("set.rar", archive), ("sample.mkv", &sample)];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set", &files, 128, false,
        ))))
        .await
        .unwrap();
    let whole: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.to_vec()).collect();
    let mut dir = Location::local("");
    fetch_pieces(&rig.service, job_id, &whole, None, |torrent| {
        dir = torrent.store.as_ref().unwrap().files().dir();
    })
    .await;
    stored_complete(&rig, job_id).await;
    let mut settled = rig.service.inner.settled.subscribe();
    settled
        .wait_for(|_| rig.db.get_torrent(job_id).unwrap().unwrap().unpack_over)
        .await
        .unwrap();
    rig.db.admitted_so_far().await;
    let events = || {
        let datastore = rig.db.datastore();
        rig.db
            .run_sql_blocking_read(async move {
                SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    "SELECT event FROM script_event_queue ORDER BY seq",
                    &[],
                )
                .await?
                .iter()
                .map(|row| row.text("event"))
                .collect::<Result<Vec<_>, _>>()
            })
            .unwrap()
    };
    let row = rig.db.get_torrent(job_id).unwrap().unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    let completed = format!(
        "outputs={:?} over={} end={:?} ends={} completed={} history={} \
         state={:?} work={} placed={:?} held={} events={:?}",
        rig.db.torrent_outputs(job_id).unwrap(),
        row.unpack_over,
        row.unpack_end.map(|end| (end.result, end.cause, end.why)),
        row.download_ends,
        row.completed_at_ms.is_some(),
        rig.db.get_job_history(job_id.0).unwrap().is_some(),
        view.state,
        rig.service.unpacking_dir(job_id).exists(),
        std::fs::read(dir.join("small.txt"))
            .ok()
            .map(|bytes| bytes.len()),
        held_by(&rig, job_id).len(),
        events(),
    );
    rig.service.remove(job_id, true).await.unwrap();
    rig.db.admitted_so_far().await;
    let history = rig.db.get_job_history(job_id.0).unwrap().unwrap();
    let removed = format!(
        "status={:?} torrent={} small={} events={:?}",
        history.status.as_str(),
        rig.db.get_torrent(job_id).unwrap().is_some(),
        dir.join("small.txt").exists(),
        events(),
    );
    assert_eq!(
        completed,
        "outputs=[\"small.txt\"] over=true end=Some((Whole, None, None)) ends=1 \
         completed=true history=false state=Seeding work=false placed=Some(290) held=3 \
         events=[\"TORRENT_DOWNLOADED\", \"JOB_DOWNLOADED\", \"JOB_FINISHED\", \
         \"URL_COMPLETED\"]"
    );
    assert_eq!(
        removed,
        "status=\"complete\" torrent=false small=false events=[\"TORRENT_DOWNLOADED\", \
         \"JOB_DOWNLOADED\", \"JOB_FINISHED\", \"URL_COMPLETED\", \"SEEDING_STOPPED\", \
         \"URL_COMPLETED\"]"
    );
    rig.service.stop().await;
}

// A placing that ends unheard after its moves, as a panic ends it, wrote
// no row: the row names no file, the torrent holds none of them, and the
// file it moved stays beside the torrent's on no row. A removal with the
// torrent's files takes neither it nor the other writer's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_placing_that_panicked_names_no_file_on_the_row() {
    let (rig, job_id, dir) = unpacked_beside_with(&[], |seams| {
        another_takes(seams, "small.txt");
        seams.place_panics.store(true, Ordering::Release);
    })
    .await;
    assert!(rig.db.torrent_outputs(job_id).unwrap().is_empty());
    let base = resolved(&Location::local(&dir));
    let held = held_by(&rig, job_id);
    assert!(!held.contains(&base.join("small.txt")), "{held:?}");
    assert!(!held.contains(&base.join("small (1).txt")), "{held:?}");
    assert_eq!(std::fs::read(dir.join("small (1).txt")).unwrap(), SMALL_TXT);
    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(std::fs::read(dir.join("small.txt")).unwrap(), b"another's");
    assert_eq!(std::fs::read(dir.join("small (1).txt")).unwrap(), SMALL_TXT);
    rig.service.stop().await;
}

// A name the row kept from an earlier placing with no file at it goes from
// the row as the next placing is recorded; one with a file at it stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kept_name_with_no_file_goes_from_the_row() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(&save).unwrap();
    let (job_id, whole) = added_flat(&rig, "first", &save).await;
    std::fs::write(save.join("kept.txt"), b"delivered before").unwrap();
    rig.db
        .finish_torrent_unpack(
            job_id,
            &["kept.txt".to_owned(), "gone.txt".to_owned()],
            &[],
            &[],
            &UnpackEnd::whole(),
        )
        .unwrap();
    fetched_and_completed(&rig, job_id, &whole).await;
    assert_eq!(
        rig.db.torrent_outputs(job_id).unwrap(),
        ["kept.txt", "small.txt"]
    );
    assert_eq!(
        std::fs::read(save.join("kept.txt")).unwrap(),
        b"delivered before"
    );
    rig.service.stop().await;
}

// A page of a torrent's files is that window of its whole list: the same
// files, levels and share in hand as the whole read gives, before any piece
// is had and with some had, and each page says how many files there are.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_page_of_files_is_the_window_of_the_whole_list() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let bodies: Vec<Vec<u8>> = (0..5u8)
        .map(|n| vec![n + 1; 100 + 90 * usize::from(n)])
        .collect();
    let names: Vec<String> = (0..5).map(|n| format!("paged/f{n}.bin")).collect();
    let files: Vec<(&str, &[u8])> = names
        .iter()
        .zip(&bodies)
        .map(|(name, body)| (name.as_str(), body.as_slice()))
        .collect();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "paged", &files, 128, false,
        ))))
        .await
        .unwrap();
    let whole: Vec<u8> = bodies.concat();

    let compare = || async {
        let view = rig.service.torrent(job_id).await.unwrap();
        let every: Vec<_> = view
            .files
            .iter()
            .map(|file| (file.clone(), view.file_progress(file)))
            .collect();
        assert_eq!(every.len(), 5);
        for offset in 0..=every.len() + 1 {
            for limit in 0..=every.len() + 1 {
                let page = rig
                    .service
                    .torrent_files(job_id, offset, limit)
                    .await
                    .unwrap();
                let end = (offset + limit).min(every.len());
                let window = every.get(offset.min(every.len())..end).unwrap_or(&[]);
                assert_eq!(page.total, every.len(), "{offset} {limit}");
                assert_eq!(page.files, window, "{offset} {limit}");
            }
        }
        every
    };
    let before = compare().await;
    assert!(before.iter().all(|(_, share)| *share == 0.0));

    fetch_pieces(&rig.service, job_id, &whole, Some(&[0, 3, 6]), |_| {}).await;
    // Its session counts the pieces once it checks them.
    let handle = handle_of(&rig.service, job_id).await;
    rig.service.recheck(job_id).await.unwrap();
    handle.wait_until_initialized().await.unwrap();
    let after = compare().await;
    assert!(after.iter().any(|(_, share)| *share > 0.0), "{after:?}");

    // The session's own read of a range is that window of its whole
    // figures, 0 past the last file, live or paused.
    let windows = || {
        let every = handle.stats().file_progress;
        assert_eq!(every.len(), 5);
        assert!(every.iter().any(|have| *have > 0), "{every:?}");
        for start in 0..=every.len() + 1 {
            for end in start..=every.len() + 2 {
                let window: Vec<u64> = (start..end)
                    .map(|file| every.get(file).copied().unwrap_or(0))
                    .collect();
                assert_eq!(handle.file_progress_of(start..end), Some(window));
            }
        }
    };
    windows();
    rig.service.pause(job_id).await.unwrap();
    assert!(handle.is_paused());
    windows();
    rig.service.stop().await;
}

// The unpacked files are paged in SQL in the order the row keeps them: each
// page is that window of the whole list, a page that reaches the end says
// none follow, and a page of none reads nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_unpacked_files_are_paged_in_the_rows_order() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(&save).unwrap();
    let (job_id, whole) = added_flat(&rig, "first", &save).await;
    let kept: Vec<String> = ["e.txt", "b.txt", "d.txt", "a.txt", "c.txt"]
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    for name in &kept {
        std::fs::write(save.join(name), name.as_bytes()).unwrap();
    }
    rig.db
        .finish_torrent_unpack(job_id, &kept, &[], &[], &UnpackEnd::whole())
        .unwrap();
    fetched_and_completed(&rig, job_id, &whole).await;
    let every = rig.db.torrent_outputs(job_id).unwrap();
    assert_eq!(every.len(), 6, "{every:?}");
    let listed = rig.service.unpacked_files(job_id).await.unwrap();

    for offset in 0..=every.len() + 1 {
        for limit in 0..=every.len() + 1 {
            let end = (offset + limit).min(every.len());
            let window = every.get(offset.min(every.len())..end).unwrap_or(&[]);
            assert_eq!(
                rig.db.torrent_outputs_page(job_id, offset, limit).unwrap(),
                window,
                "{offset} {limit}"
            );
            let (page, more) = rig
                .service
                .unpacked_files_page(job_id, offset, limit)
                .await
                .unwrap();
            let want = listed.get(offset.min(listed.len())..end).unwrap_or(&[]);
            assert_eq!(page, want, "{offset} {limit}");
            assert_eq!(
                more,
                limit > 0 && offset + limit < every.len(),
                "{offset} {limit}"
            );
        }
    }
    // A completed-files page that starts past 4G entries is past every
    // unpacked file, on every pointer width.
    for past in 0..=every.len() as u64 + 2 {
        let page = rig
            .service
            .completed_files(job_id, (1_u64 << 32) + past, 10)
            .await
            .unwrap()
            .unwrap();
        assert!(page.files.is_empty(), "{past}: {:?}", page.files);
        assert_eq!(page.next, None, "{past}");
    }
    rig.service.stop().await;
}

// A torrent of `first.rar` and `first.mkv` laid flat in a folder, complete,
// with `small.txt` unpacked beside them and on its row; and another folder
// that holds someone else's file at each of `theirs`, each holding its own
// name.
async fn unpacked_flat_and_a_taken_folder(theirs: &[&str]) -> (Rig, JobId, PathBuf, PathBuf) {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(&save).unwrap();
    let (job_id, whole) = added_flat(&rig, "first", &save).await;
    fetched_and_completed(&rig, job_id, &whole).await;
    assert_eq!(rig.db.torrent_outputs(job_id).unwrap(), ["small.txt"]);
    let there = rig.dir.path().join("there");
    std::fs::create_dir_all(&there).unwrap();
    for name in theirs {
        std::fs::write(there.join(name), name.as_bytes()).unwrap();
    }
    (rig, job_id, save, there)
}

// Operator ruling, 2026-11-16 (PR 129 question 10), for a move: an
// unpacked file is never dropped and never replaces the file there. A move
// of the torrent to a folder where someone else has a file of an unpacked
// file's name leaves their file as it was; the unpacked file lands beside
// it under the next number, the row and what the torrent holds name that
// one only, and a removal with the torrent's files leaves theirs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_moved_torrents_unpacked_file_never_takes_a_name_someone_else_holds() {
    let (rig, job_id, save, there) = unpacked_flat_and_a_taken_folder(&["small.txt"]).await;
    rig.service
        .set_location(job_id, there.to_string_lossy().into_owned())
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(there.join("small.txt")).unwrap(),
        b"small.txt"
    );
    assert_eq!(
        std::fs::read(there.join("small (1).txt")).unwrap(),
        SMALL_TXT
    );
    assert!(!save.join("small.txt").exists(), "it moved");
    assert!(there.join("first.rar").exists());
    assert_eq!(rig.db.torrent_outputs(job_id).unwrap(), ["small (1).txt"]);
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(
        stored.files_dir.as_deref(),
        Some(there.to_string_lossy().as_ref())
    );
    let base = resolved(&Location::local(&there));
    let held = held_by(&rig, job_id);
    assert!(held.contains(&base.join("small (1).txt")), "{held:?}");
    assert!(!held.contains(&base.join("small.txt")), "{held:?}");
    assert!(
        !held.contains(&resolved(&Location::local(&save)).join("small.txt")),
        "{held:?}"
    );

    rig.service.remove(job_id, true).await.unwrap();
    assert!(!there.join("small (1).txt").exists(), "its own file goes");
    assert!(!there.join("first.rar").exists());
    assert_eq!(
        std::fs::read(there.join("small.txt")).unwrap(),
        b"small.txt"
    );
    rig.service.stop().await;
}

// The same for the move a complete torrent makes from its download path to
// its save path, which replaces a file of the torrent's own name there
// (`Existing::Replace`): what it unpacked replaces nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_torrents_move_never_puts_an_unpacked_file_over_another() {
    let archive = include_bytes!(concat!(
        std::env!("CARGO_MANIFEST_DIR"),
        "/../weaver-server-core/tests/fixtures/rar5/rar5_store.rar"
    ));
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (incoming, done) = (rig.dir.path().join("incoming"), rig.dir.path().join("done"));
    std::fs::create_dir_all(&incoming).unwrap();
    std::fs::create_dir_all(&done).unwrap();
    std::fs::write(done.join("small.txt"), b"theirs").unwrap();
    std::fs::write(done.join("first.mkv"), b"older").unwrap();
    let done_text = done.to_string_lossy().into_owned();
    let sample = vec![b'f'; 300];
    let files: [(&str, &[u8]); 2] = [("first.rar", archive), ("first.mkv", &sample)];
    let job_id = rig
        .service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(done_text.clone()),
                download_path: Some(incoming.to_string_lossy().into_owned()),
                layout: Some(ContentLayout::NoSubfolder),
                ..Placement::default()
            },
            ..request(AddSource::Metainfo(metainfo("first", &files, 128, false)))
        })
        .await
        .unwrap();
    let whole: Vec<u8> = files.iter().flat_map(|(_, bytes)| bytes.to_vec()).collect();
    let mut published = rig.service.inner.published.subscribe();
    fetch_pieces(&rig.service, job_id, &whole, None, |_| {}).await;
    published
        .wait_for(|_| {
            let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
            stored.files_dir.as_deref() == Some(done_text.as_str())
        })
        .await
        .unwrap();
    // The torrent's own file took the place of the one there, as its move
    // does; its unpacked file did not.
    assert_eq!(std::fs::read(done.join("first.mkv")).unwrap(), sample);
    assert_eq!(std::fs::read(done.join("small.txt")).unwrap(), b"theirs");
    assert_eq!(
        std::fs::read(done.join("small (1).txt")).unwrap(),
        SMALL_TXT
    );
    assert!(!incoming.join("small.txt").exists());
    assert_eq!(rig.db.torrent_outputs(job_id).unwrap(), ["small (1).txt"]);

    rig.service.remove(job_id, true).await.unwrap();
    assert!(!done.join("small (1).txt").exists());
    assert_eq!(std::fs::read(done.join("small.txt")).unwrap(), b"theirs");
    rig.service.stop().await;
}

// A move whose row will not be written did not happen: the unpacked file
// and the torrent's own files are back where they were, the row names
// them there, and the folder they went to holds what it held.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_that_is_not_recorded_puts_every_file_back() {
    let (rig, job_id, save, there) = unpacked_flat_and_a_taken_folder(&["small.txt"]).await;
    rig.service
        .inner
        .holds
        .seams
        .move_record_fails
        .store(true, Ordering::Release);
    rig.service
        .set_location(job_id, there.to_string_lossy().into_owned())
        .await
        .unwrap_err();
    assert_eq!(std::fs::read(save.join("small.txt")).unwrap(), SMALL_TXT);
    assert!(save.join("first.rar").exists());
    assert!(save.join("first.mkv").exists());
    assert_eq!(files_under(&there), [there.join("small.txt")]);
    assert_eq!(
        std::fs::read(there.join("small.txt")).unwrap(),
        b"small.txt"
    );
    assert_eq!(rig.db.torrent_outputs(job_id).unwrap(), ["small.txt"]);
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(
        stored.files_dir.as_deref(),
        Some(save.to_string_lossy().as_ref())
    );
    let dir = rig.service.inner.live.lock().await[&job_id]
        .store
        .as_ref()
        .unwrap()
        .files()
        .dir();
    assert_eq!(dir, save, "read where it was");
    rig.service.stop().await;
}

// A move that ends unrecorded while someone else's files took the names two
// of the torrent's files left: neither is replaced by the put-back, and
// neither is the torrent's afterwards. The unpacked file's name leaves the
// row, the torrent's pieces are checked against what is at the old place (so
// the file there is not served as the torrent's), and a removal with the
// torrent's files leaves the one it does not list and takes the one it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_move_gives_up_the_names_someone_took_meanwhile() {
    let (rig, job_id, save, there) = unpacked_flat_and_a_taken_folder(&[]).await;
    let whole = handle_of(&rig.service, job_id).await.stats().total_bytes;
    let taken = save.clone();
    *locked(&rig.service.inner.holds.seams.move_record_meets) = Some(Box::new(move || {
        std::fs::write(taken.join("small.txt"), b"theirs").unwrap();
        std::fs::write(taken.join("first.mkv"), b"theirs too").unwrap();
    }));
    rig.service
        .inner
        .holds
        .seams
        .move_record_fails
        .store(true, Ordering::Release);
    rig.service
        .set_location(job_id, there.to_string_lossy().into_owned())
        .await
        .unwrap_err();
    assert_eq!(std::fs::read(save.join("small.txt")).unwrap(), b"theirs");
    assert_eq!(
        std::fs::read(save.join("first.mkv")).unwrap(),
        b"theirs too"
    );
    assert!(save.join("first.rar").exists(), "it went back");
    assert_eq!(std::fs::read(there.join("small.txt")).unwrap(), SMALL_TXT);
    let mut stayed = files_under(&there);
    stayed.sort();
    assert_eq!(
        stayed,
        [there.join("first.mkv"), there.join("small.txt")],
        "what could not go back stays where the move put it"
    );
    assert_eq!(
        rig.db.torrent_outputs(job_id).unwrap(),
        Vec::<String>::new()
    );
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(
        stored.files_dir.as_deref(),
        Some(save.to_string_lossy().as_ref())
    );
    let held = held_by(&rig, job_id);
    assert!(
        !held.contains(&resolved(&Location::local(&save)).join("small.txt")),
        "{held:?}"
    );
    // The check after the failed move reads the old place: the pieces of
    // the file someone put there do not pass.
    let handle = handle_of(&rig.service, job_id).await;
    handle.wait_until_initialized().await.unwrap();
    assert!(handle.stats().progress_bytes < whole);

    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(std::fs::read(save.join("small.txt")).unwrap(), b"theirs");
    assert!(!save.join("first.mkv").exists(), "a file it lists goes");
    assert!(!save.join("first.rar").exists());
    rig.service.stop().await;
}

// A failed move whose row could not take back what the torrent unpacked: the
// files are back, and the row names no unpacked one, so a removal with the
// torrent's files takes the files it lists and leaves the unpacked one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_move_whose_row_stays_set_aside_leaves_what_was_unpacked() {
    let (rig, job_id, save, there) = unpacked_flat_and_a_taken_folder(&[]).await;
    rig.service
        .inner
        .holds
        .seams
        .move_record_fails
        .store(true, Ordering::Release);
    rig.service
        .inner
        .holds
        .seams
        .move_undo_fails
        .store(true, Ordering::Release);
    rig.service
        .set_location(job_id, there.to_string_lossy().into_owned())
        .await
        .unwrap_err();
    assert_eq!(std::fs::read(save.join("small.txt")).unwrap(), SMALL_TXT);
    assert_eq!(files_under(&there), Vec::<PathBuf>::new());
    assert_eq!(
        rig.db.torrent_outputs(job_id).unwrap(),
        Vec::<String>::new()
    );
    rig.service.remove(job_id, true).await.unwrap();
    assert_eq!(std::fs::read(save.join("small.txt")).unwrap(), SMALL_TXT);
    assert!(!save.join("first.rar").exists());
    assert!(!save.join("first.mkv").exists());
    rig.service.stop().await;
}

// A crash between the write that sets the row aside and the write that
// records the move, the files moved by then. Nothing undoes it at the next
// start: what it unpacked is off the row, the row still says the old place,
// so its files show as missing, and a removal with its files deletes none
// where they went. The operator sets the location to where the files went:
// the move keeps them there, the torrent is checked and has every piece
// again, and a removal with its files takes those it lists there and leaves
// what was unpacked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_move_cut_off_by_a_crash_is_set_right_by_a_new_location() {
    for set_right in [false, true] {
        let (rig, job_id, save, there) = unpacked_flat_and_a_taken_folder(&[]).await;
        let whole = handle_of(&rig.service, job_id).await.stats().total_bytes;
        let there_text = there.to_string_lossy().into_owned();
        rig.service
            .inner
            .holds
            .seams
            .move_record_dies
            .store(true, Ordering::Release);
        rig.service
            .set_location(job_id, there_text.clone())
            .await
            .unwrap_err();
        rig.service.stop().await;
        rig.db.prune_orphan_active_state(JobId(u64::MAX)).unwrap();

        let all = [
            there.join("first.mkv"),
            there.join("first.rar"),
            there.join("small.txt"),
        ];
        let at = |dir: &Path| {
            let mut files = files_under(dir);
            files.sort();
            files
        };
        assert_eq!(at(&there), all, "the files had moved");
        assert_eq!(at(&save), Vec::<PathBuf>::new());
        assert_eq!(
            rig.db.torrent_outputs(job_id).unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            rig.db.get_torrent(job_id).unwrap().unwrap().files_dir,
            Some(save.to_string_lossy().into_owned())
        );

        let again = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
        reopen(&again).await;
        assert_eq!(
            again.torrent(job_id).await.unwrap().state,
            TorrentState::FilesMissing
        );
        if set_right {
            again.set_location(job_id, there_text).await.unwrap();
            again.opened(job_id).await;
            let handle = handle_of(&again, job_id).await;
            handle.wait_until_initialized().await.unwrap();
            assert_eq!(handle.stats().progress_bytes, whole);
            assert_ne!(
                again.torrent(job_id).await.unwrap().state,
                TorrentState::FilesMissing
            );
            assert_eq!(
                rig.db.get_torrent(job_id).unwrap().unwrap().files_dir,
                Some(there.to_string_lossy().into_owned())
            );
            assert_eq!(
                rig.db.torrent_outputs(job_id).unwrap(),
                Vec::<String>::new()
            );
        }
        again.remove(job_id, true).await.unwrap();
        let left: &[PathBuf] = if set_right { &all[2..] } else { &all };
        assert_eq!(at(&there), left);
        again.stop().await;
    }
}

// A move onto a folder that already holds the torrent's file keeps that
// file, checks it, and seeds from it; the file is the torrent's from then
// on, and a removal with the torrent's files deletes it (libtorrent
// `dont_replace` with `need_full_check`, src/storage_utils.cpp and
// `torrent::on_storage_moved`; qBittorrent `SessionImpl::removeTorrent`
// deletes every file the torrent lists). A file there under a name the
// torrent does not list stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_a_move_kept_is_deleted_with_the_torrents_files() {
    let (rig, job_id, data, save, taken) = super::moves::seeding_beside_a_taken_name().await;
    // The file at the new place is the torrent's own, as when the operator
    // points the torrent at a folder its files are already in.
    std::fs::write(taken.join("a.bin"), &data).unwrap();
    std::fs::write(taken.join("notes.txt"), b"notes").unwrap();
    rig.service
        .set_location(job_id, taken.to_string_lossy().into_owned())
        .await
        .unwrap();
    let handle = handle_of(&rig.service, job_id).await;
    handle.wait_until_initialized().await.unwrap();
    assert_eq!(handle.stats().progress_bytes, data.len() as u64);

    // It seeds with no goal met: the removal is confirmed.
    rig.service.remove(job_id, true).await.unwrap();
    assert!(
        !taken.join("a.bin").exists(),
        "the kept file is the torrent's"
    );
    assert_eq!(std::fs::read(taken.join("notes.txt")).unwrap(), b"notes");
    // The copy the move left behind is no longer the torrent's.
    assert_eq!(std::fs::read(save.join("a.bin")).unwrap(), data);
    rig.service.stop().await;
}

// A start without torrents leaves a torrent a stop left retiring as it is:
// its row stays and nothing of it is archived. The next start with torrents
// finishes the removal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_without_torrents_leaves_a_retiring_torrent_as_it_is() {
    use crate::persistence::ArchiveNews;
    use crate::torrents::TorrentAvailability;
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (news, mut heard) = tokio::sync::mpsc::unbounded_channel();
    rig.db.hear_archive_news(move |said| {
        let _ = news.send(said);
    });
    let bytes = [0x5a_u8; 300];
    let files: [(&str, &[u8]); 1] = [("ember.mkv", &bytes)];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "ember", &files, 128, false,
        ))))
        .await
        .unwrap();
    crate::persistence::connection::ARCHIVE_REFUSED
        .lock()
        .unwrap()
        .push_back(crate::StateError::OutOfSpace(
            crate::persistence::NoRoom::Full,
        ));
    rig.service.remove(job_id, false).await.unwrap();
    assert_eq!(heard.recv().await, Some(ArchiveNews::Kept(job_id)));
    rig.service.stop().await;

    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    let work = rig.dir.path().join("work");
    let before = rig.db.get_torrent(job_id).unwrap().expect("left retiring");
    crate::operations::recover_server_state_with(
        &rig.db,
        &data,
        &Location::local(&work),
        TorrentAvailability::UNAVAILABLE,
    )
    .await
    .unwrap();
    assert_eq!(rig.db.get_torrent(job_id).unwrap(), Some(before));
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_none());

    crate::operations::recover_server_state_with(
        &rig.db,
        &data,
        &Location::local(&work),
        TorrentAvailability::AVAILABLE,
    )
    .await
    .unwrap();
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_some());
}

// A complete torrent's completed files are those of its own file list it
// wants and has, in its order, under the folder its files are in: a file
// it ignored is not one, and neither is anything else of a shared folder it
// was placed in. Its history row keeps that list once it is removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_torrents_completed_files_are_the_wanted_files_of_its_list() {
    use crate::torrents::FilePriority;
    let (a, b, c) = ([1_u8; 2000], [2_u8; 1000], [3_u8; 1000]);
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(&save).unwrap();
    std::fs::write(save.join("other.mkv"), b"another job's").unwrap();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            placement: Placement {
                save_path: Some(save.to_string_lossy().into_owned()),
                layout: Some(ContentLayout::NoSubfolder),
                ..Placement::default()
            },
            unpack: Some(false),
            ..request(AddSource::Metainfo(metainfo(
                "placed",
                &[("sub/a.bin", &a), ("b.sample", &b), ("c.bin", &c)],
                1000,
                false,
            )))
        })
        .await
        .unwrap();
    rig.service
        .set_file_priorities(job_id, &[(1, FilePriority::Ignored)])
        .await
        .unwrap();
    assert_eq!(
        rig.service.completed_files(job_id, 0, 10).await.unwrap(),
        None,
        "nothing is completed before the torrent is"
    );
    let whole: Vec<u8> = [&a[..], &b, &c].concat();
    fetch_every_piece(&rig.service, job_id, &whole).await;
    super::unpacking::stored_complete(&rig.service, &rig.db, job_id).await;
    assert_eq!(rig.service.torrent(job_id).await.unwrap().storage_dir, None);

    let all = rig
        .service
        .completed_files(job_id, 0, 10)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(all.root, save);
    assert_eq!(
        all.files,
        [
            (0, "sub/a.bin".to_owned(), 2000),
            (2, "c.bin".to_owned(), 1000)
        ]
    );
    assert_eq!(all.next, None);
    let first = rig
        .service
        .completed_files(job_id, 0, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.files, [(0, "sub/a.bin".to_owned(), 2000)]);
    assert_eq!(first.next, Some(0));
    let rest = rig
        .service
        .completed_files(job_id, 1, 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rest.files, [(2, "c.bin".to_owned(), 1000)]);
    assert_eq!(rest.next, None);

    rig.service.remove(job_id, false).await.unwrap();
    assert!(matches!(
        rig.service.completed_files(job_id, 0, 10).await,
        Err(ActionError::NotFound(_))
    ));
    let listed = rig
        .db
        .history_completed_files_page(job_id.0, 0, 10)
        .unwrap()
        .expect("its history row lists its completed files");
    assert_eq!(PathBuf::from(&listed.root), save);
    assert_eq!(
        listed.files,
        [(0, "sub/a.bin".to_owned()), (1, "c.bin".to_owned())]
    );
    rig.service.stop().await;
}

// A torrent removed with its files held none whole as it left; one removed
// short of complete lists nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_removed_with_its_files_or_short_lists_no_completed_file() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, _) = with_every_piece(&rig).await;
    rig.service.remove(job_id, true).await.unwrap();
    let listed = rig
        .db
        .history_completed_files_page(job_id.0, 0, 10)
        .unwrap()
        .expect("its history row says what it held");
    assert!(listed.files.is_empty());

    let data = [5_u8; 3000];
    let short = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Metainfo(metainfo(
                "short",
                &[("short/a.bin", &data)],
                1000,
                false,
            )))
        })
        .await
        .unwrap();
    rig.service.remove(short, false).await.unwrap();
    assert_eq!(
        rig.db.history_completed_files_page(short.0, 0, 10).unwrap(),
        None
    );
    rig.service.stop().await;
}

// Every write of a step of a torrent's unpacking ending answers once on
// the channel it was queued with, for its torrent: its own result when it
// runs, through the queue or in place, and that it never ran when it is
// dropped unrun, as a queue that refuses it drops it, or ends in a panic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_steps_write_answers_once_whether_it_runs_is_dropped_or_panics() {
    use crate::torrents::service::{Answer, StepLanding as Landing, answering};

    let rig = rig(set_clock());
    let (to, mut answers) = tokio::sync::mpsc::unbounded_channel::<Landing>();

    // Through the queue: its own answer.
    let ran = answering(Answer::new(JobId(7), &to), |_| Ok(()));
    rig.db
        .try_queue_job_write(JobId(7), WriteLabel::Test, ran)
        .unwrap();
    let failed = answering(Answer::new(JobId(7), &to), |_| {
        Err(crate::StateError::Database(
            crate::persistence::StoreFault::injected("refused"),
        ))
    });
    rig.db
        .try_queue_job_write(JobId(7), WriteLabel::Test, failed)
        .unwrap();
    let first = answers.recv().await.unwrap();
    assert!(matches!(
        first,
        Landing {
            job_id: JobId(7),
            recorded: Ok(Ok(()))
        }
    ));
    let second = answers.recv().await.unwrap();
    assert!(matches!(
        second,
        Landing {
            job_id: JobId(7),
            recorded: Ok(Err(_))
        }
    ));
    rig.db.flush_write_queue().await.unwrap();
    assert!(answers.try_recv().is_err(), "one answer a write");

    // Dropped unrun.
    drop(answering(Answer::new(JobId(8), &to), |_| Ok(())));
    let dropped = answers.try_recv().unwrap();
    assert!(matches!(
        dropped,
        Landing {
            job_id: JobId(8),
            recorded: Err(_)
        }
    ));

    // Ended in a panic.
    let write = answering(Answer::new(JobId(9), &to), |_| panic!("a step's write"));
    let db = rig.db.clone();
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || write(&db)));
    assert!(panicked.is_err());
    let unwound = answers.try_recv().unwrap();
    assert!(matches!(
        unwound,
        Landing {
            job_id: JobId(9),
            recorded: Err(_)
        }
    ));
    assert!(answers.try_recv().is_err(), "one answer a write");
    rig.service.stop().await;
}
