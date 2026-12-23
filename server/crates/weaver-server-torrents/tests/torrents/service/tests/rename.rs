// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::history::queries::HistoryQueries;
use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::rename::RenameCode;
use weaver_server_auth::auth::CallerScope;
use weaver_server_disk::store::Location;

// The code a refused rename gave, or none for anything else.
fn code(result: Result<(), ActionError>) -> Option<RenameCode> {
    match result {
        Err(ActionError::Rename(refusal)) => Some(refusal.code),
        _ => None,
    }
}

// The refusal a rename gave.
fn refusal(result: Result<(), ActionError>) -> crate::torrents::rename::RenameRefusal {
    match result {
        Err(ActionError::Rename(refusal)) => refusal,
        other => panic!("not a refused rename: {other:?}"),
    }
}

// A torrent of two files under a folder of its own, `set`, each in hand:
// `set/a.bin` and `set/sub/b.bin`, and its folder.
async fn two_files(rig: &Rig) -> (JobId, PathBuf) {
    let (a, b) = ([1_u8; 3000], [2_u8; 3000]);
    let whole: Vec<u8> = a.iter().chain(b.iter()).copied().collect();
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "set",
            &[("a.bin", &a), ("sub/b.bin", &b)],
            1000,
            false,
        ))))
        .await
        .unwrap();
    fetch_every_piece(&rig.service, job_id, &whole).await;
    let dir = PathBuf::from(
        rig.service
            .torrent(job_id)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    assert_eq!(std::fs::read(dir.join("a.bin")).unwrap(), a);
    (job_id, dir)
}

// The first file's bytes, read as a peer's request is read: through the
// storage its session reads by.
async fn first_file(service: &TorrentService, job_id: JobId) -> Vec<u8> {
    let live = service.inner.live.lock().await;
    let torrent = &live[&job_id];
    let storage = PieceStorage::new(
        Arc::clone(torrent.layout.as_ref().unwrap()),
        torrent.intake.clone().unwrap() as Arc<dyn Pieces>,
        service.resident(job_id),
    );
    let mut bytes = vec![0; 3000];
    storage.pread_exact(0, 0, &mut bytes).unwrap();
    bytes
}

// The files the torrent lists, each by the name it goes by and the one its
// metainfo gives where it goes by another.
async fn listed(rig: &Rig, job_id: JobId) -> Vec<(String, Option<String>)> {
    rig.service
        .torrent(job_id)
        .await
        .unwrap()
        .files
        .into_iter()
        .map(|file| (file.path, file.original))
        .collect()
}

// qBittorrent `TorrentsController::renameAction`: the name a torrent is
// shown by is trimmed, each line break a space, and kept; its metainfo's
// name clears it. No path changes, and its magnet link keeps the metainfo's
// name. An empty name is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_display_name_is_shown_and_kept_and_changes_no_path() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;
    let before = rig.service.torrent(job_id).await.unwrap();

    rig.service
        .rename_torrent(job_id, "  Shown\r\nas this\n ")
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(view.name, "Shown as this");
    assert_eq!(view.original_name, "set");
    assert_eq!(view.paths(), before.paths());
    assert_eq!(view.storage_dir, before.storage_dir);
    assert_eq!(view.files, before.files);
    assert_eq!(view.magnet, before.magnet);
    assert!(view.magnet.contains("dn=set"), "{}", view.magnet);
    assert_eq!(files_under(&dir).len(), 2);
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(
        (stored.name.as_str(), stored.custom_name.as_deref()),
        ("set", Some("Shown as this"))
    );

    assert_eq!(
        code(rig.service.rename_torrent(job_id, " \n ").await),
        Some(RenameCode::InvalidName)
    );
    rig.service.rename_torrent(job_id, "set").await.unwrap();
    assert_eq!(rig.service.torrent(job_id).await.unwrap().name, "set");
    assert_eq!(
        rig.db.get_torrent(job_id).unwrap().unwrap().custom_name,
        None
    );
    rig.service.stop().await;
}

// A name given to a magnet before its metainfo comes stays once it comes:
// the metainfo's name is kept beside it, never in its place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_display_name_given_before_the_metainfo_survives_its_arrival() {
    let rig = rig(set_clock());
    rig.routes.set_down(Some("down"));
    rig.service.open().await.unwrap();
    let bytes = plain("late", 1);
    let hash = parse(&bytes).unwrap().hashes.v1.unwrap().as_string();
    let job_id = rig
        .service
        .add_opened(AddRequest {
            paused: true,
            ..request(AddSource::Magnet(format!("magnet:?xt=urn:btih:{hash}")))
        })
        .await
        .unwrap();
    rig.service.rename_torrent(job_id, "Mine").await.unwrap();
    rig.service
        .resolved(job_id, Bytes::from(bytes), &[], Default::default())
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert_eq!(
        (view.name.as_str(), view.original_name.as_str()),
        ("Mine", "late")
    );
    let stored = rig.db.get_torrent(job_id).unwrap().unwrap();
    assert_eq!(
        (stored.name.as_str(), stored.custom_name.as_deref()),
        ("late", Some("Mine"))
    );
    rig.service.stop().await;
}

// libtorrent `torrent_handle::rename_file`: a file renamed moves on disk,
// is listed by its new name beside its metainfo's, is read there by a
// peer's request, and keeps its name over a restart. The folder it left,
// emptied, goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renamed_file_moves_on_disk_is_read_there_and_keeps_its_name() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;

    rig.service
        .rename_file(job_id, 0, "renamed/first.bin")
        .await
        .unwrap();
    assert!(!dir.join("a.bin").exists());
    assert_eq!(
        std::fs::read(dir.join("renamed/first.bin")).unwrap(),
        [1_u8; 3000]
    );
    rig.service.rename_file(job_id, 1, "b.bin").await.unwrap();
    assert!(!dir.join("sub").exists(), "its emptied folder went");
    let names = vec![
        ("renamed/first.bin".to_owned(), Some("a.bin".to_owned())),
        ("b.bin".to_owned(), Some("sub/b.bin".to_owned())),
    ];
    assert_eq!(listed(&rig, job_id).await, names);
    assert_eq!(first_file(&rig.service, job_id).await, [1_u8; 3000]);
    assert!(
        rig.service
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .unwrap()
            .moving
            .is_none()
    );

    // Back to its metainfo's name, it lists no other.
    rig.service
        .rename_file(job_id, 1, "sub/b.bin")
        .await
        .unwrap();
    rig.service.rename_file(job_id, 1, "b.bin").await.unwrap();

    rig.service.stop().await;
    let restarted = service_on(&rig.db, rig.dir.path(), &rig.routes, job_env(), set_clock());
    restarted.open().await.unwrap();
    let view = restarted.torrent(job_id).await.unwrap();
    let files: Vec<(String, Option<String>)> = view
        .files
        .into_iter()
        .map(|file| (file.path, file.original))
        .collect();
    assert_eq!(files, names);
    assert_eq!(view.have_bytes, 6000);
    // Its job back, its files are read under their names.
    restarted.restore_job(job_id).await;
    assert_eq!(first_file(&restarted, job_id).await, [1_u8; 3000]);
    restarted.stop().await;
}

// qBittorrent `TorrentContentHandler::renameFolder`: every file under the
// folder moves under the new one in its place. No file under the old name,
// or one already under the new, refuses it, as do padding, a file the
// torrent does not have and a name that is none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_folder_renamed_takes_every_file_under_it() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;

    rig.service
        .rename_folder(job_id, "sub", "deeper/folder")
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(dir.join("deeper/folder/b.bin")).unwrap(),
        [2_u8; 3000]
    );
    assert!(!dir.join("sub").exists());
    assert_eq!(
        listed(&rig, job_id).await[1],
        (
            "deeper/folder/b.bin".to_owned(),
            Some("sub/b.bin".to_owned())
        )
    );

    let missing = refusal(rig.service.rename_folder(job_id, "sub", "x").await);
    assert_eq!(
        (missing.code, missing.message.as_str()),
        (RenameCode::NoSuchPath, "No such folder: 'sub'.")
    );
    rig.service
        .rename_file(job_id, 0, "other/a.bin")
        .await
        .unwrap();
    let taken = refusal(rig.service.rename_folder(job_id, "deeper", "other").await);
    assert_eq!(
        (taken.code, taken.message.as_str()),
        (RenameCode::NameTaken, "The folder already exists: 'other'.")
    );
    assert_eq!(
        code(rig.service.rename_file(job_id, 9, "x.bin").await),
        Some(RenameCode::NoSuchPath)
    );
    assert_eq!(
        code(rig.service.rename_file(job_id, 0, "../x.bin").await),
        Some(RenameCode::InvalidName)
    );
    assert_eq!(
        code(
            rig.service
                .rename_file(job_id, 0, "deeper/folder/b.bin")
                .await
        ),
        Some(RenameCode::NameTaken)
    );
    assert_eq!(
        std::fs::read(dir.join("other/a.bin")).unwrap(),
        [1_u8; 3000]
    );
    rig.service.stop().await;
}

// A rename and a move of the torrent's files refuse each other, as two
// moves do.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rename_and_a_move_refuse_each_other() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;
    let set_moving = |moving: Option<Moving>| async {
        rig.service
            .inner
            .live
            .lock()
            .await
            .get_mut(&job_id)
            .unwrap()
            .moving = moving;
    };

    set_moving(Some(Moving::Dir(Location::local(
        rig.dir.path().join("elsewhere"),
    ))))
    .await;
    for refused in [
        rig.service.rename_file(job_id, 0, "x.bin").await,
        rig.service.rename_folder(job_id, "sub", "x").await,
        rig.service
            .rename_root_folder_as(CallerScope::Admin, job_id, "other")
            .await,
    ] {
        assert!(
            matches!(&refused, Err(ActionError::Invalid(text)) if text == "the torrent is already moving"),
            "{refused:?}"
        );
    }
    set_moving(Some(Moving::Rename)).await;
    let location = rig
        .dir
        .path()
        .join("elsewhere")
        .to_string_lossy()
        .into_owned();
    assert!(matches!(
        rig.service.set_location(job_id, location).await,
        Err(ActionError::Invalid(text)) if text == "the torrent is already moving"
    ));
    set_moving(None).await;
    assert!(dir.join("a.bin").exists());
    rig.service.rename_file(job_id, 0, "x.bin").await.unwrap();
    rig.service.stop().await;
}

// A rename whose request is dropped once it began goes on all the same:
// the file takes its name, on disk and as listed, and the torrent is not
// left moving, so the next rename is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rename_whose_request_is_dropped_still_ends() {
    let rig = rig(set_clock());
    let queue = queue();
    let state = queue.state().clone();
    rig.service.publish_to(queue);
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;
    let mut changes = state.subscribe_job_changes();
    {
        // Polled once, so begun, then dropped as a client that goes away
        // drops its request.
        let mut asked = std::pin::pin!(rig.service.rename_file(job_id, 0, "x.bin"));
        tokio::select! {
            biased;
            _ = &mut asked => {}
            () = std::future::ready(()) => {}
        }
    }
    loop {
        let named = listed(&rig, job_id).await[0].0 == "x.bin";
        let moving = rig.service.inner.live.lock().await[&job_id]
            .moving
            .is_some();
        if named && !moving {
            break;
        }
        changes.changed().await.unwrap();
    }
    assert!(dir.join("x.bin").exists());
    rig.service.rename_file(job_id, 0, "y.bin").await.unwrap();
    assert!(dir.join("y.bin").exists());
    rig.service.stop().await;
}

// A torrent of one file has no folder of its own: its content path is its
// file, by whatever name it has. A display name moves no path; a rename of
// its file moves its content path with it. Its folder is no root to rename.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_single_files_content_path_follows_its_file_not_its_name() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let data = [3_u8; 3000];
    let job_id = rig
        .service
        .add_opened(request(AddSource::Metainfo(metainfo(
            "one.bin",
            &[("one.bin", &data)],
            1000,
            false,
        ))))
        .await
        .unwrap();
    fetch_every_piece(&rig.service, job_id, &data).await;
    let before = rig.service.torrent(job_id).await.unwrap();
    let (save, content) = before.paths();
    assert_eq!(Path::new(&content), Path::new(&save).join("one.bin"));

    rig.service
        .rename_torrent(job_id, "Another name")
        .await
        .unwrap();
    assert_eq!(
        rig.service.torrent(job_id).await.unwrap().paths(),
        before.paths()
    );

    rig.service.rename_file(job_id, 0, "two.bin").await.unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert!(view.is_one_file());
    assert_eq!(
        view.paths(),
        (
            save.clone(),
            Path::new(&save)
                .join("two.bin")
                .to_string_lossy()
                .into_owned()
        )
    );
    assert_eq!(
        std::fs::read(Path::new(&save).join("two.bin")).unwrap(),
        data
    );
    assert_eq!(
        code(
            rig.service
                .rename_root_folder_as(CallerScope::Admin, job_id, "folder")
                .await
        ),
        Some(RenameCode::NoRootFolder)
    );

    // Renamed into a folder, its content path is the file there and its
    // save path the folder it was saved to.
    rig.service
        .rename_file(job_id, 0, "sub/three.bin")
        .await
        .unwrap();
    let view = rig.service.torrent(job_id).await.unwrap();
    assert!(view.is_one_file());
    let nested = Path::new(&save).join("sub").join("three.bin");
    assert_eq!(
        view.paths(),
        (save.clone(), nested.to_string_lossy().into_owned())
    );
    assert_eq!(std::fs::read(&nested).unwrap(), data);
    rig.service.stop().await;
}

// The torrent's folder renamed where it is: its files go with it, its
// record follows, and a later move keeps the name it was given.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_root_folder_renamed_keeps_its_name_over_a_move() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;
    let parent = dir.parent().unwrap().to_path_buf();

    rig.service
        .rename_root_folder_as(CallerScope::Admin, job_id, "Renamed")
        .await
        .unwrap();
    let stored = |rig: &Rig| {
        rig.db
            .get_torrent(job_id)
            .unwrap()
            .unwrap()
            .storage_dir
            .unwrap()
    };
    assert_eq!(Path::new(&stored(&rig)), parent.join("Renamed"));
    assert!(!dir.exists());
    assert_eq!(
        std::fs::read(parent.join("Renamed/a.bin")).unwrap(),
        [1_u8; 3000]
    );
    assert_eq!(listed(&rig, job_id).await[0], ("a.bin".to_owned(), None));
    for bad in ["", "a/b", "..", "."] {
        assert_eq!(
            code(
                rig.service
                    .rename_root_folder_as(CallerScope::Admin, job_id, bad)
                    .await
            ),
            Some(RenameCode::InvalidName),
            "{bad:?}"
        );
    }

    let elsewhere = rig.dir.path().join("elsewhere");
    rig.service
        .set_location(job_id, elsewhere.to_string_lossy().into_owned())
        .await
        .unwrap();
    assert_eq!(Path::new(&stored(&rig)), elsewhere.join("Renamed"));
    assert_eq!(
        std::fs::read(elsewhere.join("Renamed/sub/b.bin")).unwrap(),
        [2_u8; 3000]
    );
    rig.service.stop().await;
}

// A root rename onto a folder already there is not merged into it: what
// was there stays, and a removal with its files leaves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_root_rename_onto_a_folder_there_keeps_it_through_a_removal() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;
    let theirs = dir.parent().unwrap().join("Taken");
    std::fs::create_dir_all(&theirs).unwrap();
    std::fs::write(theirs.join("theirs.txt"), b"theirs").unwrap();

    rig.service
        .rename_root_folder_as(CallerScope::Admin, job_id, "Taken")
        .await
        .unwrap();
    let moved = PathBuf::from(
        rig.service
            .torrent(job_id)
            .await
            .unwrap()
            .storage_dir
            .unwrap(),
    );
    assert_ne!(moved, theirs);
    assert_eq!(std::fs::read(moved.join("a.bin")).unwrap(), [1_u8; 3000]);
    assert_eq!(files_under(&theirs), vec![theirs.join("theirs.txt")]);

    rig.service.remove(job_id, true).await.unwrap();
    assert!(files_under(&moved).is_empty());
    assert_eq!(std::fs::read(theirs.join("theirs.txt")).unwrap(), b"theirs");
    rig.service.stop().await;
}

// Files placed in a folder that is not the torrent's own have no root
// folder to rename.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_root_rename_is_refused_for_files_in_a_shared_folder() {
    let (metainfo, data) = placed_torrent();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("flat");
    std::fs::create_dir_all(&save).unwrap();
    std::fs::write(save.join("a.bin"), &data).unwrap();
    let (job_id, _) = seeding_placed(
        &rig,
        metainfo,
        Placement {
            save_path: Some(save.to_string_lossy().into_owned()),
            layout: Some(ContentLayout::NoSubfolder),
            ..Placement::default()
        },
    )
    .await;
    assert_eq!(
        code(
            rig.service
                .rename_root_folder_as(CallerScope::Admin, job_id, "folder")
                .await
        ),
        Some(RenameCode::NoRootFolder)
    );
    assert_eq!(std::fs::read(save.join("a.bin")).unwrap(), data);
    rig.service.stop().await;
}

// A file that was there before the torrent is the torrent's under any name
// it is given: a removal with the torrent's files takes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_file_there_before_the_torrent_goes_at_the_name_it_was_given() {
    let (metainfo, data) = placed_torrent();
    let rig = rig(set_clock());
    on_loopback(&rig.routes);
    rig.service.open().await.unwrap();
    let save = rig.dir.path().join("placed-here");
    std::fs::create_dir_all(save.join("placed")).unwrap();
    std::fs::write(save.join("placed/a.bin"), &data).unwrap();
    let (job_id, _) = seeding_placed(
        &rig,
        metainfo,
        Placement {
            save_path: Some(save.to_string_lossy().into_owned()),
            ..Placement::default()
        },
    )
    .await;

    rig.service
        .rename_file(job_id, 0, "kept/b.bin")
        .await
        .unwrap();
    assert_eq!(std::fs::read(save.join("placed/kept/b.bin")).unwrap(), data);
    rig.service.remove(job_id, true).await.unwrap();
    assert!(!save.join("placed").exists(), "its emptied folders go too");
    assert!(save.is_dir(), "the folder it was saved in stays");
    rig.service.stop().await;
}

// A file Weaver wrote goes at the name it was given, on a removal with its
// files and on a history delete with them after a removal without.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_written_file_renamed_is_deleted_at_its_new_name() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (removed, dir) = two_files(&rig).await;
    rig.service
        .rename_file(removed, 0, "x/a.bin")
        .await
        .unwrap();
    rig.service.remove(removed, true).await.unwrap();
    assert!(files_under(&dir).is_empty(), "{:?}", files_under(&dir));

    let (job_id, dir) = with_every_piece_of(&rig, "kept", 4).await;
    rig.service.rename_file(job_id, 0, "y/z.bin").await.unwrap();
    let renamed = dir.join("y/z.bin");
    assert!(renamed.exists());
    rig.service.remove(job_id, false).await.unwrap();
    let listed: Vec<PathBuf> = rig
        .db
        .job_history_files(&[job_id])
        .unwrap()
        .remove(&job_id)
        .unwrap_or_default()
        .into_iter()
        .map(|file| PathBuf::from(file.path))
        .collect();
    assert!(listed.contains(&renamed), "{listed:?}");
    rig.service.stop().await;
    let (deleted, outcome) = crate::history::delete_files::delete_history_rows(
        &rig.db,
        &Location::local(&rig.dir.path().join("work")),
        &[],
        std::collections::BTreeSet::from([job_id]),
        true,
        weaver_server_composition::DuplicateIdentityOnDelete::Forget,
    )
    .await;
    outcome.unwrap();
    assert!(deleted.contains(&job_id));
    assert!(files_under(&dir).is_empty(), "{:?}", files_under(&dir));
}

// A removal marked before a crash is finished at the next start with the
// names the files were given: the names stay with the torrent's row until
// the row goes, and go with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_given_stay_through_a_retiring_start_and_go_with_the_row() {
    let rig = rig(set_clock());
    rig.service.open().await.unwrap();
    let (job_id, dir) = two_files(&rig).await;
    rig.service.rename_file(job_id, 1, "c.bin").await.unwrap();
    assert_eq!(rig.db.torrent_file_names(job_id).unwrap().len(), 1);
    rig.service.stop().await;
    rig.db.mark_torrent_retiring(job_id, true).unwrap();
    assert_eq!(rig.db.torrent_file_names(job_id).unwrap().len(), 1);

    let data = rig.dir.path().join("data");
    std::fs::create_dir_all(&data).unwrap();
    crate::operations::recover_server_state(
        &rig.db,
        &data,
        &Location::local(&rig.dir.path().join("work")),
    )
    .await
    .unwrap();
    assert!(rig.db.get_job_history(job_id.0).unwrap().is_some());
    assert!(rig.db.get_torrent(job_id).unwrap().is_none());
    assert!(files_under(&dir).is_empty(), "{:?}", files_under(&dir));
    assert!(rig.db.torrent_file_names(job_id).unwrap().is_empty());
}
