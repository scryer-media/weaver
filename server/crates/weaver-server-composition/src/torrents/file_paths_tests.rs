// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_torrent_store::torrents::cross_place::Owners;

use super::TorrentInsert;
use super::cross_seed::StoredTorrents;
use super::file_index_tests::{execute, on_each_engine, v1};
use super::file_paths::{PathsWritten, TorrentFilePathsQueries, hold_paths_tx, path_hash};
use super::model::Adopted;
use super::persistence::{
    TorrentsPersistenceInsertPlacedTorrentInternalQueries, TorrentsPersistenceInsertTorrentQueries,
    TorrentsPersistenceLiveHeldPathsInternalQueries,
    TorrentsPersistenceMarkTorrentRetiringInternalQueries,
};
use super::queries::TorrentsInternalQueries;
use super::shared::{Doubt, shared_paths};
use super::test_fixture::torrent;
use crate::persistence::Database;
use crate::persistence::sql_runtime::{SqlArg, SqlEngine, SqlRuntime};

// Every row, in key order.
fn rows(db: &Database) -> Vec<(i64, i64, Vec<u8>)> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, file_index, path_hash FROM torrent_file_paths \
              ORDER BY job_id, file_index",
            &[],
        )
        .await?
        .iter()
        .map(|row| {
            Ok((
                row.i64("job_id")?,
                row.i64("file_index")?,
                row.bytes("path_hash")?,
            ))
        })
        .collect::<Result<_, crate::StateError>>()
    })
    .unwrap()
}

fn hash(path: &str) -> Vec<u8> {
    path_hash(Path::new(path)).to_vec()
}

// The metainfo of torrent `job_id`, a magnet until now, arrives.
fn arrives(db: &Database, job_id: u64, dir: &str, metainfo: &Bytes) {
    let took = db.set_torrent_metainfo(
        JobId(job_id),
        Some([job_id as u8; 20]),
        None,
        "arrived",
        metainfo,
        false,
        dir,
        None,
        &[],
        &[],
        &Adopted::default(),
        None,
        &[],
    );
    assert_eq!(took.unwrap(), PathsWritten::Written);
}

fn magnet(db: &Database, job_id: u64) {
    db.insert_torrent(&torrent(job_id, Some([job_id as u8; 20]), None), &[])
        .unwrap();
}

// As a database upgraded to the rows has them: torrents and none.
fn forget_rows(db: &Database) {
    execute(db, "DELETE FROM torrent_file_paths", vec![]);
}

// The digests of files in a folder of their own name: a path that differs
// in case alone has the same one, and any other its own.
#[test]
fn a_path_of_another_case_has_the_same_digest() {
    assert_eq!(hash("/data/Set/A.bin"), hash("/data/set/a.BIN"));
    assert_ne!(hash("/data/set/a.bin"), hash("/data/set/b.bin"));
}

// The rows come with the metainfo and go with the torrent: every file has
// one, an empty one too, but for padding.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnets_paths_are_indexed_as_its_metainfo_arrives() {
    on_each_engine("file_paths_magnet", |db| {
        magnet(db, 5);
        assert_eq!(rows(db), []);
        assert!(db.path_rows_hold(JobId(5)).unwrap());
        let metainfo = v1(&[
            ("a.bin", 700, false),
            ("pad", 324, true),
            ("empty", 0, false),
        ]);
        arrives(db, 5, "/data/t5", &metainfo);
        assert_eq!(
            rows(db),
            [
                (5, 0, hash("/data/t5/a.bin")),
                (5, 2, hash("/data/t5/empty"))
            ]
        );
        assert!(db.path_rows_hold(JobId(5)).unwrap());
        assert!(db.delete_torrent(JobId(5)).unwrap());
        assert_eq!(rows(db), []);
    })
    .await;
}

// The pass over torrents stored before the rows takes them in batches, goes
// on after a kill, and once ended is not begun again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_cut_short_ends_with_the_rows_of_an_add() {
    on_each_engine("file_paths_backfill", |db| {
        let metainfo = v1(&[("a.bin", 700, false), ("b.bin", 900, false)]);
        for job_id in 1..=70 {
            magnet(db, job_id);
            arrives(db, job_id, &format!("/data/t{job_id}"), &metainfo);
        }
        let added = rows(db);
        assert_eq!(added.len(), 140);
        forget_rows(db);
        let mut pass = db.file_paths_backfill().unwrap().unwrap();
        assert!(db.index_stored_paths(&mut pass).unwrap());
        let first = pass.indexed;
        assert!(first > 0 && first < 70);
        // Killed here: the next start reads where it got to.
        let mut pass = db.file_paths_backfill().unwrap().unwrap();
        while db.index_stored_paths(&mut pass).unwrap() {}
        assert_eq!((pass.indexed, pass.unreadable), (70 - first, 0));
        assert_eq!(rows(db), added);
        assert!(db.file_paths_backfill().unwrap().is_none());
    })
    .await;
}

// The pass a start makes, whole, then again with nothing left: that one
// writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_with_every_path_indexed_writes_nothing() {
    let db = Database::open_in_memory().unwrap();
    let on = db.clone();
    let added = tokio::task::spawn_blocking(move || {
        magnet(&on, 1);
        arrives(&on, 1, "/data/t1", &v1(&[("a.bin", 700, false)]));
        let added = rows(&on);
        forget_rows(&on);
        added
    })
    .await
    .unwrap();
    crate::operations::recovery::index_torrent_paths(db.clone()).await;
    let on = db.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(rows(&on), added);
        forget_rows(&on);
        for table in ["duplicate_backfill_state", "torrent_file_paths"] {
            for event in ["INSERT", "UPDATE", "DELETE"] {
                execute(
                    &on,
                    &format!(
                        "CREATE TRIGGER refuse_{table}_{event} BEFORE {event} ON {table} \
                         BEGIN SELECT RAISE(ABORT, 'written'); END"
                    ),
                    vec![],
                );
            }
        }
    })
    .await
    .unwrap();
    crate::operations::recovery::index_torrent_paths(db.clone()).await;
    tokio::task::spawn_blocking(move || {
        assert_eq!(rows(&db), []);
        assert!(db.file_paths_backfill().unwrap().is_none());
    })
    .await
    .unwrap();
}

// Who else lists a path: another torrent at it, not one that lists other
// files, nor one being removed; and not known while a torrent has no rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_path_is_another_torrents_while_one_lists_it() {
    on_each_engine("file_paths_shared", |db| {
        let two = v1(&[("a.bin", 700, false), ("b.bin", 900, false)]);
        let one = v1(&[("b.bin", 900, false)]);
        for (job_id, dir, metainfo) in [
            (1, "/data/set", &two),
            (2, "/data/set", &one),
            (3, "/data/other", &two),
        ] {
            magnet(db, job_id);
            arrives(db, job_id, dir, metainfo);
        }
        let paths = ["/data/set/a.bin", "/data/set/b.bin"].map(PathBuf::from);
        let ask = || shared_paths(db, JobId(1), Path::new("/data/set"), &paths);
        let shared = ask().unwrap();
        assert_eq!([0, 1].map(|at| shared.holds(at)), [false, true]);
        let by: Vec<_> = shared.files().flat_map(|(_, by)| by.to_vec()).collect();
        assert_eq!(by.len(), 1);
        assert_eq!((by[0].job_id, by[0].file), (JobId(2), 0));

        execute(
            db,
            "UPDATE torrents SET retiring = 'ended' WHERE job_id = 2",
            vec![],
        );
        assert!(ask().unwrap().is_empty());

        execute(
            db,
            "DELETE FROM torrent_file_paths WHERE job_id = 3",
            vec![],
        );
        assert!(matches!(ask(), Err(Doubt::NotIndexed(JobId(3)))));
        // The pass gives it its rows, and it lists neither path.
        let mut pass = db.file_paths_backfill().unwrap().unwrap();
        while db.index_stored_paths(&mut pass).unwrap() {}
        assert!(ask().unwrap().is_empty());
    })
    .await;
}

// A torrent whose stored metainfo does not read lists whatever is under its
// own folder, once the pass has ended, and nothing elsewhere: files there
// may be its, and no others are held back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_that_does_not_read_lists_only_its_folder() {
    on_each_engine("file_paths_unreadable", |db| {
        let one = v1(&[("a.bin", 700, false)]);
        for (job_id, dir) in [(1, "/data/set"), (2, "/data/set"), (3, "/data/other")] {
            magnet(db, job_id);
            arrives(db, job_id, dir, &one);
        }
        execute(
            db,
            "UPDATE torrent_metainfo SET metainfo = {} WHERE job_id = 2",
            vec![SqlArg::Bytes(b"not a metainfo".to_vec())],
        );
        forget_rows(db);
        let ask = |job_id, dir: &str| {
            let paths = [Path::new(dir).join("a.bin")];
            shared_paths(db, JobId(job_id), Path::new(dir), &paths)
        };
        assert!(matches!(ask(3, "/data/other"), Err(Doubt::NotIndexed(_))));

        let mut pass = db.file_paths_backfill().unwrap().unwrap();
        while db.index_stored_paths(&mut pass).unwrap() {}
        assert_eq!((pass.indexed, pass.unreadable), (3, 1));
        assert!(db.file_paths_backfill().unwrap().is_none());
        assert!(ask(3, "/data/other").unwrap().is_empty());
        let shared = ask(1, "/data/set").unwrap();
        assert!(shared.holds(0));
        assert!(!shared.confirmed(0));
        // Deeper under its folder too, and not beside it.
        assert!(ask(1, "/data/set/deeper").unwrap().holds(0));
        assert!(ask(1, "/data/settled").unwrap().is_empty());
    })
    .await;
}

// Whether torrents 1 and 2 come to one file is settled by which wrote
// first. The mark of a removal with files first: no write puts a torrent on
// its files, or on what unpacking placed for it, until it is gone. The rows
// first: the removal, which looks after its mark, finds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leaving_torrents_files_take_no_new_torrent() {
    on_each_engine("file_paths_leaving", |db| {
        let one = v1(&[("a.bin", 700, false)]);
        let lands = |job_id: u64, dir: &str, metainfo: &Bytes| {
            db.set_torrent_metainfo(
                JobId(job_id),
                Some([job_id as u8; 20]),
                None,
                "arrived",
                metainfo,
                false,
                dir,
                None,
                &[],
                &[],
                &Adopted::default(),
                None,
                &[],
            )
            .unwrap()
        };
        for job_id in 1..=4 {
            magnet(db, job_id);
        }
        arrives(db, 1, "/data/set", &one);
        db.set_torrent_made(
            JobId(1),
            &["out/film.mkv".to_owned()],
            Some(&Adopted::default()),
            false,
        )
        .unwrap();
        let ask = || {
            let paths = [PathBuf::from("/data/set/a.bin")];
            shared_paths(db, JobId(1), Path::new("/data/set"), &paths).unwrap()
        };

        // The rows first.
        arrives(db, 2, "/data/set", &one);
        db.mark_torrent_retiring(JobId(1), true).unwrap();
        assert!(ask().confirmed(0));

        // The mark first: refused, with nothing written.
        let before = rows(db);
        assert_eq!(lands(3, "/data/set", &one), PathsWritten::Leaving(JobId(1)));
        let unpacked = v1(&[("film.mkv", 700, false)]);
        assert_eq!(
            lands(3, "/data/set/out", &unpacked),
            PathsWritten::Leaving(JobId(1))
        );
        assert_eq!(rows(db), before);
        let mut added = torrent(5, Some([5; 20]), None);
        added.metainfo = Some(one.clone());
        added.storage_dir = Some("/data/set".to_owned());
        assert_eq!(
            db.insert_torrent(&added, &[]).unwrap(),
            TorrentInsert::FilesLeaving(JobId(1))
        );
        // Another name there is free, as is the name elsewhere.
        assert_eq!(
            lands(3, "/data/set", &v1(&[("b.bin", 700, false)])),
            PathsWritten::Written
        );
        assert_eq!(lands(4, "/data/else", &one), PathsWritten::Written);
        // Nor does a rename or a new folder put one on them.
        assert_eq!(
            db.record_torrent_rename(JobId(3), &[(0, Some("a.bin".to_owned()))], None, &[])
                .unwrap(),
            PathsWritten::Leaving(JobId(1))
        );
        assert_eq!(
            db.take_up_torrent_dir(JobId(4), "/data/set", None).unwrap(),
            PathsWritten::Leaving(JobId(1))
        );

        // Marked again, as a removal tried anew does, and then gone.
        db.mark_torrent_retiring(JobId(1), true).unwrap();
        assert_eq!(rows(db).iter().filter(|row| row.0 == 1).count(), 2);
        assert!(db.delete_torrent(JobId(1)).unwrap());
        assert_eq!(lands(3, "/data/set", &one), PathsWritten::Written);

        // One removed without its files gives them up to anyone.
        db.mark_torrent_retiring(JobId(4), false).unwrap();
        magnet(db, 5);
        arrives(db, 5, "/data/else", &one);
    })
    .await;
}

// Of the files placements cut short left, whether a torrent lists any of
// each one's, and nothing is told while one's rows are yet to be written. One
// on its way out lists nothing, though its folder is still its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_folder_left_behind_is_asked_after_by_its_files() {
    on_each_engine("file_paths_left_behind", |db| {
        let metainfo = v1(&[("a.bin", 700, false), ("b.bin", 900, false)]);
        magnet(db, 1);
        arrives(db, 1, "/data/set", &metainfo);
        db.set_torrent_held(JobId(1), vec!["/data/set".to_owned()])
            .unwrap();
        let listed = |files: &[&str]| {
            let files: Vec<_> = files.iter().map(PathBuf::from).collect();
            let more = [PathBuf::from("/data/more/b.bin")];
            let of: [(&Path, &[PathBuf]); 3] = [
                (Path::new("/data/more"), &more),
                (Path::new("/data/set"), &files),
                (Path::new("/data/more"), &more),
            ];
            StoredTorrents(db).listed(&of)
        };
        let held = || {
            let dirs = ["/data/more", "/data/set", "/data"].map(Path::new);
            StoredTorrents(db).held(&dirs).unwrap()
        };
        assert_eq!(listed(&["/data/set/c.bin"]).unwrap(), [false; 3]);
        let two = ["/data/set/c.bin", "/data/set/b.bin"];
        assert_eq!(listed(&two).unwrap(), [false, true, false]);
        assert_eq!(held(), [false, true, true]);
        forget_rows(db);
        let unread = listed(&["/data/set/c.bin"]);
        assert!(matches!(unread, Err(Doubt::NotIndexed(JobId(1)))));
        let mut pass = db.file_paths_backfill().unwrap().unwrap();
        while db.index_stored_paths(&mut pass).unwrap() {}
        db.mark_torrent_retiring(JobId(1), true).unwrap();
        assert_eq!(listed(&["/data/set/b.bin"]).unwrap(), [false; 3]);
        assert_eq!(held(), [false, true, true]);
    })
    .await;
}

// An add whose write was never answered may be under way in the database
// still. Whether it is there is told once it has ended, to an add and to a
// placement alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_is_not_there_only_once_its_add_has_ended() {
    on_each_engine("adds_settled", |db| {
        let (first, dir) = (JobId(1), Path::new("/nowhere/one"));
        let settled = || db.torrent_job_ids_settled(&[first]).unwrap();
        let known = || StoredTorrents(db).known(Some(first), dir).unwrap();
        assert!(settled().is_empty());
        assert!(!known());
        // SQLite answers one write before the next begins.
        if db.datastore().engine() == SqlEngine::Sqlite {
            magnet(db, 1);
            assert_eq!(settled().into_iter().collect::<Vec<_>>(), [first]);
            assert!(known());
            return;
        }
        let (written, is_written) = std::sync::mpsc::channel();
        let commit = Arc::new(tokio::sync::Notify::new());
        let datastore = db.datastore();
        let commits = Arc::clone(&commit);
        std::thread::scope(|threads| {
            threads.spawn(move || {
                db.run_sql_blocking(async move {
                    SqlRuntime::run_in_transaction(&datastore, "test_open_add", |tx| {
                        let (written, commits) = (written.clone(), Arc::clone(&commits));
                        Box::pin(async move {
                            hold_paths_tx(tx).await?;
                            let sql = "INSERT INTO torrents \
                                    (job_id, infohash_v1, name, source, added_at_ms, state) \
                                 VALUES (1, {}, 'one', 'magnet', 1, 'queued')";
                            tx.execute(sql, &[SqlArg::Bytes(vec![1; 20])]).await?;
                            let _ = written.send(());
                            commits.notified().await;
                            Ok(())
                        })
                    })
                    .await
                })
                .unwrap();
            });
            is_written.recv().unwrap();
            assert!(db.torrent_job_ids_among(&[first]).unwrap().is_empty());
            let asked = [
                threads.spawn(move || !settled().is_empty()),
                threads.spawn(known),
            ];
            while waiting(db) < asked.len() as i64 {
                std::thread::yield_now();
            }
            commit.notify_one();
            for asked in asked {
                assert!(asked.join().unwrap());
            }
        });
    })
    .await;
}

// How many in this Postgres schema's database wait for a hold like
// `hold_paths_tx`.
fn waiting(db: &Database) -> i64 {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT CAST(COUNT(*) AS BIGINT) AS waiting FROM pg_locks \
              WHERE locktype = 'advisory' AND NOT granted",
            &[],
        )
        .await?[0]
            .i64("waiting")
    })
    .unwrap()
}
