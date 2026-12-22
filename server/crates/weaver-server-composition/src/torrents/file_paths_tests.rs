// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::{Path, PathBuf};

use bytes::Bytes;
use weaver_server_base::jobs::ids::JobId;

use super::file_index_tests::{execute, on_each_engine, v1};
use super::file_paths::{TorrentFilePathsQueries, path_hash};
use super::model::Adopted;
use super::persistence::TorrentsPersistenceInsertTorrentQueries;
use super::shared::{Doubt, shared_paths};
use super::test_fixture::torrent;
use crate::persistence::Database;
use crate::persistence::sql_runtime::SqlRuntime;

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
    assert!(took.unwrap());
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
