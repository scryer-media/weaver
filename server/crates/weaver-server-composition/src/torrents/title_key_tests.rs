// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use bytes::Bytes;
use weaver_server_base::jobs::ids::JobId;

use super::file_index_tests::{execute, on_each_engine};
use super::persistence::TorrentsPersistenceInsertTorrentQueries;
use super::test_fixture::torrent;
use super::title_key::{TITLE_BACKFILL_KEY, TorrentTitleQueries};
use crate::persistence::Database;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};

fn add(db: &Database, job_id: u64, name: &str) {
    let mut hash = [0; 20];
    hash[..8].copy_from_slice(&job_id.to_be_bytes());
    let mut record = torrent(job_id, Some(hash), None);
    record.name = name.to_owned();
    db.insert_torrent(&record, &[]).unwrap();
}

fn complete(db: &Database) {
    execute(db, "UPDATE torrents SET completed_at_ms = 1", vec![]);
}

fn titled(db: &Database, name: &str, size: Option<u64>) -> Vec<u64> {
    let found = db.torrents_titled(name, size, 10).unwrap();
    found.into_iter().map(|job_id| job_id.0).collect()
}

// Each torrent's key, in key order.
fn keys(db: &Database) -> Vec<(i64, Option<Vec<u8>>)> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, title_key FROM torrents ORDER BY job_id",
            &[],
        )
        .await?
        .iter()
        .map(|row| Ok((row.i64("job_id")?, row.opt_bytes("title_key")?)))
        .collect::<Result<_, crate::StateError>>()
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_torrent_is_found_by_the_letters_and_digits_of_its_name() {
    on_each_engine("title_key_lookup", |db| {
        add(db, 1, "The.Show.S01E02.1080p.WEB-DL-GRP");
        add(db, 2, "the show - s01e02 [1080p] web dl grp.mkv");
        add(db, 3, "The.Show.S01E02.720p.WEB-DL-GRP");
        add(db, 4, "...");
        let asked = "The Show S01E02 1080p WEB DL GRP";
        assert_eq!(titled(db, asked, None), [0; 0], "none is complete");
        complete(db);
        assert_eq!(titled(db, asked, None), [1, 2]);
        assert_eq!(db.torrents_titled(asked, None, 1).unwrap(), [JobId(1)]);
        assert_eq!(titled(db, "The.Show.S01E02", None), [0; 0]);
        assert_eq!(titled(db, "The Show S01E02 720p WEB DL GRP", None), [3]);
        // A name with no letter or digit is like none, its own kind included.
        assert_eq!(keys(db)[3], (4, None));
        assert_eq!(titled(db, "...", None), [0; 0]);

        // With a size, those of about it; one of a total not known is of none.
        execute(
            db,
            "UPDATE torrents SET total_length = 1000 WHERE job_id = 1",
            vec![],
        );
        assert_eq!(titled(db, asked, Some(1_015)), [1]);
        assert_eq!(titled(db, asked, Some(1_100)), [0; 0]);
        execute(
            db,
            "UPDATE torrents SET retiring = 'removing' WHERE job_id = 1",
            vec![],
        );
        assert_eq!(titled(db, asked, None), [2]);
        assert_eq!(titled(db, asked, Some(1_000)), [0; 0]);
    })
    .await;
}

// A magnet goes by its hash or what its link calls it until its metainfo
// says its name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_is_keyed_by_the_name_its_metainfo_gives() {
    on_each_engine("title_key_magnet", |db| {
        add(db, 1, "what the link says");
        complete(db);
        let named = db.set_torrent_metainfo(
            JobId(1),
            Some([1; 20]),
            None,
            "A.Film.2020.1080p-GRP",
            &Bytes::from_static(b"d4:infodee"),
            false,
            "/complete/a-film",
            None,
            &[],
            &[],
            &Default::default(),
            None,
            &[],
        );
        assert_eq!(
            named.unwrap(),
            crate::torrents::file_paths::PathsWritten::Written
        );
        assert_eq!(titled(db, "A Film (2020) 1080p GRP", None), [1]);
        assert_eq!(titled(db, "what the link says", None), [0; 0]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_cut_short_goes_on_and_keys_every_name() {
    on_each_engine("title_key_backfill", |db| {
        for job_id in 1..=510 {
            add(db, job_id, &format!("The.Show.S01E{job_id}.1080p-GRP"));
        }
        add(db, 511, "...");
        let added = keys(db);
        assert_eq!(added.iter().filter(|(_, key)| key.is_none()).count(), 1);
        // As a database upgraded to the column has them, but for one that was
        // added since.
        execute(
            db,
            "UPDATE torrents SET title_key = NULL WHERE job_id <> 3",
            vec![],
        );
        let mut pass = db.title_key_backfill().unwrap().unwrap();
        assert!(db.key_stored_titles(&mut pass).unwrap());
        assert_eq!(pass.keyed, 500);
        // Killed here: the next start reads where it got to.
        let mut pass = db.title_key_backfill().unwrap().unwrap();
        while db.key_stored_titles(&mut pass).unwrap() {}
        assert_eq!(pass.keyed, 9);
        assert_eq!(keys(db), added);
        assert!(
            db.title_key_backfill().unwrap().is_none(),
            "{TITLE_BACKFILL_KEY}"
        );
    })
    .await;
}

// The pass after a start, whole, then again with nothing left: that one
// writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_with_every_title_keyed_writes_nothing() {
    let db = Database::open_in_memory().unwrap();
    let on = db.clone();
    let added = tokio::task::spawn_blocking(move || {
        add(&on, 1, "A.Film.2020");
        let added = keys(&on);
        execute(&on, "UPDATE torrents SET title_key = NULL", vec![]);
        added
    })
    .await
    .unwrap();
    crate::operations::recovery::key_torrent_titles(db.clone()).await;
    let on = db.clone();
    tokio::task::spawn_blocking(move || {
        assert_eq!(keys(&on), added);
        // Were the pass to run again it would find this torrent.
        execute(
            &on,
            "UPDATE torrents SET title_key = {}",
            vec![SqlArg::OptBytes(None)],
        );
        for (table, on_) in [
            ("torrents", "UPDATE"),
            ("duplicate_backfill_state", "INSERT"),
            ("duplicate_backfill_state", "UPDATE"),
        ] {
            execute(
                &on,
                &format!(
                    "CREATE TRIGGER refuse_{table}_{on_} BEFORE {on_} ON {table} \
                     BEGIN SELECT RAISE(ABORT, 'written'); END"
                ),
                vec![],
            );
        }
    })
    .await
    .unwrap();
    crate::operations::recovery::key_torrent_titles(db.clone()).await;
    tokio::task::spawn_blocking(move || assert_eq!(keys(&db), [(1, None)]))
        .await
        .unwrap();
}
