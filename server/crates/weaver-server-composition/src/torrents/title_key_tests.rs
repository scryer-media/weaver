// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use bytes::Bytes;
use weaver_server_base::jobs::ids::JobId;

use super::file_index::{SizeLeeway, TorrentFileIndexQueries};
use super::file_index_tests::{execute, on_each_engine, on_each_engine_of_several_connections, v1};
use super::persistence::TorrentsPersistenceInsertTorrentQueries;
use super::snapshot::BetweenReads;
use super::test_fixture::{LookupReads, torrent};
use super::title_key::{TitleHeld, title_held};
use crate::persistence::Database;
use crate::persistence::sql_runtime::SqlRuntime;

fn add(db: &Database, job_id: u64, name: &str) {
    add_of(db, job_id, name, &[]);
}

// A torrent of the files named, each of 700 bytes; one with none is a magnet.
fn add_of(db: &Database, job_id: u64, name: &str, files: &[&str]) {
    let mut hash = [0; 20];
    hash[..8].copy_from_slice(&job_id.to_be_bytes());
    let mut record = torrent(job_id, Some(hash), None);
    record.name = name.to_owned();
    if !files.is_empty() {
        let files: Vec<_> = files.iter().map(|file| (*file, 700, false)).collect();
        record.metainfo = Some(v1(&files));
    }
    db.insert_torrent(&record, &[]).unwrap();
}

fn complete(db: &Database) {
    execute(db, "UPDATE torrents SET completed_at_ms = 1", vec![]);
}

fn titled(db: &Database, name: &str, size: Option<u64>) -> Vec<u64> {
    let size = size.map(|size| SizeLeeway::ROUNDED.about(size));
    let found = db.torrents_titled(name, size, 10).unwrap();
    found.into_iter().map(|job_id| job_id.0).collect()
}

type Key = Option<Vec<u8>>;

// Each torrent's two keys, in order of torrent.
fn keys(db: &Database) -> Vec<(i64, Key, Key)> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, title_key, title_key_bare FROM torrents ORDER BY job_id",
            &[],
        )
        .await?
        .iter()
        .map(|row| {
            let [whole, bare] = ["title_key", "title_key_bare"].map(|key| row.opt_bytes(key));
            Ok((row.i64("job_id")?, whole?, bare?))
        })
        .collect::<Result<_, crate::StateError>>()
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_torrent_is_found_by_the_letters_and_digits_of_its_name() {
    on_each_engine("title_key_lookup", |db| {
        add(db, 1, "The.Show.S01E02.1080p.WEB-DL-GRP");
        add_of(
            db,
            2,
            "the show - s01e02 [1080p] web dl grp.mkv",
            &["a.mkv"],
        );
        execute(db, "UPDATE torrents SET total_length = NULL", vec![]);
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
        assert_eq!(keys(db)[3], (4, None, None));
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

// A torrent whose download has not ended is told from none, by the same
// names and sizes, and is not one that is complete or on its way out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unfinished_torrent_is_told_from_none() {
    on_each_engine("title_key_unfinished", |db| {
        add_of(db, 1, "Some.Tool.Live.iso", &["Some.Tool.Live.iso"]);
        let held = |name, size: Option<u64>| {
            let size = size.map(|size| SizeLeeway::ROUNDED.about(size));
            db.unfinished_torrent_titled(name, size).unwrap()
        };
        for name in ["Some Tool Live", "some.tool.live.iso"] {
            assert!(held(name, None) && held(name, Some(700)), "{name}");
        }
        assert!(!held("Some Tool Live", Some(900)));
        assert!(!held("Some Tool", None));
        assert_eq!(titled(db, "Some Tool Live", None), [0; 0]);
        execute(db, "UPDATE torrents SET retiring = 'removing'", vec![]);
        assert!(!held("Some Tool Live", None));
        execute(db, "UPDATE torrents SET retiring = NULL", vec![]);
        complete(db);
        assert!(!held("Some Tool Live", None));
        assert_eq!(titled(db, "Some Tool Live", Some(700)), [1]);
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
            Some("/complete/a-film"),
            None,
            &[],
            &[],
            None,
            &[],
            &Default::default(),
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

// The name of a torrent of one file may be announced without what it ends in
// as the file's does. Any other is only whole, and an announced one may end
// in what a held one does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_name_is_found_with_and_without_its_one_files_ending() {
    on_each_engine("title_key_ending", |db| {
        add_of(db, 1, "Some.Tool.Live", &["a.iso", "b.iso"]);
        add_of(db, 2, "Some.Tool.Live.iso", &["Some.Tool.Live.iso"]);
        add_of(db, 3, "Some.Tool.Live", &["some-tool.iso"]);
        add_of(db, 4, "Some.Tool.Live.iso", &["a.iso", "b.iso"]);
        add_of(db, 5, "Some.Tool", &["a.iso", "b.iso"]);
        add_of(db, 6, "Some.Tool.Live", &["Some.Tool.Live"]);
        add_of(db, 7, "tool.7z", &["tool.7z"]);
        add_of(db, 8, "tool-1.2.tar.xz", &["tool-1.2.tar.xz"]);
        complete(db);
        assert_eq!(titled(db, "Some Tool Live", None), [1, 2, 3, 6]);
        for name in ["Some Tool", "Some.Tool"] {
            assert_eq!(titled(db, name, None), [5, 6], "{name}");
        }
        for name in ["tool", "tool.7z", "Tool.7Z.Torrent"] {
            assert_eq!(titled(db, name, None), [7], "{name}");
        }
        for name in ["tool-1.2.tar", "tool-1.2.tar.xz"] {
            assert_eq!(titled(db, name, None), [8], "{name}");
        }
        assert_eq!(titled(db, "tool-1.2", None), [0; 0]);
        // A name that ends as a file's may is looked up with it and without,
        // the torrents found in order, no more of them than asked for.
        for name in ["Some.Tool.Live.iso", "Some.Tool.Live.iso.torrent"] {
            assert_eq!(titled(db, name, None), [1, 2, 3, 4, 6], "{name}");
        }
        // One that ends otherwise than the file's.
        assert_eq!(titled(db, "Some.Tool.Live.zip", None), [1, 2, 3, 6]);
        assert_eq!(titled(db, "Some.Tool.Live", None), [1, 2, 3, 5, 6]);
        assert_eq!(titled(db, "Some.Tool.Live", Some(700)), [2, 3, 6]);
        assert_eq!(
            db.torrents_titled("Some.Tool.Live.iso", None, 3).unwrap(),
            [1, 2, 3].map(JobId)
        );
    })
    .await;
}

// What is told of a torrent's name while `change` commits between the read of
// those that ended and of those that did not.
fn held_meeting(db: &Database, change: &'static str) -> TitleHeld {
    let (between, meeting) = BetweenReads::meeting();
    std::thread::scope(|scope| {
        let met = scope.spawn(|| meeting.act(|| execute(db, change, vec![])));
        let held = title_held(db, "Some Tool Live", None, true, between).unwrap();
        assert!(met.join().unwrap(), "the change was between the reads");
        held
    })
}

fn held_now(db: &Database) -> TitleHeld {
    title_held(db, "Some Tool Live", None, true, BetweenReads::default()).unwrap()
}

// One whose download ends as it is looked for is told as it was when the
// look began, and is not missed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_that_completes_as_its_name_is_looked_up_is_held() {
    on_each_engine_of_several_connections("title_held_completes", |db| {
        assert_eq!(held_now(db), TitleHeld::Neither);
        add_of(db, 1, "Some.Tool.Live.iso", &["Some.Tool.Live.iso"]);
        let held = held_meeting(db, "UPDATE torrents SET completed_at_ms = 1");
        assert_eq!(held, TitleHeld::Unfinished);
        assert_eq!(held_now(db), TitleHeld::Whole);
    })
    .await;
}

// The other way about: one that ended is whole by the first read, and no read
// is made after it for its download beginning again to be seen by.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_that_reopens_as_its_name_is_looked_up_is_held() {
    on_each_engine_of_several_connections("title_held_reopens", |db| {
        add_of(db, 1, "Some.Tool.Live.iso", &["Some.Tool.Live.iso"]);
        complete(db);
        // Whole is told by the first read alone, so nothing is met.
        let (between, meeting) = BetweenReads::meeting();
        let held = title_held(db, "Some Tool Live", None, true, between).unwrap();
        assert_eq!(held, TitleHeld::Whole);
        assert!(!meeting.act(|| unreachable!("no second read")));
        execute(db, "UPDATE torrents SET completed_at_ms = NULL", vec![]);
        assert_eq!(held_now(db), TitleHeld::Unfinished);
    })
    .await;
}

// A magnet turned out to be of one file is keyed as any torrent of one is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnet_of_one_file_is_keyed_with_and_without_its_ending() {
    on_each_engine("title_key_magnet_file", |db| {
        add(db, 1, "what the link says");
        complete(db);
        let named = db.set_torrent_metainfo(
            JobId(1),
            Some([1; 20]),
            None,
            "Some.Tool.Live.iso",
            &v1(&[("Some.Tool.Live.iso", 700, false), ("pad", 5, true)]),
            false,
            Some("/complete/tool"),
            None,
            &[],
            &[],
            None,
            &[],
            &Default::default(),
        );
        assert_eq!(
            named.unwrap(),
            crate::torrents::file_paths::PathsWritten::Written
        );
        for name in ["Some Tool Live", "Some Tool Live iso"] {
            assert_eq!(titled(db, name, None), [1], "{name}");
        }
    })
    .await;
}

// As a database upgraded to the column has them: the pass that indexes the
// files of torrents stored before gives each the keys an add does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pass_over_stored_files_keys_the_names() {
    on_each_engine("title_key_backfill", |db| {
        add_of(db, 1, "Some.Tool.Live", &["a.iso", "b.iso"]);
        add_of(db, 2, "Some.Tool.Live.iso", &["Some.Tool.Live.iso"]);
        add_of(db, 3, "...", &["a.iso"]);
        let added = keys(db);
        assert_eq!(added[2], (3, None, None));
        assert_ne!(added[0].1, None);
        assert_eq!(added[0].1, added[1].2);
        assert_ne!(added[0].1, added[1].1);
        assert_eq!(added[0].2, None);
        execute(
            db,
            "UPDATE torrents SET title_key = NULL, title_key_bare = NULL, total_length = NULL",
            vec![],
        );
        let mut pass = db.file_index_backfill().unwrap().unwrap();
        while db.index_stored_files(&mut pass).unwrap() {}
        assert_eq!(keys(db), added);
    })
    .await;
}
