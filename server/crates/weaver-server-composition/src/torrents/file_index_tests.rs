// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::Path;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use weaver_server_base::jobs::ids::JobId;
use weaver_torrent::create::{HashRun, NoHints, Stop, finish, hash, list_source, plan};
use weaver_torrent::storage::ReadTurns;
use weaver_torrent::{SourceReads, TorrentFormat, TorrentMeta, torrent_from_bytes};

use super::file_index::{
    BACKFILL_KEY, DEFAULT_FILE_PAGE, FilesOf, IndexedFile, MAX_FILE_PAGE, TorrentFileIndexQueries,
};
use super::persistence::TorrentsPersistenceInsertTorrentQueries;
use super::test_fixture::{LookupReads, torrent};
use crate::persistence::Database;
use crate::persistence::database_target::DatabaseTarget;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};

const PIECE: u32 = 16 << 10;

// A torrent file of the files `files` names, each of the bytes given.
pub(super) fn made(files: &[(&str, &[u8])], format: TorrentFormat) -> Bytes {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("payload");
    for (name, bytes) in files {
        let path = root.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    of_folder(&root, format)
}

fn of_folder(root: &Path, format: TorrentFormat) -> Bytes {
    let listing = list_source(root, false).unwrap();
    let plan = plan(&listing, format, Some(PIECE)).unwrap();
    let hashes = hash(
        &listing,
        &plan,
        &HashRun {
            threads: 1,
            reads: SourceReads::InOrder,
            read_turns: ReadTurns::private(),
            progress: &AtomicU64::new(0),
            stop: &Stop::new(),
            hints: &NoHints,
        },
    )
    .unwrap();
    finish(&listing, &plan, &TorrentMeta::default(), &hashes)
        .unwrap()
        .torrent_bytes()
}

// A v1 torrent file that lists `files`, each with whether it is padding.
pub(super) fn v1(files: &[(&str, u64, bool)]) -> Bytes {
    let total: u64 = files.iter().map(|(_, length, _)| length).sum();
    let pieces = total.div_ceil(u64::from(PIECE)) as usize * 20;
    let mut out = b"d4:infod5:filesl".to_vec();
    for (name, length, padding) in files {
        let attr = if *padding { "4:attr1:p" } else { "" };
        out.extend(format!("d{attr}6:lengthi{length}e4:pathl{}:{name}ee", name.len()).into_bytes());
    }
    out.extend(format!("e4:name7:payload12:piece lengthi{PIECE}e6:pieces{pieces}:").into_bytes());
    out.extend(vec![7; pieces]);
    out.extend(b"ee");
    Bytes::from(out)
}

pub(super) fn add(db: &Database, job_id: u64, metainfo: &Bytes) {
    let mut hash = [0; 20];
    hash[..8].copy_from_slice(&job_id.to_be_bytes());
    let mut record = torrent(job_id, Some(hash), None);
    record.metainfo = Some(metainfo.clone());
    db.insert_torrent(&record, &[]).unwrap();
}

fn at(job_id: u64, file: u32) -> IndexedFile {
    IndexedFile {
        job_id: JobId(job_id),
        file,
    }
}

pub(super) fn execute(db: &Database, sql: &str, args: Vec<SqlArg>) {
    let datastore = db.datastore();
    let sql = sql.to_owned();
    db.run_sql_blocking(
        async move { SqlRuntime::execute(datastore.write_exec(), &sql, &args).await },
    )
    .unwrap();
}

type Lengths = Vec<(i64, i64, i64)>;
type Roots = Vec<(i64, i64, Vec<u8>, i64)>;

// The bytes of each torrent they are known of, in key order.
fn totals(db: &Database) -> Vec<(i64, i64)> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, total_length FROM torrents \
              WHERE total_length IS NOT NULL ORDER BY job_id",
            &[],
        )
        .await?
        .iter()
        .map(|row| Ok((row.i64("job_id")?, row.i64("total_length")?)))
        .collect::<Result<_, crate::StateError>>()
    })
    .unwrap()
}

// Every row of both tables, in key order.
fn rows(db: &Database) -> (Lengths, Roots) {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let lengths = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, file_index, length FROM torrent_file_lengths ORDER BY job_id, file_index",
            &[],
        )
        .await?
        .iter()
        .map(|row| Ok((row.i64("job_id")?, row.i64("file_index")?, row.i64("length")?)))
        .collect::<Result<_, crate::StateError>>()?;
        let roots = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, file_index, root, length FROM torrent_file_roots ORDER BY job_id, file_index",
            &[],
        )
        .await?
        .iter()
        .map(|row| {
            Ok((
                row.i64("job_id")?,
                row.i64("file_index")?,
                row.bytes("root")?,
                row.i64("length")?,
            ))
        })
        .collect::<Result<_, crate::StateError>>()?;
        Ok((lengths, roots))
    })
    .unwrap()
}

// `check` on SQLite, and on Postgres in a schema of its own on the server
// `WEAVER_TEST_POSTGRES_URL` names; that half is skipped when it names none.
pub(super) async fn on_each_engine(name: &str, check: fn(&Database)) {
    tokio::task::spawn_blocking(move || check(&Database::open_in_memory().unwrap()))
        .await
        .unwrap();
    on_postgres(name, check).await;
}

// The same where a write commits while a read's snapshot is open: not in
// memory, whose one connection the read has.
pub(super) async fn on_each_engine_of_several_connections(name: &str, check: fn(&Database)) {
    tokio::task::spawn_blocking(move || {
        let dir = tempfile::tempdir().unwrap();
        check(&keyed(Database::open(&dir.path().join("weaver.db"))));
    })
    .await
    .unwrap();
    on_postgres(name, check).await;
}

// One opened as a run opens it has no key of its own to seal metainfo under.
fn keyed(opened: Result<Database, crate::StateError>) -> Database {
    let mut db = opened.unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    db
}

async fn on_postgres(name: &str, check: fn(&Database)) {
    let Some((admin, schema, url)) =
        crate::persistence::connection::test_schema::create_postgres_test_schema(name).await
    else {
        return;
    };
    tokio::task::spawn_blocking(move || {
        check(&keyed(Database::open_target(DatabaseTarget::PostgresUrl(
            url,
        ))));
    })
    .await
    .unwrap();
    crate::persistence::connection::test_schema::execute_schema_ddl(
        &admin,
        format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_added_torrents_files_are_indexed_and_leave_with_it() {
    on_each_engine("file_index_add", |db| {
        let big = vec![1; 40_000];
        let small = vec![2; 5_000];
        let files: &[(&str, &[u8])] = &[("a.bin", &big), ("b.nfo", b""), ("c.bin", &small)];

        // A v1 torrent's padding and its empty file have no row, and it has
        // no roots; each file keeps its index in the listing.
        add(
            db,
            1,
            &v1(&[
                ("a.bin", 40_000, false),
                ("pad", 9_152, true),
                ("b.nfo", 0, false),
                ("c.bin", 5_000, false),
            ]),
        );
        assert_eq!(rows(db), (vec![(1, 0, 40_000), (1, 3, 5_000)], vec![]));
        assert_eq!(totals(db), [(1, 45_000)]);

        for (job_id, format) in [(2, TorrentFormat::V2), (3, TorrentFormat::Hybrid)] {
            let metainfo = made(files, format);
            let info = torrent_from_bytes(&metainfo).unwrap().info.data;
            let info = info.validate().unwrap();
            let listed: Vec<_> = (0i64..)
                .zip(info.iter_file_details())
                .filter(|(_, file)| file.len > 0 && !file.attrs().padding)
                .map(|(index, file)| (index, file.pieces_root.unwrap().0, file.len as i64))
                .collect();
            assert_eq!(listed.len(), 2);
            assert!(info.iter_file_details().any(|file| file.attrs().padding));
            add(db, job_id, &metainfo);
            let job = job_id as i64;
            let (lengths, roots) = rows(db);
            assert_eq!(
                lengths
                    .into_iter()
                    .filter(|row| row.0 == job)
                    .collect::<Vec<_>>(),
                listed
                    .iter()
                    .map(|(index, _, length)| (job, *index, *length))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                roots
                    .into_iter()
                    .filter(|row| row.0 == job)
                    .collect::<Vec<_>>(),
                listed
                    .iter()
                    .map(|(index, root, length)| (job, *index, root.to_vec(), *length))
                    .collect::<Vec<_>>()
            );
            // Found by its root and length together, and by neither alone.
            let (index, root, _) = listed[0];
            assert!(
                db.torrent_files_of_root(FilesOf::Unfinished, root, 40_000, None, None)
                    .unwrap()
                    .contains(&at(job_id, index as u32))
            );
            assert!(
                db.torrent_files_of_root(FilesOf::Unfinished, root, 40_001, None, None)
                    .unwrap()
                    .is_empty()
            );
            assert!(
                db.torrent_files_of_root(FilesOf::Unfinished, [9; 32], 40_000, None, None)
                    .unwrap()
                    .is_empty()
            );
        }

        assert_eq!(totals(db), [(1, 45_000), (2, 45_000), (3, 45_000)]);
        for job_id in [1, 2, 3] {
            assert!(db.delete_torrent(JobId(job_id)).unwrap());
        }
        assert_eq!(rows(db), (vec![], vec![]));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_magnets_files_are_indexed_as_its_metainfo_arrives() {
    on_each_engine("file_index_magnet", |db| {
        db.insert_torrent(&torrent(5, Some([5; 20]), None), &[])
            .unwrap();
        assert_eq!(rows(db), (vec![], vec![]));
        assert_eq!(totals(db), []);
        let arrives = |metainfo: &Bytes| {
            db.set_torrent_metainfo(
                JobId(5),
                Some([5; 20]),
                None,
                "torrent 5",
                metainfo,
                false,
                Some("/data/t5"),
                None,
                &[],
                &[],
                None,
                &[],
                &Default::default(),
            )
            .unwrap()
                == crate::torrents::file_paths::PathsWritten::Written
        };
        assert!(arrives(&v1(&[
            ("a.bin", 700, false),
            ("b.bin", 900, false)
        ])));
        assert_eq!(rows(db).0, [(5, 0, 700), (5, 1, 900)]);
        assert_eq!(totals(db), [(5, 1_600)]);
        // Written over, its rows are those of the metainfo it has now.
        assert!(arrives(&v1(&[("a.bin", 800, false)])));
        assert_eq!(rows(db).0, [(5, 0, 800)]);
        assert_eq!(totals(db), [(5, 800)]);
        // One that does not read is of no size.
        assert!(arrives(&Bytes::from_static(b"d4:infodee")));
        assert_eq!(totals(db), []);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lookups_pages_follow_one_another() {
    on_each_engine("file_index_pages", |db| {
        let many: Vec<String> = (0..MAX_FILE_PAGE + 40).map(|n| format!("{n:04}")).collect();
        let listed: Vec<_> = many
            .iter()
            .map(|name| (name.as_str(), 700, false))
            .collect();
        add(db, 3, &v1(&listed));
        for job_id in [9, 1, 4] {
            add(
                db,
                job_id,
                &v1(&[("a", 700, false), ("b", 701, false), ("c", 700, false)]),
            );
        }
        let mut all: Vec<_> = [1, 4, 9]
            .into_iter()
            .flat_map(|job_id| [at(job_id, 0), at(job_id, 2)])
            .chain((0..listed.len() as u32).map(|file| at(3, file)))
            .collect();
        all.sort();

        let mut paged = Vec::new();
        loop {
            let page = db
                .torrent_files_of_length(FilesOf::Unfinished, 700, paged.last().copied(), Some(7))
                .unwrap();
            assert!(page.len() <= 7);
            if page.is_empty() {
                break;
            }
            paged.extend(page);
        }
        assert_eq!(paged, all);
        // With no limit named, and with one past the most.
        assert_eq!(
            db.torrent_files_of_length(FilesOf::Unfinished, 700, None, None)
                .unwrap(),
            all[..DEFAULT_FILE_PAGE]
        );
        assert_eq!(
            db.torrent_files_of_length(FilesOf::Unfinished, 700, None, Some(usize::MAX))
                .unwrap(),
            all[..MAX_FILE_PAGE]
        );
        assert_eq!(
            db.torrent_files_of_length(FilesOf::Unfinished, 701, None, None)
                .unwrap(),
            [at(1, 1), at(4, 1), at(9, 1)]
        );
    })
    .await;
}

// The files looked up are those of torrents that hold them whole and stay,
// so a page of them is not used up by any other. Those still fetching are
// a lookup of their own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_files_that_are_here_to_stay_are_looked_up() {
    on_each_engine("file_index_usable", |db| {
        let (big, small) = (vec![1; 40_000], vec![2; 5_000]);
        let both: &[(&str, &[u8])] = &[("a.iso", &big), ("b.iso", &small)];
        let metainfo = made(both, TorrentFormat::V2);
        for job_id in 1..=40 {
            add(db, job_id, &metainfo);
        }
        let info = torrent_from_bytes(&metainfo).unwrap().info.data;
        let info = info.validate().unwrap();
        let root = info.iter_file_details().next().unwrap().pieces_root;
        let of = |of| {
            let by_root = db.torrent_files_of_root(of, root.unwrap().0, 40_000, None, Some(32));
            let by_length = db.torrent_files_of_length(of, 40_000, None, Some(32));
            assert_eq!(by_root.unwrap(), by_length.as_ref().unwrap().as_slice());
            by_length.unwrap()
        };
        let found = || of(FilesOf::Ended);
        let unfinished = || of(FilesOf::Unfinished);
        execute(db, "UPDATE torrents SET completed_at_ms = NULL", vec![]);
        assert_eq!(found(), []);
        assert_eq!(unfinished().len(), 32);
        execute(
            db,
            "UPDATE torrents SET completed_at_ms = 1 WHERE job_id > 38",
            vec![],
        );
        assert_eq!(found(), [at(39, 0), at(40, 0)]);
        execute(
            db,
            "UPDATE torrents SET retiring = 'removing' WHERE job_id = 39 OR job_id > 1 AND job_id < 38",
            vec![],
        );
        assert_eq!(found(), [at(40, 0)]);
        assert_eq!(unfinished(), [at(1, 0), at(38, 0)]);
    })
    .await;
}

// As a database upgraded to the index has them: torrents and no rows.
fn forget_rows(db: &Database) {
    execute(db, "DELETE FROM torrent_file_lengths", vec![]);
    execute(db, "DELETE FROM torrent_file_roots", vec![]);
    execute(db, "UPDATE torrents SET total_length = NULL", vec![]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_cut_short_goes_on_and_ends_with_the_rows_of_an_add() {
    on_each_engine("file_index_backfill", |db| {
        let v1 = v1(&[("a.bin", 700, false), ("b.bin", 900, false)]);
        let hybrid = made(
            &[("a.bin", &[3; 20_000]), ("b.bin", &[4; 90])],
            TorrentFormat::Hybrid,
        );
        for job_id in 1..=70 {
            add(db, job_id, if job_id % 2 == 0 { &hybrid } else { &v1 });
        }
        // One whose metainfo does not read has no files, and holds nothing up.
        add(db, 71, &Bytes::from_static(b"d4:infodee"));
        let added = rows(db);
        assert_eq!(added.0.len(), 140);
        assert_eq!(added.1.len(), 70);
        let sizes = totals(db);
        assert_eq!(sizes.len(), 70);
        forget_rows(db);
        // The rows of a pass that ended before there were totals stay, and
        // only the total is written.
        add(db, 72, &v1);
        execute(
            db,
            "UPDATE torrents SET total_length = NULL WHERE job_id = 72",
            vec![],
        );

        let mut pass = db.file_index_backfill().unwrap().unwrap();
        assert!(db.index_stored_files(&mut pass).unwrap());
        let first = pass.indexed;
        assert!(first > 0 && first < 70);
        // Killed here: the next start reads where it got to.
        let mut pass = db.file_index_backfill().unwrap().unwrap();
        while db.index_stored_files(&mut pass).unwrap() {}
        assert_eq!(pass.indexed, 71 - first);
        assert_eq!((pass.unreadable, pass.sealed), (1, 0));
        assert!(db.delete_torrent(JobId(72)).unwrap());
        assert_eq!(rows(db), added);
        assert_eq!(totals(db), sizes);
        assert!(db.file_index_backfill().unwrap().is_none());
    })
    .await;
}

// A write to any table the pass writes fails from here on.
fn refuse_writes(db: &Database) {
    for table in [
        "duplicate_backfill_state",
        "torrent_file_lengths",
        "torrent_file_roots",
        "torrents",
    ] {
        for on in ["INSERT", "UPDATE", "DELETE"] {
            execute(
                db,
                &format!(
                    "CREATE TRIGGER refuse_{table}_{on} BEFORE {on} ON {table} \
                     BEGIN SELECT RAISE(ABORT, 'written'); END"
                ),
                vec![],
            );
        }
    }
}

fn allow_writes(db: &Database) {
    for table in [
        "duplicate_backfill_state",
        "torrent_file_lengths",
        "torrent_file_roots",
        "torrents",
    ] {
        for on in ["INSERT", "UPDATE", "DELETE"] {
            execute(db, &format!("DROP TRIGGER refuse_{table}_{on}"), vec![]);
        }
    }
}

// The pass after a start, whole, then again with nothing left: that one
// writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_with_every_torrent_indexed_writes_nothing() {
    let db = Database::open_in_memory().unwrap();
    let on = db.clone();
    let added = tokio::task::spawn_blocking(move || {
        add(&on, 1, &v1(&[("a.bin", 700, false)]));
        let added = rows(&on);
        forget_rows(&on);
        added
    })
    .await
    .unwrap();

    let on = db.clone();
    let filled = tokio::task::spawn_blocking(move || on.file_index_filled().unwrap());
    assert!(!filled.await.unwrap());
    crate::operations::recovery::index_torrent_files(db.clone()).await;
    let on = db.clone();
    tokio::task::spawn_blocking(move || {
        assert!(on.file_index_filled().unwrap());
        assert_eq!(rows(&on), added);
        assert!(on.file_index_backfill().unwrap().is_none());
        // Were the pass to run again it would find this torrent.
        forget_rows(&on);
        refuse_writes(&on);
    })
    .await
    .unwrap();

    crate::operations::recovery::index_torrent_files(db.clone()).await;
    tokio::task::spawn_blocking(move || {
        assert_eq!(rows(&db), (vec![], vec![]));
        assert!(db.file_index_backfill().unwrap().is_none());
    })
    .await
    .unwrap();
}

// A batch that fails is made again in the same run, the longer after the more
// often one did, until the pass ends.
#[tokio::test(start_paused = true)]
async fn a_pass_whose_batch_fails_goes_on_in_the_same_run() {
    let db = Database::open_in_memory().unwrap();
    let ask = |ask: fn(&Database) -> bool| {
        let on = db.clone();
        async move { tokio::task::spawn_blocking(move || ask(&on)).await.unwrap() }
    };
    let filled = || ask(|db| db.file_index_filled().unwrap());
    ask(|db| {
        add(db, 1, &v1(&[("a.bin", 700, false)]));
        forget_rows(db);
        refuse_writes(db);
        true
    })
    .await;
    let minutes = |minutes: u64| std::time::Duration::from_secs(minutes * 60);
    let began = tokio::time::Instant::now();
    let pass = crate::operations::recovery::index_torrent_files(db.clone());
    tokio::join!(pass, async {
        // It failed at once and after 15 minutes: next an hour from then.
        tokio::time::sleep(minutes(30)).await;
        assert!(!filled().await);
        ask(|db| {
            allow_writes(db);
            true
        })
        .await;
        tokio::time::sleep(minutes(44)).await;
        assert!(!filled().await);
    });
    // The clock stands still but for what is waited for.
    let took = began.elapsed().as_secs();
    assert_eq!(took / 60, 75, "{took}");
    assert!(filled().await);
}

// A metainfo sealed under another key holds the pass's place before it, so
// a start with its key indexes it; until then a pass writes nothing twice.
#[test]
fn a_metainfo_that_does_not_decrypt_is_tried_again() {
    let db = Database::open_in_memory().unwrap();
    let metainfo = v1(&[("a.bin", 700, false)]);
    for job_id in 1..=3 {
        add(&db, job_id, &metainfo);
    }
    let added = rows(&db);
    forget_rows(&db);
    let store = |sealed: Vec<u8>| {
        execute(
            &db,
            "UPDATE torrent_metainfo SET metainfo = {} WHERE job_id = 2",
            vec![SqlArg::Bytes(sealed)],
        );
    };
    let other = crate::persistence::encryption::EncryptionKey::generate();
    store(super::sealed::seal_metainfo(Some(&other), &metainfo).unwrap());
    let run = || {
        let mut pass = db.file_index_backfill().unwrap().unwrap();
        while db.index_stored_files(&mut pass).unwrap() {}
        (pass.indexed, pass.sealed)
    };

    assert_eq!(run(), (2, 1));
    assert_eq!(rows(&db).0, [(1, 0, 700), (3, 0, 700)]);
    refuse_writes(&db);
    assert_eq!(run(), (0, 1));
    allow_writes(&db);

    store(super::sealed::seal_metainfo(db.sealing_key(), &metainfo).unwrap());
    assert_eq!(run(), (1, 0));
    assert_eq!(rows(&db), added);
    assert!(
        db.file_index_backfill().unwrap().is_none(),
        "{BACKFILL_KEY}"
    );
}
