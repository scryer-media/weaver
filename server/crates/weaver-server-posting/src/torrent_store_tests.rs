// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The upload store's torrent rows and its kind-scoped statements.

use weaver_server_composition::Database;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::encryption::EncryptionKey;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};
use weaver_server_posting_store::{
    MAX_TORRENT_TRACKERS, MadeTorrent, NewUploadJob, PostingStore, Settle, StoreError, TorrentCode,
    TorrentJobFormat, TorrentOptions, TorrentTexts, UploadCounters, UploadKind, UploadStatus,
};

use crate::retention::prune_settled;

const DAY_MS: i64 = 24 * 60 * 60 * 1000;

fn store() -> PostingStore<Database> {
    PostingStore::new(Database::open_in_memory().unwrap())
}

fn job(kind: UploadKind) -> NewUploadJob {
    NewUploadJob {
        kind,
        name: "job".to_owned(),
        created_at: 0,
        profile_name: None,
        base_dir: "/in".to_owned(),
        total_bytes: 1,
        total_articles: 0,
        staging_bytes: 0,
        plan_format: 1,
        plan: vec![1],
        tags: Vec::new(),
        servers: Vec::new(),
        password: None,
    }
}

fn options() -> TorrentOptions {
    TorrentOptions {
        source_path: "/in/payload".to_owned(),
        format: TorrentJobFormat::Hybrid,
        piece_length: 16384,
        requested_piece_length: 0,
        total_pieces: 3,
        private: true,
        ignore_dotfiles: true,
        start_seeding: true,
    }
}

fn texts() -> TorrentTexts {
    TorrentTexts {
        trackers: vec![
            vec!["https://a.example/announce".to_owned()],
            vec!["udp://b.example:80".to_owned()],
        ],
        web_seeds: vec!["https://seed.example/".to_owned()],
        comment: Some("comment".to_owned()),
        source: None,
    }
}

fn torrent_job(store: &PostingStore<Database>) -> u64 {
    store
        .create_torrent(job(UploadKind::Torrent), options(), texts())
        .unwrap()
}

fn settled(status: UploadStatus, at: i64) -> Settle {
    Settle {
        status,
        settled_at: at,
        counters: UploadCounters::default(),
        totals: None,
        failure: None,
        error: None,
        nzb: None,
    }
}

fn made(path: &str) -> MadeTorrent {
    MadeTorrent {
        path: path.to_owned(),
        len: 3,
        blake3: [7; 32],
        info_hash_v1: Some([1; 20]),
        info_hash_v2: Some([2; 32]),
    }
}

// Status and kind codes are stored: they never change once released.
#[test]
fn torrent_codes_are_fixed() {
    assert_eq!(UploadKind::Torrent.code(), 1);
    assert_eq!(UploadStatus::Created.code(), 9);
    assert!(UploadStatus::Created.settled());
    assert!(UploadStatus::Created.removable());
    assert!(!UploadStatus::Created.running());
    assert_eq!(
        UploadStatus::from_code(9),
        Some(UploadStatus::Created),
        "a stored Created reads back"
    );
    for format in TorrentJobFormat::ALL {
        assert_eq!(TorrentJobFormat::from_code(format.code()), Some(format));
    }
}

// The pick, the counts and the moves of one kind never see the other.
#[test]
fn kind_scoped_statements_ignore_the_other_kind() {
    let store = store();
    assert!(!store.any_job_of(UploadKind::Torrent).unwrap());
    let torrent = torrent_job(&store);
    store
        .set_status(
            torrent,
            &[UploadStatus::Queued],
            UploadStatus::Preparing,
            None,
        )
        .unwrap();
    let queued_torrent = torrent_job(&store);

    assert_eq!(
        store.next_queued(UploadKind::Usenet, None, 0).unwrap(),
        None
    );
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(10), 0).unwrap(),
        None
    );
    assert!(!store.any_unsettled(UploadKind::Usenet).unwrap());
    assert_eq!(
        store
            .unsettled_counts(UploadKind::Usenet)
            .unwrap()
            .unsettled,
        0
    );
    let moved = store
        .move_all(
            UploadKind::Usenet,
            &[UploadStatus::Queued, UploadStatus::Preparing],
            UploadStatus::Held,
            None,
            None,
        )
        .unwrap();
    assert_eq!(moved, 0, "a usenet move leaves torrent jobs alone");
    assert!(!store.any_job_of(UploadKind::Usenet).unwrap());
    assert!(store.any_job_of(UploadKind::Torrent).unwrap());

    let usenet = store.create(job(UploadKind::Usenet)).unwrap();
    assert!(store.any_job_of(UploadKind::Usenet).unwrap());
    assert_eq!(
        store.next_queued(UploadKind::Usenet, None, 0).unwrap(),
        Some(usenet)
    );
    assert_eq!(
        store.next_queued(UploadKind::Torrent, None, 0).unwrap(),
        Some(queued_torrent)
    );
    let counts = store.unsettled_counts(UploadKind::Torrent).unwrap();
    assert_eq!((counts.unsettled, counts.interrupted), (2, 1));
    let moved = store
        .move_all(
            UploadKind::Torrent,
            &[UploadStatus::Preparing],
            UploadStatus::Queued,
            None,
            None,
        )
        .unwrap();
    assert_eq!(moved, 1);
    assert_eq!(
        store.job(usenet).unwrap().unwrap().status,
        UploadStatus::Queued
    );
    assert_eq!(
        store.job(torrent).unwrap().unwrap().status,
        UploadStatus::Queued
    );
}

// A torrent job's options are written with it and read back whole; the
// .torrent and the seeding job are written when it settles.
#[test]
fn a_torrent_row_is_written_with_its_job_and_settled_with_it() {
    let store = store();
    let id = torrent_job(&store);
    let row = store.torrent(id).unwrap().unwrap();
    assert_eq!(row.job_id, id);
    assert_eq!(row.options, options());
    assert_eq!((row.made, row.seed_job_id), (None, None));
    assert_eq!(store.torrent_texts_of(id).unwrap(), Some(texts()));
    assert_eq!(store.job(id).unwrap().unwrap().kind, UploadKind::Torrent);

    store
        .settle_torrent(
            id,
            settled(UploadStatus::Created, 5),
            Some(made("/t/1.torrent")),
            Some(77),
        )
        .unwrap();
    let row = store.torrent(id).unwrap().unwrap();
    assert_eq!(row.made, Some(made("/t/1.torrent")));
    assert_eq!(row.seed_job_id, Some(77));
    assert_eq!(
        store.load_state(id).unwrap(),
        None,
        "the run state goes at settle"
    );
    assert_eq!(
        store.job(id).unwrap().unwrap().status,
        UploadStatus::Created
    );

    assert!(store.set_torrent_seed(id, Some(78)).unwrap());
    assert_eq!(store.torrent(id).unwrap().unwrap().seed_job_id, Some(78));
    assert!(!store.set_torrent_seed(id + 1000, None).unwrap());
}

// A page's torrent rows come in one read, the other kind's jobs absent.
#[test]
fn a_page_of_torrent_rows_is_one_read() {
    let store = store();
    let first = torrent_job(&store);
    let usenet = store.create(job(UploadKind::Usenet)).unwrap();
    let second = torrent_job(&store);
    let reads = store.reads();
    let mut rows = store.torrents(&[first, usenet, second]).unwrap();
    assert_eq!(store.reads(), reads + 1);
    rows.sort_by_key(|row| row.job_id);
    assert_eq!(
        rows.iter().map(|row| row.job_id).collect::<Vec<_>>(),
        vec![first, second]
    );
    assert!(store.torrents(&[]).unwrap().is_empty());
    assert_eq!(store.reads(), reads + 1, "no ids, no read");

    // Their text is its own read, by key, only when asked for.
    let page = store.torrent_texts(&[first, usenet, second]).unwrap();
    assert_eq!(store.reads(), reads + 2);
    assert_eq!(page.len(), 2);
    assert_eq!(page[&first], texts());
    assert_eq!(page[&second], texts());
}

// The torrent creator's tasks: unsettled first, oldest first, then the
// settled, oldest first; past the bound the oldest settled ones are left
// out. One read.
#[test]
fn torrent_tasks_list_unfinished_first_then_by_age() {
    let store = store();
    let ids: Vec<u64> = (0..6).map(|_| torrent_job(&store)).collect();
    let usenet = store.create(job(UploadKind::Usenet)).unwrap();
    // 0 created, 1 queued, 2 failed, 3 preparing, 4 cancelled, 5 paused.
    store
        .settle_torrent(ids[0], settled(UploadStatus::Created, 1), None, None)
        .unwrap();
    store
        .settle_torrent(ids[2], settled(UploadStatus::Failed, 1), None, None)
        .unwrap();
    store
        .settle_torrent(ids[4], settled(UploadStatus::Cancelled, 1), None, None)
        .unwrap();
    store
        .set_status(
            ids[3],
            &[UploadStatus::Queued],
            UploadStatus::Preparing,
            None,
        )
        .unwrap();
    store
        .set_status(ids[5], &[UploadStatus::Queued], UploadStatus::Paused, None)
        .unwrap();

    let reads = store.reads();
    let listed = |limit| -> Vec<u64> {
        store
            .torrent_tasks(limit)
            .unwrap()
            .iter()
            .map(|row| row.id)
            .collect()
    };
    assert_eq!(
        listed(256),
        vec![ids[1], ids[3], ids[5], ids[0], ids[2], ids[4]]
    );
    assert_eq!(store.reads(), reads + 1);
    assert!(!listed(256).contains(&usenet));
    // Five fit: the oldest settled job is the one left out.
    assert_eq!(listed(5), vec![ids[1], ids[3], ids[5], ids[2], ids[4]]);
    assert_eq!(listed(2), vec![ids[1], ids[3]]);
}

// A job failed as it was made is written failed in one transaction, with
// no run state, and goes with retention as any failed job.
#[test]
fn a_torrent_job_can_be_written_failed() {
    let store = store();
    let writes = store.writes();
    let id = store
        .create_failed_torrent(
            job(UploadKind::Torrent),
            options(),
            texts(),
            DAY_MS,
            (
                TorrentCode::NoFiles.into(),
                "the source holds no files".to_owned(),
            ),
        )
        .unwrap();
    assert_eq!(store.writes(), writes + 1);
    let row = store.job(id).unwrap().unwrap();
    assert_eq!(row.status, UploadStatus::Failed);
    assert_eq!(row.settled_at, Some(DAY_MS));
    assert_eq!(
        row.error_code.as_ref().map(|code| code.as_str()),
        Some("TORRENT_NO_FILES")
    );
    assert_eq!(row.error_text.as_deref(), Some("the source holds no files"));
    assert_eq!(store.load_state(id).unwrap(), None);
    assert_eq!(
        store.next_queued(UploadKind::Torrent, None, 0).unwrap(),
        None
    );
    assert_eq!(store.torrent(id).unwrap().unwrap().options, options());
    assert_eq!(
        prune_settled(&store, 7, 10 * DAY_MS, &mut Vec::new()).unwrap(),
        1
    );
    assert_eq!(store.job(id).unwrap(), None);
    assert_eq!(store.torrent_texts_of(id).unwrap(), None);
}

// Removing or pruning a torrent job takes its torrent row and gives the
// .torrent it made, which retention deletes.
#[test]
fn remove_and_prune_take_the_torrent_row_and_give_its_file() {
    let store = store();
    let folder = tempfile::tempdir().unwrap();
    let file = folder.path().join("1.torrent");
    std::fs::write(&file, b"d").unwrap();
    let path = file.to_string_lossy().into_owned();

    let removed = torrent_job(&store);
    store
        .settle_torrent(
            removed,
            settled(UploadStatus::Created, DAY_MS),
            Some(made("/x")),
            None,
        )
        .unwrap();
    let (row, torrent_path) = store.remove(removed).unwrap().unwrap();
    assert_eq!(row.id, removed);
    assert_eq!(torrent_path.as_deref(), Some("/x"));
    assert_eq!(store.torrent(removed).unwrap(), None);
    assert_eq!(store.torrent_texts_of(removed).unwrap(), None);

    let pruned = torrent_job(&store);
    store
        .settle_torrent(
            pruned,
            settled(UploadStatus::Created, DAY_MS),
            Some(made(&path)),
            None,
        )
        .unwrap();
    let failed = torrent_job(&store);
    store
        .settle_torrent(failed, settled(UploadStatus::Failed, DAY_MS), None, None)
        .unwrap();
    assert_eq!(
        prune_settled(&store, 7, 10 * DAY_MS, &mut Vec::new()).unwrap(),
        2
    );
    assert_eq!(store.torrent(pruned).unwrap(), None);
    assert_eq!(store.torrent(failed).unwrap(), None);
    assert!(store.torrent_texts(&[pruned, failed]).unwrap().is_empty());
    assert!(!file.exists(), "retention deletes the .torrent");
}

// Options past the bounds are refused before anything is written.
#[test]
fn torrent_options_are_bounded() {
    let store = store();
    let mut many = texts();
    many.trackers = vec![vec![
        "udp://t.example:1".to_owned();
        MAX_TORRENT_TRACKERS + 1
    ]];
    let mut long = texts();
    long.comment = Some("c".repeat(5000));
    let mut url = texts();
    url.web_seeds = vec![format!("https://{}", "a".repeat(5000))];
    for texts in [many, long, url] {
        assert!(matches!(
            store.create_torrent(job(UploadKind::Torrent), options(), texts.clone()),
            Err(StoreError::TorrentOptions(_))
        ));
        assert!(matches!(
            store.create_failed_torrent(
                job(UploadKind::Torrent),
                options(),
                texts,
                1,
                (TorrentCode::NoFiles.into(), String::new()),
            ),
            Err(StoreError::TorrentOptions(_))
        ));
    }
    assert!(
        !store.any_job_of(UploadKind::Torrent).unwrap(),
        "nothing was written"
    );
}

// The two stored URL lists of every torrent job, as the database holds them.
fn stored_urls(db: &Database) -> Vec<(String, String)> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT trackers, web_seeds FROM upload_torrent_texts ORDER BY job_id",
            &[],
        )
        .await?
        .iter()
        .map(|row| Ok((row.text("trackers")?, row.text("web_seeds")?)))
        .collect()
    })
    .unwrap()
}

// A tracker's passkey and a web seed's login are never in the database in
// the clear, and both reads give them back. A list written before it was
// sealed still reads, and an empty list is stored as it is.
#[test]
fn tracker_and_web_seed_urls_are_sealed_at_rest() {
    let db = Database::open_in_memory().unwrap();
    let store = PostingStore::new(db.clone());
    let mut secret = texts();
    secret.trackers = vec![vec![
        "https://t.example/announce?passkey=0123abcd".to_owned(),
    ]];
    secret.web_seeds = vec!["https://user:hunter2@seed.example/".to_owned()];
    let none = TorrentTexts {
        trackers: Vec::new(),
        web_seeds: Vec::new(),
        ..texts()
    };
    let queued = store
        .create_torrent(job(UploadKind::Torrent), options(), secret.clone())
        .unwrap();
    let failed = store
        .create_failed_torrent(
            job(UploadKind::Torrent),
            options(),
            secret.clone(),
            1,
            (TorrentCode::NoFiles.into(), "text".to_owned()),
        )
        .unwrap();
    let bare = store
        .create_torrent(job(UploadKind::Torrent), options(), none.clone())
        .unwrap();

    let stored = stored_urls(&db);
    for (trackers, web_seeds) in &stored[..2] {
        for sealed in [trackers, web_seeds] {
            assert!(sealed.starts_with("enc:v1:"), "{sealed}");
        }
    }
    assert_eq!(stored[2], ("[]".to_owned(), "[]".to_owned()));
    let page = store.torrent_texts(&[queued, failed, bare]).unwrap();
    for (id, expected) in [(queued, &secret), (failed, &secret), (bare, &none)] {
        assert_eq!(store.torrent_texts_of(id).unwrap().as_ref(), Some(expected));
        assert_eq!(page.get(&id), Some(expected));
    }

    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            Box::pin(async move {
                tx.execute(
                    "UPDATE upload_torrent_texts SET trackers = {}, web_seeds = {}",
                    &[
                        SqlArg::Text(r#"[["udp://old.example:1"]]"#.to_owned()),
                        SqlArg::Text(r#"["https://old.example/"]"#.to_owned()),
                    ],
                )
                .await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap();
    let old = store.torrent_texts_of(queued).unwrap().unwrap();
    assert_eq!(old.trackers, [["udp://old.example:1"]]);
    assert_eq!(old.web_seeds, ["https://old.example/"]);
}

// No URL is stored under a key that is gone at the next start, or opened
// with another key.
#[test]
fn tracker_urls_need_the_key_that_is_kept() {
    let mut db = Database::open_in_memory().unwrap();
    let kept = PostingStore::new(db.clone());
    let id = torrent_job(&kept);

    db.set_encryption_key(EncryptionKey::generate().ephemeral());
    let unkept = PostingStore::new(db.clone());
    assert!(matches!(
        unkept.create_torrent(job(UploadKind::Torrent), options(), texts()),
        Err(StoreError::State(_))
    ));
    assert_eq!(stored_urls(&db).len(), 1, "nothing was written");
    assert!(unkept.torrent_texts_of(id).is_err());
    assert_eq!(kept.torrent_texts_of(id).unwrap(), Some(texts()));
}

// More ids than one statement binds, most of them of no job.
#[test]
fn the_outlines_of_named_jobs_are_those_a_page_reads() {
    let store = store();
    let post = store.create(job(UploadKind::Usenet)).unwrap();
    let left_out = store.create(job(UploadKind::Usenet)).unwrap();
    let make = store
        .create_torrent(job(UploadKind::Torrent), options(), texts())
        .unwrap();
    let mut page = store.outlines(0, 9).unwrap();
    page.retain(|job| job.id != left_out);
    assert_eq!(page.len(), 2);

    let nobody = make + 1..make + 40_000;
    let ids: Vec<u64> = [make].into_iter().chain(nobody).chain([post]).collect();
    let mut named = store.outlines_of(&ids).unwrap();
    named.sort_by_key(|job| job.id);
    assert_eq!(named, page);

    let reads = store.reads();
    assert!(store.outlines_of(&[]).unwrap().is_empty());
    assert_eq!(store.reads(), reads);
}
