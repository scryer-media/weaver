// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The upload store's torrent rows and its kind-scoped statements.

use weaver_server_composition::Database;
use weaver_server_posting_store::{
    MAX_TORRENT_TRACKERS, MadeTorrent, NewUploadJob, PostingStore, Settle, StoreError,
    TorrentJobFormat, TorrentOptions, UploadCounters, UploadKind, UploadStatus,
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
    }
}

fn options() -> TorrentOptions {
    TorrentOptions {
        source_path: "/in/payload".to_owned(),
        format: TorrentJobFormat::Hybrid,
        piece_length: 16384,
        total_pieces: 3,
        private: true,
        ignore_dotfiles: true,
        start_seeding: true,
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
        .create_torrent(job(UploadKind::Torrent), options())
        .unwrap()
}

fn settled(status: UploadStatus, at: i64) -> Settle {
    Settle {
        status,
        settled_at: at,
        counters: UploadCounters::default(),
        total_articles: None,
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

    assert_eq!(store.next_queued(UploadKind::Usenet, None).unwrap(), None);
    assert_eq!(
        store.next_queued(UploadKind::Usenet, Some(10)).unwrap(),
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
        store.next_queued(UploadKind::Usenet, None).unwrap(),
        Some(usenet)
    );
    assert_eq!(
        store.next_queued(UploadKind::Torrent, None).unwrap(),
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
    assert_eq!(prune_settled(&store, 7, 10 * DAY_MS).unwrap(), 2);
    assert_eq!(store.torrent(pruned).unwrap(), None);
    assert_eq!(store.torrent(failed).unwrap(), None);
    assert!(!file.exists(), "retention deletes the .torrent");
}

// Options past the bounds are refused before anything is written.
#[test]
fn torrent_options_are_bounded() {
    let store = store();
    let mut many = options();
    many.trackers = vec![vec![
        "udp://t.example:1".to_owned();
        MAX_TORRENT_TRACKERS + 1
    ]];
    let mut long = options();
    long.comment = Some("c".repeat(5000));
    let mut url = options();
    url.web_seeds = vec![format!("https://{}", "a".repeat(5000))];
    for options in [many, long, url] {
        assert!(matches!(
            store.create_torrent(job(UploadKind::Torrent), options),
            Err(StoreError::TorrentOptions(_))
        ));
    }
    assert!(
        !store.any_job_of(UploadKind::Torrent).unwrap(),
        "nothing was written"
    );
}
