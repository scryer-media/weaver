// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::persistence::Database;
use crate::settings::queries::SettingsQueries;
use crate::settings::{Leaf, SeedingAction, SeedingGoalMode, SeedingPolicy};
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::persistence::TorrentsPersistenceLiveHeldPathsInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::persistence::{BeginsWith, FilesMove, TorrentSettingRows};
#[cfg(unix)]
use crate::torrents::persistence::{FolderRecord, OwedMove};
use crate::torrents::queries::TorrentsInternalQueries;
use crate::torrents::queries::TorrentsQueries;
use crate::torrents::{
    FilePriority, Infohash, KeptIntent, NamedBy, TorrentCounters, TorrentInsert, TorrentIntent,
    TorrentRecord, TorrentSource, TrackerEntry,
};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::StoreFault;
use weaver_server_disk::store::Location;
#[cfg(unix)]
use weaver_server_torrent_store::torrents::relocate::Carried;

pub(crate) use super::test_fixture::torrent;

fn trackers() -> Vec<TrackerEntry> {
    vec![
        TrackerEntry {
            tier: 0,
            url: "udp://tracker.invalid:80/announce".to_string(),
            named_by: NamedBy::Torrent,
        },
        TrackerEntry {
            tier: 1,
            url: "https://backup.invalid/announce".to_string(),
            named_by: NamedBy::Operator,
        },
    ]
}

#[test]
fn a_torrent_round_trips_with_its_files_trackers_and_ledger() {
    let db = Database::open_in_memory().unwrap();
    let mut record = torrent(7, Some([1; 20]), Some([2; 32]));
    record.source = TorrentSource::Metainfo;
    record.metainfo = Some(bytes::Bytes::from_static(b"d4:infod4:name1:aee"));
    record.forced = true;
    record.category_id = Some(4);
    record.storage_dir = Some("/data/torrents/7".to_string());
    record.policy_override = Some(SeedingPolicy {
        seed_time_counting: Default::default(),
        ratio_goal: Leaf::Set(1.5),
        seed_time_goal_minutes: Leaf::Off,
        inactive_goal_minutes: Leaf::Set(30),
        mode: Leaf::Set(SeedingGoalMode::All),
        action: Leaf::Inherit,
    });
    record.unpack = Some(false);
    record.unpack_in_force = Some(true);
    record.upload_limit = Some(0);
    record.download_limit = Some(5_000_000_000);
    // Attributes in their order, one key twice.
    record.metadata = vec![
        ("tier".to_owned(), "1".to_owned()),
        ("rss.feed_name".to_owned(), "feed".to_owned()),
        ("tier".to_owned(), "2".to_owned()),
    ]
    .into();

    assert_eq!(
        db.insert_torrent(&record, &trackers()).unwrap(),
        TorrentInsert::Inserted
    );

    assert_eq!(db.get_torrent(JobId(7)).unwrap(), Some(record.clone()));
    assert_eq!(
        db.torrent_metadata(JobId(7)).unwrap(),
        record.metadata.to_vec()
    );
    assert_eq!(db.list_torrents().unwrap(), vec![record.clone()]);
    assert_eq!(
        db.restored_torrents(&[JobId(7)]).unwrap()[0]
            .record
            .metadata,
        record.metadata
    );
    assert_eq!(
        db.torrent_job_by_infohash(&[Infohash::V1([1; 20])])
            .unwrap(),
        Some(JobId(7))
    );
    assert_eq!(
        db.torrent_job_by_infohash(&[Infohash::V2([2; 32])])
            .unwrap(),
        Some(JobId(7))
    );
    assert_eq!(db.list_torrent_trackers(JobId(7)).unwrap(), trackers());
    assert_eq!(
        db.get_torrent_counters(JobId(7)).unwrap(),
        Some(TorrentCounters::default())
    );
    assert_eq!(db.get_torrent(JobId(8)).unwrap(), None);
}

#[test]
fn rate_limits_update_in_place() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(3, Some([3; 20]), None), &[])
        .unwrap();
    let limits = |db: &Database| {
        let stored = db.get_torrent(JobId(3)).unwrap().unwrap();
        (stored.upload_limit, stored.download_limit)
    };
    assert_eq!(limits(&db), (None, None));

    assert!(
        db.set_torrent_rate_limits(JobId(3), Some(Some(65_536)), Some(Some(0)))
            .unwrap()
    );
    assert_eq!(limits(&db), (Some(65_536), Some(0)));
    // A direction left out is kept.
    assert!(
        db.set_torrent_rate_limits(JobId(3), Some(None), None)
            .unwrap()
    );
    assert_eq!(limits(&db), (None, Some(0)));
    assert!(
        db.set_torrent_rate_limits(JobId(3), None, Some(None))
            .unwrap()
    );
    assert_eq!(limits(&db), (None, None));
    assert!(
        !db.set_torrent_rate_limits(JobId(4), Some(Some(1)), None)
            .unwrap()
    );
}

#[test]
fn intent_and_counters_update_in_place() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(3, Some([3; 20]), None), &[])
        .unwrap();

    assert!(db.set_torrent_completed(JobId(3), 9_000, 1).unwrap());
    // An intent written after, or racing, the completion keeps it: the two
    // are apart.
    assert!(
        db.update_torrent_intent(JobId(3), TorrentIntent::Paused)
            .unwrap()
    );
    let stored = db.get_torrent(JobId(3)).unwrap().unwrap();
    assert_eq!(stored.intent(), TorrentIntent::Paused);
    assert_eq!(stored.completed_at_ms, Some(9_000));
    assert!(
        db.update_torrent_intent(JobId(3), TorrentIntent::Stopped)
            .unwrap()
    );
    let stored = db.get_torrent(JobId(3)).unwrap().unwrap();
    assert_eq!(stored.intent(), TorrentIntent::Stopped);
    assert_eq!(stored.completed_at_ms, Some(9_000));

    let counters = TorrentCounters {
        consecutive_seeding_s: 0,
        uploaded_bytes: 7_000_000_000,
        downloaded_bytes: 3_500_000_000,
        active_duration_s: 900,
        last_seen_complete_ms: Some(8_800),
        finished_duration_s: 600,
        last_activity_ms: Some(8_500),
        failed_bytes: 32_768,
        redundant_bytes: 16_384,
    };
    assert!(db.update_torrent_counters(JobId(3), &counters).unwrap());
    assert_eq!(db.get_torrent_counters(JobId(3)).unwrap(), Some(counters));
    // A write of the peers alone leaves the ledger as it is.
    let peers = weaver_torrent::ResumePeers {
        peers: vec!["10.0.0.1:6881".parse().unwrap()],
        banned: Vec::new(),
        found: Vec::new(),
    };
    assert!(
        db.save_torrent_resume(JobId(3), None, Some(&whole(3, &peers)))
            .unwrap()
    );
    assert_eq!(db.get_torrent_counters(JobId(3)).unwrap(), Some(counters));
    assert_eq!(db.torrent_peers(JobId(3)).unwrap(), peers);
    assert!(!db.save_torrent_resume(JobId(3), None, None).unwrap());

    assert!(
        !db.update_torrent_intent(JobId(4), TorrentIntent::Paused)
            .unwrap()
    );
    assert!(!db.set_torrent_completed(JobId(4), 1, 1).unwrap());
    assert!(!db.update_torrent_counters(JobId(4), &counters).unwrap());
}

// A torrent's file levels and what it did before it was added are written
// with its row, and a torrent that is refused leaves none of them.
#[test]
fn a_torrents_levels_and_totals_are_written_with_its_row() {
    let db = Database::open_in_memory().unwrap();
    let levels = [
        FilePriority::High,
        FilePriority::Ignored,
        FilePriority::Normal,
    ];
    let counters = TorrentCounters {
        uploaded_bytes: 7_000_000_000,
        downloaded_bytes: 3_500_000_000,
        active_duration_s: 900,
        finished_duration_s: 600,
        last_activity_ms: Some(8_500),
        ..TorrentCounters::default()
    };
    let insert = |id, hash, counters: &TorrentCounters| {
        db.insert_placed_torrent(
            &torrent(id, Some([hash; 20]), None),
            &[],
            None,
            BeginsWith {
                levels: &levels,
                counters: Some(counters),
                ..BeginsWith::default()
            },
        )
    };
    assert_eq!(
        insert(1, 1, &counters).unwrap().confirmed().unwrap(),
        TorrentInsert::Inserted
    );
    assert!(db.get_torrent(JobId(1)).unwrap().is_some());
    // Normal ones at the end are not kept.
    assert_eq!(db.torrent_file_priorities(JobId(1)).unwrap(), levels[..2]);
    assert_eq!(db.get_torrent_counters(JobId(1)).unwrap(), Some(counters));

    // Refused for its hash, and for a total no column holds.
    assert_eq!(
        insert(2, 1, &counters).unwrap().confirmed().unwrap(),
        TorrentInsert::Duplicate(JobId(1))
    );
    let past = TorrentCounters {
        uploaded_bytes: u64::MAX,
        ..counters
    };
    assert!(insert(3, 3, &past).is_err());
    for id in [2, 3] {
        assert_eq!(db.get_torrent(JobId(id)).unwrap(), None);
        assert!(db.torrent_file_priorities(JobId(id)).unwrap().is_empty());
        assert_eq!(db.get_torrent_counters(JobId(id)).unwrap(), None);
    }
}

#[test]
fn a_v1_infohash_admits_one_job() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([9; 20]), None), &[])
        .unwrap();

    // The same v1 hash is the same torrent whatever v2 hash comes with it.
    assert_eq!(
        db.insert_torrent(&torrent(2, Some([9; 20]), Some([5; 32])), &[])
            .unwrap(),
        TorrentInsert::Duplicate(JobId(1))
    );
    assert_eq!(db.get_torrent(JobId(2)).unwrap(), None);
}

#[test]
fn a_v2_only_infohash_admits_one_job() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, None, Some([6; 32])), &[])
        .unwrap();

    assert_eq!(
        db.insert_torrent(&torrent(2, None, Some([6; 32])), &[])
            .unwrap(),
        TorrentInsert::Duplicate(JobId(1))
    );
    // A different v2-only torrent is its own job.
    assert_eq!(
        db.insert_torrent(&torrent(3, None, Some([7; 32])), &[])
            .unwrap(),
        TorrentInsert::Inserted
    );
}

#[test]
fn a_v2_hash_admits_one_job_whether_or_not_a_v1_hash_comes_with_it() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([3; 20]), Some([3; 32])), &[])
        .unwrap();
    db.insert_torrent(&torrent(2, None, Some([8; 32])), &[])
        .unwrap();

    // A hybrid's v2 hash alone is the hybrid.
    assert_eq!(
        db.insert_torrent(&torrent(3, None, Some([3; 32])), &[])
            .unwrap(),
        TorrentInsert::Duplicate(JobId(1))
    );
    // A v2-only torrent is the hybrid that shares its v2 hash.
    assert_eq!(
        db.insert_torrent(&torrent(4, Some([8; 20]), Some([8; 32])), &[])
            .unwrap(),
        TorrentInsert::Duplicate(JobId(2))
    );
}

#[test]
fn a_hybrid_torrent_is_found_by_either_hash() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([4; 20]), Some([4; 32])), &[])
        .unwrap();

    assert_eq!(
        db.torrent_job_by_infohash(&[Infohash::V2([4; 32])])
            .unwrap(),
        Some(JobId(1))
    );
    // A torrent with no hash at all is refused before it reaches the table.
    assert!(db.insert_torrent(&torrent(2, None, None), &[]).is_err());
}

#[test]
fn the_hosts_a_torrent_announces_to_outlive_it() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(5, Some([5; 20]), None), &trackers())
        .unwrap();
    // A magnet's metainfo names its trackers again, spelled otherwise, and
    // more: each host is stored once, as a rule matches it.
    let tracker = |tier, url: &str| TrackerEntry {
        tier,
        url: url.to_string(),
        named_by: NamedBy::Torrent,
    };
    let more = [
        tracker(0, "UDP://Tracker.Invalid.:6969/announce"),
        tracker(1, "https://BACKUP.invalid/other/announce"),
        tracker(2, "https://Private.Invalid./a1b2c3/announce"),
        tracker(2, "udp://private.invalid:80/a1b2c3"),
        tracker(3, "udp://bücher.invalid:80"),
        tracker(3, "udp://0x7f.1:6969"),
        tracker(4, "not a url"),
    ];
    assert_eq!(
        db.set_torrent_metainfo(
            JobId(5),
            Some([5; 20]),
            None,
            "torrent 5",
            b"d4:infodee",
            false,
            Some("/data/t5"),
            None,
            &more,
            &[],
            None,
            &[],
            &Default::default(),
        )
        .unwrap(),
        crate::torrents::file_paths::PathsWritten::Written
    );
    assert!(db.delete_torrent(JobId(5)).unwrap());

    assert_eq!(
        db.list_tracker_hosts().unwrap(),
        [
            "127.0.0.1",
            "backup.invalid",
            "private.invalid",
            "tracker.invalid",
            "xn--bcher-kva.invalid"
        ]
    );
}

// A magnet is public in the table until its metainfo arrives; the metainfo
// writes its privacy with it, and a list of private torrents then keeps it.
#[test]
fn a_magnets_privacy_is_written_with_its_metainfo() {
    use crate::torrents::queries::TorrentListFilter;
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(5, Some([5; 20]), None), &[])
        .unwrap();
    let private = TorrentListFilter {
        private: Some(true),
        ..TorrentListFilter::default()
    };
    assert!(!db.get_torrent(JobId(5)).unwrap().unwrap().private);
    assert_eq!(db.count_torrent_list(&private).unwrap(), 0);
    assert_eq!(
        db.set_torrent_metainfo(
            JobId(5),
            Some([5; 20]),
            None,
            "torrent 5",
            b"d4:infodee",
            true,
            Some("/data/t5"),
            None,
            &[],
            &[],
            None,
            &[],
            &Default::default(),
        )
        .unwrap(),
        crate::torrents::file_paths::PathsWritten::Written
    );
    assert!(db.get_torrent(JobId(5)).unwrap().unwrap().private);
    assert_eq!(db.count_torrent_list(&private).unwrap(), 1);
    assert_eq!(db.torrent_list_ids(&private, 0, None).unwrap(), [JobId(5)]);
}

#[test]
fn deleting_a_torrent_removes_its_rows() {
    let db = Database::open_in_memory().unwrap();
    let mut record = torrent(5, Some([5; 20]), None);
    record.metainfo = Some(bytes::Bytes::from_static(b"d4:infodee"));
    record.metadata = vec![("tier".to_owned(), "1".to_owned())].into();
    db.insert_torrent(&record, &trackers()).unwrap();
    assert!(
        db.set_torrent_made(JobId(5), &["a.mkv".to_owned()], false)
            .unwrap()
    );
    assert_eq!(rows_of(&db, "torrent_metainfo", 5), 1);
    assert_eq!(rows_of(&db, "torrent_outputs", 5), 1);
    assert_eq!(rows_of(&db, "job_attributes", 5), 1);

    assert!(db.delete_torrent(JobId(5)).unwrap());
    assert_eq!(db.get_torrent(JobId(5)).unwrap(), None);
    assert!(db.list_torrent_trackers(JobId(5)).unwrap().is_empty());
    assert_eq!(db.get_torrent_counters(JobId(5)).unwrap(), None);
    assert_eq!(rows_of(&db, "torrent_metainfo", 5), 0);
    assert_eq!(rows_of(&db, "torrent_outputs", 5), 0);
    assert_eq!(rows_of(&db, "job_attributes", 5), 0);
    assert!(!db.delete_torrent(JobId(5)).unwrap());

    // The hash is free again once the job is gone.
    assert_eq!(
        db.insert_torrent(&torrent(6, Some([5; 20]), None), &[])
            .unwrap(),
        TorrentInsert::Inserted
    );
}

// The files unpacking placed for a torrent: an unpack's end adds its names
// after those kept, a name it drops goes first so one dropped and named
// again goes last, a name kept already keeps its place, and a whole write
// replaces the list, a name listed twice kept once. A page is taken in that
// order. A torrent with no row takes none.
#[test]
fn a_torrents_placed_files_are_added_dropped_replaced_and_paged() {
    use crate::torrents::model::UnpackEnd;
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    let names = |names: &[&str]| {
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>()
    };
    let end = UnpackEnd::whole();

    db.finish_torrent_unpack(JobId(1), &names(&["a", "b", "c"]), &[], &[], &end)
        .unwrap();
    assert_eq!(db.torrent_outputs(JobId(1)).unwrap(), ["a", "b", "c"]);
    db.finish_torrent_unpack(
        JobId(1),
        &names(&["b", "d", "a", "d"]),
        &names(&["a"]),
        &[],
        &end,
    )
    .unwrap();
    assert_eq!(db.torrent_outputs(JobId(1)).unwrap(), ["b", "c", "d", "a"]);
    assert_eq!(db.torrent_outputs_page(JobId(1), 1, 2).unwrap(), ["c", "d"]);
    assert_eq!(db.torrent_outputs_page(JobId(1), 3, 10).unwrap(), ["a"]);
    assert!(db.torrent_outputs_page(JobId(1), 4, 10).unwrap().is_empty());

    assert!(
        db.set_torrent_made(JobId(1), &names(&["x", "y", "x"]), false)
            .unwrap()
    );
    assert_eq!(db.torrent_outputs(JobId(1)).unwrap(), ["x", "y"]);
    db.record_torrent_files_move(
        JobId(1),
        FilesMove {
            to: "/data/moved",
            outputs: &names(&["z"]),
            ..FilesMove::default()
        },
    )
    .unwrap();
    assert_eq!(db.torrent_outputs(JobId(1)).unwrap(), ["z"]);
    assert!(db.set_torrent_made(JobId(1), &[], false).unwrap());
    assert!(db.torrent_outputs(JobId(1)).unwrap().is_empty());

    // No row: nothing is written, and nothing reads.
    assert!(
        !db.set_torrent_made(JobId(2), &names(&["a"]), false)
            .unwrap()
    );
    db.finish_torrent_unpack(JobId(2), &names(&["a"]), &[], &[], &end)
        .unwrap();
    assert!(db.torrent_outputs(JobId(2)).unwrap().is_empty());
    assert_eq!(rows_of(&db, "torrent_outputs", 2), 0);
}

// Lists larger than one statement's binds are written, dropped and read
// whole, in order, a chunk per statement.
#[test]
fn a_torrents_placed_files_past_one_statements_binds_keep_their_order() {
    use crate::persistence::sql_runtime::{SqlEngine, max_rows_for_engine};
    use crate::torrents::model::UnpackEnd;
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    // More names than a statement's binds hold, both to write (three a
    // name) and to drop (one a name).
    let many = max_rows_for_engine(SqlEngine::Sqlite, 1) + 7;
    assert!(many > max_rows_for_engine(SqlEngine::Sqlite, 3));
    let names: Vec<String> = (0..many).map(|n| format!("f{n:06}")).collect();
    assert!(db.set_torrent_made(JobId(1), &names, false).unwrap());
    assert_eq!(db.torrent_outputs(JobId(1)).unwrap(), names);
    assert_eq!(
        db.torrent_outputs_page(JobId(1), many - 3, 10).unwrap(),
        names[many - 3..]
    );

    // Every name but the last two dropped, and as many again added.
    let more: Vec<String> = (0..many).map(|n| format!("g{n:06}")).collect();
    db.finish_torrent_unpack(
        JobId(1),
        &more,
        &names[..many - 2],
        &[],
        &UnpackEnd::whole(),
    )
    .unwrap();
    let kept: Vec<String> = names[many - 2..].iter().chain(&more).cloned().collect();
    assert_eq!(db.torrent_outputs(JobId(1)).unwrap(), kept);
}

// How many rows `table` holds for the torrent of `job_id`.
fn rows_of(db: &Database, table: &str, job_id: i64) -> i64 {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let datastore = db.datastore();
    let sql = format!("SELECT COUNT(*) AS n FROM {table} WHERE job_id = {{}}");
    db.run_sql_blocking_read(async move {
        let row = SqlRuntime::fetch_optional(datastore.read_exec(), &sql, &[SqlArg::I64(job_id)])
            .await?
            .expect("a count reads one row");
        row.i64("n")
    })
    .unwrap()
}

// A magnet's web seeds before its metainfo are written with it, sealed,
// read back in their order at a boot, edited as one list within their
// bounds, and gone once its metainfo is stored or it is deleted.
#[test]
fn a_magnets_pending_web_seeds_round_trip_until_its_metainfo() {
    use crate::torrents::model::{
        MAX_ADDED_WEB_SEED_URL_BYTES, MAX_ADDED_WEB_SEEDS, PendingWebSeed,
    };
    let db = Database::open_in_memory().unwrap();
    let seed = |url: &str, named_by| PendingWebSeed {
        url: url.to_owned(),
        named_by,
    };
    let seeds = vec![
        seed("https://seed.invalid/a/", NamedBy::Torrent),
        seed("https://seed.invalid/b?token=s3cr3t", NamedBy::Operator),
    ];
    db.insert_placed_torrent(
        &torrent(5, Some([5; 20]), None),
        &[],
        None,
        BeginsWith {
            pending: &seeds,
            ..BeginsWith::default()
        },
    )
    .unwrap()
    .confirmed()
    .unwrap();
    assert_eq!(db.torrent_pending_web_seeds(JobId(5)).unwrap(), seeds);
    assert_eq!(rows_of(&db, "torrent_pending_web_seeds", 5), 2);
    // Sealed at rest: no stored URL is the URL.
    {
        use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
        let datastore = db.datastore();
        let stored = db
            .run_sql_blocking_read(async move {
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    "SELECT url FROM torrent_pending_web_seeds WHERE job_id = {}",
                    &[SqlArg::I64(5)],
                )
                .await?;
                rows.iter()
                    .map(|row| row.text("url"))
                    .collect::<Result<Vec<_>, _>>()
            })
            .unwrap();
        assert!(stored.iter().all(|url| !url.contains("seed.invalid")));
    }
    let restored = db.restored_torrents(&[JobId(5)]).unwrap();
    assert_eq!(restored[0].pending_web_seeds.as_ref().unwrap(), &seeds);

    let edited = vec![
        seeds[1].clone(),
        seed("https://seed.invalid/c", NamedBy::Operator),
    ];
    assert!(db.set_torrent_pending_web_seeds(JobId(5), &edited).unwrap());
    assert_eq!(db.torrent_pending_web_seeds(JobId(5)).unwrap(), edited);
    // Past either bound nothing is written.
    let many = (0..=MAX_ADDED_WEB_SEEDS)
        .map(|n| seed(&format!("https://seed.invalid/{n}"), NamedBy::Operator))
        .collect::<Vec<_>>();
    assert!(db.set_torrent_pending_web_seeds(JobId(5), &many).is_err());
    let long = format!(
        "https://seed.invalid/{}",
        "a".repeat(MAX_ADDED_WEB_SEED_URL_BYTES)
    );
    assert!(
        db.set_torrent_pending_web_seeds(JobId(5), &[seed(&long, NamedBy::Operator)])
            .is_err()
    );
    assert_eq!(db.torrent_pending_web_seeds(JobId(5)).unwrap(), edited);
    assert!(!db.set_torrent_pending_web_seeds(JobId(9), &edited).unwrap());

    // The metainfo's transaction deletes them, and none is written after.
    assert_eq!(
        db.set_torrent_metainfo(
            JobId(5),
            Some([5; 20]),
            None,
            "torrent 5",
            b"d4:infodee",
            false,
            Some("/data/t5"),
            None,
            &[],
            &[],
            None,
            &[],
            &Default::default(),
        )
        .unwrap(),
        crate::torrents::file_paths::PathsWritten::Written
    );
    assert_eq!(rows_of(&db, "torrent_pending_web_seeds", 5), 0);
    assert!(!db.set_torrent_pending_web_seeds(JobId(5), &edited).unwrap());
    assert_eq!(rows_of(&db, "torrent_pending_web_seeds", 5), 0);

    // A deleted magnet's go with its row.
    db.insert_placed_torrent(
        &torrent(6, Some([6; 20]), None),
        &[],
        None,
        BeginsWith {
            pending: &seeds,
            ..BeginsWith::default()
        },
    )
    .unwrap()
    .confirmed()
    .unwrap();
    assert_eq!(rows_of(&db, "torrent_pending_web_seeds", 6), 2);
    assert!(db.delete_torrent(JobId(6)).unwrap());
    assert_eq!(rows_of(&db, "torrent_pending_web_seeds", 6), 0);
}

// Each option is its own write: one leaves the others as they are.
#[test]
fn each_option_writes_its_own_column() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    let policy = SeedingPolicy {
        ratio_goal: Leaf::Set(2.0),
        action: Leaf::Set(SeedingAction::Stop),
        ..SeedingPolicy::default()
    };
    assert!(db.set_torrent_category(JobId(1), Some(4)).unwrap());
    assert!(db.set_torrent_forced(JobId(1), true).unwrap());
    assert!(
        db.set_torrent_policy_override(JobId(1), Some(policy))
            .unwrap()
    );
    let stored = db.get_torrent(JobId(1)).unwrap().unwrap();
    assert_eq!(
        (stored.category_id, stored.forced, stored.policy_override),
        (Some(4), true, Some(policy))
    );
    assert!(db.set_torrent_forced(JobId(1), false).unwrap());
    let stored = db.get_torrent(JobId(1)).unwrap().unwrap();
    assert_eq!(
        (stored.category_id, stored.forced, stored.policy_override),
        (Some(4), false, Some(policy))
    );
    // A policy whose every leaf inherits is kept as none.
    assert!(
        db.set_torrent_policy_override(JobId(1), Some(SeedingPolicy::default()))
            .unwrap()
    );
    assert_eq!(
        db.get_torrent(JobId(1)).unwrap().unwrap().policy_override,
        None
    );
    assert!(!db.set_torrent_forced(JobId(2), true).unwrap());
}

// A torrent's saved peers and bans read back as written, an empty list as
// none, and a torrent that is not one saves nothing.
#[test]
fn a_torrents_peers_and_bans_round_trip() {
    use weaver_torrent::ResumePeers;

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), ResumePeers::default());

    let saved = ResumePeers {
        peers: vec![
            "10.0.0.1:6881".parse().unwrap(),
            "[2001:db8::1]:51413".parse().unwrap(),
        ],
        banned: vec![
            weaver_torrent::Ban::Operator("10.0.0.9".parse().unwrap()),
            weaver_torrent::Ban::Operator("2001:db8::9".parse().unwrap()),
        ],
        found: vec!["[2001:db8::1]:51413".parse().unwrap()],
    };
    assert!(db.save_torrent_peers(JobId(1), &whole(1, &saved)).unwrap());
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), saved);

    let unbanned = ResumePeers {
        banned: Vec::new(),
        ..saved.clone()
    };
    assert!(
        db.save_torrent_peers(JobId(1), &whole(1, &unbanned))
            .unwrap()
    );
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), unbanned);

    assert!(!db.save_torrent_peers(JobId(2), &whole(2, &saved)).unwrap());
    assert_eq!(db.torrent_peers(JobId(2)).unwrap(), ResumePeers::default());
}

// The save of `peers` as all of torrent `job_id`'s, as one over nothing
// known writes it.
fn whole(
    job_id: i64,
    peers: &weaver_torrent::ResumePeers,
) -> weaver_server_torrent_store::torrents::saved_peers::PeersDelta {
    use weaver_server_torrent_store::torrents::saved_peers::PeersSaved;
    PeersSaved::unknown().delta(job_id, peers).unwrap().0
}

// `sql` run on `db` with `args`, outside any save.
fn run_sql(db: &Database, sql: &'static str, args: Vec<crate::persistence::sql_runtime::SqlArg>) {
    use crate::persistence::sql_runtime::SqlRuntime;
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(datastore.write_exec(), sql, &args).await?;
        Ok(())
    })
    .unwrap();
}

fn count_of(db: &Database, sql: &'static str) -> i64 {
    use crate::persistence::sql_runtime::SqlRuntime;
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let rows = SqlRuntime::fetch_all(datastore.read_exec(), sql, &[]).await?;
        rows[0].i64_at(0)
    })
    .unwrap()
}

// `deltas` written in one transaction, as a save writes them, and what
// that wrote.
fn write_deltas(
    db: &Database,
    deltas: Vec<weaver_server_torrent_store::torrents::saved_peers::PeersDelta>,
) -> weaver_server_torrent_store::torrents::saved_peers::PeersWrite {
    use crate::persistence::sql_runtime::SqlRuntime;
    use weaver_server_torrent_store::torrents::saved_peers::write_peers;
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            let deltas = deltas.clone();
            Box::pin(async move { write_peers(&mut tx.conn(), &deltas).await })
        })
        .await
    })
    .unwrap()
}

// `peers` written as job 1's from what `saved` says the database holds,
// as a save writes them, and what that wrote; `saved` moves to what it
// wrote.
fn write_peers_of(
    db: &Database,
    saved: &mut weaver_server_torrent_store::torrents::saved_peers::PeersSaved,
    peers: &weaver_torrent::ResumePeers,
) -> weaver_server_torrent_store::torrents::saved_peers::PeersWrite {
    let (delta, after) = saved.delta(1, peers).unwrap();
    let written = write_deltas(db, vec![delta]);
    *saved = after;
    written
}

// Each kind of ban is saved as what it is and reads back so, on the
// torrent's own read and the boot's.
#[test]
fn each_kind_of_ban_round_trips() {
    use weaver_torrent::{Ban, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    let saved = ResumePeers {
        peers: vec!["10.0.0.1:6881".parse().unwrap()],
        banned: vec![
            Ban::Address("10.0.0.9".parse().unwrap()),
            Ban::Operator("10.0.0.8".parse().unwrap()),
            Ban::Endpoint("10.0.0.1:6882".parse().unwrap()),
            Ban::Endpoint("[2001:db8::9]:51413".parse().unwrap()),
            Ban::Operator("2001:db8::8".parse().unwrap()),
        ],
        found: Vec::new(),
    };
    assert!(db.save_torrent_peers(JobId(1), &whole(1, &saved)).unwrap());
    // In the order made, which is the order listed.
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), saved);
    let boot = db.restored_torrents(&[JobId(1)]).unwrap();
    assert_eq!(
        boot[0].counters.as_ref().unwrap().peers.as_ref().unwrap().0,
        saved
    );
}

// A save writes only the bans and peers that changed since the last, by
// key and reckoned in memory, and nothing when none did. A ban whose owner
// changed is written again, as the newest made.
#[test]
fn a_save_writes_only_what_changed() {
    use weaver_server_torrent_store::torrents::saved_peers::{PeersSaved, PeersWrite};
    use weaver_torrent::{Ban, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    let saved = &mut PeersSaved::default();
    let first = ResumePeers {
        peers: vec![
            "10.0.0.1:6881".parse().unwrap(),
            "10.0.0.2:6881".parse().unwrap(),
        ],
        banned: vec![
            Ban::Address("10.0.0.9".parse().unwrap()),
            Ban::Endpoint("10.0.0.7:1".parse().unwrap()),
        ],
        found: vec!["10.0.0.2:6881".parse().unwrap()],
    };
    assert_eq!(
        write_peers_of(&db, saved, &first),
        PeersWrite {
            bans_deleted: 0,
            bans_written: 2,
            peers_written: 1,
            statements: 2,
        }
    );
    // What memory holds is what a restore reads.
    assert_eq!(
        db.torrent_saved_peers(JobId(1)).unwrap(),
        (first.clone(), saved.clone())
    );
    assert_eq!(write_peers_of(&db, saved, &first), PeersWrite::default());
    // The same peers in another order are the same peers.
    let reordered = ResumePeers {
        peers: first.peers.iter().rev().copied().collect(),
        ..first.clone()
    };
    assert_eq!(
        write_peers_of(&db, saved, &reordered),
        PeersWrite::default()
    );

    let next = ResumePeers {
        banned: vec![
            Ban::Operator("10.0.0.9".parse().unwrap()),
            Ban::Endpoint("10.0.0.7:1".parse().unwrap()),
            Ban::Address("10.0.0.6".parse().unwrap()),
        ],
        ..first.clone()
    };
    assert_eq!(
        write_peers_of(&db, saved, &next),
        PeersWrite {
            bans_deleted: 0,
            bans_written: 2,
            peers_written: 0,
            statements: 1,
        }
    );
    // The bans kept keep their place; those new follow, in the order
    // listed.
    let made = ResumePeers {
        banned: vec![
            Ban::Endpoint("10.0.0.7:1".parse().unwrap()),
            Ban::Operator("10.0.0.9".parse().unwrap()),
            Ban::Address("10.0.0.6".parse().unwrap()),
        ],
        ..next.clone()
    };
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), made);
    assert_eq!(db.torrent_saved_peers(JobId(1)).unwrap().1, *saved);

    let fewer = ResumePeers {
        peers: vec!["10.0.0.1:6881".parse().unwrap()],
        banned: vec![Ban::Endpoint("10.0.0.7:1".parse().unwrap())],
        found: Vec::new(),
    };
    assert_eq!(
        write_peers_of(&db, saved, &fewer),
        PeersWrite {
            bans_deleted: 2,
            bans_written: 0,
            peers_written: 1,
            statements: 2,
        }
    );
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), fewer);

    assert_eq!(
        write_peers_of(&db, saved, &ResumePeers::default()),
        PeersWrite {
            bans_deleted: 1,
            bans_written: 0,
            peers_written: 1,
            statements: 2,
        }
    );
    assert_eq!(count_of(&db, "SELECT COUNT(*) FROM torrent_bans"), 0);
    assert_eq!(count_of(&db, "SELECT COUNT(*) FROM torrent_saved_peers"), 0);
}

// The saves of many torrents written together take one statement of each
// kind for every chunk the bind limit allows across all of them, never one
// a torrent or a ban.
#[test]
fn the_saves_of_many_torrents_are_written_in_chunks() {
    use crate::persistence::sql_runtime::{SqlEngine, max_rows_for_engine};
    use weaver_server_torrent_store::torrents::saved_peers::{PeersSaved, PeersWrite};
    use weaver_torrent::{Ban, MAX_OWN_BANS, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    let torrents = 3u64;
    for id in 1..=torrents {
        db.insert_torrent(&torrent(id, Some([id as u8; 20]), None), &[])
            .unwrap();
    }
    let endpoint = |id: u64, n: usize| -> std::net::SocketAddr {
        std::net::SocketAddr::new(
            std::net::Ipv4Addr::from(((id as u32) << 24) + n as u32).into(),
            6881,
        )
    };
    let full = |id: u64| ResumePeers {
        peers: vec![endpoint(id, 0)],
        banned: (0..MAX_OWN_BANS)
            .map(|n| Ban::Endpoint(endpoint(id, n)))
            .collect(),
        found: Vec::new(),
    };
    // All of each, as over nothing known: their bans go by torrent in one
    // statement, then are put in chunks.
    let mut saved: Vec<PeersSaved> = Vec::new();
    let mut deltas = Vec::new();
    for id in 1..=torrents {
        let (delta, after) = PeersSaved::unknown().delta(id as i64, &full(id)).unwrap();
        deltas.push(delta);
        saved.push(after);
    }
    let bans = torrents as usize * MAX_OWN_BANS;
    let put_statements = bans.div_ceil(max_rows_for_engine(SqlEngine::Sqlite, 5)) as u64;
    assert!(put_statements > 1);
    assert_eq!(
        write_deltas(&db, deltas),
        PeersWrite {
            bans_deleted: 0,
            bans_written: bans as u64,
            peers_written: torrents,
            statements: 1 + put_statements + 1,
        }
    );
    for id in 1..=torrents {
        assert_eq!(db.torrent_peers(JobId(id)).unwrap(), full(id));
    }

    // Then the difference of each: a ban gone and one new on the first,
    // the second's peers gone, other peers on the third.
    let mut first = full(1);
    first.banned.remove(0);
    first.banned.push(Ban::Address("10.9.9.9".parse().unwrap()));
    let second = ResumePeers {
        peers: Vec::new(),
        ..full(2)
    };
    let third = ResumePeers {
        peers: vec![endpoint(3, 1)],
        ..full(3)
    };
    let next = [first, second, third];
    let deltas = saved
        .iter()
        .zip(&next)
        .zip(1..)
        .map(|((saved, peers), id)| saved.delta(id, peers).unwrap().0)
        .collect();
    assert_eq!(
        write_deltas(&db, deltas),
        PeersWrite {
            bans_deleted: 1,
            bans_written: 1,
            peers_written: 2,
            statements: 4,
        }
    );
    for (id, peers) in (1..).zip(&next) {
        assert_eq!(db.torrent_peers(JobId(id)).unwrap(), *peers);
    }
}

// The checkpoints of many torrents are written together: each part is one
// statement for every chunk its binds allow across all of them, never one
// a torrent, and each torrent reads back what its own checkpoint gave. A
// torrent gone meanwhile takes no row.
#[test]
fn the_checkpoints_of_many_torrents_are_written_together() {
    use crate::persistence::sql_runtime::{SqlEngine, max_rows_for_engine};
    use crate::torrents::{UnpackEnd, UnpackResult};
    use weaver_server_torrent_store::torrents::persistence::TorrentCheckpoint;
    use weaver_server_torrent_store::torrents::pieces::Kept;
    use weaver_torrent::ResumePeers;

    let db = Database::open_in_memory().unwrap();
    // Past one statement's binds for the stamps (three a row, two a file).
    let torrents = 1000u64;
    let files = 3u32;
    for id in 1..=torrents {
        db.insert_torrent(&torrent(id, Some(infohash(id)), None), &[])
            .unwrap();
    }
    let counters = |id: u64| TorrentCounters {
        uploaded_bytes: id * 10,
        downloaded_bytes: id * 20,
        active_duration_s: id,
        last_seen_complete_ms: Some(id as i64),
        finished_duration_s: id + 1,
        last_activity_ms: None,
        consecutive_seeding_s: id + 2,
        failed_bytes: id + 3,
        redundant_bytes: id + 4,
    };
    let peers = |id: u64| ResumePeers {
        peers: vec![std::net::SocketAddr::new(
            std::net::Ipv4Addr::from(id as u32).into(),
            6881,
        )],
        banned: Vec::new(),
        found: Vec::new(),
    };
    let end = UnpackEnd {
        result: UnpackResult::Whole,
        why: None,
        cause: None,
    };
    // Each torrent its own pieces, ledger, peers and owed row; one past
    // the last is gone; the stamps of every file timed but the last.
    let checkpoint = |id: u64| TorrentCheckpoint {
        job_id: JobId(id),
        pieces: Some(Kept {
            bits: vec![id as u8; 4],
            checking: id.is_multiple_of(2),
        }),
        stamps: (0..files)
            .map(|file| {
                (
                    file,
                    (file + 1 < files).then_some(id as i64 * 100 + i64::from(file)),
                )
            })
            .collect(),
        counters: Some(counters(id)),
        peers: Some(whole(id as i64, &peers(id))),
        row: Some((id, true, id.is_multiple_of(2).then(|| end.clone()))),
    };
    let first: Vec<TorrentCheckpoint> = (1..=torrents + 1).map(checkpoint).collect();
    let rows = |binds: usize| max_rows_for_engine(SqlEngine::Sqlite, binds);
    let all = torrents as usize + 1;
    let timed = all * (files as usize - 1);
    let half = all / 2;
    // Each row of an update binds its id twice and each value's binds.
    let expected = all.div_ceil(rows(5)) // pieces and their checking
        + timed.div_ceil(rows(3)) // stamps with a time
        + all.div_ceil(rows(2)) // stamps without one
        + all.div_ceil(rows(19)) // the ledger
        + all.div_ceil(rows(1)) + all.div_ceil(rows(2)) // bans gone by torrent, peers' values
        + all.div_ceil(rows(4)) // ends
        + half.div_ceil(rows(9)) // unpacking over, with how
        + (all - half).div_ceil(rows(3)); // unpacking over, how unknown
    assert!(timed > rows(3));
    assert_eq!(db.save_torrent_checkpoints(first).unwrap(), expected as u64);
    assert!(expected * 10 < all);

    for id in 1..=torrents {
        let job = JobId(id);
        let kept = db.torrent_pieces(job).unwrap().unwrap();
        assert_eq!((kept.bits, kept.checking), (vec![id as u8; 4], id % 2 == 0));
        let stamps = db.torrent_file_stamps(job).unwrap();
        assert_eq!(stamps.len(), files as usize - 1);
        assert_eq!(stamps[&0], id as i64 * 100);
        assert_eq!(db.get_torrent_counters(job).unwrap(), Some(counters(id)));
        assert_eq!(db.torrent_peers(job).unwrap(), peers(id));
        let record = db.get_torrent(job).unwrap().unwrap();
        assert_eq!(record.download_ends, id);
        assert!(record.unpack_over);
        assert_eq!(record.unpack_end, (id % 2 == 0).then(|| end.clone()));
    }
    assert_eq!(rows_of(&db, "torrent_counters", torrents as i64 + 1), 0);
    assert_eq!(rows_of(&db, "torrent_file_stamps", torrents as i64 + 1), 0);
    assert_eq!(rows_of(&db, "torrent_saved_peers", torrents as i64 + 1), 0);

    // A file with no time loses its row; ends never go back; nothing given
    // writes nothing.
    let second = vec![
        TorrentCheckpoint {
            job_id: JobId(1),
            pieces: None,
            stamps: vec![(0, None)],
            counters: None,
            peers: None,
            row: Some((0, false, None)),
        },
        TorrentCheckpoint {
            job_id: JobId(2),
            pieces: None,
            stamps: Vec::new(),
            counters: None,
            peers: None,
            row: None,
        },
    ];
    assert_eq!(db.save_torrent_checkpoints(second).unwrap(), 2);
    assert_eq!(
        db.torrent_file_stamps(JobId(1)).unwrap(),
        std::collections::HashMap::from([(1, 101)])
    );
    assert_eq!(db.get_torrent(JobId(1)).unwrap().unwrap().download_ends, 1);
    assert_eq!(db.torrent_file_stamps(JobId(2)).unwrap().len(), 2);
    assert_eq!(db.save_torrent_checkpoints(Vec::new()).unwrap(), 0);
}

// A distinct v1 infohash for torrent `id`.
fn infohash(id: u64) -> [u8; 20] {
    let mut hash = [0; 20];
    hash[..8].copy_from_slice(&id.to_be_bytes());
    hash
}

// A save whose transaction failed writes nothing, and the save after it,
// over nothing known, writes all of it: the rows end as that save says,
// whatever the failed one would have changed.
#[test]
fn a_failed_save_leaves_nothing_and_the_whole_save_after_it_lands() {
    use crate::persistence::sql_runtime::SqlRuntime;
    use weaver_server_torrent_store::torrents::saved_peers::{PeersSaved, write_peers};
    use weaver_torrent::{Ban, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    let first = ResumePeers {
        peers: vec!["10.0.0.1:6881".parse().unwrap()],
        banned: vec![
            Ban::Operator("10.0.0.9".parse().unwrap()),
            Ban::Endpoint("10.0.0.7:1".parse().unwrap()),
        ],
        found: Vec::new(),
    };
    let saved = &mut PeersSaved::default();
    write_peers_of(&db, saved, &first);

    let next = ResumePeers {
        peers: vec!["10.0.0.2:6881".parse().unwrap()],
        banned: vec![
            Ban::Endpoint("10.0.0.7:1".parse().unwrap()),
            Ban::Address("10.0.0.6".parse().unwrap()),
        ],
        found: Vec::new(),
    };
    let (delta, _) = saved.delta(1, &next).unwrap();
    let datastore = db.datastore();
    let failed: Result<(), _> = db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            let delta = delta.clone();
            Box::pin(async move {
                write_peers(&mut tx.conn(), std::slice::from_ref(&delta)).await?;
                Err(crate::StateError::Database(StoreFault::injected("failed")))
            })
        })
        .await
    });
    assert!(failed.is_err());
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), first);

    let saved = &mut PeersSaved::unknown();
    write_peers_of(&db, saved, &next);
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), next);
    assert_eq!(db.torrent_saved_peers(JobId(1)).unwrap().1, *saved);
}

// A restore's read of a page of torrents' bans searches the table by
// torrent; it never scans it.
#[test]
fn the_restore_read_of_bans_searches_by_torrent() {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    use weaver_server_torrent_store::torrents::saved_peers::{BANS_AMONG, MAX_BAN_ROWS};

    let db = Database::open_in_memory().unwrap();
    // As `peers_among` runs it: its page of torrents, and the bound.
    let sql = format!(
        "EXPLAIN QUERY PLAN {}",
        BANS_AMONG
            .replace("{among}", "{}, {}")
            .replace("{limit}", "{}")
    );
    let datastore = db.datastore();
    let plan: Vec<String> = db
        .run_sql_blocking_read(async move {
            let args = [
                SqlArg::I64(1),
                SqlArg::I64(2),
                SqlArg::I64(MAX_BAN_ROWS as i64),
            ];
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            rows.iter().map(|row| row.text("detail")).collect()
        })
        .unwrap();
    println!("plan: {plan:#?}");
    let reads: Vec<&String> = plan
        .iter()
        .filter(|line| line.contains("torrent_bans"))
        .collect();
    assert!(!reads.is_empty(), "{plan:#?}");
    assert!(
        reads.iter().all(|line| line.as_str()
            == "SEARCH torrent_bans USING INDEX idx_torrent_bans_job_made (job_id=?)"),
        "{plan:#?}"
    );
    // The window reads the index's order and sorts nothing; one sort
    // stays, the outer ORDER BY's over the bounded result, as the last
    // line of the plan.
    let sorts: Vec<usize> = plan
        .iter()
        .enumerate()
        .filter(|(_, line)| line.contains("TEMP B-TREE"))
        .map(|(at, _)| at)
        .collect();
    assert_eq!(sorts, [plan.len() - 1], "{plan:#?}");
}

// The restore read of a page of torrents' bans returns each torrent's
// newest up to the bound, in the order made, with how many it holds: over
// torrents under the bound, past it, with one ban and with none.
#[test]
fn the_restore_read_of_bans_keeps_the_newest_in_the_order_made() {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    use weaver_server_torrent_store::torrents::saved_peers::{BANS_AMONG, MAX_BAN_ROWS};

    let db = Database::open_in_memory().unwrap();
    for id in 1..=4u64 {
        db.insert_torrent(&torrent(id, Some([id as u8; 20]), None), &[])
            .unwrap();
    }
    // Made in an order other than the keys', so the read must sort by made.
    for (job_id, count) in [(1, 3), (2, MAX_BAN_ROWS + 5), (4, 1)] {
        run_sql(
            &db,
            "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {})
             INSERT INTO torrent_bans (job_id, addr, port, operator, made)
             SELECT {}, CAST(printf('%08d', i) AS BLOB), i % 3, i % 2, (i * 7919) % {} FROM n",
            vec![
                SqlArg::I64(count as i64),
                SqlArg::I64(job_id),
                SqlArg::I64(count as i64 + 1),
            ],
        );
    }
    let read = |statement: &'static str| {
        let datastore = db.datastore();
        db.run_sql_blocking_read(async move {
            let sql = statement
                .replace("{among}", "{}, {}, {}, {}")
                .replace("{limit}", "{}");
            let args: Vec<SqlArg> = (1..=4)
                .map(SqlArg::I64)
                .chain([SqlArg::I64(MAX_BAN_ROWS as i64)])
                .collect();
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            rows.iter()
                .map(|row| {
                    Ok((
                        row.i64("job_id")?,
                        row.bytes("addr")?,
                        row.i64("port")?,
                        row.i64("operator")?,
                        row.i64("made")?,
                        row.i64("held")?,
                    ))
                })
                .collect::<Result<Vec<_>, crate::StateError>>()
        })
        .unwrap()
    };
    let read = read(BANS_AMONG);
    let per_job = |job_id: i64| read.iter().filter(|row| row.0 == job_id).count();
    assert_eq!(
        (per_job(1), per_job(2), per_job(3), per_job(4)),
        (3, MAX_BAN_ROWS, 0, 1)
    );
    // In the order of torrent and made, each torrent's count of all it holds.
    assert!(
        read.windows(2)
            .all(|pair| (pair[0].0, pair[0].4) < (pair[1].0, pair[1].4))
    );
    let held: Vec<(i64, i64)> = read.iter().map(|row| (row.0, row.5)).collect();
    assert!(held.iter().all(|&(job_id, held)| held
        == match job_id {
            1 => 3,
            2 => (MAX_BAN_ROWS + 5) as i64,
            _ => 1,
        }));
    // Past the bound, the newest made.
    let count = (MAX_BAN_ROWS + 5) as i64;
    let mut made: Vec<i64> = (0..count).map(|i| (i * 7919) % (count + 1)).collect();
    made.sort_unstable();
    let newest = &made[made.len() - MAX_BAN_ROWS..];
    let read_made: Vec<i64> = read
        .iter()
        .filter(|row| row.0 == 2)
        .map(|row| row.4)
        .collect();
    assert_eq!(read_made, newest);
}

// Past the bound a save keeps the newest bans and refuses more peers than
// a torrent saves; a restore reads no more bans than the bound.
#[test]
fn the_bans_and_peers_are_bounded_at_write_and_read() {
    use crate::persistence::sql_runtime::SqlArg;
    use weaver_server_torrent_store::torrents::saved_peers::{MAX_BAN_ROWS, MAX_SAVED_PEERS};
    use weaver_torrent::{Ban, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    let endpoint = |n: usize| -> std::net::SocketAddr {
        std::net::SocketAddr::new(
            std::net::Ipv4Addr::from(0x0a00_0000 + n as u32).into(),
            6881,
        )
    };
    let banned: Vec<Ban> = (0..MAX_BAN_ROWS + 3)
        .map(|n| Ban::Endpoint(endpoint(n)))
        .collect();
    let many = ResumePeers {
        banned: banned.clone(),
        ..ResumePeers::default()
    };
    assert!(db.save_torrent_peers(JobId(1), &whole(1, &many)).unwrap());
    let read = db.torrent_peers(JobId(1)).unwrap();
    assert_eq!(read.banned.len(), MAX_BAN_ROWS);
    assert!(!read.banned.contains(&banned[2]));
    assert!(read.banned.contains(&banned[3]));

    // Refused before anything is written, from what memory holds as from
    // nothing known.
    let crowded = ResumePeers {
        peers: (0..=MAX_SAVED_PEERS).map(endpoint).collect(),
        ..ResumePeers::default()
    };
    let (_, held) = db.torrent_saved_peers(JobId(1)).unwrap();
    assert!(held.delta(1, &crowded).is_err());
    assert!(
        weaver_server_torrent_store::torrents::saved_peers::PeersSaved::unknown()
            .delta(1, &crowded)
            .is_err()
    );
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), read);

    // Rows past the bound, as no save writes them, read to the bound: the
    // newest made, in the order made, and no other torrent's go for them.
    run_sql(
        &db,
        "INSERT INTO torrent_bans (job_id, addr, port, operator, made)
         SELECT job_id, addr, port + 1, operator, made + {} FROM torrent_bans WHERE port = {}",
        vec![SqlArg::I64(MAX_BAN_ROWS as i64), SqlArg::I32(6881)],
    );
    assert_eq!(
        count_of(&db, "SELECT COUNT(*) FROM torrent_bans"),
        2 * MAX_BAN_ROWS as i64
    );
    db.insert_torrent(&torrent(2, Some([2; 20]), None), &[])
        .unwrap();
    let other = ResumePeers {
        banned: vec![Ban::Endpoint(endpoint(0))],
        ..ResumePeers::default()
    };
    assert!(db.save_torrent_peers(JobId(2), &whole(2, &other)).unwrap());
    let newest: Vec<Ban> = read
        .banned
        .iter()
        .map(|ban| match ban {
            Ban::Endpoint(addr) => Ban::Endpoint(std::net::SocketAddr::new(addr.ip(), 6882)),
            ban => *ban,
        })
        .collect();
    assert_eq!(db.torrent_peers(JobId(1)).unwrap().banned, newest);
    let boot = db.restored_torrents(&[JobId(1), JobId(2)]).unwrap();
    let banned_of = |job_id: u64| {
        boot.iter()
            .find(|torrent| torrent.record.job_id == JobId(job_id))
            .unwrap()
            .counters
            .as_ref()
            .unwrap()
            .peers
            .as_ref()
            .unwrap()
            .0
            .banned
            .clone()
    };
    assert_eq!(banned_of(1), newest);
    assert_eq!(banned_of(2), other.banned);
}

// The torrent's own bans come back in the order they were made, not in the
// order of their keys, so past its bound the session forgets the oldest
// made first, across a save, a restore and a save of the difference.
#[test]
fn bans_restore_in_the_order_made_and_the_oldest_goes_first() {
    use weaver_torrent::{Ban, MAX_OWN_BANS, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    // Made from the highest address down, the reverse of the key order.
    let endpoint = |n: usize| -> std::net::SocketAddr {
        std::net::SocketAddr::new(
            std::net::Ipv4Addr::from(0x0aff_ffff - n as u32).into(),
            6881,
        )
    };
    let held = ResumePeers {
        banned: (0..MAX_OWN_BANS)
            .map(|n| Ban::Endpoint(endpoint(n)))
            .collect(),
        ..ResumePeers::default()
    };
    assert!(db.save_torrent_peers(JobId(1), &whole(1, &held)).unwrap());

    // The save of the difference reckons from what the restore read.
    let (mut restored, saved) = db.torrent_saved_peers(JobId(1)).unwrap();
    assert_eq!(restored, held);
    restored.ban(Ban::Endpoint(endpoint(MAX_OWN_BANS)));
    assert!(!restored.banned.contains(&Ban::Endpoint(endpoint(0))));
    assert!(restored.banned.contains(&Ban::Endpoint(endpoint(1))));
    let (difference, _) = saved.delta(1, &restored).unwrap();
    assert!(db.save_torrent_peers(JobId(1), &difference).unwrap());

    let mut again = db.restored_torrents(&[JobId(1)]).unwrap()[0]
        .counters
        .as_ref()
        .unwrap()
        .peers
        .as_ref()
        .unwrap()
        .0
        .clone();
    assert_eq!(again, restored);
    again.ban(Ban::Endpoint(endpoint(MAX_OWN_BANS + 1)));
    assert!(!again.banned.contains(&Ban::Endpoint(endpoint(1))));
    assert!(again.banned.contains(&Ban::Endpoint(endpoint(2))));
    assert_eq!(
        again.banned.last(),
        Some(&Ban::Endpoint(endpoint(MAX_OWN_BANS + 1)))
    );
}

// Saved peers that do not read cost the peers alone, and a ban row that is
// no ban costs itself alone: the torrent starts with its bans and no
// saved peers, on its own read and the boot's.
#[test]
fn a_value_that_does_not_read_costs_only_itself() {
    use crate::persistence::sql_runtime::SqlArg;
    use weaver_torrent::{Ban, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    let saved = ResumePeers {
        peers: vec!["10.0.0.1:6881".parse().unwrap()],
        banned: vec![Ban::Operator("10.0.0.9".parse().unwrap())],
        found: vec!["10.0.0.1:6881".parse().unwrap()],
    };
    assert!(db.save_torrent_peers(JobId(1), &whole(1, &saved)).unwrap());
    run_sql(
        &db,
        "UPDATE torrent_saved_peers SET peers = {} WHERE job_id = 1",
        vec![SqlArg::Bytes(vec![9, 1, 2, 3])],
    );
    run_sql(
        &db,
        "INSERT INTO torrent_bans (job_id, addr, port, operator, made) VALUES (1, {}, 0, 1, 7)",
        vec![SqlArg::Bytes(vec![1, 2, 3])],
    );
    let banned_only = ResumePeers {
        banned: saved.banned.clone(),
        ..ResumePeers::default()
    };
    assert_eq!(db.torrent_peers(JobId(1)).unwrap(), banned_only);
    let boot = db.restored_torrents(&[JobId(1)]).unwrap();
    assert_eq!(
        boot[0].counters.as_ref().unwrap().peers.as_ref().unwrap().0,
        banned_only
    );
    // What did not read is not known, so the next save writes all of it
    // and the row that is no ban goes.
    let (_, held) = db.torrent_saved_peers(JobId(1)).unwrap();
    let (next, _) = held.delta(1, &banned_only).unwrap();
    assert_eq!(next, whole(1, &banned_only));
    assert!(db.save_torrent_peers(JobId(1), &next).unwrap());
    assert_eq!(count_of(&db, "SELECT COUNT(*) FROM torrent_bans"), 1);
    assert_eq!(count_of(&db, "SELECT COUNT(*) FROM torrent_saved_peers"), 0);
}

// Deleting a torrent deletes its bans and saved peers.
#[test]
fn deleting_a_torrent_deletes_its_bans_and_peers() {
    use weaver_torrent::{Ban, ResumePeers};

    let db = Database::open_in_memory().unwrap();
    for id in [1, 2] {
        db.insert_torrent(&torrent(id, Some([id as u8; 20]), None), &[])
            .unwrap();
        let saved = ResumePeers {
            peers: vec!["10.0.0.1:6881".parse().unwrap()],
            banned: vec![Ban::Operator("10.0.0.9".parse().unwrap())],
            found: Vec::new(),
        };
        assert!(
            db.save_torrent_peers(JobId(id), &whole(id as i64, &saved))
                .unwrap()
        );
    }
    assert!(db.delete_torrent(JobId(1)).unwrap());
    assert_eq!(
        count_of(&db, "SELECT COUNT(*) FROM torrent_bans WHERE job_id = 1"),
        0
    );
    assert_eq!(
        count_of(
            &db,
            "SELECT COUNT(*) FROM torrent_saved_peers WHERE job_id = 1"
        ),
        0
    );
    assert_eq!(count_of(&db, "SELECT COUNT(*) FROM torrent_bans"), 1);
    assert_eq!(count_of(&db, "SELECT COUNT(*) FROM torrent_saved_peers"), 1);
}

#[test]
fn file_levels_and_picking_toggles_are_stored() {
    use FilePriority::*;
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    // Nothing set: every file is normal, and nothing is stored.
    assert!(db.torrent_file_priorities(JobId(1)).unwrap().is_empty());

    // The normal files at the end are left off.
    assert!(
        db.set_torrent_file_priorities(JobId(1), &[Maximum, Ignored, High, Normal, Normal])
            .unwrap()
    );
    assert_eq!(
        db.torrent_file_priorities(JobId(1)).unwrap(),
        [Maximum, Ignored, High]
    );
    // Back to all normal is back to nothing stored.
    assert!(
        db.set_torrent_file_priorities(JobId(1), &[Normal, Normal])
            .unwrap()
    );
    assert!(db.torrent_file_priorities(JobId(1)).unwrap().is_empty());
    assert!(!db.set_torrent_file_priorities(JobId(2), &[High]).unwrap());

    let record = db.get_torrent(JobId(1)).unwrap().unwrap();
    assert!(!record.sequential && !record.first_last_piece_first);
    // Each toggle is written alone, so setting one keeps the other.
    assert!(db.set_torrent_sequential(JobId(1), true).unwrap());
    assert!(
        db.set_torrent_first_last_piece_first(JobId(1), true)
            .unwrap()
    );
    let record = db.get_torrent(JobId(1)).unwrap().unwrap();
    assert!(record.sequential && record.first_last_piece_first);
    assert!(db.set_torrent_sequential(JobId(1), false).unwrap());
    let record = db.get_torrent(JobId(1)).unwrap().unwrap();
    assert!(!record.sequential && record.first_last_piece_first);
    assert!(!db.set_torrent_sequential(JobId(2), true).unwrap());
    assert!(
        !db.set_torrent_first_last_piece_first(JobId(2), true)
            .unwrap()
    );
}

// Super-seeding is the operator's to set, off for a torrent added without
// it, kept as inserted, and written alone or in a batch of settings.
#[test]
fn a_torrent_keeps_whether_it_super_seeds() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    db.insert_torrent(
        &TorrentRecord {
            super_seeding: true,
            ..torrent(2, Some([2; 20]), None)
        },
        &[],
    )
    .unwrap();
    let super_seeding = |job_id| {
        db.get_torrent(JobId(job_id))
            .unwrap()
            .unwrap()
            .super_seeding
    };
    assert!(!super_seeding(1));
    assert!(super_seeding(2));

    assert!(db.set_torrent_super_seeding(JobId(1), true).unwrap());
    assert!(super_seeding(1));
    assert!(!db.set_torrent_super_seeding(JobId(3), true).unwrap());

    db.set_torrent_settings(&TorrentSettingRows {
        super_seeding: vec![(JobId(1), false)],
        ..Default::default()
    })
    .unwrap();
    assert!(!super_seeding(1));
    assert!(super_seeding(2));
}

#[test]
fn route_pins_and_i2p_marks_commit_together() {
    use crate::persistence::sql_runtime::SqlRuntime;
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    db.insert_torrent(&torrent(2, Some([2; 20]), None), &[])
        .unwrap();
    let before = db.datastore_takes();
    db.set_torrent_route_pins(&[], &[]).unwrap();
    assert_eq!(db.datastore_takes(), before);
    db.set_torrent_route_pins(&[(JobId(1), Some(4)), (JobId(2), Some(8))], &[JobId(1)])
        .unwrap();
    let read = |id| {
        let row = db.get_torrent(JobId(id)).unwrap().unwrap();
        (row.pool_member, row.i2p)
    };
    assert_eq!(read(1), (Some(4), true));
    assert_eq!(read(2), (Some(8), false));
    let store = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            store.write_exec(),
            "CREATE TRIGGER reject_mark BEFORE UPDATE OF i2p ON torrents
             BEGIN SELECT RAISE(ABORT, 'refused'); END",
            &[],
        )
        .await?;
        Ok(())
    })
    .unwrap();
    assert!(
        db.set_torrent_route_pins(&[(JobId(2), None)], &[JobId(2)])
            .is_err()
    );
    assert_eq!(read(2), (Some(8), false));
    db.set_torrent_route_pins(&[(JobId(1), None)], &[]).unwrap();
    assert_eq!(read(1), (None, true));
}

// The I2P mark is kept as inserted and only ever set: marking a torrent
// already marked, or none, leaves every row as it was.
#[test]
fn a_torrent_keeps_whether_it_is_on_i2p() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    db.insert_torrent(
        &TorrentRecord {
            i2p: true,
            ..torrent(2, Some([2; 20]), None)
        },
        &[],
    )
    .unwrap();
    let i2p = |job_id| db.get_torrent(JobId(job_id)).unwrap().unwrap().i2p;
    assert!(!i2p(1));
    assert!(i2p(2));

    db.mark_torrents_i2p(&[]).unwrap();
    assert!(!i2p(1));
    db.mark_torrents_i2p(&[JobId(1), JobId(2), JobId(3)])
        .unwrap();
    assert!(i2p(1));
    assert!(i2p(2));
    let all = db.list_torrents().unwrap();
    assert_eq!(all.len(), 2);
    assert!(all.iter().all(|torrent| torrent.i2p));
}

// The intents of more torrents than one statement can bind are written in
// one call, each named torrent's and no other's.
#[test]
fn torrent_intents_past_the_bind_limit_are_written_together() {
    let db = Database::open_in_memory().unwrap();
    const TORRENTS: u64 = 2_000;
    for job_id in 1..=TORRENTS {
        let mut hash = [0u8; 20];
        hash[..8].copy_from_slice(&job_id.to_be_bytes());
        db.insert_torrent(&torrent(job_id, Some(hash), None), &[])
            .unwrap();
    }
    // The first half stopped by a wind-down, the rest but the last by
    // their goals, in one call.
    let wound = (1..TORRENTS / 2).map(JobId).collect::<Vec<_>>();
    let met = (TORRENTS / 2..TORRENTS).map(JobId).collect::<Vec<_>>();
    db.update_torrent_intents(&[
        (KeptIntent::WoundDown, &wound),
        (KeptIntent::Intent(TorrentIntent::Stopped), &met),
    ])
    .unwrap();
    for job_id in 1..=TORRENTS {
        let record = db.get_torrent(JobId(job_id)).unwrap().unwrap();
        let want = if job_id < TORRENTS / 2 {
            (TorrentIntent::Stopped, true)
        } else if job_id < TORRENTS {
            (TorrentIntent::Stopped, false)
        } else {
            (TorrentIntent::Resumed, false)
        };
        assert_eq!(
            (record.intent(), record.wound_down()),
            want,
            "torrent {job_id}"
        );
    }
    // A single intent written later writes the wind-down's mark away.
    db.update_torrent_intent(JobId(1), TorrentIntent::Paused)
        .unwrap();
    let first = db.get_torrent(JobId(1)).unwrap().unwrap();
    assert_eq!(
        (first.intent(), first.wound_down()),
        (TorrentIntent::Paused, false)
    );
    db.update_torrent_intents(&[(KeptIntent::Intent(TorrentIntent::Paused), &[])])
        .unwrap();
}

// How a torrent's job ends is stored as the jobs model's own status words,
// and reads back from history as the status it ended with.
#[test]
fn a_torrents_history_end_is_the_jobs_stored_status() {
    use crate::jobs::model::{JobStatus, StoredStatus};
    use crate::torrents::model::HistoryEnd;

    let failed = JobStatus::Failed {
        error: crate::jobs::job_failure::JobFailure::torrent_failed("why"),
    };
    for (status, end) in [
        (JobStatus::Complete, HistoryEnd::Complete),
        (failed.clone(), HistoryEnd::Failed),
    ] {
        assert_eq!(end.as_str(), status.persisted_status());
        assert_eq!(
            StoredStatus::read(end.as_str().into()).job_status(Some(
                crate::jobs::job_failure::JobFailure::torrent_failed("why")
            )),
            status
        );
    }
    assert_eq!(
        StoredStatus::read(HistoryEnd::Cancelled.as_str().into()).job_status(None),
        JobStatus::Failed {
            error: crate::jobs::job_failure::JobFailure::Cancelled
        }
    );
}

// Trackers enough to take several statements' worth of binds, many hosts
// named twice.
fn many_tracker_rows(count: u32) -> Vec<TrackerEntry> {
    (0..count)
        .map(|index| TrackerEntry {
            tier: index % 5,
            url: format!(
                "http://host{}.invalid:{}/announce",
                index / 3,
                1_000 + index
            ),
            named_by: if index.is_multiple_of(2) {
                NamedBy::Torrent
            } else {
                NamedBy::Operator
            },
        })
        .collect()
}

// A torrent's trackers written in a few statements read back as the rows a
// statement per tracker wrote: every one, and every host once.
#[test]
fn many_trackers_are_written_as_one_statement_each_wrote_them() {
    let trackers = many_tracker_rows(700);
    let db = Database::open_in_memory().unwrap();
    assert_eq!(
        db.insert_torrent(&torrent(3, Some([3; 20]), None), &trackers)
            .unwrap(),
        TorrentInsert::Inserted
    );
    let mut expected = trackers.clone();
    expected.sort_by(|a, b| (a.tier, &a.url).cmp(&(b.tier, &b.url)));
    let mut read = db.list_torrent_trackers(JobId(3)).unwrap();
    read.sort_by(|a, b| (a.tier, &a.url).cmp(&(b.tier, &b.url)));
    assert_eq!(read, expected);
    let mut hosts: Vec<String> = (0..700 / 3 + 1)
        .map(|host| format!("host{host}.invalid"))
        .collect();
    hosts.sort();
    assert_eq!(db.list_tracker_hosts().unwrap(), hosts);

    // A second torrent naming the same hosts adds none.
    db.set_torrent_trackers(JobId(3), &many_tracker_rows(10))
        .unwrap();
    assert_eq!(db.list_tracker_hosts().unwrap(), hosts);
    assert_eq!(db.list_torrent_trackers(JobId(3)).unwrap().len(), 10);
}

// The batched writes of queue places, categories, forced flags and removal
// marks leave each torrent as a statement per row, in turn, left it, a
// torrent named twice taking the value named last.
#[test]
fn batched_torrent_columns_end_as_a_statement_per_row_left_them() {
    const COUNT: u64 = 700;
    let seeded = || {
        let db = Database::open_in_memory().unwrap();
        for job in 1..=COUNT {
            let mut v1 = [0; 20];
            v1[..8].copy_from_slice(&job.to_be_bytes());
            db.insert_torrent(&torrent(job, Some(v1), None), &[])
                .unwrap();
        }
        db
    };
    let positions: Vec<(JobId, i64)> = (1..=COUNT)
        .map(|job| (JobId(job), (COUNT - job) as i64 * 3))
        .chain([(JobId(5), -1), (JobId(COUNT + 1), 9)])
        .collect();
    let categories: Vec<(JobId, Option<u32>)> = (1..=COUNT)
        .step_by(2)
        .map(|job| {
            (
                JobId(job),
                (!job.is_multiple_of(3)).then_some(job as u32 % 7),
            )
        })
        .chain([(JobId(1), None), (JobId(3), Some(42))])
        .collect();
    let forced: Vec<(JobId, bool)> = (1..=COUNT)
        .step_by(3)
        .map(|job| (JobId(job), job.is_multiple_of(2)))
        .chain([(JobId(4), false), (JobId(4), true)])
        .collect();
    let marks: Vec<(JobId, bool)> = (1..=COUNT)
        .step_by(4)
        .map(|job| (JobId(job), job.is_multiple_of(3)))
        .chain([(JobId(1), true), (JobId(1), false)])
        .collect();

    let batched = seeded();
    batched.set_torrent_queue_positions(&positions).unwrap();
    batched
        .set_torrent_categories_and_forced(&categories, &forced)
        .unwrap();

    let by_row = seeded();
    for &(job_id, position) in &positions {
        by_row
            .set_torrent_queue_positions(&[(job_id, position)])
            .unwrap();
    }
    for &(job_id, category) in &categories {
        by_row.set_torrent_category(job_id, category).unwrap();
    }
    for &(job_id, on) in &forced {
        by_row.set_torrent_forced(job_id, on).unwrap();
    }
    let mut listed = batched.list_torrents().unwrap();
    listed.sort_by_key(|record| record.job_id);
    let mut expected = by_row.list_torrents().unwrap();
    expected.sort_by_key(|record| record.job_id);
    assert_eq!(listed.len(), COUNT as usize);
    assert_eq!(listed, expected);
    assert_eq!(listed[4].queue_position, -1);
    assert!(listed[3].forced);

    // A torrent marked retiring no longer lists.
    batched.mark_torrents_retiring(&marks).unwrap();
    for &(job_id, delete_files) in &marks {
        by_row.mark_torrent_retiring(job_id, delete_files).unwrap();
    }
    let retiring = |db: &Database| {
        let mut rows: Vec<(JobId, bool)> = db
            .retiring_torrents()
            .unwrap()
            .into_iter()
            .map(|row| (row.job_id, row.delete_files))
            .collect();
        rows.sort();
        rows
    };
    let marked = retiring(&batched);
    assert_eq!(marked.len(), COUNT.div_ceil(4) as usize);
    assert_eq!(marked[0], (JobId(1), false));
    assert_eq!(marked, retiring(&by_row));
}

// Every stored text and byte of the torrents' tables and the tracker hosts,
// as the database holds them.
// As stored: each torrent's metainfo, each tracker row, each host.
type RawSecrets = (Vec<(i64, Vec<u8>)>, Vec<(i64, i64, String)>, Vec<String>);

fn raw_secrets(db: &Database) -> RawSecrets {
    use crate::persistence::sql_runtime::SqlRuntime;
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        let metainfo = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, metainfo FROM torrent_metainfo ORDER BY job_id",
            &[],
        )
        .await?
        .iter()
        .map(|row| Ok((row.i64("job_id")?, row.bytes("metainfo")?)))
        .collect::<Result<Vec<_>, crate::StateError>>()?;
        let urls = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT job_id, tier, url FROM torrent_trackers ORDER BY job_id, tier",
            &[],
        )
        .await?
        .iter()
        .map(|row| Ok((row.i64("job_id")?, row.i64("tier")?, row.text("url")?)))
        .collect::<Result<Vec<_>, crate::StateError>>()?;
        let hosts = SqlRuntime::fetch_all(
            datastore.read_exec(),
            "SELECT host FROM tracker_hosts ORDER BY host",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.text("host"))
        .collect::<Result<Vec<_>, _>>()?;
        Ok((metainfo, urls, hosts))
    })
    .unwrap()
}

const PASSKEY: &str = "f00dfacecafe";

// A torrent's metainfo, announcing to a private tracker with a passkey.
fn passkeyed(job_id: u64) -> (Vec<u8>, String) {
    let url = format!("https://tracker{job_id}.invalid/{PASSKEY}/announce");
    (
        format!("d8:announce{}:{url}4:infod4:name1:xee", url.len()).into_bytes(),
        url,
    )
}

fn holds_passkey(bytes: &[u8]) -> bool {
    bytes
        .windows(PASSKEY.len())
        .any(|at| at == PASSKEY.as_bytes())
}

// A torrent's passkey is in none of the bytes stored for it: its metainfo
// and its tracker URLs are sealed, and the host list keeps the host alone.
// Each reads back as it was written.
#[test]
fn no_stored_byte_holds_a_trackers_passkey() {
    let db = Database::open_in_memory().unwrap();
    let (metainfo, url) = passkeyed(1);
    let mut record = torrent(1, Some([1; 20]), None);
    record.metainfo = Some(metainfo.clone().into());
    let trackers = [TrackerEntry {
        tier: 0,
        url: url.clone(),
        named_by: NamedBy::Torrent,
    }];
    db.insert_torrent(&record, &trackers).unwrap();
    // A magnet's metainfo and an edit write them again.
    db.insert_torrent(&torrent(2, Some([2; 20]), None), &[])
        .unwrap();
    let (second, second_url) = passkeyed(2);
    let second_trackers = [TrackerEntry {
        tier: 0,
        url: second_url.clone(),
        named_by: NamedBy::Torrent,
    }];
    assert_eq!(
        db.set_torrent_metainfo(
            JobId(2),
            Some([2; 20]),
            None,
            "torrent 2",
            &second,
            true,
            Some("/data/t2"),
            None,
            &second_trackers,
            &[],
            None,
            &[],
            &Default::default(),
        )
        .unwrap(),
        crate::torrents::file_paths::PathsWritten::Written
    );
    let edited = [TrackerEntry {
        tier: 1,
        url: format!("{url}?again"),
        named_by: NamedBy::Operator,
    }];
    assert!(db.set_torrent_trackers(JobId(1), &edited).unwrap());

    let (metainfos, urls, hosts) = raw_secrets(&db);
    assert_eq!(metainfos.len(), 2);
    assert_eq!(urls.len(), 2);
    for (_, stored) in &metainfos {
        assert!(!holds_passkey(stored));
        assert!(crate::torrents::sealed::is_sealed(stored));
    }
    for (_, _, stored) in &urls {
        assert!(!holds_passkey(stored.as_bytes()));
    }
    assert_eq!(hosts, ["tracker1.invalid", "tracker2.invalid"]);

    assert_eq!(
        db.get_torrent(JobId(1))
            .unwrap()
            .unwrap()
            .metainfo
            .as_deref(),
        Some(metainfo.as_slice())
    );
    assert_eq!(
        db.get_torrent(JobId(2))
            .unwrap()
            .unwrap()
            .metainfo
            .as_deref(),
        Some(second.as_slice())
    );
    assert_eq!(db.list_torrent_trackers(JobId(1)).unwrap(), edited);
    assert_eq!(db.list_torrent_trackers(JobId(2)).unwrap(), second_trackers);
}

// Rows stored before sealing, as an upgrade finds them, written in the
// clear past the sealing.
fn unseal(db: &Database, rows: &[(i64, Vec<u8>, String)]) {
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let datastore = db.datastore();
    let rows = rows.to_vec();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            let rows = rows.clone();
            Box::pin(async move {
                for (job_id, metainfo, url) in rows {
                    tx.execute(
                        "UPDATE torrent_metainfo SET metainfo = {} WHERE job_id = {}",
                        &[SqlArg::Bytes(metainfo), SqlArg::I64(job_id)],
                    )
                    .await?;
                    tx.execute(
                        "UPDATE torrent_trackers SET url = {}, url_key = NULL WHERE job_id = {}",
                        &[SqlArg::Text(url), SqlArg::I64(job_id)],
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await
    })
    .unwrap();
}

// A start seals what an older one stored in the clear, a page of torrents
// at a time, each page in one transaction. A pass cut short leaves pages
// sealed and pages not: the next start seals the rest and passes by the
// sealed ones, and a start with nothing to seal changes nothing.
#[test]
fn a_sealing_pass_cut_short_completes_at_the_next_start() {
    const TORRENTS: u64 = 150;
    let db = Database::open_in_memory().unwrap();
    let mut written = Vec::new();
    for job_id in 1..=TORRENTS {
        let (metainfo, url) = passkeyed(job_id);
        let mut record = torrent(job_id, Some([job_id as u8; 20]), None);
        record.infohash_v1.as_mut().unwrap()[1] = (job_id >> 8) as u8;
        record.metainfo = Some(metainfo.clone().into());
        let trackers = [TrackerEntry {
            tier: 0,
            url: url.clone(),
            named_by: NamedBy::Torrent,
        }];
        db.insert_torrent(&record, &trackers).unwrap();
        written.push((job_id as i64, metainfo, url));
    }
    // The first page was sealed before the cut; the rest is in the clear.
    unseal(&db, &written[64..]);
    // One metainfo is sealed as text, the form before the binary one, and
    // one torrent lists its tracker twice in a tier, once sealed, as the
    // key over the ciphertext let it.
    {
        use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
        use base64::Engine as _;
        let key = db.encryption_key().cloned().unwrap();
        let text = crate::persistence::encryption::seal_value(
            &key,
            &base64::engine::general_purpose::STANDARD.encode(&written[148].1),
        )
        .unwrap();
        let twice = crate::persistence::encryption::seal_value(&key, &written[149].2).unwrap();
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE torrent_metainfo SET metainfo = {} WHERE job_id = 149",
                &[SqlArg::Bytes(text.into_bytes())],
            )
            .await?;
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO torrent_trackers (job_id, tier, url, named_by) \
                 VALUES (150, 0, {}, 'torrent')",
                &[SqlArg::Text(twice)],
            )
            .await
        })
        .unwrap();
    }
    let (_, before, _) = raw_secrets(&db);
    assert_eq!(before.len(), TORRENTS as usize + 1);
    assert!(
        before[..64]
            .iter()
            .all(|(.., url)| crate::persistence::encryption::is_encrypted(url))
    );
    assert!(
        before[64..]
            .iter()
            .filter(|(.., url)| !crate::persistence::encryption::is_encrypted(url))
            .all(|(.., url)| holds_passkey(url.as_bytes()))
    );

    db.seal_stored_secrets().unwrap();
    let sealed = raw_secrets(&db);
    assert_eq!(sealed.0.len(), TORRENTS as usize);
    // The tracker listed twice is listed once.
    assert_eq!(sealed.1.len(), TORRENTS as usize);
    assert!(sealed.0.iter().all(|(_, stored)| !holds_passkey(stored)));
    // Each metainfo is sealed as bytes, the one sealed as text with them.
    assert!(
        sealed
            .0
            .iter()
            .all(|(_, stored)| stored.starts_with(b"enc:b1:"))
    );
    assert!(
        sealed
            .1
            .iter()
            .all(|(.., url)| !holds_passkey(url.as_bytes()))
    );
    // The first page's values are the ones sealed before the cut.
    assert_eq!(sealed.1[..64], before[..64]);
    for (job_id, metainfo, url) in &written {
        let job_id = JobId(*job_id as u64);
        assert_eq!(
            db.get_torrent(job_id).unwrap().unwrap().metainfo.as_deref(),
            Some(metainfo.as_slice())
        );
        assert_eq!(db.list_torrent_trackers(job_id).unwrap()[0].url, *url);
    }

    db.seal_stored_secrets().unwrap();
    assert_eq!(raw_secrets(&db), sealed);

    // The pass is one pass: a start after it reads no torrent to look for
    // work, so a row written in the clear past it stays as it is.
    unseal(&db, &written[..1]);
    let clear = raw_secrets(&db);
    db.seal_stored_secrets().unwrap();
    assert_eq!(raw_secrets(&db), clear);
    assert!(holds_passkey(&clear.0[0].1));
}

// The history of a torrent removed long ago has no row among the torrents:
// the pass reads the history itself, a page at a time, and takes an RSS
// item's link and id out of every torrent's row. A usenet job's row keeps
// them, sealed.
#[test]
fn the_history_of_a_removed_torrent_loses_its_rss_link() {
    const REMOVED: u64 = 150;
    let db = Database::open_in_memory().unwrap();
    let kept = |job_id: u64| {
        [
            ("rss.feed_name", "feed".to_owned()),
            ("rss.item_id", format!("guid-{job_id}")),
            (
                "rss.item_url",
                format!("https://tracker.example/dl/{job_id}?passkey=0123abcd"),
            ),
            ("label", "kept".to_owned()),
        ]
        .map(|(key, value)| (key.to_owned(), value))
        .to_vec()
    };
    let row = |job_id: u64, protocol, metadata: Vec<(String, String)>| crate::JobHistoryRow {
        output_share: None,
        failure: None,
        job_id,
        job_hash: None,
        name: format!("job {job_id}"),
        status: crate::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 1,
        downloaded_bytes: 1,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: metadata.into(),
        server_attribution: None,
        protocol,
        archived_at: None,
    };
    // More than two pages of removed torrents, none with a torrent row.
    for job_id in 1..=REMOVED {
        db.insert_job_history(&row(job_id, crate::jobs::Protocol::Torrent, kept(job_id)))
            .unwrap();
    }
    let usenet = REMOVED + 1;
    db.insert_job_history(&row(usenet, crate::jobs::Protocol::Nzb, kept(usenet)))
        .unwrap();
    let plain = REMOVED + 2;
    let none = vec![("label".to_owned(), "kept".to_owned())];
    db.insert_job_history(&row(plain, crate::jobs::Protocol::Torrent, none.clone()))
        .unwrap();

    db.seal_stored_secrets().unwrap();
    let after: std::collections::HashMap<u64, Vec<(String, String)>> =
        job_metadata(&db, "job_history").into_iter().collect();
    let stored = |job_id: u64| after[&job_id].clone();
    let stripped = [("rss.feed_name", "feed"), ("label", "kept")]
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .to_vec();
    for job_id in 1..=REMOVED {
        assert_eq!(stored(job_id), stripped, "{job_id}");
    }
    let usenet_pairs = stored(usenet);
    let kept_pairs = kept(usenet);
    assert_eq!(usenet_pairs.len(), kept_pairs.len());
    for ((key, value), (kept_key, kept_value)) in usenet_pairs.iter().zip(&kept_pairs) {
        assert_eq!(key, kept_key);
        if key.starts_with("rss.item_") && key != "rss.item_title" {
            assert!(crate::persistence::encryption::is_encrypted(value), "{key}");
        } else {
            assert_eq!(value, kept_value);
        }
    }
    assert_eq!(stored(plain), none);
}

// The stored metadata of every usenet job, queued or in history: what is
// kept under `key`, in order.
fn job_metadata(db: &Database, table: &'static str) -> Vec<(u64, Vec<(String, String)>)> {
    use crate::persistence::sql_runtime::SqlRuntime;
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        if table == "active_jobs" {
            let ids = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT job_id FROM active_jobs ORDER BY job_id",
                &[],
            )
            .await?
            .iter()
            .map(|row| row.i64("job_id"))
            .collect::<Result<Vec<_>, _>>()?;
            let mut lists = weaver_server_jobs::jobs::attribute_store::load_lists(
                weaver_server_db::persistence::attribute_rows::AttributeReader::Store(&datastore),
                &ids,
            )
            .await?;
            return Ok(ids
                .into_iter()
                .map(|id| (id as u64, lists.remove(&id).unwrap_or_default()))
                .collect());
        }
        let ids = SqlRuntime::fetch_all(
            datastore.read_exec(),
            &format!("SELECT job_id FROM {table} ORDER BY job_id"),
            &[],
        )
        .await?
        .iter()
        .map(|row| row.i64("job_id"))
        .collect::<Result<Vec<_>, _>>()?;
        let mut lists = weaver_server_db::persistence::attribute_rows::JOB_HISTORY_ATTRIBUTES
            .load(
                weaver_server_db::persistence::attribute_rows::AttributeReader::Store(&datastore),
                &ids,
            )
            .await?;
        Ok(ids
            .into_iter()
            .map(|id| {
                let rows = lists.remove(&id).unwrap_or_default();
                (
                    id as u64,
                    weaver_server_db::persistence::attribute_rows::list_of(rows),
                )
            })
            .collect())
    })
    .unwrap()
}

// A usenet RSS job stored before links were sealed: its item's link and id
// are sealed by the one pass, queued and in history, a page at a time, and
// every other pair stays as it was. No history filter finds them.
// An admin reads them back; any other caller, and a start under another
// key, reads none, and they never make a start need the key.
#[test]
fn a_usenet_jobs_rss_link_is_sealed_by_the_pass_and_opens_for_an_admin_only() {
    use crate::persistence::encryption::{EncryptionKey, is_encrypted};
    use crate::persistence::sql_runtime::SqlRuntime;
    use weaver_server_auth::auth::CallerScope;

    const JOBS: u64 = 70;
    const PASSKEY: &str = "0123abcd";
    let mut db = Database::open_in_memory().unwrap();
    let pairs = |job_id: u64| {
        [
            ("rss.feed_name", "feed".to_owned()),
            (
                "rss.item_id",
                format!("https://tracker.example/dl/{job_id}?passkey={PASSKEY}"),
            ),
            ("rss.item_title", format!("Item {job_id}")),
            (
                "rss.item_url",
                format!("https://tracker.example/dl/{job_id}?passkey={PASSKEY}"),
            ),
            ("label", "kept".to_owned()),
        ]
        .map(|(key, value)| (key.to_owned(), value))
        .to_vec()
    };
    let active = |job_id: u64, metadata: Vec<(String, String)>| crate::ActiveJob {
        job_id: JobId(job_id),
        nzb_hash: [0xBC; 32],
        nzb_path: std::path::PathBuf::from(format!("/invented/job-{job_id}.nzb")),
        nzb_zstd: Vec::new(),
        output_dir: Location::local(std::path::PathBuf::from(format!("/invented/job-{job_id}"))),
        created_at: 1_700_000_000,
        category: None,
        metadata,
        status: crate::jobs::model::ActiveStatus::Queued,
        download_state: crate::jobs::model::DownloadState::Queued,
        post_state: crate::jobs::model::PostState::Idle,
        run_state: crate::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: None,
        supplied_password_candidates: Vec::new(),
    };
    for job_id in 1..=JOBS {
        db.create_active_job(&active(job_id, pairs(job_id)))
            .unwrap();
    }
    let unlinked = vec![("label".to_owned(), "kept".to_owned())];
    db.create_active_job(&active(JOBS + 1, unlinked.clone()))
        .unwrap();
    let history = |job_id: u64| crate::JobHistoryRow {
        output_share: None,
        failure: None,
        job_id,
        job_hash: None,
        name: format!("job {job_id}"),
        status: crate::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 1,
        downloaded_bytes: 1,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: pairs(job_id).into(),
        server_attribution: None,
        protocol: crate::jobs::Protocol::Nzb,
        archived_at: None,
    };
    let done = 1000..1000 + JOBS;
    for job_id in done.clone() {
        db.insert_job_history(&history(job_id)).unwrap();
    }

    db.seal_stored_secrets().unwrap();

    // Sealed in place, every other pair as it was, in its order.
    for (table, rows) in [
        ("active_jobs", job_metadata(&db, "active_jobs")),
        ("job_history", job_metadata(&db, "job_history")),
    ] {
        assert_eq!(
            rows.len() as u64,
            if table == "active_jobs" {
                JOBS + 1
            } else {
                JOBS
            }
        );
        for (job_id, stored) in rows {
            if job_id == JOBS + 1 {
                assert_eq!(stored, unlinked);
                continue;
            }
            let plain = pairs(job_id);
            assert_eq!(stored.len(), plain.len(), "{table} {job_id}");
            for ((key, value), (_, was)) in stored.iter().zip(&plain) {
                if key == "rss.item_id" || key == "rss.item_url" {
                    assert!(
                        is_encrypted(value) && !value.contains(PASSKEY),
                        "{table} {job_id}"
                    );
                } else {
                    assert_eq!(value, was, "{table} {job_id} {key}");
                }
            }
            let link = crate::history::attributes::rss_link_pairs(&stored);
            let opened = [&plain[1], &plain[3]].map(Clone::clone).to_vec();
            assert_eq!(db.rss_link_attributes(&link, CallerScope::Admin), opened);
            assert_eq!(db.rss_link_attributes(&link, CallerScope::Local), opened);
            for scope in [
                CallerScope::Read,
                CallerScope::Control,
                CallerScope::ScriptRun,
            ] {
                assert!(db.rss_link_attributes(&link, scope).is_empty(), "{scope:?}");
            }
            // Never a public attribute.
            assert_eq!(
                crate::history::public_history_attributes(&stored)
                    .iter()
                    .map(|(key, _)| key.as_str())
                    .collect::<Vec<_>>(),
                ["rss.feed_name", "rss.item_title", "label"]
            );
        }
    }
    let datastore = db.datastore();
    let listed = db
        .run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT COUNT(*) AS n FROM job_history_attributes \
                  WHERE public = 1 AND key IN ('rss.item_id', 'rss.item_url')",
                &[],
            )
            .await?[0]
                .i64("n")
        })
        .unwrap();
    assert_eq!(listed, 0);

    // A link needs no key at start, and under another key reads as none.
    assert!(!db.has_encrypted_credentials().unwrap());
    let lost = EncryptionKey::generate();
    db.validate_encrypted_credentials(&lost).unwrap();
    let link = crate::history::attributes::rss_link_pairs(&job_metadata(&db, "active_jobs")[0].1);
    db.set_encryption_key(lost);
    assert!(db.rss_link_attributes(&link, CallerScope::Admin).is_empty());
}

// A tracker's URL is sealed, and its ciphertext differs each time it is
// written: what keeps one URL from a tier twice is its keyed digest.
#[test]
fn a_tracker_listed_twice_in_a_tier_is_stored_once() {
    let db = Database::open_in_memory().unwrap();
    let (metainfo, url) = passkeyed(1);
    let mut record = torrent(1, Some([1; 20]), None);
    record.metainfo = Some(metainfo.into());
    let entry = |tier: u32, url: &str| TrackerEntry {
        tier,
        url: url.to_owned(),
        named_by: NamedBy::Torrent,
    };
    // Twice in one tier, and once in another, which is another row.
    let listed = [entry(0, &url), entry(0, &url), entry(1, &url)];
    db.insert_torrent(&record, &listed).unwrap();
    assert_eq!(raw_secrets(&db).1.len(), 2);
    assert_eq!(
        db.list_torrent_trackers(JobId(1)).unwrap(),
        [entry(0, &url), entry(1, &url)]
    );
    let other = format!("{url}&other");
    assert!(
        db.set_torrent_trackers(
            JobId(1),
            &[entry(0, &other), entry(0, &url), entry(0, &other)]
        )
        .unwrap()
    );
    assert_eq!(raw_secrets(&db).1.len(), 2);
    let mut kept = db.list_torrent_trackers(JobId(1)).unwrap();
    kept.sort_by(|a, b| a.url.cmp(&b.url));
    assert_eq!(kept, [entry(0, &url), entry(0, &other)]);
}

// A start that finds no key must know that sealed torrent and RSS secrets
// need the one they were sealed with, or it would make a new key over them;
// and a start with the wrong key is refused by one stored value of a sealed
// column, not found torrent by torrent.
#[test]
fn sealed_secrets_are_counted_and_proved_against_the_key_at_start() {
    let db = Database::open_in_memory().unwrap();
    let credentials = db.has_encrypted_credentials().unwrap();
    db.seal_stored_secrets().unwrap();
    // Marked, with nothing sealed: no more than before.
    assert_eq!(db.has_encrypted_credentials().unwrap(), credentials);
    let key = db.encryption_key().cloned().unwrap();
    db.validate_encrypted_credentials(&key).unwrap();

    let (metainfo, url) = passkeyed(1);
    let mut record = torrent(1, Some([1; 20]), None);
    record.metainfo = Some(metainfo.into());
    let trackers = [TrackerEntry {
        tier: 0,
        url,
        named_by: NamedBy::Torrent,
    }];
    db.insert_torrent(&record, &trackers).unwrap();
    assert!(db.has_encrypted_credentials().unwrap());
    db.validate_encrypted_credentials(&key).unwrap();
    let other = crate::persistence::encryption::EncryptionKey::generate();
    let refused = db.validate_encrypted_credentials(&other).unwrap_err();
    assert!(
        refused.to_string().contains("torrent metainfo"),
        "{refused}"
    );
}

// A key held in memory only is gone at the next start, and all it sealed
// with it: no torrent is stored under one, with why, and the sealing pass
// neither seals nor marks itself run.
#[test]
fn nothing_is_sealed_under_a_key_held_in_memory_only() {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate().ephemeral());
    let (metainfo, url) = passkeyed(1);
    let mut record = torrent(1, Some([1; 20]), None);
    record.metainfo = Some(metainfo.into());
    let trackers = [TrackerEntry {
        tier: 0,
        url,
        named_by: NamedBy::Torrent,
    }];
    let refused = db.insert_torrent(&record, &trackers).unwrap_err();
    assert!(
        refused.to_string().contains("held in memory only"),
        "{refused}"
    );
    assert!(db.get_torrent(JobId(1)).unwrap().is_none());
    db.seal_stored_secrets().unwrap();
    assert_eq!(
        db.get_setting(crate::torrents::sealed::SEALED_MARK)
            .unwrap(),
        None
    );
}

// Setting what 2,000 torrents hold in one pass: each torrent's paths in
// place of the ones it had, a path named twice held once, a torrent named
// twice holding its last entry, an untouched torrent keeping its own, and
// every named torrent marked set.
#[test]
fn setting_what_many_torrents_hold_replaces_each_torrents_paths() {
    use crate::persistence::sql_runtime::SqlRuntime;

    fn seeded() -> Database {
        let db = Database::open_in_memory().unwrap();
        for n in 1..=2_001u64 {
            let mut v1 = [0u8; 20];
            v1[..8].copy_from_slice(&n.to_be_bytes());
            db.insert_torrent(&torrent(n, Some(v1), None), &[]).unwrap();
            db.add_torrent_held(JobId(n), &[format!("/old/{n}/a"), format!("/old/{n}/b")])
                .unwrap();
        }
        db
    }

    type HeldRows = Vec<(i64, String)>;
    type HeldFlags = Vec<(i64, bool)>;

    fn state(db: &Database) -> (HeldRows, HeldFlags) {
        let datastore = db.datastore();
        db.run_sql_blocking_read(async move {
            let held = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT job_id, path FROM torrent_held_paths ORDER BY job_id, path",
                &[],
            )
            .await?
            .iter()
            .map(|row| Ok((row.i64("job_id")?, row.text("path")?)))
            .collect::<Result<Vec<_>, crate::StateError>>()?;
            let flags = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT job_id, held_set FROM torrents ORDER BY job_id",
                &[],
            )
            .await?
            .iter()
            .map(|row| Ok((row.i64("job_id")?, row.bool("held_set")?)))
            .collect::<Result<Vec<_>, crate::StateError>>()?;
            Ok((held, flags))
        })
        .unwrap()
    }

    // Torrent 2,001 is left alone; 7 is named twice; every third holds
    // nothing; the rest hold a duplicated path and a new one.
    let mut torrents: Vec<(JobId, Vec<String>)> = (1..=2_000u64)
        .map(|n| {
            let held = if n.is_multiple_of(3) {
                Vec::new()
            } else {
                vec![
                    format!("/new/{n}/z"),
                    format!("/new/{n}/a"),
                    format!("/new/{n}/a"),
                ]
            };
            (JobId(n), held)
        })
        .collect();
    torrents.push((JobId(7), vec!["/last/7".to_string()]));

    let db = seeded();
    db.set_torrents_held(&torrents).unwrap();
    let (held, flags) = state(&db);
    let mut expected: HeldRows = Vec::new();
    for n in 1..=2_000i64 {
        if n == 7 {
            expected.push((7, "/last/7".to_string()));
        } else if n % 3 != 0 {
            expected.push((n, format!("/new/{n}/a")));
            expected.push((n, format!("/new/{n}/z")));
        }
    }
    expected.push((2_001, "/old/2001/a".to_string()));
    expected.push((2_001, "/old/2001/b".to_string()));
    assert_eq!(held, expected);
    let expected_flags: HeldFlags = (1..=2_001i64).map(|n| (n, n <= 2_000)).collect();
    assert_eq!(flags, expected_flags);
}

// A start's archive of many retiring torrents at once leaves the history,
// its files, attributes and duplicate identities, and the torrents' rows,
// as writing each torrent on its own did, past the bind limit of one
// statement.
#[test]
fn archiving_many_retiring_torrents_at_once_ends_as_one_at_a_time_did() {
    use crate::history::record::JobHistoryRow;
    use crate::jobs::model::CopiedHistoryStatus;
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
    use crate::torrents::persistence::{HistoryFile, RetiringHistory, write_history_files_tx};
    use weaver_server_torrent_store::torrents::persistence::delete_torrent_tx;

    const COUNT: u64 = 1_600;
    fn seeded(stored: &[JobHistoryRow]) -> Database {
        let db = Database::open_in_memory().unwrap();
        for n in 1..=COUNT + 1 {
            let mut v1 = [0u8; 20];
            v1[..8].copy_from_slice(&n.to_be_bytes());
            db.insert_torrent(&torrent(n, Some(v1), None), &[]).unwrap();
        }
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
                Box::pin(async move {
                    tx.execute(
                        "INSERT INTO semantic_duplicate_groups (group_id, normalized_key, created_at, updated_at) \
                         VALUES (1, 'key', 0, 0)",
                        &[],
                    )
                    .await?;
                    for n in 1..=COUNT as i64 + 1 {
                        tx.execute(
                            "INSERT INTO duplicate_job_snapshots \
                             (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at, reservation_expires_at) \
                             VALUES ({}, 'active', 'name', 'admit', 'test', 0, 0, 5)",
                            &[SqlArg::I64(n)],
                        )
                        .await?;
                        tx.execute(
                            "INSERT INTO semantic_duplicate_candidates \
                             (job_id, group_id, score, candidate_state, promotion_claimed_at, created_at, updated_at) \
                             VALUES ({}, 1, 1, {}, 3, 0, 0)",
                            &[
                                SqlArg::I64(n),
                                SqlArg::Text(if n % 5 == 0 { "nonblocking" } else { "active" }.into()),
                            ],
                        )
                        .await?;
                        tx.execute(
                            "INSERT INTO job_history_files (job_id, path, whole) VALUES ({}, {}, {})",
                            &[SqlArg::I64(n), SqlArg::Text(format!("/old/{n}")), SqlArg::Bool(false)],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
        .unwrap();
        // The history rows the jobs already have, as a database holds them.
        for row in stored {
            db.insert_stored_job_history(row, "queued").unwrap();
        }
        db
    }

    // "queued" is a word no writer uses: the history row a job already has
    // stores it, and the row written for its retiring torrent keeps it.
    let statuses = ["complete", "failed", "cancelled", "partial", "queued"];
    let rows: Vec<RetiringHistory> = (1..=COUNT)
        .map(|n| {
            let status =
                CopiedHistoryStatus::of_stored(statuses[n as usize % statuses.len()].to_owned());
            let entry = JobHistoryRow {
                output_share: None,
                failure: None,
                job_id: n,
                job_hash: Some(n.to_be_bytes().to_vec()),
                name: format!("torrent {n}"),
                status: status.recorded(),
                failure_cause: None,
                error_message: n
                    .is_multiple_of(3)
                    .then(|| "no space left on device".to_owned()),
                total_bytes: n * 10,
                downloaded_bytes: n * 7,
                optional_recovery_bytes: 0,
                optional_recovery_downloaded_bytes: 0,
                failed_bytes: n % 4,
                health: 1000 - (n % 900) as u32,
                category: n.is_multiple_of(2).then(|| "tv".to_owned()),
                output_dir: Some(format!("/done/{n}")),
                nzb_path: None,
                created_at: n as i64,
                completed_at: 1_000 + n as i64,
                metadata: [
                    ("show".to_owned(), format!("s{n}")),
                    ("show".to_owned(), format!("s{n}")),
                    ("season".to_owned(), format!("{}", n % 9)),
                ]
                .into(),
                server_attribution: None,
                protocol: crate::jobs::model::Protocol::Torrent,
                archived_at: n.is_multiple_of(7).then_some(9),
            };
            let files = vec![
                HistoryFile {
                    path: format!("/done/{n}/b"),
                    whole: false,
                },
                HistoryFile {
                    path: format!("/done/{n}/a"),
                    whole: false,
                },
                HistoryFile {
                    path: format!("/done/{n}/a"),
                    whole: true,
                },
            ];
            (JobId(n), entry, status, files)
        })
        .collect();
    let stored: Vec<JobHistoryRow> = rows
        .iter()
        .filter(|(_, _, status, _)| matches!(status, CopiedHistoryStatus::Kept(_)))
        .map(|(_, entry, ..)| JobHistoryRow {
            completed_at: 1,
            metadata: Vec::new().into(),
            ..entry.clone()
        })
        .collect();
    assert_eq!(stored.len(), (COUNT / 5) as usize);

    // As each torrent was written before: its own statements, in turn.
    let one_at_a_time = seeded(&stored);
    let datastore = one_at_a_time.datastore();
    let each = rows.clone();
    one_at_a_time
        .run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
                let each = each.clone();
                Box::pin(async move {
                    for (job_id, entry, status, files) in &each {
                        crate::history::persistence::insert_copied_job_history_tx(
                            tx, entry, status,
                        )
                        .await?;
                        write_history_files_tx(tx, job_id.0 as i64, files).await?;
                        delete_torrent_tx(tx, job_id.0 as i64).await?;
                    }
                    Ok(())
                })
            })
            .await
        })
        .unwrap();
    let at_once = seeded(&stored);
    let archived = at_once.archive_retiring_torrents(rows);
    assert_eq!(archived.written.len(), COUNT as usize);

    let dump = |db: &Database| -> Vec<String> {
        let datastore = db.datastore();
        db.run_sql_blocking_read(async move {
            let mut out = Vec::new();
            for (sql, columns) in [
                (
                    "SELECT job_id, name, status, error_message, total_bytes, health, category, \
                     completed_at, release_name, search_key, archived_at \
                     FROM job_history ORDER BY job_id",
                    &["job_id", "name", "status", "error_message", "total_bytes", "health", "category", "completed_at", "release_name", "search_key", "archived_at"][..],
                ),
                ("SELECT job_id, position, key, value, public, completed_at FROM job_history_attributes ORDER BY job_id, position", &["job_id", "position", "key", "value", "public", "completed_at"][..]),
                ("SELECT job_id, path, whole FROM job_history_files ORDER BY job_id, path", &["job_id", "path", "whole"][..]),
                ("SELECT job_id, lifecycle, updated_at, reservation_expires_at FROM duplicate_job_snapshots ORDER BY job_id", &["job_id", "lifecycle", "updated_at", "reservation_expires_at"][..]),
                ("SELECT job_id, candidate_state, terminal_cause, promotion_state, promotion_claimed_at, updated_at FROM semantic_duplicate_candidates ORDER BY job_id", &["job_id", "candidate_state", "terminal_cause", "promotion_state", "promotion_claimed_at", "updated_at"][..]),
                ("SELECT job_id FROM torrents ORDER BY job_id", &["job_id"][..]),
            ] {
                for row in SqlRuntime::fetch_all(datastore.read_exec(), sql, &[]).await? {
                    let mut line = String::new();
                    for column in columns {
                        let value = match row.opt_i64(column) {
                            Ok(value) => format!("{value:?}"),
                            Err(_) => format!("{:?}", row.opt_text(column)?),
                        };
                        line.push_str(&value);
                        line.push('|');
                    }
                    out.push(line);
                }
            }
            Ok(out)
        })
        .unwrap()
    };
    let (new, old) = (dump(&at_once), dump(&one_at_a_time));
    assert_eq!(new.len(), old.len());
    for (new, old) in new.iter().zip(&old) {
        assert_eq!(new, old);
    }
    // Only torrent COUNT + 1 is left; attributes, files and the duplicate
    // moves were written.
    assert!(
        new.iter()
            .any(|line| line == &format!("Some({})|", COUNT + 1))
    );
    assert!(!new.iter().any(|line| line == "Some(1)|"));
    assert!(
        new.iter()
            .any(|line| line.contains(r#"Some("show")|Some("s12")"#))
    );
    assert!(
        new.iter()
            .any(|line| line == r#"Some(12)|Some("/done/12/a")|Some(1)|"#)
    );
    assert!(!new.iter().any(|line| line.contains("/old/12")));
    assert!(
        new.iter()
            .any(|line| line.starts_with(r#"Some(1)|Some("nonblocking")|"#))
    );
    // Job 5 ended complete: its identity succeeded.
    assert!(
        new.iter()
            .any(|line| line.starts_with(r#"Some(5)|Some("succeeded")|Some(1005)|None|"#))
    );
    // A torrent whose job's row stored "queued" retired: its row keeps the
    // word, its torrent is gone, and its duplicate identity is as it was.
    assert!(
        new.iter()
            .any(|line| line.starts_with(r#"Some(4)|Some("torrent 4")|Some("queued")|"#))
    );
    assert!(!new.iter().any(|line| line == "Some(4)|"));
    assert!(
        new.iter()
            .any(|line| line == r#"Some(4)|Some("active")|Some(0)|Some(5)|"#)
    );
}

// A torrent a removal left retiring whose job's history row stores a word
// none of the four retires at a start, its row written back with the word,
// and its duplicate identity left as it was.
#[test]
fn a_retiring_torrent_whose_history_row_stores_an_odd_word_retires() {
    use crate::history::record::JobHistoryRow;
    use crate::jobs::model::CopiedHistoryStatus;
    use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};

    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(7, Some([7; 20]), None), &[])
        .unwrap();
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "INSERT INTO duplicate_job_snapshots \
             (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at) \
             VALUES ({}, 'active', 'name', 'admit', 'test', 0, 0)",
            &[SqlArg::I64(7)],
        )
        .await?;
        Ok(())
    })
    .unwrap();
    db.insert_stored_job_history(
        &JobHistoryRow {
            output_share: None,
            failure: None,
            job_id: 7,
            job_hash: None,
            name: "torrent 7".to_owned(),
            status: crate::jobs::model::HistoryStatus::Failed,
            failure_cause: None,
            error_message: None,
            total_bytes: 10,
            downloaded_bytes: 5,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: None,
            nzb_path: None,
            created_at: 1,
            completed_at: 2,
            metadata: Vec::new().into(),
            server_attribution: None,
            protocol: crate::jobs::Protocol::Torrent,
            archived_at: None,
        },
        "queued",
    )
    .unwrap();
    db.mark_torrent_retiring(JobId(7), false).unwrap();

    let work = tempfile::tempdir().unwrap();
    let rows = crate::torrents::service::finish_retiring(
        &db,
        crate::torrents::protected::Roots {
            complete: &weaver_server_disk::store::Location::local(work.path()),
            work: &weaver_server_disk::store::Location::local(work.path()),
        },
    )
    .unwrap();
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0].2, CopiedHistoryStatus::Kept(_)));
    let archived = db.archive_retiring_torrents(rows);
    assert_eq!(archived.written, [JobId(7)]);
    assert!(db.retiring_torrents().unwrap().is_empty());
    assert_eq!(db.get_torrent(JobId(7)).unwrap(), None);
    let datastore = db.datastore();
    let (status, lifecycle) = db
        .run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT h.status, s.lifecycle FROM job_history h \
                 JOIN duplicate_job_snapshots s ON s.job_id = h.job_id WHERE h.job_id = 7",
                &[],
            )
            .await?
            .expect("the row");
            Ok((row.text("status")?, row.text("lifecycle")?))
        })
        .unwrap();
    assert_eq!((status.as_str(), lifecycle.as_str()), ("queued", "active"));
}

// A magnet's metainfo that comes with no folder for its files is refused by
// its cause, and nothing of it is written.
#[test]
fn metainfo_with_no_folder_for_its_files_is_refused() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(5, Some([5; 20]), None), &[])
        .unwrap();
    let refused = db.set_torrent_metainfo(
        JobId(5),
        Some([5; 20]),
        None,
        "torrent 5",
        b"d4:infodee",
        false,
        None,
        None,
        &[],
        &[],
        None,
        &[],
        &Default::default(),
    );
    assert!(matches!(
        refused,
        Err(crate::StateError::Torrent(
            crate::TorrentStoreFault::NoFolder
        ))
    ));
    assert_eq!(db.get_torrent(JobId(5)).unwrap().unwrap().metainfo, None);
}

// Where a torrent's save folder leads is on its row from each write that says
// where its files are, by the folder it is written with: links followed, none
// for one not there.
#[cfg(unix)]
#[test]
fn a_row_records_where_its_save_folder_leads() {
    let disk = tempfile::tempdir().unwrap();
    let real = std::fs::canonicalize(disk.path()).unwrap();
    let text = |name: &str| real.join(name).to_string_lossy().into_owned();
    for name in ["a", "b"] {
        std::fs::create_dir(real.join(name)).unwrap();
    }
    std::os::unix::fs::symlink(real.join("a"), real.join("to-a")).unwrap();
    let db = Database::open_in_memory().unwrap();
    let leads = |job_id| db.get_torrent(JobId(job_id)).unwrap().unwrap().resolved_dir;

    let mut linked = torrent(1, Some([1; 20]), None);
    linked.storage_dir = Some(text("to-a"));
    db.insert_torrent(&linked, &[]).unwrap();
    assert_eq!(leads(1), Some(text("a")));

    // One whose folder is not there yet has none, until it is found.
    let mut later = torrent(2, Some([2; 20]), None);
    later.storage_dir = Some(text("later"));
    db.insert_torrent(&later, &[]).unwrap();
    assert_eq!(leads(2), None);

    // A folder that leads elsewhere is said to be another with what it led to
    // kept, until a recheck.
    let mut kept = torrent(3, Some([3; 20]), None);
    kept.storage_dir = Some(text("to-a"));
    db.insert_torrent(&kept, &[]).unwrap();
    db.record_torrent_dir_move(
        JobId(3),
        &text("b"),
        Carried::Renamed,
        OwedMove::Stays,
        FolderRecord::Kept,
    )
    .unwrap();
    assert_eq!(leads(3), Some(text("a")));
    db.record_torrent_files_move(
        JobId(3),
        FilesMove {
            to: &text("b"),
            folder: FolderRecord::Kept,
            ..FilesMove::default()
        },
    )
    .unwrap();
    assert_eq!(leads(3), Some(text("a")));

    db.record_torrent_dir_move(
        JobId(1),
        &text("b"),
        Carried::Renamed,
        OwedMove::Stays,
        FolderRecord::AsFound,
    )
    .unwrap();
    assert_eq!(leads(1), Some(text("b")));
    db.record_torrent_files_move(
        JobId(1),
        FilesMove {
            to: &text("to-a"),
            ..FilesMove::default()
        },
    )
    .unwrap();
    assert_eq!(leads(1), Some(text("a")));
    // Its files are not in its own directory: that one moving is not theirs.
    db.record_torrent_dir_move(
        JobId(1),
        &text("b"),
        Carried::Renamed,
        OwedMove::Stays,
        FolderRecord::AsFound,
    )
    .unwrap();
    assert_eq!(leads(1), Some(text("a")));
}

// The folders found for torrents with none recorded are written at once, past
// what one statement binds, and a row that has one keeps it.
#[test]
fn folders_found_are_recorded_past_the_bind_limit() {
    let db = Database::open_in_memory().unwrap();
    for job_id in [1, 2, 20_000] {
        db.insert_torrent(&torrent(job_id, Some([job_id as u8; 20]), None), &[])
            .unwrap();
    }
    let leads = |job_id| db.get_torrent(JobId(job_id)).unwrap().unwrap().resolved_dir;
    db.write_torrent_folders(&[(JobId(2), "/first".to_owned())])
        .unwrap();
    let found: Vec<_> = (1..=20_000)
        .map(|job_id| (JobId(job_id), format!("/found/{job_id}")))
        .collect();
    db.write_torrent_folders(&found).unwrap();
    assert_eq!(
        [leads(1), leads(2), leads(20_000)],
        ["/found/1", "/first", "/found/20000"].map(|dir| Some(dir.to_owned()))
    );
}
