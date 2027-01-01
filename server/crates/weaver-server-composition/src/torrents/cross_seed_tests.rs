// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::matcher::{Decision, Mode, Refusal};
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_jobs::jobs::stored_word::StoredWord;
use weaver_server_torrent_store::torrents::cross_place::Owners;
use weaver_server_torrent_store::torrents::model::{
    CrossSeed, CrossSeedOrigin, CrossSeedSourceKind, LinkKind, WritePolicy,
};
use weaver_server_torrent_store::torrents::relocate::Carried;
use weaver_torrent::TorrentFormat;

use super::cross_seed::{CrossSeedQueries, StoredTorrents, alike};
use super::file_index_tests::{add, execute, made};
use super::persistence::{
    BeginsWith, FilesMove, FolderRecord, OwedMove,
    TorrentsPersistenceInsertPlacedTorrentInternalQueries, TorrentsPersistenceInsertTorrentQueries,
    TorrentsPersistenceMarkTorrentRetiringInternalQueries,
};
use super::queries::{TorrentsInternalQueries, TorrentsQueries};
use super::snapshot::BetweenReads;
use super::snatches::{
    CrossSeedSnatches, FETCH_WAITS_SECS, Jitter, KeptMetainfo, MAX_TORRENT_FILE_BYTES, PRUNE_BATCH,
    Skip, SnatchDecision, SnatchKey, SnatchMade, SnatchPlace, SnatchState, UndecidedFrom,
};
use super::test_fixture::torrent;
use super::{TorrentInsert, TorrentRecord};
use crate::persistence::Database;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::rss::RssPersistenceQueries;

// Stored torrents are found by their files and matched against the metainfo
// kept for them, sealed; one whose metainfo does not open is passed over.
#[test]
fn a_candidate_finds_the_stored_torrents_that_hold_its_files() {
    let db = Database::open_in_memory().unwrap();
    let big = vec![1; 50_000];
    let small = vec![2; 300];
    let both: &[(&str, &[u8])] = &[("a.mkv", &big), ("b.nfo", &small)];
    add(&db, 1, &made(both, TorrentFormat::V1));
    add(&db, 2, &made(&[("a.mkv", &big)], TorrentFormat::V1));
    add(&db, 3, &made(&[("b.nfo", &small)], TorrentFormat::V1));
    add(&db, 4, &made(both, TorrentFormat::Hybrid));
    add(&db, 5, &made(both, TorrentFormat::V1));
    execute(
        &db,
        "UPDATE torrent_metainfo SET metainfo = {} WHERE job_id = 5",
        vec![SqlArg::Bytes(b"not a metainfo".to_vec())],
    );
    let candidate = Torrent::parse(&made(
        &[("Show/a.mkv", &big), ("Show/b.nfo", &small)],
        TorrentFormat::V2,
    ))
    .unwrap();

    let looked = || alike(&db, &candidate, Mode::Flexible, BetweenReads::default()).unwrap();
    // None is whole yet.
    assert!(looked().ended.examined.is_empty());
    assert_eq!(looked().unfinished.examined.len(), 3);
    execute(&db, "UPDATE torrents SET completed_at_ms = 1", vec![]);
    assert!(looked().unfinished.examined.is_empty());
    let found = looked().ended;
    // The one of its root first, then those of its length.
    let ids: Vec<_> = found
        .examined
        .iter()
        .map(|examined| examined.id.0)
        .collect();
    assert_eq!(ids, [4, 1, 2]);
    assert!(matches!(
        found.examined[0].decision,
        Decision::MatchedByLength(_)
    ));
    assert!(matches!(
        found.examined[1].decision,
        Decision::MatchedByLength(_)
    ));
    assert!(matches!(
        found.examined[2].decision,
        Decision::Refused(Refusal::NoPartner { .. })
    ));
    assert_eq!((found.unread, found.more), (1, false));
}

fn placed_from(job_id: u64, source: Option<u64>, link: LinkKind) -> TorrentRecord {
    TorrentRecord {
        cross_seed: Some(CrossSeed {
            source_kind: Some(CrossSeedSourceKind::Torrent),
            source: source.map(JobId),
            usenet_source: None,
            link: Some(link),
            origin: Some(CrossSeedOrigin::Operator),
            origin_id: None,
            linked_files: None,
        }),
        ..torrent(job_id, Some([job_id as u8; 20]), None)
    }
}

fn kept(db: &Database, job_id: u64) -> Option<CrossSeed> {
    let read = db.get_torrent(JobId(job_id)).unwrap().unwrap().cross_seed;
    // A start reads the same.
    let restored = db.restored_torrents(&[JobId(job_id)]).unwrap();
    assert_eq!(restored[0].record.cross_seed, read);
    read
}

#[test]
fn a_cross_seed_keeps_its_source_until_the_source_is_removed() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&torrent(1, Some([1; 20]), None), &[])
        .unwrap();
    for (job_id, link) in [(2, LinkKind::Cloned), (3, LinkKind::HardLinked)] {
        let record = placed_from(job_id, Some(1), link);
        assert_eq!(
            db.insert_torrent(&record, &[]).unwrap(),
            TorrentInsert::Inserted
        );
        assert_eq!(kept(&db, job_id), record.cross_seed);
    }
    // A source gone before the torrent placed from it is stored.
    db.insert_torrent(&placed_from(4, Some(99), LinkKind::Cloned), &[])
        .unwrap();
    assert_eq!(kept(&db, 4).unwrap().source, None);
    assert_eq!(kept(&db, 1), None);

    assert!(db.delete_torrent(JobId(2)).unwrap());
    assert_eq!(rows(&db), 2);
    assert!(db.delete_torrent(JobId(1)).unwrap());
    assert_eq!(
        kept(&db, 3),
        placed_from(3, None, LinkKind::HardLinked).cross_seed
    );
}

// A move that copied a torrent's hard links records with itself that they
// are links no longer; one by rename changes nothing, and clones stay what
// they are.
#[test]
fn a_move_that_copied_hard_links_says_so_on_the_row() {
    let db = Database::open_in_memory().unwrap();
    for (job_id, link) in [
        (1, LinkKind::HardLinked),
        (2, LinkKind::HardLinked),
        (3, LinkKind::Cloned),
    ] {
        db.insert_torrent(&placed_from(job_id, None, link), &[])
            .unwrap();
    }
    let link = |job_id| kept(&db, job_id).unwrap().link.unwrap();
    let dir = |job_id, carried| {
        db.record_torrent_dir_move(
            JobId(job_id),
            "/moved",
            carried,
            OwedMove::Stays,
            FolderRecord::AsFound,
        )
        .unwrap()
    };
    let files = |job_id, carried| {
        let moved = FilesMove {
            to: "/files",
            carried,
            ..FilesMove::default()
        };
        db.record_torrent_files_move(JobId(job_id), moved).unwrap()
    };
    assert!(dir(1, Carried::Renamed));
    files(2, Carried::Renamed);
    assert_eq!(
        [link(1), link(2)],
        [LinkKind::HardLinked, LinkKind::HardLinked]
    );
    assert!(dir(1, Carried::Copied));
    files(2, Carried::Copied);
    assert!(dir(3, Carried::Copied));
    assert_eq!(
        [link(1), link(2), link(3)],
        [LinkKind::Copied, LinkKind::Copied, LinkKind::Cloned]
    );
    assert_eq!(
        WritePolicy::of(kept(&db, 1).as_ref()),
        WritePolicy::Writable
    );
    assert!(!dir(9, Carried::Copied));
}

// Codes a later build wrote are not guessed at: a torrent whose link is not
// known writes nothing.
#[test]
fn a_link_or_origin_this_build_does_not_know_is_unknown() {
    let db = Database::open_in_memory().unwrap();
    db.insert_torrent(&placed_from(1, None, LinkKind::Cloned), &[])
        .unwrap();
    assert_eq!(
        WritePolicy::of(kept(&db, 1).as_ref()),
        WritePolicy::Writable
    );
    execute(
        &db,
        "UPDATE torrent_cross_seeds SET source_kind = 'cloud', link_kind = 'woven', origin = 'comet'",
        vec![],
    );
    let unknown = CrossSeed {
        source_kind: None,
        source: None,
        usenet_source: None,
        link: None,
        origin: None,
        origin_id: None,
        linked_files: None,
    };
    assert_eq!(kept(&db, 1), Some(unknown.clone()));
    assert_eq!(WritePolicy::of(Some(&unknown)), WritePolicy::Linked);
    assert_eq!(WritePolicy::of(None), WritePolicy::Writable);
    assert_eq!(
        WritePolicy::of(
            placed_from(1, None, LinkKind::HardLinked)
                .cross_seed
                .as_ref()
        ),
        WritePolicy::Linked
    );
    // Nor is one written.
    let mut record = placed_from(5, None, LinkKind::Cloned);
    record.cross_seed = Some(unknown);
    assert!(db.insert_torrent(&record, &[]).is_err());
    for kind in LinkKind::ALL {
        assert_eq!(LinkKind::of_code(kind.code()), Some(kind));
    }
    for origin in CrossSeedOrigin::ALL {
        assert_eq!(CrossSeedOrigin::of_code(origin.code()), Some(origin));
    }
}

fn rows(db: &Database) -> usize {
    [1, 2, 3, 4]
        .into_iter()
        .filter(|job_id| {
            db.get_torrent(JobId(*job_id))
                .unwrap()
                .is_some_and(|torrent| torrent.cross_seed.is_some())
        })
        .count()
}

fn snatch_key(origin_id: u32, item: u32) -> SnatchKey {
    let mut guid_hash = [0; 32];
    guid_hash[..4].copy_from_slice(&item.to_be_bytes());
    SnatchKey {
        origin: CrossSeedOrigin::Feed,
        origin_id,
        guid_hash,
    }
}

fn snatches_db() -> Database {
    let mut db = Database::open_in_memory().unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    db
}

// The item says no size, and is not looked at again.
fn no_size(at: i64) -> Skip {
    Skip {
        decision: SnatchDecision::NoSize,
        at,
        next: None,
    }
}

// A fetch is one caller's to make, once; only one that failed is another's,
// once its wait is over, and the last is no one's.
#[test]
fn a_snatch_is_begun_once_until_it_fails() {
    let db = snatches_db();
    let key = snatch_key(1, 1);
    assert_eq!(db.begin_snatch(key, 10).unwrap(), None);
    let was = db.begin_snatch(key, 20).unwrap().unwrap();
    assert_eq!(
        (was.state, was.decision, was.at),
        (SnatchState::Fetching, None, 10)
    );
    let mut now = 20;
    for wait in FETCH_WAITS_SECS {
        assert_eq!(
            db.fail_snatch(key, now, Jitter::NONE).unwrap(),
            Some(now + wait)
        );
        let was = db.begin_snatch(key, now + wait - 1).unwrap().unwrap();
        assert_eq!(was.state, SnatchState::Failed);
        assert!(!was.due(now + wait - 1) && was.due(now + wait));
        now += wait;
        assert_eq!(db.begin_snatch(key, now).unwrap(), None);
        let begun = db.snatch(key).unwrap().unwrap();
        assert_eq!((begun.at, begun.next_attempt_at), (now, None));
    }
    let last = snatch_key(1, 3);
    for at in [0, FETCH_WAITS_SECS[0], FETCH_WAITS_SECS.iter().sum()] {
        assert_eq!(db.begin_snatch(last, at).unwrap(), None);
        db.fail_snatch(last, at, Jitter::NONE).unwrap();
    }
    let was = db.begin_snatch(last, i64::MAX).unwrap().unwrap();
    assert_eq!((was.state, was.attempts), (SnatchState::GaveUp, 3));
    let none = db.fail_snatch(snatch_key(1, 4), 5, Jitter::NONE);
    assert_eq!(none.unwrap(), None);
    assert_eq!(db.snatch(snatch_key(1, 4)).unwrap(), None);
    db.keep_snatch(key, b"d4:infodee", 31).unwrap();
    // Kept sealed, and read back as it was.
    let datastore = db.datastore();
    let kept = db
        .run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT metainfo FROM cross_seed_snatch_metainfo",
                &[],
            )
            .await?
            .unwrap()
            .bytes("metainfo")
        })
        .unwrap();
    assert!(!kept.windows(4).any(|at| at == b"info"));
    assert_eq!(
        db.snatch_metainfo(key).unwrap(),
        KeptMetainfo::Open(b"d4:infodee".to_vec())
    );
    db.skip_snatch(key, no_size(40), 40).unwrap();
    let was = db.begin_snatch(key, 40).unwrap().unwrap();
    assert_eq!((was.state, was.decision), (SnatchState::Fetched, None));

    let over = vec![0; MAX_TORRENT_FILE_BYTES + 1];
    let key = snatch_key(1, 2);
    assert_eq!(db.begin_snatch(key, 10).unwrap(), None);
    assert!(db.keep_snatch(key, &over, 10).is_err());
    assert_eq!(db.snatch_metainfo(key).unwrap(), KeptMetainfo::Gone);
}

// Pruning goes on past one batch, and leaves what is not yet due.
#[test]
fn old_snatches_and_their_torrent_files_are_pruned() {
    let db = snatches_db();
    let old = PRUNE_BATCH as u32 + 3;
    for item in 0..old + 2 {
        let at = if item < old { 10 } else { 50 };
        let key = snatch_key(1, item);
        assert_eq!(db.begin_snatch(key, at).unwrap(), None);
        db.keep_snatch(key, b"de", at).unwrap();
    }
    let left =
        || ["cross_seed_snatch_metainfo", "cross_seed_snatches"].map(|table| count_of(&db, table));
    assert_eq!(db.prune_snatches(10, 10).unwrap(), 0);
    // Each ends undecided, and its file goes.
    assert_eq!(db.prune_snatches(50, 10).unwrap(), 2 * u64::from(old));
    assert_eq!(left(), [2, i64::from(old) + 2]);
    let ended = |item| db.snatch(snatch_key(1, item)).unwrap().unwrap().decision;
    assert_eq!(ended(0), Some(SnatchDecision::Expired));
    assert_eq!(ended(old), None);
    assert_eq!(db.prune_snatches(50, 50).unwrap(), u64::from(old));
    assert_eq!(left(), [2, 2]);
    // A row's file goes with it.
    db.prune_snatches(0, 51).unwrap();
    assert_eq!(left(), [0, 0]);
}

// A request that never left counts as none, and may be made at once.
#[test]
fn a_fetch_that_never_left_is_not_counted() {
    let db = snatches_db();
    let key = snatch_key(1, 1);
    for at in 0..5 {
        assert_eq!(db.begin_snatch(key, at).unwrap(), None);
        db.unsent_snatch(key, at).unwrap();
        let was = db.snatch(key).unwrap().unwrap();
        assert_eq!((was.state, was.attempts), (SnatchState::Failed, 0));
        assert!(was.due(at));
    }
    // Only a fetch begun is taken back.
    db.unsent_snatch(key, 9).unwrap();
    assert_eq!(db.snatch(key).unwrap().unwrap().attempts, 0);
    for wait in FETCH_WAITS_SECS {
        assert_eq!(db.begin_snatch(key, i64::MAX).unwrap(), None);
        assert_eq!(db.fail_snatch(key, 0, Jitter::NONE).unwrap(), Some(wait));
    }
}

// A fetch nobody makes any more is made again twice, and then given up; one
// that was answered or failed is not.
#[test]
fn a_fetch_begun_and_left_is_taken_up_twice() {
    let db = snatches_db();
    let key = snatch_key(1, 1);
    assert!(!db.retake_snatch(key, 1).unwrap());
    assert_eq!(db.begin_snatch(key, 1).unwrap(), None);
    for (at, attempts) in [(2, 2), (3, 3)] {
        assert!(db.retake_snatch(key, at).unwrap());
        let was = db.snatch(key).unwrap().unwrap();
        assert_eq!(
            (was.state, was.attempts, was.at),
            (SnatchState::Fetching, attempts, at)
        );
    }
    assert!(!db.retake_snatch(key, 4).unwrap());
    let was = db.snatch(key).unwrap().unwrap();
    assert_eq!(
        (was.state, was.decision, was.attempts),
        (SnatchState::GaveUp, Some(SnatchDecision::FetchFailed), 3)
    );
    let key = snatch_key(1, 2);
    assert_eq!(db.begin_snatch(key, 1).unwrap(), None);
    db.keep_snatch(key, b"de", 1).unwrap();
    assert!(!db.retake_snatch(key, 2).unwrap());
    assert_eq!(db.snatch(key).unwrap().unwrap().state, SnatchState::Fetched);
}

// What came of an item takes its .torrent with it.
#[test]
fn a_decided_item_keeps_no_torrent_file() {
    let db = snatches_db();
    for item in [1, 2] {
        assert_eq!(db.begin_snatch(snatch_key(1, item), 1).unwrap(), None);
        db.keep_snatch(snatch_key(1, item), b"de", 1).unwrap();
    }
    db.decide_snatch(snatch_key(1, 1), SnatchDecision::NoMatch, None)
        .unwrap();
    assert_eq!(
        db.snatch_metainfo(snatch_key(1, 1)).unwrap(),
        KeptMetainfo::Gone
    );
    assert_eq!(
        db.snatch_metainfo(snatch_key(1, 2)).unwrap(),
        KeptMetainfo::Open(b"de".to_vec())
    );
}

// A folder is its job's while the job is queued, stored or in history, or
// while a torrent has a path in it, one being removed too; of any other job
// it is nobody's.
#[test]
fn a_folder_is_known_by_its_job_and_by_what_is_in_it() {
    let db = Database::open_in_memory().unwrap();
    let mut stored = torrent(1, Some([1; 20]), None);
    stored.storage_dir = Some("/data/one".to_owned());
    db.insert_torrent(&stored, &[]).unwrap();
    execute(
        &db,
        "INSERT INTO job_history \
            (job_id, name, status, total_bytes, downloaded_bytes, \
             optional_recovery_bytes, optional_recovery_downloaded_bytes, \
             failed_bytes, health, created_at, completed_at) \
         VALUES (2, 'ended', 'complete', 0, 0, 0, 0, 0, 1000, 1, 2)",
        vec![],
    );
    let known = |id, dir: &str| {
        StoredTorrents(&db)
            .known(id, &weaver_server_disk::store::Location::local(dir))
            .unwrap()
    };
    let job = |id| Some(JobId(id));
    assert!(known(job(1), "/data/other"));
    assert!(known(job(2), "/data/other"));
    assert!(known(job(3), "/data/one"));
    assert!(known(None, "/data/one"));
    assert!(!known(job(3), "/data/other"));
    assert!(!known(None, "/data/other"));
    db.mark_torrent_retiring(JobId(1), false).unwrap();
    assert!(known(job(3), "/data/one"));
    assert!(known(None, "/data/one"));
    execute(
        &db,
        "INSERT INTO active_jobs (job_id, nzb_hash, nzb_path, output_dir, created_at) \
         VALUES (4, x'00', 'a.nzb', '/data/four', 1)",
        vec![],
    );
    assert!(known(job(4), "/data/other"));
}

// The items fetched and not decided are read by page, the oldest first, those
// of one second in one order; none that is decided or was not fetched is.
#[test]
fn what_is_not_decided_is_read_by_page() {
    let db = snatches_db();
    let kept = [(3, 10), (1, 20), (2, 20), (4, 20), (5, 30)];
    for (item, at) in kept {
        let key = snatch_key(1, item);
        assert_eq!(db.begin_snatch(key, at).unwrap(), None);
        db.keep_snatch(key, b"de", at).unwrap();
    }
    db.begin_snatch(snatch_key(1, 6), 20).unwrap();
    db.skip_snatch(snatch_key(1, 7), no_size(20), 20).unwrap();
    db.decide_snatch(snatch_key(1, 4), SnatchDecision::NoMatch, None)
        .unwrap();
    // One a search gave is among them, and one of an origin no build here
    // knows is passed over without ending the pages.
    let searched = SnatchKey {
        origin: CrossSeedOrigin::Search,
        ..snatch_key(1, 8)
    };
    for key in [searched, snatch_key(1, 9)] {
        db.begin_snatch(key, 25).unwrap();
        db.keep_snatch(key, b"de", 25).unwrap();
    }
    for sql in [
        "DELETE FROM cross_seed_snatch_metainfo WHERE guid_hash = {}",
        "UPDATE cross_seed_snatches SET origin = 'comet' WHERE guid_hash = {}",
    ] {
        let guid = snatch_key(1, 9).guid_hash.to_vec();
        execute(&db, sql, vec![SqlArg::Bytes(guid)]);
    }
    let read = |from| db.undecided_snatches(from, 2).unwrap();
    let mut from = Some(UndecidedFrom::At(i64::MIN));
    let mut all = Vec::new();
    while let Some(place) = from {
        let page = read(place);
        all.extend(page.rows.iter().map(|row| (row.at, row.key)));
        from = page.next;
    }
    assert_eq!(
        all,
        [
            (10, snatch_key(1, 3)),
            (20, snatch_key(1, 1)),
            (20, snatch_key(1, 2)),
            (25, searched),
            (30, snatch_key(1, 5)),
        ]
    );
    let late = read(UndecidedFrom::At(26)).rows;
    assert_eq!(late.len(), 1);
    assert_eq!(late[0].key, snatch_key(1, 5));
}

fn count_of(db: &Database, table: &'static str) -> i64 {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            datastore.read_exec(),
            &format!("SELECT COUNT(*) AS held FROM {table}"),
            &[],
        )
        .await?
        .unwrap()
        .i64("held")
    })
    .unwrap()
}

// A removed feed's rows go with it, and only its own; a torrent it asked
// for is still a feed's, of none that a later feed could be taken for.
#[test]
fn a_removed_feed_takes_its_snatches() {
    let db = snatches_db();
    // More than one batch of them.
    for table in ["cross_seed_snatches", "cross_seed_snatch_metainfo"] {
        let (columns, values) = if table == "cross_seed_snatches" {
            ("state, at", "'fetched', 1")
        } else {
            ("metainfo, at", "x'00', 1")
        };
        execute(
            &db,
            &format!(
                "WITH RECURSIVE n (i) AS \
                    (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i <= {PRUNE_BATCH}) \
                 INSERT INTO {table} (origin, origin_id, guid_hash, {columns}) \
                 SELECT 'feed', 1, CAST(printf('%032d', i) AS BLOB), {values} FROM n"
            ),
            vec![],
        );
    }
    for feed in [1, 2] {
        let key = snatch_key(feed, 7);
        assert_eq!(db.begin_snatch(key, 10).unwrap(), None);
        db.keep_snatch(key, b"de", 10).unwrap();
        let mut asked = placed_from(u64::from(feed), None, LinkKind::Cloned);
        asked.cross_seed = asked.cross_seed.map(|placed| CrossSeed {
            origin: Some(CrossSeedOrigin::Feed),
            origin_id: Some(feed),
            ..placed
        });
        db.insert_torrent(&asked, &[]).unwrap();
    }
    db.delete_rss_feed(1).unwrap();
    assert_eq!(count_of(&db, "cross_seed_snatches"), 1);
    assert_eq!(db.snatch(snatch_key(1, 7)).unwrap(), None);
    let metainfo = |feed| db.snatch_metainfo(snatch_key(feed, 7)).unwrap();
    assert_eq!(metainfo(1), KeptMetainfo::Gone);
    assert!(matches!(metainfo(2), KeptMetainfo::Open(_)));
    let origin = |job_id| {
        let placed = kept(&db, job_id).unwrap();
        (placed.origin, placed.origin_id)
    };
    assert_eq!(origin(1), (Some(CrossSeedOrigin::Feed), None));
    assert_eq!(origin(2), (Some(CrossSeedOrigin::Feed), Some(2)));
}

#[test]
fn a_snatch_code_this_build_does_not_know_is_unknown() {
    let db = snatches_db();
    let key = snatch_key(1, 1);
    assert_eq!(db.begin_snatch(key, 10).unwrap(), None);
    execute(
        &db,
        "UPDATE cross_seed_snatches SET state = 'woven', decision = 'comet'",
        Vec::new(),
    );
    // Whatever it stands for, it is not fetched.
    let was = db.begin_snatch(key, 20).unwrap().unwrap();
    assert_eq!(
        (was.state, was.decision),
        (SnatchState::Unknown, Some(SnatchDecision::Unknown))
    );
    for state in SnatchState::ALL {
        assert_eq!(SnatchState::of_code(state.code()), state);
    }
    for decision in SnatchDecision::ALL {
        assert_eq!(SnatchDecision::of_code(decision.code()), decision);
    }
}

#[test]
fn what_was_made_from_what_is_read_by_page_and_counted() {
    let db = Database::open_in_memory().unwrap();
    for job_id in [1, 2] {
        db.insert_torrent(&torrent(job_id, Some([job_id as u8; 20]), None), &[])
            .unwrap();
    }
    for job_id in 3..=9 {
        let source = if job_id == 5 { 2 } else { 1 };
        db.insert_torrent(&placed_from(job_id, Some(source), LinkKind::Cloned), &[])
            .unwrap();
    }
    // One on its way out is made from nothing, and nothing from it.
    execute(
        &db,
        "UPDATE torrents SET retiring = 1 WHERE job_id = 8",
        vec![],
    );
    let ids = |after: Option<u64>, limit| -> Vec<u64> {
        db.cross_seeds_of(JobId(1), after.map(JobId), limit)
            .unwrap()
            .iter()
            .map(|job_id| job_id.0)
            .collect()
    };
    assert_eq!(ids(None, 3), [3, 4, 6]);
    assert_eq!(ids(Some(6), 3), [7, 9]);
    assert_eq!(ids(Some(9), 3), [0; 0]);
    assert_eq!(db.count_cross_seeds_of(JobId(1)).unwrap(), 5);
    assert_eq!(db.count_cross_seeds_of(JobId(2)).unwrap(), 1);
    assert_eq!(db.count_cross_seeds_of(JobId(9)).unwrap(), 0);

    // More ids than one statement binds.
    let asked: Vec<JobId> = (1..=40_000).map(JobId).collect();
    let sources = db.cross_seed_sources(&asked).unwrap();
    assert_eq!(sources.len(), 7);
    assert_eq!(sources[&JobId(5)], (CrossSeedSourceKind::Torrent, JobId(2)));
    execute(
        &db,
        "UPDATE torrents SET retiring = 1 WHERE job_id = 2",
        vec![],
    );
    assert_eq!(db.cross_seed_sources(&[JobId(5)]).unwrap().len(), 0);
}

// Pages of the list hold every row once, the newest first, where a page ends
// among rows of one second too, and where newer rows come between the pages.
#[test]
fn the_list_of_snatches_pages_without_a_row_lost_or_twice() {
    let db = Database::open_in_memory().unwrap();
    let skip = |feed: u32, at: i64| {
        let key = snatch_key(feed, 0);
        db.skip_snatch(key, no_size(at), at).unwrap();
    };
    for feed in 0..20 {
        // Seven rows to a second.
        skip(feed, 100 + i64::from(feed / 7));
    }
    let every: Vec<_> = db
        .list_snatches(None, 100)
        .unwrap()
        .iter()
        .map(|row| (row.snatch.at, row.origin_id))
        .collect();
    assert_eq!(every.len(), 20);
    assert!(every.is_sorted_by(|a, b| a.0 >= b.0));

    let mut after: Option<SnatchPlace> = None;
    let mut paged = Vec::new();
    loop {
        let page = db.list_snatches(after, 3).unwrap();
        let Some(last) = page.last() else { break };
        after = Some(last.place.clone());
        paged.extend(page.iter().map(|row| (row.snatch.at, row.origin_id)));
        skip(100 + paged.len() as u32, 1_000);
    }
    assert_eq!(paged, every);
}

// The pages are what the whole list, put in order at once, is cut into: of
// each origin, with rows of one second in it and one of an origin no build
// here knows.
#[test]
fn the_pages_of_snatches_are_the_ordered_list() {
    let db = Database::open_in_memory().unwrap();
    for item in 0..60 {
        let origin = match item % 3 {
            0 => CrossSeedOrigin::Feed,
            1 => CrossSeedOrigin::Search,
            _ => CrossSeedOrigin::Announce,
        };
        let key = SnatchKey {
            origin,
            origin_id: 9 - item % 4,
            guid_hash: [(item * 37 % 251) as u8; 32],
        };
        let at = 100 + i64::from(item * 13 % 5);
        db.skip_snatch(key, no_size(at), at).unwrap();
    }
    execute(
        &db,
        "UPDATE cross_seed_snatches SET origin = 'later' WHERE origin_id = 7 AND at = 102",
        vec![],
    );
    let datastore = db.datastore();
    let ordered: Vec<SnatchPlace> = db
        .run_sql_blocking_read(async move {
            let mut places = Vec::new();
            for offset in (0..60).step_by(7) {
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    "SELECT at, origin, origin_id, guid_hash FROM cross_seed_snatches \
                      ORDER BY at DESC, origin, origin_id, guid_hash LIMIT 7 OFFSET {}",
                    &[SqlArg::I64(offset)],
                )
                .await?;
                for row in rows {
                    places.push(SnatchPlace {
                        at: row.i64("at")?,
                        origin: StoredWord::read(row.text("origin")?),
                        origin_id: row.i64("origin_id")?,
                        guid_hash: row.bytes("guid_hash")?,
                    });
                }
            }
            Ok(places)
        })
        .unwrap();
    assert_eq!(ordered.len(), 60);
    let mut paged: Vec<SnatchPlace> = Vec::new();
    loop {
        let page = db.list_snatches(paged.last().cloned(), 7).unwrap();
        if page.is_empty() {
            break;
        }
        paged.extend(page.into_iter().map(|row| row.place));
    }
    assert_eq!(paged, ordered);
}

// A wait is made up to a tenth longer, and no more, and so is that of a
// fetch that failed.
#[test]
fn a_wait_is_made_up_to_a_tenth_longer() {
    for wait in [0, 9, 60, 3_600] {
        assert_eq!(Jitter::NONE.on(wait), wait);
        assert_eq!(Jitter::MOST.on(wait), wait + wait / 10);
        let some = Jitter::of(u32::MAX / 2).on(wait);
        assert!((wait..=wait + wait / 10).contains(&some));
    }
    let db = snatches_db();
    let key = snatch_key(1, 1);
    assert_eq!(db.begin_snatch(key, 0).unwrap(), None);
    let next = db.fail_snatch(key, 0, Jitter::MOST).unwrap().unwrap();
    assert_eq!(next, FETCH_WAITS_SECS[0] / 10 * 11);
}

// A fetch begun and left is due as one that failed when it began.
#[test]
fn a_fetch_begun_and_left_is_due_after_its_wait() {
    let db = snatches_db();
    let key = snatch_key(1, 1);
    let mut now = 5;
    for wait in FETCH_WAITS_SECS {
        assert_eq!(db.begin_snatch(key, now).unwrap(), None);
        let left = db.snatch(key).unwrap().unwrap();
        let over = now + Jitter::MOST.on(wait);
        assert!(!left.due(i64::MAX));
        assert!(!left.left_due(over - 1) && left.left_due(over));
        now = db.fail_snatch(key, now, Jitter::NONE).unwrap().unwrap();
    }
    // After the last there is nothing to wait for.
    assert_eq!(db.begin_snatch(key, now).unwrap(), None);
    assert!(db.snatch(key).unwrap().unwrap().left_due(now));
}

// A .torrent sealed with another key is kept, and told from one that is
// not kept.
#[test]
fn a_torrent_file_another_key_sealed_is_told_from_none() {
    let mut db = snatches_db();
    let key = snatch_key(1, 1);
    assert_eq!(db.begin_snatch(key, 1).unwrap(), None);
    db.keep_snatch(key, b"de", 1).unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    assert_eq!(db.snatch_metainfo(key).unwrap(), KeptMetainfo::Sealed);
    let none = db.snatch_metainfo(snatch_key(1, 2)).unwrap();
    assert_eq!(none, KeptMetainfo::Gone);
}

// A torrent added for an item decides it in the write that stores it: with
// neither, when the torrent is here already.
#[test]
fn a_torrent_and_its_item_are_stored_as_one() {
    let db = Database::open_in_memory().unwrap();
    let [first, second] = [1, 2].map(|guid| {
        let key = SnatchKey {
            origin: CrossSeedOrigin::Feed,
            origin_id: 1,
            guid_hash: [guid; 32],
        };
        assert_eq!(db.begin_snatch(key, 5).unwrap(), None);
        db.keep_snatch(key, b"d4:infodee", 5).unwrap();
        key
    });
    let add = |job_id, key| {
        let snatch = Some(SnatchMade {
            key,
            decision: SnatchDecision::AddedPartly,
        });
        db.insert_placed_torrent(
            &torrent(job_id, Some([5; 20]), Some([6; 32])),
            &[],
            None,
            BeginsWith {
                snatch,
                ..BeginsWith::default()
            },
        )
        .unwrap()
        .confirmed()
        .unwrap()
    };
    assert_eq!(add(5, first), TorrentInsert::Inserted);
    let row = db.snatch(first).unwrap().unwrap();
    assert_eq!(row.decision, Some(SnatchDecision::AddedPartly));
    assert_eq!(
        (row.info_hash_v1, row.info_hash_v2),
        (Some([5; 20]), Some([6; 32]))
    );
    assert_eq!(db.snatch_metainfo(first).unwrap(), KeptMetainfo::Gone);
    let made = Some((JobId(5), SnatchDecision::AddedPartly));
    assert_eq!(db.snatch_made(first).unwrap(), made);

    assert_eq!(add(6, second), TorrentInsert::Duplicate(JobId(5)));
    assert_eq!(db.snatch(second).unwrap().unwrap().decision, None);
    assert_eq!(db.snatch_made(second).unwrap(), None);
    assert!(matches!(
        db.snatch_metainfo(second).unwrap(),
        KeptMetainfo::Open(_)
    ));
}
