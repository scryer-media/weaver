// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::lookup::find;
use weaver_server_cross_seed::matcher::{Decision, Mode, Refusal};
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_torrent_store::torrents::model::{
    CrossSeed, CrossSeedOrigin, LinkKind, WritePolicy,
};
use weaver_server_torrent_store::torrents::relocate::Carried;
use weaver_torrent::TorrentFormat;

use super::cross_seed::StoredTorrents;
use super::file_index_tests::{add, execute, made};
use super::persistence::{
    TorrentsPersistenceInsertPlacedTorrentInternalQueries, TorrentsPersistenceInsertTorrentQueries,
};
use super::queries::{TorrentsInternalQueries, TorrentsQueries};
use super::test_fixture::torrent;
use super::{TorrentInsert, TorrentRecord};
use crate::persistence::Database;
use crate::persistence::sql_runtime::SqlArg;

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

    let found = find(&StoredTorrents(&db), &candidate, Mode::Flexible, None).unwrap();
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
            source: source.map(JobId),
            link: Some(link),
            origin: Some(CrossSeedOrigin::Operator),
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
        db.record_torrent_dir_move(JobId(job_id), "/moved", carried)
            .unwrap()
    };
    let files = |job_id, carried| {
        db.record_torrent_files_move(JobId(job_id), "/files", &[], None, &[], false, carried)
            .unwrap()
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
        "UPDATE torrent_cross_seeds SET link_kind = 'woven', origin = 'comet'",
        vec![],
    );
    let unknown = CrossSeed {
        source: None,
        link: None,
        origin: None,
    };
    assert_eq!(kept(&db, 1), Some(unknown));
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
