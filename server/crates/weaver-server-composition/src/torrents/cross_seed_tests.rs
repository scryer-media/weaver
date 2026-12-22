// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::lookup::find;
use weaver_server_cross_seed::matcher::{Decision, Mode, Refusal};
use weaver_server_cross_seed::prover::SearcheeState;
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_torrent_store::torrents::persistence::TorrentCheckpoint;
use weaver_server_torrent_store::torrents::pieces::Kept;
use weaver_torrent::TorrentFormat;

use super::cross_seed::{SearcheeQueries, StoredTorrents};
use super::file_index_tests::{add, execute, made};
use super::persistence::{
    TorrentsPersistenceInsertPlacedTorrentInternalQueries, TorrentsPersistenceInsertTorrentQueries,
};
use super::test_fixture::torrent;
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

#[test]
fn a_searchees_state_is_what_the_torrent_last_kept() {
    let db = Database::open_in_memory().unwrap();
    // Twelve pieces: a byte of bits and half of another.
    let metainfo = made(&[("a", &[7; 12 * (16 << 10)])], TorrentFormat::V1);
    let parsed = Torrent::parse(&metainfo).unwrap();
    assert_eq!(parsed.piece_count(), 12);
    let state = |job_id| db.searchee_state(JobId(job_id), &parsed).unwrap();
    let keep = |job_id, bits: &[u8], checking| {
        db.save_torrent_checkpoints(vec![TorrentCheckpoint {
            job_id: JobId(job_id),
            pieces: Some(Kept {
                bits: bits.to_vec(),
                checking,
            }),
            stamps: Vec::new(),
            counters: None,
            peers: None,
            row: None,
        }])
        .unwrap();
    };

    assert_eq!(state(1), None);
    add(&db, 1, &metainfo);
    assert_eq!(state(1), Some(SearcheeState::Incomplete));
    keep(1, &[0xff, 0xe0], false);
    assert_eq!(state(1), Some(SearcheeState::Incomplete));
    keep(1, &[0xff, 0xf0], true);
    assert_eq!(state(1), Some(SearcheeState::Incomplete));
    keep(1, &[0xff, 0xf0], false);
    assert_eq!(state(1), Some(SearcheeState::Complete));

    // In seed mode it has every piece by its own word: only those it has
    // checked count.
    let mut seeding = torrent(2, Some([2; 20]), None);
    seeding.metainfo = Some(metainfo.clone());
    seeding.seed_mode = true;
    db.insert_torrent(&seeding, &[]).unwrap();
    keep(2, &[0xff, 0xf0], false);
    assert_eq!(state(2), Some(SearcheeState::SeedModeUnchecked));
    db.set_torrent_seed_verified(JobId(2), &[0xff, 0xe0])
        .unwrap();
    assert_eq!(state(2), Some(SearcheeState::SeedModeUnchecked));
    db.set_torrent_seed_verified(JobId(2), &[0xff, 0xf0])
        .unwrap();
    assert_eq!(state(2), Some(SearcheeState::Complete));

    // A removal has begun on it.
    execute(
        &db,
        "UPDATE torrents SET retiring = 'delete' WHERE job_id = 1",
        vec![],
    );
    assert_eq!(state(1), None);
}
