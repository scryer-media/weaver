// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;
use weaver_torrent::TorrentFormat;

use super::file_index_tests::{add, execute, made};
use super::indexers::{
    ApiKey, AskedIndexer, CrossSeedIndexers, IndexerCaps, IndexerEdit, IndexerState, KeyEdit,
    MAX_INDEXERS, SearchAgain, SearchIds, SearchedPlace,
};
use super::model::CrossSeedOrigin;
use super::snatches::{BegunSnatch, CrossSeedSnatches, SnatchKey, SnatchState};
use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::persistence::Database;
use crate::persistence::encryption::EncryptionKey;
use crate::persistence::sql_runtime::SqlRuntime;

const KEY: &str = "an1ndexerkey";

fn edit(url: &str, api_key: KeyEdit) -> IndexerEdit {
    IndexerEdit {
        name: "An indexer".to_owned(),
        url: url.to_owned(),
        api_key,
        enabled: true,
        categories: vec![5000, 2000, 5000],
    }
}

// Indexer `id` as it is asked now.
fn asks(db: &Database, id: u32) -> AskedIndexer {
    db.cross_seed_indexer(id).unwrap().unwrap().asked()
}

fn count(db: &Database, table: &str) -> i64 {
    let (datastore, sql) = (db.datastore(), format!("SELECT COUNT(*) AS n FROM {table}"));
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(datastore.read_exec(), &sql, &[]).await?[0].i64("n")
    })
    .unwrap()
}

// Torrents 1 to `last`, each of one file whose download ended.
fn hold(db: &Database, last: u64) {
    for id in 1..=last {
        let data = vec![id as u8; 300];
        add(db, id, &made(&[("a.mkv", &data)], TorrentFormat::V1));
    }
    execute(
        db,
        "UPDATE torrents SET completed_at_ms = 1, total_length = 300, retiring = NULL",
        vec![],
    );
}

// The key is stored sealed, is never shown, is kept by an edit that gives
// none, and a start with another instance key is refused over it.
#[test]
fn an_indexers_key_is_sealed() {
    let db = Database::open_in_memory().unwrap();
    let url = "https://indexer.test/api";
    let id = db.add_cross_seed_indexer(edit(url, KeyEdit::Set(KEY.to_owned())));
    let id = id.unwrap().unwrap();
    let indexer = db.cross_seed_indexer(id).unwrap().unwrap();
    assert_eq!(indexer.api_key, ApiKey::Open(KEY.to_owned()));
    assert_eq!(indexer.categories, [2000, 5000]);
    assert!(!format!("{indexer:?}").contains(KEY));
    let datastore = db.datastore();
    let stored = db
        .run_sql_blocking_read(async move {
            let sql = "SELECT api_key FROM cross_seed_indexers";
            SqlRuntime::fetch_all(datastore.read_exec(), sql, &[]).await?[0].text("api_key")
        })
        .unwrap();
    assert!(!stored.contains(KEY), "{stored}");
    assert!(db.has_encrypted_credentials().unwrap());
    db.validate_encrypted_credentials(db.encryption_key().unwrap())
        .unwrap();
    assert!(
        db.validate_encrypted_credentials(&EncryptionKey::generate())
            .is_err()
    );

    let caps = IndexerCaps {
        search: true,
        tv_search: true,
        movie_ids: SearchIds {
            imdb: true,
            ..SearchIds::default()
        },
        ..IndexerCaps::default()
    };
    let learned = IndexerState {
        snoozed_until: Some(90),
        swept_at: Some(50),
        caps: Some((40, caps)),
    };
    db.snooze_cross_seed_indexer(asks(&db, id), 90).unwrap();
    db.begin_cross_seed_sweep(asks(&db, id), 50).unwrap();
    db.keep_cross_seed_caps(asks(&db, id), caps, 40).unwrap();
    assert!(
        db.edit_cross_seed_indexer(id, edit(url, KeyEdit::Keep))
            .unwrap()
    );
    assert_eq!(db.cross_seed_indexer(id).unwrap().unwrap(), indexer);
    assert_eq!(db.cross_seed_indexer_state(id).unwrap(), learned);
    // Asked elsewhere, or with another key, it is asked anew.
    for (url, key) in [
        ("https://indexer.test/other", KeyEdit::Keep),
        ("https://indexer.test/other", KeyEdit::Clear),
    ] {
        db.snooze_cross_seed_indexer(asks(&db, id), 90).unwrap();
        db.keep_cross_seed_caps(asks(&db, id), caps, 40).unwrap();
        assert!(db.edit_cross_seed_indexer(id, edit(url, key)).unwrap());
        let state = db.cross_seed_indexer_state(id).unwrap();
        let anew = IndexerState {
            swept_at: Some(50),
            ..IndexerState::default()
        };
        assert_eq!(state, anew);
    }
    let cleared = db.cross_seed_indexer(id).unwrap().unwrap();
    assert_eq!(cleared.api_key, ApiKey::None);
    assert!(
        !db.edit_cross_seed_indexer(9, edit(url, KeyEdit::Keep))
            .unwrap()
    );
}

#[test]
fn only_so_many_indexers_are_kept() {
    let db = Database::open_in_memory().unwrap();
    for _ in 0..MAX_INDEXERS {
        let added = db.add_cross_seed_indexer(edit("https://indexer.test/", KeyEdit::Clear));
        assert!(added.unwrap().is_some());
    }
    let added = db.add_cross_seed_indexer(edit("https://indexer.test/", KeyEdit::Clear));
    assert_eq!(added.unwrap(), None);
}

// Every row of an indexer goes with it, and none of another; what it was
// searched for goes with the torrent, and nothing is written of either once
// it is gone.
#[test]
fn an_indexers_rows_go_with_it() {
    let db = Database::open_in_memory().unwrap();
    hold(&db, 2);
    let key = |origin_id| SnatchKey {
        origin: CrossSeedOrigin::Indexer,
        origin_id,
        guid_hash: [7; 32],
    };
    for id in [1, 2] {
        let added = db.add_cross_seed_indexer(edit("https://indexer.test/", KeyEdit::Clear));
        assert_eq!(added.unwrap(), Some(id));
        db.begin_cross_seed_sweep(asks(&db, id), 1).unwrap();
        for torrent in [1, 2] {
            db.note_cross_seed_search(asks(&db, id), JobId(torrent), 5)
                .unwrap();
        }
        assert_eq!(db.begin_snatch(key(id), 1).unwrap(), None);
    }
    let rows = || {
        [
            "cross_seed_indexers",
            "cross_seed_indexer_categories",
            "cross_seed_indexer_state",
            "cross_seed_searches",
            "cross_seed_snatches",
        ]
        .map(|table| count(&db, table))
    };
    assert_eq!(rows(), [2, 4, 2, 4, 2]);
    execute(&db, "DELETE FROM torrents WHERE job_id = 1", vec![]);
    assert_eq!(rows(), [2, 4, 2, 2, 2]);
    let gone = asks(&db, 1);
    assert!(db.delete_cross_seed_indexer(1).unwrap());
    assert!(!db.delete_cross_seed_indexer(1).unwrap());
    db.snooze_cross_seed_indexer(gone, 9).unwrap();
    db.begin_cross_seed_sweep(gone, 9).unwrap();
    db.keep_cross_seed_caps(gone, IndexerCaps::default(), 9)
        .unwrap();
    db.note_cross_seed_search(gone, JobId(2), 9).unwrap();
    db.note_cross_seed_search(asks(&db, 2), JobId(1), 9)
        .unwrap();
    assert_eq!(rows(), [1, 2, 1, 1, 1]);
    assert_eq!(db.snatch(key(1)).unwrap(), None);
    assert!(db.snatch(key(2)).unwrap().is_some());
}

// What an indexer answered at one address, or with one key, is written on it
// for no other.
#[test]
fn nothing_is_written_of_an_indexer_asked_elsewhere() {
    let db = Database::open_in_memory().unwrap();
    hold(&db, 1);
    let url = "https://indexer.test/api";
    let id = db.add_cross_seed_indexer(edit(url, KeyEdit::Set(KEY.to_owned())));
    let id = id.unwrap().unwrap();
    let other = "https://indexer.test/other";
    for (url, key, anew) in [
        (url, KeyEdit::Keep, false),
        (other, KeyEdit::Keep, true),
        (other, KeyEdit::Set("another".to_owned()), true),
        (other, KeyEdit::Clear, true),
    ] {
        let was = asks(&db, id);
        assert!(db.edit_cross_seed_indexer(id, edit(url, key)).unwrap());
        assert_eq!(asks(&db, id) != was, anew);
        if !anew {
            continue;
        }
        db.snooze_cross_seed_indexer(was, 90).unwrap();
        db.begin_cross_seed_sweep(was, 90).unwrap();
        db.keep_cross_seed_caps(was, IndexerCaps::default(), 90)
            .unwrap();
        db.note_cross_seed_search(was, JobId(1), 90).unwrap();
        let begun = db.begin_indexer_snatch(was, [7; 32], 90).unwrap();
        assert_eq!(begun, BegunSnatch::Changed);
        assert_eq!(
            db.cross_seed_indexer_state(id).unwrap(),
            IndexerState::default()
        );
        assert_eq!(count(&db, "cross_seed_searches"), 0);
        assert_eq!(count(&db, "cross_seed_snatches"), 0);
    }
    let now = asks(&db, id);
    let begun = db.begin_indexer_snatch(now, [7; 32], 90).unwrap();
    assert_eq!(begun, BegunSnatch::Begun);
    let key = SnatchKey {
        origin: CrossSeedOrigin::Indexer,
        origin_id: id,
        guid_hash: [7; 32],
    };
    assert_eq!(
        db.snatch(key).unwrap().unwrap().state,
        SnatchState::Fetching
    );
    let begun = db.begin_indexer_snatch(now, [7; 32], 90).unwrap();
    assert_eq!(begun, BegunSnatch::Not);
}

// The id of an indexer removed is no other's, the last one's included.
#[test]
fn the_id_of_an_indexer_is_given_once() {
    let db = Database::open_in_memory().unwrap();
    let add = || {
        let added = db.add_cross_seed_indexer(edit("https://indexer.test/", KeyEdit::Clear));
        added.unwrap().unwrap()
    };
    for id in 1..=3 {
        assert_eq!(add(), id);
        assert!(db.delete_cross_seed_indexer(id).unwrap());
    }
    // Those of a database that kept no count are not given again either.
    assert_eq!(add(), 4);
    execute(
        &db,
        "DELETE FROM settings WHERE key = 'cross_seed_last_indexer_id'",
        vec![],
    );
    assert_eq!(add(), 5);
}

// A search noted at a time to come is one of now once a sweep begins, for
// that indexer alone.
#[test]
fn a_search_of_a_time_to_come_is_one_of_now() {
    let db = Database::open_in_memory().unwrap();
    hold(&db, 2);
    for id in [1, 2] {
        let added = db.add_cross_seed_indexer(edit("https://indexer.test/", KeyEdit::Clear));
        assert_eq!(added.unwrap(), Some(id));
        for (torrent, at) in [(1, 5), (2, 900)] {
            db.note_cross_seed_search(asks(&db, id), JobId(torrent), at)
                .unwrap();
        }
    }
    db.begin_cross_seed_sweep(asks(&db, 1), 50).unwrap();
    let again = SearchAgain {
        last_by: 1000,
        first_from: 0,
    };
    let read = |id| -> Vec<(i64, u64)> {
        let page = db.cross_seed_search_again(id, again, None, 9).unwrap();
        page.into_iter()
            .map(|(place, _)| (place.last_at, place.job_id.0))
            .collect()
    };
    assert_eq!(read(1), [(5, 1), (50, 2)]);
    assert_eq!(read(2), [(5, 1), (900, 2)]);
}

// A torrent is read to be searched for while it has not been, or not for
// long enough, and not once its time is over; one whose download is not
// over, one on its way out and one made from another's files never are.
#[test]
fn the_torrents_to_search_for_are_read_by_page() {
    let db = Database::open_in_memory().unwrap();
    hold(&db, 9);
    for sql in [
        "UPDATE torrents SET completed_at_ms = NULL WHERE job_id = 7",
        "UPDATE torrents SET total_length = NULL WHERE job_id = 8",
        "INSERT INTO torrent_cross_seeds (job_id, source_job_id, origin, link_kind) \
         VALUES (9, 1, 'operator', 'reflink')",
    ] {
        execute(&db, sql, vec![]);
    }
    let added = db.add_cross_seed_indexer(edit("https://indexer.test/", KeyEdit::Clear));
    let id = added.unwrap().unwrap();
    // Searched for at 10, and 4 again at 20.
    for torrent in [2, 3, 4] {
        db.note_cross_seed_search(asks(&db, id), JobId(torrent), 10)
            .unwrap();
    }
    db.note_cross_seed_search(asks(&db, id), JobId(4), 20)
        .unwrap();
    assert_eq!(db.last_cross_seed_search(id).unwrap(), Some(20));
    let never = |after, limit| -> Vec<u64> {
        let page = db.cross_seed_never_searched(id, after, limit).unwrap();
        page.into_iter().map(|searchee| searchee.job_id.0).collect()
    };
    assert_eq!(never(None, 2), [1, 5]);
    assert_eq!(never(Some(JobId(5)), 9), [6]);
    let read = |last_by, first_from, after, limit| -> Vec<(i64, u64)> {
        let again = SearchAgain {
            last_by,
            first_from,
        };
        let page = db.cross_seed_search_again(id, again, after, limit);
        page.unwrap()
            .into_iter()
            .map(|(place, _)| (place.last_at, place.job_id.0))
            .collect()
    };
    assert_eq!(read(9, 0, None, 9), []);
    assert_eq!(read(10, 10, None, 9), [(10, 2), (10, 3)]);
    assert_eq!(read(20, 10, None, 1), [(10, 2)]);
    let past = SearchedPlace {
        last_at: 10,
        job_id: JobId(2),
    };
    assert_eq!(read(20, 10, Some(past), 9), [(10, 3), (20, 4)]);
    assert_eq!(read(20, 11, None, 9), []);
    let one = |torrent, last_by, first_from| {
        let again = SearchAgain {
            last_by,
            first_from,
        };
        let found = db.cross_seed_searchee(id, JobId(torrent), again);
        found.unwrap().is_some()
    };
    assert!(one(1, 0, 0) && one(4, 20, 10));
    assert!(!one(4, 19, 10) && !one(4, 20, 11));
    assert!((7..=10).all(|torrent| !one(torrent, 99, 0)));
}
