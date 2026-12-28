// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;
use weaver_torrent::TorrentFormat;

use super::file_index_tests::{add, execute, made};
use super::model::{CrossSeedOrigin, CrossSeedSourceKind};
use super::persistence::TorrentsPersistenceInsertTorrentQueries;
use super::search_sources::{
    AddedSource, AskedSource, CrossSeedSearchSources, EditedSource, LastFault, MAX_SEARCH_SOURCES,
    SearchAgain, SearchFault, SearchHeader, SearchMethod, SearchParts, SearchSourceEdit,
    SearchSourceState, SearchedPlace, SecretEdit, SourceSecret,
};
use super::snatches::{BegunSnatch, CrossSeedSnatches, SnatchKey, SnatchState};
use super::test_fixture::torrent;
use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::persistence::Database;
use crate::persistence::encryption::EncryptionKey;
use crate::persistence::sql_runtime::SqlRuntime;

const KEY: &str = "s0urcesecret";
const TORRENT: CrossSeedSourceKind = CrossSeedSourceKind::Torrent;

fn header(name: &str, value: &str) -> SearchHeader {
    SearchHeader {
        name: name.to_owned(),
        value: value.to_owned(),
    }
}

fn edit(url: &str, secret: SecretEdit) -> SearchSourceEdit {
    SearchSourceEdit {
        name: "A source".to_owned(),
        enabled: true,
        method: SearchMethod::Post,
        url: url.to_owned(),
        headers: vec![header("X-B", "{key}"), header("Content-Type", "text/plain")],
        body: Some("{query}".to_owned()),
        secret,
        needs_secret: false,
        linked: Vec::new(),
    }
}

fn add_source(db: &Database, secret: SecretEdit) -> u32 {
    let new = edit("https://files.test/", secret);
    match db.add_cross_seed_search_source(new).unwrap() {
        AddedSource::Added(id) => id,
        AddedSource::Full | AddedSource::NoSecret | AddedSource::LinkedGone => {
            panic!("it is added")
        }
    }
}

// Source `id` as it is asked now.
fn asks(db: &Database, id: u32) -> AskedSource {
    db.cross_seed_search_source(id).unwrap().unwrap().asked()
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
        add(db, id, &made(&[("a.iso", &data)], TorrentFormat::V1));
    }
    execute(
        db,
        "UPDATE torrents SET completed_at_ms = 1, total_length = 300, retiring = NULL",
        vec![],
    );
}

// The secret is stored sealed, is never shown, is kept by an edit that gives
// none, and a start with another instance key is refused over it.
#[test]
fn a_sources_secret_is_sealed() {
    let db = Database::open_in_memory().unwrap();
    let id = add_source(&db, SecretEdit::Set(KEY.to_owned()));
    let source = db.cross_seed_search_source(id).unwrap().unwrap();
    assert_eq!(source.secret, SourceSecret::Open(KEY.to_owned()));
    assert!(!format!("{source:?}").contains(KEY));
    let datastore = db.datastore();
    let stored = db
        .run_sql_blocking_read(async move {
            let sql = "SELECT secret FROM cross_seed_search_sources";
            SqlRuntime::fetch_all(datastore.read_exec(), sql, &[]).await?[0].text("secret")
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

    let url = "https://files.test/";
    let edits = |edit| db.edit_cross_seed_search_source(id, edit).unwrap();
    db.snooze_cross_seed_search_source(asks(&db, id), 90)
        .unwrap();
    db.begin_cross_seed_sweep(asks(&db, id), 50).unwrap();
    let learned = SearchSourceState {
        snoozed_until: Some(90),
        swept_at: Some(50),
        last_fault: None,
    };
    assert_eq!(edits(edit(url, SecretEdit::Keep)), EditedSource::Edited);
    assert_eq!(db.cross_seed_search_source(id).unwrap().unwrap(), source);
    assert_eq!(db.cross_seed_search_source_state(id).unwrap(), learned);
    assert_eq!(edits(edit(url, SecretEdit::Clear)), EditedSource::Edited);
    let cleared = db.cross_seed_search_source(id).unwrap().unwrap();
    assert_eq!(cleared.secret, SourceSecret::None);

    // One whose request holds it is not left without it, nor made so.
    for secret in [SecretEdit::Keep, SecretEdit::Clear] {
        let holds = SearchSourceEdit {
            needs_secret: true,
            ..edit(url, secret)
        };
        assert_eq!(edits(holds.clone()), EditedSource::NoSecret);
        let added = db.add_cross_seed_search_source(holds).unwrap();
        assert_eq!(added, AddedSource::NoSecret);
    }
    let none = db.edit_cross_seed_search_source(9, edit(url, SecretEdit::Keep));
    assert_eq!(none.unwrap(), EditedSource::Gone);
}

// The headers of a source are read in the order they were written, with its
// body; an edit gives all of them anew, and touches no other source's.
#[test]
fn a_sources_headers_and_body_are_kept_as_written() {
    let db = Database::open_in_memory().unwrap();
    let (one, two) = (
        add_source(&db, SecretEdit::Clear),
        add_source(&db, SecretEdit::Clear),
    );
    let written = SearchParts {
        generation: asks(&db, one).generation,
        headers: vec![header("X-B", "{key}"), header("Content-Type", "text/plain")],
        body: Some("{query}".to_owned()),
    };
    let read = |ids: &[u32]| db.cross_seed_search_parts(ids).unwrap();
    let both = read(&[one, two, 9]);
    assert_eq!(both.len(), 2);
    assert!(both.values().all(|parts| *parts == written));
    assert!(read(&[]).is_empty());
    // What is printed of them holds neither a value nor the body.
    let printed = format!("{written:?}");
    assert!(!printed.contains("{query}") && !printed.contains("{key}"));

    let anew = SearchSourceEdit {
        method: SearchMethod::Get,
        headers: vec![header("X-A", "a")],
        body: None,
        ..edit("https://files.test/", SecretEdit::Keep)
    };
    let edited = db.edit_cross_seed_search_source(one, anew);
    assert_eq!(edited.unwrap(), EditedSource::Edited);
    let both = read(&[one, two]);
    assert_eq!(both[&one].headers, [header("X-A", "a")]);
    assert_eq!(both[&one].body, None);
    assert_eq!(both[&one].generation, asks(&db, one).generation);
    assert_eq!(both[&two], written);
    let one = db.cross_seed_search_source(one).unwrap().unwrap();
    assert_eq!(one.method, SearchMethod::Get);
}

#[test]
fn only_so_many_sources_are_kept() {
    let db = Database::open_in_memory().unwrap();
    for _ in 0..MAX_SEARCH_SOURCES {
        add_source(&db, SecretEdit::Clear);
    }
    let added = db.add_cross_seed_search_source(edit("https://files.test/", SecretEdit::Clear));
    assert_eq!(added.unwrap(), AddedSource::Full);
}

// Every row of a source goes with it, and none of another; what it was
// searched for goes with the torrent, and nothing is written of either once
// it is gone.
#[test]
fn a_sources_rows_go_with_it() {
    let db = Database::open_in_memory().unwrap();
    hold(&db, 2);
    let key = |origin_id| SnatchKey {
        origin: CrossSeedOrigin::Search,
        origin_id,
        guid_hash: [7; 32],
    };
    for id in [1, 2] {
        assert_eq!(add_source(&db, SecretEdit::Clear), id);
        db.begin_cross_seed_sweep(asks(&db, id), 1).unwrap();
        for torrent in [1, 2] {
            db.note_cross_seed_search(asks(&db, id), TORRENT, JobId(torrent), 5)
                .unwrap();
        }
        assert_eq!(db.begin_snatch(key(id), 1).unwrap(), None);
    }
    let rows = || {
        [
            "cross_seed_search_sources",
            "cross_seed_search_source_headers",
            "cross_seed_search_source_state",
            "cross_seed_searches",
            "cross_seed_snatches",
        ]
        .map(|table| count(&db, table))
    };
    assert_eq!(rows(), [2, 4, 2, 4, 2]);
    assert!(db.delete_torrent(JobId(1)).unwrap());
    assert_eq!(rows(), [2, 4, 2, 2, 2]);
    let gone = asks(&db, 1);
    assert!(db.delete_cross_seed_search_source(1).unwrap());
    assert!(!db.delete_cross_seed_search_source(1).unwrap());
    db.snooze_cross_seed_search_source(gone, 9).unwrap();
    db.begin_cross_seed_sweep(gone, 9).unwrap();
    db.note_cross_seed_search(gone, TORRENT, JobId(2), 9)
        .unwrap();
    db.note_cross_seed_search(asks(&db, 2), TORRENT, JobId(1), 9)
        .unwrap();
    assert_eq!(rows(), [1, 2, 1, 1, 1]);
    assert_eq!(db.snatch(key(1)).unwrap(), None);
    assert!(db.snatch(key(2)).unwrap().is_some());
}

// What a source answered to one request, or with one secret, is written on it
// for no other: nor does a snooze outlast either.
#[test]
fn nothing_is_written_of_a_source_asked_otherwise() {
    let db = Database::open_in_memory().unwrap();
    hold(&db, 1);
    let id = add_source(&db, SecretEdit::Set(KEY.to_owned()));
    let same = || edit("https://files.test/", SecretEdit::Keep);
    let named = SearchSourceEdit {
        name: "Another".to_owned(),
        ..same()
    };
    let (other, get) = (edit("https://files.test/b", SecretEdit::Keep), || {
        SearchSourceEdit {
            method: SearchMethod::Get,
            ..same()
        }
    });
    let bodiless = || SearchSourceEdit {
        body: None,
        ..get()
    };
    let headless = || SearchSourceEdit {
        headers: vec![],
        ..bodiless()
    };
    let secret = |secret| SearchSourceEdit {
        secret,
        ..headless()
    };
    for (edit, anew) in [
        (same(), false),
        (named, false),
        (other, true),
        (get(), true),
        (bodiless(), true),
        (headless(), true),
        (secret(SecretEdit::Set("another".to_owned())), true),
        (secret(SecretEdit::Clear), true),
    ] {
        let was = asks(&db, id);
        db.snooze_cross_seed_search_source(was, 90).unwrap();
        let edited = db.edit_cross_seed_search_source(id, edit).unwrap();
        assert_eq!(edited, EditedSource::Edited);
        assert_eq!(asks(&db, id) != was, anew);
        let state = db.cross_seed_search_source_state(id).unwrap();
        assert_eq!(state.snoozed_until.is_none(), anew);
        if !anew {
            continue;
        }
        db.snooze_cross_seed_search_source(was, 90).unwrap();
        db.begin_cross_seed_sweep(was, 90).unwrap();
        db.note_cross_seed_search(was, TORRENT, JobId(1), 90)
            .unwrap();
        let begun = db.begin_search_snatch(was, [7; 32], 90).unwrap();
        assert_eq!(begun, BegunSnatch::Changed);
        assert_eq!(
            db.cross_seed_search_source_state(id).unwrap(),
            SearchSourceState::default()
        );
        assert_eq!(count(&db, "cross_seed_searches"), 0);
        assert_eq!(count(&db, "cross_seed_snatches"), 0);
    }
    let now = asks(&db, id);
    let begun = db.begin_search_snatch(now, [7; 32], 90).unwrap();
    assert_eq!(begun, BegunSnatch::Begun);
    let key = SnatchKey {
        origin: CrossSeedOrigin::Search,
        origin_id: id,
        guid_hash: [7; 32],
    };
    assert_eq!(
        db.snatch(key).unwrap().unwrap().state,
        SnatchState::Fetching
    );
    let begun = db.begin_search_snatch(now, [7; 32], 90).unwrap();
    assert_eq!(begun, BegunSnatch::Not);
}

// The id of a source removed is no other's, the last one's included.
#[test]
fn the_id_of_a_source_is_given_once() {
    let db = Database::open_in_memory().unwrap();
    let add = || add_source(&db, SecretEdit::Clear);
    for id in 1..=3 {
        assert_eq!(add(), id);
        assert!(db.delete_cross_seed_search_source(id).unwrap());
    }
    // Those of a database that kept no count are not given again either.
    assert_eq!(add(), 4);
    execute(
        &db,
        "DELETE FROM settings WHERE key = 'cross_seed_last_search_source_id'",
        vec![],
    );
    assert_eq!(add(), 5);
}

// A search noted at a time to come is one of now once a sweep begins, for
// that source alone.
#[test]
fn a_search_of_a_time_to_come_is_one_of_now() {
    let db = Database::open_in_memory().unwrap();
    hold(&db, 2);
    for id in [1, 2] {
        assert_eq!(add_source(&db, SecretEdit::Clear), id);
        for (torrent, at) in [(1, 5), (2, 900)] {
            db.note_cross_seed_search(asks(&db, id), TORRENT, JobId(torrent), at)
                .unwrap();
        }
    }
    db.begin_cross_seed_sweep(asks(&db, 1), 50).unwrap();
    let again = SearchAgain {
        last_by: 1000,
        first_from: 0,
    };
    let read = |id| -> Vec<(i64, u64)> {
        let page = db
            .cross_seed_search_again(id, false, again, None, 9)
            .unwrap();
        page.into_iter()
            .map(|(place, _)| (place.last_at, place.job_id.0))
            .collect()
    };
    assert_eq!(read(1), [(5, 1), (50, 2)]);
    assert_eq!(read(2), [(5, 1), (900, 2)]);
}

// Each fault is read back as it was kept, the last one only, until the source
// is asked another way; one learnt of another request is not kept.
#[test]
fn the_last_fault_of_a_source_is_kept() {
    let db = Database::open_in_memory().unwrap();
    let id = add_source(&db, SecretEdit::Clear);
    let last = || db.cross_seed_search_source_state(id).unwrap().last_fault;
    assert_eq!(last(), None);
    for (at, fault) in (1..).zip(
        SearchFault::ALL
            .into_iter()
            .chain([SearchFault::Status(Some(503))]),
    ) {
        db.note_cross_seed_search_fault(asks(&db, id), fault, at)
            .unwrap();
        assert_eq!(last(), Some(LastFault { fault, at }));
    }
    execute(
        &db,
        "UPDATE cross_seed_search_source_state SET fault = 'later'",
        vec![],
    );
    assert_eq!(last().map(|last| last.fault), Some(SearchFault::Unknown));

    let before = asks(&db, id);
    let url = "https://other.test/";
    let edited = db.edit_cross_seed_search_source(id, edit(url, SecretEdit::Keep));
    assert_eq!(edited.unwrap(), EditedSource::Edited);
    assert_eq!(last(), None);
    db.note_cross_seed_search_fault(before, SearchFault::Tls, 9)
        .unwrap();
    assert_eq!(last(), None);
}

// A hash of twenty bytes is held as a v1 hash or as the start of a v2 one,
// and one of 32 as a v2 hash only, however many are asked about.
#[test]
fn held_torrents_are_told_by_either_hash() {
    let db = Database::open_in_memory().unwrap();
    let hold = |id, v1, v2| {
        db.insert_torrent(&torrent(id, v1, v2), &[]).unwrap();
    };
    hold(1, Some([1; 20]), None);
    hold(2, None, Some([2; 32]));
    hold(3, Some([3; 20]), Some([4; 32]));
    let short: Vec<[u8; 20]> = (0..=9).map(|byte| [byte; 20]).collect();
    let held = db.held_short_hashes(&short).unwrap();
    assert_eq!(held, [1, 2, 3, 4].map(|byte| [byte; 20]).into());
    let long: Vec<[u8; 32]> = (0..=9).map(|byte| [byte; 32]).collect();
    let held = db.held_v2_hashes(&long).unwrap();
    assert_eq!(held, [2, 4].map(|byte| [byte; 32]).into());
    let many: Vec<[u8; 20]> = (0..450u32)
        .map(|n| {
            let mut hash = [9; 20];
            hash[..4].copy_from_slice(&n.to_be_bytes());
            hash
        })
        .chain([[2; 20]])
        .collect();
    assert_eq!(db.held_short_hashes(&many).unwrap(), [[2; 20]].into());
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
        "INSERT INTO torrent_cross_seeds (job_id, source_kind, source_job_id, origin, link_kind) \
         VALUES (9, 'torrent', 1, 'operator', 'reflink')",
    ] {
        execute(&db, sql, vec![]);
    }
    let id = add_source(&db, SecretEdit::Clear);
    // Searched for at 10, and 4 again at 20.
    for torrent in [2, 3, 4] {
        db.note_cross_seed_search(asks(&db, id), TORRENT, JobId(torrent), 10)
            .unwrap();
    }
    db.note_cross_seed_search(asks(&db, id), TORRENT, JobId(4), 20)
        .unwrap();
    // One never searched has no last search.
    let other = add_source(&db, SecretEdit::Clear);
    assert_eq!(db.last_cross_seed_searches().unwrap(), [(id, 20)].into());
    db.note_cross_seed_search(asks(&db, other), TORRENT, JobId(2), 7)
        .unwrap();
    assert_eq!(
        db.last_cross_seed_searches().unwrap(),
        [(id, 20), (other, 7)].into()
    );
    let never = |after, limit| -> Vec<u64> {
        let page = db
            .cross_seed_never_searched(id, false, after, limit)
            .unwrap();
        page.into_iter().map(|searchee| searchee.job_id.0).collect()
    };
    assert_eq!(never(None, 2), [1, 5]);
    assert_eq!(never(Some(JobId(5)), 9), [6]);
    let read = |last_by, first_from, after, limit| -> Vec<(i64, u64)> {
        let again = SearchAgain {
            last_by,
            first_from,
        };
        let page = db.cross_seed_search_again(id, false, again, after, limit);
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
        let found = db.cross_seed_searchee(id, TORRENT, JobId(torrent), again);
        found.unwrap().is_some()
    };
    assert!(one(1, 0, 0) && one(4, 20, 10));
    assert!(!one(4, 19, 10) && !one(4, 20, 11));
    assert!((7..=10).all(|torrent| !one(torrent, 99, 0)));
}
