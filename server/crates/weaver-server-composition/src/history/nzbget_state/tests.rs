// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryQueries;
use crate::jobs::{FieldUpdate, JobUpdate};
use crate::operations::async_ops::OperationsAsyncOpsQueries;
use crate::persistence::Database;
use crate::persistence::sql_runtime::SqlRuntime;
use weaver_server_db::persistence::WriteLabel;

fn database_with_history() -> Database {
    let db = Database::open_in_memory().unwrap();
    db.insert_job_history(&crate::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 41,
        job_hash: None,
        name: "history fixture".into(),
        status: crate::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 100,
        downloaded_bytes: 100,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: [
            ("priority", "NORMAL"),
            ("obsolete", "remove me"),
            ("untouched", "original"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .into(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    db
}

// A test's own statement, written through the writer gate.
fn execute_sql(db: &Database, sql: &'static str) {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            Box::pin(async move {
                tx.execute(sql, &[]).await?;
                Ok(())
            })
        })
        .await
    })
    .unwrap()
}

fn hidden(db: &Database, job_id: u64) -> bool {
    db.nzbget_history_states(&[job_id]).unwrap()[&job_id].hidden
}

// An archive that cannot be accepted hides nothing, so the client still
// lists the entry and its next remove tries again.
#[test]
fn a_history_delete_whose_archive_fails_hides_nothing() {
    let db = database_with_history();
    execute_sql(
        &db,
        "CREATE TRIGGER reject_archive BEFORE INSERT ON async_operations \
         BEGIN SELECT RAISE(ABORT, 'injected archive failure'); END",
    );
    let error = db.archive_nzbget_history(&[41]).unwrap_err();
    assert!(error.to_string().contains("injected archive failure"));
    assert!(!hidden(&db, 41));

    execute_sql(&db, "DROP TRIGGER reject_archive");
    assert_eq!(db.archive_nzbget_history(&[41]).unwrap(), 1);
    assert!(hidden(&db, 41));
}

// An entry another operation holds is not archived, so it stays listed:
// the answer counts only the entries the archive took.
#[test]
fn a_history_delete_of_a_busy_entry_leaves_it_listed() {
    let db = database_with_history();
    let mut other = db.get_job_history(41).unwrap().unwrap();
    other.job_id = 42;
    db.insert_job_history(&other).unwrap();
    // A first archive holds 41 until the worker runs it.
    assert!(
        db.accept_archive_history(&[41])
            .unwrap()
            .operation_id
            .is_some()
    );

    assert_eq!(db.archive_nzbget_history(&[41]).unwrap(), 0);
    assert!(!hidden(&db, 41));
    assert_eq!(db.archive_nzbget_history(&[41, 42, 99]).unwrap(), 1);
    assert!(!hidden(&db, 41));
    assert!(hidden(&db, 42));
}

// One request's ids past SQLite's 32,766 binds hide every row named, in
// one call, and count only the rows that exist.
#[test]
fn hiding_many_rows_is_bind_safe() {
    let db = database_with_history();
    let mut ids: Vec<u64> = (1_000..34_000).collect();
    ids.push(41);
    assert_eq!(db.set_nzbget_history_rows_hidden(&ids, true).unwrap(), 1);
    assert!(db.nzbget_history_states(&[41]).unwrap()[&41].hidden);
    assert_eq!(db.set_nzbget_history_rows_hidden(&[], true).unwrap(), 0);
    assert_eq!(db.set_nzbget_history_rows_hidden(&[41], false).unwrap(), 1);
    assert!(!db.nzbget_history_states(&[41]).unwrap()[&41].hidden);
}

#[test]
fn history_metadata_edits_and_rename_preserve_intervening_updates() {
    let db = database_with_history();
    // Warm the row cache before either edit; both updates invalidate it.
    db.get_job_history(41).unwrap().unwrap();
    let update = JobUpdate {
        metadata_edits: vec![
            ("PRIORITY".into(), Some("HIGH".into())),
            ("OBSOLETE".into(), None),
        ],
        name: Some("renamed history".into()),
        ..Default::default()
    };
    db.update_job_history_fields(
        41,
        &JobUpdate {
            metadata_edits: vec![("later".into(), Some("other client".into()))],
            ..Default::default()
        },
    )
    .unwrap();
    db.update_job_history_fields(41, &update).unwrap();

    let row = db.get_job_history(41).unwrap().unwrap();
    assert_eq!(row.name, "renamed history");
    let metadata = row.metadata.to_vec();
    assert!(metadata.contains(&("untouched".into(), "original".into())));
    assert!(metadata.contains(&("later".into(), "other client".into())));
    assert!(metadata.contains(&("PRIORITY".into(), "HIGH".into())));
    assert_eq!(
        metadata
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case("priority"))
            .count(),
        1
    );
    assert!(
        !metadata
            .iter()
            .any(|(key, _)| key.eq_ignore_ascii_case("obsolete"))
    );
    assert_eq!(
        crate::ingest::renamed_title(&metadata),
        Some("renamed history")
    );
}

// An edit is refused whole when it grows the list past a bound; a row stored
// past a bound before the bounds existed stays editable as long as the edit
// does not grow it.
#[test]
fn history_edits_are_refused_only_when_they_grow_past_a_bound() {
    use crate::history::attributes::{AttributeLimit, MAX_ATTRIBUTE_KEY_BYTES, MAX_ATTRIBUTES};
    let db = database_with_history();
    let mut row = db.get_job_history(41).unwrap().unwrap();
    row.job_id = 43;
    let oversized = (0..MAX_ATTRIBUTES + 4)
        .map(|at| (format!("key{at}"), "v".to_string()))
        .collect::<Vec<_>>();
    row.metadata = oversized.as_slice().into();
    db.insert_job_history(&row).unwrap();
    let stored = |db: &Database, id| db.get_job_history(id).unwrap().unwrap().metadata.to_vec();

    let refusal = |error: crate::StateError| match error {
        crate::StateError::Refused(refusal) => {
            (refusal.code.as_str(), refusal.params["reason"].clone())
        }
        other => panic!("not a refusal: {other}"),
    };
    let grow = JobUpdate {
        metadata_edits: vec![("one-more".into(), Some("v".into()))],
        ..Default::default()
    };
    assert_eq!(
        refusal(db.update_job_history_fields(43, &grow).unwrap_err()),
        (
            "INVALID_INPUT",
            AttributeLimit::Count.reason().as_str().into()
        )
    );
    assert_eq!(stored(&db, 43), oversized);

    // A value changed in place and a key taken away are both taken.
    db.update_job_history_fields(
        43,
        &JobUpdate {
            metadata_edits: vec![("key0".into(), Some("w".into())), ("key1".into(), None)],
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(stored(&db, 43).len(), MAX_ATTRIBUTES + 3);

    // On a row inside the bounds a key past its bound is refused.
    let long_key = JobUpdate {
        metadata_edits: vec![("k".repeat(MAX_ATTRIBUTE_KEY_BYTES + 1), Some("v".into()))],
        ..Default::default()
    };
    assert_eq!(
        refusal(db.update_job_history_fields(41, &long_key).unwrap_err()),
        (
            "INVALID_INPUT",
            AttributeLimit::KeyBytes.reason().as_str().into()
        )
    );
    // Weaver's own keys are not counted: a rename always goes through.
    db.update_job_history_fields(
        43,
        &JobUpdate {
            name: Some("renamed".into()),
            ..Default::default()
        },
    )
    .unwrap();
}

// An RSS job from a full template is edited as a client job with that
// template would be: the pairs the RSS add appended are not counted.
#[test]
fn an_rss_jobs_history_edit_does_not_count_the_appended_pairs() {
    use crate::history::attributes::{AttributeLimit, MAX_ATTRIBUTES, RSS_ADDED_ATTRIBUTE_KEYS};
    let db = database_with_history();
    let rss_job = |job_id: u64, template: usize| {
        let mut row = db.get_job_history(41).unwrap().unwrap();
        row.job_id = job_id;
        let mut metadata = (0..template)
            .map(|at| (format!("key{at}"), "v".to_string()))
            .collect::<Vec<_>>();
        metadata.extend(
            RSS_ADDED_ATTRIBUTE_KEYS
                .iter()
                .map(|key| (key.to_string(), "x".repeat(200))),
        );
        row.metadata = metadata.as_slice().into();
        db.insert_job_history(&row).unwrap();
    };
    let edit = |job_id, edits: Vec<(String, Option<String>)>| {
        db.update_job_history_fields(
            job_id,
            &JobUpdate {
                metadata_edits: edits,
                ..Default::default()
            },
        )
    };
    let stored = |job_id| {
        db.get_job_history(job_id)
            .unwrap()
            .unwrap()
            .metadata
            .to_vec()
    };

    // A full template: a value changed in place, a key swapped for another.
    rss_job(44, MAX_ATTRIBUTES);
    edit(44, vec![("key0".into(), Some("w".into()))]).unwrap();
    edit(
        44,
        vec![("key1".into(), None), ("swapped".into(), Some("v".into()))],
    )
    .unwrap();
    assert_eq!(
        stored(44).len(),
        MAX_ATTRIBUTES + RSS_ADDED_ATTRIBUTE_KEYS.len()
    );
    // One more client key is past the client bound.
    match edit(44, vec![("one-more".into(), Some("v".into()))]).unwrap_err() {
        crate::StateError::Refused(refusal) => assert_eq!(
            refusal.params["reason"],
            weaver_json::Value::from(AttributeLimit::Count.reason().as_str())
        ),
        other => panic!("not a refusal: {other}"),
    }

    // A template one short of full takes one more key beside the RSS pairs.
    rss_job(45, MAX_ATTRIBUTES - 1);
    edit(45, vec![("one-more".into(), Some("v".into()))]).unwrap();
    assert_eq!(
        stored(45).len(),
        MAX_ATTRIBUTES + RSS_ADDED_ATTRIBUTE_KEYS.len()
    );
}

#[test]
fn history_rename_only_and_metadata_replacement_keep_their_semantics() {
    let db = database_with_history();
    db.update_job_history_fields(
        41,
        &JobUpdate {
            name: Some("rename only".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let row = db.get_job_history(41).unwrap().unwrap();
    let metadata = row.metadata.to_vec();
    assert!(metadata.contains(&("untouched".into(), "original".into())));
    assert_eq!(crate::ingest::renamed_title(&metadata), Some("rename only"));

    db.update_job_history_fields(
        41,
        &JobUpdate {
            metadata: FieldUpdate::Set(vec![("replacement".into(), "initial".into())]),
            metadata_edits: vec![("REPLACEMENT".into(), Some("final".into()))],
            name: Some("replacement title".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let row = db.get_job_history(41).unwrap().unwrap();
    let metadata = row.metadata.to_vec();
    assert_eq!(metadata.len(), 2);
    assert!(metadata.contains(&("REPLACEMENT".into(), "final".into())));
    assert_eq!(
        crate::ingest::renamed_title(&metadata),
        Some("replacement title")
    );

    db.update_job_history_fields(
        41,
        &JobUpdate {
            metadata: FieldUpdate::Clear,
            metadata_edits: vec![("after-clear".into(), Some("value".into()))],
            ..Default::default()
        },
    )
    .unwrap();
    let row = db.get_job_history(41).unwrap().unwrap();
    assert_eq!(
        row.metadata.to_vec(),
        vec![("after-clear".into(), "value".into())]
    );
    assert!(
        !db.update_job_history_fields(42, &JobUpdate::default())
            .unwrap()
    );
}

// An NZBGet edit of a history row changes what the attribute filters find:
// a pair taken away or changed is no longer found, and a pair added is.
#[test]
fn history_edits_change_what_the_attribute_filters_find() {
    use crate::history::model::{HistoryFilter, HistoryMetadataEquals};
    let db = database_with_history();
    let equals = |db: &Database, key: &str, value: &str| {
        db.list_job_history(&HistoryFilter {
            metadata_equals: Some(HistoryMetadataEquals {
                key: key.to_string(),
                value: value.to_string(),
            }),
            ..Default::default()
        })
        .unwrap()
        .into_iter()
        .map(|row| row.job_id)
        .collect::<Vec<_>>()
    };
    let has_key = |db: &Database, key: &str| {
        db.count_job_history(&HistoryFilter {
            metadata_has_key: Some(key.to_string()),
            ..Default::default()
        })
        .unwrap()
    };
    assert_eq!(equals(&db, "priority", "NORMAL"), vec![41]);
    assert_eq!(has_key(&db, "obsolete"), 1);

    db.update_job_history_fields(
        41,
        &JobUpdate {
            metadata_edits: vec![
                ("priority".into(), Some("HIGH".into())),
                ("obsolete".into(), None),
                ("added".into(), Some("yes".into())),
            ],
            ..Default::default()
        },
    )
    .unwrap();

    assert!(equals(&db, "priority", "NORMAL").is_empty());
    assert_eq!(equals(&db, "priority", "HIGH"), vec![41]);
    assert_eq!(has_key(&db, "obsolete"), 0);
    assert_eq!(equals(&db, "added", "yes"), vec![41]);
    assert_eq!(equals(&db, "untouched", "original"), vec![41]);
}
