// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 215 is SQL alone: the script runs of rules that have not begun.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// Two rules as 214 held them.
pub(crate) const RULES: &str = "
    INSERT INTO rules (id, name, family, mode, revision, position, max_actions_per_run,
                       grace_seconds, created_at_ms, updated_at_ms)
        VALUES (1, 'One', 'job', 'enabled', 1, 0, 10, 0, 1, 1),
               (2, 'Two', 'job', 'enabled', 1, 1, 10, 0, 1, 1);";

/// Runs are held in the order they were granted, each once, and go with their
/// rule.
pub(crate) async fn runs_are_held_once_and_go_with_their_rule(db: &StoreDatastore) {
    let held = async || -> Vec<(i64, i64, String)> {
        SqlRuntime::fetch_all(
            db.read_exec(),
            "SELECT rule_id, job_id, instance_id FROM rule_script_runs ORDER BY id",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| {
            (
                row.i64("rule_id").unwrap(),
                row.i64("job_id").unwrap(),
                row.text("instance_id").unwrap(),
            )
        })
        .collect()
    };
    let run = async |sql: &str| SqlRuntime::execute(db.write_exec(), sql, &[]).await;
    let add = "INSERT INTO rule_script_runs (rule_id, job_id, instance_id) VALUES ";
    run(&format!("{add} (2, 7, 'b'), (1, 9, 'a'), (1, 7, 'a')"))
        .await
        .unwrap();
    assert!(run(&format!("{add} (1, 9, 'a')")).await.is_err());
    assert!(run(&format!("{add} (3, 9, 'a')")).await.is_err());
    assert_eq!(
        held().await,
        [
            (2, 7, "b".to_owned()),
            (1, 9, "a".to_owned()),
            (1, 7, "a".to_owned())
        ]
    );
    run("DELETE FROM rules WHERE id = 1").await.unwrap();
    assert_eq!(held().await, [(2, 7, "b".to_owned())]);
}

#[tokio::test]
async fn an_upgraded_instance_holds_the_runs_that_have_not_begun() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(214, &directory, RULES).await;
    runs_are_held_once_and_go_with_their_rule(&db.datastore()).await;
}
