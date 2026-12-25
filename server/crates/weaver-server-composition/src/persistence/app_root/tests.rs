// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use std::path::Path;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_jobs::jobs::working_dir::{
    OutputDirOwner, mark_weaver_owned_output_dir, mark_weaver_owned_working_dir, output_dir_owner,
    owned_working_directory,
};

use super::*;
use crate::persistence::database_target::DatabaseTarget;

const OLD: &str = "/apps/one";
const NEW: &str = "/apps/the second";

fn root(path: &str) -> AppRoot {
    AppRoot::parse(path.into()).unwrap()
}

// `check` on SQLite, and on PostgreSQL in a schema of its own on the server
// `WEAVER_TEST_POSTGRES_URL` names; that half is skipped when it names none.
async fn on_each_engine(name: &str, check: fn(&Database)) {
    tokio::task::spawn_blocking(move || check(&Database::open_in_memory().unwrap()))
        .await
        .unwrap();
    let Some((admin, schema, url)) =
        crate::persistence::connection::test_schema::create_postgres_test_schema(name).await
    else {
        return;
    };
    tokio::task::spawn_blocking(move || {
        check(&Database::open_target(DatabaseTarget::PostgresUrl(url)).unwrap());
    })
    .await
    .unwrap();
    crate::persistence::connection::test_schema::execute_schema_ddl(
        &admin,
        format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
    )
    .await;
}

fn text(value: &str) -> SqlArg {
    SqlArg::Text(value.to_owned())
}

fn execute(db: &Database, sql: &'static str, args: Vec<SqlArg>) {
    let datastore = db.datastore();
    db.run_sql_blocking(
        async move { SqlRuntime::execute(datastore.write_exec(), sql, &args).await },
    )
    .unwrap();
}

fn texts(db: &Database, sql: &'static str) -> Vec<Option<String>> {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::fetch_all(datastore.read_exec(), sql, &[])
            .await?
            .iter()
            .map(|row| row.opt_text("found"))
            .collect()
    })
    .unwrap()
}

fn history(db: &Database, job_id: i64, output_dir: &str, nzb_path: Option<&str>) {
    execute(
        db,
        "INSERT INTO job_history (job_id, name, status, output_dir, nzb_path, created_at, completed_at) \
         VALUES ({}, 'job', 'complete', {}, {}, 1, 1)",
        vec![
            SqlArg::I64(job_id),
            text(output_dir),
            SqlArg::OptText(nzb_path.map(str::to_owned)),
        ],
    );
}

fn output_dirs(db: &Database) -> Vec<String> {
    texts(
        db,
        "SELECT output_dir AS found FROM job_history ORDER BY job_id",
    )
    .into_iter()
    .flatten()
    .collect()
}

fn history_file(db: &Database, job_id: i64, path: &str) {
    execute(
        db,
        "INSERT INTO job_history_files (job_id, path) VALUES ({}, {})",
        vec![SqlArg::I64(job_id), text(path)],
    );
}

fn moved(table: &'static str, rows: u64) -> TableMoved {
    TableMoved { table, rows }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_run_stores_the_root_and_moves_nothing() {
    on_each_engine("app_root_first", |db| {
        db.set_setting("data_dir", "/apps/zero/data").unwrap();
        history(db, 1, "/apps/zero/complete/a", None);

        assert_eq!(
            db.follow_app_root(&root(OLD)).unwrap(),
            AppRootOutcome::Recorded
        );
        assert_eq!(db.get_setting(APP_ROOT_KEY).unwrap().as_deref(), Some(OLD));
        assert_eq!(
            db.get_setting("data_dir").unwrap().as_deref(),
            Some("/apps/zero/data")
        );
        assert_eq!(output_dirs(db), ["/apps/zero/complete/a"]);

        // The same folder, however its end is written.
        assert_eq!(
            db.follow_app_root(&root("/apps/one/")).unwrap(),
            AppRootOutcome::Unchanged
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_root_and_what_is_under_it_move_and_a_sibling_stays() {
    on_each_engine("app_root_under", |db| {
        db.follow_app_root(&root(OLD)).unwrap();
        db.set_setting("data_dir", OLD).unwrap();
        db.set_setting("complete_dir", "/apps/one/complete")
            .unwrap();
        db.set_setting("intermediate_dir", "/apps/oneX/incomplete")
            .unwrap();
        db.set_setting("watch_folder.path", "relative/one").unwrap();
        // Not a path setting, whatever its value.
        db.set_setting("not.a.path", "/apps/one/complete").unwrap();
        history(db, 1, "/apps/one/complete/a", Some("/elsewhere/a.nzb"));
        history(db, 2, "/apps/oneX/complete/b", Some("/apps/one/nzb/b.nzb"));
        history(db, 3, "/mnt/apps/one/c", None);

        assert_eq!(
            db.follow_app_root(&root(NEW)).unwrap(),
            AppRootOutcome::Moved(vec![moved("settings", 2), moved("job_history", 2)])
        );
        for (key, value) in [
            (APP_ROOT_KEY, NEW),
            ("data_dir", NEW),
            ("complete_dir", "/apps/the second/complete"),
            ("intermediate_dir", "/apps/oneX/incomplete"),
            ("watch_folder.path", "relative/one"),
            ("not.a.path", "/apps/one/complete"),
        ] {
            assert_eq!(db.get_setting(key).unwrap().as_deref(), Some(value));
        }
        assert_eq!(
            output_dirs(db),
            [
                "/apps/the second/complete/a",
                "/apps/oneX/complete/b",
                "/mnt/apps/one/c"
            ]
        );
        assert_eq!(
            texts(
                db,
                "SELECT nzb_path AS found FROM job_history ORDER BY job_id"
            ),
            [
                Some("/elsewhere/a.nzb".to_owned()),
                Some("/apps/the second/nzb/b.nzb".to_owned()),
                None
            ]
        );

        // A second run finds nothing left to do.
        assert_eq!(
            db.follow_app_root(&root(NEW)).unwrap(),
            AppRootOutcome::Unchanged
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_root_is_no_pattern_and_is_counted_in_characters() {
    on_each_engine("app_root_pattern", |db| {
        db.follow_app_root(&root("/apps/100%_é")).unwrap();
        history(db, 1, "/apps/100%_é/50%_ü/a", None);
        history(db, 2, "/apps/100 of é/a", None);
        history(db, 3, "/APPS/100%_é/a", None);

        assert_eq!(
            db.follow_app_root(&root("/apps/_%")).unwrap(),
            AppRootOutcome::Moved(vec![moved("job_history", 1)])
        );
        assert_eq!(
            output_dirs(db),
            ["/apps/_%/50%_ü/a", "/apps/100 of é/a", "/APPS/100%_é/a"]
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_cut_short_goes_on_where_it_stopped() {
    on_each_engine("app_root_resume", |db| {
        db.follow_app_root(&root(OLD)).unwrap();
        // What an earlier run moved before it was killed, and what it did not
        // reach; the stored root is still the old one.
        db.set_setting("data_dir", "/apps/the second/data").unwrap();
        history(db, 1, "/apps/the second/complete/a", None);
        history(db, 2, "/apps/one/complete/b", None);
        history_file(db, 1, "/apps/the second/complete/a/a.mkv");
        history_file(db, 2, "/apps/one/complete/b/b.mkv");

        assert_eq!(
            db.follow_app_root(&root(NEW)).unwrap(),
            AppRootOutcome::Moved(vec![moved("job_history", 1), moved("job_history_files", 1)])
        );
        assert_eq!(
            db.get_setting("data_dir").unwrap().as_deref(),
            Some("/apps/the second/data")
        );
        assert_eq!(
            output_dirs(db),
            ["/apps/the second/complete/a", "/apps/the second/complete/b"]
        );
        assert_eq!(db.get_setting(APP_ROOT_KEY).unwrap().as_deref(), Some(NEW));
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_path_its_job_already_has_under_the_new_root_does_not_stop_the_run() {
    on_each_engine("app_root_taken", |db| {
        db.follow_app_root(&root(OLD)).unwrap();
        history_file(db, 1, "/apps/one/a.mkv");
        history_file(db, 1, "/apps/the second/a.mkv");
        history_file(db, 2, "/apps/one/a.mkv");

        assert_eq!(
            db.follow_app_root(&root(NEW)).unwrap(),
            AppRootOutcome::Moved(vec![moved("job_history_files", 1)])
        );
        assert_eq!(
            texts(
                db,
                "SELECT path AS found FROM job_history_files WHERE job_id = 2"
            ),
            [Some("/apps/the second/a.mkv".to_owned())]
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_growing_table_moves_batch_by_batch() {
    on_each_engine("app_root_batches", |db| {
        db.follow_app_root(&root(OLD)).unwrap();
        // Ids with gaps, and a job with more files than a batch takes.
        let ids = [1, 2, 5, 9, 40, 41, 300];
        for id in ids {
            history(db, id, &format!("/apps/one/{id}"), None);
        }
        for file in 0..5 {
            history_file(db, 5, &format!("/apps/one/5/{file}"));
        }
        history_file(db, 9, "/apps/one/9/0");

        assert_eq!(
            db.follow_app_root_in(&root(NEW), 2).unwrap(),
            AppRootOutcome::Moved(vec![moved("job_history", 7), moved("job_history_files", 6)])
        );
        assert_eq!(
            output_dirs(db),
            ids.map(|id| format!("/apps/the second/{id}"))
        );
        assert!(
            texts(db, "SELECT path AS found FROM job_history_files")
                .iter()
                .flatten()
                .all(|path| path.starts_with("/apps/the second/"))
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_attribute_that_names_a_folder_moves() {
    on_each_engine("app_root_attributes", |db| {
        db.follow_app_root(&root(OLD)).unwrap();
        for (position, key) in [(0, "note"), (1, EXISTING_DIR_ATTRIBUTE_KEY)] {
            execute(
                db,
                "INSERT INTO job_attributes (job_id, position, key, value) VALUES (1, {}, {}, {})",
                vec![SqlArg::I64(position), text(key), text("/apps/one/have")],
            );
        }

        assert_eq!(
            db.follow_app_root(&root(NEW)).unwrap(),
            AppRootOutcome::Moved(vec![moved("job_attributes", 1)])
        );
        assert_eq!(
            texts(
                db,
                "SELECT value AS found FROM job_attributes ORDER BY position"
            ),
            [
                Some("/apps/one/have".to_owned()),
                Some("/apps/the second/have".to_owned())
            ]
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_folders_weaver_marked_are_still_its_own_after_a_move() {
    on_each_engine("app_root_markers", |db| {
        let temp = tempfile::tempdir().unwrap();
        let (old, new) = (temp.path().join("one"), temp.path().join("two"));
        let app_root = |path: &Path| AppRoot::parse(path.as_os_str().to_owned()).unwrap();
        db.follow_app_root(&app_root(&old)).unwrap();
        // No setting names the intermediate folder: it is the data folder's.
        db.set_setting("data_dir", old.join("data").to_str().unwrap())
            .unwrap();
        let working = old.join("data/intermediate/job");
        std::fs::create_dir_all(&working).unwrap();
        mark_weaver_owned_working_dir(
            &Location::local(old.join("data/intermediate")),
            &Location::local(&working),
            JobId(9),
        )
        .unwrap();
        // More delivered folders than a page takes, and one that is gone.
        for id in 1..=5 {
            let delivered = old.join(format!("complete/{id}"));
            std::fs::create_dir_all(&delivered).unwrap();
            mark_weaver_owned_output_dir(&Location::local(&delivered), JobId(id)).unwrap();
            history(db, id as i64, delivered.to_str().unwrap(), None);
        }
        std::fs::remove_dir_all(old.join("complete/2")).unwrap();
        std::fs::rename(&old, &new).unwrap();

        assert_eq!(
            db.follow_app_root_in(&app_root(&new), 2).unwrap(),
            AppRootOutcome::Moved(vec![moved("settings", 1), moved("job_history", 5)])
        );
        let intermediate = Location::local(new.join("data/intermediate"));
        assert!(owned_working_directory(&intermediate, &intermediate.join("job")).is_ok());
        for id in [1, 3, 4, 5] {
            assert_eq!(
                output_dir_owner(&Location::local(new.join(format!("complete/{id}")))),
                Some(OutputDirOwner::Job(JobId(id)))
            );
        }
    })
    .await;
}

#[test]
fn a_root_that_cannot_be_followed_is_refused() {
    for path in ["", "/", "//", "apps/one"] {
        assert!(matches!(
            AppRoot::parse(path.into()),
            Err(AppRootError::NotAbsolute)
        ));
    }
    let db = Database::open_in_memory().unwrap();
    db.follow_app_root(&root(OLD)).unwrap();
    // The stored root is no configuration of the database's own.
    assert!(db.is_empty().unwrap());
    for path in ["/apps", "/apps/one/inner"] {
        assert!(matches!(
            db.follow_app_root(&root(path)),
            Err(AppRootError::Nested)
        ));
    }
    assert_eq!(db.get_setting(APP_ROOT_KEY).unwrap().as_deref(), Some(OLD));
}

// The text columns named like a path that hold none below the app's folder:
// a new one is either here or in `PATH_TABLES`.
const NOT_APP_PATHS: &[(&str, &str)] = &[
    // A folder on a share.
    ("categories", "share_folder"),
    ("job_history", "output_share_path"),
    ("job_share_sends", "dest_dir"),
    ("job_share_sends", "file_rel"),
    // Below the folder on the share the job was sent to.
    ("job_sent_files", "rel_path"),
    // Below the job's own folder.
    ("graph_held_parts", "spool_path"),
    ("job_history_archived_files", "rel_path"),
    ("job_history_completed_files", "path"),
    ("job_history_incomplete_files", "path"),
    // A phase, not a folder.
    ("active_jobs", "root_phase"),
];

#[test]
fn every_path_column_of_the_schema_is_accounted_for() {
    let db = Database::open_in_memory().unwrap();
    let columns = texts(
        &db,
        "SELECT m.name || '.' || c.name AS found \
         FROM sqlite_master AS m JOIN pragma_table_info(m.name) AS c \
         WHERE m.type = 'table' AND c.type = 'TEXT'",
    )
    .into_iter()
    .flatten()
    .collect::<BTreeSet<_>>();

    let mut known = BTreeSet::new();
    for table in PATH_TABLES {
        for column in table.columns {
            known.insert(format!("{}.{column}", table.table));
        }
    }
    for (table, column) in NOT_APP_PATHS {
        known.insert(format!("{table}.{column}"));
    }
    assert_eq!(known.difference(&columns).collect::<Vec<_>>(), [""; 0]);

    let named_like_a_path = columns
        .iter()
        .filter(|name| {
            name.split_once('.').is_some_and(|(_, column)| {
                column
                    .split('_')
                    .any(|word| ["path", "paths", "dir", "root", "folder", "rel"].contains(&word))
            })
        })
        .collect::<BTreeSet<_>>();
    let unknown = named_like_a_path
        .into_iter()
        .filter(|name| !known.contains(*name))
        .collect::<Vec<_>>();
    assert_eq!(unknown, [""; 0]);
}
