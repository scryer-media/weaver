// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub(crate) use weaver_server_migrations::schema_migrations::stored_forms_v200::*;

#[cfg(test)]
pub(crate) mod tests {
    use weaver_server_auth::auth::api_keys::AuthApiKeysQueries;
    use weaver_server_auth::auth::repository::{AuthRepositoryQueries, SetupCompletion};

    use super::SCHEMA_VERSION;
    use weaver_server_base::security::{AccessMode, CallerScope, StoredSwitch};
    use weaver_server_settings::settings::queries::SettingsQueries as _;
    use weaver_server_settings::settings::repository::SettingsRepositoryQueries as _;

    use crate::persistence::connection::Database;

    // A database at 199 holding `rows`, upgraded by opening it.
    async fn upgraded_from_199(directory: &tempfile::TempDir, rows: &str) -> Database {
        let path = at_199(directory, rows).await;
        tokio::task::spawn_blocking(move || Database::open(&path).unwrap())
            .await
            .unwrap()
    }

    // The file of a database at 199 holding `rows`.
    async fn at_199(directory: &tempfile::TempDir, rows: &str) -> std::path::PathBuf {
        use super::super::{
            embedded_catalog, embedded_payload_bytes, replay_catalog_into_fresh_db,
        };

        let path = directory.path().join("weaver.db");
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(SCHEMA_VERSION - 1), true)
            .await
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(rows))
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;
        path
    }

    const OLDER: &str = "INSERT INTO api_keys (id, name, key_hash, scope, created_at) VALUES
            (1, 'old', randomblob(32), 'integration', 1),
            (2, 'read', randomblob(32), 'read', 1),
            (3, 'control', randomblob(32), 'control', 1),
            (4, 'admin', randomblob(32), 'admin', 1),
            (9, 'gone', randomblob(32), 'integration', 1);
        DELETE FROM api_keys WHERE id = 9;
        INSERT INTO settings (key, value) VALUES ('auth.setup_completed_v1', 'configured');";

    #[tokio::test]
    async fn older_values_take_the_one_form_the_readers_accept() {
        let directory = tempfile::tempdir().unwrap();
        let before = jiff::Timestamp::now().as_second();
        let db = upgraded_from_199(&directory, OLDER).await;
        tokio::task::spawn_blocking(move || {
            let mut keys: Vec<(i64, CallerScope)> = db
                .list_api_key_auth_rows()
                .unwrap()
                .iter()
                .map(|row| (row.id, row.scope))
                .collect();
            keys.sort_by_key(|(id, _)| *id);
            assert_eq!(
                keys,
                [
                    (1, CallerScope::Control),
                    (2, CallerScope::Read),
                    (3, CallerScope::Control),
                    (4, CallerScope::Admin),
                ]
            );
            // The id of a deleted key is not given to a new one.
            let next = db
                .insert_api_key("new", &[7; 32], CallerScope::Read)
                .unwrap();
            assert_eq!(next, 10);
            let SetupCompletion::Completed { at } = db.initial_setup_completion().unwrap() else {
                panic!("the mark reads as completed");
            };
            assert!(at >= before);
        })
        .await
        .unwrap();
    }

    // A rule per client a database could name, and one that names none.
    pub(crate) const RULE_CLIENTS: &str =
        "INSERT INTO tracker_rules (id, name, created_at_ms, updated_at_ms, client) VALUES
            (1, 'a', 1, 1, 'transmission'),
            (2, 'b', 1, 1, 'qbittorrent'),
            (3, 'c', 1, 1, 'weaver'),
            (4, 'd', 1, 1, NULL);";

    // The clients of `RULE_CLIENTS`, after the step.
    pub(crate) const PRESENT_CLIENTS: [Option<&str>; 4] =
        [Some("weaver"), Some("qbittorrent"), Some("weaver"), None];

    #[tokio::test]
    async fn a_rules_client_takes_the_form_the_reader_accepts() {
        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from_199(&directory, RULE_CLIENTS).await;
        let mut rules = tokio::task::spawn_blocking(move || db.list_tracker_rules().unwrap())
            .await
            .unwrap();
        rules.sort_by_key(|rule| rule.id);
        let clients: Vec<_> = rules
            .iter()
            .map(|rule| rule.client.map(|client| client.as_str()))
            .collect();
        assert_eq!(clients, PRESENT_CLIENTS);
    }

    #[tokio::test]
    async fn switches_and_the_access_mode_take_their_exact_form() {
        for (key, stored, migrated) in [
            ("mcp_enabled", " false\n", "false"),
            ("mcp_enabled", "TRUE", "true"),
            ("mcp_enabled", "yes", "yes"),
            ("other_devices", " true ", "true"),
            ("schedule_pause_all_used", "True", "true"),
            ("torrent.i2p_rule_offered", "true ", "true"),
            ("access_mode", "\tlogin_except_local ", "login_except_local"),
            ("access_mode", "no_login", "no_login"),
            // Never read as a mode, so it does not become one.
            ("access_mode", "NO_LOGIN", "NO_LOGIN"),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let rows = format!("INSERT INTO settings (key, value) VALUES ('{key}', '{stored}')");
            let db = upgraded_from_199(&directory, &rows).await;
            let read = tokio::task::spawn_blocking(move || db.get_setting(key).unwrap())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(read, migrated, "{key} {stored:?}");
            if key == "access_mode" {
                assert_eq!(
                    AccessMode::parse_setting_value(&read).is_some(),
                    read != "NO_LOGIN"
                );
            } else {
                assert_eq!(
                    StoredSwitch::parse(&read) == StoredSwitch::Damaged,
                    read == "yes"
                );
            }
        }
    }

    // Every way a job of an older version could have failed: with a class kept
    // for its clients and without one, cancelled, a torrent, an unsent
    // share, a job still in the queue and one whose scripts are owed.
    pub(crate) const OLDER_FAILURES: &str = r#"INSERT INTO job_history (job_id, name, status, protocol, error_message, failure_kind,
             failure_code, health, failed_bytes, created_at, completed_at) VALUES
            (1, 'a', 'complete', 'nzb', NULL, NULL, NULL, 1000, 0, 1, 2),
            (2, 'b', 'failed', 'nzb', 'PAR2 repair failed', 'repair', NULL, 1000, 0, 1, 2),
            (3, 'c', 'failed', 'nzb', 'wrong password', 'password', NULL, 1000, 0, 1, 2),
            (4, 'd', 'failed', 'nzb', 'no space left on device', 'disk_full', NULL, 1000, 0, 1, 2),
            (5, 'e', 'failed', 'nzb', 'unexpected end of archive', 'unpack', NULL, 1000, 0, 1, 2),
            (6, 'f', 'failed', 'nzb', 'could not move the output', 'move', NULL, 1000, 0, 1, 2),
            (7, 'g', 'failed', 'nzb', 'health 75.0% below critical 85.0%', 'health', NULL, 750, 9, 1, 2),
            (8, 'h', 'cancelled', 'nzb', 'removed as a duplicate', 'duplicate', NULL, 1000, 0, 1, 2),
            (9, 'i', 'cancelled', 'nzb', 'cancelled by operator', NULL, NULL, 1000, 0, 1, 2),
            (10, 'j', 'cancelled', 'nzb', NULL, NULL, NULL, 1000, 0, 1, 2),
            (11, 'k', 'failed', 'torrent', 'the files are gone', NULL, NULL, 1000, 0, 1, 2),
            (12, 'l', 'failed', 'nzb', 'could not send: password', NULL, 'sign_in_refused', 1000, 0, 1, 2),
            (13, 'm', 'failed', 'nzb', 'invalid password for encrypted archive', NULL, NULL, 1000, 0, 1, 2),
            (14, 'n', 'failed', 'nzb', 'NNTP connection timed out', NULL, NULL, 1000, 0, 1, 2),
            (15, 'o', 'failed', 'nzb', 'yEnc crc mismatch', NULL, NULL, 1000, 0, 1, 2),
            (16, 'p', 'partial', 'nzb', 'delivered in part; damaged: lantern.dat', 'unpack', NULL, 1000, 0, 1, 2),
            (17, 'q', 'failed', 'nzb', 'permission denied', NULL, NULL, 1000, 0, 1, 2),
            (18, 'r', 'failed', 'nzb', 'something else', NULL, NULL, 1000, 0, 1, 2),
            (19, 't', 'failed', 'torrent', 'wrong password', NULL, NULL, 1000, 0, 1, 2),
            (20, 't', 'failed', 'torrent', 'its stored secrets do not decrypt: a tracker URL', NULL, NULL, 1000, 0, 1, 2),
            (21, 't', 'failed', 'torrent', 'could not write a piece', NULL, NULL, 1000, 0, 1, 2),
            (22, 't', 'failed', 'torrent', 'no route is up', NULL, NULL, 1000, 0, 1, 2),
            (23, 't', 'failed', 'torrent', 'every tracker refused the announce', NULL, NULL, 1000, 0, 1, 2),
            (24, 't', 'failed', 'torrent', 'the magnet needs DHT', NULL, NULL, 1000, 0, 1, 2),
            (25, 't', 'failed', 'torrent', 'the session did not take the torrent', NULL, NULL, 1000, 0, 1, 2),
            (26, 't', 'failed', 'torrent', 'not a torrent', NULL, NULL, 1000, 0, 1, 2),
            (27, 't', 'failed', 'torrent', 'this torrent was added already', NULL, NULL, 1000, 0, 1, 2),
            (28, 't', 'failed', 'torrent', 'the files are gone', 'disk_full', NULL, 1000, 0, 1, 2),
            (29, 't', 'failed', 'torrent', 'cancelled', NULL, NULL, 1000, 0, 1, 2);
        INSERT INTO active_jobs (job_id, nzb_hash, nzb_path, output_dir, status, error, created_at,
             post_processing_outcome) VALUES
            (101, X'00', 'a.nzb', '/a', 'failed', 'cancelled by operator', 1, NULL),
            (102, X'00', 'b.nzb', '/b', 'failed', 'PAR2 repair failed', 1, NULL),
            (103, X'00', 'c.nzb', '/c', 'downloading', 'disk full', 1, NULL),
            (104, X'00', 'd.nzb', '/d', 'post_processing', NULL, 1, '{"outcome":{"status":"failed","stage":"move","code":"PIPELINE_FAILURE","message":"could not move the output"},"parStatus":0,"unpackStatus":0,"delivered":{"partial":true,"shortfallStage":"repair","shortfallMessage":"delivered in part; unrepaired: lantern.dat","recoveryVerified":false,"unpacked":true}}');"#;

    pub(crate) const HISTORY_CAUSES: [(i64, Option<&str>); 29] = [
        (1, None),
        (2, Some("repair_failed")),
        (3, Some("password_required")),
        (4, Some("disk_full")),
        (5, Some("archive_unreadable")),
        (6, Some("move_failed")),
        (7, Some("missing_articles")),
        (8, Some("removed_as_duplicate")),
        (9, Some("operator_cancelled")),
        (10, Some("cancelled")),
        (11, Some("torrent_failed")),
        (12, Some("share_send_failed")),
        (13, Some("password_required")),
        (14, Some("servers_unavailable")),
        (15, Some("corrupt_articles")),
        (16, Some("archive_unreadable")),
        (17, Some("disk_error")),
        (18, Some("unclassified")),
        (19, Some("password_required")),
        (20, Some("secret_unreadable")),
        (21, Some("disk_error")),
        (22, Some("torrent_no_route")),
        (23, Some("torrent_tracker_failed")),
        (24, Some("torrent_metadata_missing")),
        (25, Some("torrent_session_failed")),
        (26, Some("torrent_invalid")),
        (27, Some("torrent_conflict")),
        (28, Some("disk_full")),
        (29, Some("torrent_failed")),
    ];

    pub(crate) const QUEUE_CAUSES: [(i64, Option<&str>); 4] = [
        (101, Some("operator_cancelled")),
        (102, Some("repair_failed")),
        (103, None),
        (104, None),
    ];

    // The scripts' facts of job 104, after the step.
    pub(crate) fn assert_coded_facts(stored: &str) {
        use crate::post_processing::model::{
            DeliveredVerdict, PipelineFailureStage, PipelineOutcome, PostProcessingFacts,
        };
        use weaver_server_jobs::jobs::job_failure::JobFailure;

        let facts: PostProcessingFacts = weaver_json::from_str(stored).unwrap();
        assert_eq!(
            facts,
            PostProcessingFacts {
                outcome: PipelineOutcome::Failed {
                    stage: PipelineFailureStage::Move,
                    failure: JobFailure::move_failed("could not move the output"),
                },
                par_status: 0,
                unpack_status: 0,
                delivered: Some(DeliveredVerdict {
                    partial: true,
                    shortfall_stage: PipelineFailureStage::Repair,
                    shortfall: Some(JobFailure::repair_failed(
                        "delivered in part; unrepaired: lantern.dat"
                    )),
                    recovery_verified: false,
                    unpacked: true,
                }),
                left_behind: Vec::new(),
                source: None,
                recovery_named: None,
            }
        );
    }

    // The three sentences a verdict of an older version could hold, one none
    // of them wrote and a job without a verdict.
    pub(crate) const OLDER_VERDICTS: &str = r#"INSERT INTO active_jobs (job_id, nzb_hash,
             nzb_path, output_dir, status, created_at, feed_verdict) VALUES
            (201, X'00', 'a.nzb', '/a', 'downloading', 1, '{"version":1,"reason":"aborted: 10 of 12 first articles are missing, the post cannot complete","abandoned_files":[0,3]}'),
            (202, X'00', 'b.nzb', '/b', 'downloading', 1, '{"version":1,"reason":"health 76.2% below critical 85.0%","abandoned_files":[]}'),
            (203, X'00', 'c.nzb', '/c', 'downloading', 1, '{"version":1,"reason":"health probe: 9 of 10 samples missing; health 76.2% below critical 85.0%","abandoned_files":[7]}'),
            (204, X'00', 'd.nzb', '/d', 'downloading', 1, '{"version":1,"reason":"lantern","abandoned_files":[]}'),
            (205, X'00', 'e.nzb', '/e', 'downloading', 1, NULL);"#;

    // The verdicts of `OLDER_VERDICTS`, after the step, by job.
    pub(crate) fn assert_present_verdicts(stored: &[(i64, Option<String>)]) {
        use weaver_server_jobs::jobs::feed_verdict::{FeedStop, FeedVerdict, Sampled};

        let [first, below, probed, damaged, none] = stored else {
            panic!("five jobs: {stored:?}");
        };
        let health = |sampled| FeedStop::Health {
            health: 762,
            critical: 850,
            sampled,
        };
        for ((_, value), stop, files) in [
            (
                first,
                FeedStop::FirstArticles {
                    missing: 10,
                    total: 12,
                },
                vec![0, 3],
            ),
            (below, health(None), Vec::new()),
            (
                probed,
                health(Some(Sampled {
                    missed: 9,
                    asked: 10,
                })),
                vec![7],
            ),
        ] {
            let read = FeedVerdict::decode(value.as_deref().unwrap()).unwrap();
            assert_eq!(read.stop, stop);
            assert_eq!(read.abandoned_files().collect::<Vec<_>>(), files);
        }
        // Left for its reader, which reports it.
        assert!(FeedVerdict::decode(damaged.1.as_deref().unwrap()).is_err());
        assert_eq!(none.1, None);
    }

    #[tokio::test]
    async fn an_older_feed_verdict_is_kept_by_its_kind_and_figures() {
        let directory = tempfile::tempdir().unwrap();
        drop(upgraded_from_199(&directory, OLDER_VERDICTS).await);
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("weaver.db")),
            )
            .await
            .unwrap();
        let stored: Vec<(i64, Option<String>)> =
            sqlx::query_as("SELECT job_id, feed_verdict FROM active_jobs ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_present_verdicts(&stored);
    }

    #[tokio::test]
    async fn an_older_failure_is_given_the_code_of_its_cause() {
        use weaver_server_jobs::jobs::job_failure::JobFailureCode;

        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from_199(&directory, OLDER_FAILURES).await;
        drop(db);
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("weaver.db")),
            )
            .await
            .unwrap();
        for (table, expected) in [
            ("job_history", HISTORY_CAUSES.as_slice()),
            ("active_jobs", QUEUE_CAUSES.as_slice()),
        ] {
            let stored: Vec<(i64, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "SELECT job_id, failure_cause FROM {table} ORDER BY job_id"
            )))
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(
                stored
                    .iter()
                    .map(|(id, code)| (*id, code.as_deref()))
                    .collect::<Vec<_>>(),
                expected,
                "{table}"
            );
            // What the step wrote are codes the store reads.
            for (id, code) in stored {
                assert!(
                    code.is_none_or(|code| JobFailureCode::parse(&code).is_some()),
                    "{table} {id}"
                );
            }
        }
        let facts: String = sqlx::query_scalar(
            "SELECT post_processing_outcome FROM active_jobs WHERE job_id = 104",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_coded_facts(&facts);
        // The words stay as they were.
        let said: String =
            sqlx::query_scalar("SELECT error_message FROM job_history WHERE job_id = 2")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(said, "PAR2 repair failed");
    }

    // The word versions before 0.15 gave the end of a script's output. Every
    // other event keeps its kind, one no version wrote among them.
    #[tokio::test]
    async fn an_older_script_output_event_takes_its_present_kind() {
        use weaver_server_history::history::event_kind::{EventKind, StoredEventKind};
        use weaver_server_history::history::timeline::HistoryTimelineQueries as _;

        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from_199(
            &directory,
            "INSERT INTO job_events (job_id, timestamp, kind, message) VALUES
                 (1, 1, 'JobCreated', 'a'),
                 (1, 2, 'PostProcessingScriptOutput', 'b'),
                 (1, 3, 'ScriptOutput', 'c'),
                 (1, 4, 'PostProcessingScript', 'd'),
                 (1, 5, 'lantern', 'e');",
        )
        .await;
        let read = tokio::task::spawn_blocking(move || db.get_job_events(1).unwrap())
            .await
            .unwrap();
        assert_eq!(
            read.into_iter()
                .map(|event| (event.kind, event.message))
                .collect::<Vec<_>>(),
            [
                (EventKind::JobCreated.into(), "a".to_owned()),
                (EventKind::ScriptOutput.into(), "b".to_owned()),
                (EventKind::ScriptOutput.into(), "c".to_owned()),
                (EventKind::PostProcessingScript.into(), "d".to_owned()),
                (StoredEventKind::Unknown("lantern".into()), "e".to_owned()),
            ]
        );
    }

    // An upgrade stopped after its first committed page: the rows it coded
    // stay, and the next start codes the rest and renames the column.
    #[tokio::test]
    async fn an_upgrade_stopped_part_way_carries_on_from_the_rows_it_coded() {
        use weaver_server_db::persistence::sql_runtime::SqlConn;
        use weaver_server_migrations::schema_migrations::failure_causes_v200::code_history_page;

        // An odd job was repaired in vain, an even one kept no class.
        let rows = "INSERT INTO job_history (job_id, name, status, protocol, error_message,
                 failure_kind, health, failed_bytes, created_at, completed_at)
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 2500)
             SELECT id, 'job', 'failed', 'nzb', 'yEnc crc mismatch',
                    CASE WHEN id % 2 = 1 THEN 'repair' END, 1000, 0, 1, 2
               FROM n;";
        let directory = tempfile::tempdir().unwrap();
        let path = at_199(&directory, rows).await;
        let open = || async {
            sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&path))
                .await
                .unwrap()
        };
        let pool = open().await;
        let mut conn = pool.acquire().await.unwrap();
        let last = code_history_page(&mut SqlConn::Sqlite(&mut conn), "failure_kind", i64::MIN)
            .await
            .unwrap()
            .unwrap();
        drop(conn);
        let coded: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM job_history
              WHERE failure_kind IN ('repair_failed', 'corrupt_articles')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(coded, last);
        assert!(last < 2_500, "the page is not the whole history");
        pool.close().await;

        let upgraded = path.clone();
        tokio::task::spawn_blocking(move || drop(Database::open(&upgraded).unwrap()))
            .await
            .unwrap();
        let pool = open().await;
        let causes: Vec<(String, i64, i64)> = sqlx::query_as(
            "SELECT failure_cause, job_id % 2, COUNT(*) FROM job_history
              GROUP BY failure_cause, job_id % 2 ORDER BY failure_cause",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            causes,
            [
                ("corrupt_articles".to_string(), 0, 1_250),
                ("repair_failed".to_string(), 1, 1_250),
            ]
        );
    }

    // More rows than one page holds are all filled.
    #[tokio::test]
    async fn every_page_of_older_failures_is_filled() {
        let directory = tempfile::tempdir().unwrap();
        let rows = "INSERT INTO job_history (job_id, name, status, protocol, error_message,
                 failure_kind, health, failed_bytes, created_at, completed_at)
             WITH RECURSIVE n(id) AS (SELECT 1 UNION ALL SELECT id + 1 FROM n WHERE id < 2500)
             SELECT id, 'job', 'failed', 'nzb', 'PAR2 repair failed', 'repair', 1000, 0, 1, 2
               FROM n;";
        let db = upgraded_from_199(&directory, rows).await;
        drop(db);
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.path().join("weaver.db")),
            )
            .await
            .unwrap();
        let filled: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM job_history WHERE failure_cause = 'repair_failed'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(filled, 2_500);
    }

    #[tokio::test]
    async fn the_older_word_for_allowed_encryption_becomes_allowed() {
        use crate::settings::repository::SettingsRepositoryQueries as _;
        use weaver_server_settings::settings::model::{TorrentEncryption, TrackerRule};

        // The words in a binding's own text stay as they are.
        let named = r#"say \"encryption\":\"prefer\" here"#;
        let bound = |encryption: &str| {
            format!(
                r#"{{"name":"{named}","revision":"1","imported_at_ms":1,"locked":[],"recommended":{{"encryption":"{encryption}"}},"host_patterns":["tracker.example"]}}"#
            )
        };
        let rule = |id: u8, encryption: &str, bound: &str| {
            format!(
                "INSERT INTO tracker_rules (id, name, encryption, bound, never_pause,
                     created_at_ms, updated_at_ms)
                 VALUES ({id}, 'rule {id}', '{encryption}', '{bound}', 0, 1, 1);"
            )
        };
        let rows = format!(
            "INSERT INTO settings (key, value) VALUES ('torrent.encryption', 'prefer');{}{}",
            rule(1, "prefer", &bound("prefer")),
            rule(2, "require", &bound("preferred")),
        );
        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from_199(&directory, &rows).await;
        tokio::task::spawn_blocking(move || {
            assert_eq!(
                db.get_setting("torrent.encryption").unwrap().as_deref(),
                Some("allowed")
            );
            let rules: Vec<TrackerRule> = db.list_tracker_rules().unwrap();
            let read: Vec<_> = rules
                .iter()
                .map(|rule| {
                    let binding = rule.bound.as_ref().expect("the rule stays bound");
                    assert_eq!(binding.name, r#"say "encryption":"prefer" here"#);
                    (rule.encryption, binding.recommended.encryption)
                })
                .collect();
            assert_eq!(
                read,
                [
                    (
                        Some(TorrentEncryption::Allowed),
                        Some(TorrentEncryption::Allowed)
                    ),
                    (
                        Some(TorrentEncryption::Require),
                        Some(TorrentEncryption::Preferred)
                    ),
                ]
            );
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_mark_already_in_the_form_is_kept_and_a_fresh_install_has_none() {
        for (rows, mark) in [
            (
                "INSERT INTO settings (key, value) VALUES ('auth.setup_completed_v1', '1700000000')",
                SetupCompletion::Completed { at: 1_700_000_000 },
            ),
            ("", SetupCompletion::NotCompleted),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let db = upgraded_from_199(&directory, rows).await;
            let read = tokio::task::spawn_blocking(move || db.initial_setup_completion().unwrap())
                .await
                .unwrap();
            assert_eq!(read, mark);
        }
    }

    #[tokio::test]
    async fn a_key_stored_without_a_scope_is_a_control_key() {
        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from_199(&directory, "").await;
        tokio::task::spawn_blocking(move || {
            let datastore = db.datastore();
            let default = db
                .run_sql_blocking_read(async move {
                    weaver_server_db::persistence::sql_runtime::SqlRuntime::fetch_optional(
                        datastore.read_exec(),
                        "SELECT dflt_value FROM pragma_table_info('api_keys') WHERE name = 'scope'",
                        &[],
                    )
                    .await?
                    .map(|row| row.text("dflt_value"))
                    .transpose()
                })
                .unwrap();
            assert_eq!(default.as_deref(), Some("'control'"));
        })
        .await
        .unwrap();
    }
}
