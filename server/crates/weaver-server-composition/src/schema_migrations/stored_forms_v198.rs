// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub(crate) use weaver_server_migrations::schema_migrations::stored_forms_v198::*;

#[cfg(test)]
mod tests {
    use weaver_server_auth::auth::api_keys::AuthApiKeysQueries;
    use weaver_server_auth::auth::repository::{AuthRepositoryQueries, SetupCompletion};

    use super::SCHEMA_VERSION;
    use weaver_server_base::security::{AccessMode, CallerScope, StoredSwitch};
    use weaver_server_settings::settings::queries::SettingsQueries as _;

    use crate::persistence::connection::Database;

    // A database at 197 holding `rows`, upgraded by opening it.
    async fn upgraded_from_197(directory: &tempfile::TempDir, rows: &str) -> Database {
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
        tokio::task::spawn_blocking(move || Database::open(&path).unwrap())
            .await
            .unwrap()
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
        let before = chrono::Utc::now().timestamp();
        let db = upgraded_from_197(&directory, OLDER).await;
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
            let db = upgraded_from_197(&directory, &rows).await;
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
        let db = upgraded_from_197(&directory, &rows).await;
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
            let db = upgraded_from_197(&directory, rows).await;
            let read = tokio::task::spawn_blocking(move || db.initial_setup_completion().unwrap())
                .await
                .unwrap();
            assert_eq!(read, mark);
        }
    }

    #[tokio::test]
    async fn a_key_stored_without_a_scope_is_a_control_key() {
        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from_197(&directory, "").await;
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
