// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 198, upgrade step: stored values take the one form Weaver writes
// and reads.
//
// An API key's scope `integration`, the column's first value, becomes
// `control`, the scope it always stood for. The mark of a finished first-run
// setup, which start-up once wrote as `configured`, becomes the time in epoch
// seconds that setup itself writes: the time of the migration, as the time
// setup finished was not kept. An on/off switch is exactly `true` or `false`,
// and an access mode is exactly one of the three, without the whitespace
// older versions read past. An access mode in other letters is left as it is:
// it never admitted anyone, and does not start to here.
//
// The torrent encryption `prefer`, the word for allowed before preferred
// existed, becomes `allowed`: in the setting, in a tracker rule, and in the
// recommendation of the tracker file a rule is bound to. Migration 154 did
// the first two for a database it upgraded; a restored bundle from before it
// still holds them.
//
// A tracker rule's client `transmission`, which no torrent may go as, becomes
// `weaver`, which is what it read as.
//
// Why a job failed becomes a code: see `failure_causes_v198`. Why the feed
// gave a post up becomes its kind and figures: see `feed_verdicts_v198`. The
// older word for a script's output in a job's events becomes the present one:
// see `event_kinds_v198`.
//
// A restore of an older bundle runs the same step. The keys and the values
// are spelled out here as they stood at schema 198, so later changes to the
// code do not change what this step does.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn};

use super::event_kinds_v198::rename_kinds;
use super::failure_causes_v198::{store_history_causes, store_queue_causes};
use super::feed_verdicts_v198::store_feed_verdicts;

pub const HOOK_ID: &str = "one_form_per_stored_value_v198";
// The schema from which these values have one form. A backup taken below it
// can carry the older ones.
pub const SCHEMA_VERSION: i64 = 198;

const SWITCHES: [&str; 4] = [
    "mcp_enabled",
    "other_devices",
    "schedule_pause_all_used",
    "torrent.i2p_rule_offered",
];
const ACCESS_MODE: &str = "access_mode";

// A binding is kept as compact JSON, where only the member itself has these
// quotes unescaped. One row per rule the operator made.
const ENCRYPTIONS: [&str; 3] = [
    "UPDATE settings SET value = 'allowed'
      WHERE key = 'torrent.encryption' AND value = 'prefer'",
    "UPDATE tracker_rules SET encryption = 'allowed' WHERE encryption = 'prefer'",
    r#"UPDATE tracker_rules
          SET bound = REPLACE(bound, '"encryption":"prefer"', '"encryption":"allowed"')
        WHERE bound LIKE '%"encryption":"prefer"%'"#,
];

fn switch_form(stored: &str) -> Option<&'static str> {
    match stored.trim().to_ascii_lowercase().as_str() {
        "true" => Some("true"),
        "false" => Some("false"),
        _ => None,
    }
}

fn access_mode_form(stored: &str) -> Option<&'static str> {
    match stored.trim() {
        "login_required" => Some("login_required"),
        "login_except_local" => Some("login_except_local"),
        "no_login" => Some("no_login"),
        _ => None,
    }
}

// Rewrite one setting to the form `form` gives its value. One it gives none
// for is damaged, and stays as it is for its reader to say so.
async fn rewrite_setting(
    conn: &mut SqlConn<'_>,
    key: &str,
    form: fn(&str) -> Option<&'static str>,
) -> Result<(), StateError> {
    let rows = conn
        .fetch_all(
            "SELECT value FROM settings WHERE key = {}",
            &[SqlArg::Text(key.to_string())],
        )
        .await?;
    // A key has one row at most.
    let Some(row) = rows.first() else {
        return Ok(());
    };
    let stored = row.text("value")?;
    if let Some(value) = form(&stored).filter(|value| *value != stored) {
        conn.execute(
            "UPDATE settings SET value = {} WHERE key = {}",
            &[
                SqlArg::Text(value.to_string()),
                SqlArg::Text(key.to_string()),
            ],
        )
        .await?;
    }
    Ok(())
}

// Run the step on a connection that is already inside the transaction it
// belongs to. `now` is in epoch seconds.
pub async fn store_one_form(conn: &mut SqlConn<'_>, now: i64) -> Result<(), StateError> {
    store_history_causes(conn).await?;
    rename_kinds(conn).await?;
    store_one_form_past_history(conn, now).await
}

// The step without the history rows and their events, which
// `CommittedBatches::FailureCauses` and `CommittedBatches::EventKinds` did
// before the transaction began.
pub async fn store_one_form_past_history(
    conn: &mut SqlConn<'_>,
    now: i64,
) -> Result<(), StateError> {
    conn.execute(
        "UPDATE api_keys SET scope = 'control' WHERE scope = 'integration'",
        &[],
    )
    .await?;
    conn.execute(
        "UPDATE settings SET value = {}
          WHERE key = 'auth.setup_completed_v1' AND value = 'configured'",
        &[SqlArg::Text(now.to_string())],
    )
    .await?;
    for key in SWITCHES {
        rewrite_setting(conn, key, switch_form).await?;
    }
    rewrite_setting(conn, ACCESS_MODE, access_mode_form).await?;
    for statement in ENCRYPTIONS {
        conn.execute(statement, &[]).await?;
    }
    conn.execute(
        "UPDATE tracker_rules SET client = 'weaver' WHERE client = 'transmission'",
        &[],
    )
    .await?;
    store_queue_causes(conn).await?;
    store_feed_verdicts(conn).await
}
