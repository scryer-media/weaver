// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 200, upgrade step: every failed job is given the code of why it
// failed.
//
// Jobs that failed before the code was kept have only their words, and a
// history row also the class its clients were told. This step reads both the
// way they were read until then, once, and stores the cause. The rows are
// read and written a page at a time by job id, and one that holds a code
// already is not written.
//
// The words searched and the codes are spelled out here as they stood at
// schema 200, so later changes to the code do not change what this step does.

use std::collections::BTreeMap;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn};

use super::feed_verdicts_v200::store_values;
use super::history_release_name_v87::PAGE_ROWS;

// What the older versions took a failure for by its words.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WordCause {
    Shutdown,
    Disk,
    Server,
    Password,
    Repair,
    Archive,
    Decode,
    Missing,
    Unknown,
}

// The class a history row kept for its clients. One it kept that is none of
// these says no more than the words beside it do.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StoredClass {
    Repair,
    Password,
    DiskFull,
    Duplicate,
    Move,
    Unpack,
    Health,
    Unknown,
}

impl StoredClass {
    fn from_stored(word: &str) -> Self {
        match word {
            "repair" => Self::Repair,
            "password" => Self::Password,
            "disk_full" => Self::DiskFull,
            "duplicate" => Self::Duplicate,
            "move" => Self::Move,
            "unpack" => Self::Unpack,
            "health" => Self::Health,
            _ => Self::Unknown,
        }
    }
}

// The step a job failed in, as the older versions stored it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StoredStage {
    Move,
    Extract,
    Verify,
    Repair,
    Unknown,
}

impl StoredStage {
    fn from_stored(word: &str) -> Self {
        match word {
            "move" => Self::Move,
            "extract" => Self::Extract,
            "verify" => Self::Verify,
            "repair" => Self::Repair,
            _ => Self::Unknown,
        }
    }
}

fn mentions(said: &str, needles: &[&str]) -> bool {
    needles.iter().any(|needle| said.contains(needle))
}

// `said` in lower case.
fn word_cause(said: &str, health: i64, failed_bytes: i64) -> WordCause {
    if mentions(
        said,
        &["shutdown", "shutting down", "interrupted by signal"],
    ) {
        WordCause::Shutdown
    } else if mentions(
        said,
        &[
            "permission denied",
            "read-only",
            "no space",
            "disk full",
            "write error",
            "move error",
            "rename error",
            "i/o error",
        ],
    ) {
        WordCause::Disk
    } else if mentions(
        said,
        &[
            "authentication",
            "authorization",
            "unauthorized",
            "access denied",
            "quota",
            "outage",
            "server unavailable",
            "connection refused",
            "connection reset",
            "connection timed out",
            "connection timeout",
            "timed out",
            "timeout",
        ],
    ) {
        WordCause::Server
    } else if mentions(said, &["password", "passphrase", "encrypted archive"]) {
        WordCause::Password
    } else if mentions(said, &["par2", "repair failed", "repair error"]) {
        WordCause::Repair
    } else if mentions(
        said,
        &["unpack", "extract", "archive", "unrar", "7z", "zip"],
    ) {
        WordCause::Archive
    } else if mentions(
        said,
        &["decode", "yenc", "corrupt", "crc mismatch", "checksum"],
    ) {
        WordCause::Decode
    } else if failed_bytes > 0
        || health < 1_000
        || mentions(
            said,
            &[
                "missing article",
                "article not found",
                "incomplete",
                "low health",
            ],
        )
    {
        WordCause::Missing
    } else {
        WordCause::Unknown
    }
}

// The class a history row kept for its clients, or would have been given.
fn word_class(stage: Option<StoredStage>, said: &str, cause: WordCause) -> StoredClass {
    if mentions(
        said,
        &[
            "no space",
            "disk full",
            "not enough space",
            "storage full",
            "os error 28",
            "out of disk",
        ],
    ) {
        return StoredClass::DiskFull;
    }
    if cause == WordCause::Password
        || mentions(said, &["password", "passphrase", "encrypted archive"])
    {
        return StoredClass::Password;
    }
    match stage {
        Some(StoredStage::Move) => StoredClass::Move,
        Some(StoredStage::Extract) => StoredClass::Unpack,
        Some(StoredStage::Verify | StoredStage::Repair) => StoredClass::Repair,
        Some(StoredStage::Unknown) | None => match cause {
            WordCause::Repair => StoredClass::Repair,
            WordCause::Archive => StoredClass::Unpack,
            WordCause::Disk
                if mentions(
                    said,
                    &["move error", "rename error", "failed to move", "rename"],
                ) =>
            {
                StoredClass::Move
            }
            WordCause::Disk if stage.is_none() => StoredClass::Unpack,
            WordCause::Disk
            | WordCause::Shutdown
            | WordCause::Server
            | WordCause::Password
            | WordCause::Decode
            | WordCause::Missing
            | WordCause::Unknown => StoredClass::Health,
        },
    }
}

// The code of a failure of which `class`, `stage` and `said` are kept.
fn failed_code(
    class: Option<StoredClass>,
    stage: Option<StoredStage>,
    said: Option<&str>,
    health: i64,
    failed_bytes: i64,
) -> &'static str {
    let said = said.unwrap_or_default().to_ascii_lowercase();
    let cause = word_cause(&said, health, failed_bytes);
    let class = class.unwrap_or_else(|| word_class(stage, &said, cause));
    match class {
        StoredClass::Repair => "repair_failed",
        StoredClass::Password => "password_required",
        StoredClass::DiskFull => "disk_full",
        StoredClass::Duplicate => "removed_as_duplicate",
        StoredClass::Move => "move_failed",
        StoredClass::Unpack if cause == WordCause::Disk => "disk_error",
        StoredClass::Unpack => "archive_unreadable",
        StoredClass::Health | StoredClass::Unknown => match cause {
            WordCause::Shutdown => "shutdown",
            WordCause::Server => "servers_unavailable",
            WordCause::Decode => "corrupt_articles",
            WordCause::Missing => "missing_articles",
            WordCause::Disk
            | WordCause::Password
            | WordCause::Repair
            | WordCause::Archive
            | WordCause::Unknown => "unclassified",
        },
    }
}

// The code of a failed torrent, by the words a support report was reduced by
// until then, in their order. A torrent whose words say none of these keeps
// the code that names no cause, as one whose words say it was cancelled does:
// it did not end as a cancelled job.
fn torrent_code(class: Option<StoredClass>, said: Option<&str>) -> &'static str {
    let said = said.unwrap_or_default().to_ascii_lowercase();
    let says = |needles: &[&str]| mentions(&said, needles);
    if class == Some(StoredClass::DiskFull) {
        return "disk_full";
    }
    if says(&["password"]) {
        "password_required"
    } else if says(&["decrypt", "encrypted"]) {
        "secret_unreadable"
    } else if says(&["par3", "par2", "repair", "recovery"]) {
        "repair_failed"
    } else if says(&["extract", "unrar", "7z", "archive", "unpack"]) {
        "archive_unreadable"
    } else if says(&["no space", "disk full"]) {
        "disk_full"
    } else if says(&["disk", "write", "permission", "read-only"]) {
        "disk_error"
    } else if says(&["script"]) {
        "scripts_failed"
    } else if says(&["crc", "checksum", "hash mismatch"]) {
        "corrupt_articles"
    } else if says(&["certificate", "ssl"]) {
        "torrent_session_failed"
    } else if says(&["not a torrent"]) {
        "torrent_invalid"
    } else if says(&["metadata", "magnet"]) {
        "torrent_metadata_missing"
    } else if says(&["tracker", "announce"]) {
        "torrent_tracker_failed"
    } else if says(&["route", "egress", "proxy", "tunnel"]) {
        "torrent_no_route"
    } else if says(&["session", "listen port"]) {
        "torrent_session_failed"
    } else if says(&["duplicate", "added already"]) {
        "torrent_conflict"
    } else {
        "torrent_failed"
    }
}

async fn store_codes(
    conn: &mut SqlConn<'_>,
    table: &str,
    column: &str,
    by_code: BTreeMap<&'static str, Vec<i64>>,
) -> Result<(), StateError> {
    for (code, ids) in by_code {
        let places = vec!["{}"; ids.len()].join(", ");
        let mut args = vec![SqlArg::Text(code.to_string())];
        args.extend(ids.into_iter().map(SqlArg::I64));
        conn.execute(
            &format!("UPDATE {table} SET {column} = {{}} WHERE job_id IN ({places})"),
            &args,
        )
        .await?;
    }
    Ok(())
}

// Give the next page of history rows after `after` that hold no code yet the
// code of their failure, and give the page's last job; None once none is
// left. `column` is the name the cause has at the time: the older one before
// the migration renames it.
pub async fn code_history_page(
    conn: &mut SqlConn<'_>,
    column: &str,
    after: i64,
) -> Result<Option<i64>, StateError> {
    let rows = conn
        .fetch_all(
            &format!(
                "SELECT job_id, status, protocol, error_message, failure_code,
                        {column} AS class, health, failed_bytes
                   FROM job_history
                  WHERE job_id > {{}} AND status <> 'complete'
                    AND ({column} IS NULL
                         OR {column} IN ('repair', 'password', 'unpack', 'move', 'health',
                                         'duplicate')
                         OR ({column} = 'disk_full'
                             AND (status = 'cancelled' OR failure_code IS NOT NULL)))
                  ORDER BY job_id
                  LIMIT {{}}"
            ),
            &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
        )
        .await?;
    let Some(last) = rows.last() else {
        return Ok(None);
    };
    let last = last.i64("job_id")?;
    let mut by_code = BTreeMap::<_, Vec<_>>::new();
    for row in &rows {
        let class = row
            .opt_text("class")?
            .as_deref()
            .map(StoredClass::from_stored);
        let said = row.opt_text("error_message")?;
        let code = if row.text("status")? == "cancelled" {
            match (class, said.as_deref()) {
                (Some(StoredClass::Duplicate), _) => "removed_as_duplicate",
                (_, Some("cancelled by operator")) => "operator_cancelled",
                _ => "cancelled",
            }
        } else if row.text("protocol")? == "torrent" {
            torrent_code(class, said.as_deref())
        } else if row.opt_text("failure_code")?.is_some() {
            "share_send_failed"
        } else {
            failed_code(
                class,
                None,
                said.as_deref(),
                row.i64("health")?,
                row.i64("failed_bytes")?,
            )
        };
        by_code.entry(code).or_default().push(row.i64("job_id")?);
    }
    store_codes(conn, "job_history", column, by_code).await?;
    Ok(Some(last))
}

// A job of the queue that failed and is still held there. A held one that
// only waits keeps its words and no cause.
async fn fill_queue(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                "SELECT job_id, error
                   FROM active_jobs
                  WHERE job_id > {} AND status = 'failed' AND failure_cause IS NULL
                  ORDER BY job_id
                  LIMIT {}",
                &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
            )
            .await?;
        let Some(last) = rows.last() else {
            return Ok(());
        };
        after = last.i64("job_id")?;
        let page_len = rows.len();
        let mut by_code = BTreeMap::<_, Vec<_>>::new();
        for row in &rows {
            let said = row.opt_text("error")?;
            let code = match said.as_deref() {
                Some("cancelled by operator") => "operator_cancelled",
                Some("cancelled") => "cancelled",
                said => failed_code(None, None, said, 1_000, 0),
            };
            by_code.entry(code).or_default().push(row.i64("job_id")?);
        }
        store_codes(conn, "active_jobs", "failure_cause", by_code).await?;
        if page_len < PAGE_ROWS as usize {
            return Ok(());
        }
    }
}

// The facts a job's scripts are told, with the failure in them given its
// code; `None` when they hold none to change, or do not read.
fn coded_facts(stored: &str) -> Option<String> {
    #[cfg_attr(
        dylint_lib = "direct_json",
        allow(direct_json, reason = "a negative zero is kept")
    )]
    let mut facts: serde_json::Value = serde_json::from_str(stored).ok()?;
    let mut changed = false;
    if let Some(outcome) = facts
        .get_mut("outcome")
        .and_then(serde_json::Value::as_object_mut)
        && outcome.get("code").and_then(serde_json::Value::as_str) == Some("PIPELINE_FAILURE")
    {
        let text = |key: &str| outcome.get(key).and_then(serde_json::Value::as_str);
        let code = failed_code(
            None,
            text("stage").map(StoredStage::from_stored),
            text("message"),
            1_000,
            0,
        );
        outcome.insert("code".to_string(), code.into());
        changed = true;
    }
    if let Some(delivered) = facts
        .get_mut("delivered")
        .and_then(serde_json::Value::as_object_mut)
        && let Some(message) = delivered.remove("shortfallMessage")
    {
        let stage = delivered
            .get("shortfallStage")
            .and_then(serde_json::Value::as_str)
            .map(StoredStage::from_stored);
        let shortfall = message.as_str().map_or(serde_json::Value::Null, |said| {
            serde_json::json!({
                "code": failed_code(None, stage, Some(said), 1_000, 0),
                "message": said,
            })
        });
        delivered.insert("shortfall".to_string(), shortfall);
        changed = true;
    }
    changed.then(|| facts.to_string())
}

// One row per job whose scripts have not all run.
async fn code_facts(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                "SELECT job_id, post_processing_outcome
                   FROM active_jobs
                  WHERE job_id > {} AND post_processing_outcome IS NOT NULL
                  ORDER BY job_id
                  LIMIT {}",
                &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
            )
            .await?;
        let Some(last) = rows.last() else {
            return Ok(());
        };
        after = last.i64("job_id")?;
        let page_len = rows.len();
        let mut changed = Vec::new();
        for row in &rows {
            if let Some(facts) = coded_facts(&row.text("post_processing_outcome")?) {
                changed.push((row.i64("job_id")?, facts));
            }
        }
        store_values(conn, "post_processing_outcome", changed).await?;
        if page_len < PAGE_ROWS as usize {
            return Ok(());
        }
    }
}

// The part over the finished jobs, on a connection that is already inside the
// transaction it belongs to: a restore, or the migration on Postgres.
pub async fn store_history_causes(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let mut after = i64::MIN;
    while let Some(last) = code_history_page(conn, "failure_cause", after).await? {
        after = last;
    }
    Ok(())
}

// The part over the jobs in the queue, inside the transaction it belongs to.
pub async fn store_queue_causes(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    fill_queue(conn).await?;
    code_facts(conn).await
}
