// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 159: each finished job's attributes move from the JSON list on
// its history row to rows of `job_history_attributes_next`, every pair at
// its index, duplicates and order kept, each marked public or not as the
// History filters judge it. The step after this drops the old table, which
// held only the public pairs once each, renames the new one, and drops the
// column.
//
// History grows without bound, so the rows move a page at a time by job id:
// each row's list length is read first, and a page stops at a bound on rows
// and one on bytes, a row larger than the bytes' bound a page alone. A page
// is two reads and one insert per bind-safe chunk of its pairs. On SQLite
// the pages run before the migration's transaction, each committed, so the
// writer is never held for more than a page; a run cut short carries on
// after the last job that has rows, since a job between that one and the
// page's end had none. On Postgres the pages run inside the migration's
// transaction, which a failure rolls back whole.
//
// An element that is not a key and value pair is passed over; text that is
// not a list is logged by job id and carried as no attributes.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn, SqlEngine, max_rows_for_engine};
use weaver_server_history::history::attributes::is_public_history_attribute_key;

pub const HOOK_ID: &str = "move_history_attributes_v159";

// The rows a page reads, and the list bytes it reads at most.
pub const PAGE_ROWS: i64 = 256;
pub const PAGE_BYTES: u64 = 16 * 1024 * 1024;

const SQLITE_TABLE: &str =
    include_str!("../db/migrations/0159_history_attributes/sqlite_tables.sql");

// Run the step on a connection that is already inside the transaction it
// belongs to.
pub async fn move_history_attributes(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let mut after = resume_point(conn).await?;
    while let Some(last) = move_page(conn, after).await? {
        after = last;
    }
    Ok(())
}

// Make the table the pages write to, on SQLite before the migration's own
// step does, and give the job the next page starts after.
pub async fn prepare(conn: &mut SqlConn<'_>) -> Result<i64, StateError> {
    if let SqlConn::Sqlite(_) = conn {
        conn.execute(SQLITE_TABLE, &[]).await?;
    }
    resume_point(conn).await
}

// The last job that has rows: every job up to it has moved.
async fn resume_point(conn: &mut SqlConn<'_>) -> Result<i64, StateError> {
    let row = conn
        .fetch_all(
            "SELECT MAX(job_id) AS last FROM job_history_attributes_next",
            &[],
        )
        .await?;
    Ok(row
        .first()
        .map(|row| row.opt_i64("last"))
        .transpose()?
        .flatten()
        .unwrap_or(i64::MIN))
}

// Move the attributes of the next page of history rows after `after`, and
// give the page's last job; None once no row is left.
pub async fn move_page(conn: &mut SqlConn<'_>, after: i64) -> Result<Option<i64>, StateError> {
    move_page_between(conn, "job_history", "job_history_attributes_next", after).await
}

// Give a backup bundle in `schema` of a SQLite connection, taken before this
// migration, the attribute rows it would have had: its history rows' lists
// as rows of `job_history_attributes` in the new shape, carried as the
// migration carries them. A bundle that has the rows is left as it is.
pub async fn carry_bundle(
    conn: &mut sqlx::SqliteConnection,
    schema: &str,
) -> Result<(), StateError> {
    let mut conn = SqlConn::Sqlite(conn);
    let columns = conn
        .fetch_all(
            &format!("SELECT name FROM pragma_table_info('job_history', '{schema}')"),
            &[],
        )
        .await?;
    let mut has_metadata = false;
    for column in &columns {
        if column.text("name")? == "metadata" {
            has_metadata = true;
        }
    }
    let shaped = conn
        .fetch_all(
            &format!(
                "SELECT name FROM pragma_table_info('job_history_attributes', '{schema}')
                  WHERE name = 'position'"
            ),
            &[],
        )
        .await?;
    if !shaped.is_empty() {
        return Ok(());
    }
    conn.execute(
        &format!("DROP TABLE IF EXISTS {schema}.job_history_attributes"),
        &[],
    )
    .await?;
    conn.execute(
        &format!(
            "CREATE TABLE {schema}.job_history_attributes (
                 job_id INTEGER NOT NULL,
                 position INTEGER NOT NULL,
                 key TEXT NOT NULL,
                 value TEXT NOT NULL,
                 public INTEGER NOT NULL,
                 completed_at INTEGER NOT NULL,
                 PRIMARY KEY (job_id, position)
             )"
        ),
        &[],
    )
    .await?;
    if !has_metadata {
        return Ok(());
    }
    let from = format!("{schema}.job_history");
    let into = format!("{schema}.job_history_attributes");
    let mut after = i64::MIN;
    while let Some(last) = move_page_between(&mut conn, &from, &into, after).await? {
        after = last;
    }
    Ok(())
}

// A page of `from`'s lists, as rows of `into`.
async fn move_page_between(
    conn: &mut SqlConn<'_>,
    from: &str,
    into: &str,
    after: i64,
) -> Result<Option<i64>, StateError> {
    let engine = match conn {
        SqlConn::Sqlite(_) => SqlEngine::Sqlite,
        SqlConn::Postgres(_) => SqlEngine::Postgres,
    };
    let rows = conn
        .fetch_all(
            &format!(
                "SELECT job_id, CAST(COALESCE(length(metadata), 0) AS BIGINT) AS bytes
                   FROM {from} WHERE job_id > {{}} ORDER BY job_id LIMIT {{}}"
            ),
            &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
        )
        .await?;
    let mut page = Vec::with_capacity(rows.len());
    let mut bytes = 0_u64;
    for row in &rows {
        let size = u64::try_from(row.i64("bytes")?).unwrap_or(0);
        if !page.is_empty() && bytes.saturating_add(size) > PAGE_BYTES {
            break;
        }
        bytes = bytes.saturating_add(size);
        page.push(row.i64("job_id")?);
    }
    let Some(&last) = page.last() else {
        return Ok(None);
    };
    let ids = vec!["{}"; page.len()].join(", ");
    let args: Vec<SqlArg> = page.iter().copied().map(SqlArg::I64).collect();
    let listed = conn
        .fetch_all(
            &format!(
                "SELECT job_id, completed_at, metadata AS list FROM {from}
                  WHERE job_id IN ({ids}) AND metadata IS NOT NULL ORDER BY job_id"
            ),
            &args,
        )
        .await?;
    let mut moved: Vec<(i64, i64, String, String, i64)> = Vec::new();
    for row in &listed {
        let job_id = row.i64("job_id")?;
        let Some(text) = row.opt_text("list")? else {
            continue;
        };
        let Some(list) = super::attribute_lists::readable_pairs(&text) else {
            tracing::warn!(job_id, "history attributes that do not read; it keeps none");
            continue;
        };
        let completed_at = row.i64("completed_at")?;
        for (position, (key, value)) in list.into_iter().enumerate() {
            moved.push((job_id, position as i64, key, value, completed_at));
        }
    }
    for chunk in moved.chunks(max_rows_for_engine(engine, 6)) {
        let values = vec!["({}, {}, {}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(job_id, position, key, value, completed_at)| {
                [
                    SqlArg::I64(*job_id),
                    SqlArg::I64(*position),
                    SqlArg::I64(i64::from(is_public_history_attribute_key(key))),
                    SqlArg::Text(key.clone()),
                    SqlArg::Text(value.clone()),
                    SqlArg::I64(*completed_at),
                ]
            })
            .collect();
        conn.execute(
            &format!(
                "INSERT INTO {into}
                     (job_id, position, public, key, value, completed_at) VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(Some(last))
}
