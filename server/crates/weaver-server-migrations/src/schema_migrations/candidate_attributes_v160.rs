// SPDX-License-Identifier: GPL-3.0-or-later

// Migration 160: the attributes a parked duplicate candidate's job is added
// with move from the JSON list on its candidate row to rows of
// `semantic_duplicate_candidate_attributes`, every pair at its index,
// duplicates and order kept. The step after this drops the column.
//
// Candidates outlive history retention, so the rows move a page at a time by
// job id: each row's list length is read first, and a page stops at a bound
// on rows and one on bytes, a row larger than the bytes' bound a page alone.
// A page is two reads and one insert per bind-safe chunk of its pairs. On
// SQLite the pages run before the migration's transaction, each committed,
// so the writer is never held for more than a page; a run cut short carries
// on after the last job that has rows, since a job between that one and the
// page's end had none. On Postgres the pages run inside the migration's
// transaction, which a failure rolls back whole.
//
// An element that is not a key and value pair is passed over; text that is
// not a list is logged by job id and carried as no attributes.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn, SqlEngine, max_rows_for_engine};

pub const HOOK_ID: &str = "move_candidate_attributes_v160";

// The rows a page reads, and the list bytes it reads at most.
pub const PAGE_ROWS: i64 = 256;
pub const PAGE_BYTES: u64 = 16 * 1024 * 1024;

const SQLITE_TABLE: &str =
    include_str!("../db/migrations/0160_candidate_attributes/sqlite_tables.sql");

const CANDIDATES: &str = "semantic_duplicate_candidates";
const ATTRIBUTES: &str = "semantic_duplicate_candidate_attributes";

// Run the step on a connection that is already inside the transaction it
// belongs to.
pub async fn move_candidate_attributes(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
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
            &format!("SELECT MAX(job_id) AS last FROM {ATTRIBUTES}"),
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

// Move the attributes of the next page of candidates after `after`, and give
// the page's last job; None once no row is left.
pub async fn move_page(conn: &mut SqlConn<'_>, after: i64) -> Result<Option<i64>, StateError> {
    let (from, into) = (CANDIDATES, ATTRIBUTES);
    let engine = match conn {
        SqlConn::Sqlite(_) => SqlEngine::Sqlite,
        SqlConn::Postgres(_) => SqlEngine::Postgres,
    };
    let rows = conn
        .fetch_all(
            &format!(
                "SELECT job_id, CAST(COALESCE(length(source_metadata_json), 0) AS BIGINT) AS bytes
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
                "SELECT job_id, source_metadata_json AS list FROM {from}
                  WHERE job_id IN ({ids}) AND source_metadata_json IS NOT NULL ORDER BY job_id"
            ),
            &args,
        )
        .await?;
    let mut moved: Vec<(i64, i64, String, String)> = Vec::new();
    for row in &listed {
        let job_id = row.i64("job_id")?;
        let Some(text) = row.opt_text("list")? else {
            continue;
        };
        let Some(list) = super::attribute_lists::readable_pairs(&text) else {
            tracing::warn!(
                job_id,
                "duplicate candidate attributes that do not read; it keeps none"
            );
            continue;
        };
        for (position, (key, value)) in list.into_iter().enumerate() {
            moved.push((job_id, position as i64, key, value));
        }
    }
    for chunk in moved.chunks(max_rows_for_engine(engine, 4)) {
        let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(job_id, position, key, value)| {
                [
                    SqlArg::I64(*job_id),
                    SqlArg::I64(*position),
                    SqlArg::Text(key.clone()),
                    SqlArg::Text(value.clone()),
                ]
            })
            .collect();
        conn.execute(
            &format!("INSERT INTO {into} (job_id, position, key, value) VALUES {values}"),
            &args,
        )
        .await?;
    }
    Ok(Some(last))
}
