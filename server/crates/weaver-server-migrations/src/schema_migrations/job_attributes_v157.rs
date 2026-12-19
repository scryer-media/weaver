// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 157, upgrade step: each queued job and each torrent moves its
// attributes from the JSON list on its row to rows of `job_attributes`, and
// a queued job's record of full file names to rows of
// `job_full_file_names`, before the step after this one drops both columns.
//
// A page of rows at a time by job id: each row's list length is read first,
// and a page stops at a bound on rows and one on bytes, a row larger than
// the bytes' bound a page alone. Every pair keeps its index as its position,
// duplicates and order kept; a list stored past the attribute bounds moves
// whole. An element that is not a key and value pair is passed over; text
// that is not a list is logged by job id and carried as no attributes.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn, SqlEngine, max_rows_for_engine};

pub const HOOK_ID: &str = "move_job_attributes_v157";

// The rows a page reads, and the list bytes it reads at most.
const PAGE_ROWS: i64 = 256;
const PAGE_BYTES: u64 = 16 * 1024 * 1024;

// Run the step on a connection that is already inside the transaction it
// belongs to.
pub async fn move_job_attributes(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    for table in ["active_jobs", "torrents"] {
        move_table(conn, table).await?;
    }
    Ok(())
}

async fn move_table(conn: &mut SqlConn<'_>, table: &str) -> Result<(), StateError> {
    let engine = match conn {
        SqlConn::Sqlite(_) => SqlEngine::Sqlite,
        SqlConn::Postgres(_) => SqlEngine::Postgres,
    };
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                &format!(
                    "SELECT job_id, CAST(COALESCE(length(metadata), 0) AS BIGINT) AS bytes
                       FROM {table} WHERE job_id > {{}} ORDER BY job_id LIMIT {{}}"
                ),
                &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
            )
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        let read = rows.len();
        let mut page = Vec::with_capacity(read);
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
            return Ok(());
        };
        after = last;
        let ids = vec!["{}"; page.len()].join(", ");
        let args: Vec<SqlArg> = page.iter().copied().map(SqlArg::I64).collect();
        let listed = conn
            .fetch_all(
                &format!(
                    "SELECT job_id, metadata FROM {table}
                      WHERE job_id IN ({ids}) AND metadata IS NOT NULL ORDER BY job_id"
                ),
                &args,
            )
            .await?;
        let mut attributes: Vec<(i64, i64, String, String)> = Vec::new();
        let mut names: Vec<(i64, i64, String, String)> = Vec::new();
        for row in &listed {
            let job_id = row.i64("job_id")?;
            let Some(text) = row.opt_text("metadata")? else {
                continue;
            };
            let Some(list) = super::attribute_lists::readable_pairs(&text) else {
                tracing::warn!(
                    job_id,
                    table,
                    "a job's attributes do not read; it keeps none"
                );
                continue;
            };
            let (rows, entries) = weaver_server_jobs::jobs::attribute_store::stored_rows(&list);
            attributes.extend(rows.into_iter().map(|(position, key, value)| {
                (job_id, position, key.to_string(), value.to_string())
            }));
            names.extend(
                entries.into_iter().enumerate().map(|(position, entry)| {
                    (job_id, position as i64, entry.name, entry.full_name)
                }),
            );
        }
        for (target, columns, list) in [
            (
                "job_attributes",
                "job_id, position, key, value",
                &attributes,
            ),
            (
                "job_full_file_names",
                "job_id, position, name, full_name",
                &names,
            ),
        ] {
            for chunk in list.chunks(max_rows_for_engine(engine, 4)) {
                let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
                let args: Vec<SqlArg> = chunk
                    .iter()
                    .flat_map(|(job_id, position, first, second)| {
                        [
                            SqlArg::I64(*job_id),
                            SqlArg::I64(*position),
                            SqlArg::Text(first.clone()),
                            SqlArg::Text(second.clone()),
                        ]
                    })
                    .collect();
                conn.execute(
                    &format!("INSERT INTO {target} ({columns}) VALUES {values}"),
                    &args,
                )
                .await?;
            }
        }
        if read < PAGE_ROWS as usize && page.len() == read {
            return Ok(());
        }
    }
}
