// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 140, upgrade step: each torrent already kept moves its metainfo
// and the files unpacking placed to their own tables, before the step after
// this one drops both columns from its row.
//
// A page of rows at a time by job id: each row's metainfo length is read
// first, and a page stops at a bound on rows and one on bytes, a torrent
// larger than the bytes' bound a page alone. The metainfo is copied in SQL,
// as it is stored, and never read here. Each placed file keeps its index in
// the row's list as its place; a name listed twice keeps the first. A list
// that does not read is skipped, and its torrent has no placed files.

use std::collections::HashSet;

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn, SqlEngine, max_rows_for_engine};

pub const HOOK_ID: &str = "move_torrent_metainfo_outputs_v140";

// The rows a page reads, and the metainfo bytes it copies at most.
const PAGE_ROWS: i64 = 64;
const PAGE_BYTES: u64 = 64 * 1024 * 1024;

// Run the step on a connection that is already inside the transaction it
// belongs to.
pub async fn move_torrent_metainfo_outputs(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let engine = match conn {
        SqlConn::Sqlite(_) => SqlEngine::Sqlite,
        SqlConn::Postgres(_) => SqlEngine::Postgres,
    };
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                "SELECT job_id, CAST(COALESCE(length(metainfo), 0) AS BIGINT) AS bytes
                   FROM torrents WHERE job_id > {} ORDER BY job_id LIMIT {}",
                &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
            )
            .await?;
        if rows.is_empty() {
            return Ok(());
        }
        let read = rows.len();
        // The page: the rows as far as the bytes' bound, the first always.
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
        conn.execute(
            &format!(
                "INSERT INTO torrent_metainfo (job_id, metainfo)
                 SELECT job_id, metainfo FROM torrents
                  WHERE job_id IN ({ids}) AND metainfo IS NOT NULL"
            ),
            &args,
        )
        .await?;
        let listed = conn
            .fetch_all(
                &format!(
                    "SELECT job_id, outputs FROM torrents
                      WHERE job_id IN ({ids}) AND outputs IS NOT NULL ORDER BY job_id"
                ),
                &args,
            )
            .await?;
        let mut outputs: Vec<(i64, i64, String)> = Vec::new();
        for row in &listed {
            let job_id = row.i64("job_id")?;
            let Some(text) = row.opt_text("outputs")? else {
                continue;
            };
            let Ok(names) = weaver_json::from_str::<Vec<String>>(&text) else {
                tracing::warn!(
                    job_id,
                    "a torrent's placed files do not read; it keeps none"
                );
                continue;
            };
            let mut seen = HashSet::with_capacity(names.len());
            for (place, name) in names.into_iter().enumerate() {
                if seen.insert(name.clone()) {
                    outputs.push((job_id, place as i64, name));
                }
            }
        }
        for chunk in outputs.chunks(max_rows_for_engine(engine, 3)) {
            let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
            let args: Vec<SqlArg> = chunk
                .iter()
                .flat_map(|(job_id, place, name)| {
                    [
                        SqlArg::I64(*job_id),
                        SqlArg::I64(*place),
                        SqlArg::Text(name.clone()),
                    ]
                })
                .collect();
            conn.execute(
                &format!("INSERT INTO torrent_outputs (job_id, place, name) VALUES {values}"),
                &args,
            )
            .await?;
        }
        if read < PAGE_ROWS as usize && page.len() == read {
            return Ok(());
        }
    }
}
