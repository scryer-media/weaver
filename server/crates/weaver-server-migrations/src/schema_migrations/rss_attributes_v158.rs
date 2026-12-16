// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 158, upgrade step: each feed's default attributes move from the
// JSON list on its row to rows of `rss_feed_attributes`, and each rule's to
// rows of `rss_rule_attributes`, before the step after this one drops both
// columns.
//
// A page of rows at a time by id: each row's list length is read first, and
// a page stops at a bound on rows and one on bytes, a row larger than the
// bytes' bound a page alone. Every pair keeps its index as its position,
// duplicates and order kept; a list stored past the attribute bounds moves
// whole. An element that is not a key and value pair is passed over; text
// that is not a list is logged by id and carried as no attributes.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn, SqlEngine, max_rows_for_engine};

pub const HOOK_ID: &str = "move_rss_attributes_v158";

// The rows a page reads, and the list bytes it reads at most.
const PAGE_ROWS: i64 = 256;
const PAGE_BYTES: u64 = 16 * 1024 * 1024;

// A list's source: its table and column, and the table its rows go to with
// the column that names their owner.
struct Move {
    table: &'static str,
    column: &'static str,
    target: &'static str,
    owner: &'static str,
}

const MOVES: [Move; 2] = [
    Move {
        table: "rss_feeds",
        column: "default_metadata",
        target: "rss_feed_attributes",
        owner: "feed_id",
    },
    Move {
        table: "rss_rules",
        column: "metadata",
        target: "rss_rule_attributes",
        owner: "rule_id",
    },
];

// Run the step on a connection that is already inside the transaction it
// belongs to.
pub async fn move_rss_attributes(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    for each in &MOVES {
        move_table(conn, each).await?;
    }
    Ok(())
}

async fn move_table(conn: &mut SqlConn<'_>, each: &Move) -> Result<(), StateError> {
    let Move {
        table,
        column,
        target,
        owner,
    } = each;
    let engine = match conn {
        SqlConn::Sqlite(_) => SqlEngine::Sqlite,
        SqlConn::Postgres(_) => SqlEngine::Postgres,
    };
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                &format!(
                    "SELECT id, CAST(COALESCE(length({column}), 0) AS BIGINT) AS bytes
                       FROM {table} WHERE id > {{}} ORDER BY id LIMIT {{}}"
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
            page.push(row.i64("id")?);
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
                    "SELECT id, {column} AS list FROM {table}
                      WHERE id IN ({ids}) AND {column} IS NOT NULL ORDER BY id"
                ),
                &args,
            )
            .await?;
        let mut moved: Vec<(i64, i64, String, String)> = Vec::new();
        for row in &listed {
            let id = row.i64("id")?;
            let Some(text) = row.opt_text("list")? else {
                continue;
            };
            let Some(list) = super::attribute_lists::readable_pairs(&text) else {
                tracing::warn!(id, table, "attributes that do not read; it keeps none");
                continue;
            };
            moved.extend(
                list.into_iter()
                    .enumerate()
                    .map(|(position, (key, value))| (id, position as i64, key, value)),
            );
        }
        for chunk in moved.chunks(max_rows_for_engine(engine, 4)) {
            let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
            let args: Vec<SqlArg> = chunk
                .iter()
                .flat_map(|(id, position, key, value)| {
                    [
                        SqlArg::I64(*id),
                        SqlArg::I64(*position),
                        SqlArg::Text(key.clone()),
                        SqlArg::Text(value.clone()),
                    ]
                })
                .collect();
            conn.execute(
                &format!("INSERT INTO {target} ({owner}, position, key, value) VALUES {values}"),
                &args,
            )
            .await?;
        }
        if read < PAGE_ROWS as usize && page.len() == read {
            return Ok(());
        }
    }
}
