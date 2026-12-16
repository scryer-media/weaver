// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 88, upgrade step: every history row is given its search key,
// and Postgres is given trigram matching for the History search.
//
// The History search finds its text in any of a row's titles, accents and
// case and separators aside (`history_search_columns`). Rust builds that
// key, so 88 stores it in `search_key` and this step fills it, with the full
// release name 87 stores, for the rows written before it. A restore of an
// older bundle runs the same fill.
//
// On Postgres the search also matches a close spelling through pg_trgm.
// Installing the extension needs a privilege a database role may not have,
// so it is tried under a savepoint. `weaver_history_fuzzy` is the one name
// the search calls: the trigram match when the extension is there, and
// false when it is not, so the search falls back to its LIKE alone.

use std::collections::HashMap;

use super::history_release_name_v87::stored_attributes;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn, SqlEngine, max_rows_for_engine};
use weaver_server_history::history::attributes::history_search_columns;

pub const HOOK_ID: &str = "fill_history_search_keys_v88";
// The schema that first stores a history row's search key. A backup taken
// below it restores rows without one.
pub const SCHEMA_VERSION: i64 = 88;

// Five binds a row in the update, well under either engine's bind limit.
pub const PAGE_ROWS: i64 = 1_000;

const TRIGRAM_FUZZY: &str =
    "CREATE OR REPLACE FUNCTION weaver_history_fuzzy(needle text, search_key text)
    RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT needle <% search_key $$";
const TRIGRAM_INDEX: &str = "CREATE INDEX IF NOT EXISTS idx_job_history_search_key_trgm
    ON job_history USING gin (search_key gin_trgm_ops)";
const NO_FUZZY: &str =
    "CREATE OR REPLACE FUNCTION weaver_history_fuzzy(needle text, search_key text)
    RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT false $$";

// Where a history row's attributes are read from when its search columns
// are filled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoryAttributesAt {
    // The JSON list in the row's `metadata` column, which the schema keeps
    // until migration 158 moves it to rows.
    MetadataColumn,
    // The row's attribute rows, in position order: the schema from 158 on.
    AttributeRows,
}

// The migration step: the stored columns, then on Postgres the fuzzy match.
pub async fn fill_history_search_keys_and_fuzzy(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    fill_history_search_columns(conn, HistoryAttributesAt::MetadataColumn).await?;
    if matches!(conn, SqlConn::Postgres(_)) {
        install_postgres_fuzzy(conn).await?;
    }
    Ok(())
}

async fn install_postgres_fuzzy(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    conn.execute("SAVEPOINT weaver_pg_trgm", &[]).await?;
    match conn
        .execute("CREATE EXTENSION IF NOT EXISTS pg_trgm", &[])
        .await
    {
        Ok(_) => {
            conn.execute("RELEASE SAVEPOINT weaver_pg_trgm", &[])
                .await?;
            conn.execute(TRIGRAM_FUZZY, &[]).await?;
            conn.execute(TRIGRAM_INDEX, &[]).await?;
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "pg_trgm could not be installed; the History search matches exact text only"
            );
            conn.execute("ROLLBACK TO SAVEPOINT weaver_pg_trgm", &[])
                .await?;
            conn.execute("RELEASE SAVEPOINT weaver_pg_trgm", &[])
                .await?;
            conn.execute(NO_FUZZY, &[]).await?;
        }
    }
    Ok(())
}

// Sets `release_name` and `search_key` on every history row from its name
// and attributes, a page at a time by job id. Rows already right are not
// written. Run on a connection already inside its transaction. A page is
// one read of the rows, with the attribute rows one read per bind-safe
// chunk of the page's ids, and at most one update.
pub async fn fill_history_search_columns(
    conn: &mut SqlConn<'_>,
    at: HistoryAttributesAt,
) -> Result<(), StateError> {
    let column = match at {
        HistoryAttributesAt::MetadataColumn => "metadata",
        HistoryAttributesAt::AttributeRows => "NULL AS metadata",
    };
    let mut after = i64::MIN;
    loop {
        let rows = conn
            .fetch_all(
                &format!(
                    "SELECT job_id, name, {column}, release_name, search_key
                       FROM job_history
                      WHERE job_id > {{}}
                      ORDER BY job_id
                      LIMIT {{}}"
                ),
                &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
            )
            .await?;
        let Some(last) = rows.last() else {
            return Ok(());
        };
        after = last.i64("job_id")?;
        let page_len = rows.len();
        let mut lists = match at {
            HistoryAttributesAt::MetadataColumn => Default::default(),
            HistoryAttributesAt::AttributeRows => {
                let ids = rows
                    .iter()
                    .map(|row| row.i64("job_id"))
                    .collect::<Result<Vec<_>, _>>()?;
                attribute_rows(conn, &ids).await?
            }
        };

        let mut changed = Vec::new();
        for row in rows {
            let job_id = row.i64("job_id")?;
            let attributes = match at {
                HistoryAttributesAt::MetadataColumn => {
                    stored_attributes(row.opt_text("metadata")?.as_deref())
                }
                HistoryAttributesAt::AttributeRows => lists.remove(&job_id).unwrap_or_default(),
            };
            let (release_name, search_key) =
                history_search_columns(&row.text("name")?, &attributes);
            if row.text("release_name")? != release_name || row.text("search_key")? != search_key {
                changed.push((job_id, release_name, search_key));
            }
        }
        if !changed.is_empty() {
            let cases = vec!["WHEN {} THEN {}"; changed.len()].join(" ");
            let ids = vec!["{}"; changed.len()].join(", ");
            let sql = format!(
                "UPDATE job_history
                    SET release_name = CASE job_id {cases} END,
                        search_key = CASE job_id {cases} END
                  WHERE job_id IN ({ids})"
            );
            let mut args = Vec::with_capacity(changed.len() * 5);
            for (job_id, release_name, _) in &changed {
                args.push(SqlArg::I64(*job_id));
                args.push(SqlArg::Text(release_name.clone()));
            }
            for (job_id, _, search_key) in &changed {
                args.push(SqlArg::I64(*job_id));
                args.push(SqlArg::Text(search_key.clone()));
            }
            args.extend(changed.iter().map(|(job_id, _, _)| SqlArg::I64(*job_id)));
            conn.execute(&sql, &args).await?;
        }
        if page_len < PAGE_ROWS as usize {
            return Ok(());
        }
    }
}

// The attribute lists of `ids` from their history rows, in position order.
async fn attribute_rows(
    conn: &mut SqlConn<'_>,
    ids: &[i64],
) -> Result<HashMap<i64, Vec<(String, String)>>, StateError> {
    let engine = match conn {
        SqlConn::Sqlite(_) => SqlEngine::Sqlite,
        SqlConn::Postgres(_) => SqlEngine::Postgres,
    };
    let mut lists: HashMap<i64, Vec<(String, String)>> = HashMap::new();
    for chunk in ids.chunks(max_rows_for_engine(engine, 1)) {
        let binds = vec!["{}"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
        for row in conn
            .fetch_all(
                &format!(
                    "SELECT job_id, key, value FROM job_history_attributes
                      WHERE job_id IN ({binds}) ORDER BY job_id, position"
                ),
                &args,
            )
            .await?
        {
            lists
                .entry(row.i64("job_id")?)
                .or_default()
                .push((row.text("key")?, row.text("value")?));
        }
    }
    Ok(lists)
}
