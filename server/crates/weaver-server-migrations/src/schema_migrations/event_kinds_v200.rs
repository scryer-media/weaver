// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Migration 200, upgrade step: what a script printed is one kind of event.
//
// Versions before 0.15 recorded the end of a script's output as
// `PostProcessingScriptOutput`. Later ones record it as `ScriptOutput`, and
// have no reader of the older word. Every other kind has always been stored
// by the name it has now. The rows are written a page of ids at a time.
//
// The words are spelled out here as they stood at schema 200, so later
// changes to the code do not change what this step does.

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn};

const PAGE_ROWS: i64 = 10_000;

// Rewrite the older word in the next page of events after `after`, and give
// the page's last id; None once none is left.
pub async fn rename_page(conn: &mut SqlConn<'_>, after: i64) -> Result<Option<i64>, StateError> {
    let page = conn
        .fetch_all(
            "SELECT MAX(id) AS last
               FROM (SELECT id FROM job_events WHERE id > {} ORDER BY id LIMIT {}) AS page",
            &[SqlArg::I64(after), SqlArg::I64(PAGE_ROWS)],
        )
        .await?;
    let Some(last) = page
        .first()
        .map(|row| row.opt_i64("last"))
        .transpose()?
        .flatten()
    else {
        return Ok(None);
    };
    conn.execute(
        "UPDATE job_events SET kind = 'ScriptOutput'
          WHERE id > {} AND id <= {} AND kind = 'PostProcessingScriptOutput'",
        &[SqlArg::I64(after), SqlArg::I64(last)],
    )
    .await?;
    Ok(Some(last))
}

// Every page, on a connection that is already inside the transaction it
// belongs to: a restore, or the migration on Postgres.
pub async fn rename_kinds(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    let mut after = i64::MIN;
    while let Some(last) = rename_page(conn, after).await? {
        after = last;
    }
    Ok(())
}
