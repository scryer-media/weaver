// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The tables that hang off a job row, and their per-job deletes: the active
// job's child tables, and the script rows a job keeps in either half.

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlTx, max_rows_for_tx};

// The stored NZB is not among them: it stays while the job's history row
// does, and goes by `delete_unowned_job_nzbs_tx`.
pub const ACTIVE_JOB_CHILD_TABLES: [&str; 18] = [
    "job_attributes",
    "job_full_file_names",
    "active_file_progress",
    "active_files",
    "active_file_identities",
    "active_extracted",
    "active_detected_archives",
    "active_job_outlines",
    "graph_nodes",
    "graph_members",
    "graph_coverage",
    "graph_envelopes",
    "graph_crypt",
    "graph_holds",
    "graph_facts_parts",
    "graph_held_parts",
    "job_adopted_files",
    "job_share_sends",
];

// The files a job put on a share. Like the stored NZB, they stay with the job's
// history row, and go by `delete_unowned_sent_files_tx`.
pub const SENT_FILES_TABLE: &str = "job_sent_files";

// Deletes one job's rows from each table, in order. PostgreSQL takes them in
// one statement.
pub async fn delete_job_rows(
    tx: &mut SqlTx<'_>,
    tables: &[&str],
    id: i64,
) -> Result<(), StateError> {
    if matches!(&*tx, SqlTx::Postgres(_)) {
        let mut sql = String::from("WITH ");
        for (idx, table) in tables.iter().enumerate() {
            if idx > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!(
                "d{idx} AS (DELETE FROM {table} WHERE job_id = {{}})"
            ));
        }
        sql.push_str(" SELECT 1");
        let args = vec![SqlArg::I64(id); tables.len()];
        tx.execute(&sql, &args).await?;
        return Ok(());
    }

    for table in tables {
        tx.execute(
            &format!("DELETE FROM {table} WHERE job_id = {{}}"),
            &[SqlArg::I64(id)],
        )
        .await?;
    }
    Ok(())
}

// Clears what an earlier run of this job id left in the child tables, so a
// job written again under the same id starts with none of it. Its stored NZB
// is written over by the caller.
pub async fn delete_active_job_child_rows_tx(
    tx: &mut SqlTx<'_>,
    job_id: JobId,
) -> Result<(), StateError> {
    let mut tables = ACTIVE_JOB_CHILD_TABLES.to_vec();
    tables.push(SENT_FILES_TABLE);
    delete_job_rows(tx, &tables, job_id.0 as i64).await
}

// Deletes the rows of `table` that belong to these jobs, for each job that is
// in neither the queue nor the history.
pub(super) async fn delete_unowned_rows_tx(
    tx: &mut SqlTx<'_>,
    table: &'static str,
    job_ids: &[i64],
) -> Result<usize, StateError> {
    let mut deleted = 0;
    for chunk in job_ids.chunks(max_rows_for_tx(tx, 1)) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let args = chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
        deleted += tx
            .execute(
                &format!(
                    "DELETE FROM {table}
                      WHERE job_id IN ({placeholders})
                        AND NOT EXISTS (
                            SELECT 1 FROM active_jobs WHERE active_jobs.job_id = {table}.job_id
                        )
                        AND NOT EXISTS (
                            SELECT 1 FROM job_history WHERE job_history.job_id = {table}.job_id
                        )"
                ),
                &args,
            )
            .await? as usize;
    }
    Ok(deleted)
}

// The files these jobs put on a share leave once neither the queue nor the
// history holds the job.
pub async fn delete_unowned_sent_files_tx(
    tx: &mut SqlTx<'_>,
    job_ids: &[i64],
) -> Result<usize, StateError> {
    delete_unowned_rows_tx(tx, SENT_FILES_TABLE, job_ids).await
}

// Archive moves active rows to history, so deletion is explicit rather than an FK cascade.
pub async fn delete_script_state_tx(tx: &mut SqlTx<'_>, job_id: i64) -> Result<(), StateError> {
    // Taken in the same order as insertion takes it.
    tx.execute(
        "UPDATE script_output_state SET next_seq = next_seq WHERE singleton = 1",
        &[],
    )
    .await?;
    delete_script_state_rows_tx(tx, &[job_id]).await
}

// The tables a job's scripts leave rows in, and which of its rows go with it.
// Another handler's queued call is still owed once the job is gone, and its
// results are kept by its own rule; only the rows that say what it was
// already told go.
const SCRIPT_STATE_TABLES: [(&str, &str); 3] = [
    ("script_outputs", " AND handler = 'script'"),
    (
        "script_event_queue",
        " AND (handler = 'script' OR state = 'done')",
    ),
    ("script_job_state", ""),
];

// The rows half of `delete_script_state_tx`, for a caller that already holds
// the `script_output_state` lock and deletes many jobs under it.
pub async fn delete_script_state_rows_tx(
    tx: &mut SqlTx<'_>,
    job_ids: &[i64],
) -> Result<(), StateError> {
    for chunk in job_ids.chunks(max_rows_for_tx(tx, 1)) {
        let placeholders = vec!["{}"; chunk.len()].join(", ");
        let args = chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
        for (table, of_the_job) in SCRIPT_STATE_TABLES {
            tx.execute(
                &format!("DELETE FROM {table} WHERE job_id IN ({placeholders}){of_the_job}"),
                &args,
            )
            .await?;
        }
    }
    Ok(())
}
