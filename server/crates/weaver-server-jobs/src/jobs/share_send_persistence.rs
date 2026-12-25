// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The row a job has while it is being sent to a share. It leaves with the
// job's other active rows, in the transaction that archives or deletes it. The
// list of what the job put there stays with its history row.

use std::sync::Arc;

use super::child_rows::{SENT_FILES_TABLE, delete_job_rows};
use super::ids::JobId;
use super::share_send::{SendCheckpoint, SendingFile, SentFile, ShareSendRow};
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, max_rows_for_tx};
use weaver_server_db::persistence::{StateError, WriteLabel};

pub trait JobsShareSendPersistenceQueries {
    // Writes the job's send over what was there. A job no longer in the
    // queue gets no row.
    fn save_share_send(&self, job_id: JobId, send: &ShareSendRow) -> Result<(), StateError>;
    // Marks the job sent and lists what it put on the share, in the order
    // given, in one transaction: a job is sent with its list or not at all. A
    // list from before is replaced. A job no longer in the queue gets neither.
    fn save_share_sent(
        &self,
        job_id: JobId,
        send: &ShareSendRow,
        files: Arc<[SentFile]>,
    ) -> Result<(), StateError>;
    // The job's send, or `None` for a job that has claimed no folder yet. A
    // checkpoint larger than one may be reads as none: its file starts over.
    fn load_share_send(&self, job_id: JobId) -> Result<Option<ShareSendRow>, StateError>;
}

const SAVE_SEND: &str = "INSERT INTO job_share_sends
         (job_id, share_id, dest_dir, file_rel, checkpoint, sent, updated_at)
     SELECT {}, {}, {}, {}, {}, {}, {}
      WHERE EXISTS (SELECT 1 FROM active_jobs WHERE job_id = {})
     ON CONFLICT(job_id) DO UPDATE SET
         share_id = excluded.share_id,
         dest_dir = excluded.dest_dir,
         file_rel = excluded.file_rel,
         checkpoint = excluded.checkpoint,
         sent = excluded.sent,
         updated_at = excluded.updated_at";

fn send_args(job_id: JobId, send: &ShareSendRow) -> Vec<SqlArg> {
    let id = job_id.0 as i64;
    let (file_rel, checkpoint) = match &send.file {
        Some(file) => (
            Some(file.rel.clone()),
            file.checkpoint
                .as_ref()
                .map(|checkpoint| checkpoint.as_bytes().to_vec()),
        ),
        None => (None, None),
    };
    vec![
        SqlArg::I64(id),
        SqlArg::I64(i64::from(send.share_id)),
        SqlArg::Text(send.dest_dir.clone()),
        SqlArg::OptText(file_rel),
        SqlArg::OptBytes(checkpoint),
        SqlArg::Bool(send.sent),
        SqlArg::I64((super::model::epoch_ms_now() / 1000.0) as i64),
        SqlArg::I64(id),
    ]
}

impl JobsShareSendPersistenceQueries for Database {
    fn save_share_send(&self, job_id: JobId, send: &ShareSendRow) -> Result<(), StateError> {
        let datastore = self.datastore();
        let args = send_args(job_id, send);
        self.run_sql_blocking(async move {
            SqlRuntime::execute(datastore.write_exec(), SAVE_SEND, &args).await?;
            Ok(())
        })
    }

    fn save_share_sent(
        &self,
        job_id: JobId,
        send: &ShareSendRow,
        files: Arc<[SentFile]>,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let id = job_id.0 as i64;
        let args = send_args(job_id, send);
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::SaveShareSent, |tx| {
                let (args, files) = (args.clone(), Arc::clone(&files));
                Box::pin(async move {
                    if tx.execute(SAVE_SEND, &args).await? == 0 {
                        return Ok(());
                    }
                    delete_job_rows(tx, &[SENT_FILES_TABLE], id).await?;
                    let most = max_rows_for_tx(tx, 4);
                    for (chunk, files) in files.chunks(most).enumerate() {
                        let values = vec!["({}, {}, {}, {})"; files.len()].join(", ");
                        let mut args = Vec::with_capacity(files.len() * 4);
                        for (at, file) in files.iter().enumerate() {
                            args.push(SqlArg::I64(id));
                            args.push(SqlArg::I64((chunk * most + at) as i64));
                            args.push(SqlArg::Text(file.rel_path.clone()));
                            args.push(SqlArg::I64(
                                i64::try_from(file.size_bytes).unwrap_or(i64::MAX),
                            ));
                        }
                        tx.execute(
                            &format!(
                                "INSERT INTO job_sent_files
                                     (job_id, ordinal, rel_path, size_bytes)
                                 VALUES {values}"
                            ),
                            &args,
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    fn load_share_send(&self, job_id: JobId) -> Result<Option<ShareSendRow>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT share_id, dest_dir, file_rel, checkpoint, sent
                   FROM job_share_sends WHERE job_id = {}",
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?
            .map(|row| {
                let checkpoint = row
                    .opt_bytes("checkpoint")?
                    .and_then(|bytes| SendCheckpoint::new(bytes).ok());
                Ok(ShareSendRow {
                    share_id: u32::try_from(row.i64("share_id")?).map_err(|_| {
                        StateError::Database(
                            "a send's share id is outside the supported range".into(),
                        )
                    })?,
                    dest_dir: row.text("dest_dir")?,
                    file: row
                        .opt_text("file_rel")?
                        .map(|rel| SendingFile { rel, checkpoint }),
                    sent: row.bool("sent")?,
                })
            })
            .transpose()
        })
    }
}
