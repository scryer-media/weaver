// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The row a job has while it is being sent to a share. It leaves with the
// job's other active rows, in the transaction that archives or deletes it.

use super::ids::JobId;
use super::share_send::{SendCheckpoint, SendingFile, ShareSendRow};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};

pub trait JobsShareSendPersistenceQueries {
    // Writes the job's send over what was there. A job no longer in the
    // queue gets no row.
    fn save_share_send(&self, job_id: JobId, send: &ShareSendRow) -> Result<(), StateError>;
    // The job's send, or `None` for a job that has claimed no folder yet. A
    // checkpoint larger than one may be reads as none: its file starts over.
    fn load_share_send(&self, job_id: JobId) -> Result<Option<ShareSendRow>, StateError>;
}

impl JobsShareSendPersistenceQueries for Database {
    fn save_share_send(&self, job_id: JobId, send: &ShareSendRow) -> Result<(), StateError> {
        let datastore = self.datastore();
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
        let args = vec![
            SqlArg::I64(id),
            SqlArg::I64(i64::from(send.share_id)),
            SqlArg::Text(send.dest_dir.clone()),
            SqlArg::OptText(file_rel),
            SqlArg::OptBytes(checkpoint),
            SqlArg::Bool(send.sent),
            SqlArg::I64((super::model::epoch_ms_now() / 1000.0) as i64),
            SqlArg::I64(id),
        ];
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO job_share_sends
                     (job_id, share_id, dest_dir, file_rel, checkpoint, sent, updated_at)
                 SELECT {}, {}, {}, {}, {}, {}, {}
                  WHERE EXISTS (SELECT 1 FROM active_jobs WHERE job_id = {})
                 ON CONFLICT(job_id) DO UPDATE SET
                     share_id = excluded.share_id,
                     dest_dir = excluded.dest_dir,
                     file_rel = excluded.file_rel,
                     checkpoint = excluded.checkpoint,
                     sent = excluded.sent,
                     updated_at = excluded.updated_at",
                &args,
            )
            .await?;
            Ok(())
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
