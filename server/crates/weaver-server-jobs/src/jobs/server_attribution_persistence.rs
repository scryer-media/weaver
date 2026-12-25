// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::ids::JobId;
#[cfg(any(test, feature = "test-support"))]
use super::server_attribution::JobServerAttribution;
use crate::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};

pub trait JobsServerAttributionPersistenceInternalQueries {
    fn save_active_server_attribution(
        &self,
        snapshots: Vec<(JobId, String)>,
    ) -> Result<(), StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn load_active_server_attribution(
        &self,
        job_id: JobId,
    ) -> Result<JobServerAttribution, StateError>;
}

impl JobsServerAttributionPersistenceInternalQueries for SqlDatabase {
    fn save_active_server_attribution(
        &self,
        snapshots: Vec<(JobId, String)>,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ActiveServerAttribution, |tx| {
                let snapshots = snapshots.clone();
                Box::pin(async move {
                    for (job_id, json) in snapshots {
                        // UPDATE cannot recreate a cancelled or archived job.
                        tx.execute(
                            "UPDATE active_jobs SET server_attribution = {} WHERE job_id = {}",
                            &[SqlArg::Text(json), SqlArg::I64(job_id.0 as i64)],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    fn load_active_server_attribution(
        &self,
        job_id: JobId,
    ) -> Result<JobServerAttribution, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT server_attribution FROM active_jobs WHERE job_id = {}",
                &[SqlArg::I64(job_id.0 as i64)],
            )
            .await?;
            let json = row
                .map(|row| row.opt_text("server_attribution"))
                .transpose()?
                .flatten();
            Ok(json
                .as_deref()
                .map_or_default(JobServerAttribution::from_storage_json))
        })
    }
}
