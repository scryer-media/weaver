// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlEngine, SqlRuntime};

pub trait BandwidthPersistenceQueries {
    fn add_bandwidth_usage_minute(
        &self,
        bucket_epoch_minute: i64,
        payload_bytes: u64,
    ) -> Result<(), StateError>;
    fn prune_bandwidth_usage_before(
        &self,
        cutoff_bucket_epoch_minute: i64,
    ) -> Result<usize, StateError>;
}

impl BandwidthPersistenceQueries for Database {
    fn add_bandwidth_usage_minute(
        &self,
        bucket_epoch_minute: i64,
        payload_bytes: u64,
    ) -> Result<(), StateError> {
        self.add_bandwidth_usage_minutes(&[(bucket_epoch_minute, payload_bytes)])
    }

    fn prune_bandwidth_usage_before(
        &self,
        cutoff_bucket_epoch_minute: i64,
    ) -> Result<usize, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "DELETE FROM bandwidth_usage_minute_buckets WHERE bucket_epoch_minute < {}",
                &[SqlArg::I64(cutoff_bucket_epoch_minute)],
            )
            .await?;
            Ok(changed as usize)
        })
    }
}

pub trait BandwidthPersistenceInternalQueries {
    fn add_bandwidth_usage_minutes(&self, entries: &[(i64, u64)]) -> Result<(), StateError>;
    fn add_metered_bandwidth_usage_minutes(
        &self,
        entries: &[(i64, bool, u64)],
    ) -> Result<(), StateError>;
}

impl BandwidthPersistenceInternalQueries for Database {
    fn add_bandwidth_usage_minutes(&self, entries: &[(i64, u64)]) -> Result<(), StateError> {
        self.add_metered_bandwidth_usage_minutes(
            &entries
                .iter()
                .map(|&(minute, bytes)| (minute, true, bytes))
                .collect::<Vec<_>>(),
        )
    }

    fn add_metered_bandwidth_usage_minutes(
        &self,
        entries: &[(i64, bool, u64)],
    ) -> Result<(), StateError> {
        if entries.is_empty() {
            return Ok(());
        }
        let datastore = self.datastore();
        let entries = entries.to_vec();
        self.run_sql_blocking(async move {
            match datastore.engine() {
                SqlEngine::Sqlite => {
                    SqlRuntime::run_in_transaction(
                        &datastore,
                        WriteLabel::AddBandwidthUsageMinutes,
                        |tx| {
                            let entries = entries.clone();
                            Box::pin(async move {
                                for (bucket_epoch_minute, metered, payload_bytes) in entries {
                                    tx.execute(
                                        "INSERT INTO bandwidth_usage_minute_buckets (bucket_epoch_minute, metered, payload_bytes)
                                         VALUES ({}, {}, {})
                                         ON CONFLICT(bucket_epoch_minute, metered)
                                         DO UPDATE SET payload_bytes = bandwidth_usage_minute_buckets.payload_bytes + excluded.payload_bytes",
                                        &[
                                            SqlArg::I64(bucket_epoch_minute),
                                            SqlArg::I64(i64::from(metered)),
                                            SqlArg::I64(payload_bytes as i64),
                                        ],
                                    )
                                    .await?;
                                }
                                Ok(())
                            })
                        },
                    )
                    .await
                }
                SqlEngine::Postgres => {
                    let started = std::time::Instant::now();
                    let placeholders = vec!["({}, {}, {})"; entries.len()].join(", ");
                    let mut args = Vec::with_capacity(entries.len() * 3);
                    for (bucket_epoch_minute, metered, payload_bytes) in entries {
                        args.push(SqlArg::I64(bucket_epoch_minute));
                        args.push(SqlArg::I64(i64::from(metered)));
                        args.push(SqlArg::I64(payload_bytes as i64));
                    }
                    let result = SqlRuntime::execute(
                        datastore.write_exec(),
                        &format!(
                            "INSERT INTO bandwidth_usage_minute_buckets (bucket_epoch_minute, metered, payload_bytes)
                             VALUES {placeholders}
                             ON CONFLICT(bucket_epoch_minute, metered)
                             DO UPDATE SET payload_bytes = bandwidth_usage_minute_buckets.payload_bytes + excluded.payload_bytes"
                        ),
                        &args,
                    )
                    .await
                    .map(|_| ());
                    weaver_server_base::runtime::perf_probe::record_sql_op(
                        SqlEngine::Postgres.as_str(),
                        WriteLabel::AddBandwidthUsageMinutes.as_str(),
                        started.elapsed(),
                    );
                    result
                }
            }
        })
    }
}
