// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use chrono::{DateTime, Local, Utc};
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_settings::settings::schedules::SettingsSchedulesInternalQueries;

use crate::servers::{
    ServerConfig, ServerDownloadQuotaConfig, ServerDownloadQuotaPeriod, record::ServerRecord,
};
use weaver_server_base::operations::usage_history::REMOVED_SERVER_ID_PREFIX;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlResult, SqlRuntime, SqlTx};
use weaver_server_db::persistence::{ServerStoreFault, StateError};

// What a server save does to the server's posting route.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum PostingRouteChange {
    // The stored posting route stays as it is.
    #[default]
    Keep,
    // The posting route is deleted: the server posts on its download route.
    Clear,
    // The posting route is saved as given.
    Save(crate::proxies::RoutingPolicy),
}

pub trait ServersPersistenceQueries {
    fn insert_server(&self, server: &ServerConfig) -> Result<(), StateError>;
    fn insert_server_with_routing(
        &self,
        server: &ServerConfig,
        routing: Option<&crate::proxies::RoutingPolicy>,
        posting: &PostingRouteChange,
    ) -> Result<(), StateError>;
    fn update_server(&self, server: &ServerConfig) -> Result<(), StateError>;
    fn update_server_with_routing(
        &self,
        server: &ServerConfig,
        routing: Option<&crate::proxies::RoutingPolicy>,
        posting: &PostingRouteChange,
    ) -> Result<(), StateError>;
    fn update_server_pipelining_depth(&self, id: u32, depth: Option<u8>) -> Result<(), StateError>;
    fn update_server_posting_allowed(&self, id: u32, allowed: bool) -> Result<bool, StateError>;
    fn delete_server(&self, id: u32) -> Result<bool, StateError>;
    fn delete_server_at(&self, id: u32, now: DateTime<Local>) -> Result<ServerRemoval, StateError>;
}

impl ServersPersistenceQueries for SqlDatabase {
    fn insert_server(&self, server: &ServerConfig) -> Result<(), StateError> {
        self.insert_server_with_routing(server, None, &PostingRouteChange::Keep)
    }

    fn insert_server_with_routing(
        &self,
        server: &ServerConfig,
        routing: Option<&crate::proxies::RoutingPolicy>,
        posting: &PostingRouteChange,
    ) -> Result<(), StateError> {
        self.insert_server_row(server, routing, posting, true)
    }

    fn update_server(&self, server: &ServerConfig) -> Result<(), StateError> {
        self.update_server_with_routing(server, None, &PostingRouteChange::Keep)
    }

    fn update_server_with_routing(
        &self,
        server: &ServerConfig,
        routing: Option<&crate::proxies::RoutingPolicy>,
        posting: &PostingRouteChange,
    ) -> Result<(), StateError> {
        use weaver_server_db::persistence::encryption::encrypt_secret_for_write;

        let datastore = self.datastore();
        let record = ServerRecord::from_config(server);
        let encrypted_password = encrypt_secret_for_write(self.encryption_key(), &record.password)
            .map_err(StateError::Database)?;
        let mut args = server_args(record, encrypted_password)?;
        let id = args.remove(0);
        args.push(id);
        let routing = routing.cloned();
        let posting = posting.clone();
        let id = server.id;
        let consumer = crate::proxies::Consumer::Server(id);
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "save_consumer_routing", |tx| {
                let args = args.clone();
                let routing = routing.clone();
                let posting = posting.clone();
                Box::pin(async move {
                    crate::proxies::lock_network(tx).await?;
                    tx.execute(
                        "UPDATE servers
                    SET host = {}, port = {}, tls = {}, username = {}, password = {},
                        connections = {}, active = {}, supports_pipelining = {},
                        pipelining_depth = {}, priority = {},
                        backfill = {}, retention_days = {}, max_download_speed = {},
                        download_quota_enabled = {}, download_quota_limit_bytes = {},
                        download_quota_period = {}, download_quota_reset_time_minutes_local = {},
                        download_quota_weekly_reset_weekday = {},
                        download_quota_monthly_reset_day = {}, tls_ca_cert = {},
                        tls_name_mismatch_certificate_der = {}, posting_allowed = {}
                  WHERE id = {}",
                        &args,
                    )
                    .await?;
                    crate::proxies::persistence::write_routing(tx, consumer, routing.as_ref())
                        .await?;
                    write_posting_route(tx, id, &posting).await?;
                    Ok(())
                })
            })
            .await
        })
    }

    // Write through one proven BODY pipelining depth. Narrow on purpose: the
    // download runtime learns this while a user may be editing the same row,
    // so it must not carry the rest of the record with it.
    fn update_server_pipelining_depth(&self, id: u32, depth: Option<u8>) -> Result<(), StateError> {
        let datastore = self.datastore();
        let args = vec![
            SqlArg::OptI64(depth.map(i64::from)),
            SqlArg::I64(i64::from(id)),
        ];
        self.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE servers SET pipelining_depth = {} WHERE id = {}",
                &args,
            )
            .await?;
            Ok(())
        })
    }

    // Write one server's posting allow and nothing else of its row; answers
    // whether the server exists.
    fn update_server_posting_allowed(&self, id: u32, allowed: bool) -> Result<bool, StateError> {
        let datastore = self.datastore();
        let args = vec![SqlArg::Bool(allowed), SqlArg::I64(i64::from(id))];
        self.run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                datastore.write_exec(),
                "UPDATE servers SET posting_allowed = {} WHERE id = {}",
                &args,
            )
            .await?;
            Ok(changed > 0)
        })
    }

    fn delete_server(&self, id: u32) -> Result<bool, StateError> {
        self.delete_server_at(id, Local::now())
            .map(|removal| removal.removed)
    }

    /// Delete a server as of `now`.
    ///
    /// A new server can take this id, so the removed server's data used
    /// never stays under it. A server whose quota resets on a calendar keeps
    /// its rows, moved to a consumer id no live server can have, until that
    /// quota's next reset after `now`; housekeeping then drops them. Any
    /// other server's rows go at once.
    fn delete_server_at(&self, id: u32, now: DateTime<Local>) -> Result<ServerRemoval, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "delete_routed_consumer", |tx| {
                Box::pin(async move {
                    let kept_usage = keep_removed_usage(tx, id, now).await?;
                    SqlDatabase::remove_server_schedules(&mut tx.conn(), id).await?;
                    let changed = tx
                        .execute(
                            "DELETE FROM servers WHERE id = {}",
                            &[SqlArg::I64(i64::from(id))],
                        )
                        .await?;
                    tx.execute(
                        "DELETE FROM proxy_routes WHERE consumer IN ({}, {})",
                        &server_route_keys(id),
                    )
                    .await?;
                    // A new server can take this id; it must not inherit the
                    // removed server's data used. Kept rows moved above.
                    if kept_usage.is_none() {
                        tx.execute(
                            "DELETE FROM usage_daily WHERE consumer_kind = {} AND consumer_id = {}",
                            &[server_kind(), SqlArg::Text(id.to_string())],
                        )
                        .await?;
                    }
                    Ok(ServerRemoval {
                        removed: changed > 0,
                        kept_usage,
                    })
                })
            })
            .await
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
pub trait ServersPersistenceInternalQueries {
    #[cfg(any(test, feature = "test-support"))]
    fn insert_server_past_limit(&self, server: &ServerConfig) -> Result<(), StateError>;
}

#[cfg(any(test, feature = "test-support"))]
impl ServersPersistenceInternalQueries for SqlDatabase {
    // A stored list past the limit, as an older version could leave one, so
    // the upgrade step that trims it can be tested.
    #[cfg(any(test, feature = "test-support"))]
    fn insert_server_past_limit(&self, server: &ServerConfig) -> Result<(), StateError> {
        self.insert_server_row(server, None, &PostingRouteChange::Keep, false)
    }
}

trait ServersPersistenceLocalQueries {
    fn insert_server_row(
        &self,
        server: &ServerConfig,
        routing: Option<&crate::proxies::RoutingPolicy>,
        posting: &PostingRouteChange,
        within_limit: bool,
    ) -> Result<(), StateError>;
}

impl ServersPersistenceLocalQueries for SqlDatabase {
    fn insert_server_row(
        &self,
        server: &ServerConfig,
        routing: Option<&crate::proxies::RoutingPolicy>,
        posting: &PostingRouteChange,
        within_limit: bool,
    ) -> Result<(), StateError> {
        use weaver_server_db::persistence::encryption::encrypt_secret_for_write;

        let datastore = self.datastore();
        let record = ServerRecord::from_config(server);
        let encrypted_password = encrypt_secret_for_write(self.encryption_key(), &record.password)
            .map_err(StateError::Database)?;
        let args = server_args(record, encrypted_password)?;
        let routing = routing.cloned();
        let posting = posting.clone();
        let id = server.id;
        let consumer = crate::proxies::Consumer::Server(id);
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "save_consumer_routing", |tx| {
                let args = args.clone(); let routing = routing.clone();
                let posting = posting.clone();
                Box::pin(async move {
            crate::proxies::lock_network(tx).await?;
            if within_limit {
                refuse_past_server_limit(tx).await?;
            }
            tx.execute(
                "INSERT INTO servers
                    (id, host, port, tls, username, password, connections, active, supports_pipelining, pipelining_depth, priority, backfill, retention_days, max_download_speed, download_quota_enabled, download_quota_limit_bytes, download_quota_period, download_quota_reset_time_minutes_local, download_quota_weekly_reset_weekday, download_quota_monthly_reset_day, tls_ca_cert, tls_name_mismatch_certificate_der, posting_allowed)
                 VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                &args,
            )
            .await?;
            crate::proxies::persistence::write_routing(tx, consumer, routing.as_ref())
                .await?;
            write_posting_route(tx, id, &posting).await?;
            Ok(())
                })
            }).await
        })
    }
}

/// What deleting a server did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerRemoval {
    /// Whether a server had the id.
    pub removed: bool,
    /// The server consumer id its data used is kept under until its quota
    /// resets, or `None` when that was deleted with it.
    pub kept_usage: Option<String>,
}

/// When a removed server's data used goes: its quota's next reset after
/// `now`. `None` for no quota, or one that never resets by itself.
pub fn removed_usage_kept_until(
    quota: &ServerDownloadQuotaConfig,
    now: DateTime<Local>,
) -> Option<DateTime<Utc>> {
    if !quota.enabled {
        return None;
    }
    crate::servers::transfer_policy::quota_window(now, quota.into()).map(|window| window.end)
}

fn server_kind() -> SqlArg {
    SqlArg::Text(
        weaver_server_base::operations::usage_history::UsageConsumerKind::Server
            .as_str()
            .to_string(),
    )
}

// Move a server's rows under a fresh removed-server consumer id with a
// record of its name and removal time, when its quota has a next reset.
async fn keep_removed_usage(
    tx: &mut SqlTx<'_>,
    id: u32,
    now: DateTime<Local>,
) -> SqlResult<Option<String>> {
    let Some(row) = tx
        .fetch_optional(
            "SELECT host, download_quota_enabled, download_quota_period,
                    download_quota_reset_time_minutes_local,
                    download_quota_weekly_reset_weekday,
                    download_quota_monthly_reset_day
               FROM servers WHERE id = {}",
            &[SqlArg::I64(i64::from(id))],
        )
        .await?
    else {
        return Ok(None);
    };
    // A quota this cannot read has no reset to wait for.
    let period = ServerDownloadQuotaPeriod::parse(&row.text("download_quota_period")?);
    let weekday = crate::servers::record::parse_quota_weekday(
        &row.text("download_quota_weekly_reset_weekday")?,
    );
    let (Some(period), Some(weekly_reset_weekday)) = (period, weekday) else {
        return Ok(None);
    };
    let quota = ServerDownloadQuotaConfig {
        enabled: row.bool("download_quota_enabled")?,
        limit_bytes: 0,
        period,
        reset_time_minutes_local: u16::try_from(
            row.i64("download_quota_reset_time_minutes_local")?,
        )
        .unwrap_or(0),
        weekly_reset_weekday,
        monthly_reset_day: u8::try_from(row.i64("download_quota_monthly_reset_day")?).unwrap_or(1),
    };
    let Some(until) = removed_usage_kept_until(&quota, now) else {
        return Ok(None);
    };

    let base = format!("{REMOVED_SERVER_ID_PREFIX}{id}-{}", now.timestamp());
    let mut consumer_id = base.clone();
    let mut attempt = 1u32;
    while tx
        .fetch_optional(
            "SELECT consumer_id FROM usage_removed_servers WHERE consumer_id = {}",
            &[SqlArg::Text(consumer_id.clone())],
        )
        .await?
        .is_some()
    {
        attempt += 1;
        consumer_id = format!("{base}-{attempt}");
    }
    tx.execute(
        "INSERT INTO usage_removed_servers (consumer_id, server_id, host, remove_at)
         VALUES ({}, {}, {}, {})",
        &[
            SqlArg::Text(consumer_id.clone()),
            SqlArg::I64(i64::from(id)),
            SqlArg::Text(row.text("host")?),
            SqlArg::I64(until.timestamp()),
        ],
    )
    .await?;
    tx.execute(
        "UPDATE usage_daily SET consumer_id = {} WHERE consumer_kind = {} AND consumer_id = {}",
        &[
            SqlArg::Text(consumer_id.clone()),
            server_kind(),
            SqlArg::Text(id.to_string()),
        ],
    )
    .await?;
    Ok(Some(consumer_id))
}

// Every row a server delete removes: the server's schedule rules, the server,
// and its proxy route. Runs inside the caller's transaction.
pub async fn delete_server_rows(
    conn: &mut weaver_server_db::persistence::sql_runtime::SqlConn<'_>,
    id: u32,
) -> Result<bool, StateError> {
    SqlDatabase::remove_server_schedules(conn, id).await?;
    let changed = conn
        .execute(
            "DELETE FROM servers WHERE id = {}",
            &[SqlArg::I64(i64::from(id))],
        )
        .await?;
    conn.execute(
        "DELETE FROM proxy_routes WHERE consumer IN ({}, {})",
        &server_route_keys(id),
    )
    .await?;
    Ok(changed > 0)
}

// The route keys a server owns: its download route and its posting route.
pub(crate) fn server_route_keys(id: u32) -> [SqlArg; 2] {
    [
        SqlArg::Text(crate::proxies::Consumer::Server(id).key()),
        SqlArg::Text(crate::proxies::Consumer::Post(id).key()),
    ]
}

// Apply a save's change to server `id`'s posting route, in the save's
// transaction.
async fn write_posting_route(
    tx: &mut SqlTx<'_>,
    id: u32,
    change: &PostingRouteChange,
) -> Result<(), StateError> {
    let consumer = crate::proxies::Consumer::Post(id);
    match change {
        PostingRouteChange::Keep => Ok(()),
        PostingRouteChange::Clear => {
            tx.execute(
                "DELETE FROM proxy_routes WHERE consumer = {}",
                &[SqlArg::Text(consumer.key())],
            )
            .await?;
            Ok(())
        }
        PostingRouteChange::Save(policy) => {
            crate::proxies::persistence::write_routing(tx, consumer, Some(policy)).await
        }
    }
}

// The code a refused news server answers with. Stable, and part of the API.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerRefusalCode {
    Limit,
}

impl ServerRefusalCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Limit => "SERVER_LIMIT",
        }
    }
}

// Weaver takes at most `MAX_PROVIDERS` news servers, counted active or not:
// enabling one is an edit, never an insert, so the cap holds there too.
async fn refuse_past_server_limit(
    tx: &mut weaver_server_db::persistence::sql_runtime::SqlTx<'_>,
) -> Result<(), StateError> {
    let count = match tx
        .fetch_optional("SELECT COUNT(*) AS count FROM servers", &[])
        .await?
    {
        Some(row) => row.i64("count")?,
        None => 0,
    };
    let max = weaver_nntp::MAX_PROVIDERS;
    if count >= max as i64 {
        let mut params = serde_json::Map::new();
        params.insert("max".to_string(), serde_json::Value::from(max));
        return Err(StateError::Refused(
            weaver_server_db::persistence::error::Refusal {
                code: ServerRefusalCode::Limit.as_str(),
                reason: None,
                message: format!("Weaver takes at most {max} servers"),
                params,
            },
        ));
    }
    Ok(())
}

pub(crate) fn server_args(
    record: ServerRecord,
    password: Option<String>,
) -> Result<Vec<SqlArg>, StateError> {
    let max_download_speed =
        i64::try_from(record.max_download_speed).map_err(|_| ServerStoreFault::SpeedRange)?;
    let quota_limit_bytes = i64::try_from(record.download_quota_limit_bytes)
        .map_err(|_| ServerStoreFault::QuotaRange)?;

    Ok(vec![
        SqlArg::I64(i64::from(record.id)),
        SqlArg::Text(record.host),
        SqlArg::I64(i64::from(record.port)),
        SqlArg::Bool(record.tls),
        SqlArg::OptText(record.username),
        SqlArg::OptText(password),
        SqlArg::I64(i64::from(record.connections)),
        SqlArg::Bool(record.active),
        SqlArg::Bool(record.supports_pipelining),
        SqlArg::OptI64(record.pipelining_depth.map(i64::from)),
        SqlArg::I64(i64::from(record.priority)),
        SqlArg::Bool(record.backfill),
        SqlArg::I64(i64::from(record.retention_days)),
        SqlArg::I64(max_download_speed),
        SqlArg::Bool(record.download_quota_enabled),
        SqlArg::I64(quota_limit_bytes),
        SqlArg::Text(record.download_quota_period.as_str().to_string()),
        SqlArg::I64(i64::from(record.download_quota_reset_time_minutes_local)),
        SqlArg::Text(
            crate::servers::record::quota_weekday_str(record.download_quota_weekly_reset_weekday)
                .to_string(),
        ),
        SqlArg::I64(i64::from(record.download_quota_monthly_reset_day)),
        SqlArg::OptText(record.tls_ca_cert),
        SqlArg::OptBytes(record.tls_name_mismatch_certificate_der),
        SqlArg::Bool(record.posting_allowed),
    ])
}
