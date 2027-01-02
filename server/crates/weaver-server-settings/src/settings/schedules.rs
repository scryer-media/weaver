// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use weaver_server_db::persistence::WriteLabel;

use std::borrow::Borrow;

use weaver_server_base::security::StoredSwitch;
use weaver_server_db::persistence::connection::Database;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlConn, SqlRuntime, SqlTx};
use weaver_server_db::persistence::{ScheduleStoreFault, StateError};
use weaver_server_net::bandwidth::limits::BandwidthSplit;
use weaver_server_net::bandwidth::model::{
    QuotaTarget, ScheduleAction, ScheduleEntry, SpeedLimitFault, SpeedTarget,
};

// The row every schedule read and write takes first, so saves and the
// tidying a load does never interleave. The value is only a lock sentinel.
const LOCK_KEY: &str = "schedule_write_lock";

pub trait SettingsSchedulesQueries {
    fn list_schedules(&self) -> Result<Vec<ScheduleEntry>, StateError>;
    fn save_schedules(&self, entries: &[ScheduleEntry]) -> Result<(), StateError>;
}

impl<T: Borrow<Database>> SettingsSchedulesQueries for T {
    // The saved schedule rules. A rule that names an egress or provider that
    // is gone loses that part, and is saved that way, with a log line.
    fn list_schedules(&self) -> Result<Vec<ScheduleEntry>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ListSchedules, |tx| {
                Box::pin(async move {
                    lock(&mut tx.conn()).await?;
                    let mut entries = read_schedules(&mut tx.conn()).await?;
                    let holders = Holders::load(tx).await?;
                    if holders.prune(&mut entries) {
                        write_schedules(&mut tx.conn(), &entries).await?;
                    }
                    Ok(entries)
                })
            })
            .await
        })
    }

    fn save_schedules(&self, entries: &[ScheduleEntry]) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        let entries = entries.to_vec();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::SaveScheduleTracks, |tx| {
                let entries = entries.clone();
                Box::pin(async move {
                    lock(&mut tx.conn()).await?;
                    let holders = Holders::load(tx).await?;
                    for entry in &entries {
                        holders.check(&entry.action)?;
                    }
                    write_schedules(&mut tx.conn(), &entries).await
                })
            })
            .await
        })
    }
}

pub trait SettingsSchedulesInternalQueries {
    fn remove_server_schedules(
        conn: &mut SqlConn<'_>,
        server_id: u32,
    ) -> impl std::future::Future<Output = Result<(), StateError>> + Send;
    fn remove_egress_schedules(
        tx: &mut SqlTx<'_>,
        egress_id: u32,
    ) -> impl std::future::Future<Output = Result<(), StateError>> + Send;
}

impl<T: Borrow<Database>> SettingsSchedulesInternalQueries for T {
    // Drop every rule and every speed limit for a server being deleted.
    async fn remove_server_schedules(
        conn: &mut SqlConn<'_>,
        server_id: u32,
    ) -> Result<(), StateError> {
        lock(conn).await?;
        let mut entries = read_schedules(conn).await?;
        entries.retain(|entry| !matches!(entry.action, ScheduleAction::SetServerActive { server_id: id, .. } if id == server_id));
        for entry in &mut entries {
            if let ScheduleAction::SpeedLimit { limits } = &mut entry.action {
                limits.retain(|limit| limit.target != SpeedTarget::Server(server_id));
            }
        }
        write_schedules(conn, &entries).await
    }

    // Drop every quota rule and every speed limit for an egress being
    // deleted, so an egress later given the same id inherits none of them.
    async fn remove_egress_schedules(tx: &mut SqlTx<'_>, egress_id: u32) -> Result<(), StateError> {
        let conn = &mut tx.conn();
        lock(conn).await?;
        let mut entries = read_schedules(conn).await?;
        entries.retain(|entry| {
            !matches!(
                entry.action,
                ScheduleAction::SetQuotaMetering {
                    target: QuotaTarget::Egress(id),
                    ..
                } if id == egress_id
            )
        });
        for entry in &mut entries {
            if let ScheduleAction::SpeedLimit { limits } = &mut entry.action {
                limits.retain(|limit| limit.target != SpeedTarget::Egress(egress_id));
            }
        }
        write_schedules(conn, &entries).await
    }
}

// Each rule as saved. One that cannot be read is left out with a warning
// rather than keeping every other rule from loading.
async fn read_schedules(conn: &mut SqlConn<'_>) -> Result<Vec<ScheduleEntry>, StateError> {
    let json = conn
        .fetch_all(
            "SELECT value FROM settings WHERE key = {}",
            &[SqlArg::Text("schedules".into())],
        )
        .await?
        .first()
        .map(|row| row.text("value"))
        .transpose()?
        .unwrap_or_else(|| "[]".into());
    decode(&json)
}

pub fn decode(json: &str) -> Result<Vec<ScheduleEntry>, StateError> {
    let rows: Vec<weaver_json::Value> =
        weaver_json::from_str(json).map_err(ScheduleStoreFault::Unreadable)?;
    Ok(rows
        .into_iter()
        .filter_map(|row| {
            weaver_json::from_value::<ScheduleEntry>(row.clone())
                .inspect_err(|error| {
                    let label = row
                        .get("label")
                        .and_then(weaver_json::Value::as_str)
                        .filter(|label| !label.is_empty())
                        .or_else(|| row.get("id").and_then(weaver_json::Value::as_str))
                        .unwrap_or_default();
                    tracing::warn!(rule = %label, %error, "a schedule rule could not be read and was left out");
                })
                .ok()
        })
        .collect())
}

// The egresses and providers that exist, which a rule may name.
struct Holders {
    egresses: BTreeSet<u32>,
    servers: BTreeSet<u32>,
}

impl Holders {
    async fn load(tx: &mut SqlTx<'_>) -> Result<Self, StateError> {
        let ids = |rows: Vec<weaver_server_db::persistence::sql_runtime::SqlRow>| {
            rows.into_iter()
                .map(|row| {
                    let id = row.i64("id")?;
                    u32::try_from(id).map_err(|_| StateError::from(ScheduleStoreFault::IdRange(id)))
                })
                .collect::<Result<BTreeSet<_>, _>>()
        };
        let egresses = ids(tx
            .fetch_all("SELECT id FROM egress_interfaces", &[])
            .await?)?;
        let servers = ids(tx.fetch_all("SELECT id FROM servers", &[]).await?)?;
        Ok(Self { egresses, servers })
    }

    fn has(&self, target: SpeedTarget) -> bool {
        match target {
            SpeedTarget::Global => true,
            SpeedTarget::Egress(id) => self.egresses.contains(&id),
            SpeedTarget::Server(id) => self.servers.contains(&id),
        }
    }

    // Refuse a rule that names something that is not there.
    fn check(&self, action: &ScheduleAction) -> Result<(), StateError> {
        match action {
            ScheduleAction::SetServerActive { server_id, .. }
                if !self.servers.contains(server_id) =>
            {
                Err(ScheduleStoreFault::NoServer(*server_id).into())
            }
            ScheduleAction::SetQuotaMetering {
                target: QuotaTarget::Egress(id),
                ..
            } if !self.egresses.contains(id) => Err(ScheduleStoreFault::NoEgress(*id).into()),
            ScheduleAction::SpeedLimit { limits } => {
                if let Some(fault) = limits.iter().find_map(|limit| limit.fault()) {
                    return Err(match fault {
                        SpeedLimitFault::UploadNotGlobal => {
                            ScheduleStoreFault::UploadLimitNotGlobal
                        }
                        SpeedLimitFault::ServerZero => ScheduleStoreFault::ServerLimitZero,
                    }
                    .into());
                }
                match limits.iter().find(|limit| !self.has(limit.target)) {
                    Some(limit) => match limit.target {
                        SpeedTarget::Egress(id) => Err(ScheduleStoreFault::NoEgress(id).into()),
                        SpeedTarget::Server(id) => Err(ScheduleStoreFault::NoServer(id).into()),
                        SpeedTarget::Global => Ok(()),
                    },
                    None => Ok(()),
                }
            }
            ScheduleAction::BandwidthSplit {
                usenet_pct: Some(usenet_pct),
            } => BandwidthSplit::new(*usenet_pct).map(|_| ()).map_err(|_| {
                ScheduleStoreFault::SplitRange {
                    min: BandwidthSplit::MIN_PCT,
                    max: BandwidthSplit::MAX_PCT,
                }
                .into()
            }),
            ScheduleAction::BandwidthSplit { usenet_pct: None }
            | ScheduleAction::Pause
            | ScheduleAction::Resume
            | ScheduleAction::PauseAll
            | ScheduleAction::PauseClass { .. }
            | ScheduleAction::ResumeClass { .. }
            | ScheduleAction::PausePostProcessing
            | ScheduleAction::ResumePostProcessing
            | ScheduleAction::PauseWatchFolderScanning
            | ScheduleAction::ResumeWatchFolderScanning
            | ScheduleAction::PauseRss
            | ScheduleAction::ResumeRss
            | ScheduleAction::HardwareProfile { .. }
            | ScheduleAction::PruneHistory { .. }
            | ScheduleAction::SetServerActive { .. }
            | ScheduleAction::SetQuotaMetering { .. } => Ok(()),
        }
    }

    // Take out what names a deleted egress or provider. Returns whether
    // anything changed.
    fn prune(&self, entries: &mut Vec<ScheduleEntry>) -> bool {
        let before = entries.clone();
        entries.retain(|entry| {
            let gone = match entry.action {
                ScheduleAction::SetQuotaMetering {
                    target: QuotaTarget::Egress(id),
                    ..
                } => (!self.egresses.contains(&id)).then_some(("egress", id)),
                ScheduleAction::SetServerActive { server_id, .. } => {
                    (!self.servers.contains(&server_id)).then_some(("server", server_id))
                }
                ScheduleAction::SetQuotaMetering { target: QuotaTarget::AllEgresses, .. } | ScheduleAction::Pause | ScheduleAction::Resume | ScheduleAction::PauseAll | ScheduleAction::PauseClass { .. } | ScheduleAction::ResumeClass { .. } | ScheduleAction::PausePostProcessing | ScheduleAction::ResumePostProcessing | ScheduleAction::PauseWatchFolderScanning | ScheduleAction::ResumeWatchFolderScanning | ScheduleAction::PauseRss | ScheduleAction::ResumeRss | ScheduleAction::SpeedLimit { .. } | ScheduleAction::HardwareProfile { .. } | ScheduleAction::BandwidthSplit { .. } | ScheduleAction::PruneHistory { .. } => None,
            };
            if let Some((what, id)) = gone {
                tracing::warn!(rule = %rule_name(entry), "{what} {id} is gone, so its schedule rule was removed");
            }
            gone.is_none()
        });
        for entry in entries.iter_mut() {
            let name = rule_name(entry).to_string();
            if let ScheduleAction::SpeedLimit { limits } = &mut entry.action {
                limits.retain(|limit| {
                    let keep = self.has(limit.target);
                    if !keep {
                        tracing::warn!(rule = %name, target = ?limit.target, "an egress or provider a speed rule named is gone, so the rule no longer sets its limit");
                    }
                    keep
                });
            }
        }
        *entries != before
    }
}

fn rule_name(entry: &ScheduleEntry) -> &str {
    if entry.label.is_empty() {
        &entry.id
    } else {
        &entry.label
    }
}

// Serialize schedule reads and saves on both SQL backends, including the
// first save on an empty installation.
async fn lock(conn: &mut SqlConn<'_>) -> Result<(), StateError> {
    conn.execute(
        "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO NOTHING",
        &[SqlArg::Text(LOCK_KEY.into()), SqlArg::Text("1".into())],
    )
    .await?;
    let sql = match conn {
        SqlConn::Postgres(_) => "SELECT value FROM settings WHERE key = {} FOR UPDATE",
        SqlConn::Sqlite(_) => "SELECT value FROM settings WHERE key = {}",
    };
    if conn
        .fetch_all(sql, &[SqlArg::Text(LOCK_KEY.into())])
        .await?
        .is_empty()
    {
        return Err(ScheduleStoreFault::NoLockRow.into());
    }
    Ok(())
}

async fn write_schedules(
    conn: &mut SqlConn<'_>,
    entries: &[ScheduleEntry],
) -> Result<(), StateError> {
    if entries
        .iter()
        .any(|entry| entry.enabled && matches!(entry.action, ScheduleAction::PauseAll))
    {
        conn.execute(
            "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO NOTHING",
            &[
                SqlArg::Text("schedule_pause_all_used".into()),
                SqlArg::Text(StoredSwitch::stored(true).into()),
            ],
        )
        .await?;
    }
    let json = weaver_json::to_string(entries).map_err(ScheduleStoreFault::Unwritable)?;
    conn.execute(
        "INSERT INTO settings (key, value) VALUES ({}, {}) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        &[SqlArg::Text("schedules".into()), SqlArg::Text(json)],
    )
    .await?;
    Ok(())
}
