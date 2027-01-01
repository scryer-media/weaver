// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{HashMap, HashSet};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_settings::settings::schedules::SettingsSchedulesInternalQueries;

use super::{
    Bandwidth, Consumer, EgressBinding, EgressInterface, EgressQuota, LegPath, NetworkRefusal,
    ProxyPool, ProxyProfile, ProxyRemoval, Route, RoutingPolicy, Rung,
};
use crate::servers::ServerDownloadQuotaPeriod;
use weaver_server_db::persistence::connection::Database as SqlDatabase;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlConn, SqlRow, SqlRuntime, SqlTx, max_rows_for_tx,
};
use weaver_server_db::persistence::{RoutingStoreFault, StateError};
use weaver_server_net::bandwidth::limits::BandwidthSplit;
use weaver_server_net::proxies::network::EgressBindingKind;

// A storage fault: a row that cannot be read back, or an id that cannot be
// allocated. Input the operator can correct is a `NetworkRefusal` instead.
fn error(fault: impl Into<RoutingStoreFault>) -> StateError {
    fault.into().into()
}

// The columns `egress_row` reads, named rather than `*`: a pooled connection
// can prepare against the schema it saw before a migration, and SQLite then
// re-prepares a `*` with more columns than the statement was described with.
macro_rules! select_egresses {
    ($($tail:literal)?) => {
        concat!(
            "SELECT id, name, binding_kind, binding_value, enabled, download_bps, upload_bps, \
             quota_download_bytes, quota_download_enabled, quota_upload_soft_bytes, \
             quota_upload_trickle_bps, \
             quota_upload_hard_bytes, quota_period, quota_reset_time_minutes_local, \
             quota_weekly_reset_weekday, quota_monthly_reset_day FROM egress_interfaces"
            $(, " ", $tail)?
        )
    };
}

fn egress_row(row: SqlRow) -> Result<EgressInterface, StateError> {
    let value = row.opt_text("binding_value")?;
    let kind = EgressBindingKind::parse(&row.text("binding_kind")?)
        .ok_or_else(|| error(RoutingStoreFault::UnknownBinding))?;
    let binding = match kind {
        EgressBindingKind::System => EgressBinding::System,
        EgressBindingKind::Interface => EgressBinding::Interface {
            name: value.ok_or_else(|| error(RoutingStoreFault::InterfaceMissing))?,
        },
        EgressBindingKind::SourceAddress => EgressBinding::SourceAddress {
            address: value
                .ok_or_else(|| error(RoutingStoreFault::SourceAddressMissing))?
                .parse()
                .map_err(error)?,
        },
    };
    let egress = EgressInterface {
        id: u32::try_from(row.i64("id")?).map_err(error)?,
        name: row.text("name")?,
        binding,
        enabled: row.bool("enabled")?,
        download_bps: opt_u64(&row, "download_bps")?,
        upload_bps: opt_u64(&row, "upload_bps")?,
        quota: quota_row(&row)?,
    };
    egress
        .validate()
        .map_err(|refusal| error(RoutingStoreFault::EgressInvalid(refusal.into())))?;
    Ok(egress)
}

fn opt_u64(row: &SqlRow, column: &str) -> Result<Option<u64>, StateError> {
    row.opt_i64(column)?
        .map(|value| u64::try_from(value).map_err(error))
        .transpose()
}

// A stored limit, or no limit.
fn opt_arg(value: Option<u64>) -> SqlArg {
    SqlArg::OptI64(value.map(|value| value as i64))
}

fn quota_row(row: &SqlRow) -> Result<EgressQuota, StateError> {
    let period = row.text("quota_period")?;
    let weekday = row.text("quota_weekly_reset_weekday")?;
    // A download limit turned off stays stored, and is no limit.
    let download_on = row.bool("quota_download_enabled")?;
    Ok(EgressQuota {
        download_bytes: opt_u64(row, "quota_download_bytes")?.filter(|_| download_on),
        upload_soft_bytes: opt_u64(row, "quota_upload_soft_bytes")?,
        upload_trickle_bps: u64::try_from(row.i64("quota_upload_trickle_bps")?).map_err(error)?,
        upload_hard_bytes: opt_u64(row, "quota_upload_hard_bytes")?,
        period: ServerDownloadQuotaPeriod::parse(&period)
            .ok_or_else(|| error(RoutingStoreFault::UnknownQuotaPeriod(period.clone())))?,
        reset_time_minutes_local: u16::try_from(row.i64("quota_reset_time_minutes_local")?)
            .map_err(error)?,
        weekly_reset_weekday: weaver_server_net::bandwidth::Weekday::parse(&weekday)
            .ok_or_else(|| error(RoutingStoreFault::UnknownQuotaWeekday(weekday.clone())))?,
        monthly_reset_day: u8::try_from(row.i64("quota_monthly_reset_day")?).map_err(error)?,
    })
}

pub(super) fn pool_row(row: SqlRow) -> Result<ProxyPool, StateError> {
    Ok(ProxyPool {
        id: u32::try_from(row.i64("id")?).map_err(error)?,
        name: row.text("name")?,
        kind: weaver_json::from_str(&row.text("kind")?).map_err(error)?,
        member_ids: weaver_json::from_str(&row.text("member_ids")?).map_err(error)?,
        enabled: row.bool("enabled")?,
    })
}

pub fn stored_route(json: &str) -> Result<Route, StateError> {
    let value: weaver_json::Value = weaver_json::from_str(json).map_err(error)?;
    if value
        .get("legs")
        .is_some_and(|legs| !matches!(legs, weaver_json::Value::Array(legs) if legs.is_empty()))
    {
        weaver_json::from_value(value).map_err(error)
    } else {
        let legacy: RoutingPolicy = weaver_json::from_value(value).map_err(error)?;
        Ok(Route::from_legacy(&legacy))
    }
}

pub(super) async fn profiles(tx: &mut SqlTx<'_>) -> Result<HashMap<u32, ProxyProfile>, StateError> {
    tx.fetch_all("SELECT id, config, dns_profile_id FROM proxy_profiles", &[])
        .await?
        .into_iter()
        .map(|row| {
            let profile = super::dns_persistence::stored_proxy(&row)?;
            Ok((profile.id, profile))
        })
        .collect()
}

async fn routes(tx: &mut SqlTx<'_>) -> Result<Vec<Route>, StateError> {
    tx.fetch_all("SELECT policy FROM proxy_routes", &[])
        .await?
        .into_iter()
        .map(|row| stored_route(&row.text("policy")?))
        .collect()
}

// Every stored route with the consumer that holds it, in one read, so a
// refusal to delete something a route uses names that route's owner.
pub(super) async fn routes_by_holder(
    tx: &mut SqlTx<'_>,
) -> Result<Vec<(Consumer, Route)>, StateError> {
    tx.fetch_all(
        "SELECT consumer, policy FROM proxy_routes ORDER BY consumer",
        &[],
    )
    .await?
    .into_iter()
    .map(|row| {
        let key = row.text("consumer")?;
        let holder = Consumer::from_key(&key)
            .ok_or_else(|| error(RoutingStoreFault::UnknownConsumer(key.clone())))?;
        Ok((holder, stored_route(&row.text("policy")?)?))
    })
    .collect()
}

// Moves every pool and route off proxy `id` as `removal` says, before its row
// is deleted, and returns the holders of the routes that moved. The caller
// holds the network lock, and checks the stored network once the row is gone.
pub(super) async fn release_proxy(
    tx: &mut SqlTx<'_>,
    id: u32,
    removal: ProxyRemoval,
) -> Result<HashSet<Consumer>, StateError> {
    let mut pools = tx
        .fetch_all("SELECT * FROM proxy_pools ORDER BY id", &[])
        .await?
        .into_iter()
        .map(pool_row)
        .collect::<Result<Vec<_>, _>>()?;
    let mut routes = routes_by_holder(tx).await?;
    let in_pools: Vec<u32> = pools
        .iter()
        .filter(|pool| pool.member_ids.contains(&id))
        .map(|pool| pool.id)
        .collect();
    let changed: HashSet<u32> = in_pools.iter().copied().collect();
    // Those that reach it through a pool as well: the removal rewrites them,
    // since a route's row lists its pools' members.
    routes.retain(|(_, route)| route.names_any(id, &changed));
    let in_routes: Vec<Consumer> = routes.iter().map(|(holder, _)| *holder).collect();
    let with = match removal {
        _ if in_pools.is_empty() && in_routes.is_empty() => return Ok(HashSet::new()),
        ProxyRemoval::Refused if in_pools.is_empty() => {
            return Err(NetworkRefusal::ProxyInUse { routes: in_routes }.into());
        }
        ProxyRemoval::Refused => {
            return Err(NetworkRefusal::ProxyInPool {
                pools: in_pools,
                routes: in_routes,
            }
            .into());
        }
        ProxyRemoval::Replaced(with) => Some(with),
        ProxyRemoval::TakenOut => None,
    };
    let mut profiles = profiles(tx).await?;
    profiles.remove(&id);
    if with.is_some_and(|with| !profiles.contains_key(&with)) {
        return Err(NetworkRefusal::ProxyNotFound.into());
    }

    // The pools left with no proxy. They stay, as one emptied by hand does,
    // and no route names them any more.
    let mut emptied = HashSet::new();
    let mut pool_rows = Vec::with_capacity(changed.len());
    for pool in pools.iter_mut().filter(|pool| changed.contains(&pool.id)) {
        pool.swap_proxy(id, with);
        pool.validate(&profiles)?;
        if pool.member_ids.is_empty() {
            emptied.insert(pool.id);
        }
        pool_rows.push((
            SqlArg::I64(i64::from(pool.id)),
            weaver_json::to_string(&pool.member_ids).map_err(error)?,
        ));
    }
    let mut bare = Vec::new();
    for (holder, route) in &mut routes {
        let kept = match with {
            Some(with) => {
                route.replace_proxy(id, with);
                true
            }
            None => route.take_out_proxy(id, &emptied),
        };
        if !kept {
            bare.push(*holder);
        }
    }
    if !bare.is_empty() {
        return Err(NetworkRefusal::ProxyLastOnRoute { routes: bare }.into());
    }

    let pools: HashMap<u32, ProxyPool> = pools.into_iter().map(|pool| (pool.id, pool)).collect();
    let moved = routes.iter().map(|(holder, _)| *holder).collect();
    let route_rows = routes
        .into_iter()
        .map(|(holder, route)| {
            let policy = RoutingPolicy::from_route(route, &pools);
            Ok((
                SqlArg::Text(holder.key()),
                weaver_json::to_string(&policy).map_err(error)?,
            ))
        })
        .collect::<Result<Vec<_>, StateError>>()?;
    let now = jiff::Timestamp::now().as_second();
    rewrite(tx, Rewritten::PoolMembers { now }, pool_rows).await?;
    rewrite(tx, Rewritten::RoutePolicies, route_rows).await?;
    Ok(moved)
}

// What `rewrite` writes again.
#[derive(Clone, Copy)]
enum Rewritten {
    // The members of pools, changed at `now`.
    PoolMembers { now: i64 },
    RoutePolicies,
}

// Sets what `what` names of each stored row, by its key, to the text beside
// it: one statement for every row the bind limit lets into it.
async fn rewrite(
    tx: &mut SqlTx<'_>,
    what: Rewritten,
    rows: Vec<(SqlArg, String)>,
) -> Result<(), StateError> {
    let (table, key, column, also) = match what {
        Rewritten::PoolMembers { now } => (
            "proxy_pools",
            "id",
            "member_ids",
            format!(", updated_at = {now}"),
        ),
        Rewritten::RoutePolicies => ("proxy_routes", "consumer", "policy", String::new()),
    };
    for rows in rows.chunks(max_rows_for_tx(tx, 3)) {
        let arms = vec!["WHEN {} THEN {}"; rows.len()].join(" ");
        let marks = vec!["{}"; rows.len()].join(", ");
        let args: Vec<SqlArg> = rows
            .iter()
            .flat_map(|(key, text)| [key.clone(), SqlArg::Text(text.clone())])
            .chain(rows.iter().map(|(key, _)| key.clone()))
            .collect();
        tx.execute(
            &format!(
                "UPDATE {table} SET {column} = CASE {key} {arms} END{also} WHERE {key} IN ({marks})"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// The next free egress id. An id a route still names stays reserved even
// when its row is gone, as after restoring an older backup: a route must
// never rebind to an egress created later under a reused id.
async fn next_egress_id(tx: &mut SqlTx<'_>) -> Result<u32, StateError> {
    let row = tx
        .fetch_optional(
            "SELECT COALESCE(MAX(id), 0) AS max_id FROM egress_interfaces",
            &[],
        )
        .await?
        .ok_or_else(|| error(RoutingStoreFault::NoEgressId))?;
    let stored = u32::try_from(row.i64("max_id")?).map_err(error)?;
    let referenced = routes(tx)
        .await?
        .iter()
        .flat_map(|route| route.legs.iter().map(|leg| leg.egress_id))
        .max()
        .unwrap_or(0);
    stored
        .max(referenced)
        .checked_add(1)
        .ok_or_else(|| error(RoutingStoreFault::EgressIdsExhausted))
}

// Serialize networking resource edits on a row that cannot be removed.
pub async fn lock_network(tx: &mut SqlTx<'_>) -> Result<(), StateError> {
    tx.execute("UPDATE egress_interfaces SET id = id WHERE id = 0", &[])
        .await?;
    Ok(())
}

pub(super) async fn validate_policy(
    tx: &mut SqlTx<'_>,
    consumer: super::Consumer,
    policy: &RoutingPolicy,
) -> Result<RoutingPolicy, StateError> {
    policy.validate()?;
    if policy.legs.is_empty() {
        if let Some(row) = tx
            .fetch_optional(
                "SELECT policy FROM proxy_routes WHERE consumer = {}",
                &[SqlArg::Text(consumer.key())],
            )
            .await?
            && stored_route(&row.text("policy")?)?
                .legacy_policy()
                .is_none()
        {
            return Err(NetworkRefusal::RouteHasAdvancedLegs.into());
        }
        let profiles = profiles(tx).await?;
        if policy.proxy_ids.iter().any(|id| !profiles.contains_key(id)) {
            return Err(NetworkRefusal::RoutingProxyMissing.into());
        }
        consumer.validate_route(&policy.route())?;
        return Ok(policy.clone());
    }
    let egresses = tx
        .fetch_all(select_egresses!(), &[])
        .await?
        .into_iter()
        .map(egress_row)
        .map(|r| r.map(|e| (e.id, e)))
        .collect::<Result<HashMap<_, _>, _>>()?;
    let pools = tx
        .fetch_all("SELECT * FROM proxy_pools", &[])
        .await?
        .into_iter()
        .map(pool_row)
        .map(|r| r.map(|p| (p.id, p)))
        .collect::<Result<HashMap<_, _>, _>>()?;
    let profiles = profiles(tx).await?;
    let route = policy.route();
    consumer.validate_route(&route)?;
    route.validate_references(&egresses, &profiles, &pools)?;
    Ok(RoutingPolicy {
        dns_profile_id: policy.dns_profile_id,
        ..RoutingPolicy::from_route(route, &pools)
    })
}

pub(super) async fn validate_stored_network(
    tx: &mut SqlTx<'_>,
    touched: super::dns_persistence::Touched<'_>,
) -> Result<(), StateError> {
    let profiles = profiles(tx).await?;
    let pools = tx
        .fetch_all("SELECT * FROM proxy_pools", &[])
        .await?
        .into_iter()
        .map(pool_row)
        .map(|r| r.map(|pool| (pool.id, pool)))
        .collect::<Result<HashMap<_, _>, _>>()?;
    let routes = checked_routes(&mut tx.conn(), &profiles, &pools).await?;
    super::validate_instance_budget(&routes, &profiles, &pools, super::max_wireguard_instances())?;
    super::dns_persistence::validate_route_dns(&mut tx.conn(), &profiles, &pools, touched).await?;
    // checked_routes proved that all enabled built-in proxies agree. Keep
    // the operator's explicit bootstrap selection in the same transaction.
    if let super::dns_persistence::Touched::Proxies(ids) = touched
        && let Some(proxy) = ids
            .iter()
            .filter_map(|id| profiles.get(id))
            .find(|p| p.enabled && p.i2p_mode == super::I2pMode::BuiltIn)
    {
        let id = i64::from(proxy.dns_profile_id);
        tx.execute(
            "UPDATE i2p_router_settings SET dns_profile_id = {}
             WHERE id = 1 AND dns_profile_id IS NOT NULL AND dns_profile_id <> {}",
            &[SqlArg::I64(id), SqlArg::I64(id)],
        )
        .await?;
    }
    Ok(())
}

// Every stored route, each checked as its save checks it, and the WireGuard
// paths they take together. A restore checks its routes here too. The
// WireGuard instance budget is left to the caller: it follows this host's
// memory, not the network's settings.
pub(super) async fn checked_routes(
    conn: &mut SqlConn<'_>,
    profiles: &HashMap<u32, ProxyProfile>,
    pools: &HashMap<u32, ProxyPool>,
) -> Result<Vec<Route>, StateError> {
    let mut egresses = conn
        .fetch_all(select_egresses!(), &[])
        .await?
        .into_iter()
        .map(egress_row)
        .map(|r| {
            r.map(|mut egress| {
                // Existing routes may intentionally remain attached to a disabled link.
                egress.enabled = true;
                (egress.id, egress)
            })
        })
        .collect::<Result<HashMap<_, _>, _>>()?;
    let mut routes = Vec::new();
    for row in conn
        .fetch_all("SELECT consumer, policy FROM proxy_routes", &[])
        .await?
    {
        let route = stored_route(&row.text("policy")?)?;
        // A pool or proxy edit may bring an I2P proxy into a route that is no
        // torrent route, or beside a clearnet exit.
        let key = row.text("consumer")?;
        if let Some(holder) = Consumer::from_key(&key) {
            holder.validate_route_proxies(&route, profiles, pools)?;
        }
        // Missing restored egresses remain disabled in the runtime. Validate the other
        // references against placeholders without changing their persisted identity.
        for leg in &route.legs {
            egresses
                .entry(leg.egress_id)
                .or_insert_with(|| EgressInterface {
                    id: leg.egress_id,
                    name: "Missing restored egress".into(),
                    binding: EgressBinding::Interface {
                        name: "missing-restored-egress".into(),
                    },
                    enabled: true,
                    download_bps: None,
                    upload_bps: None,
                    quota: EgressQuota::default(),
                });
        }
        if route.legacy_policy().is_none() {
            route.validate_references(&egresses, profiles, pools)?;
        }
        routes.push(route);
    }
    super::validate_wireguard_paths(&routes, profiles, pools)?;
    super::validate_builtin_paths(&routes, profiles, pools)?;
    Ok(routes)
}

pub(crate) async fn write_bandwidth(
    tx: &mut SqlTx<'_>,
    bandwidth: Bandwidth,
) -> Result<(), StateError> {
    tx.execute(
        "INSERT INTO network_bandwidth (id, download_bps, upload_bps, usenet_split_pct)
                 VALUES (1, {}, {}, {})
                 ON CONFLICT(id) DO UPDATE SET download_bps = excluded.download_bps,
                     upload_bps = excluded.upload_bps,
                     usenet_split_pct = excluded.usenet_split_pct",
        &[
            opt_arg(bandwidth.download_bps),
            opt_arg(bandwidth.upload_bps),
            opt_arg(bandwidth.split.map(|split| u64::from(split.usenet_pct))),
        ],
    )
    .await?;
    Ok(())
}

pub trait ProxiesNetworkPersistenceQueries {
    fn network_bandwidth(&self) -> Result<Bandwidth, StateError>;
    fn set_network_bandwidth(&self, bandwidth: &Bandwidth) -> Result<(), StateError>;
    fn list_egress_interfaces(&self) -> Result<Vec<EgressInterface>, StateError>;
    fn create_egress_interface(
        &self,
        egress: &EgressInterface,
    ) -> Result<EgressInterface, StateError>;
    fn update_egress_interface(
        &self,
        egress: &EgressInterface,
    ) -> Result<EgressInterface, StateError>;
    fn delete_egress_interface(&self, id: u32) -> Result<(), StateError>;
    fn list_proxy_pools(&self) -> Result<Vec<ProxyPool>, StateError>;
    fn create_proxy_pool(&self, pool: &ProxyPool) -> Result<ProxyPool, StateError>;
    fn update_proxy_pool(&self, pool: &ProxyPool) -> Result<ProxyPool, StateError>;
    fn delete_proxy_pool(&self, id: u32) -> Result<(), StateError>;
}

impl ProxiesNetworkPersistenceQueries for SqlDatabase {
    // The global limits in each direction. A database without the row has
    // none.
    fn network_bandwidth(&self) -> Result<Bandwidth, StateError> {
        let store = self.datastore();
        self.run_sql_blocking_read(async move {
            let Some(row) = SqlRuntime::fetch_optional(
                store.read_exec(),
                "SELECT download_bps, upload_bps, usenet_split_pct FROM network_bandwidth WHERE id = 1",
                &[],
            )
            .await?
            else {
                return Ok(Bandwidth::default());
            };
            Ok(Bandwidth {
                download_bps: opt_u64(&row, "download_bps")?,
                upload_bps: opt_u64(&row, "upload_bps")?,
                split: opt_u64(&row, "usenet_split_pct")?.map(|pct| BandwidthSplit {
                    usenet_pct: u8::try_from(pct).unwrap_or(u8::MAX),
                }),
            })
        })
    }

    fn set_network_bandwidth(&self, bandwidth: &Bandwidth) -> Result<(), StateError> {
        bandwidth.validate()?;
        let bandwidth = *bandwidth;
        let store = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::SetNetworkBandwidth, |tx| {
                Box::pin(write_bandwidth(tx, bandwidth))
            })
            .await
        })
    }

    fn list_egress_interfaces(&self) -> Result<Vec<EgressInterface>, StateError> {
        let store = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(store.read_exec(), select_egresses!("ORDER BY id"), &[])
                .await?
                .into_iter()
                .map(egress_row)
                .collect()
        })
    }

    fn create_egress_interface(
        &self,
        egress: &EgressInterface,
    ) -> Result<EgressInterface, StateError> {
        self.write_egress_interface(egress, true)
    }

    fn update_egress_interface(
        &self,
        egress: &EgressInterface,
    ) -> Result<EgressInterface, StateError> {
        self.write_egress_interface(egress, false)
    }

    fn delete_egress_interface(&self, id: u32) -> Result<(), StateError> {
        if id == 0 {
            return Err(NetworkRefusal::EgressSystemUndeletable.into());
        }
        let store = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::DeleteEgress, |tx| {
                Box::pin(async move {
                    lock_network(tx).await?;
                    if let Some((holder, _)) = routes_by_holder(tx)
                        .await?
                        .into_iter()
                        .find(|(_, route)| route.legs.iter().any(|leg| leg.egress_id == id))
                    {
                        return Err(NetworkRefusal::EgressInUse(holder).into());
                    }
                    tx.execute(
                        "DELETE FROM egress_interfaces WHERE id = {}",
                        &[SqlArg::I64(i64::from(id))],
                    )
                    .await?;
                    SqlDatabase::remove_egress_schedules(tx, id).await
                })
            })
            .await
        })
    }

    fn list_proxy_pools(&self) -> Result<Vec<ProxyPool>, StateError> {
        let store = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                store.read_exec(),
                "SELECT * FROM proxy_pools ORDER BY id",
                &[],
            )
            .await?
            .into_iter()
            .map(pool_row)
            .collect()
        })
    }

    fn create_proxy_pool(&self, pool: &ProxyPool) -> Result<ProxyPool, StateError> {
        self.write_proxy_pool(pool, true)
    }

    fn update_proxy_pool(&self, pool: &ProxyPool) -> Result<ProxyPool, StateError> {
        self.write_proxy_pool(pool, false)
    }

    fn delete_proxy_pool(&self, id: u32) -> Result<(), StateError> {
        let store = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::DeleteProxyPool, |tx| Box::pin(async move {
                lock_network(tx).await?;
                for (holder, route) in routes_by_holder(tx).await? {
                    for leg in route.legs {
                        if let LegPath::Ladder { rungs, .. } = leg.path
                            && rungs.iter().any(|rung| matches!(rung, Rung::Pool { id: referenced } if *referenced == id)) {
                            return Err(NetworkRefusal::PoolInUse(holder).into());
                        }
                    }
                }
                tx.execute("DELETE FROM proxy_pools WHERE id = {}", &[SqlArg::I64(i64::from(id))]).await?;
                Ok(())
            })).await
        })
    }
}

trait ProxiesNetworkPersistenceLocalQueries {
    fn write_egress_interface(
        &self,
        egress: &EgressInterface,
        create: bool,
    ) -> Result<EgressInterface, StateError>;
    fn write_proxy_pool(&self, pool: &ProxyPool, create: bool) -> Result<ProxyPool, StateError>;
}

impl ProxiesNetworkPersistenceLocalQueries for SqlDatabase {
    fn write_egress_interface(
        &self,
        egress: &EgressInterface,
        create: bool,
    ) -> Result<EgressInterface, StateError> {
        let egress = egress.clone();
        let store = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::SaveEgress, |tx| {
                let mut egress = egress.clone();
                Box::pin(async move {
                    lock_network(tx).await?;
                    if create {
                        egress.id = next_egress_id(tx).await?;
                    } else if tx.fetch_optional("SELECT id FROM egress_interfaces WHERE id = {}", &[SqlArg::I64(i64::from(egress.id))]).await?.is_none() {
                        return Err(NetworkRefusal::EgressGone.into());
                    }
                    egress.validate()?;
                    let (kind, value) = match &egress.binding {
                        EgressBinding::System => (EgressBindingKind::System, None),
                        EgressBinding::Interface { name } => (EgressBindingKind::Interface, Some(name.clone())),
                        EgressBinding::SourceAddress { address } => (EgressBindingKind::SourceAddress, Some(address.to_string())),
                    };
                    let now = jiff::Timestamp::now().as_second();
                    let quota = &egress.quota;
                    tx.execute("INSERT INTO egress_interfaces (id, name, binding_kind, binding_value, enabled, download_bps, upload_bps, quota_download_bytes, quota_download_enabled, quota_upload_soft_bytes, quota_upload_trickle_bps, quota_upload_hard_bytes, quota_period, quota_reset_time_minutes_local, quota_weekly_reset_weekday, quota_monthly_reset_day, created_at, updated_at) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}) ON CONFLICT(id) DO UPDATE SET name = excluded.name, binding_kind = excluded.binding_kind, binding_value = excluded.binding_value, enabled = excluded.enabled, download_bps = excluded.download_bps, upload_bps = excluded.upload_bps, quota_download_bytes = COALESCE(excluded.quota_download_bytes, egress_interfaces.quota_download_bytes), quota_download_enabled = excluded.quota_download_enabled, quota_upload_soft_bytes = excluded.quota_upload_soft_bytes, quota_upload_trickle_bps = excluded.quota_upload_trickle_bps, quota_upload_hard_bytes = excluded.quota_upload_hard_bytes, quota_period = excluded.quota_period, quota_reset_time_minutes_local = excluded.quota_reset_time_minutes_local, quota_weekly_reset_weekday = excluded.quota_weekly_reset_weekday, quota_monthly_reset_day = excluded.quota_monthly_reset_day, updated_at = excluded.updated_at", &[
                        SqlArg::I64(i64::from(egress.id)), SqlArg::Text(egress.name.clone()), SqlArg::Text(kind.as_str().into()), SqlArg::OptText(value),
                        SqlArg::Bool(egress.enabled), opt_arg(egress.download_bps), opt_arg(egress.upload_bps),
                        opt_arg(quota.download_bytes), SqlArg::Bool(quota.download_bytes.is_some()), opt_arg(quota.upload_soft_bytes), SqlArg::I64(quota.upload_trickle_bps as i64), opt_arg(quota.upload_hard_bytes),
                        SqlArg::Text(quota.period.as_str().into()),
                        SqlArg::I64(i64::from(quota.reset_time_minutes_local)), SqlArg::Text(quota.weekly_reset_weekday.as_str().into()),
                        SqlArg::I64(i64::from(quota.monthly_reset_day)),
                        SqlArg::I64(now), SqlArg::I64(now),
                    ]).await?;
                    Ok(egress)
                })
            }).await
        })
    }

    fn write_proxy_pool(&self, pool: &ProxyPool, create: bool) -> Result<ProxyPool, StateError> {
        let pool = pool.clone();
        let store = self.datastore();
        self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::SaveProxyPool, |tx| {
                let mut pool = pool.clone();
                Box::pin(async move {
                    lock_network(tx).await?;
                    if create {
                        let row = tx.fetch_optional("SELECT COALESCE(MAX(id), 0) + 1 AS next_id FROM proxy_pools", &[]).await?.ok_or_else(|| error(RoutingStoreFault::NoPoolId))?;
                        pool.id = u32::try_from(row.i64("next_id")?).map_err(error)?;
                    } else if tx.fetch_optional("SELECT id FROM proxy_pools WHERE id = {}", &[SqlArg::I64(i64::from(pool.id))]).await?.is_none() {
                        return Err(NetworkRefusal::PoolGone.into());
                    }
                    let profiles = profiles(tx).await?;
                    pool.validate(&profiles)?;
                    let mut pools: HashMap<_, _> = tx.fetch_all("SELECT * FROM proxy_pools", &[]).await?.into_iter().map(pool_row).collect::<Result<Vec<_>, _>>()?.into_iter().map(|pool| (pool.id, pool)).collect();
                    pools.insert(pool.id, pool.clone());
                    // Revalidate all consumers that use this pool before changing its members.
                    // Disabled egresses are runtime state, so only path references are checked here.
                    for (holder, route) in routes_by_holder(tx).await? {
                        for leg in route.legs {
                            let LegPath::Ladder { rungs, .. } = leg.path else { continue };
                            if !rungs.iter().any(|rung| matches!(rung, Rung::Pool { id } if *id == pool.id)) { continue; }
                            if pool.member_ids.is_empty() { return Err(NetworkRefusal::PoolInUseEmpty(holder).into()); }
                            let mut seen = std::collections::HashSet::new();
                            for rung in rungs {
                                let ids = match rung {
                                    Rung::Proxy { id } => vec![id], Rung::Chain { ids } => ids,
                                    Rung::Pool { id } => pools.get(&id).ok_or(NetworkRefusal::RoutePoolMissing)?.member_ids.clone(),
                                };
                                for id in ids {
                                    if !seen.insert(id) { return Err(NetworkRefusal::PoolEditRepeatsProxy.into()); }
                                }
                            }
                        }
                    }
                    let now = jiff::Timestamp::now().as_second();
                    tx.execute("INSERT INTO proxy_pools (id, name, kind, member_ids, enabled, created_at, updated_at) VALUES ({}, {}, {}, {}, {}, {}, {}) ON CONFLICT(id) DO UPDATE SET name = excluded.name, kind = excluded.kind, member_ids = excluded.member_ids, enabled = excluded.enabled, updated_at = excluded.updated_at", &[
                        SqlArg::I64(i64::from(pool.id)), SqlArg::Text(pool.name.clone()), SqlArg::Text(weaver_json::to_string(&pool.kind).map_err(error)?), SqlArg::Text(weaver_json::to_string(&pool.member_ids).map_err(error)?), SqlArg::Bool(pool.enabled), SqlArg::I64(now), SqlArg::I64(now),
                    ]).await?;
                    validate_stored_network(
                        tx,
                        super::dns_persistence::Touched::Pool(pool.id),
                    )
                    .await?;
                    Ok(pool)
                })
            }).await
        })
    }
}
