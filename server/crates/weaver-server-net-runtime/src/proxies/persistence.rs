// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Consumer, I2pFirstEnable, NetworkRefusal, ProxyProfile, ProxyRemoval, RoutingPolicy};
use crate::database::NetDatabase;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::net::IpAddr;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::{RoutingStoreFault, StateError};
use weaver_server_db::persistence::{
    encryption::{decrypt_value, seal_value},
    sql_runtime::{SqlArg, SqlRuntime},
};

// A storage fault. Input the operator can correct is a `NetworkRefusal`.
fn error(fault: impl Into<RoutingStoreFault>) -> StateError {
    fault.into().into()
}

// The stored form of a proxy's registered DNS servers: the addresses, comma
// separated, and empty for none. `None` past what a proxy may list, which
// reads back as not known.
fn registered_dns_text(servers: &[IpAddr]) -> Option<String> {
    (servers.len() <= super::MAX_DNS_SERVERS).then(|| {
        servers
            .iter()
            .map(IpAddr::to_string)
            .collect::<Vec<_>>()
            .join(",")
    })
}

// What `registered_dns_text` stored, or `None`, not known, for any other text.
fn registered_dns_servers(text: &str) -> Option<Vec<IpAddr>> {
    if text.is_empty() {
        return Some(Vec::new());
    }
    let servers = text
        .split(',')
        .take(super::MAX_DNS_SERVERS + 1)
        .map(|server| server.parse().ok())
        .collect::<Option<Vec<IpAddr>>>()?;
    (servers.len() <= super::MAX_DNS_SERVERS).then_some(servers)
}

// Write `consumer`'s route after its own row, in a transaction that holds
// the network lock. A server's connection count is never refused here: the
// tunnels hold usenet to their bytes as its sockets open.
pub async fn write_routing(
    tx: &mut weaver_server_db::persistence::sql_runtime::SqlTx<'_>,
    consumer: Consumer,
    policy: Option<&RoutingPolicy>,
) -> Result<(), StateError> {
    let Some(policy) = policy else {
        return Ok(());
    };
    let policy = super::network_persistence::validate_policy(tx, consumer, policy).await?;
    insert_route(tx, consumer.key(), &policy).await?;
    super::network_persistence::validate_stored_network(
        tx,
        super::dns_persistence::Touched::Route(consumer),
    )
    .await?;
    Ok(())
}

// Write a route row. A policy that names no DNS profile keeps the stored
// one, or takes the System profile for a new route.
async fn insert_route(
    tx: &mut weaver_server_db::persistence::sql_runtime::SqlTx<'_>,
    key: String,
    policy: &RoutingPolicy,
) -> Result<(), StateError> {
    let profile = SqlArg::OptI64(policy.dns_profile_id.map(i64::from));
    tx.execute(
        "INSERT INTO proxy_routes (consumer, policy, dns_profile_id) VALUES ({}, {}, COALESCE(CAST({} AS BIGINT), 0)) ON CONFLICT(consumer) DO UPDATE SET policy = excluded.policy, dns_profile_id = COALESCE(CAST({} AS BIGINT), proxy_routes.dns_profile_id)",
        &[
            SqlArg::Text(key),
            SqlArg::Text(weaver_json::to_string(policy).map_err(error)?),
            profile.clone(),
            profile,
        ],
    )
    .await?;
    Ok(())
}

// A stored route row's policy, with the DNS profile from its own column.
pub(super) fn route_policy(
    row: &weaver_server_db::persistence::sql_runtime::SqlRow,
) -> Result<RoutingPolicy, StateError> {
    let mut policy: RoutingPolicy = weaver_json::from_str(&row.text("policy")?).map_err(error)?;
    policy.dns_profile_id = Some(u32::try_from(row.i64("dns_profile_id")?).map_err(error)?);
    Ok(policy)
}

// The servers with a posting route saved.
pub fn posting_route_servers(
    db: &weaver_server_db::persistence::connection::Database,
) -> Result<HashSet<u32>, StateError> {
    let store = db.datastore();
    db.run_sql_blocking_read(async move {
        // A range on the key, so the primary key serves it: every key that
        // starts with "post:" sorts below "post;".
        SqlRuntime::fetch_all(
            store.read_exec(),
            "SELECT consumer FROM proxy_routes WHERE consumer >= 'post:' AND consumer < 'post;'",
            &[],
        )
        .await?
        .into_iter()
        .filter_map(|row| match row.text("consumer") {
            Ok(key) => match Consumer::from_key(&key) {
                Some(Consumer::Post(id)) => Some(Ok(id)),
                _ => None,
            },
            Err(e) => Some(Err(e)),
        })
        .collect::<Result<_, _>>()
    })
}

// The saved routes as the store read them, each under the consumer its stored
// key names.
#[derive(Debug, Clone, Default)]
pub struct SavedRoutes {
    pub routes: Vec<(Consumer, RoutingPolicy)>,
    // The routes whose stored key names no consumer, by that key. Nothing can
    // dial one, but its proxies are still in use on its paths.
    pub ownerless: Vec<RoutingPolicy>,
}

impl SavedRoutes {
    pub fn is_empty(&self) -> bool {
        self.routes.is_empty() && self.ownerless.is_empty()
    }
}

// The consumer a stored route key names, as it writes its own key.
fn stored_consumer(key: &str) -> Option<Consumer> {
    Consumer::from_key(key).filter(|consumer| consumer.key() == key)
}

pub trait ProxiesPersistenceQueries {
    fn list_proxy_profiles(&self) -> Result<Vec<ProxyProfile>, StateError>;
    // Refused for the first built-in I2P router enabled: that takes
    // `save_first_i2p_router`.
    fn save_proxy_profile(&self, profile: &ProxyProfile) -> Result<ProxyProfile, StateError>;
    // Saves an enabled built-in I2P router with the route and the DNS
    // profile the operator confirmed for it, in one transaction: all or none.
    fn save_first_i2p_router(
        &self,
        profile: &ProxyProfile,
        confirmed: &I2pFirstEnable,
    ) -> Result<ProxyProfile, StateError>;
    // Saves proxies made from a VPN provider account's servers, each with
    // the server endpoint it was made from, in one transaction: all or none.
    // Refused when the account no longer exists, or past
    // `MAX_PROXY_PROFILES` profiles.
    fn save_vpn_proxy_profiles(
        &self,
        account_id: u32,
        profiles: Vec<(ProxyProfile, String)>,
    ) -> Result<Vec<ProxyProfile>, StateError>;
    fn reset_proxy_host_key(&self, profile: &ProxyProfile) -> Result<ProxyProfile, StateError>;
    // Refused while a pool or a route still uses the proxy.
    fn delete_proxy_profile(&self, id: u32) -> Result<(), StateError> {
        self.remove_proxy_profile(id, ProxyRemoval::Refused)
            .map(|_| ())
    }
    // Deletes the proxy and, in the same transaction, moves the pools and
    // routes that still use it as `removal` says: all of it or none. Answers
    // the holders of the routes it saved again.
    fn remove_proxy_profile(
        &self,
        id: u32,
        removal: ProxyRemoval,
    ) -> Result<HashSet<Consumer>, StateError>;
    fn list_proxy_routes(&self) -> Result<SavedRoutes, StateError>;
    fn proxy_routing_policy(&self, consumer: Consumer) -> Result<RoutingPolicy, StateError>;
    // `consumer`'s route as saved, or `None` when it has no row.
    fn saved_routing_policy(&self, consumer: Consumer)
    -> Result<Option<RoutingPolicy>, StateError>;
    // The saved routes of `consumers`, by consumer; a consumer with no
    // row is left out. One statement per bind-limit chunk, by the key.
    fn saved_routing_policies(
        &self,
        consumers: &[Consumer],
    ) -> Result<HashMap<Consumer, RoutingPolicy>, StateError>;
    fn save_proxy_routing_policy(
        &self,
        consumer: Consumer,
        policy: &RoutingPolicy,
    ) -> Result<(), StateError>;
    fn proxy_host_key(&self, id: u32, revision: u64) -> Result<Option<String>, StateError>;
    fn pin_proxy_host_key(
        &self,
        id: u32,
        revision: u64,
        fingerprint: &str,
    ) -> Result<(), StateError>;
}

impl<D: NetDatabase> ProxiesPersistenceQueries for D {
    fn list_proxy_profiles(&self) -> Result<Vec<ProxyProfile>, StateError> {
        let store = self.borrow().datastore();
        let key = self.borrow().encryption_key().cloned();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                store.read_exec(),
                "SELECT id, config, password, dns_profile_id, registered_dns_servers FROM proxy_profiles ORDER BY id",
                &[],
            )
            .await?;
            rows.into_iter()
                .map(|row| {
                    let mut profile: ProxyProfile =
                        weaver_json::from_str(&row.text("config")?).map_err(error)?;
                    profile.id = u32::try_from(row.i64("id")?).map_err(error)?;
                    profile.dns_profile_id =
                        u32::try_from(row.i64("dns_profile_id")?).map_err(error)?;
                    profile.registered_dns_servers = row
                        .opt_text("registered_dns_servers")?
                        .and_then(|text| registered_dns_servers(&text));
                    if let Some(encrypted) = row.opt_text("password")? {
                        let key = key
                            .as_ref()
                            .ok_or_else(|| error(RoutingStoreFault::NoKey))?;
                        let plaintext = decrypt_value(key, &encrypted)
                            .map_err(|_| error(RoutingStoreFault::CredentialsUnreadable))?;
                        profile.secrets = weaver_json::from_str(&plaintext)
                            .map_err(|_| error(RoutingStoreFault::CredentialsInvalid))?;
                    }
                    Ok(profile)
                })
                .collect()
        })
    }

    fn save_proxy_profile(&self, profile: &ProxyProfile) -> Result<ProxyProfile, StateError> {
        self.write_proxy_profile(profile, false, None)
    }

    fn save_first_i2p_router(
        &self,
        profile: &ProxyProfile,
        confirmed: &I2pFirstEnable,
    ) -> Result<ProxyProfile, StateError> {
        let mut profile = profile.clone();
        profile.dns_profile_id = confirmed.dns_profile_id;
        self.write_proxy_profiles(vec![(profile, None)], false, Some(confirmed.clone()))?
            .pop()
            .ok_or_else(|| error(RoutingStoreFault::NoProfileSaved))
    }

    fn save_vpn_proxy_profiles(
        &self,
        account_id: u32,
        profiles: Vec<(ProxyProfile, String)>,
    ) -> Result<Vec<ProxyProfile>, StateError> {
        if profiles.len() > super::MAX_PROXY_PROFILES {
            return Err(NetworkRefusal::ProxyLimitReached.into());
        }
        let writes = profiles
            .into_iter()
            .map(|(profile, endpoint)| (profile, Some((account_id, endpoint))))
            .collect();
        self.write_proxy_profiles(writes, false, None)
    }

    fn reset_proxy_host_key(&self, profile: &ProxyProfile) -> Result<ProxyProfile, StateError> {
        if profile.kind != super::ProxyKind::Ssh {
            return Err(NetworkRefusal::ProxyHostKeyNotSsh.into());
        }
        self.write_proxy_profile(profile, true, None)
    }

    fn remove_proxy_profile(
        &self,
        id: u32,
        removal: ProxyRemoval,
    ) -> Result<HashSet<Consumer>, StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::DeleteProxy, |tx| {
                Box::pin(async move {
                    super::network_persistence::lock_network(tx).await?;
                    let moved = super::network_persistence::release_proxy(tx, id, removal).await?;
                    tx.execute(
                        "DELETE FROM proxy_profiles WHERE id = {}",
                        &[SqlArg::I64(i64::from(id))],
                    )
                    .await?;
                    if !moved.is_empty() {
                        super::network_persistence::validate_stored_network(
                            tx,
                            super::dns_persistence::Touched::Routes(&moved),
                        )
                        .await?;
                    }
                    Ok(moved)
                })
            })
            .await
        })
    }

    fn list_proxy_routes(&self) -> Result<SavedRoutes, StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let mut routes = Vec::new();
            let mut ownerless = Vec::new();
            for row in SqlRuntime::fetch_all(
                store.read_exec(),
                "SELECT consumer, policy, dns_profile_id FROM proxy_routes",
                &[],
            )
            .await?
            {
                let key = row.text("consumer")?;
                let policy = route_policy(&row)?;
                match stored_consumer(&key) {
                    Some(consumer) => routes.push((consumer, policy)),
                    None => ownerless.push((key, policy)),
                }
            }
            ownerless.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
            Ok(SavedRoutes {
                routes,
                ownerless: ownerless.into_iter().map(|(_, policy)| policy).collect(),
            })
        })
    }

    fn proxy_routing_policy(&self, consumer: Consumer) -> Result<RoutingPolicy, StateError> {
        self.proxy_route_read();
        Ok(self
            .saved_routing_policy(consumer)?
            .unwrap_or_else(|| RoutingPolicy::unsaved(consumer)))
    }

    fn saved_routing_policy(
        &self,
        consumer: Consumer,
    ) -> Result<Option<RoutingPolicy>, StateError> {
        let store = self.borrow().datastore();
        let key = consumer.key();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                store.read_exec(),
                "SELECT policy, dns_profile_id FROM proxy_routes WHERE consumer = {}",
                &[SqlArg::Text(key)],
            )
            .await?
            .map(|r| route_policy(&r))
            .transpose()
        })
    }

    fn saved_routing_policies(
        &self,
        consumers: &[Consumer],
    ) -> Result<HashMap<Consumer, RoutingPolicy>, StateError> {
        if consumers.is_empty() {
            return Ok(HashMap::new());
        }
        self.proxy_route_read();
        let store = self.borrow().datastore();
        let keys: Vec<String> = consumers.iter().map(|consumer| consumer.key()).collect();
        self.borrow().run_sql_blocking_read(async move {
            let chunk = weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                store.engine(),
                1,
            );
            let mut saved = HashMap::with_capacity(keys.len());
            for keys in keys.chunks(chunk) {
                let sql = format!(
                    "SELECT consumer, policy, dns_profile_id FROM proxy_routes WHERE consumer IN ({})",
                    vec!["{}"; keys.len()].join(", ")
                );
                let args: Vec<SqlArg> = keys.iter().cloned().map(SqlArg::Text).collect();
                for row in SqlRuntime::fetch_all(store.read_exec(), &sql, &args).await? {
                    if let Some(consumer) = stored_consumer(&row.text("consumer")?) {
                        saved.insert(consumer, route_policy(&row)?);
                    }
                }
            }
            Ok(saved)
        })
    }

    fn save_proxy_routing_policy(
        &self,
        consumer: Consumer,
        policy: &RoutingPolicy,
    ) -> Result<(), StateError> {
        policy.validate()?;
        let key = consumer.key();
        let policy = policy.clone();
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::SaveProxyRoute, |tx| {
                let key = key.clone();
                let policy = policy.clone();
                Box::pin(async move {
                    super::network_persistence::lock_network(tx).await?;
                    let policy =
                        super::network_persistence::validate_policy(tx, consumer, &policy).await?;
                    insert_route(tx, key, &policy).await?;
                    super::network_persistence::validate_stored_network(
                        tx,
                        super::dns_persistence::Touched::Route(consumer),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })
    }

    fn proxy_host_key(&self, id: u32, revision: u64) -> Result<Option<String>, StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                store.read_exec(),
                "SELECT config FROM proxy_profiles WHERE id = {}",
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .ok_or_else(|| error(RoutingStoreFault::ProxyGone))?;
            let profile: ProxyProfile =
                weaver_json::from_str(&row.text("config")?).map_err(error)?;
            if profile.revision != revision {
                return Err(error(RoutingStoreFault::ProxyRevisionChanged));
            }
            Ok(profile.host_key_fingerprint)
        })
    }

    // Pin only the revision that authenticated; stale handshakes cannot undo an edit.
    fn pin_proxy_host_key(
        &self,
        id: u32,
        revision: u64,
        fingerprint: &str,
    ) -> Result<(), StateError> {
        let store = self.borrow().datastore();
        let fingerprint = fingerprint.to_string();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::PinProxyHostKey, |tx| {
                let fingerprint = fingerprint.clone();
                Box::pin(async move {
                    tx.execute(
                        "UPDATE proxy_profiles SET id = id WHERE id = {}",
                        &[SqlArg::I64(i64::from(id))],
                    )
                    .await?;
                    let Some(row) = tx
                        .fetch_optional(
                            "SELECT config FROM proxy_profiles WHERE id = {}",
                            &[SqlArg::I64(i64::from(id))],
                        )
                        .await?
                    else {
                        return Err(error(RoutingStoreFault::ProxyGone));
                    };
                    let mut profile: ProxyProfile =
                        weaver_json::from_str(&row.text("config")?).map_err(error)?;
                    if profile.revision != revision {
                        return Err(error(RoutingStoreFault::ProxyRevisionChanged));
                    }
                    if profile
                        .host_key_fingerprint
                        .as_ref()
                        .is_some_and(|pin| pin != &fingerprint)
                    {
                        return Err(error(RoutingStoreFault::HostKeyMismatch));
                    }
                    if profile.host_key_fingerprint.is_none() {
                        profile.host_key_fingerprint = Some(fingerprint);
                        tx.execute(
                            "UPDATE proxy_profiles SET config = {} WHERE id = {}",
                            &[
                                SqlArg::Text(weaver_json::to_string(&profile).map_err(error)?),
                                SqlArg::I64(i64::from(id)),
                            ],
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }
}

// Torrents with a tracker on I2P take the path the operator confirmed for the
// built-in router `proxy`, whatever their rule was routed on.
async fn route_i2p_torrents_as_confirmed(
    tx: &mut weaver_server_db::persistence::sql_runtime::SqlTx<'_>,
    proxy: u32,
    confirmed: &I2pFirstEnable,
) -> Result<(), StateError> {
    let now_ms = jiff::Timestamp::now().as_millisecond();
    let rule = weaver_server_settings::settings::repository::i2p_tracker_rule(tx, now_ms).await?;
    let consumer = Consumer::Torrent(super::TorrentScope::TrackerRule(rule));
    write_routing(tx, consumer, Some(&confirmed.route(proxy))).await
}

// The first time I2P is turned on, torrents with a tracker on I2P get a
// tracker rule routed through `proxy` and nothing else.
async fn route_i2p_torrents(
    tx: &mut weaver_server_db::persistence::sql_runtime::SqlTx<'_>,
    proxy: u32,
) -> Result<(), StateError> {
    let now_ms = jiff::Timestamp::now().as_millisecond();
    let Some(rule) =
        weaver_server_settings::settings::repository::offer_i2p_tracker_rule(tx, now_ms).await?
    else {
        return Ok(());
    };
    let policy = super::only_through(super::SYSTEM_EGRESS_ID, &[], proxy);
    let consumer = Consumer::Torrent(super::TorrentScope::TrackerRule(rule));
    write_routing(tx, consumer, Some(&policy)).await
}

// One profile a write saves, and the VPN account server it was made from.
type ProfileWrite = (ProxyProfile, Option<(u32, String)>);

trait ProxiesPersistenceLocalQueries {
    fn write_proxy_profile(
        &self,
        profile: &ProxyProfile,
        reset_trust: bool,
        vpn_link: Option<(u32, String)>,
    ) -> Result<ProxyProfile, StateError> {
        self.write_proxy_profiles(vec![(profile.clone(), vpn_link)], reset_trust, None)?
            .pop()
            .ok_or_else(|| error(RoutingStoreFault::NoProfileSaved))
    }
    // Saves every profile in one transaction: all or none. `confirmed` is the
    // operator's choice for the built-in I2P router among them.
    fn write_proxy_profiles(
        &self,
        writes: Vec<ProfileWrite>,
        reset_trust: bool,
        confirmed: Option<I2pFirstEnable>,
    ) -> Result<Vec<ProxyProfile>, StateError>;
}

impl<D: NetDatabase> ProxiesPersistenceLocalQueries for D {
    fn write_proxy_profiles(
        &self,
        writes: Vec<ProfileWrite>,
        reset_trust: bool,
        confirmed: Option<I2pFirstEnable>,
    ) -> Result<Vec<ProxyProfile>, StateError> {
        let key = self
            .encryption_key()
            .ok_or_else(|| error(RoutingStoreFault::NoKey))?;
        let mut sealed = Vec::with_capacity(writes.len());
        for (mut profile, vpn_link) in writes {
            // SSH authenticates with an Ed25519 or ML-DSA key alone, so no password is kept for it.
            if profile.kind == super::ProxyKind::Ssh {
                profile.secrets.password = None;
            }
            profile.validate()?;
            let password = seal_value(
                key,
                &weaver_json::to_string(&profile.secrets).map_err(error)?,
            )
            .map_err(error)?;
            sealed.push((profile, password, vpn_link));
        }
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::SaveProxyProfile, |tx| {
                let mut sealed = sealed.clone();
                let confirmed = confirmed.clone();
                Box::pin(async move {
                    super::network_persistence::lock_network(tx).await?;
                    let mut kinds = HashMap::with_capacity(sealed.len());
                    for (profile, ..) in &sealed {
                        if kinds.insert(profile.id, profile.kind).is_some() {
                            return Err(error(RoutingStoreFault::ProxyNamedTwice));
                        }
                    }
                    for row in tx.fetch_all("SELECT kind, member_ids FROM proxy_pools", &[]).await? {
                        let members: Vec<u32> = weaver_json::from_str(&row.text("member_ids")?).map_err(error)?;
                        let kind: super::ProxyKind = weaver_json::from_str(&row.text("kind")?).map_err(error)?;
                        if members.iter().any(|id| kinds.get(id).is_some_and(|saved| *saved != kind)) {
                            return Err(NetworkRefusal::ProxyKindLockedByPool.into());
                        }
                    }
                    let ids: Vec<SqlArg> = sealed.iter().map(|(profile, ..)| SqlArg::I64(i64::from(profile.id))).collect();
                    let marks = vec!["{}"; ids.len()].join(", ");
                    // A write before the read serializes saves and TOFU pins on
                    // both SQLite and PostgreSQL, including READ COMMITTED.
                    tx.execute(&format!("UPDATE proxy_profiles SET id = id WHERE id IN ({marks})"), &ids).await?;
                    let mut stored = HashMap::with_capacity(sealed.len());
                    for row in tx.fetch_all(&format!("SELECT id, config FROM proxy_profiles WHERE id IN ({marks})"), &ids).await? {
                        let existing: ProxyProfile = weaver_json::from_str(&row.text("config")?).map_err(error)?;
                        stored.insert(u32::try_from(row.i64("id")?).map_err(error)?, existing);
                    }
                    let mut accounts = BTreeSet::new();
                    for (profile, _, vpn_link) in &mut sealed {
                        if let Some(existing) = stored.get(&profile.id) {
                            if profile.revision < existing.revision || (reset_trust && profile.revision == existing.revision) {
                                return Err(NetworkRefusal::ProxyRevisionChanged.into());
                            }
                            profile.host_key_fingerprint = if reset_trust { None } else { existing.host_key_fingerprint.clone() };
                            // Key rotation rewrites encrypted secrets without changing
                            // the public profile or its runtime revision.
                            if profile.revision == existing.revision && weaver_json::to_value(&*profile).map_err(error)? != weaver_json::to_value(existing).map_err(error)? {
                                return Err(NetworkRefusal::ProxyRevisionChanged.into());
                            }
                        } else if reset_trust {
                            return Err(NetworkRefusal::ProxyGone.into());
                        }
                        if let Some((account, _)) = vpn_link {
                            accounts.insert(*account);
                        }
                    }
                    if !accounts.is_empty() {
                        let marks = vec!["{}"; accounts.len()].join(", ");
                        let args: Vec<SqlArg> = accounts.iter().map(|id| SqlArg::I64(i64::from(*id))).collect();
                        let found = tx.fetch_all(&format!("SELECT id FROM vpn_provider_accounts WHERE id IN ({marks})"), &args).await?;
                        if found.len() != accounts.len() {
                            return Err(weaver_server_net::vpn_providers::VpnProviderRefusal::AccountNotFound.into());
                        }
                    }
                    // A profile saved with no account keeps the link its row holds
                    // and the DNS servers registered with it, so the two shapes are
                    // written apart: one statement each.
                    let (mut plain, mut linked) = (Vec::new(), Vec::new());
                    let mut saved = Vec::with_capacity(sealed.len());
                    let on = |profile: &ProxyProfile| profile.enabled && profile.kind == super::ProxyKind::I2p;
                    let i2p_turned_on = sealed
                        .iter()
                        .map(|(profile, ..)| profile)
                        .find(|profile| on(profile) && !stored.get(&profile.id).is_some_and(on))
                        .map(|profile| profile.id);
                    let built_in = sealed
                        .iter()
                        .map(|(profile, ..)| profile)
                        .find(|profile| profile.enabled && profile.i2p_mode == super::I2pMode::BuiltIn)
                        .map(|profile| profile.id);
                    match (&confirmed, built_in) {
                        (Some(confirmed), _) => weaver_server_db::persistence::i2p::confirm_first_enable(tx, confirmed.dns_profile_id).await?,
                        (None, Some(_)) if !weaver_server_db::persistence::i2p::first_enable_confirmed(tx).await? => {
                            return Err(NetworkRefusal::BuiltInRouterUnconfirmed.into());
                        }
                        (None, _) => {}
                    }
                    for (profile, password, vpn_link) in sealed {
                        let row = [
                            SqlArg::I64(i64::from(profile.id)),
                            SqlArg::Text(weaver_json::to_string(&profile).map_err(error)?),
                            SqlArg::Text(password),
                            SqlArg::I64(i64::from(profile.dns_profile_id)),
                        ];
                        match vpn_link {
                            Some((account, endpoint)) => {
                                linked.extend(row);
                                let registered = profile.registered_dns_servers.as_deref().and_then(registered_dns_text);
                                linked.extend([SqlArg::I64(i64::from(account)), SqlArg::Text(endpoint), SqlArg::OptText(registered)]);
                            }
                            None => plain.extend(row),
                        }
                        saved.push(profile);
                    }
                    if !plain.is_empty() {
                        let rows = vec!["({}, {}, {}, {})"; plain.len() / 4].join(", ");
                        tx.execute(&format!("INSERT INTO proxy_profiles (id, config, password, dns_profile_id) VALUES {rows} ON CONFLICT(id) DO UPDATE SET config = excluded.config, password = excluded.password, dns_profile_id = excluded.dns_profile_id"), &plain).await?;
                    }
                    if !linked.is_empty() {
                        let rows = vec!["({}, {}, {}, {}, {}, {}, {})"; linked.len() / 7].join(", ");
                        tx.execute(&format!("INSERT INTO proxy_profiles (id, config, password, dns_profile_id, vpn_account_id, vpn_endpoint, registered_dns_servers) VALUES {rows} ON CONFLICT(id) DO UPDATE SET config = excluded.config, password = excluded.password, dns_profile_id = excluded.dns_profile_id, vpn_account_id = excluded.vpn_account_id, vpn_endpoint = excluded.vpn_endpoint, registered_dns_servers = excluded.registered_dns_servers"), &linked).await?;
                    }
                    if let (Some(confirmed), Some(proxy)) = (&confirmed, built_in) {
                        route_i2p_torrents_as_confirmed(tx, proxy, confirmed).await?;
                    } else if let Some(proxy) = i2p_turned_on {
                        route_i2p_torrents(tx, proxy).await?;
                    }
                    let touched = kinds.into_keys().collect::<HashSet<u32>>();
                    super::network_persistence::validate_stored_network(tx, super::dns_persistence::Touched::Proxies(&touched)).await?;
                    Ok(saved)
                })
            }).await
        })
    }
}
