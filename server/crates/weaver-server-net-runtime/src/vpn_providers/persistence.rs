// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{
    AccountTunnel, BuiltinProvider, MAX_VPN_ACCOUNTS, MAX_VPN_SERVER_OPTIONS, ProviderServer,
    ServerFilter, SessionBlob, TunnelUnreadable, VpnAccount, VpnAccountState, VpnProviderRefusal,
    account_tunnel_from_sealed_json, account_tunnel_to_sealed_json, server_list_digest,
};
use crate::database::NetDatabase;
use std::collections::HashMap;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::{StateError, VpnStoreFault};
use weaver_server_db::persistence::{
    encryption::{decrypt_value, seal_value},
    sql_runtime::{SqlArg, SqlRow, SqlRuntime, max_rows_for_engine, max_rows_for_tx},
};

// A storage fault. Input the operator can correct is a `VpnProviderRefusal`.
fn error(fault: impl Into<VpnStoreFault>) -> StateError {
    fault.into().into()
}

const ACCOUNT_COLUMNS: &str = "id, provider, label, state, servers_fetched_at, created_at";
const SERVER_COLUMNS: &str = "endpoint, entry_ipv4, entry_ipv6, hostname, name, country_code, country, region, city, isp, public_key, port_forward, free, secure_core, tor, stream, owned, dedicated";
const SERVER_BINDS: usize = 19;

// The account a row holds; none when its provider is not one this build has.
fn account_row(row: &SqlRow) -> Result<Option<VpnAccount>, StateError> {
    let Some(provider) = BuiltinProvider::parse(&row.text("provider")?) else {
        return Ok(None);
    };
    Ok(Some(VpnAccount {
        id: u32::try_from(row.i64("id")?).map_err(error)?,
        provider,
        label: row.text("label")?,
        state: VpnAccountState::parse(&row.text("state")?)
            .ok_or_else(|| error(VpnStoreFault::UnknownState))?,
        servers_fetched_at_ms: row.opt_i64("servers_fetched_at")?,
        created_at_ms: row.i64("created_at")?,
    }))
}

// A server row without its categories, which live in their own table.
fn server_row(row: &SqlRow) -> Result<ProviderServer, StateError> {
    Ok(ProviderServer {
        entry_ipv4: row
            .opt_text("entry_ipv4")?
            .map(|ip| ip.parse())
            .transpose()
            .map_err(error)?,
        entry_ipv6: row
            .opt_text("entry_ipv6")?
            .map(|ip| ip.parse())
            .transpose()
            .map_err(error)?,
        hostname: row.text("hostname")?,
        name: row.text("name")?,
        country_code: row.text("country_code")?,
        country: row.text("country")?,
        region: row.text("region")?,
        city: row.text("city")?,
        isp: row.text("isp")?,
        public_key: row.text("public_key")?,
        categories: Vec::new(),
        port_forward: row.bool("port_forward")?,
        free: row.bool("free")?,
        secure_core: row.bool("secure_core")?,
        tor: row.bool("tor")?,
        stream: row.bool("stream")?,
        owned: row.bool("owned")?,
        dedicated: row.bool("dedicated")?,
    })
}

fn like_pattern(text: &str) -> String {
    let escaped: String = text
        .trim()
        .to_lowercase()
        .chars()
        .flat_map(|c| match c {
            '\\' | '%' | '_' => vec!['\\', c],
            c => vec![c],
        })
        .collect();
    format!("%{escaped}%")
}

// The WHERE clause of a filtered server read, and its arguments, the
// account's first. Only the filters set appear.
fn server_filter(account_id: u32, filter: &ServerFilter) -> (String, Vec<SqlArg>) {
    let account = SqlArg::I64(i64::from(account_id));
    let mut clause = String::from("account_id = {}");
    let mut args = vec![account.clone()];
    for (column, value) in [
        ("country", &filter.country),
        ("region", &filter.region),
        ("city", &filter.city),
        ("isp", &filter.isp),
    ] {
        if let Some(value) = value {
            clause.push_str(&format!(" AND {column} = {{}}"));
            args.push(SqlArg::Text(value.clone()));
        }
    }
    for (column, value) in [
        ("port_forward", filter.port_forward),
        ("free", filter.free),
        ("secure_core", filter.secure_core),
        ("tor", filter.tor),
        ("stream", filter.stream),
        ("owned", filter.owned),
        ("dedicated", filter.dedicated),
    ] {
        if let Some(value) = value {
            clause.push_str(&format!(" AND {column} = {{}}"));
            args.push(SqlArg::Bool(value));
        }
    }
    if let Some(name) = filter.name.as_deref().filter(|n| !n.trim().is_empty()) {
        clause.push_str(
            " AND (LOWER(name) LIKE {} ESCAPE '\\' OR LOWER(hostname) LIKE {} ESCAPE '\\')",
        );
        let pattern = like_pattern(name);
        args.push(SqlArg::Text(pattern.clone()));
        args.push(SqlArg::Text(pattern));
    }
    if let Some(category) = &filter.category {
        clause.push_str(" AND endpoint IN (SELECT endpoint FROM vpn_provider_server_categories WHERE account_id = {} AND category = {})");
        args.push(account);
        args.push(SqlArg::Text(category.clone()));
    }
    (clause, args)
}

// A proxy made from one of an account's servers, and whether the account
// still lists that server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VpnProxyLink {
    pub proxy_id: u32,
    pub account_id: u32,
    pub endpoint: String,
    // The listed server's name; none once the provider stopped listing it.
    pub server_name: Option<String>,
}

// A country the account's servers are in, and how many are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VpnCountryOption {
    pub name: String,
    pub code: String,
    pub servers: u64,
}

// A value of a text attribute (city, region, ISP, category), and how many
// servers have it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VpnCityOption {
    pub value: String,
    pub servers: u64,
}

// The text attributes the picker lists the values of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServerAttribute {
    Region,
    City,
    Isp,
    Category,
}

pub trait VpnProvidersPersistenceQueries {
    // Every account of a provider this build has; one of another is left out.
    fn list_vpn_accounts(&self) -> Result<Vec<VpnAccount>, StateError>;
    // Refused when the account's provider is none this build has.
    fn vpn_account(&self, id: u32) -> Result<Option<VpnAccount>, StateError>;
    // Whether any account is linked and its session not rejected.
    fn any_linked_vpn_account(&self) -> Result<bool, StateError>;
    // The account's session; none for a provider without a sign-in, or a
    // stored one this build cannot read, which then signs in again.
    fn vpn_account_session(&self, id: u32) -> Result<Option<SessionBlob>, StateError>;
    // The account's tunnel; none for an account that holds none. One that
    // cannot be read is a fault.
    fn vpn_account_tunnel(&self, id: u32) -> Result<Option<AccountTunnel>, StateError>;
    // The new account's id is past every stored one and past `after`: the
    // caller names the highest id it unlinked in this run, so work still
    // under way for an account that went never lands on one linked since.
    fn insert_vpn_account(
        &self,
        provider: BuiltinProvider,
        label: &str,
        session: Option<&SessionBlob>,
        tunnel: Option<&AccountTunnel>,
        after: u32,
        now_ms: i64,
    ) -> Result<VpnAccount, StateError>;
    // Stores a fresh session and marks the account linked.
    fn update_vpn_account_session(&self, id: u32, session: &SessionBlob) -> Result<(), StateError>;
    // Marks the account "needs sign-in"; writes nothing when it already is.
    fn mark_vpn_account_needs_sign_in(&self, id: u32) -> Result<(), StateError>;
    // Deletes the account and its servers, and clears the link of every
    // proxy made from them. The proxies stay.
    fn delete_vpn_account(&self, id: u32) -> Result<(), StateError>;
    // Replaces the account's servers with `servers` in one transaction, and
    // returns whether anything changed. A list equal to the stored one
    // writes nothing.
    fn replace_vpn_servers(
        &self,
        account_id: u32,
        servers: &[ProviderServer],
        now_ms: i64,
    ) -> Result<bool, StateError>;
    fn list_vpn_servers(
        &self,
        account_id: u32,
        filter: &ServerFilter,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ProviderServer>, StateError>;
    fn count_vpn_servers(&self, account_id: u32, filter: &ServerFilter) -> Result<u64, StateError>;
    fn vpn_server_countries(&self, account_id: u32) -> Result<Vec<VpnCountryOption>, StateError>;
    // The values of `attribute` among the account's servers, those in
    // `country` only when one is given.
    fn vpn_server_attribute_values(
        &self,
        account_id: u32,
        attribute: ServerAttribute,
        country: Option<&str>,
    ) -> Result<Vec<VpnCityOption>, StateError>;
    // The account's servers at these endpoints, in no order.
    fn vpn_servers_at(
        &self,
        account_id: u32,
        endpoints: &[String],
    ) -> Result<Vec<ProviderServer>, StateError>;
    // The proxies made from the account's servers, or from any account's.
    fn vpn_proxy_links(&self, account_id: Option<u32>) -> Result<Vec<VpnProxyLink>, StateError>;
}

fn key_for<D: NetDatabase>(
    db: &D,
) -> Result<weaver_server_db::persistence::encryption::EncryptionKey, StateError> {
    db.borrow()
        .encryption_key()
        .cloned()
        .ok_or_else(|| error(VpnStoreFault::NoKey))
}

fn seal_session(
    key: &weaver_server_db::persistence::encryption::EncryptionKey,
    session: &SessionBlob,
) -> Result<String, StateError> {
    seal_value(key, &weaver_json::to_string(session).map_err(error)?).map_err(error)
}

impl<D: NetDatabase> VpnProvidersPersistenceQueries for D {
    fn list_vpn_accounts(&self) -> Result<Vec<VpnAccount>, StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                store.read_exec(),
                &format!(
                    "SELECT {ACCOUNT_COLUMNS} FROM vpn_provider_accounts ORDER BY id LIMIT {MAX_VPN_ACCOUNTS}"
                ),
                &[],
            )
            .await?;
            let accounts: Vec<_> = rows
                .iter()
                .filter_map(|row| account_row(row).transpose())
                .collect::<Result<_, _>>()?;
            let unknown = rows.len() - accounts.len();
            if unknown > 0 {
                tracing::warn!(
                    accounts = unknown,
                    "VPN accounts of a provider this build does not have are left out"
                );
            }
            Ok(accounts)
        })
    }

    fn vpn_account(&self, id: u32) -> Result<Option<VpnAccount>, StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                store.read_exec(),
                &format!("SELECT {ACCOUNT_COLUMNS} FROM vpn_provider_accounts WHERE id = {{}}"),
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .map(|row| account_row(&row)?.ok_or_else(|| VpnProviderRefusal::ProviderUnknown.into()))
            .transpose()
        })
    }

    fn any_linked_vpn_account(&self) -> Result<bool, StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                store.read_exec(),
                "SELECT id FROM vpn_provider_accounts WHERE state = {} LIMIT 1",
                &[SqlArg::Text(VpnAccountState::Linked.as_str().into())],
            )
            .await?;
            Ok(row.is_some())
        })
    }

    fn vpn_account_session(&self, id: u32) -> Result<Option<SessionBlob>, StateError> {
        let Some(sealed) = sealed_column(self, id, "session")? else {
            return Ok(None);
        };
        let key = key_for(self)?;
        Ok(decrypt_value(&key, &sealed)
            .ok()
            .and_then(|plain| weaver_json::from_str(&plain).ok()))
    }

    fn vpn_account_tunnel(&self, id: u32) -> Result<Option<AccountTunnel>, StateError> {
        let unreadable = || error(VpnStoreFault::TunnelUnreadable);
        let sealed = sealed_column(self, id, "tunnel")?.ok_or_else(unreadable)?;
        let key = key_for(self)?;
        let plain = decrypt_value(&key, &sealed).map_err(|_| unreadable())?;
        account_tunnel_from_sealed_json(&plain).map_err(|TunnelUnreadable| unreadable())
    }

    fn insert_vpn_account(
        &self,
        provider: BuiltinProvider,
        label: &str,
        session: Option<&SessionBlob>,
        tunnel: Option<&AccountTunnel>,
        after: u32,
        now_ms: i64,
    ) -> Result<VpnAccount, StateError> {
        let key = key_for(self)?;
        let session = session
            .map(|session| seal_session(&key, session))
            .transpose()?;
        let tunnel = seal_value(&key, &account_tunnel_to_sealed_json(tunnel)).map_err(error)?;
        let label = label.to_owned();
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::InsertVpnAccount, |tx| {
                let (label, session, tunnel) = (label.clone(), session.clone(), tunnel.clone());
                Box::pin(async move {
                    let row = tx
                        .fetch_optional(
                            "SELECT COUNT(*) AS accounts, COALESCE(MAX(id), 0) AS last FROM vpn_provider_accounts",
                            &[],
                        )
                        .await?
                        .ok_or_else(|| error(VpnStoreFault::NoCount))?;
                    if usize::try_from(row.i64("accounts")?).map_err(error)? >= MAX_VPN_ACCOUNTS {
                        return Err(VpnProviderRefusal::AccountLimitReached.into());
                    }
                    let id = row
                        .i64("last")?
                        .max(i64::from(after))
                        .checked_add(1)
                        .and_then(|id| u32::try_from(id).ok())
                        .ok_or_else(|| error(VpnStoreFault::IdsExhausted))?;
                    let state = VpnAccountState::Linked;
                    tx.execute(
                        "INSERT INTO vpn_provider_accounts (id, provider, label, session, tunnel, state, servers_fetched_at, servers_digest, created_at) VALUES ({}, {}, {}, {}, {}, {}, NULL, NULL, {})",
                        &[
                            SqlArg::I64(i64::from(id)),
                            SqlArg::Text(provider.as_str().into()),
                            SqlArg::Text(label.clone()),
                            SqlArg::OptText(session),
                            SqlArg::Text(tunnel),
                            SqlArg::Text(state.as_str().into()),
                            SqlArg::I64(now_ms),
                        ],
                    )
                    .await?;
                    Ok(VpnAccount {
                        id,
                        provider,
                        label,
                        state,
                        servers_fetched_at_ms: None,
                        created_at_ms: now_ms,
                    })
                })
            })
            .await
        })
    }

    fn update_vpn_account_session(&self, id: u32, session: &SessionBlob) -> Result<(), StateError> {
        let session = seal_session(&key_for(self)?, session)?;
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            let changed = SqlRuntime::execute(
                store.write_exec(),
                "UPDATE vpn_provider_accounts SET session = {}, state = {} WHERE id = {}",
                &[
                    SqlArg::Text(session),
                    SqlArg::Text(VpnAccountState::Linked.as_str().into()),
                    SqlArg::I64(i64::from(id)),
                ],
            )
            .await?;
            if changed == 0 {
                return Err(VpnProviderRefusal::AccountNotFound.into());
            }
            Ok(())
        })
    }

    fn mark_vpn_account_needs_sign_in(&self, id: u32) -> Result<(), StateError> {
        let needs = VpnAccountState::NeedsSignIn.as_str();
        // Read first: an account already marked takes no write.
        match self.vpn_account(id)? {
            None => return Err(VpnProviderRefusal::AccountNotFound.into()),
            Some(account) if account.state == VpnAccountState::NeedsSignIn => return Ok(()),
            Some(_) => {}
        }
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::execute(
                store.write_exec(),
                "UPDATE vpn_provider_accounts SET state = {} WHERE id = {}",
                &[SqlArg::Text(needs.into()), SqlArg::I64(i64::from(id))],
            )
            .await?;
            Ok(())
        })
    }

    fn delete_vpn_account(&self, id: u32) -> Result<(), StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::DeleteVpnAccount, |tx| {
                Box::pin(async move {
                    let id = [SqlArg::I64(i64::from(id))];
                    let deleted = tx
                        .execute("DELETE FROM vpn_provider_accounts WHERE id = {}", &id)
                        .await?;
                    if deleted == 0 {
                        return Err(VpnProviderRefusal::AccountNotFound.into());
                    }
                    tx.execute("DELETE FROM vpn_provider_servers WHERE account_id = {}", &id)
                        .await?;
                    tx.execute(
                        "DELETE FROM vpn_provider_server_categories WHERE account_id = {}",
                        &id,
                    )
                    .await?;
                    tx.execute(
                        "UPDATE proxy_profiles SET vpn_account_id = NULL, vpn_endpoint = NULL, registered_dns_servers = NULL WHERE vpn_account_id = {}",
                        &id,
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })
    }

    fn replace_vpn_servers(
        &self,
        account_id: u32,
        servers: &[ProviderServer],
        now_ms: i64,
    ) -> Result<bool, StateError> {
        let digest = server_list_digest(servers);
        let store = self.borrow().datastore();
        let stored = self.borrow().run_sql_blocking_read({
            let store = store.clone();
            async move {
                SqlRuntime::fetch_optional(
                    store.read_exec(),
                    "SELECT servers_digest FROM vpn_provider_accounts WHERE id = {}",
                    &[SqlArg::I64(i64::from(account_id))],
                )
                .await?
                .map(|row| row.opt_text("servers_digest"))
                .transpose()
            }
        })?;
        let Some(stored) = stored else {
            return Err(VpnProviderRefusal::AccountNotFound.into());
        };
        if stored.as_deref() == Some(digest.as_str()) {
            return Ok(false);
        }
        let servers = Arc::new(servers.to_vec());
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&store, WriteLabel::ReplaceVpnServers, |tx| {
                let servers = servers.clone();
                let digest = digest.clone();
                Box::pin(async move {
                    let account = SqlArg::I64(i64::from(account_id));
                    let updated = tx
                        .execute(
                            "UPDATE vpn_provider_accounts SET servers_fetched_at = {}, servers_digest = {} WHERE id = {}",
                            &[SqlArg::I64(now_ms), SqlArg::Text(digest), account.clone()],
                        )
                        .await?;
                    if updated == 0 {
                        return Err(VpnProviderRefusal::AccountNotFound.into());
                    }
                    let only_account = std::slice::from_ref(&account);
                    tx.execute("DELETE FROM vpn_provider_servers WHERE account_id = {}", only_account)
                        .await?;
                    tx.execute(
                        "DELETE FROM vpn_provider_server_categories WHERE account_id = {}",
                        only_account,
                    )
                    .await?;
                    let rows = max_rows_for_tx(tx, SERVER_BINDS);
                    let marks = format!("({})", vec!["{}"; SERVER_BINDS].join(", "));
                    for chunk in servers.chunks(rows) {
                        let values = vec![marks.as_str(); chunk.len()].join(", ");
                        let mut args = Vec::with_capacity(chunk.len() * SERVER_BINDS);
                        for server in chunk {
                            args.extend([
                                account.clone(),
                                SqlArg::Text(server.endpoint()),
                                SqlArg::OptText(server.entry_ipv4.map(|ip| ip.to_string())),
                                SqlArg::OptText(server.entry_ipv6.map(|ip| ip.to_string())),
                                SqlArg::Text(server.hostname.clone()),
                                SqlArg::Text(server.name.clone()),
                                SqlArg::Text(server.country_code.clone()),
                                SqlArg::Text(server.country.clone()),
                                SqlArg::Text(server.region.clone()),
                                SqlArg::Text(server.city.clone()),
                                SqlArg::Text(server.isp.clone()),
                                SqlArg::Text(server.public_key.clone()),
                                SqlArg::Bool(server.port_forward),
                                SqlArg::Bool(server.free),
                                SqlArg::Bool(server.secure_core),
                                SqlArg::Bool(server.tor),
                                SqlArg::Bool(server.stream),
                                SqlArg::Bool(server.owned),
                                SqlArg::Bool(server.dedicated),
                            ]);
                        }
                        tx.execute(
                            &format!("INSERT INTO vpn_provider_servers (account_id, {SERVER_COLUMNS}) VALUES {values}"),
                            &args,
                        )
                        .await?;
                    }
                    let categories: Vec<(String, &str)> = servers
                        .iter()
                        .flat_map(|server| {
                            let endpoint = server.endpoint();
                            let mut seen = std::collections::HashSet::new();
                            server
                                .categories
                                .iter()
                                .filter(move |category| seen.insert(category.as_str()))
                                .map(move |category| (endpoint.clone(), category.as_str()))
                        })
                        .collect();
                    for chunk in categories.chunks(max_rows_for_tx(tx, 3)) {
                        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
                        let mut args = Vec::with_capacity(chunk.len() * 3);
                        for (endpoint, category) in chunk {
                            args.extend([
                                account.clone(),
                                SqlArg::Text((*category).to_owned()),
                                SqlArg::Text(endpoint.clone()),
                            ]);
                        }
                        tx.execute(
                            &format!("INSERT INTO vpn_provider_server_categories (account_id, category, endpoint) VALUES {values}"),
                            &args,
                        )
                        .await?;
                    }
                    Ok(true)
                })
            })
            .await
        })
    }

    fn list_vpn_servers(
        &self,
        account_id: u32,
        filter: &ServerFilter,
        limit: u32,
        offset: u32,
    ) -> Result<Vec<ProviderServer>, StateError> {
        let (clause, mut args) = server_filter(account_id, filter);
        args.push(SqlArg::I64(i64::from(limit)));
        args.push(SqlArg::I64(i64::from(offset)));
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                store.read_exec(),
                &format!(
                    "SELECT {SERVER_COLUMNS} FROM vpn_provider_servers WHERE {clause} ORDER BY country, city, name, endpoint LIMIT {{}} OFFSET {{}}"
                ),
                &args,
            )
            .await?;
            let mut servers = Vec::with_capacity(rows.len());
            let mut endpoints = Vec::with_capacity(rows.len());
            for row in &rows {
                servers.push(server_row(row)?);
                endpoints.push(row.text("endpoint")?);
            }
            attach_categories(&store, account_id, &endpoints, &mut servers).await?;
            Ok(servers)
        })
    }

    fn count_vpn_servers(&self, account_id: u32, filter: &ServerFilter) -> Result<u64, StateError> {
        let (clause, args) = server_filter(account_id, filter);
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                store.read_exec(),
                &format!("SELECT COUNT(*) AS servers FROM vpn_provider_servers WHERE {clause}"),
                &args,
            )
            .await?;
            row.map_or(Ok(0), |row| {
                u64::try_from(row.i64("servers")?).map_err(error)
            })
        })
    }

    fn vpn_server_countries(&self, account_id: u32) -> Result<Vec<VpnCountryOption>, StateError> {
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                store.read_exec(),
                &format!(
                    "SELECT country, MAX(country_code) AS code, COUNT(*) AS servers FROM vpn_provider_servers WHERE account_id = {{}} AND country <> '' GROUP BY country ORDER BY country LIMIT {MAX_VPN_SERVER_OPTIONS}"
                ),
                &[SqlArg::I64(i64::from(account_id))],
            )
            .await?
            .iter()
            .map(|row| {
                Ok(VpnCountryOption {
                    name: row.text("country")?,
                    code: row.text("code")?,
                    servers: u64::try_from(row.i64("servers")?).map_err(error)?,
                })
            })
            .collect()
        })
    }

    fn vpn_server_attribute_values(
        &self,
        account_id: u32,
        attribute: ServerAttribute,
        country: Option<&str>,
    ) -> Result<Vec<VpnCityOption>, StateError> {
        let mut args = vec![SqlArg::I64(i64::from(account_id))];
        let sql = match attribute {
            ServerAttribute::Category => {
                let mut sql = String::from(
                    "SELECT c.category AS value, COUNT(*) AS servers FROM vpn_provider_server_categories c",
                );
                if let Some(country) = country {
                    sql.push_str(" JOIN vpn_provider_servers s ON s.account_id = c.account_id AND s.endpoint = c.endpoint AND s.country = {}");
                    args.insert(0, SqlArg::Text(country.to_owned()));
                }
                sql.push_str(&format!(
                    " WHERE c.account_id = {{}} GROUP BY c.category ORDER BY c.category LIMIT {MAX_VPN_SERVER_OPTIONS}"
                ));
                sql
            }
            ServerAttribute::Region | ServerAttribute::City | ServerAttribute::Isp => {
                let column = match attribute {
                    ServerAttribute::Region => "region",
                    ServerAttribute::City => "city",
                    _ => "isp",
                };
                let mut sql = format!(
                    "SELECT {column} AS value, COUNT(*) AS servers FROM vpn_provider_servers WHERE account_id = {{}} AND {column} <> ''"
                );
                if let Some(country) = country {
                    sql.push_str(" AND country = {}");
                    args.push(SqlArg::Text(country.to_owned()));
                }
                sql.push_str(&format!(
                    " GROUP BY {column} ORDER BY {column} LIMIT {MAX_VPN_SERVER_OPTIONS}"
                ));
                sql
            }
        };
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(store.read_exec(), &sql, &args)
                .await?
                .iter()
                .map(|row| {
                    Ok(VpnCityOption {
                        value: row.text("value")?,
                        servers: u64::try_from(row.i64("servers")?).map_err(error)?,
                    })
                })
                .collect()
        })
    }

    fn vpn_servers_at(
        &self,
        account_id: u32,
        endpoints: &[String],
    ) -> Result<Vec<ProviderServer>, StateError> {
        if endpoints.is_empty() {
            return Ok(Vec::new());
        }
        let endpoints = endpoints.to_vec();
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let per_chunk = max_rows_for_engine(store.engine(), 1).saturating_sub(1).max(1);
            let mut servers = Vec::with_capacity(endpoints.len());
            let mut found = Vec::with_capacity(endpoints.len());
            for chunk in endpoints.chunks(per_chunk) {
                let marks = vec!["{}"; chunk.len()].join(", ");
                let mut args = Vec::with_capacity(chunk.len() + 1);
                args.push(SqlArg::I64(i64::from(account_id)));
                args.extend(chunk.iter().cloned().map(SqlArg::Text));
                for row in SqlRuntime::fetch_all(
                    store.read_exec(),
                    &format!(
                        "SELECT {SERVER_COLUMNS} FROM vpn_provider_servers WHERE account_id = {{}} AND endpoint IN ({marks})"
                    ),
                    &args,
                )
                .await?
                {
                    servers.push(server_row(&row)?);
                    found.push(row.text("endpoint")?);
                }
            }
            attach_categories(&store, account_id, &found, &mut servers).await?;
            Ok(servers)
        })
    }

    fn vpn_proxy_links(&self, account_id: Option<u32>) -> Result<Vec<VpnProxyLink>, StateError> {
        let (clause, args) = match account_id {
            Some(id) => ("p.vpn_account_id = {}", vec![SqlArg::I64(i64::from(id))]),
            None => ("p.vpn_account_id IS NOT NULL", Vec::new()),
        };
        let store = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                store.read_exec(),
                &format!(
                    "SELECT p.id AS proxy_id, p.vpn_account_id AS account_id, p.vpn_endpoint AS endpoint, s.name AS server_name, s.hostname AS server_hostname FROM proxy_profiles p LEFT JOIN vpn_provider_servers s ON s.account_id = p.vpn_account_id AND s.endpoint = p.vpn_endpoint WHERE {clause} ORDER BY p.id"
                ),
                &args,
            )
            .await?
            .iter()
            .map(|row| {
                let name = row.opt_text("server_name")?;
                let hostname = row.opt_text("server_hostname")?;
                Ok(VpnProxyLink {
                    proxy_id: u32::try_from(row.i64("proxy_id")?).map_err(error)?,
                    account_id: u32::try_from(row.i64("account_id")?).map_err(error)?,
                    endpoint: row.text("endpoint")?,
                    server_name: match (name, hostname) {
                        (Some(name), _) if !name.is_empty() => Some(name),
                        (_, hostname) => hostname,
                    },
                })
            })
            .collect()
        })
    }
}

use std::sync::Arc;

// Fills each server's categories with one read per chunk of endpoints.
async fn attach_categories(
    store: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    account_id: u32,
    endpoints: &[String],
    servers: &mut [ProviderServer],
) -> Result<(), StateError> {
    if endpoints.is_empty() {
        return Ok(());
    }
    let mut by_endpoint: HashMap<String, Vec<String>> = HashMap::new();
    let per_chunk = max_rows_for_engine(store.engine(), 1)
        .saturating_sub(1)
        .max(1);
    for chunk in endpoints.chunks(per_chunk) {
        let marks = vec!["{}"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() + 1);
        args.push(SqlArg::I64(i64::from(account_id)));
        args.extend(chunk.iter().cloned().map(SqlArg::Text));
        for row in SqlRuntime::fetch_all(
            store.read_exec(),
            &format!(
                "SELECT endpoint, category FROM vpn_provider_server_categories WHERE account_id = {{}} AND endpoint IN ({marks}) ORDER BY category"
            ),
            &args,
        )
        .await?
        {
            by_endpoint
                .entry(row.text("endpoint")?)
                .or_default()
                .push(row.text("category")?);
        }
    }
    for (server, endpoint) in servers.iter_mut().zip(endpoints) {
        if let Some(categories) = by_endpoint.remove(endpoint) {
            server.categories = categories;
        }
    }
    Ok(())
}

// One sealed column of an account, read by its key alone. Err for an
// account that does not exist; None for an empty column.
fn sealed_column<D: NetDatabase>(
    db: &D,
    id: u32,
    column: &'static str,
) -> Result<Option<String>, StateError> {
    let store = db.borrow().datastore();
    db.borrow()
        .run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                store.read_exec(),
                &format!("SELECT {column} AS sealed FROM vpn_provider_accounts WHERE id = {{}}"),
                &[SqlArg::I64(i64::from(id))],
            )
            .await?
            .map(|row| row.opt_text("sealed"))
            .transpose()
        })?
        .ok_or_else(|| VpnProviderRefusal::AccountNotFound.into())
}
