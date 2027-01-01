// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Linked VPN provider accounts: linking, signing in again, refreshing an
// account's server list, and making proxies from its servers. A provider is
// contacted only for an account that is linked: nothing is fetched at
// start-up, and the daily refresh sleeps while no account is linked.

use crate::Database;
use crate::proxies::{
    MAX_PROXY_PROFILES, NetworkRefusal, ProxiesPersistenceQueries, ProxyProfile, ProxyRuntime,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
pub use weaver_server_composition::vpn_providers::*;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::error::VpnStoreFault;
use weaver_server_db::persistence::store_fault::StoreFault;

// How often a linked account's list is read again.
pub const REFRESH_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

// Which part of taking saved proxies failed.
#[derive(Debug, thiserror::Error)]
pub enum RoutesNotReloaded {
    #[error("{0}")]
    Routes(crate::proxies::ReloadError),
    #[error("{0}")]
    Usenet(crate::SchedulerError),
}

// What happens to the routes after the service saved proxies: they reload,
// and the usenet connections that go through a changed proxy are rebuilt.
pub trait ProxiesChanged: Send + Sync {
    fn proxies_changed(
        &self,
        ids: Vec<u32>,
    ) -> Pin<Box<dyn Future<Output = Result<(), RoutesNotReloaded>> + Send + '_>>;
}

// The server's: reload the routes, and rebuild the usenet connections when
// a server's route goes through one of the proxies.
pub struct ReloadRoutes {
    pub handle: crate::SchedulerHandle,
    pub config: crate::settings::SharedConfig,
}

impl ProxiesChanged for ReloadRoutes {
    fn proxies_changed(
        &self,
        ids: Vec<u32>,
    ) -> Pin<Box<dyn Future<Output = Result<(), RoutesNotReloaded>> + Send + '_>> {
        Box::pin(async move {
            let Some(runtime) = self.handle.proxy_runtime() else {
                return Ok(());
            };
            runtime.reload().await.map_err(RoutesNotReloaded::Routes)?;
            let feeds_servers = ids.iter().any(|id| runtime.network.feeds_servers(*id));
            if feeds_servers && self.handle.server_transfer_policy().is_some() {
                crate::runtime::rebuild_nntp_from_config(&self.config, &self.handle)
                    .await
                    .map_err(RoutesNotReloaded::Usenet)?;
            }
            Ok(())
        })
    }
}

// How a link or a sign-in ended.
#[derive(Debug, Clone, PartialEq)]
pub enum SignInStep {
    Done(VpnAccount),
    TotpRequired,
    VerificationRequired {
        url: String,
        token: String,
        methods: Vec<VerificationMethod>,
    },
}

// What a refresh found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshReport {
    pub account: VpnAccount,
    // The list differed from the stored one.
    pub changed: bool,
    // Proxies whose server moved address or changed key, now updated.
    pub updated_proxies: Vec<u32>,
}

#[derive(Clone)]
pub struct VpnAccountsService {
    inner: Arc<Inner>,
}

struct Inner {
    db: Database,
    proxies: Arc<ProxyRuntime>,
    registry: VpnProviderRegistry,
    http: Arc<dyn ProviderHttp>,
    changed: Arc<dyn ProxiesChanged>,
    // Rung when an account is linked, so the daily refresh starts.
    wake: Notify,
    // When each account's list was last read, in this run. Not stored: a
    // restart starts every account's day afresh rather than fetching.
    checked: Mutex<HashMap<u32, tokio::time::Instant>>,
    // When each account's list was last read successfully, in this run, as
    // wall-clock milliseconds for the operator.
    refreshed_ms: Mutex<HashMap<u32, i64>>,
    // One refresh at a time per instance.
    refreshing: tokio::sync::Mutex<()>,
    // The highest id unlinked in this run: no account linked later takes
    // an id at or below it, so a refresh or sign-in still under way for an
    // account that went finds no account, never another's.
    unlinked: AtomicU32,
}

fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

fn refused(refusal: VpnProviderRefusal) -> StateError {
    refusal.into()
}

async fn blocking<T: Send + 'static>(
    task: impl FnOnce() -> Result<T, StateError> + Send + 'static,
) -> Result<T, StateError> {
    tokio::task::spawn_blocking(task)
        .await
        .map_err(StateError::TaskEnded)?
}

impl VpnAccountsService {
    pub fn new(
        db: Database,
        proxies: Arc<ProxyRuntime>,
        registry: VpnProviderRegistry,
        http: Arc<dyn ProviderHttp>,
        changed: Arc<dyn ProxiesChanged>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                db,
                proxies,
                registry,
                http,
                changed,
                wake: Notify::new(),
                checked: Mutex::default(),
                refreshed_ms: Mutex::default(),
                refreshing: tokio::sync::Mutex::new(()),
                unlinked: AtomicU32::new(0),
            }),
        }
    }

    // The server's: the providers Weaver ships, reached on the Outbound route.
    pub fn for_server(
        db: Database,
        proxies: Arc<ProxyRuntime>,
        handle: crate::SchedulerHandle,
        config: crate::settings::SharedConfig,
    ) -> Self {
        let http = Arc::new(RoutedProviderHttp {
            runtime: proxies.clone(),
        });
        Self::new(
            db,
            proxies,
            VpnProviderRegistry::builtin(),
            http,
            Arc::new(ReloadRoutes { handle, config }),
        )
    }

    pub fn registry(&self) -> &VpnProviderRegistry {
        &self.inner.registry
    }

    pub fn db(&self) -> &Database {
        &self.inner.db
    }

    // Links an account of `provider`: the pasted configuration's tunnel,
    // and a sign-in for a provider that has one. The list is read before
    // anything is stored, so an account that cannot list is not kept.
    pub async fn link(
        &self,
        provider: BuiltinProvider,
        label: &str,
        tunnel: AccountTunnel,
        sign_in: Option<SignInRequest>,
    ) -> Result<SignInStep, StateError> {
        let provider = self
            .inner
            .registry
            .require(provider)
            .map_err(refused)?
            .clone();
        let descriptor = provider.descriptor();
        let label = account_label(label, descriptor)?;
        tunnel.validate(&descriptor.wireguard)?;
        let session = match (descriptor.sign_in, sign_in) {
            (SignInKind::None, None) => None,
            (SignInKind::None, Some(_)) => {
                return Err(refused(VpnProviderRefusal::SignInNotSupported));
            }
            (SignInKind::EmailPassword, None) => {
                return Err(refused(VpnProviderRefusal::CredentialsMissing));
            }
            (SignInKind::EmailPassword, Some(request)) => {
                match provider.sign_in(self.inner.http.as_ref(), request).await? {
                    SignInOutcome::Session(session) => Some(session),
                    SignInOutcome::TotpRequired => return Ok(SignInStep::TotpRequired),
                    SignInOutcome::VerificationRequired {
                        url,
                        token,
                        methods,
                    } => {
                        return Ok(SignInStep::VerificationRequired {
                            url,
                            token,
                            methods,
                        });
                    }
                }
            }
        };
        let servers = provider
            .fetch_servers(self.inner.http.as_ref(), session.as_ref())
            .await?;
        let db = self.inner.db.clone();
        let provider_id = descriptor.id;
        let after = self.inner.unlinked.load(Ordering::Acquire);
        let account = blocking(move || {
            let now = now_ms();
            let account =
                db.insert_vpn_account(provider_id, &label, session.as_ref(), &tunnel, after, now)?;
            db.replace_vpn_servers(account.id, &servers, now)?;
            Ok(db.vpn_account(account.id)?.unwrap_or(account))
        })
        .await?;
        self.mark_checked(account.id);
        self.mark_refreshed(account.id);
        self.inner.wake.notify_one();
        Ok(SignInStep::Done(account))
    }

    // Signs an account in again, then reads its list.
    pub async fn sign_in_again(
        &self,
        account_id: u32,
        request: SignInRequest,
    ) -> Result<SignInStep, StateError> {
        let account = self.account(account_id).await?;
        let provider = self
            .inner
            .registry
            .require(account.provider)
            .map_err(refused)?
            .clone();
        if provider.descriptor().sign_in == SignInKind::None {
            return Err(refused(VpnProviderRefusal::SignInNotSupported));
        }
        let session = match provider.sign_in(self.inner.http.as_ref(), request).await? {
            SignInOutcome::Session(session) => session,
            SignInOutcome::TotpRequired => return Ok(SignInStep::TotpRequired),
            SignInOutcome::VerificationRequired {
                url,
                token,
                methods,
            } => {
                return Ok(SignInStep::VerificationRequired {
                    url,
                    token,
                    methods,
                });
            }
        };
        let db = self.inner.db.clone();
        {
            // A refresh still out on the old session ends first, so its
            // rejection cannot mark the account after the new one is stored.
            let _one = self.inner.refreshing.lock().await;
            blocking(move || db.update_vpn_account_session(account_id, &session)).await?;
        }
        self.inner.wake.notify_one();
        Ok(SignInStep::Done(self.refresh(account_id).await?.account))
    }

    // Reads the account's list again and stores it when it changed. A proxy
    // made from a server that moved address or changed key is updated
    // through the normal save, with a new revision. A proxy whose server is
    // no longer listed is left as it is.
    pub async fn refresh(&self, account_id: u32) -> Result<RefreshReport, StateError> {
        let _one = self.inner.refreshing.lock().await;
        let account = self.account(account_id).await?;
        if account.state == VpnAccountState::NeedsSignIn {
            return Err(refused(VpnProviderRefusal::AccountNeedsSignIn));
        }
        let provider = self
            .inner
            .registry
            .require(account.provider)
            .map_err(refused)?
            .clone();
        let db = self.inner.db.clone();
        let session = blocking(move || db.vpn_account_session(account_id)).await?;
        let needs_session = provider.descriptor().sign_in != SignInKind::None;
        let fetched = if needs_session && session.is_none() {
            Err(VpnProviderRefusal::SessionRejected)
        } else {
            provider
                .fetch_servers(self.inner.http.as_ref(), session.as_ref())
                .await
        };
        let servers = match fetched {
            Ok(servers) => servers,
            Err(VpnProviderRefusal::SessionRejected) => {
                let db = self.inner.db.clone();
                blocking(move || db.mark_vpn_account_needs_sign_in(account_id)).await?;
                return Err(refused(VpnProviderRefusal::SessionRejected));
            }
            Err(refusal) => return Err(refused(refusal)),
        };
        self.mark_checked(account_id);
        self.mark_refreshed(account_id);
        let updated_proxies = self.follow_servers(account_id, &servers).await?;
        let db = self.inner.db.clone();
        let (changed, account) = blocking(move || {
            let changed = db.replace_vpn_servers(account_id, &servers, now_ms())?;
            let account = db
                .vpn_account(account_id)?
                .ok_or_else(|| refused(VpnProviderRefusal::AccountNotFound))?;
            Ok((changed, account))
        })
        .await?;
        Ok(RefreshReport {
            account,
            changed,
            updated_proxies,
        })
    }

    // Moves each proxy made from the account's servers to its server's
    // current address and key. A server is found by its endpoint, or, when
    // the provider moved it, by the hostname it was stored with.
    async fn follow_servers(
        &self,
        account_id: u32,
        servers: &[ProviderServer],
    ) -> Result<Vec<u32>, StateError> {
        let _guard = self.inner.proxies.mutations.lock().await;
        let db = self.inner.db.clone();
        let (links, stored, profiles) = blocking(move || {
            let links = db.vpn_proxy_links(Some(account_id))?;
            if links.is_empty() {
                return Ok((links, Vec::new(), Vec::new()));
            }
            let endpoints: Vec<String> = links.iter().map(|link| link.endpoint.clone()).collect();
            let stored = db.vpn_servers_at(account_id, &endpoints)?;
            Ok((links, stored, db.list_proxy_profiles()?))
        })
        .await?;
        if links.is_empty() {
            return Ok(Vec::new());
        }
        let by_endpoint: HashMap<String, &ProviderServer> = servers
            .iter()
            .map(|server| (server.endpoint(), server))
            .collect();
        let mut by_hostname: HashMap<&str, Option<&ProviderServer>> = HashMap::new();
        for server in servers.iter().filter(|server| !server.hostname.is_empty()) {
            by_hostname
                .entry(server.hostname.as_str())
                .and_modify(|seen| *seen = None)
                .or_insert(Some(server));
        }
        let stored_hostname: HashMap<String, String> = stored
            .into_iter()
            .map(|server| (server.endpoint(), server.hostname))
            .collect();
        let profiles: HashMap<u32, ProxyProfile> = profiles
            .into_iter()
            .map(|profile| (profile.id, profile))
            .collect();
        let mut updates = Vec::new();
        for link in links {
            let current = by_endpoint.get(&link.endpoint).copied().or_else(|| {
                stored_hostname
                    .get(&link.endpoint)
                    .and_then(|hostname| by_hostname.get(hostname.as_str()).copied().flatten())
            });
            let (Some(server), Some(existing)) = (current, profiles.get(&link.proxy_id)) else {
                continue;
            };
            let endpoint = server.endpoint();
            let mut profile = existing.clone();
            profile.host = endpoint.clone();
            profile.peer_public_key = Some(server.public_key.clone());
            if profile.host == existing.host
                && profile.peer_public_key == existing.peer_public_key
                && endpoint == link.endpoint
            {
                continue;
            }
            let Some(revision) = profile.saved_revision(Some(existing)) else {
                continue;
            };
            profile.revision = revision;
            updates.push((profile, endpoint));
        }
        if updates.is_empty() {
            return Ok(Vec::new());
        }
        let db = self.inner.db.clone();
        let saved = blocking(move || db.save_vpn_proxy_profiles(account_id, updates)).await?;
        let ids: Vec<u32> = saved.iter().map(|profile| profile.id).collect();
        self.inner
            .changed
            .proxies_changed(ids.clone())
            .await
            .map_err(|error| StateError::Database(StoreFault::Routes(Box::new(error))))?;
        Ok(ids)
    }

    // Unlinks the account: its servers go, and its proxies stay, no longer
    // linked to it.
    pub async fn unlink(&self, account_id: u32) -> Result<(), StateError> {
        // Said before it goes: a link racing the delete sees it.
        self.inner.unlinked.fetch_max(account_id, Ordering::AcqRel);
        let db = self.inner.db.clone();
        blocking(move || db.delete_vpn_account(account_id)).await?;
        self.inner
            .checked
            .lock()
            .expect("checked accounts")
            .remove(&account_id);
        self.inner
            .refreshed_ms
            .lock()
            .expect("refreshed accounts")
            .remove(&account_id);
        Ok(())
    }

    // Makes one WireGuard proxy per chosen server, with the account's
    // tunnel and the editor's defaults, saved together.
    pub async fn create_proxies(
        &self,
        account_id: u32,
        endpoints: Vec<String>,
    ) -> Result<Vec<ProxyProfile>, StateError> {
        let unique: HashSet<&String> = endpoints.iter().collect();
        if endpoints.is_empty()
            || endpoints.len() > MAX_VPN_SERVERS_PER_CREATE
            || unique.len() != endpoints.len()
        {
            return Err(refused(VpnProviderRefusal::ServerSelectionInvalid));
        }
        let account = self.account(account_id).await?;
        let descriptor = self
            .inner
            .registry
            .require(account.provider)
            .map_err(refused)?
            .descriptor();
        let _guard = self.inner.proxies.mutations.lock().await;
        let db = self.inner.db.clone();
        let saved = blocking(move || {
            let tunnel = db
                .vpn_account_tunnel(account_id)?
                .ok_or_else(|| StateError::from(VpnStoreFault::TunnelUnreadable))?;
            let servers: HashMap<String, ProviderServer> = db
                .vpn_servers_at(account_id, &endpoints)?
                .into_iter()
                .map(|server| (server.endpoint(), server))
                .collect();
            let profiles = db.list_proxy_profiles()?;
            if profiles.len() + endpoints.len() > MAX_PROXY_PROFILES {
                return Err(NetworkRefusal::ProxyLimitReached.into());
            }
            let mut next_id = profiles.iter().map(|profile| profile.id).max().unwrap_or(0);
            let mut names: Vec<String> = profiles
                .iter()
                .map(|profile| profile.name.clone())
                .collect();
            let mut made = Vec::with_capacity(endpoints.len());
            for endpoint in &endpoints {
                let server = servers
                    .get(endpoint)
                    .ok_or_else(|| refused(VpnProviderRefusal::ServerNotFound))?;
                next_id = next_id.checked_add(1).ok_or(StateError::Network(
                    weaver_server_db::persistence::NetworkStoreFault::ProxyIdsExhausted,
                ))?;
                let name =
                    unique_proxy_name(server.display_name(), names.iter().map(String::as_str));
                names.push(name.clone());
                let profile =
                    proxy_from_server(next_id, name, server, &tunnel, &descriptor.wireguard);
                made.push((profile, endpoint.clone()));
            }
            db.save_vpn_proxy_profiles(account_id, made)
        })
        .await?;
        let ids = saved.iter().map(|profile| profile.id).collect();
        self.inner
            .changed
            .proxies_changed(ids)
            .await
            .map_err(|error| StateError::Database(StoreFault::Routes(Box::new(error))))?;
        Ok(saved)
    }

    async fn account(&self, account_id: u32) -> Result<VpnAccount, StateError> {
        let db = self.inner.db.clone();
        blocking(move || db.vpn_account(account_id))
            .await?
            .ok_or_else(|| refused(VpnProviderRefusal::AccountNotFound))
    }

    fn mark_checked(&self, account_id: u32) {
        self.inner
            .checked
            .lock()
            .expect("checked accounts")
            .insert(account_id, tokio::time::Instant::now());
    }

    fn mark_refreshed(&self, account_id: u32) {
        self.inner
            .refreshed_ms
            .lock()
            .expect("refreshed accounts")
            .insert(account_id, now_ms());
    }

    // When the account's list was last read successfully in this run.
    pub fn last_refreshed_ms(&self, account_id: u32) -> Option<i64> {
        self.inner
            .refreshed_ms
            .lock()
            .expect("refreshed accounts")
            .get(&account_id)
            .copied()
    }

    // Refreshes every linked account whose day is up, and returns when the
    // next one is due; none when no account is linked.
    pub async fn refresh_due(&self) -> Option<tokio::time::Instant> {
        let db = self.inner.db.clone();
        let accounts = match blocking(move || db.list_vpn_accounts()).await {
            Ok(accounts) => accounts,
            Err(error) => {
                tracing::warn!(%error, "could not read the VPN provider accounts");
                return Some(tokio::time::Instant::now() + REFRESH_INTERVAL);
            }
        };
        let linked: Vec<VpnAccount> = accounts
            .into_iter()
            .filter(|account| account.state == VpnAccountState::Linked)
            .collect();
        if linked.is_empty() {
            return None;
        }
        let now = tokio::time::Instant::now();
        let mut next = now + REFRESH_INTERVAL;
        for account in linked {
            // An account first seen in this run starts its day now: start-up
            // contacts no provider.
            let checked = *self
                .inner
                .checked
                .lock()
                .expect("checked accounts")
                .entry(account.id)
                .or_insert(now);
            let due = checked + REFRESH_INTERVAL;
            if due > now {
                next = next.min(due);
                continue;
            }
            if let Err(error) = self.refresh(account.id).await {
                // A failed read waits a day, as a successful one does; the
                // operator can refresh at once.
                tracing::warn!(account = account.id, provider = account.provider.as_str(), %error, "VPN provider list refresh failed");
                self.mark_checked(account.id);
            }
        }
        Some(next)
    }

    // The daily refresh. With no linked account it waits for one to be
    // linked and contacts nothing.
    pub fn start_background_loop(&self) -> JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move {
            loop {
                let wake = service.inner.wake.notified();
                tokio::pin!(wake);
                wake.as_mut().enable();
                match service.refresh_due().await {
                    None => wake.await,
                    Some(next) => {
                        tokio::select! {
                            () = tokio::time::sleep_until(next) => {}
                            () = wake => {}
                        }
                    }
                }
            }
        })
    }
}

fn account_label(label: &str, descriptor: &ProviderDescriptor) -> Result<String, StateError> {
    let label = label.trim();
    let label = if label.is_empty() {
        descriptor.name
    } else {
        label
    };
    if label.chars().count() > MAX_VPN_ACCOUNT_LABEL {
        return Err(refused(VpnProviderRefusal::AccountLabelLength));
    }
    Ok(label.to_owned())
}

#[cfg(test)]
mod tests;
