// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Linked VPN provider accounts: linking, signing in again, refreshing an
// account's server list, and making proxies from its servers. A provider is
// contacted only for an account that is linked: nothing is fetched at
// start-up, and the daily refresh sleeps while no account is linked.

use crate::Database;
use crate::proxies::route_health::FailingProxy;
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

// How soon after a failing proxy was given a new key it may be given another:
// this at first, twice as long after each try that did not mend it, and this
// at most. One that worked since starts over at the first.
pub const MEND_AGAIN_FIRST: Duration = Duration::from_secs(5 * 60);
pub const MEND_AGAIN_MOST: Duration = Duration::from_secs(60 * 60);

// The last try at a failing proxy.
#[derive(Debug, Clone, Copy)]
struct Mend {
    at: tokio::time::Instant,
    // How many tries in a row have not mended it, this one counted.
    tries: u32,
    // The failure it was for.
    failure: std::time::Instant,
}

impl Mend {
    // When the next try may come.
    fn next(&self) -> tokio::time::Instant {
        let doubled = 1 << self.tries.saturating_sub(1).min(8);
        self.at + (MEND_AGAIN_FIRST * doubled).min(MEND_AGAIN_MOST)
    }
}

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
    // Proxies whose server moved address or changed key, or that were given
    // a new key of their own, now updated.
    pub updated_proxies: Vec<u32>,
}

// What new proxies reach their servers with.
enum NewTunnels {
    // The account's own tunnel, each of them.
    Account(AccountTunnel),
    // A tunnel of its own each, by its server's endpoint.
    Registered(HashMap<String, RegisteredTunnel>),
}

// An account's list as just read and stored.
struct ListRead {
    provider: Arc<dyn VpnProvider>,
    session: Option<SessionBlob>,
    servers: Vec<ProviderServer>,
    report: RefreshReport,
}

// Which linked account gives each proxy its keys, by the proxy's id: only
// proxies of accounts that are linked, at a provider that registers keys.
type Registering = Arc<HashMap<u32, u32>>;

// `Registering` as last read, and none once an account or a link changed.
#[derive(Default)]
struct RegisteringRead {
    known: Option<Registering>,
    // Counts the changes, so a read one overtook is not kept.
    changes: u64,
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
    // Kept so that a proxy failing asks the database nothing.
    registering: Mutex<RegisteringRead>,
    #[cfg(test)]
    registering_reads: std::sync::atomic::AtomicUsize,
    // When each account's list was last read, in this run. Not stored: a
    // restart starts every account's day afresh rather than fetching.
    checked: Mutex<HashMap<u32, tokio::time::Instant>>,
    // When each account's list was last read successfully, in this run, as
    // wall-clock milliseconds for the operator.
    refreshed_ms: Mutex<HashMap<u32, i64>>,
    // Each failing proxy's last try, by its id. Not stored: a restart tries
    // again at once.
    mends: Mutex<HashMap<u32, Mend>>,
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
                registering: Mutex::default(),
                #[cfg(test)]
                registering_reads: Default::default(),
                checked: Mutex::default(),
                refreshed_ms: Mutex::default(),
                mends: Mutex::default(),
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

    // Links an account of `provider`: the pasted configuration's tunnel, for
    // a provider whose proxies take theirs from one, and a sign-in for a
    // provider that has one. The list is read before anything is stored, so
    // an account that cannot list is not kept.
    pub async fn link(
        &self,
        provider: BuiltinProvider,
        label: &str,
        tunnel: impl Into<Option<AccountTunnel>>,
        sign_in: Option<SignInRequest>,
    ) -> Result<SignInStep, StateError> {
        let tunnel = tunnel.into();
        let provider = self
            .inner
            .registry
            .require(provider)
            .map_err(refused)?
            .clone();
        let descriptor = provider.descriptor();
        let label = account_label(label, descriptor)?;
        let tunnel = match (descriptor.tunnel, tunnel) {
            (TunnelSource::Configuration, Some(tunnel)) => {
                tunnel.validate(&descriptor.wireguard)?;
                Some(tunnel)
            }
            (TunnelSource::Configuration, None) => {
                return Err(refused(VpnProviderRefusal::ConfigurationMissing));
            }
            (TunnelSource::Registered, None) => None,
            (TunnelSource::Registered, Some(_)) => {
                return Err(refused(VpnProviderRefusal::ConfigurationNotTaken));
            }
        };
        let session = match (descriptor.sign_in, sign_in) {
            (SignInKind::None, None) => None,
            (SignInKind::None, Some(_)) => {
                return Err(refused(VpnProviderRefusal::SignInNotSupported));
            }
            (SignInKind::EmailPassword | SignInKind::UsernamePassword, None) => {
                return Err(refused(VpnProviderRefusal::CredentialsMissing));
            }
            (SignInKind::EmailPassword | SignInKind::UsernamePassword, Some(request)) => {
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
            let account = db.insert_vpn_account(
                provider_id,
                &label,
                session.as_ref(),
                tunnel.as_ref(),
                after,
                now,
            )?;
            db.replace_vpn_servers(account.id, &servers, now)?;
            Ok(db.vpn_account(account.id)?.unwrap_or(account))
        })
        .await?;
        self.mark_checked(account.id);
        self.mark_refreshed(account.id);
        self.registering_changed();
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
        self.registering_changed();
        self.inner.wake.notify_one();
        Ok(SignInStep::Done(self.refresh(account_id).await?.account))
    }

    // The operator's refresh: reads the account's list again, and gives each
    // proxy of a provider that registers keys a new one where its server is
    // still listed. A new key ends the proxy's connections.
    pub async fn refresh(&self, account_id: u32) -> Result<RefreshReport, StateError> {
        let _one = self.inner.refreshing.lock().await;
        let ListRead {
            provider,
            session,
            servers,
            mut report,
        } = self.read_list(account_id).await?;
        match provider.descriptor().tunnel {
            TunnelSource::Configuration => {}
            TunnelSource::Registered => {
                let listed: HashSet<String> =
                    servers.iter().map(ProviderServer::endpoint).collect();
                let chosen = |link: &VpnProxyLink| listed.contains(&link.endpoint);
                let (renewed, unrenewed) = self
                    .renew_tunnels(account_id, provider.as_ref(), session.as_ref(), chosen)
                    .await?;
                // What was renewed is saved; a proxy left on its old key is
                // told.
                if let Some(refusal) = unrenewed {
                    return Err(refused(refusal));
                }
                report.updated_proxies = renewed;
            }
        }
        Ok(report)
    }

    // Reads the account's list again, its session renewed first where it is
    // due, and stores it when it changed. A proxy made from a server that
    // moved address or changed key is updated through the normal save, with
    // a new revision. One whose server is no longer listed is left as it is,
    // and no key is registered. The caller holds `refreshing`.
    async fn read_list(&self, account_id: u32) -> Result<ListRead, StateError> {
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
        let session = self.session(account_id, provider.as_ref()).await?;
        let servers = match provider
            .fetch_servers(self.inner.http.as_ref(), session.as_ref())
            .await
        {
            Ok(servers) => servers,
            Err(refusal) => return Err(self.failed(account_id, refusal).await),
        };
        self.mark_checked(account_id);
        self.mark_refreshed(account_id);
        let updated_proxies = match provider.descriptor().tunnel {
            TunnelSource::Configuration => self.follow_servers(account_id, &servers).await?,
            // A listed region says nothing of where a proxy's key is.
            TunnelSource::Registered => Vec::new(),
        };
        let db = self.inner.db.clone();
        let (changed, account, servers) = blocking(move || {
            let changed = db.replace_vpn_servers(account_id, &servers, now_ms())?;
            let account = db
                .vpn_account(account_id)?
                .ok_or_else(|| refused(VpnProviderRefusal::AccountNotFound))?;
            Ok((changed, account, servers))
        })
        .await?;
        Ok(ListRead {
            provider,
            session,
            servers,
            report: RefreshReport {
                account,
                changed,
                updated_proxies,
            },
        })
    }

    // The account's session, renewed first where its provider says so; none
    // for a provider with no sign-in. The caller holds `refreshing`.
    async fn session(
        &self,
        account_id: u32,
        provider: &dyn VpnProvider,
    ) -> Result<Option<SessionBlob>, StateError> {
        let db = self.inner.db.clone();
        let Some(session) = blocking(move || db.vpn_account_session(account_id)).await? else {
            return match provider.descriptor().sign_in {
                SignInKind::None => Ok(None),
                SignInKind::EmailPassword | SignInKind::UsernamePassword => Err(self
                    .failed(account_id, VpnProviderRefusal::SessionRejected)
                    .await),
            };
        };
        let (replaced, refusal) = match provider
            .renew_session(self.inner.http.as_ref(), &session)
            .await
        {
            Renewal::Serves => (None, None),
            Renewal::Replaced(renewed) => (Some(renewed), None),
            Renewal::Refused { replaced, refusal } => (replaced, Some(refusal)),
        };
        if let Some(renewed) = replaced.clone() {
            let db = self.inner.db.clone();
            blocking(move || db.update_vpn_account_session(account_id, &renewed)).await?;
        }
        match refusal {
            Some(refusal) => Err(self.failed(account_id, refusal).await),
            None => Ok(Some(replaced.unwrap_or(session))),
        }
    }

    // The error for `refusal`, once an account whose session the provider
    // rejected is marked as needing to sign in.
    async fn failed(&self, account_id: u32, refusal: VpnProviderRefusal) -> StateError {
        if refusal == VpnProviderRefusal::SessionRejected {
            let db = self.inner.db.clone();
            let marked = blocking(move || db.mark_vpn_account_needs_sign_in(account_id)).await;
            self.registering_changed();
            if let Err(error) = marked {
                return error;
            }
        }
        refused(refusal)
    }

    // Gives a key registered now to each proxy `chosen` among those made from
    // the account's servers, and returns the proxies updated and why one that
    // should have been was not. The provider is asked with no lock on the
    // proxies held, and the keys go on the proxies as they are saved by then.
    // The caller holds `refreshing`.
    async fn renew_tunnels(
        &self,
        account_id: u32,
        provider: &dyn VpnProvider,
        session: Option<&SessionBlob>,
        chosen: impl Fn(&VpnProxyLink) -> bool + Send,
    ) -> Result<(Vec<u32>, Option<VpnProviderRefusal>), StateError> {
        let (links, profiles) = self.linked_proxies(account_id).await?;
        let (ids, requests): (Vec<u32>, Vec<TunnelRequest>) = links
            .into_iter()
            .filter(|link| chosen(link))
            .map(|link| {
                let request = TunnelRequest {
                    current_host: profiles
                        .get(&link.proxy_id)
                        .map(|profile| profile.host.clone()),
                    endpoint: link.endpoint,
                };
                (link.proxy_id, request)
            })
            .unzip();
        if ids.is_empty() {
            return Ok((Vec::new(), None));
        }
        let answers = match provider
            .register_tunnels(self.inner.http.as_ref(), session, &requests)
            .await
        {
            Ok(answers) => answers,
            Err(refusal) => return Err(self.failed(account_id, refusal).await),
        };
        let mut unrenewed = None;
        let mut registered = HashMap::with_capacity(ids.len());
        for (id, answer) in ids.into_iter().zip(answers) {
            match answer {
                Ok(tunnel) => {
                    registered.insert(id, tunnel);
                }
                Err(refusal) => {
                    tracing::warn!(account = account_id, proxy = id, %refusal, "could not renew a VPN proxy's key");
                    unrenewed.get_or_insert(refusal);
                }
            }
        }
        if registered.is_empty() {
            return Ok((Vec::new(), unrenewed));
        }

        let _guard = self.inner.proxies.mutations.lock().await;
        // Read again: a proxy may have been edited or deleted meanwhile.
        let (links, mut profiles) = self.linked_proxies(account_id).await?;
        let mut updates = Vec::with_capacity(registered.len());
        for link in links {
            let (Some(tunnel), Some(existing)) = (
                registered.remove(&link.proxy_id),
                profiles.remove(&link.proxy_id),
            ) else {
                continue;
            };
            let mut profile = existing.clone();
            tunnel.apply(&mut profile);
            let Some(revision) = profile.saved_revision(Some(&existing)) else {
                continue;
            };
            profile.revision = revision;
            updates.push((profile, link.endpoint));
        }
        Ok((self.save_linked(account_id, updates).await?, unrenewed))
    }

    // The links to the account's servers, and the proxies by id.
    async fn linked_proxies(
        &self,
        account_id: u32,
    ) -> Result<(Vec<VpnProxyLink>, HashMap<u32, ProxyProfile>), StateError> {
        let db = self.inner.db.clone();
        blocking(move || {
            let links = db.vpn_proxy_links(Some(account_id))?;
            if links.is_empty() {
                return Ok((links, HashMap::new()));
            }
            let profiles = db.list_proxy_profiles()?;
            Ok((
                links,
                profiles
                    .into_iter()
                    .map(|profile| (profile.id, profile))
                    .collect(),
            ))
        })
        .await
    }

    // Saves changed proxies of the account together, reloads the routes, and
    // returns their ids. The caller holds the proxies' `mutations`.
    async fn save_linked(
        &self,
        account_id: u32,
        updates: Vec<(ProxyProfile, String)>,
    ) -> Result<Vec<u32>, StateError> {
        if updates.is_empty() {
            return Ok(Vec::new());
        }
        let db = self.inner.db.clone();
        let saved = blocking(move || db.save_vpn_proxy_profiles(account_id, updates)).await;
        self.registering_changed();
        let saved = saved?;
        let ids: Vec<u32> = saved.iter().map(|profile| profile.id).collect();
        self.inner
            .changed
            .proxies_changed(ids.clone())
            .await
            .map_err(|error| StateError::Database(StoreFault::Routes(Box::new(error))))?;
        Ok(ids)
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
        self.save_linked(account_id, updates).await
    }

    // Unlinks the account: its servers go, and its proxies stay, no longer
    // linked to it.
    pub async fn unlink(&self, account_id: u32) -> Result<(), StateError> {
        // Said before it goes: a link racing the delete sees it.
        self.inner.unlinked.fetch_max(account_id, Ordering::AcqRel);
        let db = self.inner.db.clone();
        let deleted = blocking(move || db.delete_vpn_account(account_id)).await;
        self.registering_changed();
        deleted?;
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
    // tunnel, or a key registered at the server where the provider takes
    // them, and the editor's defaults, saved together.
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
        let provider = self
            .inner
            .registry
            .require(account.provider)
            .map_err(refused)?
            .clone();
        let descriptor = provider.descriptor();
        let mut tunnels = match descriptor.tunnel {
            TunnelSource::Configuration => {
                let db = self.inner.db.clone();
                let tunnel = blocking(move || db.vpn_account_tunnel(account_id)).await?;
                NewTunnels::Account(
                    tunnel.ok_or_else(|| StateError::from(VpnStoreFault::TunnelUnreadable))?,
                )
            }
            TunnelSource::Registered => NewTunnels::Registered(
                self.register_new(&account, provider.as_ref(), &endpoints)
                    .await?,
            ),
        };
        let _guard = self.inner.proxies.mutations.lock().await;
        let db = self.inner.db.clone();
        let saved = blocking(move || {
            let (servers, profiles) = selection(&db, account_id, &endpoints)?;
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
                let profile = match &mut tunnels {
                    NewTunnels::Account(tunnel) => {
                        proxy_from_server(next_id, name, server, tunnel, &descriptor.wireguard)
                    }
                    NewTunnels::Registered(registered) => registered
                        .remove(endpoint)
                        .ok_or_else(|| refused(VpnProviderRefusal::BadResponse))?
                        .into_proxy(next_id, name),
                };
                made.push((profile, endpoint.clone()));
            }
            db.save_vpn_proxy_profiles(account_id, made)
        })
        .await;
        self.registering_changed();
        let saved = saved?;
        let ids = saved.iter().map(|profile| profile.id).collect();
        self.inner
            .changed
            .proxies_changed(ids)
            .await
            .map_err(|error| StateError::Database(StoreFault::Routes(Box::new(error))))?;
        Ok(saved)
    }

    // A key registered for each chosen server, by its endpoint: all or none.
    // The choice is checked first, so one that cannot be saved asks nothing.
    async fn register_new(
        &self,
        account: &VpnAccount,
        provider: &dyn VpnProvider,
        endpoints: &[String],
    ) -> Result<HashMap<String, RegisteredTunnel>, StateError> {
        let _one = self.inner.refreshing.lock().await;
        let account_id = account.id;
        if self.account(account_id).await?.state == VpnAccountState::NeedsSignIn {
            return Err(refused(VpnProviderRefusal::AccountNeedsSignIn));
        }
        let db = self.inner.db.clone();
        let chosen = endpoints.to_vec();
        blocking(move || selection(&db, account_id, &chosen).map(drop)).await?;
        let session = self.session(account_id, provider).await?;
        let requests: Vec<TunnelRequest> = endpoints
            .iter()
            .map(|endpoint| TunnelRequest {
                endpoint: endpoint.clone(),
                current_host: None,
            })
            .collect();
        let answers = match provider
            .register_tunnels(self.inner.http.as_ref(), session.as_ref(), &requests)
            .await
        {
            Ok(answers) => answers,
            Err(refusal) => return Err(self.failed(account_id, refusal).await),
        };
        endpoints
            .iter()
            .cloned()
            .zip(answers)
            .map(|(endpoint, answer)| Ok((endpoint, answer.map_err(refused)?)))
            .collect()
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

    // Reads the list of every linked account whose day is up, and returns
    // when the next one is due; none when no account is linked. It registers
    // no key: a proxy that needs one fails, and is given it then.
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
            let read = {
                let _one = self.inner.refreshing.lock().await;
                self.read_list(account.id).await
            };
            if let Err(error) = read {
                // A failed read waits a day, as a successful one does; the
                // operator can refresh at once.
                tracing::warn!(account = account.id, provider = account.provider.as_str(), %error, "VPN provider list refresh failed");
                self.mark_checked(account.id);
            }
        }
        Some(next)
    }

    // An account or a proxy's link changed: what was read is asked again.
    fn registering_changed(&self) {
        let mut read = self.inner.registering.lock().expect("registering proxies");
        read.changes += 1;
        read.known = None;
    }

    // Which account gives each proxy its keys, as the database says now.
    async fn read_registering(&self) -> Result<Registering, StateError> {
        #[cfg(test)]
        self.inner.registering_reads.fetch_add(1, Ordering::SeqCst);
        let changes = self
            .inner
            .registering
            .lock()
            .expect("registering proxies")
            .changes;
        let db = self.inner.db.clone();
        let (accounts, links) =
            blocking(move || Ok((db.list_vpn_accounts()?, db.vpn_proxy_links(None)?))).await?;
        let registers: HashSet<u32> = accounts
            .iter()
            .filter(|account| account.state == VpnAccountState::Linked)
            .filter(|account| {
                self.inner
                    .registry
                    .get(account.provider)
                    .is_some_and(|provider| {
                        provider.descriptor().tunnel == TunnelSource::Registered
                    })
            })
            .map(|account| account.id)
            .collect();
        let found: Registering = Arc::new(
            links
                .iter()
                .filter(|link| registers.contains(&link.account_id))
                .map(|link| (link.proxy_id, link.account_id))
                .collect(),
        );
        let mut read = self.inner.registering.lock().expect("registering proxies");
        if read.changes == changes {
            read.known = Some(found.clone());
        }
        Ok(found)
    }

    // Gives a new key to each failing proxy whose provider registers them,
    // no sooner after its last than `Mend` says, and returns when the next
    // try is due should one still fail then. Nothing of a route is changed:
    // one with no fallback stays down until its proxy works. The database is
    // read only when what it said last is out of date, or a try is due.
    pub async fn mend_failing(&self) -> Option<tokio::time::Instant> {
        let failing = self.inner.proxies.network.route_health()?.proxies_failing();
        if failing.is_empty() {
            return None;
        }
        let now = tokio::time::Instant::now();
        let known = self
            .inner
            .registering
            .lock()
            .expect("registering proxies")
            .known
            .clone();
        if let Some(known) = known {
            let (next, due) = self.tries_due(&failing, &known, now);
            if due.is_empty() {
                return next;
            }
        }
        // A proxy deleted since may have left its id to another.
        let registering = match self.read_registering().await {
            Ok(registering) => registering,
            Err(error) => {
                tracing::warn!(%error, "could not read the VPN provider accounts' proxies");
                return Some(now + MEND_AGAIN_FIRST);
            }
        };
        let (_, tries) = self.tries_due(&failing, &registering, now);
        let mut due: HashMap<u32, HashSet<u32>> = HashMap::new();
        {
            let mut mends = self.inner.mends.lock().expect("mended proxies");
            for (proxy, account_id, mend) in tries {
                mends.insert(proxy, mend);
                due.entry(account_id).or_default().insert(proxy);
            }
        }
        let (next, _) = self.tries_due(&failing, &registering, now);
        for (account_id, ids) in due {
            match self.mend(account_id, &ids).await {
                Ok(renewed) => {
                    tracing::info!(account = account_id, proxies = ?renewed, "gave failing VPN proxies new keys");
                }
                Err(error) => {
                    tracing::warn!(account = account_id, proxies = ?ids, %error, "could not give failing VPN proxies new keys");
                }
            }
        }
        next
    }

    // When the next try at a failing proxy of `registering` is due, and each
    // try due at `now`: the proxy, its account, and the try to record.
    fn tries_due(
        &self,
        failing: &HashMap<u32, FailingProxy>,
        registering: &HashMap<u32, u32>,
        now: tokio::time::Instant,
    ) -> (Option<tokio::time::Instant>, Vec<(u32, u32, Mend)>) {
        let mut mends = self.inner.mends.lock().expect("mended proxies");
        mends.retain(|_, mend| now.duration_since(mend.at) < 2 * MEND_AGAIN_MOST);
        let mut next: Option<tokio::time::Instant> = None;
        let mut due = Vec::new();
        for (&proxy, failure) in failing {
            let Some(&account_id) = registering.get(&proxy) else {
                continue;
            };
            let mut tries = 0;
            if let Some(last) = mends.get_mut(&proxy) {
                // It worked since the last try, so that try mended it.
                if failure.worked && failure.since != last.failure {
                    last.tries = 0;
                }
                if last.next() > now {
                    next = Some(next.map_or(last.next(), |next| next.min(last.next())));
                    continue;
                }
                tries = last.tries;
            }
            due.push((
                proxy,
                account_id,
                Mend {
                    at: now,
                    tries: tries + 1,
                    failure: failure.since,
                },
            ));
        }
        (next, due)
    }

    async fn mend(&self, account_id: u32, ids: &HashSet<u32>) -> Result<Vec<u32>, StateError> {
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
        let session = self.session(account_id, provider.as_ref()).await?;
        let chosen = |link: &VpnProxyLink| ids.contains(&link.proxy_id);
        let (renewed, unrenewed) = self
            .renew_tunnels(account_id, provider.as_ref(), session.as_ref(), chosen)
            .await?;
        match unrenewed {
            Some(refusal) if renewed.is_empty() => Err(refused(refusal)),
            _ => Ok(renewed),
        }
    }

    // The daily read of the lists, and a new key for a proxy that fails, when
    // it does.
    // With no linked account it waits for one to be linked and contacts
    // nothing.
    pub fn start_background_loop(&self) -> JoinHandle<()> {
        let service = self.clone();
        let failing = self
            .inner
            .proxies
            .network
            .route_health()
            .map(|health| health.failing_told())
            .unwrap_or_default();
        tokio::spawn(async move {
            // When the daily refresh is next due; none when it is to be asked.
            let mut refresh = None;
            loop {
                let asked = match refresh {
                    Some(at) if tokio::time::Instant::now() < at => Some(at),
                    _ => service.refresh_due().await,
                };
                // One ring rung before this waits is kept for it.
                let wake = service.inner.wake.notified();
                let Some(at) = asked else {
                    wake.await;
                    refresh = None;
                    continue;
                };
                refresh = Some(at);
                let mend = service.mend_failing().await;
                let next = mend.map_or(at, |mend| mend.min(at));
                tokio::select! {
                    () = tokio::time::sleep_until(next) => {}
                    () = wake => refresh = None,
                    () = failing.notified() => {}
                }
            }
        })
    }
}

// The chosen servers by endpoint, each one listed, and the saved proxies,
// with room for one more per server.
fn selection(
    db: &Database,
    account_id: u32,
    endpoints: &[String],
) -> Result<(HashMap<String, ProviderServer>, Vec<ProxyProfile>), StateError> {
    let servers: HashMap<String, ProviderServer> = db
        .vpn_servers_at(account_id, endpoints)?
        .into_iter()
        .map(|server| (server.endpoint(), server))
        .collect();
    let profiles = db.list_proxy_profiles()?;
    if profiles.len() + endpoints.len() > MAX_PROXY_PROFILES {
        return Err(NetworkRefusal::ProxyLimitReached.into());
    }
    if servers.len() != endpoints.len() {
        return Err(refused(VpnProviderRefusal::ServerNotFound));
    }
    Ok((servers, profiles))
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
