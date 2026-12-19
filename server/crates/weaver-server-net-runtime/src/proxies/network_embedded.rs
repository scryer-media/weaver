// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The session graph is built synchronously. Only demand for a saved
//! session may start the router or read its identity and accepted sources.
use super::{NetDb, NetworkRefusal, RouteError, router};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};
use weaver_i2p_router::{
    RouteKey,
    driver::{Control, Reason, State},
    names,
};
use weaver_server_db::persistence::i2p::{Settings, SqlRouterStore};
use weaver_server_net::bandwidth::limits::ClassRates;
use weaver_tunnel::i2p::session::{Fault, Lost};
use weaver_tunnel::{
    TunnelError, TunnelProvider,
    i2p::I2pSessionOptions,
    pipe::{Dialer, NamesSlot},
};

#[path = "network_embedded/instance.rs"]
mod instance;
#[path = "network_embedded/lifecycle.rs"]
mod lifecycle;
#[path = "network_embedded/provider.rs"]
mod provider;
#[path = "network_embedded/rates.rs"]
mod rates;
#[path = "network_embedded/relay.rs"]
mod relay;
#[path = "network_embedded/settings.rs"]
mod settings;

pub use settings::I2pRouteMismatch;
pub(super) use settings::path_key;

type Store = Arc<Mutex<Option<Arc<SqlRouterStore>>>>;

fn storage_handle(slot: &Store, db: &NetDb) -> std::io::Result<Arc<SqlRouterStore>> {
    let mut guard = slot.lock().expect("router store");
    if let Some(store) = guard.as_ref() {
        return Ok(store.clone());
    }
    let key = db
        .encryption_key()
        .ok_or_else(|| std::io::Error::other("missing instance key"))?;
    let store = Arc::new(SqlRouterStore::new(db.datastore(), key)?);
    *guard = Some(store.clone());
    Ok(store)
}

pub(super) struct Route {
    pub session: String,
    pub db: NetDb,
    pub key: RouteKey,
    pub inner: Arc<dyn Dialer>,
    pub names: Arc<NamesSlot>,
    pub dns: std::sync::atomic::AtomicU32,
    pub underlay: router::Underlay,
    pub egress: u32,
    pub rates: Mutex<ClassRates>,
}

#[derive(Clone)]
pub(super) struct Registry {
    changed: Arc<Notify>,
    retry: Arc<Notify>,
    watcher: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
    relay: Arc<Mutex<Option<Arc<Instance>>>>,
    global: Arc<Mutex<rates::Global>>,
    store: Store,
    pub epoch: Arc<AtomicU64>,
    pub applied_epoch: Arc<AtomicU64>,
    mutations: Arc<Semaphore>,
    pending_resets: Arc<AtomicU8>,
    edits: Arc<tokio::sync::Mutex<()>>,
    routes: Arc<Mutex<HashMap<RouteKey, Weak<Instance>>>>,
    checkpoint_failed: Arc<AtomicBool>,
    gate: Arc<Semaphore>,
}
impl Default for Registry {
    fn default() -> Self {
        Self {
            changed: Default::default(),
            retry: Default::default(),
            watcher: Default::default(),
            relay: Default::default(),
            global: Default::default(),
            store: Default::default(),
            epoch: Default::default(),
            applied_epoch: Default::default(),
            mutations: Arc::new(Semaphore::new(1)),
            pending_resets: Default::default(),
            edits: Default::default(),
            routes: Default::default(),
            checkpoint_failed: Default::default(),
            gate: Arc::new(Semaphore::new(1)),
        }
    }
}
struct Instance {
    global: Arc<Mutex<rates::Global>>,
    store: Store,
    state: Mutex<State>,
    checkpoint_failed: Arc<AtomicBool>,
    pending_resets: Arc<AtomicU8>,
    sockets: Mutex<Weak<router::Sockets>>,
    // Only a fresh test from this exact saved route can supply a candidate.
    observed: Mutex<Option<std::net::SocketAddr>>,
    sessions: Mutex<std::collections::HashSet<String>>,
    route: Route,
    gate: Arc<Semaphore>,
    starting: tokio::sync::Mutex<()>,
    running: Mutex<Option<Running>>,
    retry: Arc<Notify>,
    stopped: AtomicBool,
}
struct Running {
    effective: Settings,
    #[cfg(feature = "test-support")]
    applied: watch::Sender<(Option<u32>, Option<u32>)>,
    control: Option<Control>,
    // Fixed at start, even while endpoint verification revokes the sockets.
    discovering: bool,
    /// What this generation did, counted by its environment.
    events: Arc<router::events::Events>,
    lifetime: watch::Sender<()>,
    names: Arc<Mutex<names::Names>>,
    sockets: Arc<router::Sockets>,
    _permit: Arc<OwnedSemaphorePermit>,
}
impl Drop for Running {
    fn drop(&mut self) {
        self.sockets.revoke()
    }
}
/// Why the built-in router gave a session no leg.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unavailable {
    /// The session was shut.
    Closed,
    /// The route is stopping, or let the router go.
    Stopped,
    /// The router is not running, and a probe does not start it.
    NotRunning,
    /// Another start holds the router.
    Starting,
    /// The router cannot start, for the reason its state shows.
    Blocked(Reason),
    /// The router failed to start, or to take new settings.
    Failed,
}

impl Unavailable {
    /// What an open on the session answers.
    fn fault(self) -> Fault {
        match self {
            Self::Closed => Fault::NoSession,
            Self::Starting => Fault::NotReady,
            Self::Blocked(Reason::RandomUnavailable) => Fault::Random,
            Self::Stopped
            | Self::NotRunning
            | Self::Failed
            | Self::Blocked(
                Reason::NeedsSources
                | Reason::InvalidSources
                | Reason::BootstrapFailed
                | Reason::UnreadableIdentity
                | Reason::NoTransport
                | Reason::Storage,
            ) => Fault::Lost(Lost::RouterDown),
        }
    }
}

impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Closed => "the built-in I2P session was shut",
            Self::Stopped => "the built-in I2P route is stopping",
            Self::NotRunning => "the built-in I2P router is not running",
            Self::Starting => "the built-in I2P router is starting",
            Self::Blocked(_) => "the built-in I2P router cannot start",
            Self::Failed => "the built-in I2P router failed",
        })
    }
}

impl std::error::Error for Unavailable {}

impl From<Unavailable> for TunnelError {
    fn from(cause: Unavailable) -> Self {
        weaver_tunnel::HopFault::Above(Box::new(cause)).engine()
    }
}

impl Registry {
    pub fn changed(&self) {
        self.changed.notify_one();
    }
    pub fn unwatch(&self) {
        if let Some(task) = self.watcher.lock().expect("I2P watcher").take() {
            task.abort()
        }
        self.changed.notify_waiters();
    }
    // Relaying is independent of tracker demand. Keep only a weak runtime
    // between saved-route changes. Draft graphs have no watcher.
    pub fn watch(&self, runtime: &Arc<super::NetworkRuntime>) {
        let weak = Arc::downgrade(runtime);
        let signal = Arc::downgrade(&self.changed);
        let retry = self.retry.clone();
        let task = runtime.handle.spawn(async move {
            let mut failures = 0u32;
            loop {
                let Some(changed) = signal.upgrade() else {
                    break;
                };
                let Some(runtime) = weak.upgrade() else { break };
                runtime.refresh_i2p_rates().await;
                runtime.start_relay().await;
                drop(runtime);
                tokio::select! {
                    _ = changed.notified() => failures = 0,
                    _ = retry.notified() => {
                        failures = failures.saturating_add(1);
                        let delay = weaver_tunnel::pipe::cooldown_from(
                            weaver_tunnel::i2p::SESSION_RETRY_FIRST, failures,
                        );
                        tokio::select! {
                            _ = changed.notified() => failures = 0,
                            _ = tokio::time::sleep(delay) => {}
                        }
                    }
                }
            }
        });
        *self.watcher.lock().expect("I2P watcher") = Some(task.abort_handle());
    }
    pub fn provider(
        &self,
        route: Route,
        options: I2pSessionOptions,
        probing: bool,
    ) -> Result<Arc<dyn TunnelProvider>, RouteError> {
        let mut routes = self.routes.lock().expect("router routes");
        // Shutdown closes admission before taking its snapshot under this
        // lock. Every instance must either be in that snapshot or refused.
        if self.mutations.is_closed() {
            return Err(RouteError::Refused(
                NetworkRefusal::ProxyI2pBuiltinUnavailable,
            ));
        }
        routes.retain(|_, r| r.strong_count() != 0);
        let session = route.session.clone();
        let instance = if let Some(instance) = routes.get(&route.key).and_then(Weak::upgrade) {
            if instance.stopped.load(Ordering::Acquire) || (probing && !instance.live()) {
                return Err(RouteError::Refused(
                    NetworkRefusal::ProxyI2pBuiltinUnavailable,
                ));
            }
            instance
        } else {
            if probing {
                return Err(RouteError::Refused(
                    NetworkRefusal::ProxyI2pBuiltinUnavailable,
                ));
            }
            let key = route.key;
            let instance = Arc::new(Instance {
                global: self.global.clone(),
                route,
                state: Mutex::new(State::Idle),
                checkpoint_failed: self.checkpoint_failed.clone(),
                pending_resets: self.pending_resets.clone(),
                store: self.store.clone(),
                sockets: Default::default(),
                observed: Default::default(),
                sessions: Default::default(),
                gate: self.gate.clone(),
                starting: Default::default(),
                running: Default::default(),
                retry: self.retry.clone(),
                stopped: AtomicBool::new(false),
            });
            routes.insert(key, Arc::downgrade(&instance));
            instance
        };
        if !probing {
            instance
                .sessions
                .lock()
                .expect("router sessions")
                .insert(session);
        }
        Ok(provider::session(instance, options, probing))
    }
    pub fn reconcile(
        &self,
        next: &super::Configuration,
        sessions: &mut HashMap<String, Arc<dyn Dialer>>,
        handle: &tokio::runtime::Handle,
    ) {
        let mut routes = self.routes.lock().expect("router routes");
        if routes.is_empty() {
            return;
        }
        let mut keep = HashMap::new();
        for policy in next.policies.values() {
            for (_, egress, ids) in super::test_via::paths(&policy.route(), &next.pools) {
                if let Some((last, prefix)) = ids.split_last()
                    && let Some(p) = next.profiles.get(last)
                    && p.i2p_mode == super::I2pMode::BuiltIn
                    && p.enabled
                    && next.egresses.get(&egress).is_some_and(|e| e.enabled)
                    && prefix
                        .iter()
                        .all(|id| next.profiles.get(id).is_some_and(|p| p.enabled))
                {
                    keep.insert(path_key(next, egress, prefix), p.dns_profile_id);
                }
            }
        }
        routes.retain(|key, weak| {
            let Some(instance) = weak.upgrade() else {
                return false;
            };
            let mut keys = instance.sessions.lock().expect("router sessions");
            keys.retain(|k| sessions.contains_key(k));
            if let Some(&dns) = keep.get(key) {
                let route = &instance.route;
                route.dns.store(dns, Ordering::Release);
                *route.rates.lock().expect("router rates") =
                    Route::egress_rates(next, route.egress);
                return true;
            }
            instance.stopped.store(true, Ordering::Release);
            if let Some(net) = instance.sockets.lock().expect("router sockets").upgrade() {
                net.revoke()
            }
            // Revocation ends the driver. Let its exit release the writer
            // permit, never overlap an outstanding commit on the old path.
            for session in keys.drain() {
                sessions.remove(&session);
            }
            drop(keys);
            handle.spawn(async move { instance.shutdown().await });
            false
        });
        self.relay
            .lock()
            .expect("relay")
            .take_if(|instance| !keep.contains_key(&instance.route.key));
    }
    pub async fn shutdown_runtime(&self) {
        // A disconnected caller may have left a save finishing in the
        // background. Let it reload before taking the edit lock it needs.
        let _mutation = self.mutations.acquire().await;
        self.mutations.close();
        let _guard = self.edits.lock().await;
        self.unwatch();
        drop(self.drain().await);
    }

    // Reserve the next permit before stopping the current generation. A new
    // path can be compiled while a relay drains, but its nonblocking start
    // cannot overtake us. A cancelled start may still own the permit even
    // when there is no running instance left in the registry.
    async fn drain(&self) -> tokio::sync::SemaphorePermit<'_> {
        let (permit, ()) = tokio::join!(biased; self.gate.acquire(), self.shutdown());
        permit.expect("router gate stays open")
    }

    async fn shutdown(&self) {
        // Leave the entries visible to reconcile during relay drain. A
        // concurrent route edit must still revoke the old sockets at once.
        let instances: Vec<_> = self
            .routes
            .lock()
            .expect("router routes")
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        self.relay.lock().expect("relay").take();
        for instance in &instances {
            instance.stopped.store(true, Ordering::Release);
        }
        for instance in instances {
            instance.shutdown().await;
        }
        self.routes
            .lock()
            .expect("router routes")
            .retain(|_, weak| {
                weak.upgrade()
                    .is_some_and(|r| !r.stopped.load(Ordering::Acquire))
            });
    }
}
