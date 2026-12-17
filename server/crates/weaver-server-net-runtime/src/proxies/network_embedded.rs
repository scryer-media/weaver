// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The session graph is built synchronously. Only demand for a saved
//! session may start the router or read its identity and accepted sources.
use super::ProxiesNetworkPersistenceQueries;
use super::{NetDb, NetworkRefusal, RouteError, router};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore, watch};
use weaver_i2p_router::driver::{Diagnostics, Reason, State};
use weaver_i2p_router::{
    Family, Generation, RouteKey,
    driver::{Configured, Control},
    names,
};
use weaver_server_db::persistence::i2p::SqlRouterStore;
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
use weaver_tunnel::{
    TunnelError, TunnelProvider, TunnelStream,
    i2p::{BuiltInLeg, Destination, DestinationHash, I2pLeg, I2pSessionOptions, SessionState},
    metrics::TunnelKind,
    pipe::{DialError, Dialed, Dialer, InboundListener, NamesSlot},
};

pub(super) fn path_key(
    config: &super::Configuration,
    egress: u32,
    prefix: &[u32],
    dns: u32,
) -> RouteKey {
    let binding = config.egresses.get(&egress).map(|e| &e.binding);
    let revisions: Vec<_> = prefix
        .iter()
        .map(|id| (*id, config.profiles.get(id).map(|p| p.revision)))
        .collect();
    let path = format!("i2p-v1:{egress}:{binding:?}:{revisions:?}:{dns}");
    let hash = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, path.as_bytes());
    RouteKey(hash.as_ref().try_into().expect("SHA-256 length"))
}

pub(super) struct Route {
    pub session: String,
    pub db: NetDb,
    pub key: RouteKey,
    pub inner: Arc<dyn Dialer>,
    pub names: Arc<NamesSlot>,
    pub dns: u32,
    pub underlay: router::Underlay,
    pub rates: (Option<u64>, Option<u64>),
}

#[derive(Clone)]
pub(super) struct Registry {
    changed: Arc<tokio::sync::Notify>,
    watcher: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
    relay: Arc<Mutex<Option<Arc<Instance>>>>,
    store: Store,
    pub epoch: Arc<AtomicU64>,
    edits: Arc<tokio::sync::Mutex<()>>,
    routes: Arc<Mutex<HashMap<RouteKey, Weak<Instance>>>>,
    gate: Arc<Semaphore>,
}
impl Default for Registry {
    fn default() -> Self {
        Self {
            changed: Default::default(),
            watcher: Default::default(),
            relay: Default::default(),
            store: Default::default(),
            epoch: Default::default(),
            edits: Default::default(),
            routes: Default::default(),
            gate: Arc::new(Semaphore::new(1)),
        }
    }
}
struct Instance {
    store: Store,
    state: Mutex<State>,
    sockets: Mutex<Weak<router::Sockets>>,
    sessions: Mutex<std::collections::HashSet<String>>,
    route: Route,
    gate: Arc<Semaphore>,
    running: OnceCell<Running>,
    stopped: AtomicBool,
}
struct Running {
    control: Mutex<Option<Control>>,
    handle: weaver_i2p_router::address::RouterHandle,
    names: Arc<Mutex<names::Names>>,
    sockets: Arc<router::Sockets>,
    permit: Mutex<Option<OwnedSemaphorePermit>>,
}
impl Drop for Running {
    fn drop(&mut self) {
        self.sockets.revoke()
    }
}
fn unavailable() -> TunnelError {
    TunnelError::Engine("built-in I2P route unavailable".into())
}
fn storage<E>(_: E) -> TunnelError {
    TunnelError::Engine("built-in I2P settings or storage unavailable".into())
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
        let task = runtime.handle.spawn(async move {
            loop {
                let Some(changed) = signal.upgrade() else {
                    break;
                };
                let Some(runtime) = weak.upgrade() else { break };
                runtime.start_relay().await;
                drop(runtime);
                changed.notified().await;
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
        routes.retain(|_, r| r.strong_count() != 0);
        let session = route.session.clone();
        let instance = if let Some(instance) = routes.get(&route.key).and_then(Weak::upgrade) {
            if probing && instance.running.get().is_none() {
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
                route,
                state: Mutex::new(State::Idle),
                store: self.store.clone(),
                sockets: Default::default(),
                sessions: Default::default(),
                gate: self.gate.clone(),
                running: OnceCell::new(),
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
        Ok(Arc::new(Provider(Arc::new(Session {
            instance,
            options,
            leg: OnceCell::new(),
            state: watch::Sender::new(SessionState::Down),
            closed: AtomicBool::new(false),
        }))))
    }
    pub fn reconcile(
        &self,
        next: &super::Configuration,
        sessions: &mut HashMap<String, Arc<dyn Dialer>>,
    ) {
        let mut routes = self.routes.lock().expect("router routes");
        if routes.is_empty() {
            return;
        }
        let mut keep = std::collections::HashSet::new();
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
                    keep.insert(path_key(next, egress, prefix, p.dns_profile_id));
                }
            }
        }
        self.relay
            .lock()
            .expect("relay")
            .take_if(|instance| !keep.contains(&instance.route.key));
        routes.retain(|key, weak| {
            let Some(instance) = weak.upgrade() else {
                return false;
            };
            let mut keys = instance.sessions.lock().expect("router sessions");
            keys.retain(|k| sessions.contains_key(k));
            if keep.contains(key) {
                return true;
            }
            instance.stopped.store(true, Ordering::Release);
            if let Some(net) = instance.sockets.lock().expect("router sockets").upgrade() {
                net.revoke()
            }
            if let Some(run) = instance.running.get() {
                run.permit.lock().expect("router gate").take();
            }
            for session in keys.drain() {
                sessions.remove(&session);
            }
            false
        });
    }
    pub async fn shutdown(&self) {
        let instances: Vec<_> = self
            .routes
            .lock()
            .expect("router routes")
            .drain()
            .filter_map(|(_, r)| r.upgrade())
            .collect();
        self.relay.lock().expect("relay").take();
        for instance in instances {
            instance.stopped.store(true, Ordering::Release);
            if let Some(run) = instance.running.get() {
                let control = run.control.lock().expect("router control").take();
                if let Some(control) = control {
                    let _ = control.shutdown().await;
                }
                run.sockets.revoke();
                run.permit.lock().expect("router gate").take();
            } else if let Some(net) = instance.sockets.lock().expect("router sockets").upgrade() {
                net.revoke()
            }
        }
    }
}

impl Instance {
    async fn start(&self) -> Result<Running, TunnelError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        static GENERATION: AtomicU64 = AtomicU64::new(1);
        let permit = self
            .gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| unavailable())?;
        let r = &self.route;
        *self.state.lock().expect("router state") = State::Blocked(Reason::Storage);
        let store = storage_handle(&self.store, &r.db).map_err(storage)?;
        let settings = store.settings().await.map_err(storage)?;
        if settings
            .dns_profile_id
            .is_some_and(|id| id != i64::from(r.dns))
        {
            return Err(unavailable());
        }
        let mut config = settings.router;
        let cap = |rate: Option<u64>| -> Result<Option<u32>, TunnelError> {
            rate.map(|bytes| {
                let kib = (bytes / 1024).min(10_000_000) as u32;
                (kib >= 5).then_some(kib).ok_or_else(unavailable)
            })
            .transpose()
        };
        if settings.inherit_inbound || settings.inherit_outbound {
            let db = r.db.clone();
            let global = tokio::task::spawn_blocking(move || db.network_bandwidth())
                .await
                .map_err(storage)?
                .map_err(storage)?;
            if settings.inherit_inbound {
                config.limits.inbound_kib =
                    cap(global.download_bps.into_iter().chain(r.rates.0).min())?
            }
            if settings.inherit_outbound {
                config.limits.outbound_kib =
                    cap(global.upload_bps.into_iter().chain(r.rates.1).min())?
            }
        }
        let sockets = router::Sockets::saved(
            r.inner.clone(),
            r.key,
            Generation(GENERATION.fetch_add(1, Ordering::Relaxed)),
            &r.underlay,
            &settings,
        )
        .await
        .map_err(|_| unavailable())?;
        let accepted = store.bootstrap().await.map_err(storage)?;
        if settings.dns_profile_id.is_none()
            && accepted
                .sources
                .iter()
                .any(|s| s.kind == weaver_server_db::persistence::i2p::SourceKind::Https)
        {
            *self.state.lock().expect("router state") = State::Blocked(Reason::InvalidSources);
            return Err(unavailable());
        }
        let signers = accepted
            .signers
            .iter()
            .map(|s| s.trusted())
            .collect::<Result<Vec<_>, _>>()
            .map_err(storage)?;
        let bootstrap = sockets
            .bootstrap(r.names.clone(), accepted.sources)
            .map_err(storage)?;
        let configured = Configured::new(sockets.clone(), bootstrap, store.clone(), config)
            .map_err(|_| unavailable())?;
        let mut cursor = None;
        let mut entries = Vec::new();
        loop {
            let page = store.names(cursor.as_deref(), 128).await.map_err(storage)?;
            if entries.len() + page.rows.len() > 1000 {
                return Err(unavailable());
            }
            cursor = page.rows.last().map(|row| row.name.clone());
            entries.extend(page.rows);
            if !page.more {
                break;
            }
        }
        *self.sockets.lock().expect("router sockets") = Arc::downgrade(&sockets);
        if self.stopped.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        let control = configured
            .serve(router::SystemEnv, signers)
            .await
            .map_err(|e| {
                *self.state.lock().expect("router state") = State::failure(&e);
                TunnelError::Engine(e.to_string())
            })?;
        let handle = control.handle().clone();
        let mut names = handle.names().map_err(storage)?;
        for entry in entries {
            names
                .set(
                    &entry.name,
                    names::destination(&entry.address).map_err(storage)?,
                )
                .map_err(storage)?;
        }
        if self.stopped.load(Ordering::Acquire) {
            sockets.revoke();
            return Err(unavailable());
        }
        Ok(Running {
            control: Mutex::new(Some(control)),
            handle,
            names: Arc::new(Mutex::new(names)),
            sockets,
            permit: Mutex::new(Some(permit)),
        })
    }
}

#[derive(Clone)]
struct Provider(Arc<Session>);
struct Session {
    instance: Arc<Instance>,
    options: I2pSessionOptions,
    leg: OnceCell<BuiltInLeg>,
    state: watch::Sender<SessionState>,
    closed: AtomicBool,
}

impl Provider {
    async fn leg(&self) -> Result<&BuiltInLeg, TunnelError> {
        let session = &*self.0;
        let instance = &session.instance;
        if session.closed.load(Ordering::Acquire) || instance.stopped.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        session
            .leg
            .get_or_try_init(|| async {
                let run = instance
                    .running
                    .get_or_try_init(|| instance.start())
                    .await?;
                if session.closed.load(Ordering::Acquire) {
                    return Err(unavailable());
                }
                let leg = BuiltInLeg::with_names(
                    run.handle.clone(),
                    session.options.clone(),
                    run.names.clone(),
                );
                let mut changes = leg.session_state();
                let state = session.state.clone();
                tokio::spawn(async move {
                    while changes.changed().await.is_ok() {
                        state.send_replace(changes.borrow_and_update().clone());
                    }
                    state.send_replace(SessionState::Down);
                });
                Ok(leg)
            })
            .await
    }
}

#[async_trait::async_trait]
impl TunnelProvider for Provider {
    fn kind(&self) -> Option<TunnelKind> {
        Some(TunnelKind::I2p)
    }
    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::new(self.clone()))
    }
    fn unready(&self) -> Option<TunnelError> {
        self.0.leg.get().and_then(TunnelProvider::unready)
    }
    fn describe(&self) -> String {
        "built-in I2P".into()
    }
    async fn prepare(&self) -> Result<(), TunnelError> {
        let leg = self.leg().await?;
        let result = leg.prepare().await;
        self.0
            .state
            .send_replace(leg.session_state().borrow().clone());
        result
    }
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.leg().await?.dial(host, port).await
    }
    async fn retire(&self) {
        self.retire_unused().await;
    }
    async fn retire_unused(&self) -> bool {
        match self.0.leg.get() {
            Some(leg) => leg.retire_unused().await,
            None => true,
        }
    }
    async fn shutdown(&self) {
        self.0.closed.store(true, Ordering::Release);
        if let Some(leg) = self.0.leg.get() {
            leg.shutdown().await
        }
        self.0.state.send_replace(SessionState::Down);
    }
}
#[async_trait::async_trait]
impl I2pLeg for Provider {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.0.state.subscribe()
    }
    async fn connect(&self, destination: &Destination) -> Result<Dialed, DialError> {
        self.leg().await.map_err(egress)?.connect(destination).await
    }
    async fn connect_hash(&self, hash: DestinationHash) -> Result<Dialed, DialError> {
        self.leg().await.map_err(egress)?.connect_hash(hash).await
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        I2pLeg::listen(self.leg().await?).await
    }
}
fn egress(error: TunnelError) -> DialError {
    DialError::Egress(std::io::Error::other(error))
}

impl super::NetworkRuntime {
    pub fn i2p_store(&self) -> std::io::Result<Arc<SqlRouterStore>> {
        storage_handle(&self.embedded.store, &self.db)
    }
    pub fn i2p_diagnostics(&self) -> (State, Option<Diagnostics>) {
        let configured = self
            .configuration
            .read()
            .expect("network configuration")
            .profiles
            .values()
            .any(|p| p.enabled && p.i2p_mode == super::I2pMode::BuiltIn);
        let mut state = if configured { State::Idle } else { State::Off };
        for instance in self
            .embedded
            .routes
            .lock()
            .expect("router routes")
            .values()
            .filter_map(Weak::upgrade)
        {
            if let Some(run) = instance.running.get()
                && let Some(control) = run.control.lock().expect("router control").as_ref()
            {
                let snapshot = control.diagnostics().borrow().clone();
                return (snapshot.state, Some(snapshot));
            }
            if let blocked @ State::Blocked(_) = *instance.state.lock().expect("router state") {
                state = blocked
            }
        }
        (state, None)
    }
    async fn stop_i2p(&self) {
        self.embedded.epoch.fetch_add(1, Ordering::AcqRel);
        self.sessions
            .lock()
            .expect("network sessions")
            .retain(|key, _| !key.contains(":built-in:"));
        self.embedded.shutdown().await;
    }
    pub async fn restart_i2p(&self) {
        let _guard = self.embedded.edits.lock().await;
        self.stop_i2p().await;
    }
    pub async fn reset_i2p_identity(&self) -> std::io::Result<()> {
        let _guard = self.embedded.edits.lock().await;
        self.stop_i2p().await;
        self.i2p_store()?.reset_identity().await
    }
    pub async fn reset_i2p(
        &self,
        scope: weaver_i2p_router::recovery::Clear,
    ) -> std::io::Result<()> {
        use weaver_i2p_router::recovery::Clear;
        let _guard = self.embedded.edits.lock().await;
        self.stop_i2p().await;
        let store = self.i2p_store()?;
        match scope {
            Clear::Routers => store.clear_routers().await,
            Clear::History => store.clear_history().await,
        }
    }
}

fn invalid_route() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        "incompatible built-in I2P route",
    )
}
impl super::NetworkRuntime {
    async fn start_relay(&self) {
        let Ok(key) = self.i2p_route_key() else {
            return;
        };
        let _guard = self.embedded.edits.lock().await;
        let Ok(store) = self.i2p_store() else { return };
        let Ok(settings) = store.settings().await else {
            return;
        };
        if settings.router.relay.is_none() || self.validate_i2p_settings(&settings).is_err() {
            return;
        }
        let Some(instance) = self.saved_relay(key) else {
            return;
        };
        let _ = instance.running.get_or_try_init(|| instance.start()).await;
    }
    fn saved_relay(&self, key: RouteKey) -> Option<Arc<Instance>> {
        let blocked = self.quota_blocked_egresses();
        let config = self.configuration.read().expect("network configuration");
        for policy in config.policies.values() {
            for (_, egress, ids) in super::test_via::paths(&policy.route(), &config.pools) {
                let Some((last, prefix)) = ids.split_last() else {
                    continue;
                };
                let Some(p) = config.profiles.get(last) else {
                    continue;
                };
                if !p.enabled
                    || p.i2p_mode != super::I2pMode::BuiltIn
                    || blocked.contains(&egress)
                    || path_key(&config, egress, prefix, p.dns_profile_id) != key
                {
                    continue;
                }
                let bottom = Self::bottom(&config, egress, p.timeout()).ok()?;
                let mut stage: Arc<dyn Dialer> = bottom.clone();
                for (i, id) in ids.iter().enumerate() {
                    stage = self
                        .hop(&config, *id, stage, bottom.clone(), &ids[..i])
                        .ok()?;
                }
                let instance = self
                    .embedded
                    .routes
                    .lock()
                    .expect("router routes")
                    .get(&key)?
                    .upgrade()?;
                *self.embedded.relay.lock().expect("relay") = Some(instance.clone());
                return Some(instance);
            }
        }
        None
    }
    pub fn i2p_route_key(&self) -> std::io::Result<RouteKey> {
        self.i2p_path(None)
    }
    fn i2p_path(
        &self,
        endpoint: Option<(std::net::SocketAddr, Option<u16>)>,
    ) -> std::io::Result<RouteKey> {
        let config = self.configuration.read().expect("network configuration");
        let mut path = None;
        for policy in config.policies.values() {
            for (_, egress, ids) in super::test_via::paths(&policy.route(), &config.pools) {
                let Some((last, prefix)) = ids.split_last() else {
                    continue;
                };
                let Some(p) = config.profiles.get(last) else {
                    continue;
                };
                if p.i2p_mode != super::I2pMode::BuiltIn || !p.enabled {
                    continue;
                }
                if let Some((addr, listen_port)) = endpoint {
                    if prefix.is_empty() && listen_port.is_some_and(|port| port != addr.port()) {
                        return Err(invalid_route());
                    }
                    if !router::public_endpoint(addr)
                        || !config.egresses.get(&egress).is_some_and(|e| e.enabled)
                        || prefix
                            .iter()
                            .any(|id| !config.profiles.get(id).is_some_and(|hop| hop.enabled))
                    {
                        return Err(invalid_route());
                    }
                    if let Some(exit) = prefix.last() {
                        let hop = config.profiles.get(exit).ok_or_else(invalid_route)?;
                        if !matches!(hop.port_forwarding(),weaver_tunnel::pipe::PortForwarding::Fixed(port) if port==addr.port())
                            || router::payload(Family::of(&addr), hop.mtu).is_none()
                            || !hop.tunnel_addresses.iter().any(|address| {
                                address
                                    .parse::<weaver_tunnel::IpCidr>()
                                    .is_ok_and(|cidr| cidr.address.is_ipv4() == addr.is_ipv4())
                            })
                        {
                            return Err(invalid_route());
                        }
                    }
                }
                let key = path_key(&config, egress, prefix, p.dns_profile_id);
                if path.replace(key).is_some_and(|k| k != key) {
                    return Err(invalid_route());
                }
            }
        }
        path.ok_or_else(invalid_route)
    }
    pub fn validate_i2p_settings(
        &self,
        value: &weaver_server_db::persistence::i2p::Settings,
    ) -> std::io::Result<()> {
        use weaver_server_db::persistence::i2p::Reachability;
        value.validate()?;
        if let Some(dns) = value.dns_profile_id {
            let config = self.configuration.read().expect("network configuration");
            if config.profiles.values().any(|p| {
                p.enabled
                    && p.i2p_mode == super::I2pMode::BuiltIn
                    && i64::from(p.dns_profile_id) != dns
            }) {
                return Err(invalid_route());
            }
        }
        if let Some(relay) = value.router.relay {
            let (key, endpoint) = value.public_endpoint.ok_or_else(invalid_route)?;
            if key != self.i2p_path(Some((endpoint, value.listen_port)))?
                || Family::of(&endpoint) != relay.family
                || value.reachability == Reachability::Firewalled
            {
                return Err(invalid_route());
            }
        }
        Ok(())
    }
}
