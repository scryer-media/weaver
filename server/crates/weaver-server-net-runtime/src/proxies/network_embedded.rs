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
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore, watch};
use weaver_i2p_router::driver::{Diagnostics, Reason, State};
use weaver_i2p_router::{
    Family, Generation, RouteKey,
    driver::{Configured, Control},
    names,
};
use weaver_server_db::persistence::i2p::{Settings, SqlRouterStore};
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
    changed: Arc<Notify>,
    retry: Arc<Notify>,
    watcher: Arc<Mutex<Option<tokio::task::AbortHandle>>>,
    relay: Arc<Mutex<Option<Arc<Instance>>>>,
    store: Store,
    pub epoch: Arc<AtomicU64>,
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
            store: Default::default(),
            epoch: Default::default(),
            edits: Default::default(),
            routes: Default::default(),
            checkpoint_failed: Default::default(),
            gate: Arc::new(Semaphore::new(1)),
        }
    }
}
struct Instance {
    store: Store,
    state: Mutex<State>,
    checkpoint_failed: Arc<AtomicBool>,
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
    control: Option<Control>,
    relay: bool,
    lifetime: watch::Sender<()>,
    names: Arc<Mutex<names::Names>>,
    sockets: Arc<router::Sockets>,
    _permit: OwnedSemaphorePermit,
}
impl Drop for Running {
    fn drop(&mut self) {
        self.sockets.revoke()
    }
}
fn unavailable() -> TunnelError {
    TunnelError::Engine("built-in I2P route unavailable".into())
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
        routes.retain(|_, r| r.strong_count() != 0);
        let session = route.session.clone();
        let instance = if let Some(instance) = routes.get(&route.key).and_then(Weak::upgrade) {
            if probing && !instance.live() {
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
                checkpoint_failed: self.checkpoint_failed.clone(),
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
        Ok(Arc::new(Provider(Arc::new(Session {
            instance,
            options,
            probing,
            leg: Default::default(),
            last_generation: AtomicU64::new(0),
            state: watch::Sender::new(SessionState::Down),
            closed: AtomicBool::new(false),
        }))))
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
            .take_if(|instance| !keep.contains(&instance.route.key));
    }
    pub async fn shutdown_runtime(&self) {
        let _guard = self.edits.lock().await;
        self.unwatch();
        self.shutdown().await;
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

impl Instance {
    async fn shutdown(&self) {
        let _start = self.starting.lock().await;
        let run = self.running.lock().expect("router run").take();
        if let Some(mut run) = run
            && let Some(control) = run.control.take()
        {
            match control.shutdown().await {
                Ok(()) => self.checkpoint_failed.store(false, Ordering::Release),
                Err(error) => {
                    let state = State::failure(&error);
                    *self.state.lock().expect("router state") = state;
                    if state == State::RouteDown {
                        tracing::debug!("I2P route revoked, retaining the last durable checkpoint");
                    } else {
                        self.checkpoint_failed.store(true, Ordering::Release);
                        tracing::warn!("I2P router stopped without a final checkpoint");
                    }
                }
            }
        }
    }

    // Both the next demand and the exit watcher can notice a dead run.
    // Inspect and remove it together so a late watcher cannot retire a
    // healthy replacement. Dropping Running revokes its sockets and permit.
    fn live(&self) -> bool {
        let mut slot = self.running.lock().expect("router run");
        let Some(control) = slot.as_ref().and_then(|r| r.control.as_ref()) else {
            return false;
        };
        if !control.is_finished() {
            return true;
        }
        let state = control.diagnostics().borrow().state;
        *self.state.lock().expect("router state") = match state {
            State::Blocked(_) | State::RouteDown => state,
            _ => State::Degraded,
        };
        if let Some(run) = slot.take()
            && run.relay
            && !self.stopped.load(Ordering::Acquire)
        {
            if let Some(endpoint) = run.sockets.next_endpoint() {
                *self.observed.lock().expect("router endpoint") = Some(endpoint);
            }
            drop(run);
            self.retry.notify_one();
        }
        false
    }

    async fn ensure(self: &Arc<Self>, probing: bool) -> Result<(), TunnelError> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        if self.live() {
            return Ok(());
        }
        if probing {
            return Err(unavailable());
        }
        let _start = self.starting.lock().await;
        if self.live() {
            return Ok(());
        }
        let run = self.start().await?;
        let mut status = run.control.as_ref().expect("new router").diagnostics();
        *self.running.lock().expect("router run") = Some(run);
        let instance = Arc::downgrade(self);
        tokio::spawn(async move {
            while status.changed().await.is_ok() {}
            if let Some(instance) = instance.upgrade() {
                instance.live();
            }
        });
        Ok(())
    }

    fn blocked(&self, reason: Reason) -> TunnelError {
        *self.state.lock().expect("router state") = State::Blocked(reason);
        unavailable()
    }

    async fn effective_limits(
        &self,
        settings: Settings,
    ) -> Result<weaver_i2p_router::driver::Settings, TunnelError> {
        let r = &self.route;
        let mut config = settings.router;
        let cap = |rate: Option<u64>| -> Result<Option<u32>, TunnelError> {
            rate.map(|bytes| {
                let kib = (bytes / 1024).min(10_000_000) as u32;
                (kib >= 5)
                    .then_some(kib)
                    .ok_or_else(|| self.blocked(Reason::NoTransport))
            })
            .transpose()
        };
        if settings.inherit_inbound || settings.inherit_outbound {
            let db = r.db.clone();
            let global = tokio::task::spawn_blocking(move || db.network_bandwidth())
                .await
                .map_err(|_| self.blocked(Reason::Storage))?
                .map_err(|_| self.blocked(Reason::Storage))?;
            if settings.inherit_inbound {
                config.limits.inbound_kib =
                    cap(global.download_bps.into_iter().chain(r.rates.0).min())?
            }
            if settings.inherit_outbound {
                config.limits.outbound_kib =
                    cap(global.upload_bps.into_iter().chain(r.rates.1).min())?
            }
        }
        Ok(config)
    }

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
        *self.state.lock().expect("router state") = State::Connecting;
        let storage = |_| self.blocked(Reason::Storage);
        let store = storage_handle(&self.store, &r.db).map_err(storage)?;
        let settings = store.settings().await.map_err(storage)?;
        if settings
            .dns_profile_id
            .is_some_and(|id| id != i64::from(r.dns))
        {
            return Err(self.blocked(Reason::InvalidSources));
        }
        let mut config = self.effective_limits(settings).await?;
        let observed = *self.observed.lock().expect("router endpoint");
        let sockets = router::Sockets::with_observation(
            r.inner.clone(),
            r.key,
            Generation(GENERATION.fetch_add(1, Ordering::Relaxed)),
            &r.underlay,
            &settings,
            observed,
        )
        .await
        .map_err(|_| self.blocked(Reason::NoTransport))?;
        if sockets.discovering() {
            config.relay = None;
        }
        let accepted = store.bootstrap().await.map_err(storage)?;
        if settings.dns_profile_id.is_none()
            && accepted
                .sources
                .iter()
                .any(|s| s.kind == weaver_server_db::persistence::i2p::SourceKind::Https)
        {
            return Err(self.blocked(Reason::InvalidSources));
        }
        let signers = accepted
            .signers
            .iter()
            .map(|s| s.trusted())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| self.blocked(Reason::InvalidSources))?;
        let bootstrap = sockets
            .bootstrap_from(r.names.clone(), accepted.sources, Some(store.clone()))
            .map_err(|_| self.blocked(Reason::InvalidSources))?;
        let configured = Configured::new(sockets.clone(), bootstrap, store.clone(), config)
            .map_err(|e| {
                *self.state.lock().expect("router state") = State::failure(&e);
                unavailable()
            })?;
        let mut cursor = None;
        let mut entries = Vec::new();
        loop {
            let page = store.names(cursor.as_deref(), 128).await.map_err(storage)?;
            if entries.len() + page.rows.len() > 1000 {
                return Err(self.blocked(Reason::Storage));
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
        let mut names = control
            .handle()
            .names()
            .map_err(|_| self.blocked(Reason::Storage))?;
        for entry in entries {
            names
                .set(
                    &entry.name,
                    names::destination(&entry.address)
                        .map_err(|_| self.blocked(Reason::Storage))?,
                )
                .map_err(|_| self.blocked(Reason::Storage))?;
        }
        Ok(Running {
            control: Some(control),
            relay: settings.router.relay.is_some(),
            lifetime: watch::Sender::new(()),
            names: Arc::new(Mutex::new(names)),
            sockets,
            _permit: permit,
        })
    }
}

#[derive(Clone)]
struct Provider(Arc<Session>);
struct Session {
    instance: Arc<Instance>,
    options: I2pSessionOptions,
    probing: bool,
    leg: Mutex<Option<Binding>>,
    last_generation: AtomicU64,
    state: watch::Sender<SessionState>,
    closed: AtomicBool,
}

struct Binding {
    run: Weak<router::Sockets>,
    leg: BuiltInLeg,
    offset: u64,
}

impl Session {
    fn current(&self) -> Option<BuiltInLeg> {
        self.leg
            .lock()
            .expect("router leg")
            .as_ref()
            .map(|b| b.leg.clone())
    }

    // Old subscriptions can still report Down after a replacement is Up.
    // Serialize forwarding with replacement, and keep generations monotone.
    fn publish(&self, changes: &mut watch::Receiver<SessionState>) {
        let slot = self.leg.lock().expect("router leg");
        let Some(binding) = slot.as_ref() else { return };
        if !changes.same_channel(&binding.leg.session_state()) {
            return;
        }
        let mut state = changes.borrow_and_update().clone();
        if let SessionState::Up(local) = &mut state {
            local.generation += binding.offset;
            self.last_generation
                .store(local.generation, Ordering::Relaxed);
        }
        self.state.send_replace(state);
    }
}

impl Provider {
    async fn leg(&self) -> Result<BuiltInLeg, TunnelError> {
        let session = &*self.0;
        let instance = &session.instance;
        if session.closed.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        instance.ensure(session.probing).await?;
        let running = instance.running.lock().expect("router run");
        let run = running.as_ref().ok_or_else(unavailable)?;
        let control = run.control.as_ref().ok_or_else(unavailable)?;
        // The driver waits for a source change without accepting addresses.
        // Do not enqueue a request that cannot complete in this generation.
        if control.diagnostics().borrow().state == State::Blocked(Reason::NeedsSources) {
            return Err(unavailable());
        }
        let mut slot = session.leg.lock().expect("router leg");
        if session.closed.load(Ordering::Acquire) || instance.stopped.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        let token = Arc::downgrade(&run.sockets);
        if let Some(binding) = slot.as_ref()
            && binding.run.ptr_eq(&token)
        {
            return Ok(binding.leg.clone());
        }
        let leg =
            BuiltInLeg::with_names(control.handle().clone(), session.options, run.names.clone());
        let mut changes = leg.session_state();
        *slot = Some(Binding {
            run: token,
            leg: leg.clone(),
            offset: session.last_generation.load(Ordering::Relaxed),
        });
        session.state.send_replace(SessionState::Down);
        let weak = Arc::downgrade(&self.0);
        let mut lifetime = run.lifetime.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = lifetime.changed() => break,
                    changed = changes.changed() => if changed.is_err() { return },
                }
                let Some(session) = weak.upgrade() else {
                    return;
                };
                session.publish(&mut changes);
            }
            // Release the old destination and name table even if this
            // session has no further demand. A replacement owns its own watch.
            if let Some(session) = weak.upgrade() {
                let mut slot = session.leg.lock().expect("router leg");
                if slot
                    .as_ref()
                    .is_some_and(|b| changes.same_channel(&b.leg.session_state()))
                {
                    slot.take();
                    session.state.send_replace(SessionState::Down);
                }
            }
        });
        Ok(leg)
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
        self.0.current().and_then(|leg| leg.unready())
    }
    fn describe(&self) -> String {
        "built-in I2P".into()
    }
    async fn prepare(&self) -> Result<(), TunnelError> {
        let leg = self.leg().await?;
        let result = leg.prepare().await;
        self.0.publish(&mut leg.session_state());
        result
    }
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.leg().await?.dial(host, port).await
    }
    async fn retire(&self) {
        self.retire_unused().await;
    }
    async fn retire_unused(&self) -> bool {
        match self.0.current() {
            Some(leg) => leg.retire_unused().await,
            None => true,
        }
    }
    async fn shutdown(&self) {
        self.0.closed.store(true, Ordering::Release);
        let binding = self.0.leg.lock().expect("router leg").take();
        if let Some(binding) = binding {
            binding.leg.shutdown().await
        }
        self.0.state.send_replace(SessionState::Down);
    }
}
#[async_trait::async_trait]
impl I2pLeg for Provider {
    fn check_tracker_name(&self, host: &str) -> Result<(), weaver_tunnel::i2p::UnknownTrackerName> {
        self.0
            .current()
            .map_or(Ok(()), |leg| leg.check_tracker_name(host))
    }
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
        I2pLeg::listen(&self.leg().await?).await
    }
}
fn egress(error: TunnelError) -> DialError {
    DialError::Egress(std::io::Error::other(error))
}

impl super::NetworkRuntime {
    #[cfg(feature = "test-support")]
    fn live_i2p_sockets(&self) -> Arc<router::Sockets> {
        let key = self.i2p_route_key().unwrap();
        let instance = self.embedded.routes.lock().unwrap()[&key]
            .upgrade()
            .unwrap();
        instance.sockets.lock().unwrap().upgrade().unwrap()
    }

    #[cfg(feature = "test-support")]
    pub fn i2p_capabilities(&self) -> watch::Receiver<weaver_i2p_router::Capabilities> {
        use weaver_i2p_router::RouterNet;
        self.live_i2p_sockets().capabilities()
    }

    /// Simulate loss of the live transport without editing the saved route.
    #[cfg(feature = "test-support")]
    pub async fn interrupt_i2p_transport(&self) {
        self.live_i2p_sockets().revoke();
        // The exit watcher returns the permit when this generation ends.
        self.wait_i2p_retired().await;
    }

    #[cfg(feature = "test-support")]
    pub async fn wait_i2p_retired(&self) {
        drop(self.embedded.gate.acquire().await.unwrap());
    }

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
            if let Some(run) = instance.running.lock().expect("router run").as_ref()
                && let Some(control) = run.control.as_ref()
            {
                let snapshot = control.diagnostics().borrow().clone();
                return (snapshot.state, Some(snapshot));
            }
            let observed = *instance.state.lock().expect("router state");
            if observed != State::Idle {
                state = observed;
            }
        }
        // The retiring instance may already be absent from the saved graph.
        // Keep a failed checkpoint visible until the next successful stop.
        if self.embedded.checkpoint_failed.load(Ordering::Acquire) {
            state = State::Blocked(Reason::Storage);
        }
        (state, None)
    }
    async fn stop_i2p(&self) {
        self.embedded.epoch.fetch_add(1, Ordering::AcqRel);
        self.embedded.shutdown().await;
        self.sessions
            .lock()
            .expect("network sessions")
            .retain(|key, _| !key.contains(":built-in:"));
        self.embedded.changed();
    }
    /// A false result asks the caller to use the normal generation cutover.
    /// A concurrent start must either receive the new rates here or read
    /// them from the committed settings when it takes the start lock.
    pub async fn apply_i2p_limits(&self, mut old: Settings, next: Settings) -> bool {
        if !old.router.can_apply(next.router) {
            return false;
        }
        old.router = next.router;
        old.inherit_inbound = next.inherit_inbound;
        old.inherit_outbound = next.inherit_outbound;
        if old != next {
            return false;
        }
        let _guard = self.embedded.edits.lock().await;
        let routes: Vec<_> = self
            .embedded
            .routes
            .lock()
            .expect("router routes")
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        for instance in routes {
            let _start = instance.starting.lock().await;
            if !instance.live() {
                continue;
            }
            let Ok(settings) = instance.effective_limits(next).await else {
                return false;
            };
            let update = instance
                .running
                .lock()
                .expect("router run")
                .as_ref()
                .and_then(|run| run.control.as_ref())
                .map(|control| control.apply(settings));
            if let Some(apply) = update
                && apply.await.is_err()
            {
                return false;
            }
        }
        true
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
            self.embedded.retry.notify_one();
            return;
        };
        if settings.router.relay.is_none() || self.validate_i2p_settings(&settings).is_err() {
            return;
        }
        let Some(instance) = self.saved_relay(key) else {
            return;
        };
        if instance.ensure(false).await.is_err()
            && !matches!(
                *instance.state.lock().expect("router state"),
                State::Blocked(
                    Reason::InvalidSources | Reason::NeedsSources | Reason::UnreadableIdentity
                )
            )
        {
            self.embedded.retry.notify_one();
        }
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
        self.i2p_path(None, false)
    }
    fn i2p_path(
        &self,
        endpoint: Option<(std::net::SocketAddr, Option<u16>)>,
        discover: bool,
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
                if discover
                    && (!prefix.is_empty()
                        || !config.egresses.get(&egress).is_some_and(|e| e.enabled))
                {
                    return Err(invalid_route());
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
            if value.public_endpoint.is_none() && value.reachability == Reachability::Auto {
                self.i2p_path(None, true)?;
                return Ok(());
            }
            let (key, endpoint) = value.public_endpoint.ok_or_else(invalid_route)?;
            if key != self.i2p_path(Some((endpoint, value.listen_port)), false)?
                || Family::of(&endpoint) != relay.family
                || value.reachability == Reachability::Firewalled
            {
                return Err(invalid_route());
            }
        }
        Ok(())
    }
}
