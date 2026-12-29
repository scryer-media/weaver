// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Each session follows the running router and replaces its leg across generations.

use super::super::NetDb;
use super::{Instance, Unavailable, router};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::sync::watch;
use weaver_i2p_router::driver::{Reason, State};
use weaver_server_db::persistence::i2p::BrowsingStore;
use weaver_tunnel::i2p::session::Capabilities;
use weaver_tunnel::{
    TunnelError, TunnelProvider, TunnelStream,
    i2p::{
        BuiltInLeg, DestHash, I2pLeg, I2pSessionOptions, NameLookup, Peer, SessionState,
        base32_decode_hash,
    },
    metrics::TunnelKind,
    pipe::{DialError, Dialed, InboundListener},
};

pub(super) fn session(
    instance: Arc<Instance>,
    options: I2pSessionOptions,
    probing: bool,
) -> Arc<dyn TunnelProvider> {
    Arc::new(Provider(Arc::new(Session {
        instance,
        options,
        probing,
        leg: Default::default(),
        last_generation: AtomicU64::new(0),
        state: watch::Sender::new(SessionState::Down),
        closed: AtomicBool::new(false),
    })))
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

// The address book of site names, as the last place a name is looked for.
// The router's own table, of the starter names and the operator's, was asked
// first.
struct AddressBook(NetDb);

#[async_trait::async_trait]
impl NameLookup for AddressBook {
    async fn hash_of(&self, name: &str) -> Option<DestHash> {
        self.0.i2p_browsing().required().ok()?;
        let book = BrowsingStore::new(self.0.datastore());
        base32_decode_hash(&book.book_b32(name).await.ok()??).map(DestHash::new)
    }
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
    async fn leg(&self) -> Result<BuiltInLeg, Unavailable> {
        let session = &*self.0;
        let instance = &session.instance;
        if session.closed.load(Ordering::Acquire) {
            return Err(Unavailable::Closed);
        }
        instance.ensure(session.probing).await?;
        let running = instance.running.lock().expect("router run");
        let run = running.as_ref().ok_or(Unavailable::NotRunning)?;
        let control = run.control.as_ref().ok_or(Unavailable::NotRunning)?;
        // The driver waits for a source change without accepting addresses.
        // Do not enqueue a request that cannot complete in this generation.
        if control.diagnostics().borrow().state == State::Blocked(Reason::NeedsSources) {
            return Err(Unavailable::Blocked(Reason::NeedsSources));
        }
        let mut slot = session.leg.lock().expect("router leg");
        if session.closed.load(Ordering::Acquire) {
            return Err(Unavailable::Closed);
        }
        if instance.stopped.load(Ordering::Acquire) {
            return Err(Unavailable::Stopped);
        }
        let token = Arc::downgrade(&run.sockets);
        if let Some(binding) = slot.as_ref()
            && binding.run.ptr_eq(&token)
        {
            return Ok(binding.leg.clone());
        }
        let leg =
            BuiltInLeg::with_names(control.handle().clone(), session.options, run.names.clone())
                .with_lookup(Arc::new(AddressBook(instance.route.db.clone())));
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
    fn session_state(&self) -> watch::Receiver<SessionState> {
        self.0.state.subscribe()
    }
    fn capabilities(&self) -> Capabilities {
        BuiltInLeg::CAPABILITIES
    }
    async fn open(
        &self,
        peer: Peer<'_>,
        port: u16,
        caller: weaver_tunnel::i2p::session::Caller,
        first: weaver_tunnel::i2p::session::FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        if self.0.closed.load(Ordering::Acquire) {
            return Err(DialError::I2p(Unavailable::Closed.fault()));
        }
        self.leg()
            .await
            .map_err(|cause| DialError::I2p(cause.fault()))?
            .open(peer, port, caller, first)
            .await
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        I2pLeg::listen(&self.leg().await?).await
    }
    async fn bind_datagrams(
        &self,
        port: u16,
        takes: weaver_tunnel::i2p::session::DatagramKinds,
    ) -> Result<Box<dyn weaver_tunnel::i2p::I2pDatagrams>, DialError> {
        if self.0.closed.load(Ordering::Acquire) {
            return Err(DialError::I2p(Unavailable::Closed.fault()));
        }
        self.leg()
            .await
            .map_err(|cause| DialError::I2p(cause.fault()))?
            .bind_datagrams(port, takes)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::Unavailable;
    use weaver_i2p_router::driver::Reason;
    use weaver_tunnel::i2p::session::{Blocked, Fault, Lost, NoSessionCause, RouterDownCause};

    // An open the built-in router cannot serve says why: a shut session has
    // none, a router starting is not ready yet, a failed random source is
    // that, and every other cause is a router that is not up, for its own
    // reason.
    #[test]
    fn an_open_without_a_leg_answers_its_cause() {
        let down = |cause| Fault::Lost(Lost::RouterDown(cause));
        for (cause, fault) in [
            (Unavailable::Closed, Fault::NoSession(NoSessionCause::Shut)),
            (Unavailable::Starting, Fault::NotReady),
            (
                Unavailable::Blocked(Reason::RandomUnavailable),
                Fault::Random,
            ),
            (Unavailable::Stopped, down(RouterDownCause::Stopped)),
            (Unavailable::NotRunning, down(RouterDownCause::NotRunning)),
            (Unavailable::Failed, down(RouterDownCause::Failed)),
            (
                Unavailable::Blocked(Reason::NeedsSources),
                down(RouterDownCause::Blocked(Blocked::NeedsSources)),
            ),
            (
                Unavailable::Blocked(Reason::Storage),
                down(RouterDownCause::Blocked(Blocked::Storage)),
            ),
        ] {
            assert_eq!(cause.fault(), fault, "{cause:?}");
        }
    }
}
