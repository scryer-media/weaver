// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Start one generation on demand and retain the writer permit until shutdown.

use super::{Instance, Running, Unavailable, rates::driver_config, router, storage_handle};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::watch;
use weaver_i2p_router::{
    Generation,
    driver::{Configured, Reason, State},
    names,
};
use weaver_server_db::persistence::i2p::{NameTarget, Settings};
use weaver_tunnel::i2p::NamesLock;

// A cancelled consumer may disappear while activation is inside the store.
// Revoke the leg immediately. The driver retains the generation permit until
// its in-flight work has ended, even if nobody receives its Control.
struct Activation<'a>(Option<&'a router::Sockets>);

impl Drop for Activation<'_> {
    fn drop(&mut self) {
        if let Some(sockets) = self.0.take() {
            sockets.revoke();
        }
    }
}

impl Instance {
    pub(super) async fn shutdown(&self) {
        let _start = self.starting.lock().await;
        self.shutdown_locked().await;
    }

    /// The caller holds the start lock through the last checkpoint.
    pub(super) async fn shutdown_locked(&self) {
        let run = self.running.lock().expect("router run").take();
        if let Some(mut run) = run
            && let Some(control) = run.control.take()
        {
            match control.shutdown().await {
                Ok(()) => {
                    *self.state.lock().expect("router state") = State::Idle;
                    self.checkpoint_failed.store(false, Ordering::Release);
                }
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
    pub(super) fn live(&self) -> bool {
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
            && run.effective.router.relay.is_some()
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

    pub(super) async fn ensure(self: &Arc<Self>, probing: bool) -> Result<(), Unavailable> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(Unavailable::Stopped);
        }
        if self.live() {
            return Ok(());
        }
        if probing {
            return Err(Unavailable::NotRunning);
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
            router::follow(&mut status).await;
            if let Some(instance) = instance.upgrade() {
                instance.live();
            }
        });
        Ok(())
    }

    pub(super) fn blocked(&self, reason: Reason) -> Unavailable {
        *self.state.lock().expect("router state") = State::Blocked(reason);
        Unavailable::Blocked(reason)
    }

    async fn start(&self) -> Result<Running, Unavailable> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(Unavailable::Stopped);
        }
        static GENERATION: AtomicU64 = AtomicU64::new(1);
        let permit = self
            .gate
            .clone()
            .try_acquire_owned()
            .map_err(|_| Unavailable::Starting)?;
        if self.stopped.load(Ordering::Acquire) {
            return Err(Unavailable::Stopped);
        }
        // A failed delete must never bring the old identity or state back.
        // Check under the same permit that fenced the reset transaction.
        if self.pending_resets.load(Ordering::Acquire) != 0 {
            return Err(self.blocked(Reason::Storage));
        }
        let permit = Arc::new(permit);
        let r = &self.route;
        *self.state.lock().expect("router state") = State::Connecting;
        let storage = |_| self.blocked(Reason::Storage);
        let store =
            storage_handle(&self.store, &r.db).map_err(|_| self.blocked(Reason::Storage))?;
        let generation_store = store.for_generation();
        let settings = store.settings().await.map_err(storage)?;
        if settings
            .dns_profile_id
            .is_some_and(|id| id != i64::from(r.dns.load(Ordering::Acquire)))
        {
            return Err(self.blocked(Reason::InvalidSources));
        }
        let settings = self.with_hardware(settings);
        let config = self.effective_limits(settings).await?;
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
        .map_err(|unfit| match unfit {
            // Whatever the cause, a route that cannot carry the saved
            // transport is none.
            router::Unfit::Settings
            | router::Unfit::Endpoint
            | router::Unfit::Path
            | router::Unfit::Interrupted
            | router::Unfit::Held
            | router::Unfit::Sockets
            | router::Unfit::Route(_)
            | router::Unfit::Unopened => self.blocked(Reason::NoTransport),
        })?;
        let discovering = sockets.discovering();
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
        let configured = Configured::new(
            sockets.clone(),
            bootstrap,
            generation_store,
            driver_config(config, discovering),
        )
        .map_err(|e| {
            *self.state.lock().expect("router state") = State::failure(&e);
            Unavailable::Failed
        })?;
        let mut entries = Vec::<NameTarget>::new();
        loop {
            let cursor = entries.last().map(|row| row.name.as_str());
            let page = store.name_targets(cursor, 64).await.map_err(storage)?;
            if entries.len() + page.rows.len() > names::MAX_NAMES {
                return Err(self.blocked(Reason::Storage));
            }
            entries.extend(page.rows);
            if !page.more {
                break;
            }
        }
        *self.sockets.lock().expect("router sockets") = Arc::downgrade(&sockets);
        if self.stopped.load(Ordering::Acquire) {
            return Err(Unavailable::Stopped);
        }
        let mut activation = Activation(Some(&sockets));
        let events = Arc::new(router::events::Events::new());
        let control = configured
            .serve_guarded(
                router::SystemEnv::new(events.clone()),
                signers,
                permit.clone(),
            )
            .await
            .map_err(|e| {
                *self.state.lock().expect("router state") = State::failure(&e);
                Unavailable::Failed
            })?;
        let mut names = control
            .handle()
            .names()
            .map_err(|_| self.blocked(Reason::Storage))?;
        for entry in entries {
            names
                .set(&entry.name, entry.hash)
                .map_err(|_| self.blocked(Reason::Storage))?;
        }
        if self.stopped.load(Ordering::Acquire) {
            return Err(Unavailable::Stopped);
        }
        activation.0 = None;
        drop(activation);
        Ok(Running {
            effective: Settings {
                router: config,
                ..settings
            },
            #[cfg(feature = "test-support")]
            applied: watch::Sender::new((config.limits.inbound_kib, config.limits.outbound_kib)),
            control: Some(control),
            discovering,
            events,
            lifetime: watch::Sender::new(()),
            names: Arc::new(NamesLock::new(names)),
            sockets,
            _permit: permit,
        })
    }
}
