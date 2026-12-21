// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The driver's control plane and the lifetime of one generation.
use super::*;

pub struct Control {
    handle: address::RouterHandle,
    diagnostics: watch::Receiver<Diagnostics>,
    pub(super) initial: Settings,
    updates: tokio::sync::mpsc::Sender<Update>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
}

impl Control {
    pub fn is_finished(&self) -> bool {
        self.task.is_finished() || self.diagnostics.has_changed().is_err()
    }

    pub fn handle(&self) -> &address::RouterHandle {
        &self.handle
    }
    pub fn diagnostics(&self) -> watch::Receiver<Diagnostics> {
        self.diagnostics.clone()
    }
    /// Resolve inherited rates before applying. Complete once the owner
    /// updates both directions and the relay between transport turns.
    pub fn apply(&self, settings: Settings) -> impl Future<Output = Result<()>> + use<> {
        let initial = self.initial;
        let updates = self.updates.clone();
        async move {
            if !initial.can_apply(settings) {
                return Err(Error::Settings);
            }
            let (done, applied) = oneshot::channel();
            updates
                .send(Update { settings, done })
                .await
                .map_err(|_| Error::Route)?;
            applied.await.map_err(|_| Error::Route)
        }
    }
    pub async fn shutdown(self) -> Result<()> {
        self.stop.send_replace(true);
        self.task.await.map_err(|_| Error::Route)?
    }
}

impl Configured {
    /// Call on first demand. Each environment clone must draw fresh
    /// independent entropy and share the same monotonic timeline.
    pub async fn serve<E: Env + Clone + Sync>(
        self,
        env: E,
        signers: Vec<Signer>,
    ) -> Result<Control> {
        self.serve_guarded(env, signers, ()).await
    }

    /// Like [`Self::serve`], but the driver owns the generation guard through
    /// activation, all pending writes and shutdown. Cancelling either the
    /// startup or shutdown waiter cannot release it while the owner runs.
    pub async fn serve_guarded<E: Env + Clone + Sync>(
        self,
        env: E,
        signers: Vec<Signer>,
        guard: impl Send + 'static,
    ) -> Result<Control> {
        let (ready, started) = oneshot::channel();
        let (stop, stopping) = watch::channel(false);
        let initial = self.settings;
        let (updates, changes) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(async move {
            // Drop the generation's resources before releasing its guard.
            let _guard = guard;
            let mut configured = self;
            let mut env = env;
            if ready.is_closed() {
                return Ok(());
            }
            let demand = Demand {
                downloading: 1,
                ..Demand::default()
            };
            let mut active = configured
                .activate(&mut env, demand, false)
                .await?
                .ok_or(Error::Settings)?;
            check(&active.caps, active.generation)?;
            if active.needs_seed() && active.owner.port.sources().is_empty() {
                active.progress.blocked = Some(Reason::NeedsSources);
            }
            let count = active.owner.settings.unwrap_or_default().addresses;
            let (handle, requests) = active
                .addresses(count.into())
                .map_err(|_| Error::Settings)?;
            let (status, diagnostics) = watch::channel(active.diagnostics(Owner::Router));
            let result = if ready.send((handle, diagnostics)).is_ok() {
                active
                    .drive_with_updates(&mut env, requests, signers, stopping, &status, changes)
                    .await
            } else {
                // Activation may have written the crash marker. Finish a
                // clean stop without driving a cancelled caller's requests.
                Ok(())
            };
            // A revoked generation cannot checkpoint under a replacement
            // route. Preserve the last durable state and the crash marker.
            let result = match result.and_then(|()| check(&active.caps, active.generation)) {
                Err(error) => Err(error),
                Ok(()) => match active.shutdown(&env).await {
                    Ok(Shutdown::Stopped) => Ok(()),
                    Ok(Shutdown::Draining(draining)) => {
                        // The drive loop has already ended. Retire the remaining
                        // generation before publishing the failure.
                        drop(draining);
                        Err(Error::Route)
                    }
                    Err(error) => Err(error),
                },
            };
            status.send_modify(|s| {
                s.state = result.as_ref().err().map_or(State::Off, State::failure)
            });
            result
        });
        let Ok((handle, diagnostics)) = started.await else {
            task.await.map_err(|_| Error::Route)??;
            return Err(Error::Route);
        };
        Ok(Control {
            handle,
            diagnostics,
            initial,
            updates,
            stop,
            task,
        })
    }
}
