// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Limit edits use the existing registry wake. The driver owns the meters
//! and acknowledges changes between transport turns.

use super::super::{
    Bandwidth, Configuration, I2pMode, NetworkRuntime, ProxiesNetworkPersistenceQueries,
};
use super::{Instance, NetDb, Route, unavailable};
use std::sync::Weak;
#[cfg(feature = "test-support")]
use tokio::sync::watch;
use weaver_i2p_router::driver::Reason;
use weaver_server_base::runtime::hardware_profile::{I2pAllowance, I2pMemory};
use weaver_server_db::persistence::i2p::Settings;
use weaver_server_net::bandwidth::limits::{ClassRates, tighter};
use weaver_tunnel::TunnelError;

#[derive(Default)]
pub(super) struct Global {
    saved: Option<Bandwidth>,
    scheduled: Option<Bandwidth>,
    allowance: I2pAllowance,
    memory: I2pMemory,
}

impl Configuration {
    pub(super) fn has_builtin_i2p(&self) -> bool {
        self.profiles
            .values()
            .any(|p| p.enabled && p.i2p_mode == I2pMode::BuiltIn)
    }

    // Called alongside the other saved network reads on a blocking worker.
    // Multiple profiles still share one router and one memory reservation.
    pub(in super::super) fn router_memory(&self, db: &NetDb) -> Result<I2pMemory, String> {
        if !self.has_builtin_i2p() {
            return Ok(I2pMemory::Disabled);
        }
        let store = db.datastore();
        db.run_sql_blocking_read(async move { Ok(Settings::i2p_memory(&store).await?) })
            .map_err(|error| error.to_string())
    }
}

impl Global {
    fn rates(&self) -> Option<ClassRates> {
        let saved = self.saved?;
        let scheduled = self.scheduled.unwrap_or_default();
        Some(ClassRates {
            download: tighter(saved.download_bps, scheduled.download_bps),
            upload: tighter(saved.upload_bps, scheduled.upload_bps),
        })
    }
}

impl Route {
    pub(in super::super) fn egress_rates(config: &Configuration, egress: u32) -> ClassRates {
        config
            .egresses
            .get(&egress)
            .map_or_else(ClassRates::default, |e| ClassRates {
                download: e.download_bps,
                upload: e.upload_bps,
            })
    }
}

impl Instance {
    pub(super) fn with_hardware(&self, settings: Settings) -> Settings {
        settings.with_allowance(self.global.lock().expect("router bandwidth").allowance)
    }

    pub(super) async fn effective_limits(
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
            let global = self.global_rates().await?;
            let egress = *r.rates.lock().expect("router rates");
            if settings.inherit_inbound {
                config.limits.inbound_kib = cap(tighter(global.download, egress.download))?;
            }
            if settings.inherit_outbound {
                config.limits.outbound_kib = cap(tighter(global.upload, egress.upload))?;
            }
        }
        Ok(config)
    }

    async fn global_rates(&self) -> Result<ClassRates, TunnelError> {
        if let Some(rates) = self.global.lock().expect("router bandwidth").rates() {
            return Ok(rates);
        }
        // A relay can start before the scheduler has published a rate.
        let db = self.route.db.clone();
        let saved = tokio::task::spawn_blocking(move || db.network_bandwidth())
            .await
            .map_err(|_| self.blocked(Reason::Storage))?
            .map_err(|_| self.blocked(Reason::Storage))?;
        let mut global = self.global.lock().expect("router bandwidth");
        global.saved.get_or_insert(saved);
        Ok(global.rates().expect("saved bandwidth"))
    }

    // Called under the start lock. A replacement cannot inherit an
    // acknowledgement meant for the previous generation.
    pub(super) async fn update_limits(&self, edit: Option<Settings>) -> Result<(), TunnelError> {
        if !self.live() {
            return Ok(());
        }
        let current = self
            .running
            .lock()
            .expect("router run")
            .as_ref()
            .map(|run| run.effective);
        let Some(current) = current else {
            return Ok(());
        };
        let mut next = self.with_hardware(edit.unwrap_or(current));
        next.router = self.effective_limits(next).await?;
        if !current.router.can_apply(next.router) {
            // Structural limits size the driver's queues and sockets.
            // Keep its route and let the relay or next demand start the
            // replacement under the latest profile.
            self.shutdown_locked().await;
            return Ok(());
        }
        if current.router != next.router {
            let update = self
                .running
                .lock()
                .expect("router run")
                .as_ref()
                .and_then(|run| run.control.as_ref())
                .map(|control| control.apply(next.router));
            if let Some(apply) = update {
                apply.await.map_err(|_| unavailable())?;
            }
        }
        if let Some(run) = self.running.lock().expect("router run").as_mut() {
            run.effective = next;
            #[cfg(feature = "test-support")]
            run.applied.send_if_modified(|now| {
                let rates = (
                    next.router.limits.inbound_kib,
                    next.router.limits.outbound_kib,
                );
                let changed = *now != rates;
                *now = rates;
                changed
            });
        }
        Ok(())
    }
}

impl NetworkRuntime {
    pub fn i2p_allowance(&self) -> I2pAllowance {
        self.embedded
            .global
            .lock()
            .expect("router bandwidth")
            .allowance
    }

    pub fn i2p_memory(&self) -> I2pMemory {
        self.embedded
            .global
            .lock()
            .expect("router bandwidth")
            .memory
    }

    pub(in super::super) fn set_i2p_memory(
        &self,
        memory: I2pMemory,
        initial: Option<I2pAllowance>,
    ) {
        let mut global = self.embedded.global.lock().expect("router bandwidth");
        global.memory = memory;
        if let Some(allowance) = initial {
            global.allowance = allowance;
        }
    }

    // An equal-sized pin affects the next profile change. Publish the
    // saved choice without replacing the current router or its sessions.
    pub(super) fn apply_memory_choice(&self, settings: Settings) {
        let choice = if settings.automatic.memory {
            I2pMemory::Automatic
        } else {
            I2pMemory::Manual(settings.router.memory_mib)
        };
        self.reloads.send_if_modified(|revision| {
            let mut global = self.embedded.global.lock().expect("router bandwidth");
            if global.memory == I2pMemory::Disabled || global.memory == choice {
                return false;
            }
            global.memory = choice;
            *revision += 1;
            true
        });
    }

    /// The pipeline publishes a resolved policy. Only the existing router
    /// watcher waits for a generation to drain or an update to finish.
    pub fn update_i2p_allowance(&self, allowance: I2pAllowance) {
        let mut global = self.embedded.global.lock().expect("router bandwidth");
        if global.allowance != allowance {
            global.allowance = allowance;
            self.embedded.changed();
        }
    }

    /// A schedule changes only the scheduled ceiling. An operator edit
    /// supplies the new saved rates and the remaining schedule, if any.
    pub fn update_i2p_bandwidth(&self, saved: Option<Bandwidth>, scheduled: Option<Bandwidth>) {
        let mut global = self.embedded.global.lock().expect("router bandwidth");
        let before = global.rates();
        if saved.is_some() {
            global.saved = saved;
        }
        global.scheduled = scheduled;
        if before != global.rates() {
            self.embedded.changed();
        }
    }

    pub(super) async fn refresh_i2p_rates(&self) {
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
            if instance.update_limits(None).await.is_err() {
                // A cap below the transport minimum (including zero) cannot
                // be rounded up. Revoke now and let the next demand retry.
                if let Some(run) = instance.running.lock().expect("router run").as_ref() {
                    run.sockets.revoke();
                }
            }
        }
    }

    #[cfg(feature = "test-support")]
    pub fn i2p_applied_rates(&self) -> watch::Receiver<(Option<u32>, Option<u32>)> {
        let key = self.i2p_route_key().unwrap();
        let instance = self.embedded.routes.lock().unwrap()[&key]
            .upgrade()
            .unwrap();
        instance
            .running
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .applied
            .subscribe()
    }
}
