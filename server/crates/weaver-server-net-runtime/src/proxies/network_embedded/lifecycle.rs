// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Inspect, update and retire the live router under the registry's edit lock.

use super::super::{I2pBrowsingState, NetworkRuntime};
#[cfg(feature = "test-support")]
use super::router;
use super::router::events::{Events, Role};
use super::storage_handle;
use crate::proxies::i2p_list::I2pLists;
use std::sync::{Arc, Weak, atomic::Ordering};
#[cfg(feature = "test-support")]
use tokio::sync::watch;
use weaver_i2p_router::driver::{Diagnostics, Reason, State};
use weaver_server_db::persistence::i2p::StoreFault;
use weaver_server_db::persistence::i2p::{BrowsingStore, ListChange, Settings, SqlRouterStore};

#[derive(Clone, Copy)]
enum Reset {
    Identity = 1,
    Routers = 2,
    History = 4,
}

type NameEdits = [(String, Option<weaver_i2p_router::DestHash>)];

// Refuse the whole change before any table is touched.
fn valid_names(edits: &NameEdits) -> bool {
    edits
        .iter()
        .all(|(key, _)| weaver_i2p_router::names::normalize(key).is_ok())
}

// Apply every edit, even after one fails, so each table ends the same way.
// A false result asks the caller to rebuild the table from storage.
fn edit_names(names: &mut weaver_i2p_router::names::Names, edits: &NameEdits) -> bool {
    edits.iter().fold(true, |applied, (key, target)| {
        let done = match target {
            Some(hash) => names.set(key, *hash).is_ok(),
            None => names.remove(key).is_ok(),
        };
        applied && done
    })
}

impl NetworkRuntime {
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

    pub fn i2p_store(&self) -> Result<Arc<SqlRouterStore>, StoreFault> {
        storage_handle(&self.embedded.store, &self.db)
    }

    /// Serialize the full save and apply cycle independently of route edits.
    /// Acquire before spawning so a cancelled request cannot queue work.
    pub async fn lock_i2p_mutations(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        self.embedded.mutations.clone().acquire_owned().await.ok()
    }

    /// Admit a change only when no other one is still applying, so a
    /// request never waits on the router. The permit outlives the request
    /// for the work that follows the save.
    pub fn try_lock_i2p_mutations(
        &self,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, tokio::sync::TryAcquireError> {
        self.embedded.mutations.clone().try_acquire_owned()
    }

    pub fn i2p_reload_pending(&self) -> bool {
        self.embedded.applied_epoch.load(Ordering::Acquire)
            != self.embedded.epoch.load(Ordering::Acquire)
    }

    /// A change is still applying: its permit is held for the work after
    /// the save (a reset runs under it), or a route refresh is owed. A reset
    /// that failed is no longer pending; it leaves the router blocked on
    /// storage. Reads atomics only and waits on nothing.
    pub fn i2p_change_pending(&self) -> bool {
        self.embedded.mutations.available_permits() == 0 || self.i2p_reload_pending()
    }

    /// The event record of each running generation, by role. A role held
    /// by more than one generation is reported once, for the first found.
    pub fn i2p_events(&self) -> Vec<(Role, Arc<Events>)> {
        let mut out: Vec<(Role, Arc<Events>)> = Vec::with_capacity(Role::ALL.len());
        for instance in self
            .embedded
            .routes
            .lock()
            .expect("router routes")
            .values()
            .filter_map(Weak::upgrade)
        {
            if let Some(run) = instance.running.lock().expect("router run").as_ref() {
                let role = if run.discovering {
                    Role::Discovering
                } else {
                    Role::Serving
                };
                if !out.iter().any(|(held, _)| *held == role) {
                    out.push((role, run.events.clone()));
                }
            }
        }
        out
    }

    pub fn i2p_diagnostics(&self) -> (State, Option<Diagnostics>) {
        let configured = self
            .configuration
            .read()
            .expect("network configuration")
            .has_builtin_i2p();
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
                let mut snapshot = control.diagnostics().borrow().clone();
                // Discovery temporarily runs a hidden generation for a saved relay.
                snapshot.outbound_only &= !run.discovering;
                return (snapshot.state, Some(snapshot));
            }
            let observed = *instance.state.lock().expect("router state");
            if observed != State::Idle {
                state = observed;
            }
        }
        // The retiring instance may already be absent from the saved graph.
        // Keep a failed checkpoint visible until the next successful stop.
        if self.embedded.checkpoint_failed.load(Ordering::Acquire)
            || self.embedded.pending_resets.load(Ordering::Acquire) != 0
        {
            state = State::Blocked(Reason::Storage);
        }
        (state, None)
    }
    async fn stop_i2p(&self) -> tokio::sync::SemaphorePermit<'_> {
        let permit = self.embedded.drain().await;
        // A leg reads the epoch for each hop and again for its signature.
        // Publish a new epoch only after the drain, under the same barrier
        // used by route compilation and configuration replacement.
        {
            let _configuration = self.configuration.write().expect("network configuration");
            let mut sessions = self.sessions.lock().expect("network sessions");
            sessions.retain(|key, _| key.built_in_epoch.is_none());
            self.embedded.epoch.fetch_add(1, Ordering::AcqRel);
        }
        self.embedded.changed();
        permit
    }
    /// A false result asks the caller to use the normal generation cutover.
    /// A concurrent start must either receive the new rates here or read
    /// them from the committed settings when it takes the start lock.
    pub async fn apply_i2p_limits(&self, mut old: Settings, next: Settings) -> bool {
        // Validation already matched the new id to the live resolver slot.
        old.dns_profile_id = next.dns_profile_id;
        if old == next {
            return true;
        }
        let allowance = self.i2p_allowance();
        let mut old = old.with_allowance(allowance);
        let next = next.with_allowance(allowance);
        if !old.router.can_apply(next.router) {
            return false;
        }
        // The effective counts already match, and the memory ceiling moves
        // live. Keep the new inheritance flags on the running instance for
        // future profile changes.
        let memory_changed = old.automatic.memory != next.automatic.memory
            || old.router.memory_mib != next.router.memory_mib;
        old.automatic = next.automatic;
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
            if instance.update_limits(Some(next)).await.is_err() {
                return false;
            }
        }
        if memory_changed {
            self.apply_memory_choice(next);
        }
        // A schedule may have changed the effective counts while this
        // edit waited for the start lock, retiring a relay in the process.
        if self.i2p_allowance() != allowance {
            self.embedded.changed();
        }
        true
    }

    /// Only future lookups use a changed name. The registry gate permits
    /// one running router and every leg shares its table. Wait for a start
    /// that may have loaded the table before the transaction committed.
    pub async fn apply_i2p_names(&self, edits: &NameEdits) -> bool {
        let _guard = self.embedded.edits.lock().await;
        let routes: Vec<_> = self
            .embedded
            .routes
            .lock()
            .expect("router routes")
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        if !valid_names(edits) {
            return false;
        }
        let mut applied = true;
        for instance in routes {
            let _start = instance.starting.lock().await;
            let running = instance.running.lock().expect("router run");
            if let Some(run) = running.as_ref() {
                applied &= edit_names(&mut run.names.lock(), edits);
            }
        }
        applied
    }

    /// Give every running router the names now in effect.
    async fn reload_i2p_names(&self) -> bool {
        let Ok(store) = self.i2p_store() else {
            return false;
        };
        let _guard = self.embedded.edits.lock().await;
        let routes: Vec<_> = match self.embedded.routes.lock() {
            Ok(routes) => routes.values().filter_map(Weak::upgrade).collect(),
            Err(_poisoned) => return false,
        };
        let mut applied = true;
        for instance in routes {
            let _start = instance.starting.lock().await;
            let Ok(table) = self.embedded.lists.name_table(&store).await else {
                return false;
            };
            let Ok(running) = instance.running.lock() else {
                return false;
            };
            if let Some(run) = running.as_ref() {
                applied &= run.names.lock().replace(table).is_ok();
            }
        }
        applied
    }

    /// The owner of the starter list in effect.
    pub fn i2p_lists(&self) -> &I2pLists {
        &self.embedded.lists
    }

    /// What runs of browsing I2P sites, and what it is asked to do.
    pub fn i2p_browsing(&self) -> &Arc<I2pBrowsingState> {
        &self.embedded.browsing
    }

    /// The browsing settings and the address book.
    pub fn i2p_browsing_store(&self) -> BrowsingStore {
        BrowsingStore::new(self.db.datastore())
    }

    /// Give the running router a saved change of its lists or names. Call
    /// with the permit of `lock_i2p_mutations`.
    pub async fn apply_i2p_change(&self, change: ListChange) {
        let applied = match change {
            ListChange::Unchanged => true,
            ListChange::Names(edits) => self.apply_i2p_names(&edits).await,
            ListChange::ListedNames => self.reload_i2p_names().await,
            ListChange::Bootstrap => false,
        };
        if !applied {
            self.restart_i2p().await;
        }
    }

    /// Give the running router a newer signed list. Call with the permit of
    /// `lock_i2p_mutations`.
    pub async fn apply_newer_i2p_list(&self) {
        // A router that is up needs no source, so it takes the names alone
        // and keeps its peers. One that is not starts again with the new
        // sources, which may be what it lacked.
        let change = match self.i2p_diagnostics().0 {
            State::Ready | State::Degraded | State::Building => ListChange::ListedNames,
            State::Off
            | State::Idle
            | State::Bootstrapping
            | State::Connecting
            | State::RouteDown
            | State::Blocked(_)
            | State::Stopping => ListChange::Bootstrap,
        };
        self.apply_i2p_change(change).await;
    }

    /// Whether every running router's names hold `name`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn i2p_knows(&self, name: &str) -> bool {
        let routes: Vec<_> = self
            .embedded
            .routes
            .lock()
            .expect("router routes")
            .values()
            .filter_map(Weak::upgrade)
            .collect();
        routes.iter().all(|instance| {
            instance
                .running
                .lock()
                .expect("router run")
                .as_ref()
                .is_some_and(|run| run.names.lock().resolve(name).is_ok())
        })
    }

    pub async fn restart_i2p(&self) {
        let _guard = self.embedded.edits.lock().await;
        drop(self.stop_i2p().await);
    }
    pub async fn reset_i2p_identity(&self) -> Result<(), StoreFault> {
        self.reset(Reset::Identity).await
    }
    pub async fn reset_i2p(
        &self,
        scope: weaver_i2p_router::recovery::Clear,
    ) -> Result<(), StoreFault> {
        use weaver_i2p_router::recovery::Clear;
        self.reset(match scope {
            Clear::Routers => Reset::Routers,
            Clear::History => Reset::History,
        })
        .await
    }
    async fn reset(&self, scope: Reset) -> Result<(), StoreFault> {
        let _guard = self.embedded.edits.lock().await;
        let _permit = self.stop_i2p().await;
        // Only a successful retry of the same explicit operation may
        // unblock a failed reset. An unrelated reload must not do so.
        let pending = &self.embedded.pending_resets;
        pending.fetch_or(scope as u8, Ordering::Release);
        let store = self.i2p_store()?;
        match scope {
            Reset::Identity => store.reset_identity().await,
            Reset::Routers => store.clear_routers().await,
            Reset::History => store.clear_history().await,
        }?;
        pending.fetch_and(!(scope as u8), Ordering::Release);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{edit_names, valid_names};
    use weaver_i2p_router::{DestHash, budget::Budget, names::Names};

    #[test]
    fn a_name_change_is_refused_whole_and_reaches_every_table() {
        let budget = Budget::new(64).unwrap();
        let mut tables = [Names::new(&budget).unwrap(), Names::new(&budget).unwrap()];
        let target = DestHash::new([7; 32]);
        let bad = [
            ("one.i2p".to_owned(), Some(target)),
            ("not a name".to_owned(), Some(target)),
        ];
        assert!(!valid_names(&bad));
        let good = [
            ("one.i2p".to_owned(), Some(target)),
            ("two.i2p".to_owned(), Some(target)),
        ];
        assert!(valid_names(&good));
        for table in &mut tables {
            assert!(edit_names(table, &good));
        }
        for table in &tables {
            assert_eq!(table.resolve("one.i2p"), Ok(target));
            assert_eq!(table.resolve("two.i2p"), Ok(target));
        }
        let mixed = [
            ("one.i2p".to_owned(), None),
            ("missing-from-the-table.i2p".to_owned(), None),
            ("two.i2p".to_owned(), None),
        ];
        assert!(valid_names(&mixed));
        assert!(edit_names(&mut tables[0], &mixed));
        assert!(tables[0].resolve("two.i2p").is_err());
    }
}
