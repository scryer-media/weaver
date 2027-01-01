// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Browsing I2P sites runs on a route of its own that nobody edits: the one
//! path the saved routes reach the built-in I2P router on, and nothing else.
//! It is made anew with each configuration and never stored.

use super::*;
use crate::proxies::i2p_list::Failure;
use tokio::sync::watch;
use weaver_server_db::persistence::i2p::{
    BrowsingBind, BrowsingSettings, BrowsingStore, I2pResult,
};
use weaver_server_net::proxies::network::only_through;
use weaver_tunnel::i2p::proxy::Slots;

/// Why browsing has no route.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrowsingUnrouted {
    /// No saved route ends in an enabled built-in I2P proxy.
    NoPath,
    /// Saved routes end in built-in I2P proxies on different paths.
    PathsDiffer,
}

/// What the browser proxy's listener is doing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BrowsingListener {
    /// Browsing is off, or has no route.
    #[default]
    Off,
    Listening,
    Failed(BrowsingBindFault),
}

/// Why the browser proxy could not listen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BrowsingBindFault {
    /// Another program, or Weaver itself, listens on the port.
    PortInUse,
    /// The system lets this user not listen on the port.
    NotPermitted,
    Other,
}

impl BrowsingBindFault {
    pub fn of(error: &std::io::Error) -> Self {
        match error.kind() {
            std::io::ErrorKind::AddrInUse => Self::PortInUse,
            std::io::ErrorKind::PermissionDenied => Self::NotPermitted,
            _ => Self::Other,
        }
    }
}

/// What runs of browsing, and what it is asked to do. Nothing of it is
/// stored: a restart finds all of it again.
#[derive(Default)]
pub struct I2pBrowsingState {
    settings: watch::Sender<u64>,
    book: watch::Sender<u64>,
    // The last of `book`'s asks that was answered.
    answered: std::sync::atomic::AtomicU64,
    failure: Mutex<Option<Failure>>,
    listener: watch::Sender<BrowsingListener>,
    slots: Slots,
}

// Each is only ever replaced whole, so a holder that panicked leaves nothing
// half written.
fn held<T>(lock: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    lock.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl I2pBrowsingState {
    /// The saved settings changed: the listener reads them again.
    pub fn settings_saved(&self) {
        self.settings.send_modify(|saves| *saves += 1);
    }

    /// Rings with each `settings_saved`.
    pub fn settings_saves(&self) -> watch::Receiver<u64> {
        self.settings.subscribe()
    }

    /// Ask for the newest address book.
    pub fn want_book(&self) {
        self.book.send_modify(|asks| *asks += 1);
    }

    /// Rings with each `want_book`.
    pub fn book_wanted(&self) -> watch::Receiver<u64> {
        self.book.subscribe()
    }

    /// The update that began with `ask` ended, well or not.
    pub fn answered_book(&self, ask: u64) {
        self.answered
            .store(ask, std::sync::atomic::Ordering::Release);
    }

    /// Whether an update that was asked for has not ended yet.
    pub fn book_updating(&self) -> bool {
        self.answered.load(std::sync::atomic::Ordering::Acquire) != *self.book.borrow()
    }

    /// Why the last update gave no book, until one succeeds.
    pub fn book_failure(&self) -> Option<Failure> {
        *held(&self.failure)
    }

    pub fn note_book(&self, failure: Option<Failure>) {
        *held(&self.failure) = failure;
    }

    pub(in crate::proxies) fn slots(&self) -> Slots {
        self.slots.clone()
    }

    pub fn listener(&self) -> watch::Receiver<BrowsingListener> {
        self.listener.subscribe()
    }

    pub fn note_listener(&self, listener: BrowsingListener) {
        self.listener.send_replace(listener);
    }
}

// Whether the operator has browsing on, in a build that has it.
pub(super) fn wanted(db: &NetDb) -> Result<bool, ReloadError> {
    if db.i2p_browsing().required().is_err() {
        return Ok(false);
    }
    let store = BrowsingStore::new(db.datastore());
    Ok(db.run_sql_blocking_read(async move { Ok(store.settings().await?.enabled) })?)
}

impl Configuration {
    // The route browsing takes: the path of the built-in I2P proxies, which
    // must be one, with the DNS profile of the first route that takes it. Of
    // several proxies on it, that with the lowest id is named.
    fn browsing_route(&self) -> Result<RoutingPolicy, BrowsingUnrouted> {
        let mut policies: Vec<_> = self
            .policies
            .iter()
            .filter(|(consumer, _)| **consumer != Consumer::I2pBrowsing)
            .collect();
        policies.sort_by_cached_key(|(consumer, _)| consumer.key());
        let policies = policies.into_iter().map(|(_, policy)| policy);
        let mut path = None;
        let mut found: Option<(u32, u32, Vec<u32>, u32)> = None;
        for policy in policies.chain(&self.ownerless) {
            for (_, egress, ids) in test_via::paths(&policy.route(), &self.pools) {
                let Some((proxy, beneath)) = ids.split_last() else {
                    continue;
                };
                if !self
                    .profiles
                    .get(proxy)
                    .is_some_and(|p| p.enabled && p.i2p_mode == I2pMode::BuiltIn)
                {
                    continue;
                }
                let this = embedded::path_key(self, egress, beneath);
                if path.replace(this).is_some_and(|other| other != this) {
                    return Err(BrowsingUnrouted::PathsDiffer);
                }
                if found.as_ref().is_none_or(|(held, ..)| proxy < held) {
                    found = Some((*proxy, egress, beneath.to_vec(), policy.dns_profile()));
                }
            }
        }
        let (proxy, egress, beneath, dns) = found.ok_or(BrowsingUnrouted::NoPath)?;
        Ok(RoutingPolicy {
            dns_profile_id: Some(dns),
            ..only_through(egress, &beneath, proxy)
        })
    }

    // Give browsing its route while it is on and there is one. A row stored
    // under its key is no one's: the route is not the operator's to edit.
    pub(super) fn route_browsing(&mut self, enabled: bool) {
        let key = Consumer::I2pBrowsing;
        self.policies.remove(&key);
        self.consumers.remove(&key);
        if enabled && let Ok(route) = self.browsing_route() {
            self.policies.insert(key, route);
            self.consumers.insert(key);
        }
    }
}

impl NetworkRuntime {
    /// Whether this build has browsing in it.
    pub fn i2p_browsing_built(&self) -> bool {
        self.db.i2p_browsing().required().is_ok()
    }

    /// The interfaces this install offers to listen on, in order.
    pub fn i2p_browsing_binds(&self) -> &'static [BrowsingBind] {
        BrowsingBind::offered(self.db.deployment())
    }

    /// The interfaces listened on where `stored` is saved.
    pub fn i2p_browsing_bind(&self, stored: BrowsingBind) -> BrowsingBind {
        stored.in_effect(self.db.deployment())
    }

    /// The settings browsing runs on: those saved, on interfaces this install
    /// offers. A build without browsing has it off.
    pub async fn i2p_browsing_settings(&self) -> I2pResult<BrowsingSettings> {
        let mut settings = if self.i2p_browsing_built() {
            self.i2p_browsing_store().settings().await?
        } else {
            BrowsingSettings::default()
        };
        settings.bind = self.i2p_browsing_bind(settings.bind);
        Ok(settings)
    }

    /// Whether browsing has a route as configured, or would once enabled.
    pub fn i2p_browsing_routed(&self) -> Result<(), BrowsingUnrouted> {
        self.configuration
            .read()
            .expect("network configuration")
            .browsing_route()
            .map(|_| ())
    }
}
