// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A saved relay holds its route independently of tracker demand.

use super::super::{I2pMode, NetworkRuntime, test_via};
use super::{Instance, path_key};
use std::sync::{Arc, atomic::Ordering};
use weaver_i2p_router::{
    RouteKey,
    driver::{Reason, State},
};
use weaver_tunnel::pipe::Dialer;

impl NetworkRuntime {
    pub(super) async fn start_relay(&self) {
        let _guard = self.embedded.edits.lock().await;
        if self.embedded.pending_resets.load(Ordering::Acquire) != 0 {
            return;
        }
        let Ok(key) = self.i2p_route_key() else {
            return;
        };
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
            for (_, egress, ids) in test_via::paths(&policy.route(), &config.pools) {
                let Some((last, prefix)) = ids.split_last() else {
                    continue;
                };
                let Some(p) = config.profiles.get(last) else {
                    continue;
                };
                if !p.enabled
                    || p.i2p_mode != I2pMode::BuiltIn
                    || blocked.contains(&egress)
                    || path_key(&config, egress, prefix) != key
                {
                    continue;
                }
                // A path that does not build is skipped. Another policy may
                // reach the same router on a path that does.
                let Ok(bottom) = Self::bottom(&config, egress, p.timeout()) else {
                    continue;
                };
                if !self.builds(&config, &ids, bottom) {
                    continue;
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

    fn builds(
        &self,
        config: &super::super::Configuration,
        ids: &[u32],
        bottom: Arc<weaver_tunnel::pipe::Egress>,
    ) -> bool {
        let mut stage: Arc<dyn Dialer> = bottom.clone();
        for (i, id) in ids.iter().enumerate() {
            match self.hop(config, *id, stage, bottom.clone(), &ids[..i]) {
                Ok(next) => stage = next,
                Err(_) => return false,
            }
        }
        true
    }
}
