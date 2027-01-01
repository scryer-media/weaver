// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A saved relay holds its route independently of tracker demand.

use super::super::{I2pMode, NetworkRuntime, SessionTenant, test_via};
use super::{Instance, path_key};
use std::collections::HashSet;
use std::sync::{Arc, atomic::Ordering};
use std::time::Duration;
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
                    Reason::InvalidSources
                        | Reason::NeedsSources
                        | Reason::NeedsDns
                        | Reason::UnreadableIdentity
                )
            )
        {
            self.embedded.retry.notify_one();
        }
    }
    fn saved_relay(&self, key: RouteKey) -> Option<Arc<Instance>> {
        let blocked = self.quota_blocked_egresses();
        let config = self.configuration.read().expect("network configuration");
        let found = Self::relay_path_builds(&config, &blocked, key, |egress, ids, timeout| {
            Self::bottom(&config, egress, timeout)
                .is_ok_and(|bottom| self.builds(&config, ids, bottom))
        });
        if !found {
            return None;
        }
        let instance = self
            .embedded
            .routes
            .lock()
            .expect("router routes")
            .get(&key)?
            .upgrade()?;
        *self.embedded.relay.lock().expect("relay") = Some(instance.clone());
        Some(instance)
    }

    // Whether a saved path reaches the router at `key` and `builds`. A path
    // that does not build is skipped: another policy may reach the same
    // router on a path that does.
    fn relay_path_builds(
        config: &super::super::Configuration,
        blocked: &HashSet<u32>,
        key: RouteKey,
        mut builds: impl FnMut(u32, &[u32], Duration) -> bool,
    ) -> bool {
        for policy in config.saved_policies() {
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
                    || path_key(config, egress, prefix) != key
                {
                    continue;
                }
                if builds(egress, &ids, p.timeout()) {
                    return true;
                }
            }
        }
        false
    }

    fn builds(
        &self,
        config: &super::super::Configuration,
        ids: &[u32],
        bottom: Arc<weaver_tunnel::pipe::Egress>,
    ) -> bool {
        let mut stage: Arc<dyn Dialer> = bottom.clone();
        for (i, id) in ids.iter().enumerate() {
            match self.hop(
                config,
                *id,
                stage,
                bottom.clone(),
                &ids[..i],
                SessionTenant::Torrents,
            ) {
                Ok(next) => stage = next,
                Err(_) => return false,
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::{Configuration, NetworkRuntime};
    use super::path_key;
    use crate::proxies::{
        Consumer, EgressInterface, LegPath, ProxyProfile, RouteLeg, RoutingPolicy, Rung,
        SYSTEM_EGRESS_ID, TorrentScope,
    };
    use std::collections::{HashMap, HashSet};

    fn built_in(id: u32) -> ProxyProfile {
        weaver_json::from_value(weaver_json::json!({
            "id": id, "name": format!("i2p-{id}"), "kind": "I2p", "enabled": true,
            "host": "", "port": 0, "tunnel_addresses": [], "mtu": 1500,
            "timeout_seconds": 5, "revision": 1, "i2p_mode": "BuiltIn"
        }))
        .unwrap()
    }

    // One saved route whose ladder tries `rungs` in order on the System
    // egress.
    fn configuration(rungs: &[u32]) -> Configuration {
        Configuration {
            consumers: HashSet::new(),
            consumer_labels: Vec::new(),
            egresses: HashMap::from([(SYSTEM_EGRESS_ID, EgressInterface::system())]),
            profiles: rungs.iter().map(|id| (*id, built_in(*id))).collect(),
            pools: HashMap::new(),
            policies: HashMap::from([(
                Consumer::Torrent(TorrentScope::Default),
                RoutingPolicy {
                    legs: vec![RouteLeg {
                        egress_id: SYSTEM_EGRESS_ID,
                        weight: 100,
                        path: LegPath::Ladder {
                            rungs: rungs.iter().map(|id| Rung::Proxy { id: *id }).collect(),
                            direct_fallback: false,
                        },
                    }],
                    ..Default::default()
                },
            )]),
            ownerless: Vec::new(),
            warnings: HashMap::new(),
            before_budget: HashMap::new(),
            webrtc_ports: false,
            socket_ledger: HashMap::new(),
            dns: Default::default(),
        }
    }

    #[test]
    fn a_relay_path_that_does_not_build_is_skipped_for_the_next() {
        let config = configuration(&[10, 11]);
        let key = path_key(&config, SYSTEM_EGRESS_ID, &[]);
        let mut tried = Vec::new();
        assert!(NetworkRuntime::relay_path_builds(
            &config,
            &HashSet::new(),
            key,
            |_, ids, _| {
                tried.push(ids.to_vec());
                ids == [11]
            }
        ));
        assert_eq!(tried, [vec![10], vec![11]]);
    }

    #[test]
    fn no_relay_path_builds_when_none_does_or_its_egress_is_blocked() {
        let config = configuration(&[10, 11]);
        let key = path_key(&config, SYSTEM_EGRESS_ID, &[]);
        assert!(!NetworkRuntime::relay_path_builds(
            &config,
            &HashSet::new(),
            key,
            |_, _, _| false
        ));
        assert!(!NetworkRuntime::relay_path_builds(
            &config,
            &HashSet::from([SYSTEM_EGRESS_ID]),
            key,
            |_, _, _| true
        ));
    }
}
