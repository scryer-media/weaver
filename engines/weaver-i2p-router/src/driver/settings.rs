// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The route supplies the enabled families, listener and DNS policy.
//! Only the Bootstrap port may supply accepted sources.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Settings {
    pub limits: Limits,
    pub memory_mib: u32,
    /// Shared verification and cryptography threads for this router.
    pub workers: u8,
    pub udp_links: u16,
    pub addresses: u8,
    /// The most routers the directory holds. None fits them to the memory
    /// budget.
    pub routers: Option<u32>,
    pub ipv4: bool,
    pub ipv6: bool,
    pub relay: Option<crate::relay::Options>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            // Android uses the minimum budget exercised by the offline
            // pressure fixture. Device RSS requires a separate measurement.
            memory_mib: if cfg!(target_os = "android") { 64 } else { 128 },
            workers: crate::worker::DEFAULT_THREADS,
            udp_links: 128,
            addresses: 8,
            routers: None,
            ipv4: true,
            ipv6: false,
            relay: None,
        }
    }
}

impl Settings {
    /// Resolve inherited limits before starting. None means unlimited.
    pub fn validate(&self) -> Result<()> {
        if !(self.ipv4 || self.ipv6)
            || !budget::valid_memory_mib(self.memory_mib)
            || !(1..=crate::worker::MAX_THREADS).contains(&self.workers)
            || !(1..=64).contains(&self.addresses)
            || self.routers.is_some_and(|n| {
                !(crate::directory::MIN_ROUTERS..=crate::directory::MAX_ROUTERS).contains(&n)
            })
            || !(8..=4000).contains(&self.udp_links)
            || !(8..=2000).contains(&self.limits.links)
            || [self.limits.inbound_kib, self.limits.outbound_kib]
                .into_iter()
                .flatten()
                .any(|k| !(5..=10_000_000).contains(&k))
        {
            return Err(Error::Settings);
        }
        if self.routers.is_some() {
            let budget = Budget::configured(self.memory_mib).map_err(|_| Error::Settings)?;
            self.routers(&budget)?;
        }
        if let Some(p) = self.relay {
            p.validate()?;
            if !match p.family {
                crate::Family::V4 => self.ipv4,
                crate::Family::V6 => self.ipv6,
            } {
                return Err(Error::Settings);
            }
        }
        Ok(())
    }
    /// Worker, link and address counts size pools, queues and indices
    /// at startup. A route family or relay mode change replaces sockets.
    /// The memory ceiling moves live.
    pub fn can_apply(mut self, next: Self) -> bool {
        self.memory_mib = next.memory_mib;
        self.limits.inbound_kib = next.limits.inbound_kib;
        self.limits.outbound_kib = next.limits.outbound_kib;
        if let (Some(current), Some(new)) = (&mut self.relay, next.relay) {
            current.share_percent = new.share_percent;
            current.max_tunnels = new.max_tunnels;
            current.stop_after = new.stop_after;
        }
        self == next && next.validate().is_ok()
    }

    /// The routers the directory holds on `budget`.
    pub(crate) fn routers(&self, budget: &Budget) -> Result<usize> {
        crate::directory::routers_for(budget, self.routers).ok_or(Error::Settings)
    }

    pub fn socket_ceiling(&self) -> u32 {
        u32::from(self.limits.links) + u32::from(self.udp_links) + 4
    }
    pub(super) fn check_route(&self, caps: &Capabilities) -> Result<()> {
        // Disabled families must be absent at the provider, including
        // bootstrap and every socket obtained after an edit.
        if (caps.ipv4.is_some() && !self.ipv4) || (caps.ipv6.is_some() && !self.ipv6) {
            return Err(Error::Settings);
        }
        Ok(())
    }
}

pub struct Configured {
    router: Router,
    pub(super) settings: Settings,
}

impl Configured {
    pub fn new(
        net: Arc<dyn RouterNet>,
        port: Arc<dyn Bootstrap>,
        store: Arc<dyn RouterStore>,
        settings: Settings,
    ) -> Result<Self> {
        settings.validate()?;
        let budget = Budget::configured(settings.memory_mib)?;
        let router = Router::with_settings(net, port, store, budget, Some(settings))?;
        Ok(Self { router, settings })
    }

    #[cfg(test)]
    pub(crate) fn budget(&self) -> Budget {
        self.router.budget.clone()
    }

    /// Staying idle opens no sockets, fetches no source and performs no
    /// database writes. Resets are explicit even with no active torrents.
    pub(crate) async fn activate(
        &mut self,
        env: &mut impl Env,
        demand: Demand,
        reset: bool,
    ) -> Result<Option<Active<'_>>> {
        let s = self.settings;
        if !reset && !demand.active() && s.relay.is_none() {
            return Ok(None);
        }
        self.router
            .start_with_relay(env, s.limits, reset, s.relay)
            .await
            .map(Some)
    }
}
