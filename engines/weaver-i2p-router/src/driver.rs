// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One owner for a route, identity, storage and verified router records.
pub(crate) mod metrics;
mod runtime;
pub use runtime::Control;
mod settings;
pub use settings::{Configured, Settings};
mod status;
use crate::{
    Bootstrap, Capabilities, Env, Generation, RouterHash, RouterNet, RouterStore, SourceId,
    bootstrap::{self, Failure, Signer},
    budget::{self, Budget},
    directory::{self, Directory},
    recovery::{self, Recovery, Running},
    tcp::{self, Entropy, Limits, Link, Tcp, worker::Workers},
};
pub use metrics::{BootstrapTotals, MessageBytes, Reason, SourceIssue};
pub use status::{Demand, Diagnostics, State};
use std::{
    sync::Arc,
    time::{Duration, Instant, UNIX_EPOCH},
};
use tokio::sync::watch;

pub(crate) const MIN_KNOWN: usize = 50;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid router settings or route capabilities")]
    Settings,
    #[error(transparent)]
    Budget(#[from] budget::Error),
    #[error(transparent)]
    Storage(#[from] recovery::Error),
    #[error(transparent)]
    Bootstrap(#[from] bootstrap::Error),
    #[error(transparent)]
    Directory(#[from] directory::Error),
    #[error(transparent)]
    Tunnels(#[from] crate::tunnels::Error),
    #[error(transparent)]
    Link(#[from] tcp::Error),
    #[error(transparent)]
    Datagram(#[from] crate::udp::Error),
    #[error(transparent)]
    Reachability(#[from] crate::udp::reachability::Error),
    #[error(transparent)]
    Relay(#[from] crate::relay::Error),
    #[error("router route unavailable or changed")]
    Route,
    #[error("unavailable router")]
    Unknown,
    #[error("invalid clock")]
    Clock,
}

type Result<T> = std::result::Result<T, Error>;

pub struct Router {
    settings: Option<Settings>,
    net: Arc<dyn RouterNet>,
    port: Arc<dyn Bootstrap>,
    recovery: Recovery,
    workers: Arc<Workers>,
    budget: Budget,
}

pub struct Active<'a> {
    owner: &'a mut Router,
    caps: watch::Receiver<Capabilities>,
    generation: Generation,
    run: Running,
    directory: Directory,
    tcp: Arc<Tcp>,
    relay: crate::relay::Relay,
    listener: Option<Arc<dyn crate::Listener>>,
    incoming_udp: Option<crate::udp::Hub>,
    tier: Option<u8>,
    hidden: bytes::Bytes,
    reachable: bool,
    tunnels: crate::tunnels::Pool,
    addresses: Option<watch::Sender<()>>,
    retry: Retry,
    progress: metrics::Progress,
    counts: Arc<metrics::AddressBytes>,
}

#[derive(Default)]
struct Retry {
    at: Option<Instant>,
    failures: u8,
    complete: bool,
}

impl Retry {
    fn failed(&mut self, now: Instant) {
        let backoff = Duration::from_secs((30u64 << self.failures.min(6)).min(1800));
        self.at = now.checked_add(backoff);
        self.failures = self.failures.saturating_add(1);
    }
}

#[derive(Debug)]
pub enum Seed {
    Ready,
    Waiting(Instant),
    Imported {
        added: usize,
        single_source: bool,
        failures: Vec<(SourceId, Failure)>,
    },
}

fn check(caps: &watch::Receiver<Capabilities>, generation: Generation) -> Result<()> {
    let current = caps.borrow();
    if current.route.is_none() || current.generation != generation || caps.has_changed().is_err() {
        return Err(Error::Route);
    }
    Ok(())
}

impl Router {
    pub fn new(
        net: Arc<dyn RouterNet>,
        port: Arc<dyn Bootstrap>,
        store: Arc<dyn RouterStore>,
        budget: Budget,
    ) -> Result<Self> {
        let workers = Arc::new(Workers::new(budget.clone())?);
        let recovery = Recovery::new(store, budget.clone(), workers.clone());
        Ok(Self {
            settings: None,
            net,
            port,
            recovery,
            workers,
            budget,
        })
    }

    /// Start hidden. No listener or bootstrap fetch happens implicitly.
    /// A second start, including a reset, needs the prior run to end.
    pub async fn start(
        &mut self,
        env: &mut impl Env,
        limits: Limits,
        reset: bool,
    ) -> Result<Active<'_>> {
        self.start_with_relay(env, limits, reset, None).await
    }

    /// A reachable record cannot leave this driver until both of the
    /// advertised transports are bound on the saved route.
    pub async fn start_with_relay(
        &mut self,
        env: &mut impl Env,
        limits: Limits,
        reset: bool,
        policy: Option<crate::relay::Options>,
    ) -> Result<Active<'_>> {
        let caps = self.net.capabilities();
        let initial = caps.borrow().clone();
        let generation = initial.generation;
        let key = initial.route.ok_or(Error::Route)?;
        if initial.ipv4.is_none() && initial.ipv6.is_none() {
            return Err(Error::Settings);
        }
        if let Some(settings) = self.settings {
            settings.check_route(&initial)?;
        }
        let udp_links = self.settings.map_or(128, |s| s.udp_links);
        let mut directory = Directory::routed(self.budget.clone(), initial.clone())?;
        let endpoint = policy.map(|p| p.endpoint(&initial)).transpose()?;
        let mut run = self
            .recovery
            .start(env, caps.clone(), endpoint, reset)
            .await?;
        check(&caps, generation)?;
        self.net.retain_port(run.listen_port());
        let tier = policy.map(|p| p.tier(limits));
        let hidden = run.local();
        if let Some(band) = tier {
            run.publishable(env, band).await?;
        }
        run.restore(&mut directory, env).await?;
        check(&caps, generation)?;
        let needs_sources = self.settings.is_some()
            && (directory.len() < MIN_KNOWN || !directory.has_direct_floodfill())
            && self.port.sources().is_empty();
        let tcp = Tcp::with_workers(
            self.net.clone(),
            key,
            env,
            (self.budget.clone(), self.workers.clone()),
            limits,
            run.local(),
            run.static_key()?,
        )
        .await?;
        check(&caps, generation)?;
        // The listener needs the derived NTCP2 IV. The record sent in
        // outgoing handshakes stays hidden until a peer test succeeds.
        tcp.refresh(hidden.clone());
        let addresses = self.settings.map_or(8, |s| usize::from(s.addresses));
        let paths = (32 * (addresses + 1) * 2).min(4096);
        let tunnels =
            crate::tunnels::Pool::new(tcp.hash(), generation, self.budget.clone(), paths)?;
        tcp.shared
            .udp_slots
            .forget_permits(4000 - usize::from(udp_links));
        tcp.shared
            .udp_inbound
            .forget_permits(2000 - usize::from(udp_links) / 2);
        let relay =
            crate::relay::Relay::new(&tcp, run.encryption_key()?, policy, limits, env.now())?;
        let (listener, incoming_udp) = if let Some(p) = policy.filter(|_| !needs_sources) {
            let listener = tcp.listen().await?.listener;
            let mut udp =
                crate::udp::Hub::open(&tcp, p.family, udp_links, hidden.clone(), run.udp_keys()?)
                    .await?
                    .ok_or(Error::Route)?;
            udp.allow_incoming(true);
            (Some(Arc::from(listener)), Some(udp))
        } else {
            (None, None)
        };
        Ok(Active {
            relay,
            listener,
            incoming_udp,
            tier,
            hidden,
            reachable: false,
            addresses: None,
            tunnels,
            owner: self,
            caps,
            generation,
            run,
            directory,
            tcp: Arc::new(tcp),
            retry: Retry::default(),
            progress: Default::default(),
            counts: Arc::default(),
        })
    }
}

#[must_use = "continue driving a draining router until shutdown completes"]
pub enum Shutdown<'a> {
    Stopped,
    Draining(Box<Active<'a>>),
}

impl<'a> Active<'a> {
    pub fn relay(
        &mut self,
    ) -> Result<(
        &mut crate::relay::Relay,
        &mut crate::tunnels::Pool,
        Option<&mut crate::udp::Hub>,
    )> {
        check(&self.caps, self.generation)?;
        Ok((
            &mut self.relay,
            &mut self.tunnels,
            self.incoming_udp.as_mut(),
        ))
    }
    pub async fn accept(&self, env: &impl Env) -> Result<tcp::Accepted<'_>> {
        let listener = self.listener.as_deref().ok_or(Error::Route)?;
        Ok(self.tcp.accept_on(env, listener).await?)
    }
    pub async fn publish_due(&mut self, env: &mut impl Env) -> Result<usize> {
        check(&self.caps, self.generation)?;
        let Some(tier) = self.tier else { return Ok(0) };
        if !self.reachable {
            self.relay.retry_publication(env.now());
            return Ok(0);
        }
        if !self.relay.publication_due(env.now()) {
            return Ok(0);
        }
        let ms = tcp::wall(env)?;
        let peers =
            self.directory
                .closest(self.tcp.hash().as_bytes(), crate::UnixSeconds(ms / 1000), 3)?;
        let signed = self.run.publishable(env, tier).await?;
        self.tcp.refresh(signed.clone());
        if let Some(port) = self.incoming_udp.as_mut() {
            port.refresh(signed.clone());
        }
        Ok(self.relay.publish(env, signed, &peers).await?)
    }
    /// After tracker shutdown the owner continues driving the relay until
    /// this returns true or the route is revoked.
    pub fn begin_stop(&mut self, env: &impl Env) -> bool {
        self.addresses.take();
        self.relay.begin_stop(env.now());
        self.relay.tick(&mut self.tunnels, env.now());
        self.relay.stopped()
    }
    pub fn reachability(
        &self,
        family: crate::Family,
    ) -> Result<crate::udp::reachability::Controller> {
        check(&self.caps, self.generation)?;
        let (_, intro) = self.run.udp_keys()?;
        Ok(crate::udp::reachability::Controller::new(
            &self.owner.budget,
            self.generation,
            family,
            self.hash(),
            self.run.signing_seed()?,
            &intro,
        )?)
    }

    /// Transfer ownership for a bounded signature operation. A result
    /// cannot be returned to a driver on a replacement route.
    pub async fn udp_control<T: Send + 'static>(
        &self,
        mut controller: crate::udp::reachability::Controller,
        op: impl FnOnce(&mut crate::udp::reachability::Controller, Generation) -> T + Send + 'static,
    ) -> Result<(crate::udp::reachability::Controller, T)> {
        let route = &self.tcp.shared.route;
        let generation = self.generation;
        let done = route
            .guard(self.owner.workers.run(generation, 32768, move || {
                let result = op(&mut controller, generation);
                Ok((controller, result))
            }))
            .await?;
        Ok(route.take(done)?)
    }

    pub async fn udp(&self, family: crate::Family, links: u16) -> Result<Option<crate::udp::Hub>> {
        check(&self.caps, self.generation)?;
        if self.owner.settings.is_some_and(|s| links > s.udp_links) {
            return Err(Error::Settings);
        }
        if self
            .incoming_udp
            .as_ref()
            .is_some_and(|hub| hub.family() == family)
        {
            return Err(Error::Route);
        }
        let keys = self.run.udp_keys()?;
        Ok(crate::udp::Hub::open(&self.tcp, family, links, self.hidden.clone(), keys).await?)
    }

    pub fn addresses(
        &mut self,
        limit: usize,
    ) -> crate::address::Result<(
        crate::address::RouterHandle,
        crate::address::transport::Requests,
    )> {
        if self
            .owner
            .settings
            .is_some_and(|s| limit > usize::from(s.addresses))
        {
            return Err(crate::address::Error::Settings);
        }
        if self.addresses.is_some() || self.relay.draining() {
            return Err(crate::address::Error::Busy);
        }
        let (running, rx) = watch::channel(());
        let address_workers =
            Workers::new(self.owner.budget.clone()).map_err(|_| crate::address::Error::Down)?;
        let mut pair = crate::address::transport::Requests::bind(
            self.owner.budget.clone(),
            self.caps.clone(),
            self.generation,
            limit,
            Arc::new(address_workers),
            rx,
        )?;
        pair.1.counts = self.counts.clone();
        self.addresses = Some(running);
        Ok(pair)
    }
    pub fn hash(&self) -> RouterHash {
        self.tcp.hash()
    }
    pub fn known(&self) -> usize {
        self.directory.len()
    }
    fn needs_seed(&self) -> bool {
        self.known() < MIN_KNOWN || !self.directory.has_direct_floodfill()
    }
    pub fn generation(&self) -> Generation {
        self.generation
    }
    pub fn directory(&mut self) -> &mut Directory {
        &mut self.directory
    }

    pub fn paths(&mut self) -> Result<(&mut Directory, &mut crate::tunnels::Pool)> {
        check(&self.caps, self.generation)?;
        Ok((&mut self.directory, &mut self.tunnels))
    }

    pub async fn clear(&mut self, scope: recovery::Clear) -> Result<()> {
        check(&self.caps, self.generation)?;
        self.run.clear(&mut self.directory, scope).await?;
        if matches!(scope, recovery::Clear::Routers) {
            self.retry = Retry::default();
            self.progress.blocked = None;
        }
        Ok(())
    }

    pub async fn seed(&mut self, env: &impl Env, signers: &[Signer]) -> Result<Seed> {
        check(&self.caps, self.generation)?;
        let now_ms = env
            .wall()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Clock)?
            .as_millis()
            .try_into()
            .map_err(|_| Error::Clock)?;
        self.directory.expire(now_ms);
        if !self.needs_seed() {
            self.retry.at = None;
            self.progress.blocked = None;
            return Ok(Seed::Ready);
        }
        if let Some(at) = self.retry.at
            && at > env.now()
        {
            if self.retry.complete && self.directory.has_direct_floodfill() {
                return Ok(Seed::Ready);
            }
            return Ok(Seed::Waiting(at));
        }
        let fetched = bootstrap::fetch(
            self.owner.net.as_ref(),
            self.owner.port.as_ref(),
            signers,
            &self.owner.workers,
            &self.owner.budget,
            now_ms,
        )
        .await;
        self.import_seed(env, fetched)
    }

    fn import_seed(
        &mut self,
        env: &impl Env,
        fetched: std::result::Result<crate::Routed<bootstrap::Batch>, bootstrap::Error>,
    ) -> Result<Seed> {
        check(&self.caps, self.generation)?;
        let mut batch = match fetched {
            Ok(batch) if batch.generation == self.generation => batch.value,
            Ok(_) | Err(bootstrap::Error::Route) => return Err(Error::Route),
            Err(error) => {
                self.progress.failed(&error, self.owner.port.sources());
                if matches!(error, bootstrap::Error::Failed(_)) {
                    self.retry.failed(env.now())
                }
                return Err(error.into());
            }
        };
        let single_source = batch.single_source;
        let failures = std::mem::take(&mut batch.failures);
        let mut added = Ok(0);
        batch.apply(|record| {
            if let Ok(count) = added {
                added = self
                    .directory
                    .bootstrap(record)
                    .map(|changed| count + usize::from(changed));
            }
        });
        let added = added?;
        check(&self.caps, self.generation)?;
        self.retry = Retry {
            complete: true,
            at: self
                .needs_seed()
                .then(|| env.now() + Duration::from_secs(300)),
            ..Default::default()
        };
        self.progress
            .imported(added, &failures, single_source, self.owner.port.sources());
        Ok(Seed::Imported {
            added,
            single_source,
            failures,
        })
    }

    pub async fn connect(
        &self,
        env: &impl Env,
        peer: RouterHash,
        entropy: Entropy,
    ) -> Result<Link> {
        check(&self.caps, self.generation)?;
        let target = self.directory.get(&peer).ok_or(Error::Unknown)?;
        Ok(self.tcp.connect_verified(env, target, entropy).await?)
    }

    pub async fn save_due(&mut self, env: &impl Env) -> Result<()> {
        check(&self.caps, self.generation)?;
        self.run.save_due(&mut self.directory, env).await?;
        Ok(())
    }

    pub async fn shutdown(mut self, env: &impl Env) -> Result<Shutdown<'a>> {
        if !self.begin_stop(env) {
            return Ok(Shutdown::Draining(Box::new(self)));
        }
        self.listener = None;
        self.incoming_udp = None;
        self.tcp.shared.route.retire();
        self.run.shutdown(&mut self.directory, env).await?;
        Ok(Shutdown::Stopped)
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        // Links and outbound UDP hubs can be owned by the caller. Even
        // a cancelled shutdown must fence them on an unchanged route.
        self.tcp.shared.route.retire();
    }
}
