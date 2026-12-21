// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One owner for a route, identity, storage and verified router records.
mod deltas;
pub(crate) mod metrics;
mod runtime;
pub use runtime::Control;
mod settings;
pub use settings::{Configured, Settings};
mod status;
use crate::{
    Bootstrap, Capabilities, Env, Generation, RouterHash, RouterNet, RouterStore, SourceId,
    bootstrap::{self, Signer},
    budget::{self, Budget},
    directory::{self, Directory},
    recovery::{self, Recovery, Running},
    tcp::{self, Entropy, Limits, Link, Tcp},
    worker::Workers,
};
pub use metrics::{
    AddressEvents, BootstrapTotals, BuildRefusals, Discard, Discards, DropReason, Drops,
    EXPIRY_SLOTS, FIRST_ANSWER_BOUNDS, FirstFragment, FragmentExpiries, IssueReason, LeaseSets,
    MessageBytes, NumberedPass, RECENT_SEED_PASSES, Reason, SeedPass, SeedPasses, SourceIssue,
    Ssu2Discard, Ssu2Discards, StreamEvents, Transports, VerifyFailures,
};
pub use status::{Demand, Diagnostics, State};
#[cfg(test)]
use std::time::UNIX_EPOCH;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::watch;

pub(crate) const MIN_KNOWN: usize = 50;

/// A hidden router signs the record it sends in handshakes again this often,
/// as i2pd does: peers refuse one published an hour ago or more.
const HIDDEN_REFRESH: Duration = Duration::from_secs(30 * 60);
/// A signing that failed is tried again after this.
const HIDDEN_RETRY: Duration = Duration::from_secs(60);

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
    #[error("random source unavailable")]
    Random,
}

type Result<T> = std::result::Result<T, Error>;
type SeedResult = std::result::Result<crate::Routed<bootstrap::Batch>, bootstrap::Error>;

pub(crate) struct Router {
    settings: Option<Settings>,
    net: Arc<dyn RouterNet>,
    port: Arc<dyn Bootstrap>,
    recovery: Recovery,
    workers: Arc<Workers>,
    budget: Budget,
}

pub(crate) struct Active<'a> {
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
    /// When the hidden record is signed again.
    hidden_at: Instant,
    reachable: bool,
    tunnels: crate::tunnels::Pool,
    /// TunnelData already seen at this router's own inbound endpoints.
    endpoints: crate::relay::data::replay::Filter,
    addresses: Option<watch::Sender<()>>,
    retry: Retry,
    progress: metrics::Progress,
    counts: Arc<metrics::AddressBytes>,
}

#[derive(Default)]
struct Retry {
    at: Option<Instant>,
    failures: u8,
    /// Passes in a row that imported but added no current record.
    idle_passes: u8,
    complete: bool,
}

impl Retry {
    fn failed(&mut self, now: Instant) {
        let backoff = Duration::from_secs((30u64 << self.failures.min(6)).min(1800));
        self.at = now.checked_add(backoff);
        self.failures = self.failures.saturating_add(1);
    }
    /// A pass that added no current record waits the ordinary 300 s, then
    /// twice as long after each such pass in a row, at most 1800 s.
    fn idle(&mut self, now: Instant) {
        let backoff = Duration::from_secs((300u64 << self.idle_passes.min(3)).min(1800));
        self.at = now.checked_add(backoff);
        self.idle_passes = self.idle_passes.saturating_add(1);
    }
}

#[cfg(test)]
#[derive(Debug)]
pub enum Seed {
    Ready,
    Waiting(Instant),
    Imported { added: usize, single_source: bool },
}

fn check(caps: &watch::Receiver<Capabilities>, generation: Generation) -> Result<()> {
    if !Capabilities::current(caps, generation, None) {
        return Err(Error::Route);
    }
    Ok(())
}

impl Router {
    #[cfg(test)]
    pub fn new(
        net: Arc<dyn RouterNet>,
        port: Arc<dyn Bootstrap>,
        store: Arc<dyn RouterStore>,
        budget: Budget,
    ) -> Result<Self> {
        Self::with_settings(net, port, store, budget, None)
    }

    fn with_settings(
        net: Arc<dyn RouterNet>,
        port: Arc<dyn Bootstrap>,
        store: Arc<dyn RouterStore>,
        budget: Budget,
        settings: Option<Settings>,
    ) -> Result<Self> {
        let threads = settings.unwrap_or_default().workers;
        let workers =
            Arc::new(Workers::with_threads(budget.clone(), threads).map_err(tcp::Error::from)?);
        let routers = settings.unwrap_or_default().routers(&budget)?;
        let recovery = Recovery::new(store, budget.clone(), workers.clone(), routers);
        Ok(Self {
            settings,
            net,
            port,
            recovery,
            workers,
            budget,
        })
    }

    /// Start hidden. No listener or bootstrap fetch happens implicitly.
    /// A second start, including a reset, needs the prior run to end.
    #[cfg(test)]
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
        // Every key below is drawn from the source: never start without it.
        env.check_random().map_err(|_| Error::Random)?;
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
        let routers = self.settings.unwrap_or_default().routers(&self.budget)?;
        let mut directory = Directory::for_route(self.budget.clone(), initial.clone(), routers)?;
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
            && (directory.current() < MIN_KNOWN || !directory.has_current_direct_floodfill())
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
        // Fixed tunnel state, charged where the pool's indices are.
        let endpoints = crate::relay::data::replay::Filter::endpoints(
            &self.budget,
            crate::budget::Class::Control,
        )?;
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
            hidden_at: env.now() + HIDDEN_REFRESH,
            reachable: false,
            addresses: None,
            tunnels,
            endpoints,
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
pub(crate) enum Shutdown<'a> {
    Stopped,
    Draining(Box<Active<'a>>),
}

impl<'a> Active<'a> {
    #[cfg(test)]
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
    #[cfg(test)]
    pub async fn accept(&self, env: &impl Env) -> Result<tcp::Accepted<'_>> {
        let listener = self.listener.as_deref().ok_or(Error::Route)?;
        Ok(self.tcp.accept_on(env, listener).await?)
    }
    #[cfg(test)]
    pub(crate) async fn publish_due(&mut self, env: &mut impl Env) -> Result<usize> {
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
    #[cfg(test)]
    pub async fn udp_control<T: Send + 'static>(
        &self,
        mut controller: crate::udp::reachability::Controller,
        op: impl FnOnce(&mut crate::udp::reachability::Controller, Generation) -> T + Send + 'static,
    ) -> Result<(crate::udp::reachability::Controller, T)> {
        let route = &self.tcp.shared.route;
        let generation = self.generation;
        Ok(route
            .guard_job(self.owner.workers.run(generation, 32768, move || {
                let result = op(&mut controller, generation);
                (controller, result)
            }))
            .await?)
    }

    #[cfg(test)]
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
        let mut pair = crate::address::transport::Requests::bind(
            self.owner.budget.clone(),
            self.caps.clone(),
            self.generation,
            limit,
            self.owner.workers.clone(),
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
    /// The known routers published within the age the network treats as
    /// current. Only these count towards having enough routers.
    pub fn current(&self) -> usize {
        self.directory.current()
    }
    // Older records stay usable, but only current ones end a reseed:
    // a batch of old records must not hold off a further source or pass.
    fn needs_seed(&self) -> bool {
        self.current() < MIN_KNOWN || !self.directory.has_current_direct_floodfill()
    }
    #[cfg(test)]
    pub(crate) fn workers(&self) -> Arc<Workers> {
        self.owner.workers.clone()
    }

    #[cfg(test)]
    pub fn generation(&self) -> Generation {
        self.generation
    }
    #[cfg(test)]
    pub fn directory(&mut self) -> &mut Directory {
        &mut self.directory
    }

    #[cfg(test)]
    pub async fn clear(&mut self, scope: recovery::Clear) -> Result<()> {
        check(&self.caps, self.generation)?;
        self.run.clear(&mut self.directory, scope).await?;
        if matches!(scope, recovery::Clear::Routers) {
            self.retry = Retry::default();
            self.progress.blocked = None;
        }
        Ok(())
    }

    fn seed_due(&mut self, now: Instant, stalled: bool) -> bool {
        if !stalled && !self.needs_seed() {
            self.retry.at = None;
            self.progress.blocked = None;
            return false;
        }
        self.retry.at.is_none_or(|at| at <= now)
    }

    /// One reseed pass over the accepted sources, asked in `sources`'s
    /// order.
    fn fetch_seed(
        &mut self,
        now_ms: u64,
        signers: Arc<Vec<Signer>>,
        sources: Vec<SourceId>,
    ) -> impl Future<Output = SeedResult> + use<> {
        self.retry.at = None;
        let net = self.owner.net.clone();
        let port = self.owner.port.clone();
        let workers = self.owner.workers.clone();
        let budget = self.owner.budget.clone();
        async move {
            bootstrap::fetch(
                net.as_ref(),
                port.as_ref(),
                sources,
                &signers,
                &workers,
                &budget,
                now_ms,
            )
            .await
        }
    }

    #[cfg(test)]
    pub(crate) async fn seed(&mut self, env: &impl Env, signers: &[Signer]) -> Result<Seed> {
        check(&self.caps, self.generation)?;
        let now_ms = tcp::wall(env)?;
        self.directory.expire(now_ms);
        if !self.seed_due(env.now(), false) {
            return Ok(match self.retry.at {
                Some(at)
                    if !self.retry.complete || !self.directory.has_current_direct_floodfill() =>
                {
                    Seed::Waiting(at)
                }
                _ => Seed::Ready,
            });
        }
        // In the operator's order, so these tests know which source is
        // asked first; the runtime shuffles it for each pass.
        let sources = self.owner.port.sources();
        let fetched = self
            .fetch_seed(now_ms, Arc::new(signers.to_vec()), sources)
            .await;
        let (added, single_source) = self.import_seed(env, fetched)?;
        Ok(Seed::Imported {
            added,
            single_source,
        })
    }

    fn import_seed(&mut self, env: &impl Env, fetched: SeedResult) -> Result<(usize, bool)> {
        check(&self.caps, self.generation)?;
        let mut batch = match fetched {
            Ok(batch) if batch.generation == self.generation => batch.value,
            Ok(_) | Err(bootstrap::Error::Route) => return Err(Error::Route),
            Err(error) => {
                self.progress.failed(&error, self.owner.port.sources());
                if let bootstrap::Error::Failed(rejected) = &error {
                    self.retry.failed(env.now());
                    self.seed_events(env, crate::events::Pass::Failed, &rejected.report, 0);
                }
                return Err(error.into());
            }
        };
        let single_source = batch.single_source;
        let failures = std::mem::take(&mut batch.failures);
        let mut report = batch.report;
        // A record the directory refuses is skipped and counted; it never
        // ends the import of the records after it.
        let mut added = 0;
        let current = self.current();
        batch.apply(|record| {
            use crate::events::{Admission, Event, NetDb, RecordSource, Refusal};
            let result = match self.directory.bootstrap(record) {
                Ok(changed) => {
                    added += usize::from(changed);
                    if changed {
                        Admission::Added
                    } else {
                        Admission::Unchanged
                    }
                }
                Err(error) => {
                    report.skipped.add(bootstrap::Skip::of(&error));
                    Admission::Refused(Refusal::of(&error))
                }
            };
            env.emit(&Event::NetDb(NetDb::Record {
                source: RecordSource::Reseed,
                result,
            }));
        });
        check(&self.caps, self.generation)?;
        if !self.needs_seed() {
            self.retry = Retry {
                complete: true,
                ..Default::default()
            };
        } else if self.current() > current {
            self.retry = Retry {
                complete: true,
                at: Some(env.now() + Duration::from_secs(300)),
                ..Default::default()
            };
        } else {
            // A pass that adds no current record is not progress: it never
            // asks the sources sooner than a productive pass would, and
            // each such pass in a row waits longer.
            self.retry.complete = true;
            self.retry.idle(env.now());
        }
        let tally = bootstrap::Report {
            tried: report.tried,
            productive: report.productive,
            skipped: Default::default(),
        };
        self.progress.imported(
            added,
            report,
            &failures,
            single_source,
            self.owner.port.sources(),
        );
        self.seed_events(env, crate::events::Pass::Imported, &tally, added);
        Ok((added, single_source))
    }

    /// A reseed pass's events: each failed source, then the pass.
    fn seed_events(
        &self,
        env: &impl Env,
        outcome: crate::events::Pass,
        report: &bootstrap::Report,
        added: usize,
    ) {
        use crate::events::{Event, Reseed};
        for issue in self.progress.issues.iter() {
            env.emit(&Event::Reseed(Reseed::SourceFailed {
                position: issue.position,
                reason: issue.reason,
            }));
        }
        let narrow = |n: usize| u16::try_from(n).unwrap_or(u16::MAX);
        env.emit(&Event::Reseed(Reseed::Finished {
            outcome,
            tried: narrow(report.tried),
            productive: narrow(report.productive),
            imported: u32::try_from(added).unwrap_or(u32::MAX),
        }));
    }

    #[cfg(test)]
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

    #[cfg(test)]
    pub(crate) async fn save_due(&mut self, env: &impl Env) -> Result<()> {
        check(&self.caps, self.generation)?;
        let mut save = None;
        self.service_maintenance(env, env.now(), false, &mut save, |_| {});
        if let Some(mut batch) = save {
            batch.finish(&mut self.run, &mut self.directory).await;
        }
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
