// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::net::IpAddr;
use weaver_tunnel::{
    TunnelError, TunnelStream,
    bridge::ConnectionOutcome,
    pipe::{Purpose, Resolution},
};

// A fetch attempt owns one concrete path for both DNS validation and HTTP.
pub struct FetchAttempt {
    // Whose route it is.
    consumer: Consumer,
    route: Arc<LiveNetworkRoute>,
    guard: Arc<Revocable>,
    stage: Arc<dyn Dialer>,
    purpose: Purpose,
    pacing: Option<Arc<weaver_nntp::transfer::ServerTransferControl>>,
    legacy_status: Arc<ConsumerRoute>,
    selected_proxy: Option<u32>,
    ladder: Option<Arc<Fallback>>,
    rung: usize,
    transport_error: Mutex<Option<Arc<DialError>>>,
    // The attempt's latest dial went through its path and was taken on the
    // leg: what a request on it fails of next is the destination's doing.
    carried: std::sync::atomic::AtomicBool,
    // Told as a dial goes through.
    connected: tokio::sync::Notify,
    setups: Mutex<Vec<weaver_tunnel::pipe::SetupHandle>>,
    last_member: bool,
    // The leg's final attempt this sync: no later rung, and no direct
    // fallback, remains after it.
    last_attempt: bool,
    // The addresses the fetch checked for each host, so a dial uses exactly
    // those instead of resolving again.
    addresses: Mutex<HashMap<String, Vec<IpAddr>>>,
    // A torrent route's own names: torrent routes share their legs, and a
    // fetch for one names by its route's profile, not the leg's.
    names: Option<Arc<weaver_tunnel::pipe::NamesSlot>>,
}
impl FetchAttempt {
    // The names the fetch's lookups and dials use.
    fn names(&self) -> Option<weaver_tunnel::pipe::Names> {
        match &self.names {
            Some(slot) => slot.get(),
            None => self.guard.names(),
        }
    }
    pub async fn cancelled(&self) {
        self.guard.cancelled().await;
    }
    pub fn take_transport_error(&self) -> Option<Arc<DialError>> {
        self.transport_error
            .lock()
            .expect("fetch transport error")
            .take()
    }
    // Whether the attempt's latest dial went through its path, with no
    // lookup on it since.
    pub fn carried(&self) -> bool {
        self.carried.load(std::sync::atomic::Ordering::Acquire)
    }
    // Waits for a dial of the attempt to go through its path.
    pub async fn connected(&self) {
        self.connected.notified().await;
    }
    // The proxy the attempt's path leaves through, when it leaves through
    // one.
    pub fn exit_proxy(&self) -> Option<u32> {
        self.selected_proxy
    }
    // Where the route runs the attempt's leg now, if it still runs it.
    fn place(&self) -> Option<usize> {
        self.route
            .weighted
            .position_of(&(self.guard.clone() as Arc<dyn Dialer>))
    }
    // Whether the route still runs the leg the attempt was listed on,
    // wherever it now sits. One it no longer runs carries nothing more.
    pub fn leg_current(&self) -> bool {
        self.place().is_some()
    }
    // Whether `other` is an attempt on the same rung of the same leg, as
    // the members of one pool rung are.
    pub fn same_rung(&self, other: &FetchAttempt) -> bool {
        Arc::ptr_eq(&self.guard, &other.guard) && self.rung == other.rung
    }
    // A request the path carried failed at its destination. The setups it
    // rode reached their end; the stage, rung, leg and route status hear
    // nothing, as a request that fails says nothing of the path.
    pub fn request_failed(&self) {
        if self.guard.is_revoked() {
            return;
        }
        for setup in std::mem::take(&mut *self.setups.lock().expect("fetch setup")) {
            setup.complete(true);
        }
    }
    fn dial_failed(&self, error: DialError) -> TunnelError {
        let error = Arc::new(error);
        *self.transport_error.lock().expect("fetch transport error") = Some(error.clone());
        weaver_tunnel::HopFault::DialShared(error).engine()
    }
    pub fn report(&self, error: Option<&DialError>) {
        if self.guard.is_revoked() {
            return;
        }
        for setup in std::mem::take(&mut *self.setups.lock().expect("fetch setup")) {
            setup.complete(error.is_none());
        }
        self.stage.report_request(error);
        // One failed member is not a failed pool rung while another can be tried.
        if error.is_some() && !self.last_member {
            return;
        }
        if let Some(ladder) = &self.ladder {
            ladder.report_rung(self.rung, error);
        }
        match (error, self.selected_proxy) {
            (Some(error), Some(id)) if error.is_path_evidence() => {
                self.legacy_status.fail_dial(id, error)
            }
            (None, id) => self.legacy_status.success(id),
            _ => {}
        }
        // A failed rung is not a failed leg while a later rung, or the direct
        // fallback, is still to be tried this sync. A connection's dialer
        // reports one outcome to its leg after every rung has had its turn;
        // a fetch's attempts report the same way, or two cooling rungs would
        // take the leg down before the fallback behind them ever ran.
        if error.is_some() && !self.last_attempt {
            return;
        }
        // A leg the route no longer runs hears nothing.
        if let Some(position) = self.place() {
            self.route.weighted.report_external(
                position,
                &(self.guard.clone() as Arc<dyn Dialer>),
                error,
            );
        }
    }
}
#[async_trait::async_trait]
impl FetchPath for FetchAttempt {
    // The addresses `host` is reached at, as the attempt's exit resolves
    // it, or `Unresolved` when the exit proxy is handed the name.
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        // A lookup starts a hop: what the hop's request fails of is the
        // path's until its own dial goes through.
        self.carried
            .store(false, std::sync::atomic::Ordering::Release);
        if self.guard.is_revoked() {
            return Err(DialError::Skipped(weaver_tunnel::Skip::LegRevoked));
        }
        weaver_tunnel::pipe::Names::scope(self.names(), self.stage.resolve(host)).await
    }
    // Pins the checked addresses a direct dial of `host` uses.
    fn pin(&self, host: &str, addresses: Vec<IpAddr>) {
        self.addresses
            .lock()
            .expect("fetch addresses")
            .insert(host.to_owned(), addresses);
    }
    fn route(&self) -> Option<Consumer> {
        Some(self.consumer)
    }
    fn budget(&self) -> Duration {
        self.stage.budget()
    }
    fn body_failed(&self) {
        self.request_failed();
    }
}
#[async_trait::async_trait]
impl TunnelProvider for FetchAttempt {
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.dial_observed(host, port, Arc::default()).await
    }
    async fn dial_observed(
        &self,
        host: &str,
        port: u16,
        observed: Arc<ConnectionOutcome>,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.carried
            .store(false, std::sync::atomic::Ordering::Release);
        let host = host.trim_matches(['[', ']']);
        let addresses = self
            .addresses
            .lock()
            .expect("fetch addresses")
            .get(host)
            .cloned()
            .unwrap_or_default();
        let target = Target {
            host: host.into(),
            port,
            purpose: self.purpose.clone(),
            addresses,
        };
        let mut dialed = weaver_tunnel::pipe::Names::scope(
            self.names(),
            self.guard.dial_using(self.stage.as_ref(), &target),
        )
        .await
        .map_err(|error| self.dial_failed(error))?;
        dialed.path.rung = self.selected_proxy.map(|_| self.rung);
        // A leg the route stopped running under the dial refuses it. That is
        // no evidence either way: it is kept as the dial's outcome, so the
        // request it fails is not read as the path's, and the walk skips the
        // leg's other attempts.
        self.place()
            .ok_or_else(|| DialError::Skipped(weaver_tunnel::Skip::LegChanged))
            .and_then(|position| {
                self.route.weighted.track_external(
                    position,
                    &(self.guard.clone() as Arc<dyn Dialer>),
                    &mut dialed,
                )
            })
            .map_err(|error| self.dial_failed(error))?;
        self.carried
            .store(true, std::sync::atomic::Ordering::Release);
        self.connected.notify_one();
        let outcome = dialed.outcome.clone();
        observed.on_failure(move || outcome.failed());
        let outcome = dialed.outcome.clone();
        observed.on_close(move || outcome.closed());
        if let Some(setup) = dialed.setup.take() {
            self.setups.lock().expect("fetch setup").push(setup);
        }
        // Keep connection accounting alive until the bridge releases its stream.
        Ok(Box::new(FetchStream {
            inner: weaver_tunnel::direct::DirectStream::from_stream(dialed.stream.into_tunnel()),
            outcome: dialed.outcome,
            pacing: self.pacing.clone(),
            waiting: None,
            pending: Vec::new(),
            offset: 0,
        }))
    }
    fn describe(&self) -> String {
        self.stage.describe()
    }
}
struct FetchStream {
    inner: weaver_tunnel::direct::DirectStream,
    outcome: Arc<ConnectionOutcome>,
    pacing: Option<Arc<weaver_nntp::transfer::ServerTransferControl>>,
    waiting: Option<std::pin::Pin<Box<dyn std::future::Future<Output = Duration> + Send>>>,
    pending: Vec<u8>,
    offset: usize,
}
impl Drop for FetchStream {
    fn drop(&mut self) {
        self.outcome.closed();
    }
}
impl tokio::io::AsyncRead for FetchStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use std::task::Poll;
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.pacing.is_none() {
            let before = buf.filled().len();
            let result = std::pin::Pin::new(&mut self.inner).poll_read(cx, buf);
            self.outcome.read(buf.filled().len() - before);
            return result;
        }
        loop {
            if let Some(waiting) = &mut self.waiting {
                if waiting.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                self.waiting = None;
            }
            if self.offset < self.pending.len() {
                let count = buf.remaining().min(self.pending.len() - self.offset);
                buf.put_slice(&self.pending[self.offset..self.offset + count]);
                self.offset += count;
                if self.offset == self.pending.len() {
                    self.pending.clear();
                    self.offset = 0;
                }
                return Poll::Ready(Ok(()));
            }
            let this = self.as_mut().get_mut();
            this.pending.resize(8192, 0);
            let mut read = tokio::io::ReadBuf::new(&mut this.pending);
            let result = std::pin::Pin::new(&mut this.inner).poll_read(cx, &mut read);
            let count = read.filled().len();
            this.pending.truncate(count);
            match result {
                Poll::Ready(Ok(())) if count > 0 => {
                    self.outcome.read(count);
                    if let Some(pacing) = self.pacing.clone() {
                        self.waiting =
                            Some(Box::pin(async move { pacing.pace_read_async(count).await }));
                    }
                }
                result => return result,
            }
        }
    }
}
impl tokio::io::AsyncWrite for FetchStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
// Slack past the route's own budget before a dial is given up. The route
// books a leg that ran out of time against that leg, so its deadline comes
// first.
const ROUTE_BUDGET_BACKSTOP: Duration = Duration::from_secs(1);

// Why a consumer that keeps the whole stream got none.
pub(crate) enum OpenFault {
    // It has no route now.
    Route,
    Dial(DialError),
}

// Such a stream. What it reads is paced and counted as every read on its
// egress is; what it sends is counted in the egress's upload total.
pub(crate) struct RoutedStream {
    inner: Box<dyn TunnelStream>,
    network: Arc<NetworkRuntime>,
    egress: u32,
}
impl tokio::io::AsyncRead for RoutedStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}
impl tokio::io::AsyncWrite for RoutedStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let result = std::pin::Pin::new(&mut self.inner).poll_write(cx, buf);
        if let std::task::Poll::Ready(Ok(sent)) = &result {
            self.network.record_sent_bytes(self.egress, *sent as u64);
        }
        result
    }
    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
impl NetworkRuntime {
    // Opens a connection to `target` on `consumer`'s saved route, which holds
    // `connections` of them at once, and nowhere else: a route that is down,
    // or gone, gives no stream.
    pub(crate) async fn open_stream(
        self: &Arc<Self>,
        consumer: Consumer,
        connections: u16,
        connect_timeout: Duration,
        target: &Target,
    ) -> Result<RoutedStream, OpenFault> {
        let route = self
            .route(consumer, connections, connect_timeout)
            .map_err(|_| OpenFault::Route)?;
        let dialed = tokio::time::timeout(
            route.weighted.budget() + ROUTE_BUDGET_BACKSTOP,
            route.weighted.dial(target),
        )
        .await
        .unwrap_or_else(|_| {
            Err(DialError::Timeout {
                stage: weaver_tunnel::pipe::TimedOut::NetworkRoute,
            })
        })
        .map_err(OpenFault::Dial)?;
        let egress = dialed.path.egress;
        Ok(RoutedStream {
            inner: self.paced_stream(dialed),
            network: Arc::clone(self),
            egress,
        })
    }
    // A connection a route's dialer opened, for a consumer that keeps the
    // whole stream: its reads are paced and counted on the egress it leaves
    // from, and its place on its leg is given back when it is dropped.
    fn paced_stream(&self, dialed: Dialed) -> Box<dyn TunnelStream> {
        if let Some(setup) = dialed.setup {
            setup.complete(true);
        }
        Box::new(FetchStream {
            inner: weaver_tunnel::direct::DirectStream::from_stream(dialed.stream.into_tunnel()),
            outcome: dialed.outcome,
            pacing: self
                .egress_controls
                .get(weaver_nntp::transfer::StableServerId(dialed.path.egress)),
            waiting: None,
            pending: Vec::new(),
            offset: 0,
        })
    }
    // Counts bytes sent over an egress in its upload total.
    pub(crate) fn record_sent_bytes(&self, egress_id: u32, sent: u64) {
        if sent > 0
            && let Some(policy) = &self.quota_policy
        {
            policy.record_egress_upload(egress_id, sent);
        }
    }
    // The paths one HTTP fetch for `consumer` may take, in the order it
    // tries them.
    pub fn fetch_attempts(
        &self,
        consumer: Consumer,
        legacy_status: Arc<ConsumerRoute>,
    ) -> Result<Vec<Arc<FetchAttempt>>, RouteError> {
        let purpose = match consumer {
            Consumer::Rss(feed) => Purpose::Feed { feed },
            // The search for SMB servers asks each one that answers what it is.
            Consumer::Outbound
            | Consumer::SignIn
            | Consumer::CrossSeedSearch
            | Consumer::I2pBrowsing
            | Consumer::ShareDiscovery => Purpose::Outbound,
            Consumer::Server(_) | Consumer::Post(_) => {
                return Err(RouteError::NoFetches(FetchlessRoute::Server));
            }
            Consumer::Share(_) => return Err(RouteError::NoFetches(FetchlessRoute::Share)),
            Consumer::Torrent(_) => Purpose::TorrentHttp,
        };
        let route = self.route(consumer, 1, Duration::from_secs(30))?;
        self.attempts_on(route, consumer, purpose, legacy_status, None)
    }
    // The paths one HTTP fetch may take on leg `position` of the route
    // `consumer` is running, and on no other leg. The route is taken as it
    // runs: nothing is built or resized for the fetch, so a route that is
    // not running, or a leg that is down, gives no path. A server's leg
    // carries such a fetch as any other fetch Weaver makes.
    pub fn leg_fetch_attempts(
        &self,
        consumer: Consumer,
        position: usize,
        legacy_status: Arc<ConsumerRoute>,
    ) -> Result<Vec<Arc<FetchAttempt>>, RouteError> {
        let purpose = match consumer {
            Consumer::Rss(feed) => Purpose::Feed { feed },
            Consumer::Outbound
            | Consumer::SignIn
            | Consumer::CrossSeedSearch
            | Consumer::I2pBrowsing
            | Consumer::Server(_)
            | Consumer::Post(_)
            | Consumer::Share(_)
            | Consumer::ShareDiscovery => Purpose::Outbound,
            Consumer::Torrent(_) => Purpose::TorrentHttp,
        };
        let route = self
            .routes
            .lock()
            .expect("network routes")
            .get(&consumer)
            .cloned()
            .ok_or(MissingPart::RunningRoute)?;
        let attempts = self.attempts_on(route, consumer, purpose, legacy_status, Some(position))?;
        if attempts.is_empty() {
            return Err(MissingPart::UsablePath.into());
        }
        Ok(attempts)
    }
    // The attempts of `route`'s legs, or of leg `only` alone.
    fn attempts_on(
        &self,
        route: Arc<LiveNetworkRoute>,
        consumer: Consumer,
        purpose: Purpose,
        legacy_status: Arc<ConsumerRoute>,
        only: Option<usize>,
    ) -> Result<Vec<Arc<FetchAttempt>>, RouteError> {
        let config = self.configuration.read().expect("network configuration");
        let legs = route.legs.read().expect("route legs");
        let health = route.weighted.allocations();
        let tenant = SessionTenant::of(consumer);
        let mut attempts = Vec::new();
        for (position, leg) in legs.iter().enumerate() {
            if only.is_some_and(|only| only != position) {
                continue;
            }
            if !matches!(
                health[position].health,
                LegHealthState::Up | LegHealthState::Probing
            ) {
                continue;
            }
            let bottom = Self::bottom(&config, leg.definition.egress_id, Duration::from_secs(30))?;
            let names = match consumer {
                Consumer::Torrent(_) => {
                    let profile = config.dns_profile_of(consumer);
                    Some(self.names_slot(
                        &config,
                        NamesOwner::Route(consumer),
                        profile,
                        leg.definition.egress_id,
                    ))
                }
                _ => None,
            };
            let (rungs, direct) = match &leg.definition.path {
                LegPath::Direct => (Vec::new(), true),
                LegPath::Ladder {
                    rungs,
                    direct_fallback,
                } => (rungs.clone(), *direct_fallback),
            };
            let direct_rung = rungs.len();
            let probing = matches!(health[position].health, LegHealthState::Probing);
            let mut leg_attempts = Vec::new();
            let mut blocked = false;
            for (rung_index, rung) in rungs.into_iter().enumerate() {
                // A pool whose every member is blocked ends the leg with the
                // error a dial through it gives, cooling or not: no later
                // rung, and no direct fallback, is tried in its place.
                if let Rung::Pool { id } = rung
                    && config.pools.get(&id).is_some_and(|pool| pool.enabled)
                    && let Some(pool) = self
                        .pools
                        .lock()
                        .expect("network pools")
                        .get(&PoolKey::of(&config, id, bottom.id(), tenant))
                        .filter(|pool| pool.blocked().is_some())
                        .cloned()
                {
                    leg_attempts.push(FetchAttempt {
                        consumer,
                        route: route.clone(),
                        guard: leg.stage.clone(),
                        stage: Arc::new(BlockedPool(pool)),
                        purpose: purpose.clone(),
                        pacing: self
                            .egress_controls
                            .get(weaver_nntp::transfer::StableServerId(
                                leg.definition.egress_id,
                            )),
                        legacy_status: legacy_status.clone(),
                        selected_proxy: None,
                        ladder: leg.ladder.clone(),
                        rung: rung_index,
                        transport_error: Mutex::new(None),
                        carried: Default::default(),
                        connected: Default::default(),
                        setups: Mutex::new(Vec::new()),
                        last_member: true,
                        last_attempt: false,
                        addresses: Mutex::default(),
                        names: names.clone(),
                    });
                    blocked = true;
                    break;
                }
                if leg
                    .ladder
                    .as_ref()
                    .is_some_and(|ladder| !ladder.allows_rung(rung_index, probing))
                {
                    continue;
                }
                let stages = match rung {
                    Rung::Proxy { id } => vec![(
                        self.hop(&config, id, bottom.clone(), bottom.clone(), &[], tenant)?,
                        id,
                    )],
                    Rung::Chain { ids } => {
                        let mut stage: Arc<dyn Dialer> = bottom.clone();
                        for (i, id) in ids.iter().enumerate() {
                            stage =
                                self.hop(&config, *id, stage, bottom.clone(), &ids[..i], tenant)?;
                        }
                        vec![(stage, *ids.last().ok_or(MissingPart::ChainHop)?)]
                    }
                    Rung::Pool { id } => {
                        if config.pools.get(&id).is_none_or(|pool| !pool.enabled) {
                            continue;
                        }
                        // A fetch leases any member: it dials the pool whole.
                        self.pool(&config, id, bottom.clone(), true, tenant)?;
                        let pools = self.pools.lock().expect("network pools");
                        let key = PoolKey::of(&config, id, bottom.id(), tenant);
                        let Some(pool) = pools.get(&key) else {
                            continue;
                        };
                        pool.lease_members()
                            .into_iter()
                            .map(|(member, stage)| (stage, member))
                            .collect()
                    }
                };
                let count = stages.len();
                for (member_index, (stage, last)) in stages.into_iter().enumerate() {
                    leg_attempts.push(FetchAttempt {
                        consumer,
                        route: route.clone(),
                        guard: leg.stage.clone(),
                        stage,
                        purpose: purpose.clone(),
                        pacing: self
                            .egress_controls
                            .get(weaver_nntp::transfer::StableServerId(
                                leg.definition.egress_id,
                            )),
                        legacy_status: legacy_status.clone(),
                        selected_proxy: Some(last),
                        ladder: leg.ladder.clone(),
                        rung: rung_index,
                        transport_error: Mutex::new(None),
                        carried: Default::default(),
                        connected: Default::default(),
                        setups: Mutex::new(Vec::new()),
                        last_member: member_index + 1 == count,
                        last_attempt: false,
                        addresses: Mutex::default(),
                        names: names.clone(),
                    });
                }
            }
            if direct
                && !blocked
                && leg
                    .ladder
                    .as_ref()
                    .is_none_or(|ladder| ladder.allows_rung(direct_rung, probing))
            {
                leg_attempts.push(FetchAttempt {
                    consumer,
                    route: route.clone(),
                    guard: leg.stage.clone(),
                    stage: bottom,
                    purpose: purpose.clone(),
                    pacing: self
                        .egress_controls
                        .get(weaver_nntp::transfer::StableServerId(
                            leg.definition.egress_id,
                        )),
                    legacy_status: legacy_status.clone(),
                    selected_proxy: None,
                    ladder: leg.ladder.clone(),
                    rung: direct_rung,
                    transport_error: Mutex::new(None),
                    carried: Default::default(),
                    connected: Default::default(),
                    setups: Mutex::new(Vec::new()),
                    last_member: true,
                    last_attempt: false,
                    addresses: Mutex::default(),
                    names: names.clone(),
                });
            }
            if let Some(last) = leg_attempts.last_mut() {
                last.last_attempt = true;
            }
            attempts.extend(leg_attempts.into_iter().map(Arc::new));
        }
        Ok(attempts)
    }
}

// A pool rung whose every member is blocked. It fails as a dial through the
// pool does, until the pool's members change.
struct BlockedPool(Arc<PoolStage>);
impl BlockedPool {
    fn error(&self) -> DialError {
        self.0
            .blocked()
            .unwrap_or_else(|| DialError::Skipped(weaver_tunnel::Skip::PoolMembersChanged))
    }
}
#[async_trait::async_trait]
impl Dialer for BlockedPool {
    // Every dial fails: no leg is reached.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn dial(&self, _: &Target) -> Result<Dialed, DialError> {
        Err(self.error())
    }
    async fn resolve(&self, _: &str) -> Result<Resolution, DialError> {
        Err(self.error())
    }
    fn budget(&self) -> Duration {
        self.0.budget()
    }
    fn describe(&self) -> String {
        self.0.describe()
    }
}
