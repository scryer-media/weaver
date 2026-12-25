// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    BootstrapError, BoxFuture, FamilyCaps, RouteKey, Routed, SourceId,
    sim::{SimEnv, SimNet, Simulation},
};
use std::sync::Mutex;
use tokio::sync::Notify;

mod first_tunnels;

impl Active<'_> {
    pub(crate) fn next_maintenance(&self) -> Option<Instant> {
        self.maintenance_deadline(true)
    }

    /// What a turn does first: the hidden record's signing, when due.
    pub(crate) async fn turn_signs_hidden(&mut self, env: &impl Env, now: Instant) {
        self.refresh_hidden(env, &mut [None, None], now).await;
    }

    pub(crate) async fn drive<E: Env + Clone + Sync>(
        &mut self,
        env: &mut E,
        requests: Requests,
        signers: Vec<Signer>,
        stop: watch::Receiver<bool>,
        status: &watch::Sender<Diagnostics>,
    ) -> Result<()> {
        let (_updates, changes) = tokio::sync::mpsc::channel(1);
        self.drive_with_updates(env, requests, signers, stop, status, changes)
            .await
    }
}

impl Active<'_> {
    /// The private reference routers have SSU2 disabled and cannot run
    /// peer tests. Keep their seeded reachable identity on NTCP2 only.
    pub(crate) fn private_relay_record(&self) {
        assert_eq!(crate::NETWORK, 77);
        assert!(self.listener.is_some() && self.incoming_udp.is_some());
        self.tcp.refresh(self.run.local());
        links::QUEUE_LOCKS.set((0, 0));
    }

    pub(crate) fn private_relay_queue_locks(&self) -> (u64, u64) {
        links::QUEUE_LOCKS.get()
    }
}

#[derive(Clone)]
struct Clock(Arc<Mutex<SimEnv>>);
impl Env for Clock {
    fn now(&self) -> Instant {
        self.0.lock().unwrap().now()
    }
    fn wall(&self) -> std::time::SystemTime {
        self.0.lock().unwrap().wall()
    }
    fn fill(&mut self, out: &mut [u8]) {
        self.0.lock().unwrap().fill(out)
    }
    fn emit(&self, event: &crate::events::Event) {
        self.0.lock().unwrap().emit(event)
    }
}

impl Clock {
    /// Each dial that ended since the last call: transport, attempt and
    /// whether it linked.
    fn dials(&self) -> Vec<(crate::events::Transport, crate::events::Attempt, bool)> {
        use crate::events::{Dial, Event, Link};
        let events = self.0.lock().unwrap().events();
        events
            .into_iter()
            .filter_map(|event| match event {
                Event::Link(Link::Dialed {
                    transport,
                    attempt,
                    result,
                    ..
                }) => Some((transport, attempt, result == Dial::Linked)),
                Event::Link(Link::Dialing { .. } | Link::Ended { .. })
                | Event::Reseed(_)
                | Event::NetDb(_)
                | Event::Build(_)
                | Event::Garlic(_)
                | Event::Inbound(_)
                | Event::Lease(_)
                | Event::Tunnel(_)
                | Event::Budget(_)
                | Event::Stream(_)
                | Event::Datagram(_) => None,
            })
            .collect()
    }
}

#[derive(Default)]
struct Held {
    started: Notify,
    release: Notify,
    cancelled: Notify,
}
struct Fetch<'a>(&'a Held);
impl Drop for Fetch<'_> {
    fn drop(&mut self) {
        self.0.cancelled.notify_one()
    }
}
impl Bootstrap for Held {
    fn sources(&self) -> Vec<SourceId> {
        vec![SourceId(1)]
    }
    fn fetch(
        &self,
        source: SourceId,
        limit: usize,
    ) -> BoxFuture<'_, std::result::Result<Routed<Bytes>, BootstrapError>> {
        assert_eq!(source, SourceId(1));
        assert_eq!(limit, 512 * 1024);
        Box::pin(async move {
            let _outstanding = Fetch(self);
            self.started.notify_one();
            self.release.notified().await;
            Err(BootstrapError::Name)
        })
    }
}

fn fixture(port: Arc<dyn Bootstrap>) -> (Clock, SimNet, Configured) {
    let (_, clock, net, configured) = configured_fixture(port, false);
    (clock, net, configured)
}

fn configured_fixture(
    port: Arc<dyn Bootstrap>,
    relay: bool,
) -> (Simulation, Clock, SimNet, Configured) {
    fixture_with_store(port, relay, Arc::new(recovery::tests::Fake::default()))
}

fn fixture_with_store(
    port: Arc<dyn Bootstrap>,
    relay: bool,
    store: Arc<dyn RouterStore>,
) -> (Simulation, Clock, SimNet, Configured) {
    fixture_at(port, relay, store, 64)
}

fn fixture_at(
    port: Arc<dyn Bootstrap>,
    relay: bool,
    store: Arc<dyn RouterStore>,
    memory_mib: u32,
) -> (Simulation, Clock, SimNet, Configured) {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    fixture_in(sim, port, relay, store, memory_mib)
}

fn fixture_in(
    sim: Simulation,
    port: Arc<dyn Bootstrap>,
    relay: bool,
    store: Arc<dyn RouterStore>,
    memory_mib: u32,
) -> (Simulation, Clock, SimNet, Configured) {
    let clock = Clock(Arc::new(Mutex::new(sim.env(7))));
    let addr = ([192, 0, 2, 2], 14444).into();
    let net = sim.router(
        addr,
        RouteKey([1; 32]),
        FamilyCaps {
            udp_payload_max: Some(1360),
            inbound: relay.then_some((addr, crate::AddressSource::Configured)),
            interface: Some("en7".into()),
        },
    );
    let configured = Configured::new(
        Arc::new(net.clone()),
        port,
        store,
        Settings {
            memory_mib,
            relay: relay.then(crate::relay::Options::default),
            ..Default::default()
        },
    )
    .unwrap();
    (sim, clock, net, configured)
}

#[tokio::test]
async fn cancelled_start_keeps_the_guard_until_clean_stop_or_revocation() {
    for revoke in [false, true] {
        let store = Arc::new(recovery::tests::Fake::default());
        let (_, clock, net, configured) =
            fixture_with_store(Arc::new(Held::default()), true, store.clone());
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let guard = gate.clone().try_acquire_owned().unwrap();
        let (started, release) = store.pause_next_commit();
        tokio::select! {
            entered = started => entered.unwrap(),
            _ = configured.serve_guarded(clock, vec![], guard) => panic!("activation escaped commit"),
        }
        if revoke {
            net.change(None);
        }
        assert!(gate.try_acquire().is_err());
        release.send(()).unwrap();
        let _next = gate.acquire().await.unwrap();
        let id = store.load_identity().await.unwrap().unwrap();
        assert_eq!(id.last_shutdown_at.is_none(), revoke);
        assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
    }
}

#[tokio::test]
async fn cancelled_shutdown_keeps_the_guard_until_the_final_commit() {
    let store = Arc::new(recovery::tests::Fake::default());
    let (_, clock, net, configured) = fixture_with_store(
        Arc::new(crate::acceptance::Empty::default()),
        false,
        store.clone(),
    );
    let gate = Arc::new(tokio::sync::Semaphore::new(1));
    let guard = gate.clone().try_acquire_owned().unwrap();
    let control = configured
        .serve_guarded(clock, vec![], guard)
        .await
        .unwrap();
    let (started, release) = store.pause_next_commit();
    tokio::select! {
        entered = started => entered.unwrap(),
        _ = control.shutdown() => panic!("shutdown escaped commit"),
    }
    assert!(gate.try_acquire().is_err());
    release.send(()).unwrap();
    let _next = gate.acquire().await.unwrap();
    let id = store.load_identity().await.unwrap().unwrap();
    assert!(id.last_shutdown_at.is_some());
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
}

#[tokio::test]
async fn relay_stays_bound_through_wind_down_while_hidden_router_goes_idle() {
    for relay in [false, true] {
        let port = Arc::new(Held::default());
        let (sim, clock, net, configured) = configured_fixture(port.clone(), relay);
        let signer = Signer::new("fixture".into(), [255; 512]).unwrap();
        let control = configured
            .serve_guarded(clock, vec![signer], ())
            .await
            .unwrap();
        let mut status = control.diagnostics();
        port.started.notified().await;
        sim.advance(Duration::from_secs(1261));
        port.release.notify_one();
        status
            .wait_for(|s| {
                if relay {
                    s.bootstrap.failed > 0
                } else {
                    s.state == State::Idle
                }
            })
            .await
            .unwrap();
        let mut next = control.initial;
        next.limits.outbound_kib = Some(25);
        control.apply(next).await.unwrap();
        assert_eq!(status.borrow().settings, next);
        assert_eq!(net.bindings().udp, usize::from(relay));
        assert_eq!(net.bindings().tcp, usize::from(relay));
        if !relay {
            let idle = status.borrow();
            assert_eq!(idle.tcp_links + idle.udp_links, 0);
            assert_eq!(idle.bootstrap.failed, 1);
            assert_eq!(idle.transports, Default::default());
        } else {
            // The report names the transports the relay keeps bound.
            status
                .wait_for(|s| s.transports.ntcp2 && s.transports.ssu2)
                .await
                .unwrap();
        }
        assert!(!control.is_finished());
        control.shutdown().await.unwrap();
        assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
    }
}

/// An environment whose random source fails once `failed` is set, or
/// on its next draw while `fail_next` is set.
#[derive(Clone)]
struct Sourceless {
    clock: Clock,
    failed: Arc<std::sync::atomic::AtomicBool>,
    fail_next: Arc<std::sync::atomic::AtomicBool>,
    draws: Arc<std::sync::atomic::AtomicUsize>,
}

impl Sourceless {
    fn new(clock: Clock, failed: bool) -> Self {
        Self {
            clock,
            failed: Arc::new(failed.into()),
            fail_next: Arc::default(),
            draws: Arc::default(),
        }
    }
}
impl Env for Sourceless {
    fn now(&self) -> Instant {
        self.clock.now()
    }
    fn wall(&self) -> std::time::SystemTime {
        self.clock.wall()
    }
    fn fill(&mut self, out: &mut [u8]) {
        use std::sync::atomic::Ordering::Relaxed;
        self.draws.fetch_add(1, Relaxed);
        if self.fail_next.swap(false, Relaxed) {
            self.failed.store(true, Relaxed);
        }
        if self.random_failed() {
            out.fill(0);
        } else {
            self.clock.fill(out);
        }
    }
    fn check_random(&mut self) -> std::result::Result<(), crate::RandomUnavailable> {
        if self.random_failed() {
            return Err(crate::RandomUnavailable);
        }
        Ok(())
    }
    fn random_failed(&self) -> bool {
        self.failed.load(std::sync::atomic::Ordering::Relaxed)
    }
}

#[tokio::test]
async fn a_failed_random_source_stops_the_router_with_its_own_error_and_no_panic() {
    // Unavailable at activation: nothing is drawn, bound or saved.
    let store = Arc::new(recovery::tests::Fake::default());
    let (_, clock, net, configured) =
        fixture_with_store(Arc::new(Held::default()), true, store.clone());
    let env = Sourceless::new(clock, true);
    assert!(matches!(
        configured.serve_guarded(env, vec![], ()).await,
        Err(Error::Random)
    ));
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
    assert!(store.load_identity().await.unwrap().is_none());

    // Failing later: the next turn stops the generation.
    let port = Arc::new(Held::default());
    let (_, clock, net, configured) = configured_fixture(port.clone(), true);
    let env = Sourceless::new(clock, false);
    let failed = env.failed.clone();
    let signer = Signer::new("fixture".into(), [255; 512]).unwrap();
    let control = configured
        .serve_guarded(env, vec![signer], ())
        .await
        .unwrap();
    let mut status = control.diagnostics();
    port.started.notified().await;
    failed.store(true, std::sync::atomic::Ordering::Relaxed);
    port.release.notify_one();
    status
        .wait_for(|s| s.state == State::Blocked(crate::driver::Reason::RandomUnavailable))
        .await
        .unwrap();
    assert!(matches!(control.shutdown().await, Err(Error::Random)));
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
}

#[tokio::test]
async fn a_source_that_fails_on_the_identity_draw_commits_nothing_and_stays_refused() {
    use std::sync::atomic::Ordering::Relaxed;
    let store = Arc::new(recovery::tests::Fake::default());
    let (_, clock, net, configured) =
        fixture_with_store(Arc::new(Held::default()), true, store.clone());
    let env = Sourceless::new(clock.clone(), false);
    // The check passes; the first draw after it, the identity's, fails.
    env.fail_next.store(true, Relaxed);
    let failure = configured
        .serve_guarded(env.clone(), vec![], ())
        .await
        .err()
        .unwrap();
    assert!(matches!(failure, Error::Storage(recovery::Error::Random)));
    assert_eq!(
        State::failure(&failure),
        State::Blocked(Reason::RandomUnavailable)
    );
    assert!(env.random_failed());
    assert!(store.load_identity().await.unwrap().is_none());
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);

    // A second start in the same process is refused at the check: nothing
    // is drawn, bound or committed.
    let (_, _, net, configured) =
        fixture_with_store(Arc::new(Held::default()), true, store.clone());
    let drawn = env.draws.load(Relaxed);
    assert!(matches!(
        configured.serve_guarded(env.clone(), vec![], ()).await,
        Err(Error::Random)
    ));
    assert_eq!(env.draws.load(Relaxed), drawn);
    assert!(store.load_identity().await.unwrap().is_none());
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
}

#[tokio::test]
async fn relay_without_sources_is_blocked_before_binding() {
    let (_, clock, net, configured) =
        configured_fixture(Arc::new(crate::acceptance::Empty::default()), true);
    let control = configured.serve_guarded(clock, vec![], ()).await.unwrap();
    assert_eq!(
        control.diagnostics().borrow().state,
        State::Blocked(Reason::NeedsSources)
    );
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
    let mut next = control.initial;
    next.limits.inbound_kib = Some(25);
    control.apply(next).await.unwrap();
    assert_eq!(control.diagnostics().borrow().settings, next);
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
    control.shutdown().await.unwrap();
}

#[tokio::test]
async fn blocked_router_rejects_queued_opens_and_a_new_source_starts_a_fresh_generation() {
    let store = Arc::new(recovery::tests::Fake::default());
    let (_, mut clock, _, mut configured) = fixture_with_store(
        Arc::new(crate::acceptance::Empty::default()),
        false,
        store.clone(),
    );
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let (handle, requests) = active.addresses(1).unwrap();
    let mut open = Box::pin(handle.open_address(Default::default()));
    assert!(futures::poll!(&mut open).is_pending());
    let (status, _) = watch::channel(active.diagnostics(Owner::Router));
    let (stop, stopping) = watch::channel(false);
    {
        let mut drive = Box::pin(active.drive(&mut clock, requests, vec![], stopping, &status));
        assert!(futures::poll!(&mut drive).is_pending());
        assert_eq!(status.borrow().state, State::Blocked(Reason::NeedsSources));
        assert!(matches!(
            futures::poll!(&mut open),
            std::task::Poll::Ready(Err(address::Error::Down))
        ));
        assert!(matches!(
            futures::poll!(Box::pin(handle.open_address(Default::default()))),
            std::task::Poll::Ready(Err(address::Error::Down))
        ));
        // A refused open never became an address.
        assert_eq!(status.borrow().addresses, Default::default());
        stop.send_replace(true);
        drive.await.unwrap();
    }
    assert!(matches!(
        active.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
    drop(configured);

    // Source changes replace the generation while retaining its store.
    let source = Arc::new(Held::default());
    let (_, clock, _, next) = fixture_with_store(source.clone(), false, store);
    let signer = Signer::new("fixture".into(), [255; 512]).unwrap();
    let control = next.serve_guarded(clock, vec![signer], ()).await.unwrap();
    source.started.notified().await;
    assert!(!control.is_finished());
    assert!(matches!(
        handle.open_address(Default::default()).await,
        Err(address::Error::Down)
    ));
    // The new generation is bootstrapping from the new source, and its own
    // handle queues an open instead of refusing it as the old one does.
    let state = control.diagnostics().borrow().state;
    assert!(!matches!(state, State::Blocked(_)), "{state:?}");
    let mut fresh = Box::pin(control.handle().open_address(Default::default()));
    assert!(futures::poll!(&mut fresh).is_pending());
    drop(fresh);
    control.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_sources_never_bind_an_outbound_socket() {
    let (clock, net, configured) = fixture(Arc::new(crate::acceptance::Empty::default()));
    let control = configured
        .serve_guarded(clock, Vec::new(), ())
        .await
        .unwrap();
    assert_eq!(
        control.diagnostics().borrow().state,
        State::Blocked(Reason::NeedsSources)
    );
    assert!(!control.is_finished());
    assert_eq!(net.bindings().udp, 0);
    assert_eq!(net.bindings().tcp, 0);
    control.shutdown().await.unwrap();
}

#[tokio::test]
async fn revocation_and_clean_stop_cancel_bootstrap_and_fence_address_handles() {
    for revoke in [true, false] {
        let port = Arc::new(Held::default());
        let (clock, net, configured) = fixture(port.clone());
        let signer = Signer::new("fixture".into(), [255; 512]).unwrap();
        let control = configured
            .serve_guarded(clock, vec![signer], ())
            .await
            .unwrap();
        let mut status = control.diagnostics();
        let handle = control.handle().clone();
        port.started.notified().await;
        assert_eq!(net.bindings().udp, 1);
        if revoke {
            net.change(None);
            status
                .wait_for(|s| s.state == State::RouteDown)
                .await
                .unwrap();
            assert!(control.shutdown().await.is_err());
        } else {
            control.shutdown().await.unwrap();
            assert_eq!(status.borrow().state, State::Off);
        }
        port.cancelled.notified().await;
        assert!(matches!(
            handle.open_address(Default::default()).await,
            Err(address::Error::Down)
        ));
        assert_eq!(net.bindings().udp, 0);
    }
}

#[tokio::test]
async fn live_limits_preserve_the_generation_and_pending_download() {
    let port = Arc::new(Held::default());
    let (_, clock, net, configured) = configured_fixture(port.clone(), true);
    let budget = configured.budget();
    let signer = Signer::new("fixture".into(), [255; 512]).unwrap();
    let control = configured
        .serve_guarded(clock, vec![signer], ())
        .await
        .unwrap();
    port.started.notified().await;
    let mut settings = control.initial;
    settings.limits.inbound_kib = Some(60);
    settings.limits.outbound_kib = Some(120);
    let policy = settings.relay.as_mut().unwrap();
    policy.share_percent = 50;
    policy.max_tunnels = 20;
    policy.stop_after = Duration::from_secs(15);
    control.apply(settings).await.unwrap();
    assert_eq!(control.diagnostics().borrow().settings, settings);
    // The memory ceiling moves both ways within the generation.
    let streams = |mib| Budget::configured(mib).unwrap().limit(Class::Streams);
    for mib in [256, settings.memory_mib] {
        let moved = Settings {
            memory_mib: mib,
            ..settings
        };
        control.apply(moved).await.unwrap();
        assert_eq!(control.diagnostics().borrow().settings, moved);
        assert_eq!(budget.limit(Class::Streams), streams(mib));
    }
    for invalid in [
        Settings {
            workers: 1,
            ..settings
        },
        Settings {
            memory_mib: 63,
            ..settings
        },
        Settings {
            udp_links: 512,
            ..settings
        },
        // The directory is sized at start.
        Settings {
            routers: Some(crate::directory::MIN_ROUTERS),
            ..settings
        },
        Settings {
            relay: None,
            ..settings
        },
        Settings {
            limits: Limits {
                inbound_kib: Some(0),
                ..settings.limits
            },
            ..settings
        },
    ] {
        assert!(matches!(control.apply(invalid).await, Err(Error::Settings)));
    }
    assert_eq!(net.bindings().udp, 1);
    assert_eq!(net.bindings().tcp, 1);
    assert!(!control.is_finished());
    assert!(futures::poll!(Box::pin(port.cancelled.notified())).is_pending());
    control.shutdown().await.unwrap();
    port.cancelled.notified().await;
}

#[tokio::test]
async fn a_reset_arrival_never_pauses_accepting_exhaustion_does_and_a_dead_listener_is_rebound() {
    let (_, mut clock, net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    assert_eq!(net.bindings().tcp, 1);
    // A peer that resets after its SYN neither drops the listener nor
    // pauses accepting.
    let reset = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
    assert!(!active.accept_failed(crate::AcceptError::classify(reset), now));
    assert!(active.listener.is_some());
    assert_eq!(active.tcp.next_accept(now), now);
    // Exhaustion keeps the listener, and accepting waits.
    let full = std::io::Error::from(std::io::ErrorKind::OutOfMemory);
    assert!(!active.accept_failed(crate::AcceptError::classify(full), now));
    assert!(active.listener.is_some());
    assert_eq!(active.tcp.next_accept(now), now + Duration::from_secs(1));
    // A further failed arrival takes no backoff step.
    let reset = std::io::Error::from(std::io::ErrorKind::ConnectionAborted);
    assert!(!active.accept_failed(crate::AcceptError::classify(reset), now));
    assert_eq!(active.tcp.next_accept(now), now + Duration::from_secs(1));
    // A listener whose socket failed is dropped and bound again, not
    // retried.
    let dead = std::io::Error::from(std::io::ErrorKind::NotConnected);
    assert!(active.accept_failed(crate::AcceptError::classify(dead), now));
    assert!(active.listener.is_none());
    assert_eq!(net.bindings().tcp, 0);
    active.listener = Some(rebind_listener(active.tcp.clone(), |_| std::future::ready(())).await);
    assert_eq!(net.bindings().tcp, 1);
    assert!(matches!(
        active.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
}

#[tokio::test]
async fn losing_a_listener_withdraws_the_record_and_retries_the_saved_port() {
    let (_, mut clock, net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let mut state = StateLoop::new(now);
    let mut occupied = active.listener.take();
    active.reachable = true;
    state.publication = Some(Box::pin(pending()));
    assert!(
        state
            .publication_network(&mut active, &mut [None, None], now)
            .is_none()
    );
    assert!(state.publication.is_none());
    assert!(!active.reachable);
    assert!(!active.relay.publication_due(now));

    let mut delays = [1, 2, 4, 8, 16, 30, 30].into_iter().peekable();
    active.listener = Some(
        rebind_listener(active.tcp.clone(), move |delay| {
            assert_eq!(delay.as_secs(), delays.next().unwrap());
            if delays.peek().is_none() {
                occupied.take();
            }
            std::future::ready(())
        })
        .await,
    );
    assert_eq!(net.bindings().tcp, 1);
    assert!(!active.diagnostics(Owner::Router).inbound);
    assert!(matches!(
        active.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
}

#[tokio::test]
async fn an_unproven_relay_that_is_due_to_publish_signs_and_sends_nothing() {
    let (_, mut clock, _net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let mut state = StateLoop::new(now);
    let (_, slot) = network::Network::open(&mut active, Family::V4, now)
        .unwrap()
        .unwrap()
        .await;
    let mut hubs = [slot, None];
    assert!(active.relay.publication_due(now));
    let ms = tcp::wall(&clock).unwrap();
    active.service_network(&mut state, &mut hubs, &mut clock, now, ms);
    assert!(!active.reachable);
    assert!(state.publication.is_none() && state.signed.is_none());
    assert!(matches!(
        active.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
}

#[tokio::test]
async fn terminal_udp_failure_retires_only_the_failed_family_and_schedules_a_fresh_bind() {
    let (sim, mut clock, net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let mut state = StateLoop::new(now);
    state.bind_at = [None, None];
    let (_, mut slot) = network::Network::open(&mut active, Family::V4, now)
        .unwrap()
        .unwrap()
        .await;
    let peer = RouterHash::new([5; 32]);
    let pending = RouterHash::new([6; 32]);
    for family in [Family::V4, Family::V6] {
        state.links.install_udp(&active, family, 7, peer).unwrap();
    }
    state.links.connecting.insert(
        pending,
        links::Dial {
            since: now,
            last: false,
            fallback: false,
        },
    );
    state.links.pending.insert((Family::V4, 8), pending);
    network::Network::handle(
        &mut slot,
        &mut active,
        &mut state,
        &mut clock,
        Err(Error::Datagram(udp::Error::Send)),
    )
    .await;
    assert!(slot.is_none());
    assert_eq!(net.bindings().udp, 0);
    assert_eq!(net.bindings().tcp, 1);
    assert_eq!(state.links.ports[&peer].udp, Some((Family::V6, 7)));
    assert!(state.links.udp_port((Family::V4, 7)).is_none());
    assert!(state.links.pending.is_empty());
    assert!(state.links.connecting.is_empty());
    assert_eq!(
        state.links.fallback.pop_front(),
        Some((pending, crate::directory::Transport::Ntcp2))
    );
    let delay = Duration::from_secs(5);
    assert_eq!(state.bind_at, [Some(now + delay), None]);
    sim.advance(delay);
    let (_, rebound) = network::Network::open(&mut active, Family::V4, clock.now())
        .unwrap()
        .unwrap()
        .await;
    assert_eq!(rebound.unwrap().hub.generation(), active.generation);
    assert!(matches!(
        active.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
}

#[tokio::test]
async fn owner_updates_both_transport_meters_and_advertised_tier() {
    let (_, mut clock, _, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut next = configured.settings;
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let mut state = StateLoop::new(now);
    assert_eq!(active.tier, Some(b'X'));
    next.limits.inbound_kib = Some(100);
    next.limits.outbound_kib = Some(200);
    next.relay.as_mut().unwrap().share_percent = 50;
    let (done, applied) = oneshot::channel();
    let (status, _) = watch::channel(active.diagnostics(Owner::Router));
    active.apply_limits(
        Update {
            settings: next,
            done,
        },
        now,
        Some(&mut state),
        &status,
    );
    applied.await.unwrap();
    assert_eq!(active.tcp.shared.input.credit(now), 25 * 1024);
    assert_eq!(active.tcp.shared.output.credit(now), 50 * 1024);
    assert_eq!(active.tier, Some(b'M'));
    assert!(active.relay.publication_due(now));
    assert!(matches!(
        active.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
}

// New handshakes stop while what is left free covers every worker step
// that may run at once, so each handshake already begun can take its next
// step. Without the headroom the handshakes take the class and a begun
// one's step is refused: it cannot complete.
#[test]
fn handshake_pressure_leaves_each_begun_handshake_its_next_step() {
    use crate::worker::{STEP_BYTES, STEPS_BYTES};
    let budget = Budget::configured(64).unwrap();
    let mut permits = Vec::new();
    while let Ok(charge) = budget.handshake(64 * 1024) {
        permits.push(charge)
    }
    assert!(!permits.is_empty());
    let free = budget.free(Class::Control);
    assert!((STEPS_BYTES..STEPS_BYTES + 64 * 1024).contains(&free));
    let steps: Vec<_> = (0..STEPS_BYTES / STEP_BYTES)
        .map(|_| budget.charge(Class::Control, STEP_BYTES).unwrap())
        .collect();
    drop(steps);
    // The same handshakes charged with no headroom, the last one smaller.
    let mut taken = Vec::new();
    while let Ok(charge) = budget.charge(Class::Control, 64 * 1024) {
        taken.push(charge)
    }
    taken.push(
        budget
            .charge(Class::Control, budget.free(Class::Control))
            .unwrap(),
    );
    assert!(budget.charge(Class::Control, STEP_BYTES).is_err());
    drop((permits, taken));
    assert_eq!(budget.used(Class::Control), 0);
}

#[tokio::test]
async fn transit_pressure_cannot_displace_local_tcp_frames_or_consume_a_nonce() {
    use crate::{AddressSource, RouterNet};
    let (sim, mut clock, _, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let active = configured.activate(&mut clock, false).await.unwrap();
    let addr = ([192, 0, 2, 3], 14444).into();
    let route = RouteKey([1; 32]);
    let net = Arc::new(sim.router(
        addr,
        route,
        FamilyCaps {
            udp_payload_max: Some(1360),
            inbound: Some((addr, AddressSource::Configured)),
            ..Default::default()
        },
    ));
    let (signed, key, _) =
        crate::recovery::tests::relay_identity(&mut clock, &net.capabilities().borrow());
    let other = Tcp::new(
        net,
        route,
        &clock,
        Budget::new(64).unwrap(),
        Limits::default(),
        signed.clone(),
        key,
    )
    .await
    .unwrap();
    let listener = other.listen().await.unwrap();
    let start = Entropy::draw(&mut clock);
    let response = Entropy::draw(&mut clock);
    let (mut outbound, mut inbound) =
        tokio::try_join!(active.tcp.connect(&clock, signed, start), async {
            other
                .accept_on(&clock, listener.as_ref())
                .await?
                .establish(&clock, response)
                .await
        })
        .unwrap();
    let port = Port::new(&active, outbound.peer(), None).unwrap();
    let mut own = port.for_class(Priority::Own);
    let mut transit = port.for_class(Priority::Transit);
    let before = active.tcp.sent_bytes();
    let now = clock.now();
    active.tcp.shared.transit.apply(now, Some(512));
    for _ in 0..32 {
        transit.enqueue(&clock, vec![0xff; 1037]).unwrap();
    }
    assert!(!transit.available(Priority::Transit));
    let mut bytes = 0;
    let (mut local, mut relayed) = (0, 0);
    for (tag, count) in [(1, 16), (0xff, 1), (2, 1)] {
        if tag == 2 {
            // The previous transit frame spent the remaining share.
            assert!(!port.queue_tcp(&mut outbound, now).unwrap());
        }
        if tag != 0xff {
            for _ in 0..count {
                own.enqueue(&clock, vec![tag; 1037]).unwrap();
            }
        }
        links::QUEUE_LOCKS.set((0, 0));
        assert!(port.queue_tcp(&mut outbound, now).unwrap());
        assert_eq!(links::QUEUE_LOCKS.get(), (1, 0));
        let expected = [tag; 1037];
        let (sent, received) = tokio::join!(
            outbound.flush(&clock),
            inbound.receive(&clock, |blocks| {
                assert!(blocks.eq(std::iter::repeat_n(Block::I2np(&expected), count)));
            })
        );
        sent.unwrap();
        received.unwrap();
        bytes += (18 + count * 1040) as u64;
        assert_eq!(active.tcp.sent_bytes() - before, bytes);
        if tag == 0xff {
            relayed += count;
        } else {
            local += count;
        }
    }
    // Three frames: all sixteen own messages, the one transit message the
    // share allowed, then the last own message without waiting for more.
    assert_eq!((local, relayed), (17, 1));
    assert_eq!(bytes, 3 * 18 + 18 * 1040);
}

/// A dense directory's rounds come up to 224 s apart, and between them
/// nothing is asked. That quiet is no stall: only lookups asked and left
/// unanswered are, three in a row with the first 135 s back, and idle time
/// never counts.
#[tokio::test]
async fn a_dense_directory_on_its_schedule_never_stalls_but_unanswered_lookups_do() {
    let (clock, _, _) = fixture(Arc::new(Held::default()));
    let start = clock.now();
    let mut state = StateLoop::new(start);
    let at = |seconds| start + Duration::from_secs(seconds);
    state.resume_demand(start, MIN_KNOWN);
    let longest = discovery::interval(2500, 169);
    assert_eq!(longest, Duration::from_secs(224));
    // Ten rounds at the longest interval, each lookup answered within
    // its wait, a second at a time.
    for round in 0..10 {
        let sent = round * longest.as_secs();
        for second in sent..sent + longest.as_secs() {
            if second == sent + 10 {
                state.answered();
            }
            assert!(!state.directory_stalled(at(second)), "{second}");
        }
    }
    // Two unanswered and then an answer: still no stall.
    let t = 10 * longest.as_secs();
    state.missed(at(t), 2);
    assert!(!state.directory_stalled(at(t + 600)));
    state.answered();
    // One unanswered is no stall however long ago; three are, once the
    // first is 135 s back.
    state.missed(at(t + 700), 1);
    assert!(!state.directory_stalled(at(t + 700 + 200)));
    state.missed(at(t + 700 + 224), 2);
    assert!(state.directory_stalled(at(t + 700 + 224)));
    state.answered();
    state.missed(at(t + 950), 3);
    assert!(!state.directory_stalled(at(t + 950 + 134)));
    assert!(state.directory_stalled(at(t + 950 + 135)));
    // Idle time clears it, and misses while idle are not counted.
    state.idle = Some(at(t + 1100));
    assert!(!state.directory_stalled(at(t + 1100)));
    state.missed(at(t + 1101), 3);
    state.resume_demand(at(t + 1200), MIN_KNOWN);
    assert!(!state.directory_stalled(at(t + 1500)));
}

/// Exploratory lookups that are sent and time out count toward a stall.
#[tokio::test]
async fn exploratory_lookups_that_time_out_stall_the_directory() {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), false);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let ms = tcp::wall(&clock).unwrap();
    let mut state = StateLoop::new(clock.now());
    state.idle = None;
    for seed in 1..=12 {
        let record = crate::directory::tests::floodfill_at(seed, ms, ms);
        let peer = record.hash();
        active.directory().bootstrap(record).unwrap();
        let port = Port::new(&active, peer, None).unwrap();
        state.links.ports.insert(peer, port);
    }
    let mut dial = Vec::new();
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    let sent = state.lookups.len();
    assert!(sent >= 3);
    assert!(!state.directory_stalled(clock.now()));
    // Their wait passes unanswered; the next pass sees them time out.
    sim.advance(discovery::LOOKUP_WAIT);
    state.explore = clock.now() + Duration::from_secs(3600);
    state.fetch = clock.now();
    state.want(RouterHash::new([0x5a; 32]));
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    let missed = clock.now();
    assert_eq!(state.unanswered, Some((missed, sent as u32)));
    assert!(!state.directory_stalled(missed));
    sim.advance(Duration::from_secs(3 * 45) - Duration::from_secs(1));
    assert!(!state.directory_stalled(clock.now()));
    sim.advance(Duration::from_secs(1));
    assert!(state.directory_stalled(clock.now()));
}

#[tokio::test]
async fn driver_yields_by_time_and_work_and_coalesces_idle_maintenance() {
    let (clock, _, _) = fixture(Arc::new(Held::default()));
    let start = clock.now();
    let mut state = StateLoop::new(start);
    state.turn.spend(&clock, 64).await;
    assert!(futures::poll!(Box::pin(state.turn.spend(&clock, 1))).is_pending());
    state.turn.left = 64;
    state.turn.until = start;
    assert!(futures::poll!(Box::pin(state.turn.spend(&clock, 1))).is_pending());
    // While idle, a timer due sooner than a second after the last one
    // waits for that second; one due later keeps its own time.
    let second = Duration::from_secs(1);
    let last = start + Duration::from_secs(10);
    state.last_timer = Some(last);
    assert_eq!(state.timer(Some(start)), Some(last + second));
    assert_eq!(state.timer(Some(last)), Some(last + second));
    let later = last + Duration::from_secs(5);
    assert_eq!(state.timer(Some(later)), Some(later));
    // The floor follows the last timer, not the first.
    let moved = last + Duration::from_secs(30);
    state.last_timer = Some(moved);
    assert_eq!(state.timer(Some(later)), Some(moved + second));
    assert!(state.timer(None).is_none());
    state.idle = None;
    assert_eq!(state.timer(Some(start)), Some(start));
    assert!(state.timer(None).is_none());
}

#[tokio::test]
async fn hidden_router_signs_its_handshake_record_again_every_half_hour() {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), false);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let published = |record: Bytes| {
        Verified::parse(record, tcp::wall(&clock).unwrap())
            .unwrap()
            .published_ms()
    };
    let mut hubs = [None, None];
    let first = published(active.hidden.clone());
    assert_eq!(published(active.tcp.sent_record()), first);

    // Not due yet: the record stays as signed.
    sim.advance(super::super::HIDDEN_REFRESH - Duration::from_secs(1));
    active.refresh_hidden(&clock, &mut hubs, clock.now()).await;
    assert_eq!(published(active.hidden.clone()), first);

    sim.advance(Duration::from_secs(1));
    active.refresh_hidden(&clock, &mut hubs, clock.now()).await;
    let second = published(active.hidden.clone());
    assert_eq!(
        second,
        first + u64::try_from(super::super::HIDDEN_REFRESH.as_millis()).unwrap()
    );
    assert_eq!(published(active.tcp.sent_record()), second);

    // A reachable router publishes instead, so the hidden record waits.
    active.reachable = true;
    sim.advance(super::super::HIDDEN_REFRESH);
    active.refresh_hidden(&clock, &mut hubs, clock.now()).await;
    assert_eq!(published(active.hidden.clone()), second);
}

#[tokio::test]
async fn idle_paths_park_until_a_record_or_demand_arrives() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let mut state = StateLoop::new(now);
    assert_eq!(state.path_deadline(0, now), Some(now + CLOSE_PATHS));
    assert_eq!(state.path_deadline(1, now), Some(now));

    // A nonempty but unusable directory should not schedule a fast
    // exploration or a two-second build retry without demand.
    let hidden = Verified::parse(active.hidden.clone(), tcp::wall(&clock).unwrap()).unwrap();
    active.directory().bootstrap(hidden).unwrap();
    let mut dial = Vec::new();
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    state
        .owners
        .service(
            &mut active,
            &mut state.links,
            &mut clock,
            &mut dial,
            Some(Duration::ZERO),
            &mut state.turn,
        )
        .await
        .unwrap();
    assert!(dial.is_empty());
    let wait = state.explore - now;
    assert!((Duration::from_secs(27)..=Duration::from_secs(54)).contains(&wait));
    assert_eq!(
        state.path_deadline(1, now),
        Some(now + Duration::from_secs(15))
    );

    state.resume_demand(now, 1);
    assert_eq!(state.path_deadline(1, now), Some(now));
    assert_eq!(state.explore, now + Duration::from_secs(3));
    state
        .owners
        .service(
            &mut active,
            &mut state.links,
            &mut clock,
            &mut dial,
            None,
            &mut state.turn,
        )
        .await
        .unwrap();
    assert_eq!(
        state.path_deadline(1, now),
        Some(now + Duration::from_secs(2))
    );
}

#[test]
fn exploration_rounds_and_intervals_follow_i2pd() {
    use discovery::{interval, rounds};
    let counts = [0, 1, 88, 89, 100, 300, 400, 401, 5000].map(rounds);
    assert_eq!(counts, [9, 9, 9, 8, 8, 2, 2, 1, 1]);
    let secs = |known, draw| interval(known, draw).as_secs();
    assert_eq!([secs(300, 0), secs(300, 54), secs(300, 55)], [27, 54, 27]);
    assert_eq!(
        [secs(2499, 54), secs(2500, 0), secs(2500, 169)],
        [54, 55, 224]
    );
}

#[tokio::test]
async fn referrals_wait_for_their_own_timer_and_a_full_round_is_kept() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let hidden = Verified::parse(active.hidden.clone(), tcp::wall(&clock).unwrap()).unwrap();
    active.directory().bootstrap(hidden).unwrap();
    let now = clock.now();
    let mut state = StateLoop::new(now);
    state.idle = None;
    // Nine answers of sixteen routers each wait; one more is dropped.
    for i in 0..discovery::WANTED {
        state.want(RouterHash::new([i as u8 + 1; 32]));
    }
    state.want(RouterHash::new([250; 32]));
    assert_eq!(state.wanted.len(), discovery::WANTED);
    assert!(!state.wanted.contains(&RouterHash::new([250; 32])));
    // A fetch due before the round runs alone.
    let round = now + Duration::from_secs(40);
    state.explore = round;
    state.fetch = now;
    let mut dial = Vec::new();
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    assert_eq!(state.explore, round);
    // No floodfill is linked: the router goes to the back and the next
    // fetch waits three seconds.
    assert_eq!(state.wanted.front(), Some(&RouterHash::new([2; 32])));
    assert_eq!(state.wanted.back(), Some(&RouterHash::new([1; 32])));
    assert_eq!(state.fetch, now + Duration::from_secs(3));
    // Before that, nothing runs.
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    assert_eq!(state.wanted.front(), Some(&RouterHash::new([2; 32])));
    assert_eq!(state.fetch, now + Duration::from_secs(3));
}

#[tokio::test]
async fn a_link_dial_never_shapes_hop_history() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    // A peer the directory holds, so a hop observation would be kept.
    let record = Verified::parse(active.hidden.clone(), tcp::wall(&clock).unwrap()).unwrap();
    let peer = record.hash();
    active.directory().bootstrap(record).unwrap();
    let seconds = |clock: &Clock| UnixSeconds(tcp::wall(clock).unwrap() / 1000);
    let mut state = StateLoop::new(clock.now());
    state.links.connecting.insert(
        peer,
        links::Dial {
            since: clock.now(),
            last: true,
            fallback: false,
        },
    );
    let failed = Event::Open(Some(peer), Box::new(Err(tcp::Error::Closed)));
    state.event(&mut active, &mut clock, failed).await.unwrap();
    // The failed dial backs the dialer off the peer and is no tunnel
    // failure.
    assert!(state.links.connecting.is_empty());
    {
        use crate::events::{Attempt::First, Transport::Ntcp2};
        assert_eq!(clock.dials(), [(Ntcp2, First, false)]);
    }
    assert!(state.links.banned(peer, clock.now()));
    assert_eq!(active.directory.profile(&peer, seconds(&clock)), None);
    // A link that comes up clears the back-off and is no tunnel success.
    state.links.connecting.insert(
        peer,
        links::Dial {
            since: clock.now(),
            last: true,
            fallback: false,
        },
    );
    state.connected(peer, &clock);
    assert!(state.links.connecting.is_empty());
    assert!(!state.links.banned(peer, clock.now()));
    assert_eq!(active.directory.profile(&peer, seconds(&clock)), None);
    // A build result through the same peer does shape it.
    active
        .run
        .observe(
            &mut active.directory,
            peer,
            seconds(&clock),
            recovery::Outcome::Refused,
        )
        .unwrap();
    assert!(active.directory.profile(&peer, seconds(&clock)).is_some());
}

#[tokio::test]
async fn a_dial_that_fails_after_its_entry_aged_out_still_backs_the_router_off() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let peer = RouterHash::new([9; 32]);
    let mut state = StateLoop::new(clock.now());
    // The dial outlived its 35 second entry; its result still counts.
    assert!(state.links.connecting.is_empty());
    let failed = Event::Open(Some(peer), Box::new(Err(tcp::Error::Closed)));
    state.event(&mut active, &mut clock, failed).await.unwrap();
    assert!(state.links.banned(peer, clock.now()));
    assert!(state.links.fallback.is_empty());
    for transport in [
        crate::directory::Transport::Ssu2,
        crate::directory::Transport::Ntcp2,
    ] {
        assert!(
            state
                .links
                .dial_failed(peer, transport, crate::events::LinkError::Closed, &clock)
        );
    }
}

#[tokio::test]
async fn an_ntcp2_dial_that_fails_after_the_router_connected_in_backs_nothing_off() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let peer = RouterHash::new([9; 32]);
    let mut state = StateLoop::new(clock.now());
    state.links.connecting.insert(
        peer,
        links::Dial {
            since: clock.now(),
            last: true,
            fallback: false,
        },
    );
    // The router connects in while our dial to it runs.
    state.connected(peer, &clock);
    let port = Port::new(&active, peer, None).unwrap();
    state.links.ports.insert(peer, port);
    let failed = Event::Open(Some(peer), Box::new(Err(tcp::Error::Closed)));
    state.event(&mut active, &mut clock, failed).await.unwrap();
    // It stays selectable for paths and hops, and no attempt is charged.
    assert!(!state.links.banned(peer, clock.now()));
    assert!(!state.links.attempts.contains_key(&peer));
    assert!(state.links.fallback.is_empty());
    assert!(state.links.ports.contains_key(&peer));
}

/// Dials a router whose SSU2 does not answer, as its last transport, and
/// lets the handshake time out; with `linked` the router connects in
/// first. Whether the router is then backed off.
async fn ssu2_dial_times_out(linked: bool) -> bool {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let (_, slot) = network::Network::open(&mut active, Family::V4, now)
        .unwrap()
        .unwrap()
        .await;
    let mut hubs = [slot, None];
    let peer = two_transport_peer(&sim, &mut clock, 10, false).await;
    let ms = tcp::wall(&clock).unwrap();
    let record = Verified::parse(peer.record.clone(), ms).unwrap();
    active.directory().bootstrap(record).unwrap();
    active
        .directory()
        .link_worked(&peer.hash, crate::directory::Transport::Ssu2);
    let mut state = StateLoop::new(now);
    state.dial(&active, &mut clock, &mut hubs, vec![peer.hash]);
    hubs[0]
        .as_mut()
        .unwrap()
        .hub
        .flush(&mut clock)
        .await
        .unwrap();
    poll_jobs(&mut state);
    assert_eq!(state.links.pending.len(), 1);
    state.links.connecting.get_mut(&peer.hash).unwrap().last = true;
    if linked {
        state.connected(peer.hash, &clock);
        let port = Port::new(&active, peer.hash, None).unwrap();
        state.links.ports.insert(peer.hash, port);
    }
    sim.advance(Duration::from_secs(16));
    while !state.links.pending.is_empty() {
        let event = network::next(&mut hubs[0], clock.clone()).await;
        network::Network::handle(&mut hubs[0], &mut active, &mut state, &mut clock, event).await;
    }
    assert!(state.links.fallback.is_empty());
    assert_eq!(linked, state.links.ports.contains_key(&peer.hash));
    let banned = state.links.banned(peer.hash, clock.now());
    assert_eq!(banned, state.links.attempts.contains_key(&peer.hash));
    banned
}

#[tokio::test]
async fn an_ssu2_dial_that_fails_after_the_router_connected_in_backs_nothing_off() {
    assert!(!ssu2_dial_times_out(true).await);
    // With no link the failed last dial still backs the router off.
    assert!(ssu2_dial_times_out(false).await);
}

#[tokio::test]
async fn fallback_dials_past_the_cap_wait_for_the_next_pass() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let active = configured.activate(&mut clock, false).await.unwrap();
    let mut state = StateLoop::new(clock.now());
    for n in 0..12 {
        state.links.connecting.insert(
            RouterHash::new([n; 32]),
            links::Dial {
                since: clock.now(),
                last: false,
                fallback: false,
            },
        );
    }
    let waiting = [
        (
            RouterHash::new([20; 32]),
            crate::directory::Transport::Ntcp2,
        ),
        (RouterHash::new([21; 32]), crate::directory::Transport::Ssu2),
    ];
    state.links.fallback.extend(waiting);
    let mut hubs = [None, None];
    state.dial(
        &active,
        &mut clock,
        &mut hubs,
        vec![RouterHash::new([30; 32])],
    );
    assert_eq!(state.links.fallback, waiting);
    // Once a slot is free the waiting routers come first.
    state.links.connecting.clear();
    state.dial(&active, &mut clock, &mut hubs, Vec::new());
    assert!(state.links.fallback.is_empty());
    // Neither is in the directory, so each is looked up instead.
    assert!(waiting.iter().all(|(peer, _)| state.wanted.contains(peer)));
}

#[tokio::test]
async fn relay_dispatches_both_long_build_formats_to_verification() {
    let (_, mut clock, _net, mut configured) = configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, true).await.unwrap();
    let port = Port::new(&active, RouterHash::new([1; 32]), None).unwrap();
    let mut state = StateLoop::new(clock.now());
    let mut records = [0; 1 + 8 * 528];
    records[0] = 8;
    for (kind, payload) in [
        (MessageType::VariableTunnelBuild, &records[..]),
        (MessageType::TunnelBuild, &records[1..]),
    ] {
        let wire = Message {
            kind,
            id: 41,
            expiration_ms: tcp::wall(&clock).unwrap() + 20_000,
            payload,
        }
        .encode(Header::Short, 4352)
        .unwrap();
        state
            .receive(&mut active, &mut clock, &port, &wire, None)
            .unwrap();
        assert_eq!(state.links.builds, 1);
        // Invalid records still go through the bounded verifier and cannot create a tunnel.
        let event = state.links.jobs.next().await.unwrap();
        assert!(matches!(event, Event::Build(None)));
        state.event(&mut active, &mut clock, event).await.unwrap();
        assert_eq!(state.links.builds, 0);
        assert_eq!(active.relay.active(), 0);
    }
}

#[tokio::test]
async fn independent_session_lifetimes_and_no_directory_oracle() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut a = configured.activate(&mut clock, false).await.unwrap();
    let peer = RouterHash::new([1; 32]);
    let tcp = Port::new(&a, peer, None).unwrap();
    let mut state = StateLoop::new(clock.now());
    state.links.ports.insert(peer, tcp.clone());
    for (family, id) in [(Family::V4, 5), (Family::V6, 6)] {
        state.links.install_udp(&a, family, id, peer).unwrap();
    }
    let mut rejected = 0u64;
    for target in [a.hash(), RouterHash::new([7; 32])] {
        let wire = weaver_i2p_proto::router_store::lookup(
            target,
            peer,
            17,
            tcp::wall(&clock).unwrap() + 20_000,
        )
        .unwrap();
        state
            .receive(&mut a, &mut clock, &tcp, &wire, None)
            .unwrap();
        assert!(tcp.empty());
        assert!(state.links.jobs.is_empty());
        assert!(state.lookups.is_empty());
        rejected += wire.len() as u64;
        assert_eq!(
            a.tcp.shared.metrics.direct_directory.read().discarded,
            rejected
        );
    }
    state
        .receive(&mut a, &mut clock, &tcp, &[0; 3], None)
        .unwrap();
    assert_eq!(a.tcp.shared.metrics.unclassified.read().discarded, 3);
    assert_eq!(
        a.tcp
            .shared
            .metrics
            .unclassified
            .discards()
            .bytes(crate::driver::metrics::Discard::Malformed),
        3
    );
    assert_eq!(
        a.tcp.shared.metrics.direct_directory.read().discarded,
        rejected
    );
    assert!(state.links.ports[&peer].udp.is_none());
    state.links.closed(peer, None);
    assert_eq!(state.links.ports[&peer].udp, Some((Family::V4, 5)));
    state.links.ended(Family::V4, 5);
    assert_eq!(state.links.ports[&peer].udp, Some((Family::V6, 6)));
    state.links.closed(peer, None);
    assert_eq!(state.links.ports[&peer].udp, Some((Family::V6, 6)));
    for i in 7..=9 {
        state
            .links
            .install_udp(&a, Family::V6, i, RouterHash::new([i as u8; 32]))
            .unwrap();
    }
    state.links.ended(Family::V6, 7);
    for id in [6, 8, 9] {
        let first = state.links.other(Family::V6, id, 0).unwrap();
        let last = state.links.other(Family::V6, id, u32::MAX).unwrap();
        let own = state.links.udp_port((Family::V6, id)).unwrap().peer();
        assert!(first != last && first != own && last != own);
    }
    state.links.ended(Family::V6, 6);
    assert!(!state.links.ports.contains_key(&peer));
}

#[tokio::test]
async fn a_packet_record_enters_only_as_the_senders_own_or_a_vouched_third_party() {
    use weaver_i2p_proto::ssu2::packet::{Block, PeerTest};
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let active = configured.activate(&mut clock, false).await.unwrap();
    let ms = tcp::wall(&clock).unwrap();
    let record = || Verified::parse(active.hidden.clone(), ms).unwrap();
    let hash = record().hash();
    let sender = RouterHash::new([9; 32]);
    let test = |router| {
        Block::PeerTest(PeerTest {
            message: weaver_i2p_proto::ssu2::packet::PeerTestMessage::Answer,
            code: weaver_i2p_proto::ssu2::packet::PeerTestCode::Accept,
            router: Some(router),
            nonce: 1,
            timestamp: 0,
            address: ([192, 0, 2, 9], 9).into(),
            signature: None,
        })
    };
    let admitted = |own, blocks: &[Block<'_>], vouched: Option<RouterHash>| {
        let mut filter = network::RecordFilter::new(own, Some(&record()), blocks);
        filter.accepted(vouched);
        filter.admit(Some(record())).is_some()
    };
    // The sender's own record needs no block.
    assert!(admitted(hash, &[], None));
    // A third party enters when a block names it and the controller
    // accepted that block.
    assert!(admitted(sender, &[test(hash)], Some(hash)));
    // Named but refused, accepted but unnamed, or vouched for another
    // router: dropped.
    assert!(!admitted(sender, &[test(hash)], None));
    assert!(!admitted(sender, &[test(sender)], Some(hash)));
    assert!(!admitted(sender, &[test(hash)], Some(sender)));
    assert!(!admitted(sender, &[], None));
}

#[tokio::test]
async fn an_address_opened_published_and_retired_is_counted_once_each() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let (handle, mut requests) = active.addresses(1).unwrap();
    let mut opening = Box::pin(handle.open_address(Default::default()));
    assert!(futures::poll!(&mut opening).is_pending());
    let addr = requests.next(clock.clone()).await.unwrap();
    let owner = addr.owner();
    let now = clock.now();
    let mut state = StateLoop::new(now);
    state.owners.open(addr, now, &mut active.progress.addresses);
    let counts = async |state: &mut StateLoop, active: &mut Active<'_>, clock: &mut Clock| {
        let mut dial = Vec::new();
        state
            .owners
            .service(
                active,
                &mut state.links,
                clock,
                &mut dial,
                None,
                &mut state.turn,
            )
            .await
            .unwrap();
        active.diagnostics(Owner::Router).addresses
    };
    let opened = AddressEvents {
        created: 1,
        ..Default::default()
    };
    assert_eq!(counts(&mut state, &mut active, &mut clock).await, opened);
    let until = clock.now() + Duration::from_secs(600);
    state.owners.address(owner).acknowledge(until);
    let published = AddressEvents {
        published: 1,
        ..opened
    };
    assert_eq!(counts(&mut state, &mut active, &mut clock).await, published);
    // Publication is counted once, however often the address is serviced.
    state.owners.address(owner);
    assert_eq!(counts(&mut state, &mut active, &mut clock).await, published);
    drop(opening);
    state.owners.address(owner).closed().await;
    state.owners.address(owner);
    let retired = AddressEvents {
        retired: 1,
        ..published
    };
    assert_eq!(counts(&mut state, &mut active, &mut clock).await, retired);
    assert_eq!(state.owners.len(), 1);
}

/// A reachable router on the simulated route that publishes both
/// transports. Its listener holds what dials it; its socket, when bound,
/// holds what is sent to it.
struct Peer {
    net: Arc<SimNet>,
    tcp: Tcp,
    _udp: Option<Box<dyn crate::Datagrams>>,
    record: Bytes,
    hash: RouterHash,
}

async fn two_transport_peer(sim: &Simulation, clock: &mut Clock, host: u8, ssu2: bool) -> Peer {
    use crate::{AddressSource, RouterNet};
    let addr = ([192, 0, 2, host], 14444).into();
    let route = RouteKey([1; 32]);
    let net = Arc::new(sim.router(
        addr,
        route,
        FamilyCaps {
            udp_payload_max: Some(1360),
            inbound: Some((addr, AddressSource::Configured)),
            ..Default::default()
        },
    ));
    let (signed, key, _) =
        crate::recovery::tests::relay_identity(clock, &net.capabilities().borrow());
    let udp = if ssu2 {
        Some(net.udp(Family::V4).await.unwrap().unwrap().value)
    } else {
        None
    };
    let tcp = Tcp::new(
        net.clone(),
        route,
        &*clock,
        Budget::new(64).unwrap(),
        Limits::default(),
        signed.clone(),
        key,
    )
    .await
    .unwrap();
    let hash = Verified::parse(signed.clone(), tcp::wall(&*clock).unwrap())
        .unwrap()
        .hash();
    Peer {
        net,
        tcp,
        _udp: udp,
        record: signed,
        hash,
    }
}

/// Polls every dial job once, so each TCP dial reaches its peer.
fn poll_jobs(state: &mut StateLoop) {
    use futures::FutureExt;
    // No dial completes without its peer's answer.
    assert!(!matches!(
        state.links.jobs.next().now_or_never(),
        Some(Some(_))
    ));
}

#[tokio::test]
async fn routers_on_both_transports_get_first_dials_on_both() {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let (_, slot) = network::Network::open(&mut active, Family::V4, now)
        .unwrap()
        .unwrap()
        .await;
    let mut hubs = [slot, None];
    let mut peers = Vec::new();
    for host in 10..22 {
        let peer = two_transport_peer(&sim, &mut clock, host, true).await;
        let ms = tcp::wall(&clock).unwrap();
        let record = Verified::parse(peer.record.clone(), ms).unwrap();
        active.directory().bootstrap(record).unwrap();
        peers.push(peer);
    }
    let mut listeners = Vec::new();
    for peer in &peers {
        listeners.push(peer.tcp.listen().await.unwrap());
    }
    let mut state = StateLoop::new(now);
    let wanted = peers.iter().map(|p| p.hash).collect();
    state.dial(&active, &mut clock, &mut hubs, wanted);
    hubs[0]
        .as_mut()
        .unwrap()
        .hub
        .flush(&mut clock)
        .await
        .unwrap();
    poll_jobs(&mut state);
    let (mut ntcp2, mut ssu2) = (0, 0);
    for peer in &peers {
        let received = peer.net.queued();
        // Each router is dialled once, on one transport.
        assert_eq!(received.tcp + usize::from(received.udp > 0), 1);
        ntcp2 += received.tcp;
        ssu2 += usize::from(received.udp > 0);
    }
    assert_eq!(state.links.pending.len(), ssu2);
    assert!(ntcp2 > 0 && ssu2 > 0, "{ntcp2} NTCP2, {ssu2} SSU2");
}

#[tokio::test]
async fn a_router_with_dead_ssu2_is_reached_over_ntcp2_on_fallback_and_then_directly() {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), true);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let now = clock.now();
    let (_, slot) = network::Network::open(&mut active, Family::V4, now)
        .unwrap()
        .unwrap()
        .await;
    let mut hubs = [slot, None];
    // The router publishes SSU2 but no longer answers on it. SSU2 last
    // worked, so it is the first choice.
    let peer = two_transport_peer(&sim, &mut clock, 10, false).await;
    let ms = tcp::wall(&clock).unwrap();
    let record = Verified::parse(peer.record.clone(), ms).unwrap();
    active.directory().bootstrap(record).unwrap();
    let listener = peer.tcp.listen().await.unwrap();
    active
        .directory()
        .link_worked(&peer.hash, crate::directory::Transport::Ssu2);
    let mut state = StateLoop::new(now);
    state.dial(&active, &mut clock, &mut hubs, vec![peer.hash]);
    hubs[0]
        .as_mut()
        .unwrap()
        .hub
        .flush(&mut clock)
        .await
        .unwrap();
    poll_jobs(&mut state);
    assert_eq!(state.links.pending.len(), 1);
    assert_eq!(peer.net.queued().tcp, 0);
    // The SSU2 handshake times out and moves the router to NTCP2.
    sim.advance(Duration::from_secs(16));
    while state.links.fallback.is_empty() {
        let event = network::next(&mut hubs[0], clock.clone()).await;
        network::Network::handle(&mut hubs[0], &mut active, &mut state, &mut clock, event).await;
    }
    assert!(state.links.pending.is_empty());
    assert!(!state.links.banned(peer.hash, clock.now()));
    state.dial(&active, &mut clock, &mut hubs, Vec::new());
    let response = Entropy::draw(&mut clock);
    let (opened, accepted) = tokio::join!(state.links.jobs.next(), async {
        peer.tcp
            .accept_on(&clock, listener.as_ref())
            .await?
            .establish(&clock, response)
            .await
    });
    let _inbound = accepted.unwrap();
    state
        .event(&mut active, &mut clock, opened.unwrap())
        .await
        .unwrap();
    assert!(state.links.ports.contains_key(&peer.hash));
    assert_eq!(
        active.directory().worked(&peer.hash),
        Some(crate::directory::Transport::Ntcp2)
    );
    {
        use crate::events::{
            Attempt::{Fallback, First},
            Transport::{Ntcp2, Ssu2},
        };
        assert_eq!(
            clock.dials(),
            [(Ssu2, First, false), (Ntcp2, Fallback, true)]
        );
    }
    // The next dial goes straight to NTCP2 and sends nothing over SSU2.
    let mut state = StateLoop::new(clock.now());
    state.dial(&active, &mut clock, &mut hubs, vec![peer.hash]);
    poll_jobs(&mut state);
    assert!(state.links.pending.is_empty());
    assert_eq!(peer.net.queued().tcp, 1);
}

/// Records the order a reseed pass asks its sources in; every fetch fails,
/// so each pass asks all of them and the router retries after its back-off.
struct Order(watch::Sender<Vec<SourceId>>);
impl Bootstrap for Order {
    fn sources(&self) -> Vec<SourceId> {
        (0..8).map(SourceId).collect()
    }
    fn fetch(
        &self,
        source: SourceId,
        _: usize,
    ) -> BoxFuture<'_, std::result::Result<Routed<Bytes>, BootstrapError>> {
        self.0.send_modify(|asked| asked.push(source));
        Box::pin(async { Err(BootstrapError::Name) })
    }
}

#[tokio::test]
async fn each_reseed_pass_of_a_running_router_draws_its_own_source_order() {
    const SOURCES: usize = 8;
    const PASSES: usize = 4;
    let mut first_asked = Vec::new();
    for seed in [7, 8] {
        let (asked, seen) = watch::channel(Vec::new());
        let (sim, _, _net, configured) = configured_fixture(Arc::new(Order(asked)), true);
        let clock = Clock(Arc::new(Mutex::new(sim.env(seed))));
        let signer = Signer::new("fixture".into(), [255; 512]).unwrap();
        let control = configured
            .serve_guarded(clock, vec![signer], ())
            .await
            .unwrap();
        let mut status = control.diagnostics();
        for pass in 1..=PASSES {
            // The end of a pass is reported on the router's next turn.
            status
                .wait_for(|s| s.bootstrap.failed >= pass as u64)
                .await
                .unwrap();
            if pass < PASSES {
                // Past the longest back-off; an unchanged apply wakes the
                // loop to read the moved clock and start the next pass.
                sim.advance(Duration::from_secs(1801));
                control.apply(control.initial).await.unwrap();
            }
        }
        let order = seen.borrow().clone();
        control.shutdown().await.unwrap();
        assert!(order.len() >= SOURCES * PASSES, "{order:?}");
        let passes: Vec<_> = order.chunks(SOURCES).take(PASSES).collect();
        for pass in &passes {
            let mut sorted = pass.to_vec();
            sorted.sort_by_key(|id| id.0);
            assert_eq!(sorted, (0..8).map(SourceId).collect::<Vec<_>>(), "{pass:?}");
        }
        let firsts: Vec<_> = passes.iter().map(|pass| pass[0]).collect();
        assert!(
            firsts.iter().any(|&f| f != firsts[0]),
            "seed {seed}: {firsts:?}"
        );
        first_asked.push(firsts[0]);
    }
    assert_ne!(first_asked[0], first_asked[1]);
}

/// A router with both signed reseed fixtures as its sources, started
/// `age_ms` after the archives' time.
fn reseeding(age_ms: u64, store: Arc<dyn RouterStore>) -> (Simulation, Clock, SimNet, Configured) {
    use bootstrap::tests::{Files, NOW};
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW + age_ms));
    fixture_in(sim, Arc::new(Files(&[1, 2])), false, store, 64)
}

#[tokio::test]
async fn a_reseed_is_imported_and_counted_whether_its_records_are_fresh_or_days_old() {
    use crate::driver::SeedPass;
    // A reseed file is old by nature; two days is well within its window.
    for age_ms in [0, 2 * 86_400_000] {
        let (_, clock, _net, configured) =
            reseeding(age_ms, Arc::new(recovery::tests::Fake::default()));
        let signers = vec![bootstrap::tests::signer()];
        let control = configured.serve_guarded(clock, signers, ()).await.unwrap();
        let mut reports = control.diagnostics();
        let status = reports
            .wait_for(|s| s.bootstrap.succeeded + s.bootstrap.failed > 0)
            .await
            .unwrap()
            .clone();
        assert_eq!(status.known_routers, 2, "{age_ms}");
        let totals = status.bootstrap;
        assert_eq!(
            (totals.succeeded, totals.failed, totals.imported),
            (1, 0, 2),
            "{age_ms}"
        );
        assert_eq!(
            status.seed_passes.last(),
            Some(SeedPass {
                succeeded: true,
                imported: 2,
                report: bootstrap::Report {
                    tried: 2,
                    productive: 2,
                    skipped: bootstrap::Skipped::default(),
                },
            }),
            "{age_ms}"
        );
        control.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn signed_bootstrap_to_clean_restart_and_an_identity_reset_that_keeps_the_routers() {
    use crate::driver::steps;
    let store = Arc::new(recovery::tests::Fake::default());
    let (_, mut clock, _net, mut configured) = reseeding(0, store.clone());
    let first = configured.activate(&mut clock, false).await.unwrap();
    let hash = first.hash();
    assert_eq!(first.known(), 0);
    assert!(matches!(
        first.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
    let signers = vec![bootstrap::tests::signer()];
    let control = configured
        .serve_guarded(clock, signers.clone(), ())
        .await
        .unwrap();
    let mut reports = control.diagnostics();
    let totals = reports
        .wait_for(|s| s.bootstrap.succeeded + s.bootstrap.failed > 0)
        .await
        .unwrap()
        .bootstrap;
    assert_eq!(
        (totals.succeeded, totals.imported, totals.single_source),
        (1, 2, 0)
    );
    control.shutdown().await.unwrap();
    let saved = store.load_routers(None, recovery::PAGE).await.unwrap();
    assert_eq!(saved.rows.len(), 2);

    let (sim, _, net, mut configured) = reseeding(0, store.clone());
    // Randomness of its own, not the first run's again.
    let mut clock = Clock(Arc::new(Mutex::new(sim.env(8))));
    let mut second = configured.activate(&mut clock, false).await.unwrap();
    assert_eq!(second.hash(), hash);
    assert_eq!(second.known(), 2);
    // Neither signed fixture advertises a dialable directory router.
    assert!(!second.directory().has_direct_floodfill());
    assert!(matches!(
        second.shutdown(&clock).await.unwrap(),
        Shutdown::Stopped
    ));
    let mut reset = configured.activate(&mut clock, true).await.unwrap();
    assert_ne!(reset.hash(), hash);
    assert_eq!(reset.known(), 2);
    net.change(None);
    assert!(matches!(
        steps::seed(&mut reset, &clock, &signers).await,
        Err(Error::Route)
    ));
}

#[test]
fn the_directory_limit_is_checked_against_its_range() {
    let ok = |memory_mib, routers| {
        Settings {
            memory_mib,
            routers,
            ..Settings::default()
        }
        .validate()
        .is_ok()
    };
    use crate::directory::{MAX_ROUTERS, MIN_ROUTERS};
    assert!(ok(128, None));
    assert!(ok(128, Some(MIN_ROUTERS)));
    assert!(!ok(128, Some(MIN_ROUTERS - 1)));
    // Within the row half at 128 MiB, past the class at 128 MiB, and
    // within the class of a larger budget.
    assert!(ok(128, Some(16_000)));
    assert!(!ok(128, Some(MAX_ROUTERS)));
    assert!(ok(1024, Some(MAX_ROUTERS)));
    assert!(!ok(1024, Some(MAX_ROUTERS + 1)));
}

/// What an idle router charges, class by class in `Class::ALL` order,
/// with relaying on and one IPv4 socket: what its transports, relay and
/// recovery hold from their start, and the reseed's rows with recovery's
/// share of them.
const IDLE: [usize; 7] = {
    use crate::{directory, driver::MIN_KNOWN, relay, tcp, udp};
    [
        crate::recovery::IDENTITY_BYTES
            + MIN_KNOWN * crate::recovery::ROUTER_BYTES
            + tcp::CONTROL_BYTES
            + udp::HUB_BYTES
            + relay::data::replay::KEY_BYTES,
        udp::SOCKET_BYTES,
        0,
        0,
        0,
        directory::RESEED_BYTES + MIN_KNOWN * directory::ROW_BYTES,
        relay::INDEX_BYTES + 2 * relay::data::replay::KEY_BYTES,
    ]
};

/// Rows a router learns past the reseed's, and their records, are given
/// back once they age out: the router holds its idle bytes again.
#[tokio::test]
async fn a_router_whose_learned_rows_aged_out_holds_its_idle_bytes_again() {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), true);
    let budget = configured.budget();
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let used = || Class::ALL.map(|class| budget.used(class));
    assert_eq!(used(), IDLE);
    for host in 10..10 + 2 * crate::driver::MIN_KNOWN as u8 {
        let peer = two_transport_peer(&sim, &mut clock, host, false).await;
        let record = Verified::parse(peer.record, tcp::wall(&clock).unwrap()).unwrap();
        active.directory().bootstrap(record).unwrap();
    }
    assert!(used()[Class::Directory as usize] > IDLE[Class::Directory as usize]);
    sim.advance(Duration::from_secs(crate::directory::MAX_AGE_SECS + 1));
    active.directory().expire(tcp::wall(&clock).unwrap());
    assert_eq!(used(), IDLE);
}

/// What an idle router charges does not depend on its ceiling: every
/// structure grows with use, not with the room it is given.
#[tokio::test]
async fn an_idle_router_holds_the_same_bytes_at_every_ceiling() {
    for mib in [64, 256, 512, crate::budget::MAX_MEMORY_MIB] {
        let (_, mut clock, _net, mut configured) = fixture_at(
            Arc::new(Held::default()),
            true,
            Arc::new(recovery::tests::Fake::default()),
            mib,
        );
        let budget = configured.budget();
        let active = configured.activate(&mut clock, false).await.unwrap();
        let used = Class::ALL.map(|class| budget.used(class));
        assert_eq!(used, IDLE, "{mib} MiB");
        // Moving the ceiling of an idle router changes none of it.
        budget.set_ceiling(64).unwrap();
        assert_eq!(Class::ALL.map(|class| budget.used(class)), used);
        budget.set_ceiling(mib).unwrap();
        assert_eq!(Class::ALL.map(|class| budget.used(class)), used);
        drop(active);
    }
}

/// An exploratory target whose nearest floodfills are not linked is held
/// while they are dialled, and is asked as soon as one of them links.
#[tokio::test]
async fn an_exploratory_target_waits_for_its_dialled_floodfill_to_link() {
    let (_sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), false);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let ms = tcp::wall(&clock).unwrap();
    for seed in 1..=12 {
        let record = crate::directory::tests::floodfill_at(seed, ms, ms);
        active.directory().bootstrap(record).unwrap();
    }
    let now = clock.now();
    let mut state = StateLoop::new(now);
    state.idle = None;
    let mut dial = Vec::new();
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    // No floodfill is linked: every target of the round is held, and its
    // nearest floodfills are dialled.
    let held = discovery::rounds(active.known());
    assert_eq!(state.exploring.len(), held);
    assert!(state.lookups.is_empty());
    assert!(
        state
            .exploring
            .iter()
            .all(|&(_, by)| by == now + discovery::DIALLED)
    );
    assert!(!dial.is_empty());
    // A later round keeps the held targets in place of new ones.
    let targets = state.exploring.clone();
    state.explore = now;
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    assert_eq!(state.exploring, targets);
    // One of the first target's nearest floodfills links: the target is
    // asked of it at once, before its bound.
    let (target, _) = targets[0];
    let seconds = UnixSeconds(ms / 1000);
    let nearest = active
        .directory
        .closest(target.as_bytes(), seconds, 8)
        .unwrap();
    let peer = nearest[0];
    let port = Port::new(&active, peer, None).unwrap();
    state.links.ports.insert(peer, port.clone());
    state.connected(peer, &clock);
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    assert_eq!(clock.now(), now);
    assert!(!port.empty());
    let (_, _, kind) = state.lookups[&target];
    assert_eq!(kind, crate::events::LookupKind::Exploratory);
    assert!(!state.exploring.iter().any(|&(held, _)| held == target));
}

/// A held exploratory target whose nearest floodfills never link goes to
/// the nearest linked floodfill once its bound passes, and not before.
#[tokio::test]
async fn an_exploratory_target_goes_to_the_nearest_linked_floodfill_at_its_bound() {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), false);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let ms = tcp::wall(&clock).unwrap();
    let mut floodfills = Vec::new();
    for seed in 1..=12 {
        let record = crate::directory::tests::floodfill_at(seed, ms, ms);
        floodfills.push(record.hash());
        active.directory().bootstrap(record).unwrap();
    }
    let now = clock.now();
    let mut state = StateLoop::new(now);
    state.idle = None;
    // No round runs; one target is held.
    state.explore = now + Duration::from_secs(3600);
    let target = RouterHash::new([0x5a; 32]);
    let by = now + discovery::DIALLED;
    state.exploring.push((target, by));
    // With no paths to keep, the held target's bound is the wakeup.
    let owners = std::mem::replace(&mut state.owners, owners::Owners::new(now));
    state.owners.clear();
    assert_eq!(state.path_deadline(active.known(), now), Some(by));
    state.owners = owners;
    let seconds = UnixSeconds(ms / 1000);
    let nearest = active
        .directory
        .closest(target.as_bytes(), seconds, 8)
        .unwrap();
    // Two floodfills outside the target's nearest eight link. The nearer
    // of the two to the target is the one asked.
    let key = weaver_i2p_proto::routing::routing_key(target.as_bytes(), seconds.0).unwrap();
    let distance = |hash: &RouterHash| {
        let mut d = [0u8; 32];
        for (i, b) in d.iter_mut().enumerate() {
            *b = hash.as_bytes()[i] ^ key[i];
        }
        d
    };
    let mut outside = floodfills
        .iter()
        .copied()
        .filter(|hash| !nearest.contains(hash))
        .collect::<Vec<_>>();
    outside.sort_by_key(distance);
    let ports = outside
        .iter()
        .take(2)
        .map(|&peer| {
            let port = Port::new(&active, peer, None).unwrap();
            state.links.ports.insert(peer, port.clone());
            state.connected(peer, &clock);
            port
        })
        .collect::<Vec<_>>();
    let mut dial = Vec::new();
    // A link that is none of its nearest leaves it held.
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    assert!(state.lookups.is_empty());
    assert_eq!(state.exploring, [(target, by)]);
    assert!(ports.iter().all(Port::empty));
    sim.advance(discovery::DIALLED);
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    assert!(state.exploring.is_empty());
    let (_, _, kind) = state.lookups[&target];
    assert_eq!(kind, crate::events::LookupKind::Exploratory);
    assert!(!ports[0].empty());
    assert!(ports[1].empty());
}

/// A held target with no linked floodfill at its bound is let go, and the
/// held targets no longer set a wakeup.
#[tokio::test]
async fn an_exploratory_target_with_no_linked_floodfill_is_let_go_at_its_bound() {
    let (sim, mut clock, _net, mut configured) =
        configured_fixture(Arc::new(Held::default()), false);
    let mut active = configured.activate(&mut clock, false).await.unwrap();
    let ms = tcp::wall(&clock).unwrap();
    for seed in 1..=12 {
        let record = crate::directory::tests::floodfill_at(seed, ms, ms);
        active.directory().bootstrap(record).unwrap();
    }
    let now = clock.now();
    let mut state = StateLoop::new(now);
    state.idle = None;
    state.explore = now + Duration::from_secs(3600);
    state
        .exploring
        .push((RouterHash::new([0x5a; 32]), now + discovery::DIALLED));
    sim.advance(discovery::DIALLED);
    let mut dial = Vec::new();
    state.explore(&mut active, &mut clock, &mut dial).unwrap();
    assert!(state.exploring.is_empty());
    assert!(state.lookups.is_empty());
}
