// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    BootstrapError, BoxFuture, FamilyCaps, RouteKey, Routed, SourceId,
    sim::{SimEnv, SimNet, Simulation},
};
use std::sync::Mutex;
use tokio::sync::Notify;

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
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let clock = Clock(Arc::new(Mutex::new(sim.env(7))));
    let addr = ([192, 0, 2, 2], 14444).into();
    let net = sim.router(
        addr,
        RouteKey([1; 32]),
        FamilyCaps {
            udp_payload_max: Some(1360),
            inbound: relay.then_some((addr, crate::AddressSource::Configured)),
        },
    );
    let configured = Configured::new(
        Arc::new(net.clone()),
        port,
        Arc::new(crate::recovery::tests::Fake::default()),
        Settings {
            memory_mib: 64,
            relay: relay.then(crate::relay::Options::default),
            ..Default::default()
        },
    )
    .unwrap();
    (sim, clock, net, configured)
}

#[tokio::test]
async fn relay_stays_bound_through_wind_down_while_hidden_router_goes_idle() {
    for relay in [false, true] {
        let port = Arc::new(Held::default());
        let (sim, clock, net, configured) = configured_fixture(port.clone(), relay);
        let signer = Signer::new("fixture".into(), [255; 512]).unwrap();
        let control = configured.serve(clock, vec![signer]).await.unwrap();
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
        assert_eq!(net.bindings().udp, usize::from(relay));
        assert_eq!(net.bindings().tcp, usize::from(relay));
        assert!(!control.is_finished());
        control.shutdown().await.unwrap();
        assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
    }
}

#[tokio::test]
async fn relay_without_sources_is_blocked_before_binding() {
    let (_, clock, net, configured) =
        configured_fixture(Arc::new(crate::acceptance::Empty::default()), true);
    let control = configured.serve(clock, vec![]).await.unwrap();
    assert_eq!(
        control.diagnostics().borrow().state,
        State::Blocked(Reason::NeedsSources)
    );
    assert_eq!(net.bindings().udp + net.bindings().tcp, 0);
    control.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_sources_never_bind_an_outbound_socket() {
    let (clock, net, configured) = fixture(Arc::new(crate::acceptance::Empty::default()));
    let control = configured.serve(clock, Vec::new()).await.unwrap();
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
        let control = configured.serve(clock, vec![signer]).await.unwrap();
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

#[test]
fn inbound_handshake_pressure_preserves_outbound_and_worker_capacity() {
    let budget = Budget::new(64).unwrap();
    let mut permits = Vec::new();
    while let Ok(charge) = budget.handshake(64 * 1024, true) {
        permits.push(charge)
    }
    assert!(!permits.is_empty());
    for _ in 0..8 {
        permits.push(budget.handshake(64 * 1024, false).unwrap());
    }
    assert!(budget.handshake(64 * 1024, false).is_err());
    permits.push(budget.charge(Class::Control, 512 * 1024).unwrap());
    drop(permits);
    assert_eq!(budget.used(Class::Control), 0);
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
    for n in 0..3600 {
        let now = start + Duration::from_secs(n);
        state.last_timer = Some(now);
        assert_eq!(state.timer(Some(now)), Some(now + Duration::from_secs(1)));
    }
    state.idle = None;
    assert_eq!(state.timer(Some(start)), Some(start));
    assert!(state.timer(None).is_none());
}

#[tokio::test]
async fn idle_paths_park_until_a_record_or_demand_arrives() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut active = configured
        .activate(
            &mut clock,
            Demand {
                downloading: 1,
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap()
        .unwrap();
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
        .get_mut(&Owner::Router)
        .unwrap()
        .update(
            &mut active,
            &state.links,
            &mut clock,
            &mut dial,
            Some(Duration::ZERO),
            None,
        )
        .unwrap();
    assert!(dial.is_empty());
    assert_eq!(state.explore, now + Duration::from_secs(45));
    assert_eq!(
        state.path_deadline(1, now),
        Some(now + Duration::from_secs(15))
    );

    state.resume_demand(now, 1);
    assert_eq!(state.path_deadline(1, now), Some(now));
    assert_eq!(state.explore, now + Duration::from_secs(3));
    state
        .owners
        .get_mut(&Owner::Router)
        .unwrap()
        .update(&mut active, &state.links, &mut clock, &mut dial, None, None)
        .unwrap();
    assert_eq!(
        state.path_deadline(1, now),
        Some(now + Duration::from_secs(2))
    );
}

#[tokio::test]
async fn independent_session_lifetimes_and_no_directory_oracle() {
    let (mut clock, _net, mut configured) = fixture(Arc::new(Held::default()));
    let mut a = configured
        .activate(
            &mut clock,
            Demand {
                downloading: 1,
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap()
        .unwrap();
    let peer = RouterHash::new([1; 32]);
    let tcp = Port::new(&a, peer, None).unwrap();
    let mut state = StateLoop::new(clock.now());
    state.links.ports.insert(peer, tcp.clone());
    for (family, id) in [(Family::V4, 5), (Family::V6, 6)] {
        state.links.install_udp(&a, family, id, peer).unwrap();
    }
    for target in [a.hash(), RouterHash::new([7; 32])] {
        let wire = weaver_i2p_proto::router_store::lookup(
            target,
            peer,
            17,
            tcp::wall(&clock).unwrap() + 20_000,
        )
        .unwrap();
        state.receive(&mut a, &mut clock, &tcp, &wire).unwrap();
        assert!(tcp.empty());
        assert!(state.links.jobs.is_empty());
        assert!(state.lookups.is_empty());
    }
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
