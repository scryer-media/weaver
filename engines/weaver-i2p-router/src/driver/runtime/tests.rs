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
            pending().await
        })
    }
}

fn fixture(port: Arc<dyn Bootstrap>) -> (Clock, SimNet, Configured) {
    let sim = Simulation::new(UNIX_EPOCH + Duration::from_secs(1_800_000_000));
    let clock = Clock(Arc::new(Mutex::new(sim.env(7))));
    let net = sim.router(
        ([192, 0, 2, 2], 14444).into(),
        RouteKey([1; 32]),
        FamilyCaps {
            udp_payload_max: Some(1360),
            inbound: None,
        },
    );
    let configured = Configured::new(
        Arc::new(net.clone()),
        port,
        Arc::new(crate::recovery::tests::Fake::default()),
        Settings {
            memory_mib: 64,
            ..Default::default()
        },
    )
    .unwrap();
    (clock, net, configured)
}

#[tokio::test]
async fn empty_sources_never_bind_an_outbound_socket() {
    let (clock, net, configured) = fixture(Arc::new(crate::acceptance::Empty::default()));
    let Err(error) = configured.serve(clock, Vec::new()).await else {
        panic!("unexpected activation")
    };
    assert_eq!(State::failure(&error), State::Blocked(Reason::NeedsSources));
    assert_eq!(net.bindings().udp, 0);
    assert_eq!(net.bindings().tcp, 0);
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
