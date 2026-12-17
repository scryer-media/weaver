// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Fake, Lab};
use crate::{
    bootstrap::{
        self,
        tests::{Files, NOW, signer},
    },
    budget::Budget,
    driver::{Error, Router, Seed},
    recovery::Clear,
    tcp::Limits,
};
use std::{sync::Arc, time::Duration};

fn driver(lab: &Lab, sources: &'static [u32], store: Arc<Fake>) -> Router {
    Router::new(
        Arc::new(lab.net.clone()),
        Arc::new(Files(sources)),
        store,
        Budget::new(64).unwrap(),
    )
    .unwrap()
}

#[tokio::test]
async fn relay_requires_both_route_capabilities_and_binds_on_the_saved_generation() {
    use crate::{AddressSource, FamilyCaps, RouteKey, relay::Options};
    let mut lab = Lab::new();
    let mut router = driver(&lab, &[], lab.db.clone());
    let enabled = Some(Options::default());
    assert!(matches!(
        router
            .start_with_relay(&mut lab.env, Limits::default(), false, enabled)
            .await,
        Err(Error::Relay(_))
    ));
    let addr = ([192, 0, 2, 1], 17777).into();
    let key = RouteKey([1; 32]);
    for (payload, inbound) in [
        (1400, None),
        (1279, Some((addr, AddressSource::Configured))),
    ] {
        lab.net.change(Some((
            key,
            FamilyCaps {
                udp_payload_max: Some(payload),
                inbound,
            },
        )));
        assert!(matches!(
            router
                .start_with_relay(&mut lab.env, Limits::default(), false, enabled)
                .await,
            Err(Error::Relay(_))
        ));
    }
    lab.net.change(Some((
        key,
        FamilyCaps {
            udp_payload_max: Some(1280),
            inbound: Some((addr, AddressSource::Configured)),
        },
    )));
    let mut active = router
        .start_with_relay(&mut lab.env, Limits::default(), false, enabled)
        .await
        .unwrap();
    let generation = active.generation();
    let (relay, _, udp) = active.relay().unwrap();
    assert_eq!(udp.unwrap().generation(), generation);
    assert!(relay.publication_due(crate::Env::now(&lab.env)));
    assert_eq!(active.publish_due(&mut lab.env).await.unwrap(), 0);
    lab.net.change(None);
    assert!(matches!(
        active.publish_due(&mut lab.env).await,
        Err(Error::Route)
    ));
    assert!(matches!(active.relay(), Err(Error::Route)));
}

#[tokio::test]
async fn signed_bootstrap_to_clean_restart_and_independent_resets() {
    let mut lab = Lab::new();
    lab.sim
        .advance(Duration::from_millis(NOW - super::NOW * 1000));
    let mut router = driver(&lab, &[1, 2], lab.db.clone());
    let mut first = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    let hash = first.hash();
    assert_eq!(first.known(), 0);
    assert!(matches!(
        first.seed(&lab.env, &[signer()]).await.unwrap(),
        Seed::Imported {
            added: 2,
            single_source: false,
            ..
        }
    ));
    assert!(matches!(
        first.seed(&lab.env, &[]).await.unwrap(),
        Seed::Ready
    ));
    assert!(matches!(
        first.shutdown(&lab.env).await.unwrap(),
        crate::driver::Shutdown::Stopped
    ));
    assert_eq!(lab.db.0.lock().unwrap().routers.len(), 2);
    let mut second = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    assert_eq!(second.hash(), hash);
    assert_eq!(second.known(), 2);
    second.clear(Clear::History).await.unwrap();
    assert_eq!(second.known(), 2);
    assert!(matches!(
        second.shutdown(&lab.env).await.unwrap(),
        crate::driver::Shutdown::Stopped
    ));
    let mut reset = router
        .start(&mut lab.env, Limits::default(), true)
        .await
        .unwrap();
    assert_ne!(reset.hash(), hash);
    assert_eq!(reset.known(), 2);
    reset.clear(Clear::Routers).await.unwrap();
    assert_eq!(reset.known(), 0);
    assert!(lab.db.0.lock().unwrap().routers.is_empty());
    lab.net.change(None);
    assert!(matches!(
        reset.seed(&lab.env, &[signer()]).await,
        Err(Error::Route)
    ));
}

#[tokio::test]
async fn threshold_and_retry_use_the_injected_clock() {
    let mut lab = Lab::new();
    let mut router = driver(&lab, &[0], lab.db.clone());
    let mut active = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    assert!(matches!(
        active.seed(&lab.env, &[signer()]).await,
        Err(Error::Bootstrap(bootstrap::Error::Failed(_)))
    ));
    assert!(matches!(
        active.seed(&lab.env, &[]).await,
        Ok(Seed::Waiting(_))
    ));
    lab.sim.advance(Duration::from_secs(30));
    for _ in 0..49 {
        active.directory().direct(lab.peer()).unwrap();
    }
    assert!(matches!(
        active.seed(&lab.env, &[signer()]).await,
        Err(Error::Bootstrap(bootstrap::Error::Failed(_)))
    ));
    active.directory().direct(lab.peer()).unwrap();
    assert!(matches!(active.seed(&lab.env, &[]).await, Ok(Seed::Ready)));
}

#[tokio::test]
async fn configured_idle_stop_debt_blocked_and_revoked_states() {
    use crate::driver::{Configured, Demand, Reason, Settings, State};
    use crate::tunnels::Owner;
    let mut lab = Lab::new();
    let config = Settings {
        addresses: 1,
        udp_links: 8,
        ..Default::default()
    };
    let mut owner = Configured::new(
        Arc::new(lab.net.clone()),
        Arc::new(Files(&[])),
        lab.db.clone(),
        config,
    )
    .unwrap();
    let idle = Demand::default();
    assert_eq!(State::requested(false, idle, false), State::Off);
    assert_eq!(State::requested(true, idle, false), State::Idle);
    assert!(
        owner
            .activate(&mut lab.env, idle, false)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(lab.db.0.lock().unwrap().commits, 0);
    let stop = Demand {
        outstanding_stops: 1,
        ..idle
    };
    assert!(Demand { seeding: 1, ..idle }.active());
    let mut run = owner
        .activate(&mut lab.env, stop, false)
        .await
        .unwrap()
        .unwrap();
    let who = Owner::Router;
    assert_eq!(run.diagnostics(who).state, State::Bootstrapping);
    assert!(matches!(
        run.addresses(2),
        Err(crate::address::Error::Settings)
    ));
    assert!(matches!(
        run.udp(crate::Family::V4, 9).await,
        Err(Error::Settings)
    ));
    assert!(matches!(
        run.seed(&lab.env, &[]).await,
        Err(Error::Bootstrap(bootstrap::Error::NoSources))
    ));
    let blocked = run.diagnostics(who);
    assert_eq!(blocked.state, State::Blocked(Reason::NeedsSources));
    assert_eq!(blocked.bootstrap.failed, 1);
    assert!(!format!("{blocked:?}").contains("192.0.2."));
    assert!(run.begin_stop(&lab.env));
    assert_eq!(run.diagnostics(who).state, State::Stopping);
    assert!(run.next_maintenance().is_none());
    lab.net.change(None);
    assert_eq!(run.diagnostics(who).state, State::RouteDown);
}

#[test]
fn settings_validate_before_acquiring_any_resources() {
    use crate::driver::Settings;
    let base = Settings::default();
    assert_eq!(base.socket_ceiling(), 196);
    assert!(base.relay.is_none());
    assert!(base.validate().is_ok());
    for bad in [
        Settings {
            memory_mib: 63,
            ..base
        },
        Settings {
            addresses: 65,
            ..base
        },
        Settings {
            udp_links: 4001,
            ..base
        },
        Settings {
            ipv4: false,
            ..base
        },
        Settings {
            limits: Limits {
                inbound_kib: Some(0),
                ..base.limits
            },
            ..base
        },
        Settings {
            limits: Limits {
                outbound_kib: Some(10_000_001),
                ..base.limits
            },
            ..base
        },
        Settings {
            relay: Some(crate::relay::Options {
                share_percent: 91,
                ..Default::default()
            }),
            ..base
        },
    ] {
        assert!(bad.validate().is_err());
    }
}
