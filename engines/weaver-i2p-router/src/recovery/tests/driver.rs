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
        Budget::configured(64).unwrap(),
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
        // 1251 bytes is an IPv4 IP MTU of 1279, below the SSU2 minimum.
        (1251, Some((addr, AddressSource::Configured))),
    ] {
        lab.net.change(Some((
            key,
            FamilyCaps {
                udp_payload_max: Some(payload),
                inbound,
                ..Default::default()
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
            ..Default::default()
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

/// Seed from both signed fixtures `age_ms` after the archive's time and
/// return what the operator's status reads.
async fn reseed_at(age_ms: u64) -> crate::driver::Diagnostics {
    let mut lab = Lab::new();
    lab.sim
        .advance(Duration::from_millis(NOW - super::NOW * 1000 + age_ms));
    let mut router = driver(&lab, &[1, 2], lab.db.clone());
    let mut active = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    assert!(matches!(
        active.seed(&lab.env, &[signer()]).await.unwrap(),
        Seed::Imported { added: 2, .. }
    ));
    active.diagnostics(crate::tunnels::Owner::Router)
}

#[tokio::test]
async fn a_reseed_is_imported_and_counted_whether_its_records_are_fresh_or_days_old() {
    use crate::driver::SeedPass;
    // A reseed file is old by nature; two days is well within its window.
    for age_ms in [0, 2 * 86_400_000] {
        let status = reseed_at(age_ms).await;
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
    }
}

/// The wait a reseed pass leaves before the next one, seeded `age_ms`
/// after the archive's time, over `passes` passes.
async fn reseed_waits(age_ms: u64, passes: usize) -> Vec<Duration> {
    let mut lab = Lab::new();
    lab.sim
        .advance(Duration::from_millis(NOW - super::NOW * 1000 + age_ms));
    let mut router = driver(&lab, &[1, 2], lab.db.clone());
    let mut active = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    let mut waits = Vec::new();
    for _ in 0..passes {
        assert!(matches!(
            active.seed(&lab.env, &[signer()]).await.unwrap(),
            Seed::Imported { .. }
        ));
        let now = crate::Env::now(&lab.env);
        let Seed::Waiting(at) = active.seed(&lab.env, &[signer()]).await.unwrap() else {
            panic!("no wait after a pass");
        };
        waits.push(at - now);
        lab.sim.advance(at - now);
    }
    waits
}

#[tokio::test]
async fn a_reseed_that_adds_no_current_record_backs_off_until_one_does() {
    // Two-day-old records are kept but are not current: no pass waits less
    // than five minutes, and each waits twice as long as the one before,
    // up to thirty minutes.
    let waits = reseed_waits(2 * 86_400_000, 5).await;
    let expected = [300, 600, 1200, 1800, 1800];
    assert_eq!(waits, expected.map(Duration::from_secs));
    // A pass that adds current records waits the usual five minutes and
    // starts the back-off over; the same records again add nothing and
    // never ask sooner than that.
    let expected = [300, 300, 600, 1200, 1800, 1800];
    assert_eq!(reseed_waits(0, 6).await, expected.map(Duration::from_secs));
}

/// What a seed attempt does once the directory holds sixty dialable
/// floodfills published `age_ms` ago.
async fn seed_after_records_aged(age_ms: u64) -> (Seed, crate::driver::Diagnostics) {
    let mut lab = Lab::new();
    lab.sim
        .advance(Duration::from_millis(NOW - super::NOW * 1000));
    let mut router = driver(&lab, &[1, 2], lab.db.clone());
    let mut active = router
        .start(&mut lab.env, Limits::default(), false)
        .await
        .unwrap();
    for seed in 1..=60 {
        let record = crate::directory::tests::floodfill_at(seed, NOW - age_ms, NOW);
        assert!(active.directory().bootstrap(record).unwrap());
    }
    let seed = active.seed(&lab.env, &[signer()]).await.unwrap();
    (seed, active.diagnostics(crate::tunnels::Owner::Router))
}

#[tokio::test]
async fn a_directory_of_only_twenty_day_old_records_still_asks_a_source() {
    let (seed, status) = seed_after_records_aged(20 * 86_400_000).await;
    assert!(matches!(seed, Seed::Imported { added: 2, .. }), "{seed:?}");
    assert_eq!((status.known_routers, status.current_routers), (62, 2));
    // The same records an hour old are enough: no source is asked.
    let (seed, status) = seed_after_records_aged(3_600_000).await;
    assert!(matches!(seed, Seed::Ready), "{seed:?}");
    assert_eq!((status.known_routers, status.current_routers), (60, 60));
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
    // Neither signed fixture advertises a dialable directory router.
    assert!(!first.directory().has_direct_floodfill());
    assert!(matches!(
        first.seed(&lab.env, &[]).await.unwrap(),
        Seed::Waiting(_)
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
    assert_eq!(active.known(), 50);
    assert!(matches!(
        active.seed(&lab.env, &[]).await,
        Ok(Seed::Waiting(_))
    ));
    assert_eq!(
        active.diagnostics(crate::tunnels::Owner::Router).state,
        crate::driver::State::Blocked(crate::driver::Reason::BootstrapFailed)
    );

    use base64::Engine;
    use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};
    let iv = crate::tcp::record::I2P.encode([1; 16]);
    let key = crate::tcp::record::I2P.encode([2; 32]);
    let floodfill = |host: &[u8], offset, caps: &[u8]| {
        let ms = super::NOW * 1000 + offset;
        let mut buf = [0; crate::ROUTER_INFO_MAX];
        let wire = LocalRouterInfo {
            padding: &[3; 32],
            encryption_key: &[4; 32],
            addresses: &[LocalAddress {
                cost: 3,
                transport: b"NTCP2",
                options: &[
                    (b"host", host),
                    (b"i", iv.as_bytes()),
                    (b"port", b"14444"),
                    (b"s", key.as_bytes()),
                    (b"v", b"2"),
                ],
            }],
            published_ms: ms,
            options: &[
                (b"caps", caps),
                (b"netId", b"77"),
                (b"router.version", b"0.9.71"),
            ],
        }
        .sign(&[5; 32], &mut buf)
        .unwrap();
        crate::directory::Verified::parse(bytes::Bytes::copy_from_slice(wire), ms).unwrap()
    };
    active
        .directory()
        .direct(floodfill(b"2001:db8::1", 0, b"Xf"))
        .unwrap();
    assert!(matches!(
        active.seed(&lab.env, &[]).await,
        Ok(Seed::Waiting(_))
    ));
    active
        .directory()
        .direct(floodfill(b"192.0.2.5", 1, b"Xf"))
        .unwrap();
    assert!(matches!(active.seed(&lab.env, &[]).await, Ok(Seed::Ready)));
    active
        .directory()
        .direct(floodfill(b"192.0.2.5", 2, b"X"))
        .unwrap();
    assert!(matches!(
        active.seed(&lab.env, &[signer()]).await,
        Err(Error::Bootstrap(bootstrap::Error::Failed(_)))
    ));
}

#[tokio::test]
async fn configured_idle_stop_debt_blocked_and_revoked_states() {
    use crate::driver::{Configured, Demand, Reason, Settings, State};
    use crate::tunnels::Owner;
    let mut lab = Lab::new();
    let config = Settings {
        addresses: 1,
        udp_links: 8,
        workers: 1,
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
    assert_eq!(run.diagnostics(who).settings, config);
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
    let maximum = Settings {
        workers: crate::worker::MAX_THREADS,
        memory_mib: crate::budget::MAX_MEMORY_MIB,
        ..base
    };
    assert!(maximum.validate().is_ok());
    for bad in [
        Settings { workers: 0, ..base },
        Settings {
            workers: maximum.workers + 1,
            ..base
        },
        Settings {
            memory_mib: maximum.memory_mib + 1,
            ..base
        },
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
