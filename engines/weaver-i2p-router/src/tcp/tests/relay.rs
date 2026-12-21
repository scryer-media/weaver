// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::{
    bootstrap::tests::{Files, signer},
    directory::Verified,
    driver::{Configured, Demand, Settings, Shutdown},
    recovery::{Recovery, tests::Fake},
    relay::Options,
    tunnels::Owner,
};
use tokio::sync::watch;
mod provider;

#[derive(Clone, Default)]
struct Clock(Arc<std::sync::atomic::AtomicBool>);

impl Env for Clock {
    fn now(&self) -> Instant {
        let elapsed = if self.0.load(Ordering::Relaxed) {
            601
        } else {
            0
        };
        Lab.now() + Duration::from_secs(elapsed)
    }
    fn wall(&self) -> SystemTime {
        Lab.wall()
    }
    fn fill(&mut self, bytes: &mut [u8]) {
        Lab.fill(bytes);
    }
}

#[tokio::test]
#[ignore = "isolated relay network 77, run serially"]
async fn private_relay() {
    let run = exercise().await;
    provider::down().await.unwrap();
    run.unwrap();
}

async fn exercise() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut env = Clock::default();
    let expire = env.clone();
    let caps = Capabilities {
        generation: Generation(1),
        route: Some(ROUTE),
        ipv4: Some(FamilyCaps {
            udp_payload_max: Some(1360),
            inbound: Some((provider::LOCAL, AddressSource::Forwarded)),
            ..Default::default()
        }),
        ipv6: None,
    };
    let budget = Budget::configured(64)?;
    let store = Arc::new(Fake::default());
    let limits = Limits {
        links: 8,
        inbound_kib: Some(256),
        outbound_kib: Some(256),
    };
    let policy = Options::default();
    // Seed exactly the identity that the production router will reopen.
    let signed = {
        let workers = Arc::new(worker::Workers::new(budget.clone())?);
        let recovery = Recovery::new(
            store.clone(),
            budget.clone(),
            workers,
            crate::directory::DEFAULT_ROUTERS as usize,
        );
        let (_tx, rx) = watch::channel(caps.clone());
        let mut run = recovery
            .start(&mut env, rx, Some(provider::LOCAL), false)
            .await?;
        run.publishable(&env, policy.tier(limits)).await?
    };
    let (net, peers) = provider::start(&signed).await?;
    if *net.capabilities().borrow() != caps {
        return Err("unexpected lab route".into());
    }
    // A pending in-memory source keeps the sparse lab self-contained.
    let mut router = Configured::new(
        net,
        Arc::new(Files(&[4])),
        store,
        Settings {
            limits,
            relay: Some(policy),
            memory_mib: 64,
            ..Default::default()
        },
    )?;
    let mut active = router
        .activate(&mut env, Demand::default(), false)
        .await?
        .ok_or("relay not activated")?;
    active.private_relay_record();
    let ms = wall(&env)?;
    let verified =
        tokio::task::spawn_blocking(move || peers.map(|peer| Verified::parse(peer, ms))).await?;
    for peer in verified {
        active.directory().direct(peer?)?;
    }
    let (_handle, requests) = active.addresses(1)?;
    let (stop, stopping) = watch::channel(false);
    let (status, mut reports) = watch::channel(active.diagnostics(Owner::Router));
    let transfer = async {
        reports
            .wait_for(|s| {
                eprintln!(
                    "Relay links={} known={} state={:?}",
                    s.tcp_links, s.known_routers, s.state
                );
                s.tcp_links == 2
            })
            .await?;
        eprintln!("Both production NTCP2 links established");
        let build = provider::build();
        tokio::pin!(build);
        let mut last = (0, 0, 0);
        let mut session = loop {
            tokio::select! {
                result = &mut build => break result?,
                report = reports.changed() => {
                    report?;
                    let stats = reports.borrow_and_update().relay;
                    let counts = (stats.accepted, stats.refused, stats.sent);
                    if counts != last {
                        eprintln!("Relay setup {stats:?}");
                        last = counts;
                    }
                }
            }
        };
        reports.borrow_and_update();
        reports.changed().await?;
        let before = reports.borrow_and_update().relay;
        session.advance(2).await?;
        reports.borrow_and_update();
        reports.changed().await?;
        let after = reports.borrow_and_update().relay;
        eprintln!("Verified 32768 bytes each way. Before {before:?}, after {after:?}");
        if after.sent - before.sent < 65536
            || after.received - before.received < 65536
            || after.endpoint_bytes - before.endpoint_bytes < 65536
            || after.gateway_bytes - before.gateway_bytes < 65536
        {
            return Err("transfer bypassed relay".into());
        }
        // Advance the router's monotonic clock, keeping both reference
        // sessions alive. The normal drain bound is still ten minutes
        // away when the driver processes the stop signal.
        expire.0.store(true, Ordering::Relaxed);
        stop.send(true)?;
        Ok::<_, Box<dyn std::error::Error>>(session)
    };
    let _session = {
        let drive = active.drive(&mut env, requests, vec![signer()], stopping, &status);
        tokio::pin!(drive);
        tokio::select! {
            result = &mut drive => { result?; return Err("early driver exit".into()); }
            result = transfer => {
                let session = result?;
                drive.await?;
                session
            }
        }
    };
    let (attempts, blocked) = active.private_relay_queue_locks();
    eprintln!("NTCP2 queue lock attempts={attempts} contended={blocked}");
    let counters = active.relay()?.0.counters();
    eprintln!(
        "Accepted {} tunnels, expired {}",
        counters.accepted, counters.expired
    );
    if counters.expired != counters.accepted || counters.accepted < 4 {
        return Err("incomplete transit tunnel expiry".into());
    }
    if active.relay()?.0.active() != 0 || !matches!(active.shutdown(&env).await?, Shutdown::Stopped)
    {
        return Err("relay failed to stop".into());
    }
    Ok(())
}
