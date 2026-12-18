// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

#[path = "fixtures.rs"]
mod fixtures;

use super::*;
use crate::{
    BoxFuture, FamilyCaps, Generation, RouteKey,
    sim::{SimNet, Simulation},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use fixtures::{FIRST, MODULUS, SECOND};
use std::{net::SocketAddr, time::UNIX_EPOCH};

pub(crate) const NOW: u64 = 1_745_582_702_000;

fn net() -> SimNet {
    Simulation::new(UNIX_EPOCH).router(
        SocketAddr::from(([192, 0, 2, 1], 1234)),
        RouteKey([3; 32]),
        FamilyCaps {
            udp_payload_max: None,
            inbound: None,
        },
    )
}

pub(crate) fn signer() -> Signer {
    Signer::new(
        "fixture".into(),
        STANDARD.decode(MODULUS).unwrap().try_into().unwrap(),
    )
    .unwrap()
}

pub(crate) struct Files(pub(crate) &'static [u32]);

impl Bootstrap for Files {
    fn sources(&self) -> Vec<SourceId> {
        self.0.iter().copied().map(SourceId).collect()
    }

    fn group(&self, source: SourceId) -> SourceId {
        if source == SourceId(6) {
            SourceId(1)
        } else {
            source
        }
    }

    fn fetch(
        &self,
        source: SourceId,
        limit: usize,
    ) -> BoxFuture<'_, Result<Routed<Bytes>, BootstrapError>> {
        assert_eq!(limit, 512 * 1024);
        Box::pin(async move {
            let file = match source.0 {
                1 | 3 | 5 => FIRST,
                2 | 6 => SECOND,
                4 => return std::future::pending().await,
                _ => return Err(BootstrapError::Certificate),
            };
            Ok(Routed {
                generation: Generation(if source.0 == 5 { 0 } else { 1 }),
                value: STANDARD.decode(file).unwrap().into(),
            })
        })
    }
}

#[tokio::test]
async fn signed_records_from_two_distinct_sources_and_one_failure() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let result = fetch(
        &net(),
        &Files(&[1, 0, 2]),
        &[signer()],
        &workers,
        &budget,
        NOW,
    )
    .await
    .unwrap();
    assert_eq!(result.generation, Generation(1));
    let batch = result.value;
    assert_eq!(batch.len(), 2);
    assert!(!batch.single_source);
    assert!(matches!(
        batch.failures.as_slice(),
        [(SourceId(0), Failure::Fetch(BootstrapError::Certificate))]
    ));
    batch.apply(|record| {
        assert_eq!(record.published_ms(), NOW);
        assert_ne!(budget.used(Class::Directory), 0);
    });
    assert_eq!(budget.used(Class::Directory), 0);
}

#[tokio::test]
async fn no_source_single_source_and_insufficient_diversity() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let net = net();
    let signers = [signer()];
    let run = async |port: &Files| fetch(&net, port, &signers, &workers, &budget, NOW).await;
    assert!(matches!(run(&Files(&[])).await, Err(Error::NoSources)));
    let one = run(&Files(&[1])).await.unwrap().value;
    assert!(one.single_source);
    assert_eq!(one.len(), 1);
    drop(one);
    let paths = run(&Files(&[1, 6])).await.unwrap().value;
    assert!(paths.single_source);
    assert_eq!(paths.len(), 2);
    drop(paths);
    assert!(matches!(
        run(&Files(&[1, 6, 0])).await,
        Err(Error::Failed(_))
    ));
    assert!(matches!(run(&Files(&[1, 3])).await, Err(Error::Failed(_))));
    assert!(matches!(run(&Files(&[5])).await, Err(Error::Route)));
    assert!(matches!(
        run(&Files(&[1, 1])).await,
        Err(Error::InvalidManifest)
    ));
}

#[tokio::test]
async fn reseed_survives_full_general_pools_and_waiting_workers() {
    let budget = Budget::configured(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let checkpoint = budget
        .checkpoint(crate::recovery::CHECKPOINT_BYTES)
        .unwrap();
    let scratch = crate::budget::WORKER_SCRATCH;
    let control = budget
        .charge(Class::Control, budget.general_limit(Class::Control))
        .unwrap();
    let worker = budget.worker_scratch(scratch).await.unwrap();
    let direct = crate::directory::lookup::DIRECT_BYTES;
    let lookups = budget.direct_lookup(direct).unwrap();
    let directory = budget
        .charge(Class::Directory, budget.general_limit(Class::Directory))
        .unwrap();
    // More waiting jobs than the shared worker admission limit.
    let mut waiting: Vec<_> = (0..20)
        .map(|_| Box::pin(workers.run_wait(Generation(1), 1, || ())))
        .collect();
    for job in &mut waiting {
        assert!(futures::poll!(job).is_pending());
    }
    for sources in [&[1][..], &[1, 2][..]] {
        let batch = fetch(&net(), &Files(sources), &[signer()], &workers, &budget, NOW)
            .await
            .unwrap()
            .value;
        assert_eq!(batch.len(), sources.len());
    }
    for class in [Class::Control, Class::Directory] {
        let usage = budget.snapshot().get(class);
        assert_eq!(usage.high_water, usage.limit);
        assert_eq!(usage.refusals, 0);
    }
    drop((waiting, control, worker, directory, lookups, checkpoint));
    assert!(
        budget
            .snapshot()
            .classes
            .iter()
            .all(|usage| usage.used == 0)
    );
}

#[tokio::test]
async fn route_cutover_cancels_pending_download_and_releases_budget() {
    let budget = Budget::configured(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let net = net();
    let signers = [signer()];
    let mut pending = std::pin::pin!(fetch(&net, &Files(&[4]), &signers, &workers, &budget, NOW));
    tokio::select! {
        biased;
        _ = &mut pending => panic!("download should remain pending"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(budget.used(Class::Control), MAX_RESEED_BYTES);
    net.change(None);
    assert!(matches!(pending.await, Err(Error::Route)));
    assert_eq!(budget.used(Class::Control), 0);
    assert_eq!(budget.used(Class::Directory), 0);
}

#[test]
fn unauthenticated_or_stale_envelopes_never_reach_zip() {
    let mut file = STANDARD.decode(FIRST).unwrap();
    let trusted = [signer()];
    assert!(matches!(
        archive::verify(&file, &trusted, NOW + 31 * 86_400_000),
        Err(Failure::Envelope(su3::Error::Expired))
    ));
    file[63] ^= 1;
    assert!(matches!(
        archive::verify(&file, &trusted, NOW),
        Err(Failure::Envelope(su3::Error::InvalidSignature))
    ));
}

#[test]
fn reject_overlong_encrypted_multidisk_and_unsupported_archives() {
    let file = STANDARD.decode(FIRST).unwrap();
    let zip = &file[63..file.len() - 512];
    assert_eq!(check_zip(zip).unwrap(), 1);
    let end = zip.len() - 22;
    let cd = end - 46 - 59;
    for (offset, bytes) in [
        (end + 4, 1u16),
        (end + 10, 401),
        (cd + 8, 1),
        (cd + 10, 12),
        (cd + 24, 3073),
        (cd + 30, u16::MAX),
        (cd + 34, 1),
    ] {
        let mut changed = zip.to_vec();
        changed[offset..offset + 2].copy_from_slice(&bytes.to_le_bytes());
        assert!(check_zip(&changed).is_err());
    }
    let mut changed = zip.to_vec();
    changed[90] ^= 1;
    assert!(check_zip(&changed).is_err());
    let mut zip64 = zip.to_vec();
    zip64[end - 20..end - 16].copy_from_slice(b"PK\x06\x07");
    assert!(check_zip(&zip64).is_err());
    let mut too_many = zip.to_vec();
    too_many[end + 8..end + 12].copy_from_slice(&[0x91, 1, 0x91, 1]);
    assert!(matches!(check_zip(&too_many), Err(Failure::Limit)));
    assert!(check_zip(&vec![0; MAX_RESEED_BYTES + 1]).is_err());
}
