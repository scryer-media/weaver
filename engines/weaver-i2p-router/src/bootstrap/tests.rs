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
            ..Default::default()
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

fn zip_options(method: zip::CompressionMethod) -> zip::write::SimpleFileOptions {
    zip::write::SimpleFileOptions::default()
        .compression_method(method)
        .last_modified_time(zip::DateTime::from_date_and_time(2025, 1, 1, 0, 0, 0).unwrap())
        .unix_permissions(0o600)
}

/// The wire of a signed record whose identity is set by `id`.
fn wire(id: u32, published_ms: u64) -> Bytes {
    use weaver_i2p_proto::record::LocalRouterInfo;
    let mut buf = [0; crate::ROUTER_INFO_MAX];
    let mut seed = [0; 32];
    seed[..4].copy_from_slice(&id.to_be_bytes());
    let wire = LocalRouterInfo {
        padding: &[20; 32],
        encryption_key: &[21; 32],
        addresses: &[],
        published_ms,
        options: &[(b"caps", b"Xf"), (b"netId", b"77")],
    }
    .sign(&seed, &mut buf)
    .unwrap();
    Bytes::copy_from_slice(wire)
}

/// A signed record whose identity is set by `id`.
fn signed(id: u32) -> Verified {
    Verified::parse(wire(id, NOW), NOW).unwrap()
}

fn signed_range(ids: std::ops::Range<u32>) -> Vec<Verified> {
    ids.map(signed).collect()
}

#[test]
fn a_pass_keeps_up_to_four_hundred_per_source_and_stops_at_one_hundred_from_two() {
    let (one, two, three) = (SourceId(1), SourceId(2), SourceId(3));
    // 150 and 30: every record is kept, and two sources gave them.
    let mut kept = Gather::new(2);
    assert_eq!(kept.add(one, signed_range(0..150)), 150);
    assert!(!kept.done());
    assert_eq!(kept.add(two, signed_range(1000..1030)), 30);
    assert_eq!(kept.records.len(), 180);
    assert_eq!(kept.productive.len(), 2);
    assert!(kept.done());

    // One source with 400 does not end the pass, and gives no more
    // through another of its URLs.
    let mut kept = Gather::new(2);
    assert_eq!(
        kept.add(one, signed_range(0..PER_FILE as u32 + 20)),
        PER_FILE
    );
    assert!(!kept.done());
    assert_eq!(kept.room(one), 0);
    assert_eq!(kept.add(one, signed_range(2000..2010)), 0);
    assert!(!kept.done() && !kept.enough_sources());
    // A second source that repeats only what is held is not productive.
    assert_eq!(kept.add(two, signed_range(0..10)), 0);
    assert!(!kept.done());
    assert_eq!(kept.add(three, signed_range(3000..3001)), 1);
    assert!(kept.done());
    assert_eq!(kept.records.len(), PER_FILE + 1);

    // Two sources but fewer than 100 records: keep going.
    let mut kept = Gather::new(2);
    kept.add(one, signed_range(0..60));
    kept.add(two, signed_range(1000..1030));
    assert!(kept.enough_sources() && !kept.done());
    kept.add(three, signed_range(3000..3010));
    assert!(kept.done());

    // All sources from one operator: 100 of its records are enough.
    let mut kept = Gather::new(1);
    kept.add(one, signed_range(0..99));
    assert!(!kept.done());
    kept.add(one, signed_range(99..100));
    assert!(kept.done());
}

#[test]
fn twenty_day_old_records_are_kept_but_a_pass_goes_on_to_the_next_source() {
    let (one, two, three) = (SourceId(1), SourceId(2), SourceId(3));
    let old = |ids: std::ops::Range<u32>| -> Vec<Verified> {
        ids.map(|id| Verified::parse(wire(id, NOW - 20 * 86_400_000), NOW).unwrap())
            .collect()
    };
    // 150 and 30 old records from two operators are kept, and the pass
    // asks the next source.
    let mut kept = Gather::new(2);
    assert_eq!(kept.add(one, old(0..150)), 150);
    assert_eq!(kept.add(two, old(1000..1030)), 30);
    assert!(kept.enough_sources() && !kept.done());
    assert_eq!(kept.add(three, signed_range(3000..3099)), 99);
    assert!(!kept.done());
    // A current copy of a kept old record counts once it replaces it.
    assert_eq!(kept.add(three, signed_range(0..1)), 0);
    assert_eq!((kept.records.len(), kept.current), (279, 100));
    assert!(kept.done());

    // Old records alone end a pass only past what one source may give,
    // so the kept records and the next source still fit the reservation.
    let mut kept = Gather::new(2);
    assert_eq!(kept.add(one, old(0..PER_FILE as u32)), PER_FILE);
    assert_eq!(kept.add(two, old(1000..1000 + PER_FILE as u32)), PER_FILE);
    assert!(kept.done() && kept.current == 0);
    let mut kept = Gather::new(2);
    kept.add(one, old(0..PER_FILE as u32));
    kept.add(two, old(1000..1001));
    assert!(kept.done());
    let mut kept = Gather::new(2);
    kept.add(one, old(0..PER_FILE as u32 - 1));
    kept.add(two, old(1000..1001));
    assert!(!kept.done());
}

// Rebuild the signed fixture from stable record bytes and ZIP32 metadata
// instead of embedding hundreds of kilobytes of archived records.
fn full_archive() -> (FullArchive, [Signer; 1], Vec<Verified>) {
    use crate::tcp::record::I2P;
    use std::io::{Cursor, Write};
    use zip::{CompressionMethod, ZipWriter};

    let options = zip_options(CompressionMethod::Stored);
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    let mut expected = Vec::with_capacity(PER_FILE);
    for id in 1..=PER_FILE as u32 {
        let record = signed(id);
        let hash = I2P.encode(record.hash().as_bytes());
        zip.start_file(format!("routerInfo-{hash}.dat"), options)
            .unwrap();
        zip.write_all(record.wire()).unwrap();
        expected.push(record);
    }
    let payload = zip.finish().unwrap().into_inner();
    assert_eq!(check_zip(&payload).unwrap(), PER_FILE);
    let mut file = STANDARD.decode(FIRST).unwrap();
    file.truncate(63);
    file[16..24].copy_from_slice(&(payload.len() as u64).to_be_bytes());
    file.extend_from_slice(&payload);
    // OpenSSL pkeyutl signed the raw SHA-512 digest using PKCS#1 v1.5
    // with a disposable test key. Only the public material is retained.
    let modulus = concat!(
        "n6fC5R/fXXaLw3IvthltGfkquVYtXBemivADJZjrZfWOx9vev8CDlq0GoFxd00Z9xRxjmYFoazzBmYNv",
        "Or65Pg3KI7Gc+ug9fCNdTCS+wn5w1qs6+zjjFsu9VCdlii0QsPT+FCjjAVCqdgkRA36Sksgt+sDOF9bR",
        "CuanOn7brREahS4QV2/wi2n7HWO+mLsblfcGo6Ws81nx/Yc2UaKyT0J8P524EgJpavKXKgWS73ISUFWK",
        "oNRYyssNv6Z+Irq0pan6IzNOrROroLZ49j0ueVkl0MOIogwcOUs/7UW1t+aXomsota5on3zT/XMzngly",
        "815Lxt0XV8DOzF0lqJhpiwNc0dSNai66dgJSZA/lYxdBwkLLUWmO8ZwnN6dISKA8ZEf+fsfUbKt5wD9I",
        "seu8b5A6n8RVkEIBHCMnXvu0xdq2h66hi9lUpmwMVxyjmhtbtA9a6UZDQk4k1m7g94LIOXLvmgMgW6n9",
        "P61CK6XHu+wX0pRj8fkXNn/tOJHNfi8fZBzNLq6mBHdbJnefwW8q9EXniXmgX0kdteMAxRr2wK6/qg0I",
        "jV0eppZpCc9WJCt08+Ah7ccoY5MqYH8XB+VK6PZUNszJ5+0ntWD1MKSYE5TYl1yXTS+UFZsx9klzuvAU",
        "49Ucc0lin7mPsK8JIaxX+X6gzD77cvvfaGTHYju2FiM=",
    );
    let signature = concat!(
        "kZ0QDViEO6X/CI3FgfOT4tehlKm/VVp0g62I9VhXLr2qZDbMm5fIVg9aYld1eWKadFJJrXaBXI3mg2Ci",
        "ZpA0qRwX+HcHwn4ozSyz86+RgGmPkctu+eIwdb3fpqkqoZrTysCD2TOFDIsN8F5aiP/0hRc6HPI4L075",
        "5THAtiWIQiYcULlZJ+waSPbCMb1s80qUg5/dOcvoMYWKgDw0RlrfKnCp5HLZjmCnCjNOuZ2WhporwfrM",
        "KdJiwkSOlEaJY4wgr6304sjVqtUmx2Zgubcy/1OcniOMOHfhJVcZwoDMy+vNYMfEPZfLBgKXc8vTVyr7",
        "TGmDDcqcrz5SkdHsdEi45ZdZSKsln5HV+zZ4kaePmDJKxQM7apWbMFzvZLPw71xLSJRFFBejrXasbaxK",
        "Gg+16GGd5BC1HvxbmMeExxru72abTtizPHTUam+gR8tp68jq23gO11PhJ7EE2hQpof0TbOrrKk+TvvYI",
        "0i2eGoxwcu0+YAGZRNj2oRhYt72HB4wasbwXg/loOcPZBSCWuBFAXW4nlivXbuSaTBqD55n8XHe1s2l+",
        "t2FK2QQbCIFhLjEcha8+2l41VcTjZ8QSRcCtGmQ7XEptWKuJxmEoQM61673/qJ79CyeP7nJ/cwHSPawX",
        "bx0deGEg8VMXlBBaw1jkjfnfPVruQT8KFoJCcKw1BEw=",
    );
    file.extend_from_slice(&STANDARD.decode(signature).unwrap());
    let signer = Signer::new(
        "fixture".into(),
        STANDARD.decode(modulus).unwrap().try_into().unwrap(),
    )
    .unwrap();
    (FullArchive(file.into()), [signer], expected)
}

struct FullArchive(Bytes);

impl Bootstrap for FullArchive {
    fn sources(&self) -> Vec<SourceId> {
        vec![SourceId(1)]
    }

    fn fetch(
        &self,
        source: SourceId,
        limit: usize,
    ) -> BoxFuture<'_, Result<Routed<Bytes>, BootstrapError>> {
        assert_eq!(source, SourceId(1));
        assert!(self.0.len() <= limit);
        Box::pin(async {
            Ok(Routed {
                generation: Generation(1),
                value: self.0.clone(),
            })
        })
    }
}

/// An archive member: the identity its name claims and its wire.
fn member(id: u32, published_ms: u64) -> (RouterHash, Bytes) {
    let wire = wire(id, published_ms);
    let hash = Verified::parse(wire.clone(), published_ms).unwrap().hash();
    (hash, wire)
}

fn verify_all(mut import: archive::Import) -> (Result<Vec<Verified>, Failure>, Skipped) {
    while import.pending() {
        import.advance();
    }
    import.finish()
}

#[test]
fn a_skipped_record_in_the_middle_of_an_archive_leaves_the_rest_imported_and_counted() {
    let day = 86_400_000;
    let old = NOW - 2 * day;
    let stale = NOW - (crate::directory::MAX_AGE_SECS * 1000 + 1);
    let misnamed = (member(9, NOW).0, wire(4, NOW));
    let members = vec![
        member(1, NOW),
        member(2, stale),
        // Older than a day is still a current reseed record.
        member(3, old),
        misnamed,
        member(5, NOW),
    ];
    let (rows, skipped) = verify_all(archive::Import::members(members.clone(), NOW));
    let kept: Vec<_> = rows.unwrap().iter().map(Verified::hash).collect();
    assert_eq!(kept, [members[0].0, members[2].0, members[4].0]);
    assert_eq!(
        skipped,
        Skipped {
            age: 1,
            name: 1,
            ..Skipped::default()
        }
    );
}

#[test]
fn a_source_of_only_out_of_date_records_is_stale_and_any_other_mix_is_empty() {
    let stale = NOW - (crate::directory::MAX_AGE_SECS * 1000 + 1);
    let members = vec![member(1, stale), member(2, stale)];
    let (rows, skipped) = verify_all(archive::Import::members(members, NOW));
    assert!(matches!(rows, Err(Failure::Stale)));
    assert_eq!(skipped.age, 2);
    assert_eq!(skipped.total(), 2);
    let mixed = vec![member(1, stale), (member(9, NOW).0, wire(2, NOW))];
    let (rows, skipped) = verify_all(archive::Import::members(mixed, NOW));
    assert!(matches!(rows, Err(Failure::Empty)));
    assert_eq!((skipped.age, skipped.name), (1, 1));
}

#[test]
fn batched_reseed_rejects_partial_results_and_preserves_archive_order_on_retry() {
    let (file, trusted, expected) = full_archive();
    let begin = || archive::verify(&file.0, &trusted, NOW).unwrap();
    let turns = expected.len().div_ceil(archive::VERIFY_BATCH);
    assert!(turns > 1);
    // The first turn also authenticates the envelope and checks the ZIP.
    // Neither that prefix nor the nearly complete retry may be published.
    for stop in [1, turns - 1] {
        let mut partial = begin();
        for _ in 1..stop {
            assert!(partial.pending());
            partial.advance();
        }
        assert!(partial.pending());
        assert!(partial.finish().0.is_err());
    }
    let mut complete = begin();
    for _ in 1..turns {
        assert!(complete.pending());
        complete.advance();
    }
    assert!(!complete.pending());
    let records = complete.finish().0.unwrap();
    assert_eq!(records.len(), expected.len());
    for (actual, original) in records.iter().zip(expected) {
        assert_eq!(actual.hash(), original.hash());
        assert_eq!(actual.wire(), original.wire());
    }
}

const SAMPLES: usize = 32;
const WARMUP: usize = 2;

fn percentiles(samples: &mut [u128]) -> (u128, u128) {
    assert_eq!(samples.len(), SAMPLES);
    samples.sort_unstable();
    let percentile = |p: usize| samples[(SAMPLES * p).div_ceil(100) - 1];
    (percentile(50), percentile(95))
}

#[test]
#[ignore = "offline optimized ZIP framing, decompression and CRC profile"]
fn full_reseed_zip_profile() {
    use crate::{ROUTER_INFO_MAX, tcp::record::I2P};
    use std::{
        io::{Cursor, Write},
        time::Instant,
    };
    use zip::{
        CompressionMethod::{Deflated, Stored},
        ZipWriter,
    };

    let (file, trusted, records) = full_archive();
    let original = envelope(&file.0, &trusted, NOW / 1000).unwrap();
    let expanded = records.iter().map(|r| r.wire().len()).sum::<usize>();
    let framing = file.0.len() - original.len();
    let stored_max = (MAX_RESEED_BYTES - file.0.len() + expanded) / PER_FILE;
    // Use the original signed wires for the paired comparison. For ZIP-only
    // size limits repeat each member's bytes to the indicated expanded size.
    let repack = |method, size: Option<usize>| {
        let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
        let options = zip_options(method);
        for record in &records {
            let hash = I2P.encode(record.hash().as_bytes());
            zip.start_file(format!("routerInfo-{hash}.dat"), options)
                .unwrap();
            let wire = record.wire();
            let mut remaining = size.unwrap_or(wire.len());
            while remaining > 0 {
                let n = remaining.min(wire.len());
                zip.write_all(&wire[..n]).unwrap();
                remaining -= n;
            }
        }
        zip.finish().unwrap().into_inner()
    };
    for (name, input, bytes) in [
        ("stored", original.to_vec(), expanded),
        ("deflated", repack(Deflated, None), expanded),
        (
            "stored_max",
            repack(Stored, Some(stored_max)),
            PER_FILE * stored_max,
        ),
        (
            "deflated_max",
            repack(Deflated, Some(ROUTER_INFO_MAX)),
            PER_FILE * ROUTER_INFO_MAX,
        ),
    ] {
        assert!(framing + input.len() <= MAX_RESEED_BYTES);
        let mut samples = Vec::with_capacity(SAMPLES);
        for iteration in 0..WARMUP + SAMPLES {
            let start = Instant::now();
            let count = check_zip(std::hint::black_box(&input)).unwrap();
            let elapsed = start.elapsed();
            assert_eq!(count, PER_FILE);
            if iteration >= WARMUP {
                samples.push(elapsed.as_nanos());
            }
        }
        let (p50, p95) = percentiles(&mut samples);
        eprintln!(
            "records={PER_FILE} samples={SAMPLES} case={name} zip_bytes={} expanded_bytes={bytes} metric=check_zip_ns p50={p50} p95={p95}",
            input.len()
        );
    }
}

#[tokio::test]
#[ignore = "offline optimized worker latency under maximum reseed pressure"]
async fn full_reseed_worker_profile() {
    use std::time::Instant;

    const PROBES: usize = 64;
    let (file, trusted, _) = full_archive();
    let net = net();
    let budget = Budget::configured(64).unwrap();
    let workers = Workers::with_threads(budget.clone(), 1).unwrap();
    let mut timings = std::collections::BTreeMap::<_, Vec<u128>>::new();
    let probe = async || {
        let start = Instant::now();
        let ran = workers
            .run_wait(Generation(1), 0, Instant::now)
            .await
            .unwrap()
            .value;
        (ran.duration_since(start), Instant::now())
    };
    for iteration in 0..WARMUP + SAMPLES {
        let (idle, _) = probe().await;
        let start = Instant::now();
        // Submit the reseed first. Keep one ordinary job outstanding at a
        // time, counting only replies observed before the fetch completes.
        let ((batch, end), samples) = tokio::join!(
            biased;
            async {
                let batch = fetch(&net, &file, file.sources(), &trusted, &workers, &budget, NOW).await.unwrap();
                (batch, Instant::now())
            },
            async {
                let mut samples = Vec::with_capacity(PROBES);
                for _ in 0..PROBES {
                    samples.push(probe().await);
                }
                samples
            },
        );
        assert_eq!(batch.value.len(), PER_FILE);
        assert!(batch.value.failures.is_empty());
        if iteration < WARMUP {
            continue;
        }
        let elapsed = end.duration_since(start);
        let longest = samples.iter().map(|(delay, _)| *delay).max().unwrap();
        let completed = samples.iter().filter(|(_, at)| *at < end).count();
        for (name, value) in [
            ("fetch_ns", elapsed.as_nanos()),
            ("idle_wait_ns", idle.as_nanos()),
            ("first_wait_ns", samples[0].0.as_nanos()),
            ("peak_wait_ns", longest.as_nanos()),
            ("probe_replies_before_fetch", completed as u128),
        ] {
            timings.entry(name).or_default().push(value);
        }
    }
    for (name, mut samples) in timings {
        let (p50, p95) = percentiles(&mut samples);
        eprintln!(
            "records={PER_FILE} samples={SAMPLES} probes={PROBES} metric={name} p50={p50} p95={p95}"
        );
    }
}

#[tokio::test]
async fn signed_records_from_two_distinct_sources_and_one_failure() {
    let budget = Budget::new(64).unwrap();
    let workers = Workers::new(budget.clone()).unwrap();
    let result = fetch(
        &net(),
        &Files(&[1, 0, 2]),
        Files(&[1, 0, 2]).sources(),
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
    assert_eq!(
        batch.report,
        Report {
            tried: 3,
            productive: 2,
            skipped: Skipped::default(),
        }
    );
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
    let run = async |port: &Files| {
        fetch(&net, port, port.sources(), &signers, &workers, &budget, NOW).await
    };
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
    let floors: Vec<_> = (0..4)
        .map(|_| budget.clone().with_address_directory().unwrap())
        .collect();
    // More waiting jobs than the shared worker admission limit.
    let mut waiting: Vec<_> = (0..20)
        .map(|_| Box::pin(workers.run_wait(Generation(1), 1, || ())))
        .collect();
    for job in &mut waiting {
        assert!(futures::poll!(job).is_pending());
    }
    for sources in [&[1][..], &[1, 2][..]] {
        let batch = fetch(
            &net(),
            &Files(sources),
            Files(sources).sources(),
            &[signer()],
            &workers,
            &budget,
            NOW,
        )
        .await
        .unwrap()
        .value;
        assert_eq!(batch.len(), sources.len());
    }
    for class in [Class::Control, Class::Directory] {
        let usage = budget.snapshot().get(class);
        assert_eq!(usage.refusals, 0);
        // The directory holds only the records kept, inside its reserve.
        if class == Class::Control {
            assert_eq!(usage.high_water, usage.limit);
        } else {
            assert!(usage.high_water <= usage.limit);
        }
    }
    drop((
        waiting, control, worker, directory, floors, lookups, checkpoint,
    ));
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
    let mut pending = std::pin::pin!(fetch(
        &net,
        &Files(&[4]),
        vec![SourceId(4)],
        &signers,
        &workers,
        &budget,
        NOW,
    ));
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

#[test]
fn the_end_record_is_found_from_the_end_when_data_and_comment_hold_its_signature() {
    use crate::{ROUTER_INFO_MAX, tcp::record::I2P};
    use std::io::{Cursor, Write};
    use weaver_i2p_proto::record::LocalRouterInfo;
    use zip::{CompressionMethod, ZipWriter};

    let mut padding = [20; 32];
    padding[8..12].copy_from_slice(b"PK\x05\x06");
    let mut buf = [0; ROUTER_INFO_MAX];
    let wire = LocalRouterInfo {
        padding: &padding,
        encryption_key: &[21; 32],
        addresses: &[],
        published_ms: NOW,
        options: &[(b"caps", b"Xf"), (b"netId", b"77")],
    }
    .sign(&[7; 32], &mut buf)
    .unwrap();
    let record = Verified::parse(Bytes::copy_from_slice(wire), NOW).unwrap();
    let hash = I2P.encode(record.hash().as_bytes());
    let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
    zip.start_file(
        format!("routerInfo-{hash}.dat"),
        zip_options(CompressionMethod::Stored),
    )
    .unwrap();
    zip.write_all(wire).unwrap();
    zip.set_raw_comment(b"seeds PK\x05\x06 here".to_vec().into())
        .unwrap();
    let payload = zip.finish().unwrap().into_inner();
    assert!(payload.windows(4).filter(|w| *w == b"PK\x05\x06").count() > 2);
    assert_eq!(check_zip(&payload).unwrap(), 1);
    // A comment that does not reach the end of the file is still refused.
    let mut trailing = payload.clone();
    trailing.push(0);
    assert!(check_zip(&trailing).is_err());
}

#[test]
fn each_pass_draws_its_own_order_of_every_source() {
    let accepted: Vec<_> = (0..18).map(SourceId).collect();
    let sim = Simulation::new(UNIX_EPOCH);
    let mut env = sim.env(41);
    let mut orders = HashSet::new();
    let mut first = HashSet::new();
    for _ in 0..64 {
        let order = shuffled(accepted.clone(), &mut env);
        let mut sorted = order.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, accepted);
        first.insert(order[0]);
        orders.insert(order);
    }
    // 64 draws of 18! orders: a repeat, or a first source that never
    // changes, would mean the order is not drawn.
    assert_eq!(orders.len(), 64);
    assert!(first.len() > 1);
    // Another router's draws give other orders.
    let mut other = sim.env(42);
    assert_ne!(
        shuffled(accepted.clone(), &mut other),
        shuffled(accepted.clone(), &mut sim.env(41))
    );
    // A failed source yields zeros; the draw still ends with every source.
    let mut failed = crate::sim::Failed(sim.env(43));
    let mut order = shuffled(accepted.clone(), &mut failed);
    order.sort_unstable();
    assert_eq!(order, accepted);
    assert!(shuffled(Vec::new(), &mut env).is_empty());
}

#[test]
fn a_draw_below_n_takes_each_value_equally_often() {
    // Draws fed in turn, so each result can be named.
    struct Words(Vec<u64>);
    impl Env for Words {
        fn now(&self) -> std::time::Instant {
            unreachable!()
        }
        fn wall(&self) -> std::time::SystemTime {
            unreachable!()
        }
        fn fill(&mut self, bytes: &mut [u8]) {
            bytes.copy_from_slice(&self.0.remove(0).to_le_bytes());
        }
    }
    // 2^64 mod 3 is 1: the one product with a low half of 0 is drawn again.
    assert_eq!(below(&mut Words(vec![0, u64::MAX]), 3), 2);
    assert_eq!(below(&mut Words(vec![1]), 3), 0);
    assert_eq!(below(&mut Words(vec![u64::MAX / 3 + 1]), 3), 1);
    assert_eq!(below(&mut Words(vec![u64::MAX]), 3), 2);
    assert_eq!(below(&mut Words(vec![12345]), 1), 0);
}
