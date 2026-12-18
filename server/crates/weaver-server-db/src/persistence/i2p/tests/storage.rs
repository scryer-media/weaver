// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Directory I/O on the same disposable fixtures as the storage contracts.
//! Timings exclude fixture setup and row generation. Startup measures warm
//! keyset reads, without signature verification or a real router.

use super::*;
use std::time::Instant;
use weaver_i2p_router::{CHECKPOINT_BATCH, HISTORY_PAGE, ROUTER_INFO_MAX, ROUTER_PAGE};

const ROUTERS: u32 = 5000;
const HISTORY: u32 = 2600;
const ROTATE: u32 = 64;
const ROUNDS: u32 = 16;
const IDLE: usize = 1000;
const HISTORY_BYTES: usize = 13;

fn record(n: u32) -> StoredRouter {
    // Deterministic opaque wires that do not collapse to a repeated byte
    // under database compression.
    let mut seed = u64::from(n) + 1;
    let mut bytes = vec![0; ROUTER_INFO_MAX];
    for chunk in bytes.chunks_exact_mut(8) {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        chunk.copy_from_slice(&seed.to_be_bytes());
    }
    StoredRouter {
        hash: hash(n),
        published_at: UnixSeconds(u64::from(n) + 1),
        format_version: 1,
        info: RouterInfoBytes::new(bytes.into()).unwrap(),
    }
}

fn usage(n: u32) -> StoredHistory {
    observed(n, 0)
}

fn observed(n: u32, successes: u32) -> StoredHistory {
    let mut bytes = vec![0; HISTORY_BYTES];
    bytes[..4].copy_from_slice(&successes.to_be_bytes());
    StoredHistory {
        hash: hash(n),
        last_used_at: UnixSeconds(u64::from(n) + 1),
        format_version: 1,
        history: HistoryBytes::new(bytes.into()).unwrap(),
    }
}

async fn scan<'a, T: 'a>(
    load: impl Fn(Option<RouterHash>) -> BoxFuture<'a, io::Result<Page<T>>>,
    fields: impl Fn(&T, u32) -> (RouterHash, usize),
    first: u32,
    count: u32,
) -> (usize, usize, Duration) {
    let mut after = None;
    let mut elapsed = Duration::ZERO;
    let mut pages = 0;
    let mut bytes = 0;
    let mut next = first;
    loop {
        let start = Instant::now();
        let page = load(after).await.unwrap();
        elapsed += start.elapsed();
        pages += 1;
        assert!(!page.rows.is_empty());
        for row in page.rows {
            let (key, len) = fields(&row, next);
            assert!(key == hash(next));
            after = Some(key);
            bytes += len;
            next += 1;
        }
        if !page.more {
            break;
        }
    }
    assert_eq!(next, first + count);
    (pages, bytes, elapsed)
}

async fn read_directory(s: &SqlRouterStore, engine: &str, phase: &str, first: u32) {
    let (router_pages, router_bytes, router_time) = scan(
        |after| s.load_routers(after, ROUTER_PAGE),
        |r, _| (r.hash, r.info.as_bytes().len()),
        first,
        ROUTERS,
    )
    .await;
    assert_eq!(router_bytes, ROUTERS as usize * ROUTER_INFO_MAX);
    // Reverse the order after churn so both sizes get the first read.
    let mut sizes = [64, HISTORY_PAGE];
    if first != 0 {
        sizes.reverse();
    }
    for size in sizes {
        let (history_pages, history_bytes, history_time) = scan(
            |after| s.load_history(after, size),
            |r, n| {
                assert_eq!(r, &usage(n));
                (r.hash, r.history.as_bytes().len())
            },
            first,
            HISTORY,
        )
        .await;
        assert_eq!(history_pages, (HISTORY as usize).div_ceil(size));
        assert_eq!(history_bytes, HISTORY as usize * HISTORY_BYTES);
        eprintln!(
            "directory_storage engine={engine} phase={phase} routers={ROUTERS} history={HISTORY} router_pages={router_pages} history_size={size} history_pages={history_pages} bytes={} history_us={} elapsed_us={}",
            router_bytes + history_bytes,
            history_time.as_micros(),
            (router_time + history_time).as_micros()
        );
    }
}

// Compare identical key ranges and update every counter in the same second.
// Only the batch size changes between the two SQL transactions.
async fn rewrite_history<const LIMIT: usize>(s: &SqlRouterStore, engine: &str, successes: u32) {
    let first = ROUNDS * ROTATE;
    let delta = Delta {
        history: (first..first + HISTORY)
            .map(|n| observed(n, successes))
            .collect(),
        ..Delta::default()
    };
    let start = Instant::now();
    s.save_delta::<LIMIT>(delta).await.unwrap();
    let elapsed = start.elapsed();
    let batch = LIMIT.min(history_batch(s));
    eprintln!(
        "directory_storage engine={engine} phase=history_checkpoint upserts={HISTORY} batch={batch} statements={} elapsed_us={}",
        (HISTORY as usize).div_ceil(batch),
        elapsed.as_micros()
    );
    scan(
        |after| s.load_history(after, HISTORY_PAGE),
        |r, n| {
            assert_eq!(r, &observed(n, successes));
            (r.hash, r.history.as_bytes().len())
        },
        first,
        HISTORY,
    )
    .await;
}

pub(super) async fn profile(s: &SqlRouterStore) {
    // Use the fixture's single SQLite connection or the visible row
    // versions of this PostgreSQL schema, independent of other tests.
    let (engine, watermark) = match &s.db {
        StoreDatastore::Sqlite { .. } => ("sqlite_memory", "SELECT total_changes() AS mark"),
        StoreDatastore::Postgres { .. } => (
            "postgres",
            "SELECT ((SELECT SUM(xmin::text::bigint) FROM i2p_router_info) +
                     (SELECT SUM(xmin::text::bigint) FROM i2p_router_history))::bigint AS mark",
        ),
    };
    let full = Delta {
        routers: (0..ROUTERS).map(record).collect(),
        history: (0..HISTORY).map(usage).collect(),
        ..Delta::default()
    };
    let start = Instant::now();
    s.save(full).await.unwrap();
    eprintln!(
        "directory_storage engine={engine} phase=checkpoint saves=1 upserts={} elapsed_us={}",
        ROUTERS + HISTORY,
        start.elapsed().as_micros()
    );
    read_directory(s, engine, "startup", 0).await;

    let mut elapsed = Duration::ZERO;
    for round in 0..ROUNDS {
        let old = round * ROTATE;
        let keys = old..old + ROTATE;
        let delta = Delta {
            routers: keys.clone().map(|n| record(n + ROUTERS)).collect(),
            history: keys.clone().map(|n| usage(n + HISTORY)).collect(),
            routers_removed: keys.clone().map(hash).collect(),
            history_removed: keys.map(hash).collect(),
        };
        let start = Instant::now();
        s.save(delta).await.unwrap();
        elapsed += start.elapsed();
    }
    let changed = ROUNDS * ROTATE * 2;
    eprintln!(
        "directory_storage engine={engine} phase=churn saves={ROUNDS} upserts={changed} deletes={changed} elapsed_us={}",
        elapsed.as_micros()
    );

    let before = number(&s.db, watermark, "mark").await;
    let start = Instant::now();
    for _ in 0..IDLE {
        s.save(Delta::default()).await.unwrap();
    }
    let elapsed = start.elapsed();
    assert_eq!(before, number(&s.db, watermark, "mark").await);
    eprintln!(
        "directory_storage engine={engine} phase=idle empty_saves={IDLE} watermark_unchanged=true elapsed_us={}",
        elapsed.as_micros()
    );
    read_directory(s, engine, "after_churn", ROUNDS * ROTATE).await;
    rewrite_history::<CHECKPOINT_BATCH>(s, engine, 1).await;
    rewrite_history::<HISTORY_CHECKPOINT_BATCH>(s, engine, 2).await;
    rewrite_history::<HISTORY_CHECKPOINT_BATCH>(s, engine, 3).await;
    rewrite_history::<CHECKPOINT_BATCH>(s, engine, 4).await;
}
