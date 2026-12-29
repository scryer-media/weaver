// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::super::{encryption::ENCRYPTED_BYTES_PREFIX, sqlite_writer::new_writer_gate};
use super::*;
use crate::persistence::WriteLabel;
use std::time::Duration;
use weaver_i2p_router::{Family, HISTORY_CHECKPOINT_BATCH, RouteKey, SourceId, relay};
use zeroize::Zeroizing;

/// The table 0203 takes a row out of.
const SETTINGS: &str = "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)";
const SQLITE: [&str; 9] = [
    SETTINGS,
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0167_i2p_router/sqlite.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0201_i2p_source_kinds/sqlite.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0203_i2p_starter_list/sqlite.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0208_i2p_browsing/sqlite.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0209_i2p_site_favorites/sqlite.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0210_i2p_site_scripts_off/sqlite.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0211_i2p_site_scripts/sqlite.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0212_i2p_site_icons/sqlite.sql"
    ),
];
const POSTGRES: [&str; 9] = [
    SETTINGS,
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0167_i2p_router/postgres.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0201_i2p_source_kinds/postgres.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0203_i2p_starter_list/postgres.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0208_i2p_browsing/postgres.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0209_i2p_site_favorites/postgres.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0210_i2p_site_scripts_off/postgres.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0211_i2p_site_scripts/postgres.sql"
    ),
    include_str!(
        "../../../../weaver-server-migrations/src/db/migrations/0212_i2p_site_icons/postgres.sql"
    ),
];

mod browsing;
mod names;
mod postgres;
mod storage;

/// Accepts `list` with `names`, each checked as an edit or a list is.
async fn accept(s: &SqlRouterStore, list: &Bootstrap, names: Vec<Name>) -> I2pResult<ListChange> {
    s.replace_own_list(list, checked(&names), None).await
}

fn checked(entries: &[Name]) -> Vec<CheckedName> {
    entries.iter().map(|e| e.clone().check().unwrap()).collect()
}

async fn set(s: &SqlRouterStore, entry: &Name) -> I2pResult<ListChange> {
    s.set_name(entry.clone().check().unwrap()).await
}

async fn store() -> SqlRouterStore {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    let db = StoreDatastore::Sqlite {
        pool,
        writer_gate: new_writer_gate(None),
    };
    for statement in SQLITE
        .iter()
        .flat_map(|step| step.split(';'))
        .filter(|sql| !sql.trim().is_empty())
    {
        Sql::execute(db.write_exec(), statement, &[]).await.unwrap();
    }
    Sql::execute(db.write_exec(), "PRAGMA synchronous = NORMAL", &[])
        .await
        .unwrap();
    SqlRouterStore::new(db, &EncryptionKey::generate()).unwrap()
}

fn identity() -> Identity {
    Identity {
        route: RouteKey([1; 32]),
        format_version: 1,
        keys: Zeroizing::new(vec![7; 4096]),
        listen_port: 23040,
        published: Some("[2001:db8::2]:23040".parse().unwrap()),
        created_at: UnixSeconds(12),
        last_shutdown_at: Some(UnixSeconds(15)),
    }
}

fn hash(n: u32) -> RouterHash {
    let mut bytes = [0; 32];
    bytes[..4].copy_from_slice(&n.to_be_bytes());
    RouterHash::new(bytes)
}

fn router(n: u32, date: u64) -> StoredRouter {
    StoredRouter {
        hash: hash(n),
        published_at: UnixSeconds(date),
        format_version: 1,
        info: RouterInfoBytes::new(vec![2; 128].into()).unwrap(),
    }
}

fn history(n: u32, date: u64) -> StoredHistory {
    StoredHistory {
        hash: hash(n),
        last_used_at: UnixSeconds(date),
        format_version: 1,
        history: HistoryBytes::new(vec![3; 16].into()).unwrap(),
    }
}

async fn number(db: &StoreDatastore, sql: &str, column: &str) -> i64 {
    Sql::fetch_optional(db.read_exec(), sql, &[])
        .await
        .unwrap()
        .unwrap()
        .i64(column)
        .unwrap()
}

#[tokio::test]
async fn identity_authenticates_metadata_and_resets_block_queued_writes() {
    let s = store().await;
    check_identity(&s).await;
    assert_eq!(
        number(&s.sql.db, "PRAGMA synchronous", "synchronous").await,
        1
    );
}

async fn check_identity(s: &SqlRouterStore) {
    assert!(s.load_identity().await.unwrap().is_none());
    assert!(matches!(
        SqlRouterStore::new(s.sql.db.clone(), &EncryptionKey::generate().ephemeral()),
        Err(StoreFault::EphemeralKey)
    ));
    let id = identity();
    s.commit_identity(&id).await.unwrap();
    assert!(s.load_identity().await.unwrap().as_ref() == Some(&id));
    let row = Sql::fetch_optional(
        s.sql.db.read_exec(),
        "SELECT sealed_keys FROM i2p_router WHERE router_id=1",
        &[],
    )
    .await
    .unwrap()
    .unwrap();
    let sealed = row.bytes("sealed_keys").unwrap();
    assert!(sealed.starts_with(ENCRYPTED_BYTES_PREFIX));
    assert!(
        !sealed
            .windows(id.keys.len())
            .any(|w| w == id.keys.as_slice())
    );
    let wrong = SqlRouterStore::new(s.sql.db.clone(), &EncryptionKey::generate()).unwrap();
    assert!(matches!(
        wrong.load_identity().await,
        Err(IdentityError::Unreadable)
    ));
    let mut oversized = id.clone();
    oversized.keys.push(1);
    let refused = s.commit_identity(&oversized).await.unwrap_err();
    assert_eq!(refused, StoreFault::Invalid);
    assert_eq!(refused.to_string(), "the I2P router state is invalid");
    assert!(s.load_identity().await.unwrap().as_ref() == Some(&id));
    Sql::execute(
        s.sql.db.write_exec(),
        "UPDATE i2p_router SET listen_port=24000 WHERE router_id=1",
        &[],
    )
    .await
    .unwrap();
    assert!(matches!(
        s.load_identity().await,
        Err(IdentityError::Unreadable)
    ));
    let queued = s.commit_identity(&id);
    let view = s.for_generation();
    let save = s.save(Delta {
        routers: vec![router(1, 1)],
        ..Delta::default()
    });
    s.reset_identity().await.unwrap();
    assert_eq!(queued.await.unwrap_err(), StoreFault::Reset);
    assert!(matches!(
        view.load_identity().await,
        Err(IdentityError::Store(StoreFault::Reset))
    ));
    save.await.unwrap();
    assert!(s.load_identity().await.unwrap().is_none());
    assert!(s.load_routers(None, 1).await.unwrap().rows.is_empty());
}

#[tokio::test]
async fn reset_fences_even_writes_created_after_the_replacement_started() {
    check_generations(&store().await).await;
}

async fn check_generations(s: &SqlRouterStore) {
    let retired = s.for_generation();
    let original = identity();
    retired.commit_identity(&original).await.unwrap();
    s.reset_identity().await.unwrap();
    assert!(retired.commit_identity(&original).await.is_err());
    let active = s.for_generation();
    assert!(active.load_identity().await.unwrap().is_none());
    let mut replacement = original.clone();
    replacement.keys[0] ^= 1;
    active.commit_identity(&replacement).await.unwrap();
    assert!(matches!(
        retired.load_identity().await,
        Err(IdentityError::Store(_))
    ));
    assert!(retired.commit_identity(&original).await.is_err());
    assert_eq!(s.load_identity().await.unwrap(), Some(replacement.clone()));

    let rows = Delta {
        routers: vec![router(1, 1)],
        history: vec![history(1, 1)],
        ..Delta::default()
    };
    let clear = Prune {
        routers_before: UnixSeconds(0),
        routers_kept: 0,
        history_before: UnixSeconds(0),
        history_kept: 0,
    };
    active.save(rows.clone()).await.unwrap();
    retired
        .save(Delta {
            routers_removed: vec![hash(1)],
            history_removed: vec![hash(1)],
            routers: vec![router(2, 2)],
            history: vec![history(2, 2)],
        })
        .await
        .unwrap();
    assert!(!retired.prune(clear).await.unwrap());
    assert_eq!(s.load_routers(None, 2).await.unwrap().rows, rows.routers);
    assert_eq!(s.load_history(None, 2).await.unwrap().rows, rows.history);

    // A live clear invalidates queued saves but keeps the router usable.
    let queued = active.save(rows.clone());
    assert!(!active.prune(clear).await.unwrap());
    queued.await.unwrap();
    assert!(s.load_routers(None, 1).await.unwrap().rows.is_empty());
    assert!(s.load_history(None, 1).await.unwrap().rows.is_empty());
    active.commit_identity(&replacement).await.unwrap();
    active.save(rows.clone()).await.unwrap();
    assert_eq!(s.load_routers(None, 2).await.unwrap().rows, rows.routers);
    // One record by key, and nothing for a router not held.
    assert_eq!(
        s.load_router(rows.routers[0].hash).await.unwrap().as_ref(),
        Some(&rows.routers[0])
    );
    assert_eq!(s.load_router(hash(200)).await.unwrap(), None);

    // An operator clear stops the router and retires its store.
    s.clear_routers().await.unwrap();
    active.save(rows).await.unwrap();
    assert!(s.load_routers(None, 1).await.unwrap().rows.is_empty());
    assert_eq!(
        s.load_history(None, 1).await.unwrap().rows,
        vec![history(1, 1)]
    );
}

#[tokio::test]
async fn failed_identity_commit_preserves_old_keys_and_restores_sync_policy() {
    let s = store().await;
    let mut id = identity();
    id.published = None;
    id.last_shutdown_at = None;
    s.commit_identity(&id).await.unwrap();
    Sql::execute(
        s.sql.db.write_exec(),
        "CREATE TRIGGER reject_identity BEFORE UPDATE ON i2p_router
        BEGIN SELECT RAISE(ABORT, 'synthetic failure'); END",
        &[],
    )
    .await
    .unwrap();
    let mut other = id.clone();
    other.keys[0] = 0;
    assert!(s.commit_identity(&other).await.is_err());
    assert!(s.load_identity().await.unwrap().as_ref() == Some(&id));
    assert_eq!(
        number(&s.sql.db, "PRAGMA synchronous", "synchronous").await,
        1
    );
}

#[tokio::test]
async fn directory_uses_keyset_pages_date_order_and_a_shared_prune_bound() {
    let s = store().await;
    let prune = check_pruning(&s).await;
    let changes = number(&s.sql.db, "SELECT total_changes() AS changes", "changes").await;
    assert!(!s.prune(prune).await.unwrap());
    s.save(Delta::default()).await.unwrap();
    assert_eq!(
        changes,
        number(&s.sql.db, "SELECT total_changes() AS changes", "changes").await
    );
}

async fn check_pruning(s: &SqlRouterStore) -> Prune {
    let mut info = (0..1002).rev().map(|n| router(n, 10)).collect::<Vec<_>>();
    info.push(router(1002, 1));
    s.save(Delta {
        routers: info,
        history: vec![history(1, 2), history(2, 20)],
        ..Delta::default()
    })
    .await
    .unwrap();
    s.save(Delta {
        routers: vec![router(0, 1)],
        ..Delta::default()
    })
    .await
    .unwrap();
    let first = s.load_routers(None, usize::MAX).await.unwrap();
    assert_eq!(first.rows.len(), 64);
    assert!(first.more);
    assert_eq!(first.rows[0], router(0, 10));
    let next = s.load_routers(Some(first.rows[63].hash), 1).await.unwrap();
    assert_eq!(next.rows, vec![router(64, 10)]);
    assert!(s.load_routers(None, 0).await.is_err());
    let prune = Prune {
        routers_before: UnixSeconds(2),
        routers_kept: 2,
        history_before: UnixSeconds(10),
        history_kept: 2,
    };
    assert!(s.prune(prune).await.unwrap());
    assert_eq!(
        s.load_routers(None, 4).await.unwrap().rows,
        vec![router(999, 10), router(1000, 10), router(1001, 10)]
    );
    assert_eq!(s.load_history(None, 2).await.unwrap().rows.len(), 2);
    assert!(!s.prune(prune).await.unwrap());
    assert_eq!(
        s.load_routers(None, 4).await.unwrap().rows,
        vec![router(1000, 10), router(1001, 10)]
    );
    assert_eq!(
        s.load_history(None, 2).await.unwrap().rows,
        vec![history(2, 20)]
    );
    prune
}

#[tokio::test]
#[ignore = "offline SQLite directory storage profile"]
async fn directory_storage_profile() {
    storage::profile(&store().await).await;
}

#[tokio::test]
async fn directory_checkpoint_order_and_cross_batch_rollback() {
    check_checkpoint(&store().await).await;
}

fn history_batch(s: &SqlRouterStore) -> usize {
    use crate::persistence::sql_runtime::max_rows_for_engine;
    HISTORY_CHECKPOINT_BATCH.min(max_rows_for_engine(s.sql.db.engine(), 4))
}

async fn check_checkpoint(s: &SqlRouterStore) {
    use weaver_i2p_router::{CHECKPOINT_BATCH, ROUTER_INFO_MAX};

    let original = Delta {
        routers: vec![router(1, 100)],
        history: vec![history(1, 100)],
        ..Delta::default()
    };
    s.save(original.clone()).await.unwrap();
    let mut newer = original.clone();
    newer.routers[0].info = RouterInfoBytes::new(vec![7; 128].into()).unwrap();
    newer.history[0].history = HistoryBytes::new(vec![8; 16].into()).unwrap();
    s.save(newer.clone()).await.unwrap();
    // A lower date must not overwrite a same-second update.
    let mut older = original;
    older.routers[0].published_at = UnixSeconds(99);
    older.history[0].last_used_at = UnixSeconds(99);
    s.save(older.clone()).await.unwrap();
    let last = 2 * CHECKPOINT_BATCH;
    let history_last = 2 * history_batch(s);
    let mut delta = Delta {
        routers: (0..=last)
            .map(|n| StoredRouter {
                info: RouterInfoBytes::new(vec![n as u8; ROUTER_INFO_MAX].into()).unwrap(),
                ..router(n as u32, 101)
            })
            .collect(),
        history: (0..=history_last)
            .map(|n| StoredHistory {
                history: HistoryBytes::new(vec![n as u8; HistoryBytes::LIMIT].into()).unwrap(),
                ..history(n as u32, 101)
            })
            .collect(),
        history_removed: vec![hash(1)],
        ..Delta::default()
    };
    // The third statement duplicates the first key. Both completed chunks
    // and the preceding removal must roll back together.
    delta.routers[last].hash = hash(0);
    assert!(s.save(delta.clone()).await.is_err());
    assert_eq!(s.load_routers(None, 2).await.unwrap().rows, newer.routers);
    assert_eq!(s.load_history(None, 2).await.unwrap().rows, newer.history);
    delta.routers[last].hash = hash(last as u32);
    delta.history[history_last].hash = hash(0);
    assert!(s.save(delta.clone()).await.is_err());
    assert_eq!(s.load_routers(None, 2).await.unwrap().rows, newer.routers);
    assert_eq!(s.load_history(None, 2).await.unwrap().rows, newer.history);
    delta.history[history_last].hash = hash(history_last as u32);
    // An explicitly rejected future-dated row is removed before replacement.
    older.routers_removed.push(hash(1));
    older.history_removed.push(hash(1));
    s.save(older.clone()).await.unwrap();
    assert_eq!(s.load_routers(None, 2).await.unwrap().rows, older.routers);
    assert_eq!(s.load_history(None, 2).await.unwrap().rows, older.history);

    s.save(delta.clone()).await.unwrap();
    // Read across the boundary into the final one-row statement.
    let after = Some(hash((last - 2) as u32));
    let routers = s.load_routers(after, 3).await.unwrap();
    let after = Some(hash((history_last - 2) as u32));
    let history = s.load_history(after, 3).await.unwrap();
    assert!(!routers.more && !history.more);
    assert_eq!(routers.rows, delta.routers[last - 1..]);
    assert_eq!(history.rows, delta.history[history_last - 1..]);
}

#[tokio::test]
async fn directory_caps_atomicity_bind_chunking_and_generation() {
    check_directory(&store().await).await;
}

async fn check_directory(s: &SqlRouterStore) {
    s.save(Delta {
        history: (0..2600).map(|n| history(n, 50)).collect(),
        ..Delta::default()
    })
    .await
    .unwrap();
    assert!(s.load_history(None, 0).await.is_err());
    let first = s.load_history(None, usize::MAX).await.unwrap();
    assert!(first.more);
    assert_eq!(
        first.rows,
        (0..256).map(|n| history(n, 50)).collect::<Vec<_>>()
    );
    let next = s.load_history(Some(first.rows[255].hash), 1).await.unwrap();
    assert_eq!(next.rows, vec![history(256, 50)]);
    assert!(
        s.save(Delta {
            history: vec![history(32_999, 51)],
            ..Delta::default()
        })
        .await
        .is_err()
    );
    assert_eq!(
        s.load_history(None, 1).await.unwrap().rows,
        vec![history(0, 50)]
    );
    s.save(Delta {
        history: vec![history(32_999, 51)],
        history_removed: vec![hash(0)],
        ..Delta::default()
    })
    .await
    .unwrap();
    assert_eq!(
        s.load_history(None, 1).await.unwrap().rows,
        vec![history(1, 50)]
    );
    let mut bad = history(3, 52);
    bad.format_version = 0;
    let full_directory = || (0..5000).map(|n| router(n, 1)).collect();
    assert!(
        s.save(Delta {
            history: vec![bad],
            // Fail after every router statement has executed.
            routers: full_directory(),
            ..Delta::default()
        })
        .await
        .is_err()
    );
    assert!(s.load_routers(None, 1).await.unwrap().rows.is_empty());
    // The newest history entry is in the last delete chunk on both engines.
    s.save(Delta {
        history_removed: (0..33_000).map(hash).collect(),
        routers: full_directory(),
        ..Delta::default()
    })
    .await
    .unwrap();
    assert!(s.load_history(None, 1).await.unwrap().rows.is_empty());
    let mut change = Delta {
        history: vec![history(1, 1)],
        routers: vec![router(5000, 2)],
        ..Delta::default()
    };
    // One save writes at most CHECKPOINT_ROUTERS routers, all or none.
    assert!(
        s.save(Delta {
            history: vec![history(1, 1)],
            routers: (0..=5000).map(|n| router(n, 3)).collect(),
            ..Delta::default()
        })
        .await
        .is_err()
    );
    assert!(s.load_history(None, 1).await.unwrap().rows.is_empty());
    assert_eq!(
        s.load_routers(None, 1).await.unwrap().rows,
        vec![router(0, 1)]
    );
    change.routers_removed.push(hash(0));
    s.save(change.clone()).await.unwrap();
    assert_eq!(
        s.load_routers(None, 1).await.unwrap().rows,
        vec![router(1, 1)]
    );
    assert_eq!(
        s.load_routers(Some(hash(4998)), 2).await.unwrap().rows,
        vec![router(4999, 1), router(5000, 2)]
    );
    let delayed = s.save(change.clone());
    s.clear_routers().await.unwrap();
    delayed.await.unwrap();
    assert!(s.load_routers(None, 1).await.unwrap().rows.is_empty());
    assert_eq!(s.load_history(None, 1).await.unwrap().rows.len(), 1);
    let delayed = s.save(change);
    s.clear_history().await.unwrap();
    delayed.await.unwrap();
    assert!(s.load_history(None, 1).await.unwrap().rows.is_empty());
    assert!(s.load_routers(None, 1).await.unwrap().rows.is_empty());
}

#[tokio::test]
async fn settings_validate_before_overwrite() {
    check_settings(&store().await).await;
}

#[tokio::test]
async fn automatic_memory_retains_a_dormant_limit_from_a_wider_host() {
    let store = store().await;
    let mut saved = Settings::default();
    saved.router.memory_mib = 4096;
    store.save_settings(&saved).await.unwrap();
    Sql::run_in_transaction(&store.sql.db, WriteLabel::Test, |tx| {
        Box::pin(async move { Settings::validate_restored(&mut tx.conn()).await })
    })
    .await
    .unwrap();

    let mut restored = store.settings().await.unwrap();
    let effective = restored.with_allowance(Default::default());
    assert_eq!(effective.router.memory_mib, 64);
    restored.listen_port = Some(12000);
    store.save_settings(&restored).await.unwrap();
    assert_eq!(store.settings().await.unwrap().router.memory_mib, 4096);
    restored.router.memory_mib = 4097;
    assert!(restored.validate().is_err());
    restored.automatic.memory = false;
    restored.router.memory_mib = weaver_i2p_router::budget::MAX_MEMORY_MIB + 1;
    assert!(restored.validate().is_err());
}

#[test]
fn manual_memory_only_reduces_automatic_router_limits() {
    use weaver_server_base::runtime::I2pAllowance;

    let profile = I2pAllowance {
        memory_mib: 256,
        profile_mib: 256,
        held_mib: None,
        workers: 4,
        links: 128,
        udp_links: 192,
        addresses: 16,
    };
    let mut saved = Settings::default();
    saved.automatic.memory = false;
    saved.router.memory_mib = 64;
    let low = saved.with_allowance(profile).router;
    assert_eq!((low.memory_mib, low.workers, low.addresses), (64, 1, 4));
    assert_eq!((low.limits.links, low.udp_links), (32, 64));

    saved.automatic.udp = false;
    saved.router.udp_links = 120;
    assert_eq!(saved.with_allowance(profile).router.udp_links, 120);

    // A manual budget above the profile's stands whole where the plan gave
    // the whole ask, and never raises the other limits.
    saved.router.memory_mib = 512;
    saved.automatic.udp = true;
    let high = saved.with_allowance(profile).router;
    assert_eq!(
        (high.memory_mib, high.workers, high.addresses),
        (512, 4, 16)
    );
    assert_eq!((high.limits.links, high.udp_links), (128, 192));

    // Where the plan held the router lower, it gets the ceiling in force,
    // automatic or manual.
    let shrunk = I2pAllowance {
        held_mib: Some(192),
        ..profile.with_memory(192)
    };
    let held = saved.with_allowance(shrunk).router;
    assert_eq!((held.memory_mib, held.workers), (192, 3));
    saved.automatic.memory = true;
    let held = saved.with_allowance(shrunk).router;
    assert_eq!((held.memory_mib, held.workers), (192, 3));
}

// A manual size outside the router's valid range is refused, whatever the
// profile would fit.
#[test]
fn a_manual_size_outside_the_routers_range_is_refused() {
    let max = weaver_i2p_router::budget::MAX_MEMORY_MIB;
    let mut saved = Settings::default();
    saved.automatic.memory = false;
    for mib in [64, max] {
        saved.router.memory_mib = mib;
        assert!(saved.validate().is_ok());
    }
    for mib in [0, 63, max + 1] {
        saved.router.memory_mib = mib;
        assert_eq!(saved.validate(), Err(I2pFault::Refused));
    }
}

async fn check_settings(s: &SqlRouterStore) {
    use weaver_server_base::runtime::hardware_profile::{I2pAllowance, I2pMemory};
    let mut settings = s.settings().await.unwrap();
    assert_eq!(settings.automatic, Automatic::default());
    assert_eq!(
        Settings::i2p_memory(&s.sql.db).await.unwrap(),
        I2pMemory::Automatic
    );
    let policy = I2pAllowance {
        memory_mib: 64,
        profile_mib: 64,
        held_mib: None,
        links: 32,
        udp_links: 64,
        addresses: 4,
        workers: 1,
    };
    let automatic = settings.with_allowance(policy).router;
    assert_eq!(
        (
            automatic.memory_mib,
            automatic.limits.links,
            automatic.udp_links,
            automatic.addresses,
            automatic.workers
        ),
        (64, 32, 64, 4, 1)
    );
    settings.automatic.memory = false;
    settings.automatic.tcp = false;
    assert!(settings.inherit_inbound && settings.inherit_outbound);
    assert!(settings.router.relay.is_none());
    settings.listen_port = Some(12000);
    settings.dns_profile_id = Some(17);
    settings.inherit_inbound = false;
    settings.router.limits.inbound_kib = Some(500);
    settings.router.memory_mib = weaver_i2p_router::budget::MAX_MEMORY_MIB;
    settings.router.addresses = 64;
    settings.router.udp_links = 4000;
    settings.router.limits.links = 2000;
    settings.router.ipv6 = true;
    settings.router.relay = Some(relay::Options {
        family: Family::V6,
        stop_after: Duration::from_millis(2017),
        ..Default::default()
    });
    settings.reachability = Reachability::Published;
    let public = Some((RouteKey([2; 32]), "[2606:4700::1]:12000".parse().unwrap()));
    settings.public_endpoint = public;
    s.save_settings(&settings).await.unwrap();
    let mut invalid_limit = settings;
    invalid_limit.router.memory_mib += 1;
    assert!(s.save_settings(&invalid_limit).await.is_err());
    settings.public_endpoint = Some((RouteKey([2; 32]), "[::1]:12000".parse().unwrap()));
    assert!(s.save_settings(&settings).await.is_err());
    settings.public_endpoint = public;
    settings.router.ipv6 = false;
    assert!(s.save_settings(&settings).await.is_err());
    let restored = s.settings().await.unwrap();
    assert_eq!(restored.reachability, Reachability::Published);
    assert_eq!(
        restored.router.relay.unwrap().stop_after,
        Duration::from_millis(2017)
    );
    assert_eq!(restored.router.limits.inbound_kib, Some(500));
    assert_eq!(restored.router.limits.outbound_kib, None);
    assert_eq!(
        restored.router.memory_mib,
        weaver_i2p_router::budget::MAX_MEMORY_MIB
    );
    assert_eq!(
        Settings::i2p_memory(&s.sql.db).await.unwrap(),
        I2pMemory::Manual(restored.router.memory_mib)
    );
    let mixed = restored.with_allowance(policy).router;
    assert_eq!(
        (mixed.memory_mib, mixed.limits.links),
        (settings.router.memory_mib, 2000)
    );
    assert_eq!(
        (mixed.udp_links, mixed.addresses, mixed.workers),
        (64, 4, 1)
    );
    assert_eq!(restored.router.addresses, 64);
    assert_eq!(restored.router.udp_links, 4000);
    assert_eq!(restored.router.limits.links, 2000);
    assert_eq!(restored.listen_port, Some(12000));
    assert_eq!(restored.public_endpoint, public);
    assert_eq!(restored.dns_profile_id, Some(17));
    assert!(!restored.inherit_inbound);
    s.save_settings(&Settings::default()).await.unwrap();
    assert!(s.settings().await.unwrap().router.relay.is_none());
    assert!(s.settings().await.unwrap().public_endpoint.is_none());
}

#[tokio::test]
async fn uploaded_file_survives_reopen_and_is_removed_with_its_source() {
    check_upload(&store().await).await;
}

async fn check_upload(s: &SqlRouterStore) {
    let file = vec![19; 512 * 1024];
    let digest = sources::sha256(&file);
    let accepted = Bootstrap {
        sources: vec![Source {
            id: SourceId(0),
            kind: SourceKind::Upload,
            location: digest.clone(),
            operator: None,
        }],
        signers: vec![Signer {
            name: "fixture".into(),
            modulus: [129; 512],
            added_at: UnixSeconds(1),
        }],
    };
    s.replace_own_list(&accepted, vec![], Some(file.clone()))
        .await
        .unwrap();
    assert!(matches!(
        s.replace_own_list(&accepted, vec![], Some(file.clone()))
            .await
            .unwrap(),
        ListChange::Unchanged
    ));
    let reopened = SqlRouterStore::new(s.sql.db.clone(), &s.key).unwrap();
    let sources = reopened.own_list().await.unwrap().sources;
    assert_eq!(sources[0].kind, SourceKind::Upload);
    assert_eq!(sources[0].location, digest);
    assert!(reopened.uploaded_su3(&"a".repeat(64)).await.is_err());
    for bad in [Vec::new(), vec![1; 512 * 1024 + 1], vec![2]] {
        assert!(
            reopened
                .replace_own_list(&accepted, vec![], Some(bad))
                .await
                .is_err()
        );
    }
    assert_eq!(reopened.uploaded_su3(&digest).await.unwrap(), file);
    // Keep the metadata and length intact. A digest-only comparison would
    // accept these bytes and suppress a repair on the next submission.
    let mut damaged = file.clone();
    damaged[1] ^= 1;
    Sql::execute(
        s.sql.db.write_exec(),
        "UPDATE i2p_bootstrap_file SET su3 = {} WHERE source_id = 0",
        &[Arg::Bytes(damaged)],
    )
    .await
    .unwrap();
    assert!(reopened.uploaded_su3(&digest).await.is_err());
    let mut retry = accepted.clone();
    retry.signers[0].added_at = UnixSeconds(55);
    assert!(matches!(
        reopened
            .replace_own_list(&retry, vec![], Some(file.clone()))
            .await
            .unwrap(),
        ListChange::Bootstrap
    ));
    assert_eq!(reopened.uploaded_su3(&digest).await.unwrap(), file);
    assert_eq!(
        reopened.own_list().await.unwrap().signers[0].added_at,
        UnixSeconds(1)
    );
    assert!(matches!(
        reopened
            .replace_own_list(&retry, vec![], Some(file))
            .await
            .unwrap(),
        ListChange::Unchanged
    ));
    accept(&reopened, &Bootstrap::default(), vec![])
        .await
        .unwrap();
    assert!(reopened.uploaded_su3(&digest).await.is_err());
    assert_eq!(
        number(
            &s.sql.db,
            "SELECT COUNT(*) AS n FROM i2p_bootstrap_file",
            "n"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn trusted_sources_are_bounded_ordered_and_updated_as_a_set() {
    check_sources(&store().await).await;
}

async fn check_sources(s: &SqlRouterStore) {
    assert!(s.own_list().await.unwrap().sources.is_empty());
    assert!(matches!(
        s.replace_own_list(&Bootstrap::default(), vec![], None)
            .await
            .unwrap(),
        ListChange::Unchanged
    ));
    let mut list = Bootstrap {
        sources: (0..32)
            .rev()
            .map(|n| Source {
                id: SourceId(n),
                kind: SourceKind::Https,
                location: format!("https://seed.invalid/source{n}"),
                operator: None,
            })
            .collect(),
        signers: vec![Signer {
            name: "test-signer".into(),
            modulus: [0x81; 512],
            added_at: UnixSeconds(1),
        }],
    };
    accept(s, &list, vec![]).await.unwrap();
    list.signers[0].added_at = UnixSeconds(2);
    assert!(matches!(
        s.replace_own_list(&list, vec![], None).await.unwrap(),
        ListChange::Unchanged
    ));
    assert_eq!(
        s.own_list().await.unwrap().signers[0].added_at,
        UnixSeconds(1)
    );
    list.sources.swap(0, 1);
    assert!(matches!(
        s.replace_own_list(&list, vec![], None).await.unwrap(),
        ListChange::Bootstrap
    ));
    list.sources.swap(0, 1);
    accept(s, &list, vec![]).await.unwrap();
    for bad in [
        "http://seed.invalid",
        "https://seed.invalid/?token",
        "https://user:secret@seed.invalid",
        "https://@seed.invalid",
        "https://seed.invalid/#token",
        "https://seed.invalid:99999",
    ] {
        list.sources[0].location = bad.into();
        let error = accept(s, &list, vec![]).await.err().unwrap();
        assert!(!error.to_string().contains("seed.invalid"));
    }
    list.sources[0].location = "https://seed.invalid/other".into();
    list.sources.push(list.sources[0].clone());
    assert!(accept(s, &list, vec![]).await.is_err());
    let valid = s.own_list().await.unwrap();
    assert_eq!(valid.sources[0].id, SourceId(31));
    assert_eq!(valid.sources[0].location, "https://seed.invalid/source31");
    assert!(valid.signers[0].trusted().is_ok());
    accept(s, &Bootstrap::default(), vec![]).await.unwrap();
    assert!(s.own_list().await.unwrap().signers.is_empty());
}

#[tokio::test]
async fn names_use_canonical_keys_and_allow_replacement_at_capacity() {
    check_names(&store().await).await;
}

async fn check_names(s: &SqlRouterStore) {
    use weaver_i2p_router::names::destination;

    let mut address = vec![7; 391];
    address[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    let mut entry = Name {
        name: "Test.i2p".into(),
        address: address.clone(),
    };
    set(s, &entry).await.unwrap();
    entry.name = "other.i2p".into();
    set(s, &entry).await.unwrap();
    let page = s.names(None, 1).await.unwrap();
    assert!(page.more);
    assert_eq!(page.rows[0].name, "other.i2p");
    let targets = s.name_targets(None, 1).await.unwrap();
    assert_eq!(targets.more, page.more);
    assert_eq!(targets.rows.len(), 1);
    assert_eq!(targets.rows[0].0.name, page.rows[0].name);
    assert_eq!(
        targets.rows[0].0.hash,
        destination(&page.rows[0].address).unwrap()
    );
    let next = s.name_targets(Some("OTHER.I2P"), 2).await.unwrap();
    assert!(!next.more);
    assert_eq!(next.rows.len(), 1);
    assert_eq!(next.rows[0].0.name, "test.i2p");
    assert_eq!(
        s.names(Some("OTHER.I2P"), 2).await.unwrap().rows[0].name,
        "test.i2p"
    );
    assert!(matches!(
        s.remove_name("Other.i2p", None).await.unwrap(),
        ListChange::Names(edits) if edits == [("other.i2p".into(), None)]
    ));
    assert!(matches!(
        s.remove_name("other.i2p", None).await.unwrap(),
        ListChange::Unchanged
    ));
    Sql::execute(
        s.sql.db.write_exec(),
        "WITH RECURSIVE names(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM names WHERE n<999)
         INSERT INTO i2p_name (name, destination, target, origin) SELECT n || '.i2p',{},{},0 FROM names",
        &name_storage::encode(&address, destination(&address).unwrap()),
    )
    .await
    .unwrap();
    assert_eq!(set(s, &entry).await.err(), Some(I2pFault::NamesFull));
    entry.name = "TEST.I2P".into();
    assert!(matches!(
        set(s, &entry).await.unwrap(),
        ListChange::Unchanged
    ));
    entry.address[0] = 33;
    assert!(matches!(
        set(s, &entry).await.unwrap(),
        ListChange::Names(edits) if edits.len() == 1 && edits[0].0 == "test.i2p"
    ));
    assert_eq!(
        s.names(Some("999.i2p"), 1).await.unwrap().rows[0].address,
        entry.address
    );
    let last = s.name_targets(Some("999.i2p"), 1).await.unwrap();
    assert_eq!(last.rows[0].0.hash, destination(&entry.address).unwrap());
    assert_ne!(last.rows[0].0.hash, next.rows[0].0.hash);
    entry.address.clear();
    assert_eq!(entry.check().err(), Some(NameRefusal::Destination));

    // A malformed target can have the correct length.
    Sql::execute(
        s.sql.db.write_exec(),
        "UPDATE i2p_name SET target = {} WHERE name = 'test.i2p'",
        &[Arg::Text("!".repeat(44))],
    )
    .await
    .unwrap();
    assert_eq!(
        s.names(Some("999.i2p"), 1).await.err(),
        Some(I2pFault::Refused)
    );
    assert_eq!(
        s.name_targets(Some("999.i2p"), 1).await.err(),
        Some(I2pFault::Refused)
    );

    // A removal that would keep more removed names than the table allows
    // is refused by that cause, and keeps the name.
    Sql::execute(
        s.sql.db.write_exec(),
        "UPDATE i2p_name SET origin = 3 WHERE name <> '1.i2p'",
        &[],
    )
    .await
    .unwrap();
    Sql::execute(
        s.sql.db.write_exec(),
        "INSERT INTO i2p_name (name, destination, target, origin)
         SELECT 'x.i2p', destination, target, 3 FROM i2p_name WHERE name = '1.i2p'",
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        s.remove_name("1.i2p", None).await.err(),
        Some(I2pFault::RemovedFull)
    );
    let kept = s.name_keys(None, 1).await.unwrap();
    assert_eq!(kept.rows, ["1.i2p"]);
}

#[tokio::test]
async fn schemas_match_and_pruning_uses_the_covering_indexes() {
    assert_eq!(
        SQLITE[1],
        POSTGRES[1]
            .replace("BYTEA", "BLOB")
            .replace(" COLLATE \"C\"", "")
    );
    let s = store().await;
    for (table, age) in [
        ("i2p_router_info", "published_at"),
        ("i2p_router_history", "last_used_at"),
    ] {
        let sql = format!(
            "EXPLAIN QUERY PLAN SELECT router_hash FROM {table} ORDER BY {age},router_hash LIMIT 1000"
        );
        let rows = Sql::fetch_all(s.sql.db.read_exec(), &sql, &[])
            .await
            .unwrap();
        assert!(
            rows.iter()
                .any(|r| r.text("detail").unwrap().contains(&format!("{table}_age")))
        );
        assert!(
            !rows
                .iter()
                .any(|r| r.text("detail").unwrap().contains("TEMP B-TREE"))
        );
    }
}

#[tokio::test]
async fn accepted_list_updates_names_and_trust_together_or_rolls_back() {
    check_accept_list(&store().await).await;
}

async fn check_accept_list(s: &SqlRouterStore) {
    let mut address = vec![7; 391];
    address[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    let row = |n: usize| Name {
        name: format!("node-{n:04}.i2p"),
        address: address.clone(),
    };
    let mut list = Bootstrap {
        sources: vec![Source {
            id: SourceId(3),
            kind: SourceKind::Https,
            location: "https://seed.invalid/source".into(),
            operator: None,
        }],
        signers: vec![Signer {
            name: "fixture".into(),
            modulus: [0x81; 512],
            added_at: UnixSeconds(4),
        }],
    };
    set(s, &row(0)).await.unwrap();
    accept(s, &list, (1..1000).map(row).collect())
        .await
        .unwrap();
    let mut changed = row(1);
    changed.address[0] = 42;
    let names = vec![row(0), changed];
    assert!(matches!(
        accept(s, &list, names.clone()).await.unwrap(),
        ListChange::ListedNames
    ));
    // The names only the last list gave are gone with it.
    assert_eq!(
        s.name_keys(None, 64).await.unwrap().rows,
        ["node-0000.i2p", "node-0001.i2p"]
    );
    assert!(matches!(
        accept(s, &list, names).await.unwrap(),
        ListChange::Unchanged
    ));
    list.sources[0].location = "https://other.invalid/".into();
    list.signers[0].name = "replacement".into();
    // With the operator's own name this is one more than fits.
    assert_eq!(
        accept(s, &list, (1..=1000).map(row).collect()).await.err(),
        Some(I2pFault::NamesFull)
    );
    let kept = s.names(None, 64).await.unwrap().rows;
    assert_eq!(kept.len(), 2);
    assert_eq!(kept[0].address, address);
    assert_eq!(kept[1].address[0], 42);
    let restored = s.own_list().await.unwrap();
    assert_eq!(restored.signers[0].name, "fixture");
    assert_eq!(restored.sources[0].location, "https://seed.invalid/source");
    assert_eq!(restored.sources[0].operator, None);
    // A source's declared operator is saved with it, and a new label is a
    // new list.
    let mut labelled = restored;
    labelled.sources[0].operator = Some("seed operator".into());
    assert!(matches!(
        s.replace_own_list(&labelled, Vec::new(), None)
            .await
            .unwrap(),
        ListChange::Bootstrap
    ));
    let restored = s.own_list().await.unwrap();
    assert_eq!(
        restored.sources[0].operator.as_deref(),
        Some("seed operator")
    );
    assert!(matches!(
        s.replace_own_list(&labelled, Vec::new(), None)
            .await
            .unwrap(),
        ListChange::Unchanged
    ));
    for bad in ["", " padded", "\u{7}", "x".repeat(65).as_str()] {
        labelled.sources[0].operator = Some(bad.into());
        assert!(labelled.validate().is_err(), "{bad:?}");
    }
}

#[tokio::test]
async fn the_starter_list_choices_and_the_signed_list_are_kept() {
    check_starter_list(&store().await).await;
}

async fn check_starter_list(s: &SqlRouterStore) {
    use std::num::NonZeroU32;
    let settings = s.list_settings().await.unwrap();
    assert_eq!(settings, ListSettings::default());
    assert!(!settings.auto_update && !settings.built_in_disabled);
    for (auto_update, built_in_disabled) in [(true, false), (false, true)] {
        let settings = ListSettings {
            auto_update,
            built_in_disabled,
        };
        s.save_list_settings(settings).await.unwrap();
        assert_eq!(s.list_settings().await.unwrap(), settings);
    }

    let release = |n| NonZeroU32::new(n).unwrap();
    let fetched = |n, byte| StoredSignedList {
        release: release(n),
        list: vec![byte; 3],
        bundle: vec![byte; 2],
    };
    assert!(s.signed_list(release(1)).await.unwrap().is_none());
    assert!(s.save_signed_list(fetched(5, 1)).await.unwrap());
    // Only a newer one takes its place.
    for same_or_older in [fetched(5, 2), fetched(4, 2)] {
        assert!(!s.save_signed_list(same_or_older).await.unwrap());
    }
    assert!(s.signed_list(release(5)).await.unwrap().is_none());
    let held = s.signed_list(release(4)).await.unwrap().unwrap();
    assert_eq!(held.release, release(5));
    assert_eq!((held.list, held.bundle), (vec![1; 3], vec![1; 2]));
    assert!(s.save_signed_list(fetched(u32::MAX, 3)).await.unwrap());
    for (list, bundle) in [
        (0, 1),
        (1, 0),
        (MAX_LIST_BYTES + 1, 1),
        (1, MAX_BUNDLE_BYTES + 1),
    ] {
        let bad = StoredSignedList {
            release: release(u32::MAX),
            list: vec![1; list],
            bundle: vec![1; bundle],
        };
        assert_eq!(s.save_signed_list(bad).await.err(), Some(I2pFault::Refused));
    }
}
