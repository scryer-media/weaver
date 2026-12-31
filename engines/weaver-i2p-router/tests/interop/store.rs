// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Exercise the production store from the isolated network-77 router.
//! Both router builds use the same wire types but have distinct port types.

use crate::{
    Bootstrap, BootstrapError, BoxFuture, Delta, Generation, HistoryBytes, Identity, IdentityError,
    Page, Prune, ReadFault, RouteKey, Routed, RouterHash, RouterInfoBytes, RouterStore, SourceId,
    StoreFault, StoredHistory, StoredRouter, UnixSeconds, bootstrap,
};
use aws_lc_rs::digest::{SHA256, digest};
use bytes::Bytes;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::io::AsyncReadExt;
use weaver_server_db::persistence::{
    encryption::EncryptionKey,
    i2p::{self, SourceKind, SqlRouterStore},
    sql_runtime::{SqlRuntime, StoreDatastore},
    sqlite_writer::new_writer_gate,
};
use weaver_tunnel::i2p::contract::linked_router::{self as linked, RouterStore as _};

// The router's tables as the migrations leave them, and the table 0203 takes
// a row out of.
const SCHEMA: [&str; 9] = [
    "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0167_i2p_router/sqlite.sql"
    ),
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0201_i2p_source_kinds/sqlite.sql"
    ),
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0203_i2p_starter_list/sqlite.sql"
    ),
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0208_i2p_browsing/sqlite.sql"
    ),
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0209_i2p_site_favorites/sqlite.sql"
    ),
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0210_i2p_site_scripts_off/sqlite.sql"
    ),
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0211_i2p_site_scripts/sqlite.sql"
    ),
    include_str!(
        "../../../../server/crates/weaver-server-migrations/src/db/migrations/0212_i2p_site_icons/sqlite.sql"
    ),
];

#[derive(Clone)]
pub(crate) struct Fixture {
    store: Arc<SqlRouterStore>,
    accepted: i2p::Bootstrap,
}

/// The lab's fixture root, as lab.py derives `STATE`: the repository that
/// holds this directory (lab.py's `HERE.parents[3]`), then
/// `target/i2p-interop`. Both take the tree this test was built from.
fn lab_state() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(4)
        .expect("tests/interop sits four levels below the repository")
        .join("target/i2p-interop")
}

async fn read_file(name: &str, limit: usize) -> Vec<u8> {
    let path = lab_state().join(name);
    let mut bytes = Vec::new();
    tokio::fs::File::open(&path)
        .await
        .unwrap_or_else(|error| panic!("lab fixture {}: {error}", path.display()))
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .unwrap();
    assert!((1..=limit).contains(&bytes.len()));
    bytes
}

impl Fixture {
    pub(crate) async fn open() -> Self {
        assert_eq!(crate::NETWORK, 77);
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let db = StoreDatastore::Sqlite {
            pool,
            writer_gate: new_writer_gate(None),
        };
        for sql in SCHEMA
            .iter()
            .flat_map(|step| step.split(';'))
            .filter(|sql| !sql.trim().is_empty())
        {
            SqlRuntime::execute(db.write_exec(), sql, &[])
                .await
                .unwrap();
        }
        let key = EncryptionKey::generate();
        let store = SqlRouterStore::new(db.clone(), &key).unwrap();
        let file = read_file("lab.su3", 512 * 1024).await;
        let modulus = read_file("lab.modulus", 512).await;
        let list = i2p::Bootstrap {
            sources: vec![i2p::Source {
                id: linked::SourceId(0),
                kind: SourceKind::Upload,
                location: hex::encode(digest(&SHA256, &file).as_ref()),
                operator: None,
            }],
            signers: vec![i2p::Signer {
                name: "fixture.lab".into(),
                modulus: modulus.as_slice().try_into().unwrap(),
                added_at: linked::UnixSeconds(1),
            }],
        };
        store
            .replace_own_list(&list, vec![], Some(file))
            .await
            .unwrap();
        // The driver only sees what can be loaded again after acceptance.
        let store = Arc::new(SqlRouterStore::new(db, &key).unwrap());
        let accepted = store.own_list().await.unwrap();
        assert_eq!(accepted.sources.len(), 1);
        assert_eq!(accepted.signers.len(), 1);
        Self { store, accepted }
    }

    pub(crate) fn signers(&self) -> Vec<bootstrap::Signer> {
        self.accepted
            .signers
            .iter()
            .map(|key| bootstrap::Signer::new(key.name.clone(), key.modulus).unwrap())
            .collect()
    }
}

impl Bootstrap for Fixture {
    fn sources(&self) -> Vec<SourceId> {
        self.accepted
            .sources
            .iter()
            .map(|s| SourceId(s.id.0))
            .collect()
    }

    fn fetch(
        &self,
        source: SourceId,
        limit: usize,
    ) -> BoxFuture<'_, Result<Routed<Bytes>, BootstrapError>> {
        Box::pin(async move {
            let upload = self
                .accepted
                .sources
                .iter()
                .find(|s| s.id.0 == source.0 && s.kind == SourceKind::Upload)
                .ok_or(BootstrapError::UnknownSource)?;
            let file = self
                .store
                .uploaded_su3(&upload.location)
                .await
                .map_err(|_| BootstrapError::Read(ReadFault::Store))?;
            if file.len() > limit {
                return Err(BootstrapError::TooLarge);
            }
            Ok(Routed {
                generation: Generation(1),
                value: file.into(),
            })
        })
    }
}

impl RouterStore for Fixture {
    fn load_identity(&self) -> BoxFuture<'_, Result<Option<Identity>, IdentityError>> {
        Box::pin(async move {
            let saved = self
                .store
                .load_identity()
                .await
                .map_err(|error| match error {
                    linked::IdentityError::Unreadable => IdentityError::Unreadable,
                    linked::IdentityError::Store(error) => IdentityError::Store(fault(error)),
                })?;
            Ok(saved.map(|row| Identity {
                route: RouteKey(row.route.0),
                format_version: row.format_version,
                keys: row.keys,
                listen_port: row.listen_port,
                published: row.published,
                created_at: UnixSeconds(row.created_at.0),
                last_shutdown_at: row.last_shutdown_at.map(|at| UnixSeconds(at.0)),
            }))
        })
    }

    fn commit_identity<'a>(&'a self, row: &'a Identity) -> BoxFuture<'a, Result<(), StoreFault>> {
        Box::pin(async move {
            self.store
                .commit_identity(&linked::Identity {
                    route: linked::RouteKey(row.route.0),
                    format_version: row.format_version,
                    keys: row.keys.clone(),
                    listen_port: row.listen_port,
                    published: row.published,
                    created_at: linked::UnixSeconds(row.created_at.0),
                    last_shutdown_at: row.last_shutdown_at.map(|at| linked::UnixSeconds(at.0)),
                })
                .await
                .map_err(fault)
        })
    }

    fn load_routers(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Page<StoredRouter>, StoreFault>> {
        Box::pin(async move {
            let page = self.store.load_routers(after, limit).await.map_err(fault)?;
            Ok(Page {
                more: page.more,
                rows: page
                    .rows
                    .into_iter()
                    .map(|row| StoredRouter {
                        hash: row.hash,
                        published_at: UnixSeconds(row.published_at.0),
                        format_version: row.format_version,
                        info: RouterInfoBytes::new(row.info.as_bytes().clone()).unwrap(),
                    })
                    .collect(),
            })
        })
    }

    fn load_router(
        &self,
        hash: RouterHash,
    ) -> BoxFuture<'_, Result<Option<StoredRouter>, StoreFault>> {
        Box::pin(async move {
            Ok(self
                .store
                .load_router(hash)
                .await
                .map_err(fault)?
                .map(|row| StoredRouter {
                    hash: row.hash,
                    published_at: UnixSeconds(row.published_at.0),
                    format_version: row.format_version,
                    info: RouterInfoBytes::new(row.info.as_bytes().clone()).unwrap(),
                }))
        })
    }

    fn load_history(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Page<StoredHistory>, StoreFault>> {
        Box::pin(async move {
            let page = self.store.load_history(after, limit).await.map_err(fault)?;
            Ok(Page {
                more: page.more,
                rows: page
                    .rows
                    .into_iter()
                    .map(|row| StoredHistory {
                        hash: row.hash,
                        last_used_at: UnixSeconds(row.last_used_at.0),
                        format_version: row.format_version,
                        history: HistoryBytes::new(row.history.as_bytes().clone()).unwrap(),
                    })
                    .collect(),
            })
        })
    }

    fn save(&self, delta: Delta) -> BoxFuture<'_, Result<(), StoreFault>> {
        let saved = self.store.save(linked::Delta {
            routers: delta
                .routers
                .into_iter()
                .map(|row| linked::StoredRouter {
                    hash: row.hash,
                    published_at: linked::UnixSeconds(row.published_at.0),
                    format_version: row.format_version,
                    info: linked::RouterInfoBytes::new(row.info.as_bytes().clone()).unwrap(),
                })
                .collect(),
            routers_removed: delta.routers_removed,
            history: delta
                .history
                .into_iter()
                .map(|row| linked::StoredHistory {
                    hash: row.hash,
                    last_used_at: linked::UnixSeconds(row.last_used_at.0),
                    format_version: row.format_version,
                    history: linked::HistoryBytes::new(row.history.as_bytes().clone()).unwrap(),
                })
                .collect(),
            history_removed: delta.history_removed,
        });
        Box::pin(async move { saved.await.map_err(fault) })
    }

    fn prune(&self, prune: Prune) -> BoxFuture<'_, Result<bool, StoreFault>> {
        let pruned = self.store.prune(linked::Prune {
            routers_before: linked::UnixSeconds(prune.routers_before.0),
            routers_kept: prune.routers_kept,
            history_before: linked::UnixSeconds(prune.history_before.0),
            history_kept: prune.history_kept,
        });
        Box::pin(async move { pruned.await.map_err(fault) })
    }
}

/// The linked build's store fault as this build's: the same causes.
fn fault(fault: linked::StoreFault) -> StoreFault {
    match fault {
        linked::StoreFault::Reset => StoreFault::Reset,
        linked::StoreFault::EphemeralKey => StoreFault::EphemeralKey,
        linked::StoreFault::Invalid => StoreFault::Invalid,
        linked::StoreFault::Unavailable => StoreFault::Unavailable,
        linked::StoreFault::Seal => StoreFault::Seal,
    }
}
