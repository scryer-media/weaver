// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::persistence::WriteLabel;
use crate::persistence::sql_runtime::max_rows_for_tx;
use weaver_i2p_router::{
    CHECKPOINT_BATCH, CHECKPOINT_ROUTERS, HISTORY_CHECKPOINT_BATCH, HISTORY_PAGE, MAX_ROUTERS,
    ROUTER_PAGE,
};

const PRUNE_BATCH: usize = 1000;
// Sixteen hash-only binds fit inside one maximum-size RouterInfo's
// statement allowance, including parameter storage and query text.
const DELETE_BATCH: usize = 16 * CHECKPOINT_BATCH;

#[derive(Clone, Copy)]
pub(super) struct Table {
    name: &'static str,
    age: &'static str,
    blob: &'static str,
    // The most rows held, and the most one save writes.
    cap: usize,
    rows: usize,
    page_size: usize,
}

pub(super) const INFO: Table = Table {
    name: "i2p_router_info",
    age: "published_at",
    blob: "info",
    cap: MAX_ROUTERS,
    rows: CHECKPOINT_ROUTERS,
    page_size: ROUTER_PAGE,
};
pub(super) const HISTORY: Table = Table {
    name: "i2p_router_history",
    age: "last_used_at",
    blob: "history",
    cap: 2600,
    rows: 2600,
    page_size: HISTORY_PAGE,
};

impl Table {
    async fn page<T>(
        self,
        db: &StoreDatastore,
        after: Option<RouterHash>,
        limit: usize,
        decode: impl Fn(RouterHash, UnixSeconds, u32, Vec<u8>) -> Result<T, StoreFault>,
    ) -> Result<Page<T>, StoreFault> {
        let limit = bounded_page_size(limit, self.page_size)?;
        let mut args = Vec::with_capacity(2);
        let filter = if let Some(hash) = after {
            args.push(Arg::Bytes(hash.as_bytes().to_vec()));
            "WHERE router_hash > {}"
        } else {
            ""
        };
        args.push(Arg::I64((limit + 1) as i64));
        let query = format!(
            "SELECT router_hash, {}, format_version, {} FROM {} {filter} ORDER BY router_hash LIMIT {{}}",
            self.age, self.blob, self.name
        );
        let result = Sql::fetch_all(db.read_exec(), &query, &args)
            .await
            .map_err(unavailable)?;
        let more = result.len() > limit;
        let rows = result
            .into_iter()
            .take(limit)
            .map(|row| self.decode(&row, &decode))
            .collect::<Result<Vec<T>, StoreFault>>()?;
        Ok(Page { rows, more })
    }

    // One row by its primary key.
    async fn one<T>(
        self,
        db: &StoreDatastore,
        hash: RouterHash,
        decode: impl Fn(RouterHash, UnixSeconds, u32, Vec<u8>) -> Result<T, StoreFault>,
    ) -> Result<Option<T>, StoreFault> {
        let query = format!(
            "SELECT router_hash, {}, format_version, {} FROM {} WHERE router_hash = {{}}",
            self.age, self.blob, self.name
        );
        Sql::fetch_optional(
            db.read_exec(),
            &query,
            &[Arg::Bytes(hash.as_bytes().to_vec())],
        )
        .await
        .map_err(unavailable)?
        .map(|row| self.decode(&row, &decode))
        .transpose()
    }

    fn decode<T>(
        self,
        row: &SqlRow,
        decode: &impl Fn(RouterHash, UnixSeconds, u32, Vec<u8>) -> Result<T, StoreFault>,
    ) -> Result<T, StoreFault> {
        let hash = RouterHash::new(
            row.bytes("router_hash")
                .map_err(unavailable)?
                .try_into()
                .map_err(|_| invalid())?,
        );
        let time = UnixSeconds(
            row.i64(self.age)
                .map_err(unavailable)?
                .try_into()
                .map_err(|_| invalid())?,
        );
        let version = row
            .i64("format_version")
            .map_err(unavailable)?
            .try_into()
            .map_err(|_| invalid())?;
        decode(
            hash,
            time,
            version,
            row.bytes(self.blob).map_err(unavailable)?,
        )
    }

    async fn remove(self, tx: &mut SqlTx<'_>, hashes: &[RouterHash]) -> SqlResult<()> {
        for batch in hashes.chunks(DELETE_BATCH.min(max_rows_for_tx(tx, 1))) {
            let binds = std::iter::repeat_n("{}", batch.len())
                .collect::<Vec<_>>()
                .join(",");
            let args = batch
                .iter()
                .map(|h| Arg::Bytes(h.as_bytes().to_vec()))
                .collect::<Vec<_>>();
            tx.execute(
                &format!("DELETE FROM {} WHERE router_hash IN ({binds})", self.name),
                &args,
            )
            .await?;
        }
        Ok(())
    }

    async fn upsert<T: Sync>(
        self,
        tx: &mut SqlTx<'_>,
        rows: &[T],
        batch_size: usize,
        fields: impl Fn(&T) -> (RouterHash, UnixSeconds, u32, &[u8]) + Send,
    ) -> SqlResult<()> {
        if rows.len() > self.rows {
            return Err(refused().into());
        }
        if rows.is_empty() {
            return Ok(());
        }
        let Table {
            name, age, blob, ..
        } = self;
        let mut seen = std::collections::HashSet::with_capacity(rows.len());
        // Binding copies the wire bytes. Bound each statement independently
        // of the backend bind limit, but keep the whole checkpoint atomic.
        for batch in rows.chunks(batch_size.min(max_rows_for_tx(tx, 4))) {
            let mut args = Vec::with_capacity(batch.len() * 4);
            for item in batch {
                let (hash, date, version, bytes) = fields(item);
                if bytes.is_empty() || version == 0 || !seen.insert(hash) {
                    return Err(refused().into());
                }
                args.extend([
                    Arg::Bytes(hash.as_bytes().to_vec()),
                    Arg::I64(seconds(date).map_err(|_| refused())?),
                    Arg::I64(version.into()),
                    Arg::Bytes(bytes.to_vec()),
                ]);
            }
            let values = std::iter::repeat_n("({}, {}, {}, {})", batch.len())
                .collect::<Vec<_>>()
                .join(",");
            let query = format!(
                "INSERT INTO {name} (router_hash,{age},format_version,{blob}) VALUES {values}
                ON CONFLICT (router_hash) DO UPDATE SET {age}=excluded.{age},
                format_version=excluded.format_version,{blob}=excluded.{blob}
                WHERE excluded.{age} >= {name}.{age}"
            );
            tx.execute(&query, &args).await?;
        }
        // The owner evicts in memory and sends the exact tombstones.
        // Choosing a second victim here could acknowledge a row we just
        // dropped. Roll the whole delta back if its removals were incomplete.
        let held = tx
            .fetch_optional(&format!("SELECT COUNT(*) AS held FROM {name}"), &[])
            .await?
            .ok_or_else(refused)?
            .i64("held")?;
        if held > self.cap as i64 {
            return Err(refused().into());
        }
        Ok(())
    }

    // Expiry and overflow both select prefixes of the same covering index.
    // Only the larger prefix needs removing. No write is issued when empty.
    async fn expired_count(
        self,
        tx: &mut SqlTx<'_>,
        before: UnixSeconds,
        keep: usize,
    ) -> SqlResult<usize> {
        let Table { name, age, cap, .. } = self;
        let query = format!(
            "SELECT COUNT(*) AS held,
            (SELECT COUNT(*) FROM {name} WHERE {age} < {{}}) AS expired FROM {name}"
        );
        let counts = tx
            .fetch_optional(&query, &[Arg::I64(seconds(before).map_err(|_| refused())?)])
            .await?
            .ok_or_else(refused)?;
        let held = usize::try_from(counts.i64("held")?).map_err(|_| refused())?;
        let expired = usize::try_from(counts.i64("expired")?).map_err(|_| refused())?;
        Ok(held.saturating_sub(keep.min(cap)).max(expired))
    }

    async fn remove_oldest(self, tx: &mut SqlTx<'_>, batch: usize) -> SqlResult<()> {
        let Table { name, age, .. } = self;
        let delete = format!(
            "DELETE FROM {name} WHERE router_hash IN
            (SELECT router_hash FROM {name} ORDER BY {age},router_hash LIMIT {{}})"
        );
        tx.execute(&delete, &[Arg::I64(batch as i64)]).await?;
        Ok(())
    }

    async fn prune(
        self,
        tx: &mut SqlTx<'_>,
        before: UnixSeconds,
        keep: usize,
        remaining: &mut usize,
    ) -> SqlResult<bool> {
        let remove = self.expired_count(tx, before, keep).await?;
        let batch = remove.min(*remaining);
        if batch != 0 {
            self.remove_oldest(tx, batch).await?;
            *remaining -= batch;
        }
        Ok(remove > batch)
    }
}

impl SqlRouterStore {
    pub(super) async fn read_routers(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> Result<Page<StoredRouter>, StoreFault> {
        INFO.page(
            &self.db,
            after,
            limit,
            |hash, published_at, format_version, bytes| {
                Ok(StoredRouter {
                    hash,
                    published_at,
                    format_version,
                    info: RouterInfoBytes::new(bytes.into()).map_err(|_| invalid())?,
                })
            },
        )
        .await
    }
    pub(super) async fn read_router(
        &self,
        hash: RouterHash,
    ) -> Result<Option<StoredRouter>, StoreFault> {
        INFO.one(
            &self.db,
            hash,
            |hash, published_at, format_version, bytes| {
                Ok(StoredRouter {
                    hash,
                    published_at,
                    format_version,
                    info: RouterInfoBytes::new(bytes.into()).map_err(|_| invalid())?,
                })
            },
        )
        .await
    }

    pub(super) async fn read_history(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> Result<Page<StoredHistory>, StoreFault> {
        HISTORY
            .page(
                &self.db,
                after,
                limit,
                |hash, last_used_at, format_version, bytes| {
                    Ok(StoredHistory {
                        hash,
                        last_used_at,
                        format_version,
                        history: HistoryBytes::new(bytes.into()).map_err(|_| invalid())?,
                    })
                },
            )
            .await
    }

    pub(super) async fn save_delta<const HISTORY_BATCH: usize>(
        &self,
        delta: Delta,
    ) -> Result<(), StoreFault> {
        const { assert!(HISTORY_BATCH > 0 && HISTORY_BATCH <= HISTORY_CHECKPOINT_BATCH) }
        let delta = Arc::new(delta);
        Sql::run_in_transaction(&self.db, WriteLabel::I2pSaveDirectory, move |tx| {
            let delta = delta.clone();
            Box::pin(async move {
                INFO.remove(tx, &delta.routers_removed).await?;
                HISTORY.remove(tx, &delta.history_removed).await?;
                INFO.upsert(tx, &delta.routers, CHECKPOINT_BATCH, |row| {
                    (
                        row.hash,
                        row.published_at,
                        row.format_version,
                        row.info.as_bytes().as_ref(),
                    )
                })
                .await?;
                HISTORY
                    .upsert(tx, &delta.history, HISTORY_BATCH, |row| {
                        (
                            row.hash,
                            row.last_used_at,
                            row.format_version,
                            row.history.as_bytes().as_ref(),
                        )
                    })
                    .await?;
                Ok(())
            })
        })
        .await
        .map_err(unavailable)
    }

    pub(super) async fn prune_batch(&self, p: Prune) -> Result<bool, StoreFault> {
        Sql::run_in_transaction(&self.db, WriteLabel::I2pPruneDirectory, move |tx| {
            Box::pin(async move {
                let mut remaining = PRUNE_BATCH;
                let more = INFO
                    .prune(tx, p.routers_before, p.routers_kept, &mut remaining)
                    .await?;
                if more {
                    return Ok(true);
                }
                HISTORY
                    .prune(tx, p.history_before, p.history_kept, &mut remaining)
                    .await
            })
        })
        .await
        .map_err(unavailable)
    }

    pub(super) async fn clear(&self, table: Table) -> Result<(), StoreFault> {
        let _guard = self.writer.gate.lock().await;
        self.writer.generation.fetch_add(1, Ordering::AcqRel);
        while Sql::run_in_transaction(&self.db, WriteLabel::I2pClearDirectory, move |tx| {
            Box::pin(async move {
                let mut remaining = PRUNE_BATCH;
                table.prune(tx, UnixSeconds(0), 0, &mut remaining).await
            })
        })
        .await
        .map_err(unavailable)?
        {}
        Ok(())
    }
}
