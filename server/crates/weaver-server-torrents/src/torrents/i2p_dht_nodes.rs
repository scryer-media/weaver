// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A route's I2P DHT node table, kept across restarts in `i2p_dht_node`:
//! one row a node, keyed by the route and the node's id. The node's
//! destination hash is sealed with the instance key, bound to the route,
//! the id and the port, so a row moved to another route or id does not
//! open. A save writes what changed in one transaction; a load reads a
//! route's rows once, newest first.

use crate::persistence::WriteLabel;
use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use weaver_torrent::{
    I2P_DHT_MAX_SAVED_NODES, I2pDhtLoaded, I2pDhtNodeStore, I2pDhtNodeStoreFault, I2pDhtNodesDelta,
    I2pDhtSavedId, I2pDhtSavedNode,
};

use crate::persistence::encryption::{EncryptionKey, decrypt_bytes, encrypt_bytes};
use crate::persistence::sql_runtime::{
    SqlArg as Arg, SqlResult, SqlRow, SqlRuntime as Sql, SqlTx, max_rows_for_tx,
};
use crate::persistence::{Database, StateError};
use crate::torrents::sessions::RouteKey;

/// What a sealed destination's plain text starts with: the format and its
/// version.
const TAG: &[u8; 4] = b"DHT\x01";

/// The length of a route's key as stored.
const ROUTE_KEY_LEN: usize = 16;

/// The length of a sealed destination: `enc:b1:`, a 12-byte nonce, the
/// tag, route key, id and port, the 32-byte hash, a 16-byte tag.
pub const SEALED_LEN: usize = 7 + 12 + TAG.len() + ROUTE_KEY_LEN + 20 + 2 + 32 + 16;

/// The routes a pass of [`forget_routes`] reads at a time.
const ROUTE_PAGE: i64 = 64;

/// A time as Unix seconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct UnixSeconds(pub u64);

impl UnixSeconds {
    pub fn now() -> Self {
        Self(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |since| since.as_secs()),
        )
    }

    fn arg(self) -> Result<Arg, I2pDhtNodeStoreFault> {
        i64::try_from(self.0)
            .map(Arg::I64)
            .map_err(|_| I2pDhtNodeStoreFault::Refused)
    }

    fn before(self, age: Duration) -> Self {
        Self(self.0.saturating_sub(age.as_secs()))
    }
}

/// A route's kept table.
pub struct SqlI2pDhtNodes {
    db: Database,
    key: Arc<EncryptionKey>,
    route: RouteKey,
}

impl std::fmt::Debug for SqlI2pDhtNodes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlI2pDhtNodes")
            .field("route", &self.route)
            .finish_non_exhaustive()
    }
}

/// Why a route's table is not kept: the store holds no key that outlives
/// the run, or the route's key is not one this table takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotKept {
    NoKey,
    EphemeralKey,
    RouteKey,
}

// A database error may carry SQL values: none of it is kept.
fn unavailable(_: StateError) -> I2pDhtNodeStoreFault {
    I2pDhtNodeStoreFault::Unavailable
}

impl SqlI2pDhtNodes {
    /// The kept table of `route` in `db`, sealed with its instance key.
    pub fn new(db: &Database, route: RouteKey) -> Result<Self, NotKept> {
        let key = db.encryption_key().ok_or(NotKept::NoKey)?;
        Self::with(db.clone(), key, route)
    }

    pub fn with(db: Database, key: &EncryptionKey, route: RouteKey) -> Result<Self, NotKept> {
        if key.is_ephemeral() {
            return Err(NotKept::EphemeralKey);
        }
        if route.as_str().len() != ROUTE_KEY_LEN {
            return Err(NotKept::RouteKey);
        }
        Ok(Self {
            db,
            key: Arc::new(key.clone()),
            route,
        })
    }

    // What a sealed destination is bound to.
    fn binding(&self, id: &[u8; 20], port: u16) -> Vec<u8> {
        let mut plain = Vec::with_capacity(TAG.len() + ROUTE_KEY_LEN + 20 + 2 + 32);
        plain.extend_from_slice(TAG);
        plain.extend_from_slice(self.route.as_str().as_bytes());
        plain.extend_from_slice(id);
        plain.extend_from_slice(&port.to_be_bytes());
        plain
    }

    fn seal(&self, node: &I2pDhtSavedNode) -> Result<Vec<u8>, I2pDhtNodeStoreFault> {
        let mut plain = self.binding(&node.id, node.port);
        plain.extend_from_slice(&node.destination);
        encrypt_bytes(&self.key, &plain).map_err(|_| I2pDhtNodeStoreFault::Refused)
    }

    // The node a row holds, or None when it does not open or is not one a
    // save writes.
    fn open(&self, row: &SqlRow, now: UnixSeconds) -> Option<I2pDhtSavedNode> {
        let id: [u8; 20] = row.bytes("node_id").ok()?.try_into().ok()?;
        let port = u16::try_from(row.i64("query_port").ok()?).ok()?;
        let answered = u64::try_from(row.i64("answered_at").ok()?).ok()?;
        let sealed = row.bytes("sealed_destination").ok()?;
        if sealed.len() != SEALED_LEN {
            return None;
        }
        let plain = decrypt_bytes(&self.key, &sealed).ok()?;
        let destination = plain.strip_prefix(self.binding(&id, port).as_slice())?;
        Some(I2pDhtSavedNode {
            id,
            destination: destination.try_into().ok()?,
            port,
            heard_ago: Duration::from_secs(now.0.saturating_sub(answered)),
        })
    }

    /// The route's kept nodes as of `now`, newest first, at most
    /// [`I2P_DHT_MAX_SAVED_NODES`]: one statement on the route's index.
    pub async fn load_at(&self, now: UnixSeconds) -> Result<I2pDhtLoaded, I2pDhtNodeStoreFault> {
        let limit =
            i64::try_from(I2P_DHT_MAX_SAVED_NODES).map_err(|_| I2pDhtNodeStoreFault::Refused)?;
        let args = vec![Arg::Text(self.route.as_str().to_owned()), Arg::I64(limit)];
        let rows = read(&self.db, LOAD, args).await.map_err(unavailable)?;
        let mut loaded = I2pDhtLoaded::default();
        for row in &rows {
            match self.open(row, now) {
                Some(node) => loaded.nodes.push(node),
                None => {
                    if let Some(id) = row
                        .bytes("node_id")
                        .ok()
                        .and_then(|id| <[u8; 20]>::try_from(id).ok())
                    {
                        loaded.unreadable.push(I2pDhtSavedId(id));
                    }
                }
            }
        }
        Ok(loaded)
    }

    /// Writes `delta` as of `now` in one transaction: the rows it drops,
    /// the nodes it enters, then the rows past the age it names and past
    /// [`I2P_DHT_MAX_SAVED_NODES`], the least recently heard first.
    pub async fn save_at(
        &self,
        delta: I2pDhtNodesDelta,
        now: UnixSeconds,
    ) -> Result<(), I2pDhtNodeStoreFault> {
        if delta.is_empty() && delta.prune_after.is_none() {
            return Ok(());
        }
        if delta.upsert.len() > I2P_DHT_MAX_SAVED_NODES {
            return Err(I2pDhtNodeStoreFault::Refused);
        }
        let mut seen = HashSet::with_capacity(delta.upsert.len());
        let mut rows = Vec::with_capacity(delta.upsert.len());
        for node in &delta.upsert {
            if !seen.insert(node.id) || !(1..u16::MAX).contains(&node.port) {
                return Err(I2pDhtNodeStoreFault::Refused);
            }
            let answered = now.before(node.heard_ago).arg()?;
            rows.push((node.id, self.seal(node)?, node.port, answered));
        }
        let before = delta
            .prune_after
            .map(|age| now.before(age).arg())
            .transpose()?;
        let work = Arc::new(Save {
            route: self.route.as_str().to_owned(),
            remove: delta.remove,
            rows,
            before,
        });
        let store = self.db.datastore();
        on_database(&self.db, Access::Write, async move {
            Sql::run_in_transaction(&store, WriteLabel::I2pDhtSaveNodes, move |tx| {
                let work = Arc::clone(&work);
                Box::pin(async move { work.write(tx).await })
            })
            .await
        })
        .await
        .map_err(unavailable)
    }
}

impl I2pDhtNodeStore for SqlI2pDhtNodes {
    fn load(&self) -> BoxFuture<'_, Result<I2pDhtLoaded, I2pDhtNodeStoreFault>> {
        Box::pin(self.load_at(UnixSeconds::now()))
    }

    fn save(&self, delta: I2pDhtNodesDelta) -> BoxFuture<'_, Result<(), I2pDhtNodeStoreFault>> {
        Box::pin(self.save_at(delta, UnixSeconds::now()))
    }
}

type BoxFuture<'a, T> = std::pin::Pin<Box<dyn Future<Output = T> + Send + 'a>>;

const LOAD: &str = "SELECT node_id, sealed_destination, query_port, answered_at
    FROM i2p_dht_node WHERE route_key = {} ORDER BY answered_at DESC LIMIT {}";

/// A save's statements, its values sealed beforehand.
struct Save {
    route: String,
    remove: Vec<I2pDhtSavedId>,
    /// Id, sealed destination, port, answered at.
    rows: Vec<([u8; 20], Vec<u8>, u16, Arg)>,
    before: Option<Arg>,
}

impl Save {
    async fn write(&self, tx: &mut SqlTx<'_>) -> SqlResult<()> {
        let route = Arg::Text(self.route.clone());
        // The route takes one bind of each statement.
        for batch in self
            .remove
            .chunks(max_rows_for_tx(tx, 1).saturating_sub(1).max(1))
        {
            let binds = std::iter::repeat_n("{}", batch.len())
                .collect::<Vec<_>>()
                .join(",");
            let mut args = Vec::with_capacity(batch.len() + 1);
            args.push(route.clone());
            args.extend(batch.iter().map(|id| Arg::Bytes(id.0.to_vec())));
            tx.execute(
                &format!(
                    "DELETE FROM i2p_dht_node WHERE route_key = {{}} AND node_id IN ({binds})"
                ),
                &args,
            )
            .await?;
        }
        for batch in self.rows.chunks(max_rows_for_tx(tx, 5)) {
            let values = std::iter::repeat_n("({}, {}, {}, {}, {})", batch.len())
                .collect::<Vec<_>>()
                .join(",");
            let mut args = Vec::with_capacity(batch.len() * 5);
            for (id, sealed, port, answered) in batch {
                args.extend([
                    route.clone(),
                    Arg::Bytes(id.to_vec()),
                    Arg::Bytes(sealed.clone()),
                    Arg::I64(i64::from(*port)),
                    answered.clone(),
                ]);
            }
            tx.execute(
                &format!(
                    "INSERT INTO i2p_dht_node
                    (route_key, node_id, sealed_destination, query_port, answered_at)
                    VALUES {values}
                    ON CONFLICT (route_key, node_id) DO UPDATE SET
                    sealed_destination = excluded.sealed_destination,
                    query_port = excluded.query_port, answered_at = excluded.answered_at"
                ),
                &args,
            )
            .await?;
        }
        if let Some(before) = &self.before {
            tx.execute(
                "DELETE FROM i2p_dht_node WHERE route_key = {} AND answered_at < {}",
                &[route.clone(), before.clone()],
            )
            .await?;
        }
        let held = tx
            .fetch_optional(
                "SELECT COUNT(*) AS held FROM i2p_dht_node WHERE route_key = {}",
                std::slice::from_ref(&route),
            )
            .await?
            .map(|row| row.i64("held"))
            .transpose()?
            .unwrap_or(0);
        let over = usize::try_from(held)
            .unwrap_or(0)
            .saturating_sub(I2P_DHT_MAX_SAVED_NODES);
        if over > 0 {
            tx.execute(
                "DELETE FROM i2p_dht_node WHERE route_key = {} AND node_id IN
                (SELECT node_id FROM i2p_dht_node WHERE route_key = {}
                 ORDER BY answered_at, node_id LIMIT {})",
                &[
                    route.clone(),
                    route,
                    Arg::I64(i64::try_from(over).unwrap_or(i64::MAX)),
                ],
            )
            .await?;
        }
        Ok(())
    }
}

/// Drops the kept tables of every route not in `existing`: a route's rows
/// leave with it. Reads the routes that keep rows a page at a time.
pub async fn forget_routes(db: &Database, existing: &BTreeSet<RouteKey>) -> Result<(), StateError> {
    let kept: HashSet<&str> = existing.iter().map(RouteKey::as_str).collect();
    let mut after = String::new();
    loop {
        let rows = read(
            db,
            "SELECT DISTINCT route_key FROM i2p_dht_node WHERE route_key > {}
            ORDER BY route_key LIMIT {}",
            vec![Arg::Text(after.clone()), Arg::I64(ROUTE_PAGE)],
        )
        .await?;
        let full = rows.len() == usize::try_from(ROUTE_PAGE).unwrap_or(usize::MAX);
        let mut gone = Vec::new();
        for row in &rows {
            let route = row.text("route_key")?;
            if !kept.contains(route.as_str()) {
                gone.push(route.clone());
            }
            after = route;
        }
        if !gone.is_empty() {
            forget_keys(db, gone).await?;
        }
        if !full {
            return Ok(());
        }
    }
}

/// Drops the kept table of `route`, as when it opens with I2P off. Writes
/// only when the route keeps rows, so an open without I2P takes no write.
pub async fn forget_route(db: &Database, route: &RouteKey) -> Result<(), StateError> {
    let rows = read(
        db,
        "SELECT 1 AS kept FROM i2p_dht_node WHERE route_key = {} LIMIT 1",
        vec![Arg::Text(route.as_str().to_owned())],
    )
    .await?;
    if rows.is_empty() {
        return Ok(());
    }
    forget_keys(db, vec![route.as_str().to_owned()]).await
}

// Drops every row of `routes`, in one transaction.
async fn forget_keys(db: &Database, routes: Vec<String>) -> Result<(), StateError> {
    let routes = Arc::new(routes);
    let store = db.datastore();
    on_database(db, Access::Write, async move {
        Sql::run_in_transaction(&store, WriteLabel::I2pDhtForgetRoutes, move |tx| {
            let routes = Arc::clone(&routes);
            Box::pin(async move {
                for batch in routes.chunks(max_rows_for_tx(tx, 1)) {
                    let binds = std::iter::repeat_n("{}", batch.len())
                        .collect::<Vec<_>>()
                        .join(",");
                    let args: Vec<Arg> = batch.iter().cloned().map(Arg::Text).collect();
                    tx.execute(
                        &format!("DELETE FROM i2p_dht_node WHERE route_key IN ({binds})"),
                        &args,
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await
    })
    .await
}

#[derive(Clone, Copy)]
enum Access {
    Read,
    Write,
}

// Runs `work` on the database runtime, a blocking thread waiting on it: a
// statement awaited where it is asked for waits on that runtime's workers
// for a connection only the database runtime drives.
async fn on_database<T, Fut>(db: &Database, access: Access, work: Fut) -> Result<T, StateError>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T, StateError>> + Send + 'static,
{
    let db = db.clone();
    tokio::task::spawn_blocking(move || match access {
        Access::Read => db.run_sql_blocking_read(work),
        Access::Write => db.run_sql_blocking(work),
    })
    .await
    .map_err(StateError::TaskEnded)?
}

async fn read(db: &Database, sql: &'static str, args: Vec<Arg>) -> SqlResult<Vec<SqlRow>> {
    let store = db.datastore();
    on_database(db, Access::Read, async move {
        Sql::fetch_all(store.read_exec(), sql, &args).await
    })
    .await
}

#[cfg(test)]
mod tests;
