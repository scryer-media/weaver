// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::persistence::encryption::{decrypt_bytes, encrypt_bytes};
use crate::persistence::sql_runtime::SqlConn;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use weaver_i2p_router::RouteKey;
use zeroize::Zeroizing;

const MAX_KEYS: usize = 4096;
const SELECT: &str = "SELECT route_key, format_version, sealed_keys, listen_port,
    published_address, created_at, last_shutdown_at FROM i2p_router WHERE router_id = 1";
const SAVE:&str="INSERT INTO i2p_router
    (router_id, route_key, format_version, sealed_keys, listen_port, published_address, created_at, last_shutdown_at)
    VALUES (1, {}, {}, {}, {}, {}, {}, {})
    ON CONFLICT (router_id) DO UPDATE SET route_key = excluded.route_key,
        format_version = excluded.format_version, sealed_keys = excluded.sealed_keys,
        listen_port = excluded.listen_port, published_address = excluded.published_address,
        created_at = excluded.created_at, last_shutdown_at = excluded.last_shutdown_at";

fn address(addr: SocketAddr) -> io::Result<Vec<u8>> {
    if addr.port() == 0 {
        return Err(invalid());
    }
    let mut raw = match addr {
        SocketAddr::V4(v) => v.ip().octets().to_vec(),
        SocketAddr::V6(v) if v.flowinfo() == 0 && v.scope_id() == 0 => v.ip().octets().to_vec(),
        _ => return Err(invalid()),
    };
    raw.extend_from_slice(&addr.port().to_be_bytes());
    Ok(raw)
}

fn decode(raw: &[u8]) -> Option<SocketAddr> {
    let (bytes, port_bytes) = raw.split_last_chunk::<2>()?;
    let port = u16::from_be_bytes(*port_bytes);
    match bytes.len() {
        4 => Some(SocketAddr::from((
            Ipv4Addr::from(<[u8; 4]>::try_from(bytes).ok()?),
            port,
        ))),
        16 => Some(SocketAddr::from((
            Ipv6Addr::from(<[u8; 16]>::try_from(bytes).ok()?),
            port,
        ))),
        _ => None,
    }
}

// Bind the visible routing metadata to the ciphertext. Changing a routing
// decision in a row must fail authentication before the router can use it.
fn metadata(id: &Identity, published: Option<&[u8]>) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(80);
    prefix.extend_from_slice(b"I2P\x01");
    prefix.extend_from_slice(&id.route.0);
    prefix.extend_from_slice(&id.format_version.to_be_bytes());
    prefix.extend_from_slice(&id.listen_port.to_be_bytes());
    prefix.extend_from_slice(&id.created_at.0.to_be_bytes());
    prefix.extend_from_slice(&id.last_shutdown_at.map_or(u64::MAX, |t| t.0).to_be_bytes());
    let address = published.unwrap_or_default();
    prefix.push(address.len() as u8);
    prefix.extend_from_slice(address);
    prefix
}

impl SqlRouterStore {
    /// Upgrade a matching legacy route at activation. The identity's route
    /// is authenticated, so it must be verified and re-sealed, never patched
    /// in SQL. Each step is idempotent if a restart separates the writes.
    pub async fn upgrade_route(
        &self,
        settings: &mut Settings,
        legacy: RouteKey,
        current: RouteKey,
    ) -> Result<(), IdentityError> {
        let _guard = self.writer.gate.lock().await;
        let old = Arg::Bytes(legacy.0.to_vec());
        if let Some(row) = Sql::fetch_optional(
            self.db.read_exec(),
            &format!("{SELECT} AND route_key = {{}}"),
            std::slice::from_ref(&old),
        )
        .await
        .map_err(storage)?
        {
            let mut identity = self.decode_identity(row).ok_or(IdentityError::Unreadable)?;
            identity.route = current;
            self.write_identity(&identity).await?;
        }
        if let Some((key, _)) = &mut settings.public_endpoint
            && *key == legacy
        {
            let changed = Sql::execute(
                self.db.write_exec(),
                "UPDATE i2p_router_settings SET public_route = {} WHERE id = 1 AND public_route = {}",
                &[Arg::Bytes(current.0.to_vec()), old],
            ).await.map_err(storage)?;
            if changed != 1 {
                return Err(invalid().into());
            }
            *key = current;
        }
        Ok(())
    }

    pub(super) async fn read_identity(&self) -> Result<Option<Identity>, IdentityError> {
        let Some(row) = Sql::fetch_optional(self.db.read_exec(), SELECT, &[])
            .await
            .map_err(storage)?
        else {
            return Ok(None);
        };
        self.decode_identity(row)
            .map(Some)
            .ok_or(IdentityError::Unreadable)
    }

    fn decode_identity(&self, row: SqlRow) -> Option<Identity> {
        let published = row.opt_bytes("published_address").ok()?;
        let mut id = Identity {
            route: RouteKey(row.bytes("route_key").ok()?.try_into().ok()?),
            format_version: row.i64("format_version").ok()?.try_into().ok()?,
            listen_port: row.i64("listen_port").ok()?.try_into().ok()?,
            published: match &published {
                Some(raw) => Some(decode(raw)?),
                None => None,
            },
            created_at: UnixSeconds(row.i64("created_at").ok()?.try_into().ok()?),
            last_shutdown_at: match row.opt_i64("last_shutdown_at").ok()? {
                Some(t) => Some(UnixSeconds(t.try_into().ok()?)),
                None => None,
            },
            keys: Zeroizing::new(Vec::new()),
        };
        if id.listen_port == 0
            || id.format_version == 0
            || id.published.is_some_and(|addr| addr.port() == 0)
        {
            return None;
        }
        let sealed = row.bytes("sealed_keys").ok()?;
        if sealed.len() > 4224 {
            return None;
        }
        let plain = Zeroizing::new(decrypt_bytes(&self.key, &sealed).ok()?);
        let header = metadata(&id, published.as_deref());
        let keys = plain.strip_prefix(header.as_slice())?;
        if !(1..=MAX_KEYS).contains(&keys.len()) {
            return None;
        }
        id.keys.extend_from_slice(keys);
        Some(id)
    }

    pub(super) async fn write_identity(&self, id: &Identity) -> io::Result<()> {
        if !(1..=MAX_KEYS).contains(&id.keys.len()) || id.listen_port == 0 || id.format_version == 0
        {
            return Err(invalid());
        }
        let published = id.published.map(address).transpose()?;
        let mut plain = Zeroizing::new(metadata(id, published.as_deref()));
        plain.extend_from_slice(&id.keys);
        let sealed = encrypt_bytes(&self.key, &plain)
            .map_err(|_| io::Error::other("could not protect I2P identity"))?;
        let args = vec![
            Arg::Bytes(id.route.0.to_vec()),
            Arg::I64(id.format_version.into()),
            Arg::Bytes(sealed),
            Arg::I64(id.listen_port.into()),
            Arg::OptBytes(published),
            Arg::I64(seconds(id.created_at)?),
            Arg::OptI64(id.last_shutdown_at.map(seconds).transpose()?),
        ];
        self.durable_identity_write(SAVE, args).await
    }

    pub(super) async fn durable_identity_write(
        &self,
        sql: &'static str,
        args: Vec<Arg>,
    ) -> io::Result<()> {
        if matches!(self.db, StoreDatastore::Sqlite { .. }) {
            // SQLite permits changing synchronous only outside a transaction.
            // Keep the gate and the same connection for this one-statement
            // transaction. Cancellation can only leave a stronger sync mode.
            return Sql::run_serialized_sqlite_connection(
                &self.db,
                "i2p_commit_identity",
                move |mut conn| async move {
                    let mut db = SqlConn::Sqlite(&mut conn);
                    let sync = db
                        .fetch_all("PRAGMA synchronous", &[])
                        .await?
                        .first()
                        .ok_or_else(invalid)?
                        .i64("synchronous")?;
                    if sync >= 2 {
                        db.execute(sql, &args).await?;
                        return Ok(());
                    }
                    db.execute("PRAGMA synchronous = FULL", &[]).await?;
                    let result = db.execute(sql, &args).await;
                    // A failure to restore the pool's policy must not turn a
                    // committed identity into a reported failure.
                    let restore = if sync == 0 {
                        "PRAGMA synchronous = OFF"
                    } else {
                        "PRAGMA synchronous = NORMAL"
                    };
                    let _ = db.execute(restore, &[]).await;
                    result.map(|_| ())
                },
            )
            .await
            .map_err(storage);
        }
        let args = Arc::new(args);
        Sql::run_in_transaction(&self.db, "i2p_commit_identity", move |tx| {
            let args = args.clone();
            Box::pin(async move {
                tx.execute("SET LOCAL synchronous_commit = on", &[]).await?;
                tx.execute(sql, args.as_slice()).await?;
                Ok(())
            })
        })
        .await
        .map_err(storage)
    }
}
