// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The public address is the operator's I2P destination. Router startup
//! needs only its validated hash, also used to recognize unchanged edits.

use super::*;
use crate::persistence::sql_runtime::SqlConn;
use base64::Engine;
use weaver_i2p_router::names::BASE64 as I2P;
use weaver_i2p_router::{DestHash, names};

pub const HOOK_ID: &str = "i2p_name_targets_v167";
pub const VERSION: i64 = 167;
pub const PAGE: usize = 64;
pub const LIMIT: usize = names::MAX_NAMES;

pub(super) fn encode(address: &[u8], hash: DestHash) -> [Arg; 2] {
    [
        Arg::Text(I2P.encode(address)),
        Arg::Text(I2P.encode(hash.as_bytes())),
    ]
}

fn target(name: String, text: &str) -> io::Result<NameTarget> {
    if names::normalize(&name).map_err(|_| invalid())? != name || text.len() != 44 {
        return Err(invalid());
    }
    let mut hash = [0; 32];
    if I2P.decode_slice(text, &mut hash).map_err(|_| invalid())? != hash.len() {
        return Err(invalid());
    }
    Ok(NameTarget {
        name,
        hash: DestHash::new(hash),
    })
}

pub(super) fn read_target(row: &SqlRow) -> io::Result<NameTarget> {
    target(
        row.text("name").map_err(storage)?,
        &row.text("target").map_err(storage)?,
    )
}

pub(super) fn decode(entry: NameTarget, destination: &str) -> io::Result<Name> {
    if !matches!(destination.len(), 516 | 524) {
        return Err(invalid());
    }
    let address = I2P.decode(destination).map_err(|_| invalid())?;
    if names::destination(&address).map_err(|_| invalid())? != entry.hash {
        return Err(invalid());
    }
    Ok(Name {
        name: entry.name,
        address,
    })
}

/// Only validated entries may pass from migration or backup into the table.
pub struct Record {
    name: String,
    destination: String,
    hash: DestHash,
}

impl Record {
    pub fn legacy(name: String, address: &[u8]) -> io::Result<Self> {
        if names::normalize(&name).map_err(|_| invalid())? != name {
            return Err(invalid());
        }
        let hash = names::destination(address).map_err(|_| invalid())?;
        Ok(Self {
            name,
            destination: I2P.encode(address),
            hash,
        })
    }

    pub fn current(name: String, destination: String, hash: &str) -> io::Result<Self> {
        let entry = target(name, hash)?;
        let hash = entry.hash;
        let name = decode(entry, &destination)?.name;
        Ok(Self {
            name,
            destination,
            hash,
        })
    }
}

/// Migration and restore both hold the owning transaction. Each page
/// binds at most 192 arguments, below both engines' bind limits.
pub async fn insert_page(conn: &mut SqlConn<'_>, page: Vec<Record>) -> SqlResult<()> {
    if page.is_empty() || page.len() > PAGE {
        return Err(invalid().into());
    }
    let values = std::iter::repeat_n("({}, {}, {})", page.len())
        .collect::<Vec<_>>()
        .join(",");
    let mut args = Vec::with_capacity(page.len() * 3);
    for row in page {
        args.extend([
            Arg::Text(row.name),
            Arg::Text(row.destination),
            Arg::Text(I2P.encode(row.hash.as_bytes())),
        ]);
    }
    conn.execute(
        &format!("INSERT INTO i2p_name (name, destination, target) VALUES {values}"),
        &args,
    )
    .await?;
    Ok(())
}

/// Migration 167. The legacy table holds at most 1,000 entries. Convert
/// only one bounded keyset page of old wire-format addresses at a time.
pub async fn migrate(conn: &mut SqlConn<'_>) -> SqlResult<()> {
    let mut after = String::new();
    let mut count = 0;
    loop {
        let rows = conn
            .fetch_all(
                "SELECT name, address FROM i2p_name_legacy WHERE name > {} ORDER BY name LIMIT {}",
                &[Arg::Text(after), Arg::I64(PAGE as i64)],
            )
            .await?;
        let Some(last) = rows.last() else {
            break;
        };
        count += rows.len();
        if count > LIMIT {
            return Err(invalid().into());
        }
        after = last.text("name")?;
        let page = tokio::task::spawn_blocking(move || {
            rows.into_iter()
                .map(|row| Ok(Record::legacy(row.text("name")?, &row.bytes("address")?)?))
                .collect::<SqlResult<Vec<_>>>()
        })
        .await
        .map_err(|_| invalid())??;
        insert_page(conn, page).await?;
    }
    Ok(())
}
