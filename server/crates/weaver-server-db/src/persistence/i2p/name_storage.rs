// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The public address is the operator's I2P destination. Router startup
//! needs only its validated hash, also used to recognize unchanged edits.

use super::*;
use crate::persistence::sql_runtime::SqlConn;
use base64::Engine;
use weaver_i2p_router::names::BASE64 as I2P;
use weaver_i2p_router::{DestHash, names};

pub const PAGE: usize = 64;
/// Held names and as many removed ones.
pub const LIMIT: usize = 2 * names::MAX_NAMES;

pub(super) fn encode(address: &[u8], hash: DestHash) -> [Arg; 2] {
    [
        Arg::Text(destination_text(address)),
        Arg::Text(I2P.encode(hash.as_bytes())),
    ]
}

/// A destination as its `destination` column holds it.
pub(super) fn destination_text(address: &[u8]) -> String {
    I2P.encode(address)
}

fn target(name: String, text: &str) -> io::Result<NameTarget> {
    if names::normalize(&name).map_err(|_| refused())? != name || text.len() != 44 {
        return Err(refused());
    }
    let mut hash = [0; 32];
    if I2P.decode_slice(text, &mut hash).map_err(|_| refused())? != hash.len() {
        return Err(refused());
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
        return Err(refused());
    }
    let address = I2P.decode(destination).map_err(|_| refused())?;
    if names::destination(&address).map_err(|_| refused())? != entry.hash {
        return Err(refused());
    }
    Ok(Name {
        name: entry.name,
        address,
    })
}

/// Only validated entries may pass from a backup into the table.
pub struct Record {
    name: String,
    destination: String,
    hash: DestHash,
    origin: NameOrigin,
}

impl Record {
    pub fn current(name: String, destination: String, hash: &str, origin: i64) -> io::Result<Self> {
        let entry = target(name, hash)?;
        let hash = entry.hash;
        let name = decode(entry, &destination)?.name;
        Ok(Self {
            name,
            destination,
            hash,
            origin: NameOrigin::from_code(origin)?,
        })
    }
}

/// Restore holds the owning transaction. Each page
/// binds at most 192 arguments, below both engines' bind limits.
pub async fn insert_page(conn: &mut SqlConn<'_>, page: Vec<Record>) -> SqlResult<()> {
    if page.is_empty() || page.len() > PAGE {
        return Err(refused().into());
    }
    let values = page
        .iter()
        .map(|row| format!("({{}}, {{}}, {{}}, {})", row.origin.code()))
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
        &format!("INSERT INTO i2p_name (name, destination, target, origin) VALUES {values}"),
        &args,
    )
    .await?;
    Ok(())
}
