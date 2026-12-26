// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Only names accepted by the operator. A hash or a complete destination
//! never consults this table and cannot be shadowed by an entry.

use crate::{
    DestHash,
    budget::{Budget, Charge, Class},
    tcp::record::I2P,
};
use base64::Engine;
use data_encoding::BASE32_NOPAD;
use std::collections::HashMap;
use weaver_i2p_proto::record::Destination;

/// Padded I2P Base64 for public destinations and their hashes.
pub const BASE64: base64::engine::GeneralPurpose = I2P;

/// Maximum number of accepted names per router, including persisted entries.
pub const MAX_NAMES: usize = 1000;
/// The most names resolved at once: the operator's own and those of the list
/// they add to.
pub const MAX_TABLE: usize = 2 * MAX_NAMES;
const MAX_DEST: usize = 391;
// What one name holds in the table: the key, its target and the table
// slot with slack.
const NAME_BYTES: usize = 416;

#[derive(Debug, Clone, Copy, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("unknown I2P name")]
    UnknownName,
    #[error("invalid I2P destination")]
    Invalid,
    #[error("I2P names table full")]
    Full,
}

/// Each name is charged as it is accepted and given back as it leaves; the
/// table shrinks once a quarter or less of it is used.
pub struct Names {
    entries: HashMap<String, (DestHash, Charge)>,
    budget: Budget,
}

/// Canonical key for a local name in memory and in persistent storage.
pub fn normalize(name: &str) -> Result<String, Error> {
    if name.len() > 255 || !name.is_ascii() {
        return Err(Error::Invalid);
    }
    let name = name.to_ascii_lowercase();
    if !name.ends_with(".i2p")
        || name == "b32.i2p"
        || name.ends_with(".b32.i2p")
        || name.split('.').any(|part| {
            part.is_empty()
                || part.starts_with('-')
                || part.ends_with('-')
                || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(Error::Invalid);
    }
    Ok(name)
}

impl Names {
    pub fn new(budget: &Budget) -> Result<Self, Error> {
        Ok(Self {
            entries: HashMap::new(),
            budget: budget.clone(),
        })
    }

    pub fn set(&mut self, name: &str, target: DestHash) -> Result<(), Error> {
        let name = normalize(name)?;
        if let Some(entry) = self.entries.get_mut(&name) {
            entry.0 = target;
            return Ok(());
        }
        if self.entries.len() >= MAX_TABLE {
            return Err(Error::Full);
        }
        let charge = self
            .budget
            .charge(Class::Directory, NAME_BYTES)
            .map_err(|_| Error::Full)?;
        self.entries.insert(name, (target, charge));
        Ok(())
    }

    /// Hold `entries` and nothing else.
    pub fn replace(&mut self, entries: Vec<(String, DestHash)>) -> Result<(), Error> {
        self.entries = HashMap::new();
        for (name, target) in entries {
            self.set(&name, target)?;
        }
        Ok(())
    }

    pub fn remove(&mut self, name: &str) -> Result<bool, Error> {
        let removed = self.entries.remove(&normalize(name)?).is_some();
        if self.entries.len() * 4 <= self.entries.capacity() {
            self.entries.shrink_to(self.entries.len() * 2);
        }
        Ok(removed)
    }

    pub fn resolve(&self, host: &str) -> Result<DestHash, Error> {
        if host.len() > 528 || !host.is_ascii() {
            return Err(Error::Invalid);
        }
        let bare = if host.len() >= 4 && host[host.len() - 4..].eq_ignore_ascii_case(".i2p") {
            &host[..host.len() - 4]
        } else {
            host
        };
        if bare.len() >= 516 {
            let mut buf = [0; MAX_DEST];
            let n = I2P
                .decode_slice(bare, &mut buf)
                .map_err(|_| Error::Invalid)?;
            return destination(&buf[..n]);
        }
        if host.len() >= 8 && host[host.len() - 8..].eq_ignore_ascii_case(".b32.i2p") {
            if host.len() != 60 {
                return Err(Error::Invalid);
            }
            let text = host[..52].to_ascii_uppercase();
            let mut bytes = [0; 32];
            BASE32_NOPAD
                .decode_mut(text.as_bytes(), &mut bytes)
                .map_err(|_| Error::Invalid)?;
            return Ok(DestHash::new(bytes));
        }
        self.entries
            .get(&normalize(host)?)
            .map(|entry| entry.0)
            .ok_or(Error::UnknownName)
    }
}

pub fn destination(wire: &[u8]) -> Result<DestHash, Error> {
    Destination::parse(wire, MAX_DEST)
        .map(|d| d.hash())
        .map_err(|_| Error::Invalid)
}

#[cfg(test)]
mod tests;
