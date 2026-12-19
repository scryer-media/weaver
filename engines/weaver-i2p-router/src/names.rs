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
const MAX_DEST: usize = 391;

#[derive(Debug, Clone, Copy, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("unknown I2P name")]
    UnknownName,
    #[error("invalid I2P destination")]
    Invalid,
    #[error("I2P names table full")]
    Full,
}

pub struct Names {
    entries: HashMap<String, DestHash>,
    _charge: Charge,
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
        let charge = budget
            .charge(Class::Directory, MAX_NAMES * 416)
            .map_err(|_| Error::Full)?;
        Ok(Self {
            entries: HashMap::with_capacity(MAX_NAMES),
            _charge: charge,
        })
    }

    pub fn set(&mut self, name: &str, target: DestHash) -> Result<(), Error> {
        let name = normalize(name)?;
        if self.entries.len() >= MAX_NAMES && !self.entries.contains_key(&name) {
            return Err(Error::Full);
        }
        self.entries.insert(name, target);
        Ok(())
    }

    pub fn remove(&mut self, name: &str) -> Result<bool, Error> {
        Ok(self.entries.remove(&normalize(name)?).is_some())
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
            .copied()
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
