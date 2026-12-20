// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Write directly into a caller-budgeted record buffer.

use super::{ADDRESS_MAX, ED25519, Error, KEY_CERTIFICATE, ROUTER_INFO_MAX, X25519};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

type Properties<'a> = &'a [(&'a [u8], &'a [u8])];

pub struct LocalAddress<'a> {
    pub cost: u8,
    pub transport: &'a [u8],
    pub options: Properties<'a>,
}

/// All option sets must already be in strictly increasing key order.
/// The same identity padding must be supplied for each republication.
pub struct LocalRouterInfo<'a> {
    pub encryption_key: &'a [u8; 32],
    pub padding: &'a [u8; 32],
    pub published_ms: u64,
    pub addresses: &'a [LocalAddress<'a>],
    pub options: Properties<'a>,
}

impl LocalRouterInfo<'_> {
    /// `sign` into a buffer of the record's own length, bounded by
    /// `ROUTER_INFO_MAX`.
    pub fn sign_to_vec(&self, seed: &[u8; 32]) -> Result<Vec<u8>, Error> {
        let mut out = vec![0; self.encoded_len().min(ROUTER_INFO_MAX)];
        let used = self.sign(seed, &mut out)?.len();
        out.truncate(used);
        Ok(out)
    }

    // The bytes `sign` writes, saturating. A string or mapping too long
    // for its length field still fails in `sign`.
    fn encoded_len(&self) -> usize {
        let mapping = |properties: Properties<'_>| {
            properties.iter().fold(2_usize, |n, (key, value)| {
                n.saturating_add(key.len())
                    .saturating_add(value.len())
                    .saturating_add(4)
            })
        };
        let addresses = self.addresses.iter().fold(0_usize, |n, address| {
            n.saturating_add(10 + address.transport.len())
                .saturating_add(mapping(address.options))
        });
        // Keys, padding, certificate, date, address count, peer count and
        // signature.
        const FIXED: usize = 32 + 10 * 32 + 32 + 7 + 8 + 1 + 1 + 64;
        FIXED
            .saturating_add(addresses)
            .saturating_add(mapping(self.options))
    }

    /// Return the complete, signed record. Discard the buffer on error.
    pub fn sign<'a>(&self, seed: &[u8; 32], out: &'a mut [u8]) -> Result<&'a [u8], Error> {
        if self.addresses.len() > usize::from(ADDRESS_MAX) {
            return Err(Error::TooManyAddresses);
        }
        let key = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| Error::Signature)?;
        let cap = out.len().min(ROUTER_INFO_MAX);
        let mut w = Writer {
            buf: &mut out[..cap],
            used: 0,
        };
        w.put(self.encryption_key)?;
        for _ in 0..10 {
            w.put(self.padding)?;
        }
        w.put(key.public_key().as_ref())?;
        w.put(&[KEY_CERTIFICATE, 0, 4])?;
        w.put(&ED25519.to_be_bytes())?;
        w.put(&X25519.to_be_bytes())?;
        w.put(&self.published_ms.to_be_bytes())?;
        w.put(&[self.addresses.len() as u8])?;
        for addr in self.addresses {
            if addr.transport.is_empty() {
                return Err(Error::Address);
            }
            w.put(&[addr.cost])?;
            w.put(&[0; 8])?;
            w.string(addr.transport)?;
            w.mapping(addr.options)?;
        }
        w.put(&[0])?;
        w.mapping(self.options)?;
        let sig = key
            .try_sign(&w.buf[..w.used])
            .map_err(|_| Error::Signature)?;
        w.put(sig.as_ref())?;
        Ok(&w.buf[..w.used])
    }
}

struct Writer<'a> {
    buf: &'a mut [u8],
    used: usize,
}

impl Writer<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let slot = self.buf[self.used..]
            .get_mut(..bytes.len())
            .ok_or(Error::TooLong)?;
        slot.copy_from_slice(bytes);
        self.used += bytes.len();
        Ok(())
    }

    fn string(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let len = u8::try_from(bytes.len()).map_err(|_| Error::TooLong)?;
        self.put(&[len])?;
        self.put(bytes)
    }

    fn mapping(&mut self, properties: Properties<'_>) -> Result<(), Error> {
        let start = self.used;
        self.put(&[0, 0])?;
        let mut previous = None;
        for &(key, value) in properties {
            if previous.is_some_and(|prev| prev >= key) {
                return Err(Error::Mapping);
            }
            previous = Some(key);
            self.string(key)?;
            self.put(b"=")?;
            self.string(value)?;
            self.put(b";")?;
        }
        let len = u16::try_from(self.used - start - 2).map_err(|_| Error::TooLong)?;
        self.buf[start..start + 2].copy_from_slice(&len.to_be_bytes());
        Ok(())
    }
}
