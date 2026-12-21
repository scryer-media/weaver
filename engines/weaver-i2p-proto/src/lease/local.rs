// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Error, Key, Lease, MAX_LEASES, MAX_LIFETIME, TYPE, UNPUBLISHED};
use crate::record::{Destination, SigningKey};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};

/// A local destination's length: padding, signing key and key certificate.
pub const DESTINATION_BYTES: usize = 391;

/// Build a stable address from its signing seed and persistent random padding.
/// The destination encryption slot is unused, as in the Java key certificate.
/// The actual X25519 keys belong to the signed LeaseSet2.
pub fn destination(seed: &[u8; 32], padding: &[u8; 352]) -> Result<[u8; DESTINATION_BYTES], Error> {
    let key = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| Error::Signature)?;
    let mut wire = [0; DESTINATION_BYTES];
    wire[..352].copy_from_slice(padding);
    wire[352..384].copy_from_slice(key.public_key().as_ref());
    wire[384..].copy_from_slice(&[5, 0, 4, 0, 7, 0, 0]);
    Ok(wire)
}

pub struct Local<'a> {
    pub destination: &'a [u8],
    pub published: u32,
    pub unpublished: bool,
    pub classic: [u8; 32],
    pub hybrid: Key,
    pub leases: &'a [Lease],
}

impl Local<'_> {
    pub fn sign(&self, seed: &[u8; 32]) -> Result<Vec<u8>, Error> {
        if !(1..=MAX_LEASES).contains(&self.leases.len()) {
            return Err(Error::Leases);
        }
        if self.hybrid.kem.is_none() || self.hybrid.public == [0; 32] || self.classic == [0; 32] {
            return Err(Error::Keys);
        }
        let mut lifetime = 0;
        for entry in self.leases {
            if entry.tunnel == 0 || entry.expires <= self.published {
                return Err(Error::Leases);
            }
            lifetime = lifetime.max(entry.expires - self.published);
        }
        if lifetime > MAX_LIFETIME {
            return Err(Error::Time);
        }
        let identity = Destination::parse(self.destination, 391).map_err(|_| Error::Destination)?;
        let signer = Ed25519KeyPair::from_seed_unchecked(seed).map_err(|_| Error::Signature)?;
        let SigningKey::Ed25519(public) = identity.signing_key() else {
            return Err(Error::Destination);
        };
        if signer.public_key().as_ref() != public {
            return Err(Error::Destination);
        }
        // Reserve exactly the signed image (including the type prefix) plus the signature.
        let mut wire =
            Vec::with_capacity(1 + self.destination.len() + 12 + 72 + 40 * self.leases.len() + 64);
        wire.push(TYPE);
        wire.extend_from_slice(self.destination);
        wire.extend_from_slice(&self.published.to_be_bytes());
        wire.extend_from_slice(&(lifetime as u16).to_be_bytes());
        let flags = if self.unpublished { UNPUBLISHED } else { 0 };
        wire.extend_from_slice(&flags.to_be_bytes());
        wire.extend_from_slice(&[0, 0, 2]); // Empty options and two keys.
        let classic = Key {
            kem: None,
            public: self.classic,
        };
        for key in [self.hybrid, classic] {
            wire.extend_from_slice(&key.code().to_be_bytes());
            wire.extend_from_slice(&32u16.to_be_bytes());
            wire.extend_from_slice(&key.public);
        }
        wire.push(self.leases.len() as u8);
        for entry in self.leases {
            wire.extend_from_slice(entry.gateway.as_bytes());
            wire.extend_from_slice(&entry.tunnel.to_be_bytes());
            wire.extend_from_slice(&entry.expires.to_be_bytes());
        }
        let signature = signer.try_sign(&wire).map_err(|_| Error::Signature)?;
        wire.remove(0);
        wire.extend_from_slice(signature.as_ref());
        Ok(wire)
    }
}
