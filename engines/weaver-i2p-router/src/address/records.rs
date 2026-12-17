// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A signed peer record is retained only in the destination that got it.
//! Cache the verified fields so neither packet delivery nor stream creation
//! has to reparse or verify the wire image.

use super::{Error, Result};
use crate::{
    DestHash, Env,
    budget::{Budget, Charge, Class},
};
use bytes::Bytes;
use std::collections::{BTreeSet, HashMap};
use weaver_i2p_proto::{
    lease::{self, Key, Lease},
    noise::{MlKem, X25519},
};
use zeroize::Zeroizing;

pub(super) struct Keys {
    pub signing: Zeroizing<[u8; 32]>,
    pub destination: Bytes,
    pub hash: DestHash,
    pub classic: X25519,
    pub hybrid: X25519,
}

impl Keys {
    pub fn generate(env: &mut impl Env) -> Result<Self> {
        let mut signing = Zeroizing::new([0; 32]);
        let mut padding = [0; 352];
        env.fill(&mut signing[..]);
        env.fill(&mut padding);
        let destination = Bytes::copy_from_slice(
            &lease::destination(&signing, &padding).map_err(|_| Error::Down)?,
        );
        let hash = crate::names::destination(&destination)?;
        let mut secret = Zeroizing::new([0; 32]);
        env.fill(&mut secret[..]);
        let classic = X25519::new(&secret).map_err(|_| Error::Down)?;
        env.fill(&mut secret[..]);
        let hybrid = X25519::new(&secret).map_err(|_| Error::Down)?;
        Ok(Self {
            signing,
            destination,
            hash,
            classic,
            hybrid,
        })
    }

    pub fn sign(&self, leases: &[Lease], now: u32) -> Result<Bytes> {
        lease::Local {
            destination: &self.destination,
            published: now,
            unpublished: false,
            classic: self.classic.public_key().map_err(|_| Error::Down)?,
            hybrid: Key {
                kem: Some(MlKem::MlKem768),
                public: self.hybrid.public_key().map_err(|_| Error::Down)?,
            },
            leases,
        }
        .sign(&self.signing)
        .map(Bytes::from)
        .map_err(|_| Error::Unreachable)
    }
}

pub(super) struct Peer {
    pub destination: Bytes,
    pub keys: Vec<Key>,
    pub published: u32,
    pub expires: u32,
    leases: Vec<Lease>,
    used: u64,
    _charge: Charge,
}

impl Peer {
    pub fn key(&self) -> Result<Key> {
        self.keys
            .iter()
            .find(|key| key.kem == Some(MlKem::MlKem768))
            .or_else(|| self.keys.iter().find(|key| key.kem.is_none()))
            .copied()
            .ok_or(Error::Unreachable)
    }
    pub fn gateway(&self, now: u32, draw: u32) -> Result<Lease> {
        let count = self.leases.iter().filter(|l| l.expires > now).count();
        self.leases
            .iter()
            .filter(|l| l.expires > now)
            .nth(((u64::from(draw) * count as u64) >> 32) as usize)
            .copied()
            .ok_or(Error::Unreachable)
    }
}

#[derive(Default)]
pub(super) struct Cache {
    rows: HashMap<DestHash, Peer>,
    order: BTreeSet<(u64, DestHash)>,
    expiry: BTreeSet<(u32, DestHash)>,
    tick: u64,
}

impl Cache {
    fn remove(&mut self, hash: DestHash) {
        if let Some(peer) = self.rows.remove(&hash) {
            self.order.remove(&(peer.used, hash));
            self.expiry.remove(&(peer.expires, hash));
        }
    }

    pub fn get(&mut self, hash: DestHash, now: u32) -> Option<&Peer> {
        while let Some(&(expires, key)) = self.expiry.first() {
            if expires > now {
                break;
            }
            self.remove(key);
        }
        let peer = self.rows.get_mut(&hash)?;
        self.order.remove(&(peer.used, hash));
        self.tick = self.tick.wrapping_add(1);
        peer.used = self.tick;
        self.order.insert((peer.used, hash));
        Some(peer)
    }

    pub fn insert(
        &mut self,
        budget: &Budget,
        record: &lease::Verified<'_>,
        now: u32,
    ) -> Result<()> {
        let hash = record.hash();
        let expires = record
            .leases()
            .map(|lease| lease.expires)
            .max()
            .ok_or(Error::Unreachable)?
            .min(record.expires());
        if expires <= now {
            return Err(Error::Unreachable);
        }
        if self
            .get(hash, now)
            .is_some_and(|old| old.published >= record.published())
        {
            return Ok(());
        }
        self.remove(hash);
        let charge = loop {
            if self.rows.len() < 512
                && let Ok(charge) = budget.charge(Class::Directory, 2304)
            {
                break charge;
            }
            let Some(&(_, oldest)) = self.order.first() else {
                return Err(Error::Busy);
            };
            self.remove(oldest);
        };
        self.tick = self.tick.wrapping_add(1);
        let peer = Peer {
            destination: Bytes::copy_from_slice(record.destination()),
            keys: record.keys().collect(),
            leases: record.leases().collect(),
            published: record.published(),
            expires,
            used: self.tick,
            _charge: charge,
        };
        self.order.insert((peer.used, hash));
        self.expiry.insert((expires, hash));
        self.rows.insert(hash, peer);
        Ok(())
    }
}
