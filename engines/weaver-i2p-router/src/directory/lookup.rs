// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One bounded RouterInfo lookup per target per directory. I2NP replies do
//! not echo the request id. Match the key and delivery path before copying
//! the reply, then check the original pending entry again after verification.
//! The driver owns retry policy and never answers other routers' lookups.

use super::{
    AddressDirectory, Budget, Charge, Class, DestHash, Directory, Error, Generation,
    ROUTER_INFO_MAX, Result, RouterHash, Source, Verified,
};
use crate::{tunnels::TunnelId, worker::Workers};
use std::{
    collections::HashMap,
    marker::PhantomData,
    num::NonZeroU32,
    sync::{Arc, Weak},
};
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType},
    lease, router_store,
    routing::{self, MAX_RESULTS},
};
use zeroize::Zeroizing;

const MAX_PENDING: usize = 32;
const LIFETIME_MS: u64 = 60_000;
const REQUEST_BYTES: usize = 512;
// All requests and two maximum I2NP replies can make progress while
// destination lookups and an overlapping reseed occupy their full shares.
pub(crate) const DIRECT_BYTES: usize =
    MAX_PENDING * REQUEST_BYTES + 2 * (u16::MAX as usize + ROUTER_INFO_MAX + 128);

pub(super) struct State {
    direct: bool,
    pending: HashMap<RouterHash, Arc<Pending>>,
}

struct LookupBudget {
    direct: bool,
    budget: Budget,
}

impl LookupBudget {
    fn charge(&self, bytes: usize) -> Result<Charge> {
        Ok(if self.direct {
            self.budget.direct_lookup(bytes)?
        } else {
            self.budget.charge(Class::Directory, bytes)?
        })
    }
}

struct Pending {
    peer: RouterHash,
    target: RouterHash,
    generation: Generation,
    expires: u64,
    budget: LookupBudget,
    _charge: Charge,
}

impl State {
    pub(super) fn new(direct: bool) -> Self {
        Self {
            direct,
            pending: HashMap::new(),
        }
    }

    pub(super) fn clear(&mut self) {
        self.pending.clear();
    }

    pub(super) fn expire(&mut self, now_ms: u64) {
        self.pending.retain(|_, p| p.expires > now_ms);
    }

    fn reserve(
        &mut self,
        budget: &Budget,
        peer: RouterHash,
        target: RouterHash,
        generation: Generation,
        now_ms: u64,
    ) -> Result<Arc<Pending>> {
        self.expire(now_ms);
        if self.pending.len() == MAX_PENDING || self.pending.contains_key(&target) {
            return Err(Error::Full);
        }
        let expires = now_ms.checked_add(LIFETIME_MS).ok_or(Error::Date)?;
        let budget = LookupBudget {
            direct: self.direct,
            budget: budget.clone(),
        };
        let charge = budget.charge(REQUEST_BYTES)?;
        Ok(Arc::new(Pending {
            peer,
            target,
            generation,
            expires,
            budget,
            _charge: charge,
        }))
    }

    fn commit(&mut self, pending: Arc<Pending>) -> Handle {
        let handle = Handle {
            token: Arc::downgrade(&pending),
            submitted: false,
        };
        self.pending.insert(pending.target, pending);
        handle
    }

    fn remove(&mut self, token: &Weak<Pending>) -> Result<()> {
        let request = token.upgrade().ok_or(Error::Unsolicited)?;
        if !self
            .pending
            .get(&request.target)
            .is_some_and(|active| Arc::ptr_eq(active, &request))
        {
            return Err(Error::Unsolicited);
        }
        self.pending.remove(&request.target);
        Ok(())
    }

    fn take<H>(
        &mut self,
        reply: Checked<H>,
        generation: Generation,
        now_ms: u64,
    ) -> Result<Answer> {
        self.remove(&reply.token)?;
        if reply.generation != generation {
            return Err(Error::Route);
        }
        if now_ms >= reply.expires {
            return Err(Error::Date);
        }
        Ok(reply.answer)
    }
}

struct Handle {
    token: Weak<Pending>,
    submitted: bool,
}

/// Only a direct lookup can be completed in the router directory.
pub struct Direct {
    handle: Handle,
    local: RouterHash,
}

/// Capture the authenticated peer before borrowing the link to read its blocks.
#[derive(Clone, Copy)]
pub struct Peer {
    pub(crate) hash: RouterHash,
    pub(crate) generation: Generation,
}

/// The outbound tunnel and replying gateway belong to this destination.
/// The local inbound id may differ from the id the gateway sees.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Tunnels {
    pub owner: DestHash,
    pub generation: Generation,
    pub outbound: TunnelId,
    pub inbound: TunnelId,
    pub gateway: RouterHash,
    pub gateway_tunnel: NonZeroU32,
}

/// A standard I2NP message for the owning outbound tunnel's router delivery.
/// This type exposes no direct-link queue operation.
pub struct Tunnel {
    handle: Handle,
    path: Tunnels,
    peer: RouterHash,
    wire: Vec<u8>,
    key: Zeroizing<[u8; 32]>,
    tag: [u8; 8],
}

/// Fresh secrets for one lookup through a tunnel. The lookup is sealed to
/// the floodfill's router key under `ephemeral`, and asks for its answer
/// encrypted under `key` and `tag`, so neither tunnel sees what is sought
/// or what comes back.
pub struct Seal {
    pub router_key: [u8; 32],
    pub ephemeral: Zeroizing<[u8; 32]>,
    pub key: Zeroizing<[u8; 32]>,
    pub tag: [u8; 8],
    pub id: u32,
    pub padding: u8,
}

pub enum Outcome {
    Stored {
        changed: bool,
    },
    /// Unverified suggestions, never inserted or automatically followed.
    Referrals(Vec<RouterHash>),
}

enum Answer {
    Record(Verified),
    Referrals(Vec<RouterHash>),
}

impl Directory {
    /// Reserve the lookup before queueing it on the authenticated peer.
    /// A queue failure leaves no pending entry.
    pub(crate) fn queue_on(
        &mut self,
        peer: Peer,
        local: RouterHash,
        target: RouterHash,
        id: u32,
        now_ms: u64,
        enqueue: impl FnOnce(Vec<u8>) -> Result<()>,
    ) -> Result<Direct> {
        let handle = self.queue(peer, target, now_ms, enqueue, |_, expires| {
            router_store::lookup(target, local, id, expires)
        })?;
        Ok(Direct { handle, local })
    }

    /// As `queue_on`, for an exploratory lookup of a random key. The
    /// routers already known nearest the key are listed as excluded, so
    /// the floodfill answers with routers this directory lacks.
    pub(crate) fn explore_on(
        &mut self,
        peer: Peer,
        local: RouterHash,
        target: RouterHash,
        id: u32,
        now_ms: u64,
        enqueue: impl FnOnce(Vec<u8>) -> Result<()>,
    ) -> Result<Direct> {
        let handle = self.queue(peer, target, now_ms, enqueue, |known, expires| {
            let near = routing::closest(
                target.as_bytes(),
                now_ms / 1000,
                known,
                router_store::MAX_EXCLUDED,
            )
            .map_err(|_| router_store::Error::TooLong)?;
            router_store::explore(target, local, id, expires, &near)
        })?;
        Ok(Direct { handle, local })
    }

    fn queue(
        &mut self,
        peer: Peer,
        target: RouterHash,
        now_ms: u64,
        enqueue: impl FnOnce(Vec<u8>) -> Result<()>,
        request: impl FnOnce(&[RouterHash], u64) -> std::result::Result<Vec<u8>, router_store::Error>,
    ) -> Result<Handle> {
        self.0.expire(now_ms);
        if !self.get(&peer.hash).is_some_and(Verified::is_floodfill) {
            return Err(Error::Selection);
        }
        let pending =
            self.0
                .lookup
                .reserve(&self.0.budget, peer.hash, target, peer.generation, now_ms)?;
        let wire = request(&self.0.peers, pending.expires).map_err(|_| Error::Date)?;
        enqueue(wire)?;
        Ok(self.0.lookup.commit(pending))
    }

    pub fn cancel_lookup(&mut self, request: &Direct) -> Result<()> {
        self.0.lookup.remove(&request.handle.token)
    }

    pub fn finish_lookup(
        &mut self,
        reply: Checked<Direct>,
        generation: Generation,
        now_ms: u64,
    ) -> Result<Outcome> {
        match self.0.lookup.take(reply, generation, now_ms)? {
            Answer::Record(record) => Ok(Outcome::Stored {
                changed: self.0.insert(record, Source::RouterLookup)?,
            }),
            Answer::Referrals(peers) => Ok(Outcome::Referrals(peers)),
        }
    }
}

impl AddressDirectory {
    /// Only a routing hint may leave this directory. Never expose a
    /// Verified value that a caller could insert in another directory.
    pub(crate) fn floodfill_key(&self, hash: &RouterHash, now_ms: u64) -> Option<[u8; 32]> {
        let entry = self.records.rows.get(hash)?;
        let record = &entry.record;
        (entry.source == Source::Address(self.owner)
            && record.is_floodfill()
            && super::fresh(record.published_ms(), now_ms))
        .then(|| *record.view().encryption_key())
    }

    pub(crate) fn closest(
        &mut self,
        target: &[u8; 32],
        seconds: u64,
        count: usize,
    ) -> Result<Vec<RouterHash>> {
        self.records.expire(seconds.saturating_mul(1000));
        self.records.closest(target, seconds, count, false)
    }

    pub fn tunnel_lookup(
        &mut self,
        via: Tunnels,
        floodfill: RouterHash,
        target: RouterHash,
        seal: Seal,
        now_ms: u64,
    ) -> Result<Tunnel> {
        if via.owner != self.owner || via.generation != self.generation {
            return Err(Error::Route);
        }
        let pending = self.records.lookup.reserve(
            &self.records.budget,
            floodfill,
            target,
            via.generation,
            now_ms,
        )?;
        // Tunnel delivery, no excluded peers, one ECIES reply tag.
        let mut payload = Zeroizing::new([0; 112]);
        payload[..32].copy_from_slice(target.as_bytes());
        payload[32..64].copy_from_slice(via.gateway.as_bytes());
        payload[64] = lease::Lookup::RouterInfo.flag();
        payload[65..69].copy_from_slice(&via.gateway_tunnel.get().to_be_bytes());
        payload[71..103].copy_from_slice(&seal.key[..]);
        payload[103] = 1;
        payload[104..].copy_from_slice(&seal.tag);
        let inner = Zeroizing::new(
            Message {
                kind: MessageType::DatabaseLookup,
                id: seal.id,
                expiration_ms: pending.expires,
                payload: &payload[..],
            }
            .encode(Header::Standard, Header::Standard.size() + payload.len())
            .map_err(|_| Error::Record)?,
        );
        let padding = [0; 63];
        let wire = lease::wrap(
            &inner,
            &seal.router_key,
            &seal.ephemeral,
            (now_ms / 1000) as u32,
            seal.id,
            pending.expires,
            &padding[..usize::from(seal.padding & 63)],
        )
        .map_err(|_| Error::Record)?;
        Ok(Tunnel {
            handle: self.records.lookup.commit(pending),
            path: via,
            peer: floodfill,
            wire,
            key: seal.key,
            tag: seal.tag,
        })
    }

    pub fn cancel_lookup(&mut self, request: &Tunnel) -> Result<()> {
        self.records.lookup.remove(&request.handle.token)
    }

    #[cfg(test)]
    pub fn expire_lookups(&mut self, now_ms: u64) {
        self.records.lookup.expire(now_ms);
    }

    pub fn finish_lookup(
        &mut self,
        reply: Checked<Tunnel>,
        generation: Generation,
        now_ms: u64,
    ) -> Result<Outcome> {
        match self.records.lookup.take(reply, generation, now_ms)? {
            Answer::Record(record) => Ok(Outcome::Stored {
                changed: self.records.insert(record, Source::Address(self.owner))?,
            }),
            Answer::Referrals(peers) => Ok(Outcome::Referrals(peers)),
        }
    }
}

impl Direct {
    pub fn reply(
        &mut self,
        peer: Peer,
        local: RouterHash,
        wire: &[u8],
        now_ms: u64,
    ) -> Result<Reply<Self>> {
        if local != self.local {
            return Err(Error::Unsolicited);
        }
        self.handle.prepare(peer, Header::Short, wire, now_ms)
    }
}

impl Tunnel {
    /// Only hand the request to the exact path for which it was constructed.
    pub fn delivery(&self, via: Tunnels, now_ms: u64) -> Result<(RouterHash, &[u8])> {
        if via != self.path {
            return Err(Error::Route);
        }
        self.handle.live(now_ms)?;
        Ok((self.peer, &self.wire))
    }

    /// The tag the floodfill's encrypted answer starts with.
    pub fn tag(&self) -> [u8; 8] {
        self.tag
    }

    #[cfg(test)]
    pub(crate) fn reply_key(&self) -> [u8; 32] {
        *self.key
    }

    /// Only an answer sealed under this lookup's key and tag is read. A
    /// plaintext store or search reply is never this lookup's answer.
    pub fn reply(
        &mut self,
        owner: DestHash,
        generation: Generation,
        inbound: TunnelId,
        msg: &Message<'_>,
        now_ms: u64,
    ) -> Result<Reply<Self>> {
        if owner != self.path.owner || inbound != self.path.inbound {
            return Err(Error::Unsolicited);
        }
        let wire = lease::open_reply(msg, &self.key, &self.tag, (now_ms / 1000) as u32)
            .map_err(|_| Error::Unsolicited)?;
        let wire = &wire[..];
        // A tunnel carries no authenticated sender identity. Bind to the
        // inbound tunnel plus target, and verify the signed RouterInfo.
        self.handle.prepare(
            Peer {
                hash: self.peer,
                generation,
            },
            Header::Standard,
            wire,
            now_ms,
        )
    }
}

mod reply;
pub use reply::{Checked, Reply};

#[cfg(test)]
mod tests;
