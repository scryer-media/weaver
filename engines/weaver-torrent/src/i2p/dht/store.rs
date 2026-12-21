// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The peers other nodes announce to us, handed to get_peers askers
//! (i2psnark `DHTTracker`; i2pd `DHTTorrent`).
//!
//! - A peer is kept [`PEER_LIFETIME`] from its last announce (i2psnark
//!   `MAX_EXPIRE_TIME`, DHTTracker.java:38; i2pd
//!   `DHT_TORRENT_PEER_EXPIRATION_TIME`, TorrentsDHT.h:51).
//! - At most [`PEERS_PER_TORRENT`] peers per info hash, [`TORRENTS`] info
//!   hashes and [`PEERS`] peers in all (DHTTracker.java:41-44). A peer past
//!   a bound is not kept; its announce is still answered, as i2psnark
//!   answers every one (KRPC.java:1339-1356).
//! - A peer once announced as a seed stays one (DHTTracker.java:82-84).
//! - A reply names at most [`PEERS_PER_REPLY`] (i2psnark `MAX_WANT`,
//!   KRPC.java:137), from a random place in the list (i2psnark shuffles,
//!   DHTTracker.java:110-128), never the asker itself, and no seed when the
//!   asker wants none.

use std::collections::{HashMap, hash_map};
use std::time::Duration;

use tokio::time::Instant;

use crate::core::hash_id::Id20;
use crate::network::DestHash;

use super::table::{shrink_map, shrink_vec};

pub(crate) const PEER_LIFETIME: Duration = Duration::from_secs(3 * 60 * 60);
pub(crate) const PEERS_PER_TORRENT: usize = 150;
pub(crate) const TORRENTS: usize = 800;
pub(crate) const PEERS: usize = 2000;
pub(crate) const PEERS_PER_REPLY: usize = 36;

/// What became of an announce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stored {
    Added,
    Renewed,
    /// A bound was reached; the peer was not kept.
    Full,
}

struct Peer {
    hash: DestHash,
    seed: bool,
    at: Instant,
}

#[derive(Default)]
pub(crate) struct PeerStore {
    torrents: HashMap<Id20, Vec<Peer>>,
    total: usize,
}

impl PeerStore {
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.total
    }

    #[cfg(test)]
    pub(crate) fn torrents(&self) -> usize {
        self.torrents.len()
    }

    pub(crate) fn announce(
        &mut self,
        info_hash: Id20,
        hash: DestHash,
        seed: bool,
        now: Instant,
    ) -> Stored {
        let room = self.total < PEERS;
        let new_room = room && self.torrents.len() < TORRENTS;
        let peers = match self.torrents.entry(info_hash) {
            hash_map::Entry::Occupied(held) => held.into_mut(),
            hash_map::Entry::Vacant(slot) if new_room => slot.insert(Vec::new()),
            hash_map::Entry::Vacant(_) => return Stored::Full,
        };
        if let Some(peer) = peers.iter_mut().find(|p| p.hash == hash) {
            peer.seed |= seed;
            peer.at = now;
            return Stored::Renewed;
        }
        if !room || peers.len() >= PEERS_PER_TORRENT {
            return Stored::Full;
        }
        peers.push(Peer {
            hash,
            seed,
            at: now,
        });
        self.total += 1;
        Stored::Added
    }

    /// Takes `hash` off the peers of `info_hash`, and the info hash once
    /// none is left.
    pub(crate) fn remove(&mut self, info_hash: &Id20, hash: &DestHash) {
        let hash_map::Entry::Occupied(mut held) = self.torrents.entry(*info_hash) else {
            return;
        };
        let peers = held.get_mut();
        let before = peers.len();
        peers.retain(|p| p.hash != *hash);
        self.total -= before - peers.len();
        if peers.is_empty() {
            held.remove();
        }
    }

    /// The peers held for `info_hash`, at most [`PEERS_PER_TORRENT`].
    pub(crate) fn count(&self, info_hash: &Id20) -> usize {
        self.torrents.get(info_hash).map_or(0, Vec::len)
    }

    /// Up to [`PEERS_PER_REPLY`] peers of `info_hash`, read from `start`
    /// on around the list, leaving out `asker`, and seeds when `noseed`.
    pub(crate) fn peers(
        &self,
        info_hash: &Id20,
        asker: &DestHash,
        noseed: bool,
        start: usize,
        now: Instant,
    ) -> Vec<DestHash> {
        let Some(peers) = self.torrents.get(info_hash) else {
            return Vec::new();
        };
        let (front, back) = peers.split_at(start % peers.len().max(1));
        back.iter()
            .chain(front)
            .filter(|p| p.hash != *asker && !(noseed && p.seed) && p.at + PEER_LIFETIME > now)
            .map(|p| p.hash)
            .take(PEERS_PER_REPLY)
            .collect()
    }

    /// Drops peers past [`PEER_LIFETIME`], and info hashes left with none.
    pub(crate) fn expire(&mut self, now: Instant) {
        let mut total = 0;
        self.torrents.retain(|_, peers| {
            peers.retain(|p| p.at + PEER_LIFETIME > now);
            shrink_vec(peers);
            total += peers.len();
            !peers.is_empty()
        });
        self.total = total;
        shrink_map(&mut self.torrents);
    }

    /// The bytes held beyond the struct, counted as capacity times entry
    /// size.
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> usize {
        use std::mem::size_of;
        self.torrents.capacity() * size_of::<(Id20, Vec<Peer>)>()
            + self
                .torrents
                .values()
                .map(|peers| peers.capacity() * size_of::<Peer>())
                .sum::<usize>()
    }
}

#[cfg(test)]
mod tests;
