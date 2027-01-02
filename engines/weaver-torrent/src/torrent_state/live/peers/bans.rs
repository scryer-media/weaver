// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a torrent banned: whole addresses, and single endpoints.
//!
//! libtorrent bans a peer by flagging its `torrent_peer` (`peer_list::ban_peer`),
//! and finds the entry of a peer named or connecting by address alone while
//! `allow_multiple_connections_per_ip` is off, by address and port while it is
//! on (`peer_list::add_peer`, `new_connection`). A ban the torrent makes while
//! it is off covers the address; one made while it is on, the endpoint of the
//! entry. An endpoint ban is read by the setting at each look: by its endpoint
//! while it is on, by its address while it is off.
//!
//! The bans the torrent makes are bounded as libtorrent's are by its peer
//! list: past [`MAX_OWN_BANS`] the oldest is forgotten. An operator's ban is
//! never forgotten for room; the operator's are bounded apart, by
//! [`MAX_OPERATOR_BANS`], and a ban past it is refused, not made.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    net::{IpAddr, SocketAddr},
};

use indexmap::IndexSet;

/// The most bans a torrent makes for itself (for bad data, or for a
/// connection to ourselves) that it holds at once, as libtorrent's live on
/// its peer list of `max_peerlist_size` entries.
pub const MAX_OWN_BANS: usize = super::MAX_PEERLIST_SIZE;

/// The most addresses the operator may hold banned on one torrent. A ban
/// that would pass it is refused whole ([`TooManyBans`]).
pub const MAX_OPERATOR_BANS: usize = super::MAX_PEERLIST_SIZE;

/// A ban of the operator's refused: it would hold more than
/// [`MAX_OPERATOR_BANS`] addresses banned on the torrent. Nothing of it was
/// made.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a torrent holds at most {limit} addresses the operator banned")]
pub struct TooManyBans {
    /// The bound, [`MAX_OPERATOR_BANS`].
    pub limit: usize,
}

/// Whether the operator may ban `ips` beside the operator's bans among
/// `held`: refused when more than [`MAX_OPERATOR_BANS`] addresses would be
/// banned. An address already banned by the operator, or named twice,
/// counts once.
pub fn operator_room<'a>(
    held: impl IntoIterator<Item = &'a Ban>,
    ips: &[IpAddr],
) -> Result<(), TooManyBans> {
    let held = held.into_iter().filter_map(|ban| match ban {
        Ban::Operator(ip) => Some(*ip),
        Ban::Address(_) | Ban::Endpoint(_) => None,
    });
    room(held, ips)
}

// Whether the operator's bans `held`, each address once, leave room for
// `ips` too.
fn room(held: impl IntoIterator<Item = IpAddr>, ips: &[IpAddr]) -> Result<(), TooManyBans> {
    let mut banned: HashSet<IpAddr> = held.into_iter().collect();
    banned.extend(ips.iter().copied());
    match banned.len() > MAX_OPERATOR_BANS {
        true => Err(TooManyBans {
            limit: MAX_OPERATOR_BANS,
        }),
        false => Ok(()),
    }
}

/// One ban: every port of an address, or one endpoint, made by the torrent;
/// or every port of an address, by the operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Ban {
    /// Every port of the address.
    Address(IpAddr),
    /// One endpoint.
    Endpoint(SocketAddr),
    /// Every port of the address, banned by the operator.
    Operator(IpAddr),
}

impl Ban {
    /// The address the ban is at.
    pub fn ip(&self) -> IpAddr {
        match self {
            Ban::Address(ip) | Ban::Operator(ip) => *ip,
            Ban::Endpoint(addr) => addr.ip(),
        }
    }

    /// Whether the ban covers `addr`: an endpoint ban by its endpoint when
    /// `by_endpoint`, by its address otherwise.
    pub fn covers(&self, addr: SocketAddr, by_endpoint: bool) -> bool {
        match self {
            // libtorrent loses a ban made while the setting was off once it
            // is turned on (other ports find no entry); Weaver keeps it.
            Ban::Address(ip) | Ban::Operator(ip) => *ip == addr.ip(),
            Ban::Endpoint(banned) if by_endpoint => *banned == addr,
            Ban::Endpoint(banned) => banned.ip() == addr.ip(),
        }
    }
}

/// An address as a ban the torrent made.
impl From<IpAddr> for Ban {
    fn from(ip: IpAddr) -> Self {
        Ban::Address(ip)
    }
}

impl fmt::Display for Ban {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Ban::Address(ip) | Ban::Operator(ip) => ip.fmt(f),
            Ban::Endpoint(addr) => addr.fmt(f),
        }
    }
}

/// A torrent's bans. An address ban takes in the bans of the torrent's own
/// at its address that it covers, so each ban is held once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Bans {
    // The operator's, in the order made; never forgotten for room.
    operator: IndexSet<IpAddr>,
    // The torrent's own, oldest first, at most MAX_OWN_BANS.
    own: IndexSet<Ban>,
    // Of `own`, the address bans, and the endpoint bans by address.
    addresses: HashSet<IpAddr>,
    endpoints: HashMap<IpAddr, HashSet<u16>>,
}

impl Bans {
    /// Adds `ban`; whether it banned anything not banned before. A ban of
    /// the torrent's own past [`MAX_OWN_BANS`] forgets the oldest.
    pub(crate) fn insert(&mut self, ban: Ban) -> bool {
        let ip = ban.ip();
        if self.operator.contains(&ip) {
            return false;
        }
        match ban {
            Ban::Operator(ip) => {
                self.forget_at(ip, true);
                self.operator.insert(ip);
                return true;
            }
            Ban::Address(ip) => {
                if !self.addresses.insert(ip) {
                    return false;
                }
                self.forget_at(ip, false);
            }
            Ban::Endpoint(addr) => {
                if self.addresses.contains(&ip)
                    || !self.endpoints.entry(ip).or_default().insert(addr.port())
                {
                    return false;
                }
            }
        }
        self.own.insert(ban);
        while self.own.len() > MAX_OWN_BANS {
            if let Some(oldest) = self.own.shift_remove_index(0) {
                self.unindex(oldest);
            }
        }
        true
    }

    // Forgets the torrent's own endpoint bans at `ip`, and its address ban
    // there too when `address`.
    fn forget_at(&mut self, ip: IpAddr, address: bool) {
        if let Some(ports) = self.endpoints.remove(&ip) {
            for port in ports {
                self.own
                    .shift_remove(&Ban::Endpoint(SocketAddr::new(ip, port)));
            }
        }
        if address && self.addresses.remove(&ip) {
            self.own.shift_remove(&Ban::Address(ip));
        }
    }

    fn unindex(&mut self, ban: Ban) {
        match ban {
            Ban::Address(ip) => {
                self.addresses.remove(&ip);
            }
            Ban::Endpoint(addr) => {
                if let Some(ports) = self.endpoints.get_mut(&addr.ip()) {
                    ports.remove(&addr.port());
                    if ports.is_empty() {
                        self.endpoints.remove(&addr.ip());
                    }
                }
            }
            Ban::Operator(_) => {}
        }
    }

    /// Whether the operator may ban `ips` too; see [`operator_room`].
    pub(crate) fn operator_room(&self, ips: &[IpAddr]) -> Result<(), TooManyBans> {
        room(self.operator.iter().copied(), ips)
    }

    /// Whether a ban covers `addr`; see [`Ban::covers`].
    pub(crate) fn covers(&self, addr: SocketAddr, by_endpoint: bool) -> bool {
        let ip = addr.ip();
        self.operator.contains(&ip)
            || self.addresses.contains(&ip)
            || self
                .endpoints
                .get(&ip)
                .is_some_and(|ports| !by_endpoint || ports.contains(&addr.port()))
    }

    /// Whether `ip` is banned at every port.
    #[cfg(test)]
    pub(crate) fn covers_address(&self, ip: IpAddr) -> bool {
        self.operator.contains(&ip) || self.addresses.contains(&ip)
    }

    /// How many bans of the torrent's own are held.
    #[cfg(test)]
    pub(crate) fn own_len(&self) -> usize {
        self.own.len()
    }

    /// The bans as held and saved: the operator's in the order made, then
    /// the torrent's own, oldest first.
    pub(crate) fn held(&self) -> Vec<Ban> {
        self.operator
            .iter()
            .copied()
            .map(Ban::Operator)
            .chain(self.own.iter().copied())
            .collect()
    }
}

impl FromIterator<Ban> for Bans {
    fn from_iter<I: IntoIterator<Item = Ban>>(bans: I) -> Self {
        let mut all = Bans::default();
        for ban in bans {
            all.insert(ban);
        }
        all
    }
}

impl IntoIterator for Bans {
    type Item = Ban;
    type IntoIter = std::vec::IntoIter<Ban>;

    fn into_iter(self) -> Self::IntoIter {
        self.held().into_iter()
    }
}
