// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a torrent banned: whole addresses, and single endpoints.
//!
//! libtorrent bans a peer by flagging its `torrent_peer` (`peer_list::ban_peer`),
//! and finds the entry of a peer named or connecting by address alone while
//! `allow_multiple_connections_per_ip` is off, by address and port while it is
//! on (`peer_list::add_peer`, `new_connection`). A ban made while it is off
//! covers the address; one made while it is on, the endpoint of the entry. An
//! endpoint ban is read by the setting at each look: by its endpoint while it
//! is on, by its address while it is off.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    net::{IpAddr, SocketAddr},
    str::FromStr,
};

/// One ban: every port of an address, or one endpoint. Saved as the
/// address (`192.0.2.1`, `::1`) or the endpoint (`192.0.2.1:6881`,
/// `[::1]:6881`), so a save that listed bare addresses reads as address bans.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Ban {
    /// Every port of the address.
    Address(IpAddr),
    /// One endpoint.
    Endpoint(SocketAddr),
}

impl Ban {
    /// The address the ban is at.
    pub fn ip(&self) -> IpAddr {
        match self {
            Ban::Address(ip) => *ip,
            Ban::Endpoint(addr) => addr.ip(),
        }
    }

    /// Whether the ban covers `addr`: an endpoint ban by its endpoint when
    /// `by_endpoint`, by its address otherwise.
    pub fn covers(&self, addr: SocketAddr, by_endpoint: bool) -> bool {
        match self {
            Ban::Address(ip) => *ip == addr.ip(),
            Ban::Endpoint(banned) if by_endpoint => *banned == addr,
            Ban::Endpoint(banned) => banned.ip() == addr.ip(),
        }
    }
}

impl From<IpAddr> for Ban {
    fn from(ip: IpAddr) -> Self {
        Ban::Address(ip)
    }
}

impl fmt::Display for Ban {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Ban::Address(ip) => ip.fmt(f),
            Ban::Endpoint(addr) => addr.fmt(f),
        }
    }
}

impl FromStr for Ban {
    type Err = std::net::AddrParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.parse::<SocketAddr>() {
            Ok(addr) => Ok(Ban::Endpoint(addr)),
            Err(_) => s.parse::<IpAddr>().map(Ban::Address),
        }
    }
}

impl serde::Serialize for Ban {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> serde::Deserialize<'de> for Ban {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <std::borrow::Cow<'de, str>>::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// A torrent's bans. An address ban takes in the endpoint bans at its
/// address, so each ban is held once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Bans {
    addresses: HashSet<IpAddr>,
    endpoints: HashMap<IpAddr, HashSet<u16>>,
}

impl Bans {
    /// Adds `ban`; whether it banned anything not banned before.
    pub(crate) fn insert(&mut self, ban: Ban) -> bool {
        match ban {
            Ban::Address(ip) => {
                self.endpoints.remove(&ip);
                self.addresses.insert(ip)
            }
            Ban::Endpoint(addr) => {
                !self.addresses.contains(&addr.ip())
                    && self
                        .endpoints
                        .entry(addr.ip())
                        .or_default()
                        .insert(addr.port())
            }
        }
    }

    /// Whether a ban covers `addr`; see [`Ban::covers`].
    pub(crate) fn covers(&self, addr: SocketAddr, by_endpoint: bool) -> bool {
        self.addresses.contains(&addr.ip())
            || self
                .endpoints
                .get(&addr.ip())
                .is_some_and(|ports| !by_endpoint || ports.contains(&addr.port()))
    }

    /// Whether `ip` is banned at every port.
    #[cfg(test)]
    pub(crate) fn covers_address(&self, ip: IpAddr) -> bool {
        self.addresses.contains(&ip)
    }

    /// The bans, in order.
    pub(crate) fn sorted(&self) -> Vec<Ban> {
        let mut bans: Vec<Ban> = self
            .addresses
            .iter()
            .copied()
            .map(Ban::Address)
            .chain(self.endpoints.iter().flat_map(|(ip, ports)| {
                ports
                    .iter()
                    .map(|port| Ban::Endpoint(SocketAddr::new(*ip, *port)))
            }))
            .collect();
        bans.sort_unstable();
        bans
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
        self.sorted().into_iter()
    }
}
