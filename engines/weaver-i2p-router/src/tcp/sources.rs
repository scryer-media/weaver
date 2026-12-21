// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Inbound handshakes in progress, counted per source IP and per /24 or
//! /64, so one source cannot hold every inbound slot. An entry lives only
//! while a handshake from it is open, so the table never holds more
//! entries than the global bound on open handshakes.

use super::*;
use std::{collections::HashMap, net::IpAddr};

/// Open inbound handshakes allowed from one IP address.
pub(crate) const PER_IP: u16 = 2;
/// Open inbound handshakes allowed from one /24 (IPv4) or /64 (IPv6).
pub(crate) const PER_PREFIX: u16 = 4;

/// The /24 of an IPv4 address or the /64 of an IPv6 one.
pub(crate) fn prefix(ip: IpAddr) -> [u8; 8] {
    match ip.to_canonical() {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            [4, o[0], o[1], o[2], 0, 0, 0, 0]
        }
        IpAddr::V6(v6) => v6.octets()[..8].try_into().unwrap(),
    }
}

#[derive(Default)]
pub(super) struct Sources {
    ips: HashMap<IpAddr, u16>,
    prefixes: HashMap<[u8; 8], u16>,
}

/// Held for the life of one inbound handshake.
pub(crate) struct Source {
    table: Arc<Mutex<Sources>>,
    ip: IpAddr,
}

impl Sources {
    pub fn open(table: &Arc<Mutex<Self>>, ip: IpAddr) -> Result<Source> {
        let ip = ip.to_canonical();
        let mut t = table.lock().map_err(|_| Error::Worker)?;
        let at_ip = t.ips.get(&ip).copied().unwrap_or(0);
        let at_prefix = t.prefixes.get(&prefix(ip)).copied().unwrap_or(0);
        if at_ip >= PER_IP || at_prefix >= PER_PREFIX {
            return Err(Error::Busy);
        }
        t.ips.insert(ip, at_ip + 1);
        t.prefixes.insert(prefix(ip), at_prefix + 1);
        Ok(Source {
            table: table.clone(),
            ip,
        })
    }

    #[cfg(test)]
    pub fn len(&self) -> (usize, usize) {
        (self.ips.len(), self.prefixes.len())
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        // A poisoned table refuses new handshakes; nothing to release.
        let Ok(mut t) = self.table.lock() else { return };
        fn release<K: std::hash::Hash + Eq>(map: &mut HashMap<K, u16>, key: K) {
            if let Some(n) = map.get_mut(&key) {
                *n -= 1;
                if *n == 0 {
                    map.remove(&key);
                    if map.is_empty() {
                        map.shrink_to_fit();
                    }
                }
            }
        }
        release(&mut t.ips, self.ip);
        release(&mut t.prefixes, prefix(self.ip));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_handshakes_are_capped_per_ip_and_prefix_and_released() {
        let table = Arc::new(Mutex::new(Sources::default()));
        let v4 = |d: u8| IpAddr::from([203, 0, 113, d]);
        let a = Sources::open(&table, v4(1)).unwrap();
        let b = Sources::open(&table, v4(1)).unwrap();
        assert!(matches!(Sources::open(&table, v4(1)), Err(Error::Busy)));
        let c = Sources::open(&table, v4(2)).unwrap();
        let d = Sources::open(&table, v4(3)).unwrap();
        assert!(matches!(Sources::open(&table, v4(4)), Err(Error::Busy)));
        // Another /24 is unaffected.
        let other = Sources::open(&table, IpAddr::from([203, 0, 114, 1])).unwrap();
        // IPv6 counts by /64, and an IPv4-mapped address as IPv4.
        let v6 = |i: u16| IpAddr::from([0x2001, 0xdb8, 0, 7, 0, 0, 0, i]);
        let six: Vec<_> = (1..=4)
            .map(|i| Sources::open(&table, v6(i)).unwrap())
            .collect();
        assert!(matches!(Sources::open(&table, v6(9)), Err(Error::Busy)));
        let mapped = IpAddr::from(std::net::Ipv4Addr::from([203, 0, 113, 5]).to_ipv6_mapped());
        assert!(matches!(Sources::open(&table, mapped), Err(Error::Busy)));
        drop(a);
        Sources::open(&table, v4(4)).unwrap();
        drop((b, c, d, other, six));
        assert_eq!(table.lock().unwrap().len(), (0, 0));
    }
}
