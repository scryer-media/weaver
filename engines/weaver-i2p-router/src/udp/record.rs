// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Error, Limit, Result};
use crate::{
    Family, NETWORK,
    directory::Verified,
    tcp::record::{key, number, same_source},
};
use bytes::Bytes;
use std::net::{IpAddr, SocketAddr};
use weaver_i2p_proto::{
    router_store,
    ssu2::{handshake::Target, packet::Block},
};

/// Why a record gives no SSU2 endpoint on this route.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Unusable {
    /// No SSU2 address the route can reach, or a hidden one with no
    /// address observed for it.
    #[error("no SSU2 address on this route")]
    Absent,
    /// The address observed for the peer is not the host it publishes.
    #[error("observed address is not the published host")]
    Elsewhere,
    /// Two valid addresses name different keys.
    #[error("addresses name different keys")]
    Contradictory,
}

#[derive(Clone, Copy)]
pub(super) struct Endpoint {
    pub addr: SocketAddr,
    pub target: Target,
    pub limit: Limit,
}

/// A hidden peer has no host. In that case the endpoint must come from
/// an authenticated introduction or the handshake we just verified.
pub(super) fn endpoint(
    ri: &Verified,
    route: Limit,
    observed: Option<SocketAddr>,
) -> std::result::Result<Endpoint, Unusable> {
    let mut best: Option<Endpoint> = None;
    for entry in ri.view().addresses() {
        let opts = entry.options;
        if !matches!(entry.transport, b"SSU2" | b"SSU")
            || !opts
                .get(b"v")
                .is_some_and(|v| v.split(|&c| c == b',').any(|x| x == b"2"))
        {
            continue;
        }
        let (addr, matches_ip) = match opts.get(b"host") {
            Some(host) => {
                let Ok(ip) = number::<IpAddr>(host) else {
                    continue;
                };
                let ip = ip.to_canonical();
                if ip.is_ipv4() != (route.family == Family::V4) {
                    continue;
                }
                // As NTCP2: a router may send from any address in its
                // published IPv6 /64.
                if let Some(actual) = observed {
                    (actual, same_source(ip, actual.ip()))
                } else {
                    let Some(port) = opts.get(b"port").and_then(|v| number(v).ok()) else {
                        continue;
                    };
                    (SocketAddr::new(ip, port), true)
                }
            }
            None => {
                let Some(actual) = observed else { continue };
                let family = if actual.is_ipv4() { b'4' } else { b'6' };
                if opts.get(b"caps").is_some_and(|c| {
                    (c.contains(&b'4') || c.contains(&b'6')) && !c.contains(&family)
                }) {
                    continue;
                }
                (actual, true)
            }
        };
        if addr.port() == 0 || Family::of(&addr) != route.family {
            continue;
        }
        let limit = match opts.get(b"mtu") {
            None => route,
            Some(v) => {
                let Some(peer) = number(v).ok().and_then(|mtu| route.peer(mtu).ok()) else {
                    continue;
                };
                peer
            }
        };
        let (Ok(intro), Ok(static_key)) = (key(opts.get(b"i")), key(opts.get(b"s"))) else {
            continue;
        };
        let target = Target {
            hash: *ri.hash().as_bytes(),
            network: NETWORK,
            intro,
            static_key,
            version: limit.version(opts.get(b"pq").unwrap_or_default()),
        };
        if target.static_key[31] & 128 != 0
            || target.static_key == [0; 32]
            || target.intro == [0; 32]
        {
            continue;
        }
        // Contradictory valid identities or observed IPs still fail closed.
        if !matches_ip {
            return Err(Unusable::Elsewhere);
        }
        if best.is_some_and(|b| {
            b.target.static_key != target.static_key || b.target.intro != target.intro
        }) {
            return Err(Unusable::Contradictory);
        }
        if best.is_none_or(|b| b.target.version < target.version) {
            best = Some(Endpoint {
                addr,
                target,
                limit,
            })
        }
    }
    best.ok_or(Unusable::Absent)
}

pub(super) fn bind(
    first: Block<'_>,
    remote: SocketAddr,
    route: Limit,
    public: [u8; 32],
    ms: u64,
) -> Result<(Verified, Endpoint)> {
    let ri = forwarded(first, ms)?;
    let peer = endpoint(&ri, route, Some(remote))?;
    if peer.target.static_key != public {
        return Err(Error::Handshake);
    }
    Ok((ri, peer))
}

pub(crate) fn forwarded(first: Block<'_>, ms: u64) -> Result<Verified> {
    let Block::RouterInfo {
        flags,
        fragment: 1,
        data,
    } = first
    else {
        return Err(Error::Handshake);
    };
    let mut plain = [0; crate::ROUTER_INFO_MAX];
    let bytes = if flags & 2 == 0 {
        data
    } else {
        let size = router_store::inflate(data, &mut plain).map_err(|_| Error::Handshake)?;
        &plain[..size]
    };
    Verified::parse(Bytes::copy_from_slice(bytes), ms).map_err(|_| Error::Handshake)
}

#[test]
fn malformed_ssu_address_does_not_hide_a_usable_signed_peer() {
    use crate::tcp::record::I2P;
    use base64::Engine;
    use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};
    let key = I2P.encode([2; 32]);
    let intro = I2P.encode([3; 32]);
    let addresses = [
        LocalAddress {
            cost: 1,
            transport: b"SSU2",
            options: &[
                (b"host", b"192.0.2.1"),
                (b"mtu", b"bad"),
                (b"port", b"12345"),
                (b"v", b"2"),
            ],
        },
        LocalAddress {
            cost: 2,
            transport: b"SSU2",
            options: &[
                (b"host", b"192.0.2.1"),
                (b"i", intro.as_bytes()),
                (b"port", b"443"),
                (b"s", key.as_bytes()),
                (b"v", b"2"),
            ],
        },
        LocalAddress {
            cost: 3,
            transport: b"SSU2",
            options: &[(b"host", b"bad"), (b"port", b"bad"), (b"v", b"2")],
        },
    ];
    let mut buf = [0; crate::ROUTER_INFO_MAX];
    let wire = LocalRouterInfo {
        encryption_key: &[4; 32],
        padding: &[5; 32],
        published_ms: 50,
        addresses: &addresses,
        options: &[(b"netId", b"77")],
    }
    .sign(&[6; 32], &mut buf)
    .unwrap();
    let ri = Verified::parse(Bytes::copy_from_slice(wire), 50).unwrap();
    let route = Limit::route(Family::V4, 1400).unwrap();
    let addr = "192.0.2.1:443".parse().unwrap();
    assert_eq!(endpoint(&ri, route, None).unwrap().addr, addr);
    assert_eq!(
        endpoint(&ri, route, Some(addr)).unwrap().target.static_key,
        [2; 32]
    );
    assert_eq!(
        endpoint(&ri, route, Some("192.0.2.2:443".parse().unwrap())).err(),
        Some(Unusable::Elsewhere)
    );
    let v6 = Limit::route(Family::V6, 1400).unwrap();
    assert_eq!(endpoint(&ri, v6, None).err(), Some(Unusable::Absent));
}

#[test]
fn an_inbound_source_matches_its_published_host_as_ntcp2_does() {
    use crate::tcp::record::I2P;
    use base64::Engine;
    use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};
    let key = I2P.encode([2; 32]);
    let intro = I2P.encode([3; 32]);
    let signed = |host: &[u8]| {
        let addresses = [LocalAddress {
            cost: 1,
            transport: b"SSU2",
            options: &[
                (b"host", host),
                (b"i", intro.as_bytes()),
                (b"port", b"443"),
                (b"s", key.as_bytes()),
                (b"v", b"2"),
            ],
        }];
        let mut buf = [0; crate::ROUTER_INFO_MAX];
        let wire = LocalRouterInfo {
            encryption_key: &[4; 32],
            padding: &[5; 32],
            published_ms: 50,
            addresses: &addresses,
            options: &[(b"netId", b"77")],
        }
        .sign(&[6; 32], &mut buf)
        .unwrap();
        Verified::parse(Bytes::copy_from_slice(wire), 50).unwrap()
    };
    let at = |ri: &Verified, family, source: &str| {
        let route = Limit::route(family, 1400).unwrap();
        let source = source.parse().unwrap();
        endpoint(ri, route, Some(source)).map(|peer| peer.addr == source)
    };

    // IPv6: any source in the published /64 (a temporary address).
    let v6 = signed(b"2001:db8:1:2::1");
    assert_eq!(at(&v6, Family::V6, "[2001:db8:1:2::1]:443"), Ok(true));
    assert_eq!(at(&v6, Family::V6, "[2001:db8:1:2:a:b:c:d]:9000"), Ok(true));
    assert_eq!(
        at(&v6, Family::V6, "[2001:db8:1:3::1]:443"),
        Err(Unusable::Elsewhere)
    );

    // IPv4: exactly.
    let v4 = signed(b"192.0.2.1");
    assert_eq!(at(&v4, Family::V4, "192.0.2.1:9000"), Ok(true));
    assert_eq!(
        at(&v4, Family::V4, "192.0.2.2:443"),
        Err(Unusable::Elsewhere)
    );

    // A host published IPv4-mapped is its IPv4 address.
    let mapped = signed(b"::ffff:192.0.2.1");
    assert_eq!(at(&mapped, Family::V4, "192.0.2.1:443"), Ok(true));
    assert_eq!(
        at(&mapped, Family::V4, "192.0.2.2:443"),
        Err(Unusable::Elsewhere)
    );
    assert_eq!(
        at(&mapped, Family::V6, "[2001:db8:1:2::1]:443"),
        Err(Unusable::Absent)
    );
}

#[test]
fn the_shared_source_rule_takes_canonical_forms() {
    let ip = |s: &str| s.parse::<IpAddr>().unwrap();
    assert!(same_source(ip("192.0.2.1"), ip("::ffff:192.0.2.1")));
    assert!(same_source(ip("::ffff:192.0.2.1"), ip("192.0.2.1")));
    assert!(!same_source(ip("192.0.2.1"), ip("::ffff:192.0.2.2")));
    assert!(same_source(ip("2001:db8::1"), ip("2001:db8::ffff:1")));
    assert!(!same_source(ip("2001:db8::1"), ip("2001:db8:0:1::1")));
    assert!(!same_source(ip("2001:db8::1"), ip("192.0.2.1")));
}
