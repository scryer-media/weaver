// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A signed address can select parameters, never a route or a DNS name.

use super::{Error, Result, RouterHash};
use crate::{Capabilities, Family, ROUTER_INFO_MAX};
use base64::{
    Engine,
    alphabet::Alphabet,
    engine::general_purpose::{GeneralPurpose, PAD},
};
use std::net::{IpAddr, SocketAddr};
use weaver_i2p_proto::{
    ntcp2::Target,
    record::{RouterInfo, VerifiedRouterInfo},
};

pub(crate) const I2P: GeneralPurpose = {
    let Ok(alphabet) =
        Alphabet::new("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-~")
    else {
        panic!()
    };
    GeneralPurpose::new(&alphabet, PAD)
};

pub(crate) fn key<const N: usize>(data: Option<&[u8]>) -> Result<[u8; N]> {
    let mut buf = [0; N];
    if I2P
        .decode_slice(data.ok_or(Error::Address)?, &mut buf)
        .map_err(|_| Error::Address)?
        != N
    {
        return Err(Error::Address);
    }
    Ok(buf)
}

pub(crate) fn number<T: std::str::FromStr>(data: &[u8]) -> Result<T> {
    std::str::from_utf8(data)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or(Error::Address)
}

pub(super) fn signed(wire: &[u8], network: u8, now_ms: u64) -> Result<VerifiedRouterInfo<'_>> {
    let ri = RouterInfo::parse(wire, ROUTER_INFO_MAX)
        .and_then(RouterInfo::verify)
        .map_err(|_| Error::Signature)?;
    let props = ri.options();
    if props.get(b"netId") != Some(network.to_string().as_bytes()) {
        return Err(Error::Network);
    }
    if !crate::directory::fresh(ri.published_ms(), now_ms) {
        return Err(Error::Date);
    }
    Ok(ri)
}

fn addresses<'a>(
    ri: &VerifiedRouterInfo<'a>,
) -> impl Iterator<Item = weaver_i2p_proto::record::Mapping<'a>> + use<'a> {
    ri.addresses()
        .filter(|a| {
            matches!(a.transport, b"NTCP2" | b"NTCP")
                && a.options
                    .get(b"v")
                    .is_some_and(|v| v == b"2" || v.starts_with(b"2,"))
        })
        .map(|a| a.options)
}

#[derive(Clone, Copy)]
pub(super) struct Endpoint {
    pub addr: SocketAddr,
    pub target: Target,
}

pub(crate) fn dialable(ri: &crate::directory::Verified, caps: &Capabilities) -> bool {
    dial(&ri.view(), crate::NETWORK, caps).is_ok()
}

pub(super) fn dial(
    ri: &VerifiedRouterInfo<'_>,
    network: u8,
    caps: &Capabilities,
) -> Result<Endpoint> {
    let mut best: Option<Endpoint> = None;
    for opts in addresses(ri) {
        let (Some(host), Some(port)) = (opts.get(b"host"), opts.get(b"port")) else {
            continue;
        };
        let (Ok(host), Ok(port)) = (number(host), number(port)) else {
            continue;
        };
        let addr = SocketAddr::new(host, port);
        if addr.port() == 0 || caps.family(Family::of(&addr)).is_none() {
            continue;
        }
        let version = match opts.get(b"pq") {
            None => 2,
            Some([v @ b'3'..=b'5']) => v - b'0',
            Some(_) => continue,
        };
        let (Ok(static_key), Ok(iv)) = (key(opts.get(b"s")), key(opts.get(b"i"))) else {
            continue;
        };
        let target = Target {
            hash: *ri.hash().as_bytes(),
            static_key,
            iv,
            version,
            network,
        };
        if target.static_key[31] & 0x80 != 0 || target.static_key == [0; 32] {
            continue;
        }
        if best.is_none_or(|prev| target.version > prev.target.version) {
            best = Some(Endpoint { addr, target });
        }
    }
    best.ok_or(Error::Address)
}

pub(super) fn local(
    ri: &VerifiedRouterInfo<'_>,
    network: u8,
    caps: &Capabilities,
) -> Result<[Option<Target>; 2]> {
    let mut advertised = [false; 2];
    for addr in ri.addresses() {
        let host = addr.options.get(b"host");
        let port = addr.options.get(b"port");
        if host.is_none() && port.is_none() {
            continue;
        }
        let socket = SocketAddr::new(
            number(host.ok_or(Error::Address)?)?,
            number(port.ok_or(Error::Address)?)?,
        );
        let inbound = caps
            .family(Family::of(&socket))
            .and_then(|family| family.inbound);
        if inbound.map(|(a, _)| a) != Some(socket) {
            return Err(Error::Address);
        }
        advertised[usize::from(socket.is_ipv6())] |= addr.transport == b"NTCP2";
    }
    let mut v4 = caps.clone();
    v4.ipv6 = None;
    let mut v6 = caps.clone();
    v6.ipv4 = None;
    let target = |family| dial(ri, network, family).map(|peer| peer.target);
    Ok([
        advertised[0].then(|| target(&v4)).transpose()?,
        advertised[1].then(|| target(&v6)).transpose()?,
    ])
}

/// The Noise static key and the address we actually saw must belong to the
/// signed identity. A hidden initiator advertises its key without a host.
pub(super) fn bind(
    ri: &VerifiedRouterInfo<'_>,
    static_key: &[u8; 32],
    observed: Option<IpAddr>,
) -> Result<RouterHash> {
    let mut matched = false;
    for opts in addresses(ri) {
        let Ok(candidate) = key::<32>(opts.get(b"s")) else {
            continue;
        };
        if candidate == [0; 32] || candidate[31] & 128 != 0 {
            continue;
        }
        if let (Some(actual), Some(host)) = (observed, opts.get(b"host")) {
            let Ok(ip) = number::<IpAddr>(host) else {
                continue;
            };
            if ip.is_ipv4() == actual.is_ipv4() && ip != actual {
                return Err(Error::Address);
            }
        }
        if candidate != *static_key {
            return Err(Error::Identity);
        }
        matched = true;
    }
    matched.then(|| ri.hash()).ok_or(Error::Identity)
}

#[test]
fn malformed_ntcp_address_does_not_hide_a_usable_signed_peer() {
    use crate::{FamilyCaps, Generation, RouteKey};
    use weaver_i2p_proto::record::{LocalAddress, LocalRouterInfo};
    let key = I2P.encode([2; 32]);
    let iv = I2P.encode([3; 16]);
    let addresses = [
        LocalAddress {
            cost: 1,
            transport: b"NTCP2",
            options: &[
                (b"host", b"invalid"),
                (b"port", b"bad"),
                (b"s", key.as_bytes()),
                (b"v", b"2"),
            ],
        },
        LocalAddress {
            cost: 2,
            transport: b"NTCP2",
            options: &[
                (b"host", b"192.0.2.1"),
                (b"i", iv.as_bytes()),
                (b"port", b"443"),
                (b"s", key.as_bytes()),
                (b"v", b"2"),
            ],
        },
        LocalAddress {
            cost: 3,
            transport: b"NTCP2",
            options: &[
                (b"host", b"192.0.2.1"),
                (b"port", b"12345"),
                (b"s", b"invalid"),
                (b"v", b"2"),
            ],
        },
    ];
    let mut buf = [0; ROUTER_INFO_MAX];
    let wire = LocalRouterInfo {
        encryption_key: &[5; 32],
        padding: &[6; 32],
        published_ms: 1000,
        addresses: &addresses,
        options: &[(b"netId", b"77")],
    }
    .sign(&[7; 32], &mut buf)
    .unwrap();
    let ri = signed(wire, 77, 1000).unwrap();
    let caps = Capabilities {
        generation: Generation(1),
        route: Some(RouteKey([1; 32])),
        ipv6: None,
        ipv4: Some(FamilyCaps {
            udp_payload_max: None,
            inbound: None,
        }),
    };
    let endpoint = dial(&ri, 77, &caps).unwrap();
    assert_eq!(endpoint.addr, "192.0.2.1:443".parse().unwrap());
    assert_eq!(
        bind(&ri, &[2; 32], Some(endpoint.addr.ip())).unwrap(),
        ri.hash()
    );
    assert!(bind(&ri, &[2; 32], Some("192.0.2.2".parse().unwrap())).is_err());
}
