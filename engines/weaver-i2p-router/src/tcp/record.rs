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
    if now_ms
        .checked_sub(ri.published_ms())
        .is_none_or(|age| age > 30 * 86400 * 1000)
    {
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
        let addr = SocketAddr::new(number(host)?, number(port)?);
        if addr.port() == 0 || caps.family(Family::of(&addr)).is_none() {
            continue;
        }
        let version = match opts.get(b"pq") {
            None => 2,
            Some([v @ b'3'..=b'5']) => v - b'0',
            Some(_) => continue,
        };
        let target = Target {
            hash: *ri.hash().as_bytes(),
            static_key: key(opts.get(b"s"))?,
            iv: key(opts.get(b"i"))?,
            version,
            network,
        };
        if target.static_key[31] & 0x80 != 0 || target.static_key == [0; 32] {
            return Err(Error::Address);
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
        if key::<32>(opts.get(b"s"))? != *static_key {
            return Err(Error::Identity);
        }
        if let (Some(actual), Some(host)) = (observed, opts.get(b"host")) {
            let ip: IpAddr = number(host)?;
            if ip.is_ipv4() == actual.is_ipv4() && ip != actual {
                return Err(Error::Address);
            }
        }
        matched = true;
    }
    matched.then(|| ri.hash()).ok_or(Error::Identity)
}
