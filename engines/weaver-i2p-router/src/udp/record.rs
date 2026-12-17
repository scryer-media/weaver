// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{Error, Limit, Result};
use crate::{
    Family, NETWORK,
    directory::Verified,
    tcp::record::{key, number},
};
use bytes::Bytes;
use std::net::{IpAddr, SocketAddr};
use weaver_i2p_proto::{
    router_store,
    ssu2::{handshake::Target, packet::Block},
};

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
) -> Result<Endpoint> {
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
        let addr = match opts.get(b"host") {
            Some(host) => {
                let ip: IpAddr = number(host).map_err(|_| Error::Address)?;
                if ip.is_ipv4() != (route.family == Family::V4) {
                    continue;
                }
                if let Some(actual) = observed {
                    if actual.ip() != ip {
                        return Err(Error::Address);
                    }
                    actual
                } else {
                    let port = number(opts.get(b"port").ok_or(Error::Address)?)
                        .map_err(|_| Error::Address)?;
                    SocketAddr::new(ip, port)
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
                actual
            }
        };
        if addr.port() == 0 || Family::of(&addr) != route.family {
            continue;
        }
        let limit = match opts.get(b"mtu") {
            None => route,
            Some(v) => route.peer(number(v).map_err(|_| Error::Address)?)?,
        };
        let target = Target {
            hash: *ri.hash().as_bytes(),
            network: NETWORK,
            intro: key(opts.get(b"i")).map_err(|_| Error::Address)?,
            static_key: key(opts.get(b"s")).map_err(|_| Error::Address)?,
            version: limit.version(opts.get(b"pq").unwrap_or_default()),
        };
        if target.static_key[31] & 128 != 0
            || target.static_key == [0; 32]
            || target.intro == [0; 32]
        {
            return Err(Error::Address);
        }
        if best.is_some_and(|b| {
            b.target.static_key != target.static_key || b.target.intro != target.intro
        }) {
            return Err(Error::Address);
        }
        if best.is_none_or(|b| b.target.version < target.version) {
            best = Some(Endpoint {
                addr,
                target,
                limit,
            })
        }
    }
    best.ok_or(Error::Address)
}

pub(super) fn bind(
    first: Block<'_>,
    remote: SocketAddr,
    route: Limit,
    public: [u8; 32],
    ms: u64,
) -> Result<(Verified, Endpoint)> {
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
    let ri = Verified::parse(Bytes::copy_from_slice(bytes), ms).map_err(|_| Error::Handshake)?;
    let peer = endpoint(&ri, route, Some(remote))?;
    if peer.target.static_key != public {
        return Err(Error::Handshake);
    }
    Ok((ri, peer))
}
