// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Version 1 stores four 32-byte values in order: NTCP2 secret, signing
//! seed, identity padding and router encryption secret. Keep all four,
//! including padding, stable across restarts.

use std::net::SocketAddr;

use base64::Engine;
use bytes::Bytes;
use weaver_i2p_proto::{
    noise::X25519,
    record::{LocalAddress, LocalRouterInfo},
};
use zeroize::Zeroizing;

use super::{Error, Result};
use crate::{Env, Identity, NETWORK, ROUTER_INFO_MAX, RouteKey, UnixSeconds, tcp::record::I2P};

const FORMAT: u32 = 1;
const KEYS: usize = 128;

pub(super) fn prepare(
    saved: Option<Identity>,
    env: &mut impl Env,
    route: RouteKey,
    published: Option<SocketAddr>,
    now: UnixSeconds,
) -> Result<Identity> {
    if let Some(mut old) = saved {
        // Even a route move is not permission to discard a corrupt identity.
        if old.format_version != FORMAT
            || old.keys.len() != KEYS
            || old.listen_port == 0
            || old.published.is_some_and(|addr| addr.port() == 0)
        {
            return Err(Error::Unreadable);
        }
        if old.route == route && old.published.map(|a| a.ip()) == published.map(|a| a.ip()) {
            old.published = published;
            old.last_shutdown_at = None;
            return Ok(old);
        }
    }
    let mut keys = Zeroizing::new(vec![0; KEYS]);
    env.fill(&mut keys);
    let mut port = [0; 2];
    env.fill(&mut port);
    Ok(Identity {
        route,
        format_version: FORMAT,
        keys,
        listen_port: 49152 | u16::from_be_bytes(port),
        published,
        created_at: now,
        last_shutdown_at: None,
    })
}

pub(super) fn static_key(id: &Identity) -> Result<X25519> {
    X25519::new(id.keys.first_chunk().ok_or(Error::Unreadable)?).map_err(|_| Error::Unreadable)
}

/// Derive independent SSU2 keys from the existing encrypted identity.
/// They rotate with that identity and never require a second store write.
pub(super) fn udp_keys(id: &Identity) -> Result<(X25519, [u8; 32])> {
    let material =
        weaver_i2p_proto::noise::hkdf_sha256::<64>(&[], &id.keys, b"Weaver I2P SSU2 identity v1")
            .map_err(|_| Error::Unreadable)?;
    let [secret, intro] = material.as_chunks::<32>().0 else {
        return Err(Error::Unreadable);
    };
    Ok((X25519::new(secret).map_err(|_| Error::Unreadable)?, *intro))
}

/// Outbound only. The route's last published IP is input to the identity
/// decision, never authority to advertise a reachable listener.
pub(super) fn sign(
    id: &Identity,
    published_ms: u64,
    families: &[u8],
    caps: Option<&crate::Capabilities>,
) -> Result<Bytes> {
    let (fields, []) = id.keys.as_chunks::<32>() else {
        return Err(Error::Unreadable);
    };
    let [_, signing, padding, encryption] = fields else {
        return Err(Error::Unreadable);
    };
    let public = |secret: &X25519| secret.public_key().map_err(|_| Error::Unreadable);
    let ntcp = I2P.encode(public(&static_key(id)?)?);
    let encryption_key = public(&X25519::new(encryption).map_err(|_| Error::Unreadable)?)?;
    let mut wire = [0; ROUTER_INFO_MAX];
    let ntcp_options: &[(&[u8], &[u8])] =
        &[(b"caps", families), (b"s", ntcp.as_bytes()), (b"v", b"2")];
    let mut addresses = vec![LocalAddress {
        cost: 3,
        transport: b"NTCP2",
        options: ntcp_options,
    }];
    let (udp, intro) = udp_keys(id)?;
    let intro = I2P.encode(intro);
    let key = I2P.encode(public(&udp)?);
    let limits = [crate::Family::V4, crate::Family::V6].map(|family| {
        caps.and_then(|c| c.family(family))
            .and_then(|f| f.udp_payload_max)
            .and_then(|n| crate::udp::Limit::route(family, n))
    });
    let mtu = limits.map(|v| v.map(|l| l.mtu().to_string()).unwrap_or_default());
    let options: [[(&[u8], &[u8]); 6]; 2] = std::array::from_fn(|i| {
        let family: &[u8] = if i == 0 { b"4" } else { b"6" };
        // Single digit for peers which do not parse a preference list.
        let pq: &[u8] = if limits[i].is_some_and(|v| v.bytes() >= 1290) {
            b"4"
        } else {
            b"3"
        };
        [
            (b"caps".as_slice(), family),
            (b"i", intro.as_bytes()),
            (b"mtu", mtu[i].as_bytes()),
            (b"pq", pq),
            (b"s", key.as_bytes()),
            (b"v", b"2"),
        ]
    });
    for (limit, options) in limits.iter().zip(&options) {
        if limit.is_some() {
            addresses.push(LocalAddress {
                cost: 14,
                transport: b"SSU2",
                options,
            });
        }
    }
    let record = LocalRouterInfo {
        published_ms,
        encryption_key: &encryption_key,
        padding,
        addresses: &addresses,
        options: &[
            (b"caps", b"HU"),
            (b"netId", NETWORK.to_string().as_bytes()),
            (b"router.version", b"0.9.71"),
        ],
    }
    .sign(signing, &mut wire)
    .map_err(|_| Error::Unreadable)?;
    Ok(Bytes::copy_from_slice(record))
}
