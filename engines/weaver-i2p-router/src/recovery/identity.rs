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
use crate::{Env, Identity, NETWORK, RouteKey, UnixSeconds, tcp::record::I2P};

const FORMAT: u32 = 1;
pub(super) const KEYS: usize = 128;

pub(super) fn prepare(
    saved: Option<Identity>,
    env: &mut impl Env,
    route: RouteKey,
    published: Option<SocketAddr>,
    now: UnixSeconds,
) -> Result<Identity> {
    let mut retained_port = None;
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
        // Auto discovery changes the advertised IP. Keep the local bind
        // that received the reachability proof, scoped to this route.
        if old.route == route {
            retained_port = Some(old.listen_port);
        }
    }
    let mut keys = Zeroizing::new(vec![0; KEYS]);
    env.fill(&mut keys);
    // Keys from a failed draw are not random: nothing is signed with them
    // and they never reach the store.
    if env.random_failed() {
        return Err(Error::Random);
    }
    let mut port = [0; 2];
    env.fill(&mut port);
    Ok(Identity {
        route,
        format_version: FORMAT,
        keys,
        listen_port: retained_port.unwrap_or(49152 | u16::from_be_bytes(port)),
        published,
        created_at: now,
        last_shutdown_at: None,
    })
}

pub(super) fn static_key(id: &Identity) -> Result<X25519> {
    X25519::new(id.keys.first_chunk().ok_or(Error::Unreadable)?).map_err(|_| Error::Key)
}

/// Derive independent SSU2 keys from the existing encrypted identity.
/// They rotate with that identity and never require a second store write.
pub(super) fn udp_keys(id: &Identity) -> Result<(X25519, [u8; 32])> {
    let material =
        weaver_i2p_proto::noise::hkdf_sha256::<64>(&[], &id.keys, b"Weaver I2P SSU2 identity v1")
            .map_err(|_| Error::Key)?;
    let [secret, intro] = material.as_chunks::<32>().0 else {
        return Err(Error::Key);
    };
    Ok((X25519::new(secret).map_err(|_| Error::Key)?, *intro))
}

// What both signed records are built from: the signing seed, the padding
// and the public keys, the transports' in the form their options carry.
struct Material<'a> {
    signing: &'a [u8; 32],
    padding: &'a [u8; 32],
    encryption: [u8; 32],
    ntcp: String,
    udp: String,
    intro: String,
}

fn material(id: &Identity) -> Result<Material<'_>> {
    let ([_, signing, padding, _], []) = id.keys.as_chunks::<32>() else {
        return Err(Error::Unreadable);
    };
    let public = |secret: &X25519| secret.public_key().map_err(|_| Error::Key);
    let (udp, intro) = udp_keys(id)?;
    Ok(Material {
        signing,
        padding,
        encryption: public(&encryption_key(id)?)?,
        ntcp: I2P.encode(public(&static_key(id)?)?),
        udp: I2P.encode(public(&udp)?),
        intro: I2P.encode(intro),
    })
}

// The SSU2 post-quantum handshake a packet of this limit carries: a single
// digit, for peers which do not parse a preference list.
fn pq(limit: Option<crate::udp::Limit>) -> &'static [u8] {
    if limit.is_some_and(|limit| limit.bytes() >= 1290) {
        b"4"
    } else {
        b"3"
    }
}

/// Outbound only. The route's last published IP is input to the identity
/// decision, never authority to advertise a reachable listener.
pub(super) fn sign(
    id: &Identity,
    published_ms: u64,
    families: &[u8],
    caps: Option<&crate::Capabilities>,
) -> Result<Bytes> {
    let Material {
        signing,
        padding,
        encryption,
        ntcp,
        udp,
        intro,
    } = material(id)?;
    let ntcp_options: &[(&[u8], &[u8])] =
        &[(b"caps", families), (b"s", ntcp.as_bytes()), (b"v", b"2")];
    let mut addresses = vec![LocalAddress {
        cost: 3,
        transport: b"NTCP2",
        options: ntcp_options,
    }];
    let limits = [crate::Family::V4, crate::Family::V6].map(|family| {
        caps.and_then(|c| c.family(family))
            .and_then(|f| f.udp_payload_max)
            .and_then(|n| crate::udp::Limit::route(family, n))
    });
    let mtu = limits.map(|v| v.map(|l| l.mtu().to_string()).unwrap_or_default());
    let options: [[(&[u8], &[u8]); 6]; 2] = std::array::from_fn(|i| {
        let family: &[u8] = if i == 0 { b"4" } else { b"6" };
        [
            (b"caps".as_slice(), family),
            (b"i", intro.as_bytes()),
            (b"mtu", mtu[i].as_bytes()),
            (b"pq", pq(limits[i])),
            (b"s", udp.as_bytes()),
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
        encryption_key: &encryption,
        padding,
        addresses: &addresses,
        options: &[
            (b"caps", b"HU"),
            (b"netId", NETWORK.to_string().as_bytes()),
            (b"router.version", crate::tunnels::ROUTER_VERSION.as_bytes()),
        ],
    }
    .sign_to_vec(signing)
    .map_err(Error::Record)?;
    Ok(Bytes::from(record))
}

pub(super) fn encryption_key(id: &Identity) -> Result<X25519> {
    X25519::new(
        id.keys
            .get(96..128)
            .and_then(|b| b.try_into().ok())
            .ok_or(Error::Unreadable)?,
    )
    .map_err(|_| Error::Key)
}

/// Publish exactly the endpoint committed for this route. Addresses
/// reported by peers never supply either host or port here.
pub(super) fn reachable(
    id: &Identity,
    published_ms: u64,
    caps: &crate::Capabilities,
    tier: u8,
) -> Result<Bytes> {
    let addr = id.published.ok_or(Error::Route)?;
    let family = crate::Family::of(&addr);
    let leg = caps
        .family(family)
        .filter(|f| f.inbound.map(|p| p.0) == Some(addr))
        .ok_or(Error::Route)?;
    if caps.route != Some(id.route) || addr.port() == 0 {
        return Err(Error::Route);
    }
    let limit = leg
        .udp_payload_max
        .and_then(|n| crate::udp::Limit::route(family, n))
        .ok_or(Error::Route)?;
    let Material {
        signing,
        padding,
        encryption,
        ntcp,
        udp,
        intro,
    } = material(id)?;
    let iv = I2P.encode(
        weaver_i2p_proto::noise::hkdf_sha256::<16>(&[], &id.keys, b"Weaver I2P NTCP2 IV v1")
            .map_err(|_| Error::Key)?
            .as_slice(),
    );
    let host = addr.ip().to_string();
    let port = addr.port().to_string();
    let mtu = limit.mtu().to_string();
    let signed = LocalRouterInfo {
        published_ms,
        encryption_key: &encryption,
        padding,
        addresses: &[
            LocalAddress {
                transport: b"NTCP2",
                cost: 3,
                options: &[
                    (b"host", host.as_bytes()),
                    (b"i", iv.as_bytes()),
                    (b"port", port.as_bytes()),
                    (b"pq", b"4"),
                    (b"s", ntcp.as_bytes()),
                    (b"v", b"2"),
                ],
            },
            LocalAddress {
                transport: b"SSU2",
                cost: 8,
                options: &[
                    (b"host", host.as_bytes()),
                    (b"i", intro.as_bytes()),
                    (b"mtu", mtu.as_bytes()),
                    (b"port", port.as_bytes()),
                    (b"pq", pq(Some(limit))),
                    (b"s", udp.as_bytes()),
                    (b"v", b"2"),
                ],
            },
        ],
        options: &[
            (b"caps", &[tier, b'R']),
            (b"netId", NETWORK.to_string().as_bytes()),
            (b"router.version", crate::tunnels::ROUTER_VERSION.as_bytes()),
        ],
    }
    .sign_to_vec(signing)
    .map_err(Error::Record)?;
    Ok(Bytes::from(signed))
}
