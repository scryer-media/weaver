// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Evidence belongs to the leg immediately below the built-in hop.
//! Never infer a public address from an interface, a proxy server address
//! or the previous router identity.
use super::*;
use crate::proxies::{ProxyKind, ProxyProfile};
use std::{collections::HashMap, time::Duration};
use weaver_i2p_router::AddressSource;
use weaver_server_db::persistence::i2p::{Reachability, Settings};
use weaver_torrent::{SocketFactory, StreamListener, network::KernelSockets};
use weaver_tunnel::{
    TunnelError,
    egress::SocketEgress,
    endpoint::DatagramSocket,
    pipe::{DialError, DialPath, DialedStream, Egress, Inbound, LocalUdp, Resolution},
};

#[derive(Clone)]
pub struct Underlay(Kind);

#[derive(Clone)]
enum Kind {
    Direct(Arc<Egress>),
    WireGuard { mtu: u16, addresses: [bool; 2] },
    Tcp,
}

impl Underlay {
    pub fn for_path(
        bottom: &Arc<Egress>,
        prefix: &[u32],
        profiles: &HashMap<u32, ProxyProfile>,
    ) -> Self {
        let Some(exit) = prefix.last() else {
            return Self(Kind::Direct(bottom.clone()));
        };
        let Some(profile) = profiles
            .get(exit)
            .filter(|p| p.enabled && p.kind == ProxyKind::WireGuard)
        else {
            return Self(Kind::Tcp);
        };
        Self::wireguard(profile.mtu, &profile.tunnel_addresses)
    }

    pub(super) fn wireguard(mtu: u16, configured: &[String]) -> Self {
        let mut addresses = [false; 2];
        for cidr in configured {
            let ip = cidr.split_once('/').map_or(cidr.as_str(), |(ip, _)| ip);
            if let Ok(ip) = ip.parse::<IpAddr>()
                && !ip.is_unspecified()
                && !ip.is_multicast()
            {
                addresses[usize::from(ip.is_ipv6())] = true;
            }
        }
        Self(Kind::WireGuard { mtu, addresses })
    }
}

pub(super) fn policy(
    settings: &Settings,
    key: RouteKey,
    forwarding: Option<PortForwarding>,
) -> io::Result<Option<(SocketAddr, AddressSource)>> {
    let Some(relay) = settings.router.relay else {
        return Ok(None);
    };
    let (owner, addr) = settings.public_endpoint.ok_or_else(down)?;
    if owner != key
        || !public_endpoint(addr)
        || Family::of(&addr) != relay.family
        || settings.reachability == Reachability::Firewalled
    {
        return Err(down());
    }
    let source = match forwarding {
        None if settings.listen_port.is_none_or(|p| p == addr.port()) => AddressSource::Configured,
        Some(PortForwarding::Fixed(port)) if port == addr.port() => AddressSource::Forwarded,
        _ => return Err(down()),
    };
    Ok(Some((addr, source)))
}

fn family_caps(
    enabled: bool,
    family: Family,
    mtu: Option<u16>,
    endpoint: Option<(SocketAddr, AddressSource)>,
) -> Option<FamilyCaps> {
    enabled.then(|| FamilyCaps {
        udp_payload_max: mtu.and_then(|n| payload(family, n)),
        inbound: endpoint.filter(|(addr, _)| Family::of(addr) == family),
    })
}

impl Sockets {
    /// Only on demand for a saved route. Direct evidence comes from its own
    /// device(s). A carried tunnel may be smaller than its profile, so keep
    /// each actual tunnel socket and use its lower, effective MTU.
    pub async fn saved(
        inner: Arc<dyn Dialer>,
        key: RouteKey,
        generation: Generation,
        underlay: &Underlay,
        settings: &Settings,
    ) -> io::Result<Arc<Self>> {
        settings.validate()?;
        let mut enabled = [settings.router.ipv4, settings.router.ipv6];
        let (leg, endpoint, mtu): (Arc<dyn Dialer>, _, _) = match &underlay.0 {
            Kind::Direct(egress) => {
                if !Arc::ptr_eq(&inner, &(egress.clone() as Arc<dyn Dialer>)) {
                    return Err(down());
                }
                let binding = egress.binding().clone();
                let (mtu, supported) = tokio::task::spawn_blocking(move || {
                    let mtu = binding.link_mtu().unwrap_or_default();
                    (
                        mtu,
                        [
                            binding.supports_address([0; 4].into()),
                            binding.supports_address([0; 16].into()),
                        ],
                    )
                })
                .await
                .map_err(|_| down())?;
                for i in 0..2 {
                    enabled[i] &= supported[i];
                }
                let endpoint = policy(settings, key, None)?;
                (
                    Arc::new(Direct {
                        egress: egress.clone(),
                        address: endpoint.map(|x| x.0),
                    }),
                    endpoint,
                    mtu,
                )
            }
            Kind::WireGuard { mtu, addresses } => {
                for i in 0..2 {
                    enabled[i] &= addresses[i];
                }
                let forwarding = inner.clone().inbound().ok_or_else(down)?.forwarding();
                if inner.clone().datagrams().is_none() {
                    return Err(down());
                }
                (
                    inner,
                    policy(settings, key, Some(forwarding))?,
                    [Some(*mtu); 2],
                )
            }
            Kind::Tcp => {
                if settings.router.relay.is_some() {
                    return Err(down());
                }
                (inner, None, [None; 2])
            }
        };
        let sockets = Self::new(
            leg,
            key,
            generation,
            family_caps(enabled[0], Family::V4, mtu[0], endpoint),
            family_caps(enabled[1], Family::V6, mtu[1], endpoint),
        );
        sockets.check()?;
        if matches!(underlay.0, Kind::WireGuard { .. }) {
            sockets.prepare_tunnel().await?;
        }
        if let Some((addr, _)) = endpoint
            && !sockets
                .caps
                .borrow()
                .family(Family::of(&addr))
                .is_some_and(|c| c.udp_payload_max.is_some() && c.inbound == endpoint)
        {
            return Err(down());
        }
        Ok(sockets)
    }

    async fn prepare_tunnel(&self) -> io::Result<()> {
        let provider = self.leg.clone().inbound().ok_or_else(down)?;
        let mut caps = self.caps.borrow().clone();
        for (index, (family, caps)) in [(Family::V4, &mut caps.ipv4), (Family::V6, &mut caps.ipv6)]
            .into_iter()
            .enumerate()
        {
            let Some(caps) = caps else { continue };
            let Some(max) = caps.udp_payload_max.take() else {
                continue;
            };
            let port = caps.inbound.map_or(0, |(addr, _)| addr.port());
            let Ok(socket) = provider.bind_datagrams(port).await else {
                continue;
            };
            let Some(local) = socket.local_addr() else {
                continue;
            };
            if socket.is_closed()
                || Family::of(&local) != family
                || (port != 0 && local.port() != port)
            {
                continue;
            }
            let Some(actual) = socket.link_mtu().and_then(|m| payload(family, m)) else {
                continue;
            };
            caps.udp_payload_max = Some(max.min(actual));
            self.prepared.lock().expect("pending router datagrams")[index] = Some(socket);
        }
        self.caps.send_replace(caps);
        Ok(())
    }
}

// This adapter exists only for a concrete saved egress. Revocable wraps
// its listener and accepted streams exactly as it does a tunnel's.
struct Direct {
    egress: Arc<Egress>,
    address: Option<SocketAddr>,
}

#[async_trait::async_trait]
impl Dialer for Direct {
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        self.egress.resolve(host).await
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        self.egress.dial(target).await
    }
    fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
        self.address.map(|_| self as Arc<dyn Inbound>)
    }
    fn bind_local_udp(&self, addr: SocketAddr) -> Option<io::Result<LocalUdp>> {
        self.egress.bind_local_udp(addr)
    }
    fn describe(&self) -> String {
        "router egress".into()
    }
    fn budget(&self) -> Duration {
        self.egress.budget()
    }
}

fn refused() -> TunnelError {
    TunnelError::Engine("router listener unavailable".into())
}
#[async_trait::async_trait]
impl Inbound for Direct {
    fn forwarding(&self) -> PortForwarding {
        PortForwarding::None
    }
    async fn listen(
        &self,
        port: u16,
        forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError> {
        let addr = self
            .address
            .filter(|a| a.port() == port && !forwarded)
            .ok_or_else(refused)?;
        let binding = self.egress.binding().clone();
        let (sockets, local) = tokio::task::spawn_blocking(move || {
            let (device, ip) = match &binding {
                SocketEgress::SourceAddress(source) => (None, *source),
                SocketEgress::System | SocketEgress::Interface(_) => {
                    let device = if let SocketEgress::Interface(name) = &binding {
                        Some(name.as_str())
                    } else {
                        None
                    };
                    // Avoid a second IPv4 listener when a device is bound
                    // on IPv6. An explicit IPv6 address must be local.
                    let ip = if addr.is_ipv4() {
                        IpAddr::from([0; 4])
                    } else {
                        addr.ip()
                    };
                    (device, ip)
                }
            };
            KernelSockets::new(device).map(|s| (s, SocketAddr::new(ip, port)))
        })
        .await
        .map_err(|_| refused())?
        .map_err(|_| refused())?;
        let socket = sockets.listen_tcp(local).await.map_err(|_| refused())?;
        Ok(Box::new(DirectListener {
            socket,
            id: self.egress.id(),
        }))
    }
    async fn bind_datagrams(&self, _: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        Err(refused())
    }
}

struct DirectListener {
    socket: Box<dyn StreamListener>,
    id: u32,
}
#[async_trait::async_trait]
impl InboundListener for DirectListener {
    fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr()
    }
    async fn accept(&self) -> Result<Dialed, TunnelError> {
        let (peer, read, write) = self.socket.accept().await.map_err(|_| refused())?;
        Ok(Dialed {
            stream: DialedStream::Tunnel(Box::new(tokio::io::join(read, write))),
            peer: Some(peer),
            source: Some(self.local_addr()),
            outcome: Arc::default(),
            setup: None,
            path: DialPath {
                egress: self.id,
                ..Default::default()
            },
        })
    }
}
