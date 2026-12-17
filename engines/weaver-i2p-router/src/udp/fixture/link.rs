// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Two loopback WireGuard endpoints. Configure both stacks with exactly
//! the selected IP MTU. The standard test peer fixes its stack at 1280
//! bytes including headers, too small for a 1280-byte UDP payload.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr, UdpSocket},
    sync::{Arc, Mutex},
    time::Duration,
};

use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use tokio::sync::Semaphore;
use weaver_tunnel::{
    IpCidr, NoopTunnelObserver, WireGuardSpec, WireGuardTunnelProvider,
    endpoint::{DatagramSocket, UdpSocketFactory},
    parse_key,
    pipe::{DialPath, Dialer, Naming, SessionCapacity, SessionHop},
    public_key_of,
    test_support::loopback,
};

/// The only operating system sockets are prebound by loopback test support.
/// Each factory is single-use and accepts only the other end of this pair.
struct Factory {
    to: SocketAddr,
    bound: Mutex<Option<UdpSocket>>,
}

impl UdpSocketFactory for Factory {
    fn bind(&self, peer: SocketAddr) -> io::Result<UdpSocket> {
        if peer != self.to || !peer.ip().is_loopback() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.bound
            .lock()
            .unwrap()
            .take()
            .ok_or(io::ErrorKind::AddrInUse.into())
    }
}

struct End {
    bound: UdpSocket,
    private: [u8; 32],
    addr: SocketAddr,
    inner: SocketAddr,
}

impl End {
    async fn new(host: u8) -> io::Result<Self> {
        let bound = loopback::bind_udp((Ipv4Addr::LOCALHOST, 0))
            .await?
            .into_std()?;
        let addr = bound.local_addr()?;
        let mut private = [0; 32];
        SystemRandom::new()
            .fill(&mut private)
            .map_err(|_| io::ErrorKind::Other)?;
        Ok(Self {
            bound,
            private,
            addr,
            inner: SocketAddr::from(([10, 159, 22, host], 40978)),
        })
    }

    fn session(&self, other: &Self, mtu: u16) -> io::Result<Arc<SessionHop>> {
        let id = u32::from(self.addr.port());
        let timeout = Duration::from_secs(10);
        let spec = WireGuardSpec {
            proxy_config_id: id.to_string(),
            proxy_name: "Private UDP fixture".into(),
            revision: format!("{id}@1"),
            endpoint_host: other.addr.ip().to_string(),
            endpoint_port: other.addr.port(),
            private_key: self.private,
            peer_public_key: parse_key(&public_key_of(&other.private)).map_err(io::Error::other)?,
            preshared_key: None,
            addresses: vec![IpCidr::host(self.inner.ip())],
            dns_servers: Vec::new(),
            mtu,
            persistent_keepalive: None,
            request_timeout: timeout,
            max_sockets: 16,
        };
        let factory = Factory {
            to: other.addr,
            bound: Mutex::new(Some(self.bound.try_clone()?)),
        };
        let provider = Arc::new(
            WireGuardTunnelProvider::new(spec, Arc::new(NoopTunnelObserver))
                .with_udp_factory(Arc::new(factory)),
        );
        Ok(Arc::new(SessionHop {
            id,
            inner: Arc::new(loopback::egress(id, timeout)),
            resolver: Some(provider.clone()),
            provider,
            path: DialPath {
                egress: id,
                ..Default::default()
            },
            endpoint: Some(other.addr),
            transport: None,
            timeout,
            naming: Naming::Refused("fixture has no DNS".into()),
            tunnel_dns: Vec::new(),
            forwarding: Default::default(),
            failure: Default::default(),
            sockets: Default::default(),
            activity: Default::default(),
            capacity: SessionCapacity::new(Arc::new(Semaphore::new(1))),
        }))
    }
}

pub(super) struct Link {
    pub near: Arc<dyn DatagramSocket>,
    pub far: Arc<dyn DatagramSocket>,
    pub client: SocketAddr,
    pub gateway: SocketAddr,
    _sessions: [Arc<SessionHop>; 2],
}

async fn bind(
    session: Arc<SessionHop>,
    addr: SocketAddr,
    mtu: u16,
) -> io::Result<Arc<dyn DatagramSocket>> {
    let inbound = session.inbound().ok_or(io::ErrorKind::Unsupported)?;
    let socket = inbound
        .bind_datagrams(addr.port())
        .await
        .map_err(io::Error::other)?;
    if socket.local_addr() != Some(addr) || socket.link_mtu() != Some(mtu) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(socket)
}

pub(super) async fn open(payload: u16) -> io::Result<Link> {
    let (client, gateway) = tokio::try_join!(End::new(1), End::new(2))?;
    let mtu = payload + 28;
    let left = client.session(&gateway, mtu)?;
    let right = gateway.session(&client, mtu)?;
    let (near, far) = tokio::try_join!(
        bind(left.clone(), client.inner, mtu),
        bind(right.clone(), gateway.inner, mtu),
    )?;
    Ok(Link {
        near,
        far,
        client: client.inner,
        gateway: gateway.inner,
        _sessions: [left, right],
    })
}
