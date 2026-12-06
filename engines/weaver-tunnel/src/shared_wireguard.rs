// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::shared::Observer;
use crate::{TunnelError, TunnelObserver, TunnelProvider, TunnelStream};
pub use proxy_tunnels::wireguard::*;
use std::sync::Arc;

// The key pair a WireGuard tunnel handshakes with: its own public key and its
// peer's. A server keeps one session, and one endpoint, per peer key, so two
// tunnels with one identity contend for a single session at that server.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct WireGuardIdentity {
    own: String,
    peer: [u8; 32],
}

impl WireGuardIdentity {
    pub fn of(spec: &WireGuardSpec) -> Self {
        Self {
            own: spec.public_key(),
            peer: spec.peer_public_key,
        }
    }
}

// A tunnel is brought up on a task of its own, shared by every dial waiting
// for it. What it looks up and dials on the way is the starting dial's: it
// is answered by that dial's names and noted in that dial's recording. Called
// on the starting dial's task.
fn in_the_dials_scope(work: BringUpWork) -> BringUpWork {
    let names = crate::pipe::Names::current();
    let recording = crate::resolution::record::Recording::current();
    Box::pin(async move {
        let work = crate::pipe::Names::scope(names, work);
        match recording {
            Some(recording) => recording.scope(work).await,
            None => work.await,
        }
    })
}

pub struct WireGuardTunnelProvider(
    pub(crate) proxy_tunnels::WireGuardTunnelProvider,
    WireGuardIdentity,
);

impl WireGuardTunnelProvider {
    pub fn with_udp_factory(self, factory: Arc<dyn crate::endpoint::UdpSocketFactory>) -> Self {
        Self(self.0.with_udp_factory(factory), self.1)
    }
    // Carry this tunnel's packets through `transport` instead of an OS
    // socket, such as a WireGuard session beneath it.
    pub fn with_datagram_transport(
        self,
        transport: Arc<dyn crate::endpoint::DatagramTransport>,
    ) -> Self {
        Self(self.0.with_datagram_transport(transport), self.1)
    }
    // Resolve an endpoint written as a name with `resolver`.
    pub fn with_endpoint_resolver(
        self,
        resolver: Arc<dyn crate::endpoint::EndpointResolver>,
    ) -> Self {
        Self(self.0.with_endpoint_resolver(resolver), self.1)
    }
    // A diagnostic tap: the headers of every packet inside the tunnel, in
    // both directions, go to a pcap file at `path`. No TCP payload is
    // written; the addresses of both ends of every flow are.
    pub fn with_packet_capture(self, path: std::path::PathBuf) -> Self {
        Self(self.0.with_packet_capture(path), self.1)
    }
    // A tunnel resolves an endpoint written as a name only through the
    // resolver it is given, or the tunnel beneath it carries the lookup.
    // Without either it refuses the name: nothing here falls back to the
    // host's own DNS.
    pub fn new(spec: WireGuardSpec, observer: Arc<dyn TunnelObserver>) -> Self {
        let identity = WireGuardIdentity::of(&spec);
        Self(
            proxy_tunnels::WireGuardTunnelProvider::new(spec, Arc::new(Observer(observer, None)))
                .with_download_tuning()
                .with_tcp_memory(crate::pipe::tcp_memory())
                .with_bring_up_scope(Arc::new(in_the_dials_scope)),
            identity,
        )
    }
    pub fn identity(&self) -> &WireGuardIdentity {
        &self.1
    }
    // Accept stream connections on `port` inside the tunnel, bringing it up
    // first; 0 takes a free port.
    pub async fn listen(&self, port: u16, backlog: usize) -> Result<WgTcpListener, TunnelError> {
        self.0.listen(port, backlog).await
    }
    // Whether the live tunnel that is current now holds a listener on `port`.
    pub async fn listens_on(&self, port: u16) -> bool {
        self.0.listens_on(port).await
    }
    pub async fn resolve_host(&self, host: &str) -> Result<Vec<std::net::IpAddr>, TunnelError> {
        self.0.resolve_host(host).await
    }
}

#[async_trait::async_trait]
impl TunnelProvider for WireGuardTunnelProvider {
    async fn prepare(&self) -> Result<(), TunnelError> {
        proxy_tunnels::TunnelProvider::prepare(&self.0).await
    }
    async fn retire(&self) {
        proxy_tunnels::TunnelProvider::retire(&self.0).await;
    }
    fn kind(&self) -> Option<crate::metrics::TunnelKind> {
        Some(crate::metrics::TunnelKind::WireGuard)
    }
    fn source_address(&self) -> Option<std::net::SocketAddr> {
        proxy_tunnels::TunnelProvider::source_address(&self.0)
    }
    async fn shutdown(&self) {
        proxy_tunnels::TunnelProvider::shutdown(&self.0).await;
    }
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError> {
        proxy_tunnels::TunnelProvider::dial(&self.0, host, port).await
    }
    // Each stream is a TCP socket on the tunnel's own stack, so it takes the
    // sizes it asks for, or the tunnel's own, and the tunnel holds its bytes
    // until it frees the socket. A dial that fails frees its socket before
    // it returns, and leaves the bytes with the caller.
    async fn dial_sized(
        &self,
        host: &str,
        port: u16,
        _outcome: Arc<crate::bridge::ConnectionOutcome>,
        buffers: Option<TcpBuffers>,
        socket: &mut crate::pipe::StreamSocket,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        // The tunnel is built with download tuning, so its own sizes are the
        // tuned ones.
        let buffers = buffers.unwrap_or(crate::pipe::tuned_buffers());
        let stream = self.0.dial_with(host, port, buffers).await?;
        socket.hold_in(&stream);
        Ok(Box::new(stream))
    }
    fn describe(&self) -> String {
        proxy_tunnels::TunnelProvider::describe(&self.0)
    }
}
