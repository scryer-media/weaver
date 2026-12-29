// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Weaver adapters for shared tunnels and consumer routing.
//
// SSH, WireGuard and HTTP/3 protocols live in the Git-pinned `proxy-tunnels` crate.
// This crate adapts persisted host-key trust and consumer outcomes, implements
// HTTP CONNECT/SOCKS5 upstream transports and routed DNS, and supplies owned
// revocable streams. NNTP uses direct in-process I/O; RSS uses authenticated
// loopback SOCKS bridges. The server owns policy, persistence and the runtime.

pub mod bridge;
pub mod direct;
pub mod dns;
pub mod egress;
pub mod endpoint_names;
pub mod fault;
mod front;
mod hyper_io;
pub mod i2p;
pub mod metrics;
pub mod pipe;
pub use pipe::Skip;
pub mod resolution;
pub mod revocation;
pub mod send_buffer;
pub use proxy_tunnels::endpoint;
mod error;
#[path = "shared_http3.rs"]
mod http3;
mod provider;
mod shared;
pub mod socks5;
#[path = "shared_ssh.rs"]
mod ssh;
pub mod transport;
pub mod udp_batch;
#[path = "shared_wireguard.rs"]
pub mod wireguard;

#[cfg(any(test, feature = "test-support"))]
#[path = "shared_test_support.rs"]
mod fixtures;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    pub use crate::fixtures::*;
    // A SAM bridge in process, for I2P legs.
    pub use crate::i2p::fixture as sam;
    #[cfg(feature = "test-support")]
    #[path = "http_client.rs"]
    pub mod http_client;
    #[cfg(feature = "test-support")]
    pub use http_client::system_dialer;
}

pub use error::{
    AuthCause, ChannelRefusal, ConfigFault, ConnectCause, DestinationWait, DialCause, EngineFault,
    HopFault, HostFault, Http3Cause, NameFault, ProxyProtocol, SessionFault, TunnelError,
    WireGuardCause,
};
pub use http3::{Http3ProxyCredentials, Http3TunnelProvider, Http3TunnelSpec};
pub use provider::{
    ED25519_ONLY_PRIVATE_KEY_MESSAGE, NoopTunnelObserver, TunnelObserver, TunnelProvider,
    TunnelSpec, TunnelStream,
};
pub use proxy_tunnels::{ReadMark, marked};
pub use ssh::{SshTunnelProvider, validate_private_key};
pub use wireguard::{
    DEFAULT_WIREGUARD_KEEPALIVE, DEFAULT_WIREGUARD_MTU, IpCidr, MAX_WIREGUARD_MTU,
    MIN_WIREGUARD_MTU, WIREGUARD_KEY_MESSAGE, WgStack, WgTcpStream, WgUdpSocket, WireGuardSpec,
    WireGuardTunnelProvider, parse_key, public_key_of, validate_wireguard_keys,
};
