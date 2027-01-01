// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::error::TunnelError;
pub use proxy_tunnels::{ED25519_ONLY_PRIVATE_KEY_MESSAGE, TunnelSpec, TunnelStream};

// Something that can carry a TCP connection to `host:port` on the far side of
// a tunnel.
//
// This is the seam a second tunnel technology plugs into. A WireGuard
// implementation (smoltcp over a userspace device) implements exactly this
// and inherits the SOCKS5 front, the registry, the lifecycle and every
// consumer without another line changing.
#[async_trait::async_trait]
pub trait TunnelProvider: Send + Sync {
    async fn prepare(&self) -> Result<(), TunnelError> {
        Ok(())
    }
    async fn retire(&self) {}
    // Retires the session unless the leg still needs it, and says whether
    // the session went. A leg whose own listeners or streams hold its
    // session answers false and keeps it, and its hop then keeps what it
    // holds for the session too.
    async fn retire_unused(&self) -> bool {
        self.retire().await;
        true
    }
    // The kind of tunnel this provider speaks, when it is one.
    fn kind(&self) -> Option<crate::metrics::TunnelKind> {
        None
    }
    fn source_address(&self) -> Option<std::net::SocketAddr> {
        None
    }
    // Why the session cannot carry a stream yet while it is still coming
    // up, for a wait that ran out on it. None while it is not coming up.
    fn unready(&self) -> Option<TunnelError> {
        None
    }
    // The I2P leg this provider is, when it is one.
    fn i2p(&self) -> Option<std::sync::Arc<dyn crate::i2p::I2pLeg>> {
        None
    }
    // Stop the owned session. Callers close their streams before awaiting this.
    async fn shutdown(&self) {}
    // Open a stream to `host:port`, resolving `host` **on the far side**.
    //
    // `host` may be a name; that is the point of a tunnel. A seedbox's
    // `localhost` must mean the seedbox.
    async fn dial(&self, host: &str, port: u16) -> Result<Box<dyn TunnelStream>, TunnelError>;

    async fn dial_observed(
        &self,
        host: &str,
        port: u16,
        _outcome: std::sync::Arc<crate::bridge::ConnectionOutcome>,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.dial(host, port).await
    }

    // As `dial_observed`, the stream's socket holding `buffers` when the
    // tunnel keeps a socket of its own for it. A tunnel that does not keeps
    // its own sizes. Such a tunnel also takes the stream's bytes from
    // `socket` once the stream is open (`StreamSocket::hold_in`), and gives
    // them back when it frees the socket; any other leaves them there.
    async fn dial_sized(
        &self,
        host: &str,
        port: u16,
        outcome: std::sync::Arc<crate::bridge::ConnectionOutcome>,
        _buffers: Option<crate::wireguard::TcpBuffers>,
        _socket: &mut crate::pipe::StreamSocket,
    ) -> Result<Box<dyn TunnelStream>, TunnelError> {
        self.dial_observed(host, port, outcome).await
    }

    // As `dial_sized`, with the stream's read mark when its bytes reach a
    // socket that takes one unchanged. A tunnel that frames or carries the
    // stream's bytes itself has none.
    async fn dial_marked(
        &self,
        host: &str,
        port: u16,
        outcome: std::sync::Arc<crate::bridge::ConnectionOutcome>,
        buffers: Option<crate::wireguard::TcpBuffers>,
        socket: &mut crate::pipe::StreamSocket,
    ) -> Result<(Box<dyn TunnelStream>, Option<crate::ReadMark>), TunnelError> {
        let stream = self
            .dial_sized(host, port, outcome, buffers, socket)
            .await?;
        Ok((stream, None))
    }

    // Short human description of where this tunnel goes, for health text and
    // tracing. Must not contain credentials.
    fn describe(&self) -> String;
}

// Where a tunnel reports what it observed.
//
// The engine cannot reach a repository (it runs on egress paths that have no
// handle to one, including a blocking plugin worker thread), so it hands
// observations to the caller, which owns the ledgers that async flows drain.
// This is the same convention the challenge-solver health path established.
pub trait TunnelObserver: Send + Sync {
    // A connection through the tunnel failed. `message` is already
    // operator-facing and free of secrets.
    fn tunnel_dial_failed(&self, proxy_config_id: &str, error: &TunnelError);

    // A connection through the tunnel succeeded.
    fn tunnel_dial_succeeded(&self, proxy_config_id: &str);

    // Trust-on-first-use: this fingerprint was learned from the first
    // successful handshake and should be persisted as the pin.
    fn host_key_pinned(&self, proxy_config_id: &str, fingerprint: &str);

    fn persisted_host_key(&self, _proxy_config_id: &str) -> Result<Option<String>, TunnelError> {
        Ok(None)
    }

    fn persist_host_key(
        &self,
        proxy_config_id: &str,
        fingerprint: &str,
    ) -> Result<(), TunnelError> {
        self.host_key_pinned(proxy_config_id, fingerprint);
        Ok(())
    }
}

// Observer that discards everything. For tests and for callers that only want
// the transport.
pub struct NoopTunnelObserver;

impl TunnelObserver for NoopTunnelObserver {
    fn tunnel_dial_failed(&self, _proxy_config_id: &str, _error: &TunnelError) {}
    fn tunnel_dial_succeeded(&self, _proxy_config_id: &str) {}
    fn host_key_pinned(&self, _proxy_config_id: &str, _fingerprint: &str) {}
}
