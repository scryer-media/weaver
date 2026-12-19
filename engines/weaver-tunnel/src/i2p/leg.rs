// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use tokio::sync::watch;
use weaver_i2p_proto::session::Capabilities;

use super::{DestHash, Destination, I2pTunnelProvider, SessionState};
use crate::{
    TunnelError,
    pipe::{DialError, Dialed, DialedStream, Inbound, InboundListener},
};

/// A local name-table miss, safe to report without the tracker URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("unknown I2P tracker name")]
pub struct UnknownTrackerName;

/// The far end of a stream an I2P leg opens.
#[derive(Clone, Copy)]
pub enum Peer<'a> {
    /// The destination whose hash this is.
    Hash(DestHash),
    /// This whole destination.
    Destination(&'a Destination),
    /// The destination the router finds for this name, an I2P host or a
    /// `.b32.i2p` name, checked by
    /// [`weaver_i2p_proto::session::check_name`] before it is looked up.
    Name(&'a str),
}

// A peer is never written: a log names its kind.
impl std::fmt::Debug for Peer<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Hash(_) => "Peer::Hash(..)",
            Self::Destination(_) => "Peer::Destination(..)",
            Self::Name(_) => "Peer::Name(..)",
        })
    }
}

/// An I2P leg as its consumer holds it: streams opened to a peer, and the
/// session's own destination listened on. Each layer of a route between
/// the consumer and the leg hands on its own handle, so what the handle
/// opens is the route's as a dialled stream is: counted where the route
/// counts it, and ended when the route lets the leg go.
///
/// A failure the router answered is [`DialError::I2p`], with its cause; a
/// failure of the route on the way to the router is the route's own.
///
/// A destination and a hash name only I2P, so they are handed to the router
/// as they are; neither is a name the route resolves.
#[async_trait::async_trait]
pub trait I2pLeg: Send + Sync {
    /// Where the session stands, as it changes.
    fn session_state(&self) -> watch::Receiver<SessionState>;
    /// What the session can do beyond streams.
    fn capabilities(&self) -> Capabilities;
    /// A known miss can be reported before the HTTP bridge turns it into
    /// a generic connect error. External routers own their own naming.
    fn check_tracker_name(&self, _host: &str) -> Result<(), UnknownTrackerName> {
        Ok(())
    }
    /// Opens a stream to `peer` at `port`.
    async fn open(&self, peer: Peer<'_>, port: u16) -> Result<Dialed, DialError>;
    /// Listens at the session's destination. Each accepted stream comes with
    /// the hash of the peer's destination.
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError>;
}

// A bare provider has no hop: what it opens is its own, and a failure is
// the router's answer or the route's below the bridge.
#[async_trait::async_trait]
impl I2pLeg for I2pTunnelProvider {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        I2pTunnelProvider::session_state(self)
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    async fn open(&self, peer: Peer<'_>, port: u16) -> Result<Dialed, DialError> {
        let stream = self.open_stream(peer, port).await?;
        let read_mark = stream.read_mark();
        Ok(Dialed {
            stream: DialedStream::Tunnel(Box::new(stream)),
            outcome: Default::default(),
            path: Default::default(),
            peer: None,
            source: None,
            setup: None,
            read_mark,
        })
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        Inbound::listen(self, 0, false).await
    }
}
