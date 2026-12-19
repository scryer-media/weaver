// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;

use tokio::sync::watch;

use super::{Destination, DestinationHash, I2pTunnelProvider, SessionState, provider::I2pStream};
use crate::{
    TunnelError,
    pipe::{DialError, Dialed, DialedStream, Inbound, InboundListener},
};

/// A local name-table miss, safe to report without the tracker URL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("unknown I2P tracker name")]
pub struct UnknownTrackerName;

/// An I2P leg as its consumer holds it: peers reached by destination or by
/// hash, and the session's own destination listened on. Each layer of a
/// route between the consumer and the leg hands on its own handle, so what
/// the handle opens is the route's as a dialled stream is: counted where
/// the route counts it, and ended when the route lets the leg go.
///
/// A destination and a hash name only I2P, so they are handed to the router
/// as they are; neither is a name the route resolves.
#[async_trait::async_trait]
pub trait I2pLeg: Send + Sync {
    /// Where the session stands, as it changes.
    fn session_state(&self) -> watch::Receiver<SessionState>;
    /// A known miss can be reported before the HTTP bridge turns it into
    /// a generic connect error. External routers own their own naming.
    fn check_tracker_name(&self, _host: &str) -> Result<(), UnknownTrackerName> {
        Ok(())
    }
    /// Opens a stream to `destination`.
    async fn connect(&self, destination: &Destination) -> Result<Dialed, DialError>;
    /// Opens a stream to the destination whose hash is `hash`.
    async fn connect_hash(&self, hash: DestinationHash) -> Result<Dialed, DialError>;
    /// Listens at the session's destination. Each accepted stream comes with
    /// the hash of the peer's destination.
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError>;
}

// A bare provider has no hop: what it opens is its own, and a failure is
// the destination's when the router could not reach it, else the bridge's,
// which the provider reaches through its transport.
#[async_trait::async_trait]
impl I2pLeg for I2pTunnelProvider {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        I2pTunnelProvider::session_state(self)
    }
    async fn connect(&self, destination: &Destination) -> Result<Dialed, DialError> {
        opened(self.connect_stream(destination).await)
    }
    async fn connect_hash(&self, hash: DestinationHash) -> Result<Dialed, DialError> {
        opened(self.connect_hash_stream(hash).await)
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        Inbound::listen(self, 0, false).await
    }
}

fn opened(stream: Result<I2pStream, TunnelError>) -> Result<Dialed, DialError> {
    let stream = stream.map_err(|error| match error {
        TunnelError::Dial { .. } => DialError::Destination(io::Error::other(error)),
        error => DialError::Egress(io::Error::other(error)),
    })?;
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
