// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use crate::peer_protocol::MessageDeserializeError;
use governor::InsufficientCapacity;
use tokio::sync::AcquireError;

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("error connecting over TCP: {0:#}")]
    TcpConnect(#[source] std::io::Error),
    #[error("error connecting over uTP: {0:#}")]
    UtpConnect(#[source] weaver_utp::Error),
    #[error("error connecting over I2P: {0:#}")]
    I2pConnect(#[source] weaver_tunnel::pipe::DialError),
    #[error("can't connect, all connection methods disabled")]
    ConnectDisabled,
    #[error("error connecting: {0}")]
    Connect(DialErrors),
    #[error("uTP disabled")]
    UtpDisabled,
    #[error("TCP connections disabled")]
    TcpDisabled,

    #[error("encryption handshake failed: {0:#}")]
    Mse(
        #[from]
        #[source]
        crate::mse::MseError,
    ),

    #[error("wrong info hash")]
    WrongInfoHash,
    #[error("a hash message from a peer that does not speak v2")]
    HashMessageFromV1Peer,
    #[error("connecting to ourselves")]
    ConnectingToOurselves,

    #[error("error writing handshake: {0:#}")]
    WriteHandshake(#[source] std::io::Error),
    #[error("error reading handshake: {0:#}")]
    ReadHandshake(#[source] std::io::Error),

    #[error("error writing: {0:#}")]
    Write(#[source] std::io::Error),
    #[error("error reading: {0:#}")]
    Read(#[source] std::io::Error),

    /// A step of making the connection, the dial or the TLS handshake on
    /// it, ran out of time.
    #[error("timeout {0}")]
    ConnectTimeout(ConnectStep),
    /// The TLS handshake of an SSL torrent's connection, part of the
    /// connect, failed.
    #[error("TLS handshake failed: {0:#}")]
    TlsConnect(#[source] std::io::Error),
    /// A step on the open connection ran out of time.
    #[error("timeout {0}")]
    Timeout(IoStep),

    #[error("peer disconnected while reading handshake")]
    PeerDisconnectedReadingHandshake,
    #[error("peer disconnected")]
    PeerDisconnected,

    #[error(transparent)]
    ProtoSerialize(#[from] crate::peer_protocol::SerializeError),

    #[error("error deserializing handshake: {0:#}")]
    DeserializeHandshake(#[source] MessageDeserializeError),
    #[error("error deserializing message: {0:#}")]
    Deserialize(
        #[from]
        #[source]
        MessageDeserializeError,
    ),

    #[error(transparent)]
    Anyhow(anyhow::Error),

    #[error("error reading chunk: {0:#}")]
    ReadChunk(#[source] anyhow::Error),

    #[error("disconnect requested")]
    Disconnect,

    #[error("disconnecting peer, reason: {0:#}")]
    DisconnectWithSource(#[source] anyhow::Error),

    #[error("bug: make_contiguous() called on a contiguous buffer; start={start} len={len}")]
    BugReadBufMakeContiguous { start: u16, len: u16 },

    #[cfg(test)]
    #[error("disconnected to simulate failure in tests")]
    TestDisconnect,

    /// A torrent of the session has no metadata: none is added without.
    #[error("bug: torrent has no metadata")]
    BugNoMetadata,

    #[error("torrent is not live")]
    TorrentIsNotLive,

    #[error("peer task is dead")]
    PeerTaskDead,

    #[error("chunk tracker empty, torrent was paused")]
    ChunkTrackerEmpty,

    #[error("rate limiting: insufficient capacity: {0:#}")]
    RateLimitInsufficientCapacity(
        #[from]
        #[source]
        InsufficientCapacity,
    ),

    #[error("semaphore closed")]
    SemaphoreAcquireError(
        #[from]
        #[source]
        AcquireError,
    ),

    #[error("bug: peer not found")]
    BugPeerNotFound,

    #[error("bug: invalid peer state")]
    BugInvalidPeerState,

    #[error("file is None, torrent was probably paused")]
    FsFileIsNone,

    #[error("session is dead")]
    SessionDestroyed,

    #[error(transparent)]
    Core(#[from] crate::core::Error),
}

/// Every attempt's error of a dial whose attempts all failed, by kind, in
/// the order they were tried. Each is written as `TCP=…` with what its
/// transport said: `TCP=connection refused uTP=connect timed out`.
#[derive(Debug)]
pub struct DialErrors(pub Vec<(crate::ConnectionKind, Error)>);

/// A step of making a connection that ran out of time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectStep {
    /// The dial, the stream's open over I2P included.
    Connecting,
    /// The TLS handshake of an SSL torrent's connection.
    TlsHandshake,
}

impl std::fmt::Display for ConnectStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Connecting => "connecting",
            Self::TlsHandshake => "TLS handshake",
        })
    }
}

/// A step on an open connection that ran out of time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoStep {
    Reading,
    Writing,
    WritingHandshake,
    /// The MSE handshake, from our offer to the peer's answer.
    EncryptionHandshake,
    WritingExtendedHandshake,
    WritingBitfield,
    WritingKeepalive,
}

impl std::fmt::Display for IoStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Reading => "reading",
            Self::Writing => "writing",
            Self::WritingHandshake => "writing handshake",
            Self::EncryptionHandshake => "encryption handshake",
            Self::WritingExtendedHandshake => "writing extended handshake",
            Self::WritingBitfield => "writing bitfield",
            Self::WritingKeepalive => "writing keepalive",
        })
    }
}

impl std::fmt::Display for DialErrors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (at, (kind, error)) in self.0.iter().enumerate() {
            if at > 0 {
                f.write_str(" ")?;
            }
            // What the transport said, without the attempt's own words.
            let said = std::error::Error::source(error).unwrap_or(error);
            write!(f, "{}={said:#}", kind.names().dial_error)?;
        }
        Ok(())
    }
}

impl Error {
    /// Our own side turned the connect away before the peer had a say: no
    /// transport was enabled, each that was refused locally, or our I2P
    /// router or the route to it failed. Such an error does not count
    /// against the peer.
    pub fn is_local_refusal(&self) -> bool {
        match self {
            Error::ConnectDisabled | Error::UtpDisabled | Error::TcpDisabled => true,
            Error::UtpConnect(utp) => utp.is_local_refusal(),
            // A cause is the far end's; none is the route's own failure.
            Error::I2pConnect(dial) => dial.dial_cause().is_none(),
            Error::TcpConnect(_)
            | Error::Connect(_)
            | Error::Mse(_)
            | Error::WrongInfoHash
            | Error::HashMessageFromV1Peer
            | Error::ConnectingToOurselves
            | Error::WriteHandshake(_)
            | Error::ReadHandshake(_)
            | Error::Write(_)
            | Error::Read(_)
            | Error::ConnectTimeout(_)
            | Error::TlsConnect(_)
            | Error::Timeout(_)
            | Error::PeerDisconnectedReadingHandshake
            | Error::PeerDisconnected
            | Error::ProtoSerialize(_)
            | Error::DeserializeHandshake(_)
            | Error::Deserialize(_)
            | Error::Anyhow(_)
            | Error::ReadChunk(_)
            | Error::Disconnect
            | Error::DisconnectWithSource(_)
            | Error::BugReadBufMakeContiguous { .. }
            | Error::BugNoMetadata
            | Error::TorrentIsNotLive
            | Error::PeerTaskDead
            | Error::ChunkTrackerEmpty
            | Error::RateLimitInsufficientCapacity(_)
            | Error::SemaphoreAcquireError(_)
            | Error::BugPeerNotFound
            | Error::BugInvalidPeerState
            | Error::FsFileIsNone
            | Error::SessionDestroyed
            | Error::Core(_) => false,
            #[cfg(test)]
            Error::TestDisconnect => false,
        }
    }

    /// Whether the connect itself failed: no transport reached the peer, the
    /// TLS handshake that is part of the connect failed, or either ran out
    /// of time. A connection that opened and then failed its BitTorrent or
    /// encryption handshake did not. libtorrent calls
    /// `peer_connection::connect_failed` only on a connect error or a
    /// connect timeout (peer_connection.cpp:4948, 6325, v2.0.15; an SSL
    /// stream's connect includes its handshake, ssl_stream.hpp:114-122,
    /// 432-447).
    pub fn is_dial_failure(&self) -> bool {
        matches!(
            self,
            Error::TcpConnect(_)
                | Error::UtpConnect(_)
                | Error::I2pConnect(_)
                | Error::Connect { .. }
                | Error::ConnectTimeout(_)
                | Error::TlsConnect(_)
        ) && !self.is_local_refusal()
    }

    /// Whether a connection that ends in this error counts against its
    /// peer: libtorrent `peer_connection::disconnect` sets `m_failed` only
    /// above `normal` severity. A connect that does not complete, timed out
    /// or refused, its TLS handshake included (`ssl_stream::async_connect`),
    /// fails (`connect_failed`, at `failure`), and so does a peer
    /// that breaks the protocol: a wrong info hash or handshake at `failure`,
    /// an encryption handshake it gets wrong at `peer_error`
    /// (`bt_peer_connection::on_receive_impl`). A transport that is open
    /// and that the peer closes, resets or leaves silent does not:
    /// `on_receive_data` and `on_send_data` close at `normal`, as do the
    /// handshake and inactivity timeouts of `second_tick`. Nor does a close
    /// we asked for, a connection to ourselves, or a connect our own side
    /// turned away.
    pub fn is_failure(&self) -> bool {
        match self {
            Error::Disconnect
            | Error::ConnectingToOurselves
            | Error::Timeout(_)
            | Error::ReadHandshake(_)
            | Error::WriteHandshake(_)
            | Error::Read(_)
            | Error::Write(_)
            | Error::PeerDisconnectedReadingHandshake
            | Error::PeerDisconnected => false,
            Error::Mse(e) => e.is_failure(),
            e => !e.is_local_refusal(),
        }
    }

    /// Whether a connection to `peer` that ended with this error counts
    /// against it: as [`Self::is_failure`] says, and also a close the peer
    /// made before its BitTorrent handshake where its kind counts one
    /// ([`Standing::handshake_close_fails`]).
    ///
    /// [`Standing::handshake_close_fails`]: crate::peer_handle::Standing::handshake_close_fails
    pub(crate) fn fails(&self, peer: crate::peer_handle::PeerHandle) -> bool {
        self.is_failure()
            || (peer.standing().handshake_close_fails
                && matches!(self, Error::PeerDisconnectedReadingHandshake))
    }
}

pub type Result<T> = core::result::Result<T, Error>;
