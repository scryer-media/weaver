// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
// Lifted from librqbit-utp 0.7.0 (Apache-2.0), Copyright (c) the librqbit authors.
// Modified by the Weaver authors, 2026-11-13.

use std::sync::Arc;

/// Cloned to the reader, the log line and the task of a stream that ends, so
/// what the system answered is shared.
#[derive(thiserror::Error, Debug, Clone)]
pub enum Error {
    #[error("error sending SYN: {0}")]
    ErrorSendingSyn(Arc<std::io::Error>),

    #[error("the SYN datagram was not fully accepted")]
    SynCutShort,

    #[error("all connection IDs for this endpoint and parity are reserved")]
    ConnectionIdsExhausted,

    #[error("task cancelled")]
    TaskCancelled,

    #[error("error receiving: {0}")]
    Recv(Arc<std::io::Error>),

    #[error("error sending UDP packet: {0}")]
    Send(Arc<std::io::Error>),

    #[error("ST_RESET received")]
    StResetReceived,

    #[error("remote was inactive for too long")]
    RemoteInactiveForTooLong,

    #[error(
        "bug: error filling output buffer from user_tx: too small buffer: out_buf.len() < len ({out_buf_len} < {len})"
    )]
    BugTooSmallBuffer { out_buf_len: i32, len: i32 },
    #[error(
        "bug in buffer computations: user_tx_buflen={user_tx_buflen} segmented_len={segmented_len}"
    )]
    BugInBufferComputations {
        user_tx_buflen: i32,
        segmented_len: i32,
    },
    #[error("bug: truncate_front: skipped({skipped}) != count({count})")]
    BugTruncateFront { skipped: i32, count: i32 },
    #[error("bug in assembler: slot {0} should be there")]
    BugAssemblerMissingSlot(usize),
    #[error("bug: can't enqueue next segment")]
    BugCantEnqueue,
    #[error("bug: received a packet in Closed state, we shouldn't have reached here")]
    BugRecvInClosed,
    #[error("bug: unexpected packet in SynReceived state. We should have sent the SYN-ACK first.")]
    BugUnexpectedPacketInSynReceived,
    #[error("bug: unreachable")]
    BugUnreachable,
    #[error("bug: invalid message, expected ST_DATA or ST_FIN")]
    BugInvalidMessageExpectedStDataOrFin,
    #[error("bug: offset beyond buffer bounds")]
    BugOffsetBeyondBufferBounds,
    #[error("bug: requested length exceeds buffer bounds")]
    BugRequestedLengthExceedsBufferBounds,

    #[error("ST_DATA has zero payload")]
    ZeroPayloadStData,

    #[error("serialize: too small buffer")]
    SerializeTooSmallBuffer,

    #[error("link mtu exceeds u16")]
    ValidateLinkMtuExceedsU16,
    #[error(
        "provided link_mtu ({link_mtu}) too low, not enough for even 1-byte IPv4 packets (min {min_mtu})"
    )]
    ValidateMtuTooLow { link_mtu: u16, min_mtu: u16 },

    #[error("max number of retransmissions reached")]
    MaxRetransmissionsReached,
    #[error("max syn-ack retransmissions reached")]
    MaxSynAckRetransmissionsReached,
    #[error("the remote stopped acknowledging")]
    TimedOut,
    #[error("the remote did not acknowledge the end of the stream")]
    FinUnacknowledged,
    #[error("the remote did not answer the connect")]
    ConnectTimedOut,
    #[error("the remote closed the connection in answer to the connect")]
    ConnectRefused,

    #[error("dispatcher dead")]
    DispatcherDead,

    // What a read or a write on a stream that is over answers.
    #[error("socket closed")]
    SocketClosed,
    #[error("socket died")]
    SocketDied,
    #[error("no writing after shutdown")]
    WriteAfterShutdown,
    #[error("shutdown was initiated, can't write")]
    WriterDropped,
    #[error("bug in UtpStreamReadHalf: payload is empty")]
    BugEmptyPayload,

    #[error("runtime unavailable during shutdown")]
    ShutdownWithoutRuntime,
    #[error("shutdown owner disappeared")]
    ShutdownOwnerGone,

    #[error("error registering the transport: {0}")]
    Register(Arc<std::io::Error>),
}

impl Error {
    /// The local socket turned the connect away before anything reached the
    /// remote: the remote is not at fault.
    pub fn is_local_refusal(&self) -> bool {
        matches!(
            self,
            Error::ConnectionIdsExhausted | Error::TaskCancelled | Error::DispatcherDead
        )
    }
}

pub type Result<T> = std::result::Result<T, Error>;
