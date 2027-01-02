// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why an answer could not be used, one variant per cause. Each is worded
// once, here.

use std::{io, path::PathBuf, sync::Arc};

use thiserror::Error;
use tokio_rustls::rustls;

#[derive(Clone, Debug, Error)]
pub enum ResponseFault {
    // Fewer bytes than a status code. `line` is what the server sent.
    #[error("response too short: {line:?}")]
    TooShort { line: String },
    #[error("invalid status code: {prefix:?}")]
    NotACode { prefix: String },
    #[error("status code out of range: {0}")]
    CodeOutOfRange(u16),
    #[error("expected space after status code: {line:?}")]
    NoSpaceAfterCode { line: String },
    #[error("invalid UTF-8 response line: {0}")]
    NotUtf8(std::str::Utf8Error),
    #[error("response line too long")]
    LineTooLong,
    #[error("multi-line response too large")]
    BlockTooLarge,
    #[error("expected single-line response, got multi-line data")]
    BlockForLine,
    #[error("expected multi-line data, got line: {line:?}")]
    LineForBlock { line: String },
    #[error("missing BODY response line")]
    NoBodyLine,
    // A line of an article's encoding, not of the protocol.
    #[error("control line too large")]
    ControlLineTooLarge,
    #[error("article body decodes past {limit} bytes")]
    BodyPastLimit { limit: u64 },
    #[error("{0}")]
    Yenc(Arc<weaver_yenc::YencError>),
    // The transfer control handed to a lane is another server's.
    #[error("stable server id does not match transfer control")]
    OtherServersControl,
    #[error(transparent)]
    Tls(#[from] TlsFault),
}

impl ResponseFault {
    // This fault with `hide` applied to what it quotes of the server's
    // reply. The rest quotes nothing the server sent.
    pub(crate) fn with_quotes(self, hide: impl Fn(&str) -> String) -> Self {
        match self {
            Self::TooShort { line } => Self::TooShort { line: hide(&line) },
            Self::NotACode { prefix } => Self::NotACode {
                prefix: hide(&prefix),
            },
            Self::NoSpaceAfterCode { line } => Self::NoSpaceAfterCode { line: hide(&line) },
            Self::LineForBlock { line } => Self::LineForBlock { line: hide(&line) },
            Self::CodeOutOfRange(_)
            | Self::NotUtf8(_)
            | Self::LineTooLong
            | Self::BlockTooLarge
            | Self::BlockForLine
            | Self::NoBodyLine
            | Self::ControlLineTooLarge
            | Self::BodyPastLimit { .. }
            | Self::Yenc(_)
            | Self::OtherServersControl
            | Self::Tls(_) => self,
        }
    }
}

// Why TLS could not be set up toward a server.
#[derive(Clone, Debug, Error)]
pub enum TlsFault {
    // A handshake or session failure, held by a copy of the error.
    #[error("TLS error: {0}")]
    Session(rustls::Error),
    #[error("failed to read CA cert {}: {error}", .path.display())]
    CaUnreadable {
        path: PathBuf,
        error: Arc<io::Error>,
    },
    #[error("no valid certificates found in {}", .path.display())]
    CaEmpty { path: PathBuf },
    #[error("invalid CA cert: {0}")]
    CaRefused(rustls::Error),
    #[error("failed to build TLS certificate verifier: {0}")]
    Verifier(rustls::client::VerifierBuilderError),
    #[error("invalid hostname for TLS: {host}")]
    HostName { host: String },
    #[error("cannot STARTTLS on an already-TLS connection")]
    AlreadyTls,
    #[error("{}=s2n is unavailable on {}", crate::tls::TLS_BACKEND_ENV, .0.words())]
    NoS2n(S2nLess),
    #[error(
        "unsupported {} value {value:?}; expected s2n or manual-rustls",
        crate::tls::TLS_BACKEND_ENV
    )]
    UnknownBackend { value: String },
    #[error("failed to read {}: {}", crate::tls::TLS_BACKEND_ENV, .0)]
    BackendUnreadable(std::env::VarError),
    #[error(
        "{}=s2n currently requires a CA PEM path for deterministic NNTP trust",
        crate::tls::TLS_BACKEND_ENV
    )]
    S2nNeedsCa,
    #[error("failed to read s2n CA PEM {}: {error}", .path.display())]
    S2nCaUnreadable {
        path: PathBuf,
        error: Arc<io::Error>,
    },
    #[cfg(not(rustls_tls))]
    #[error("s2n TLS config failed to {step}: {error}")]
    S2nConfig {
        step: S2nStep,
        error: Arc<s2n_tls::error::Error>,
    },
    #[error("s2n TLS config failed to enable multi-record receive")]
    S2nMultiRecord,
    #[cfg(not(rustls_tls))]
    #[error("s2n TLS handshake failed: {0}")]
    S2nHandshake(Arc<s2n_tls::error::Error>),
    #[error("invalid s2n server name contains NUL: {host:?}")]
    S2nHostNul { host: String },
    #[error("blocking s2n currently requires a CA PEM path for deterministic NNTP trust")]
    BlockingS2nNeedsCa,
    #[error("failed to read blocking s2n CA PEM {}: {error}", .path.display())]
    BlockingS2nCaUnreadable {
        path: PathBuf,
        error: Arc<io::Error>,
    },
    #[error("blocking s2n CA PEM {} contains NUL", .path.display())]
    BlockingS2nCaNul { path: PathBuf },
    #[error("blocking s2n failed to allocate config")]
    S2nConfigAlloc,
    #[error("blocking s2n failed to allocate connection")]
    S2nConnectionAlloc,
    // The library's own name and words for its error, with its type and
    // number.
    #[error("blocking s2n failed to {step}: {name}: {message} (type={kind}, errno={errno})")]
    BlockingS2n {
        step: S2nStep,
        name: String,
        message: String,
        kind: i64,
        errno: i32,
    },
}

// Why a connection's bytes stopped. Carried inside an I/O error of the kind
// it is, and worded once, here.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum StreamFault {
    #[error("socket took no bytes")]
    SocketTookNothing,
    #[error("server closed during TLS handshake")]
    ClosedInHandshake,
    #[error("TLS record incomplete before read timeout")]
    RecordIncomplete,
    #[error("TLS session took no plaintext")]
    SessionTookNothing,
    #[error("s2n write returned zero")]
    S2nTookNothing,
    // `blocked` is the library's own number for what it waits on.
    #[error("blocking s2n timed out during {step}: blocked={blocked}")]
    S2nTimedOut { step: S2nStep, blocked: i64 },
    #[error("TLS read turn reached its limit without application plaintext")]
    ReadTurnSpent,
    #[error("manual TLS transport requires read_into_buf")]
    ManualRead,
    #[error("manual TLS transport requires NntpTransport::write_all")]
    ManualWrite,
    #[error("manual TLS transport requires NntpTransport::flush")]
    ManualFlush,
    #[error("manual TLS transport shutdown is handled by dropping the connection")]
    ManualShutdown,
    #[error("tunnel adapter requires blocking calls")]
    TunnelBlocks,
    #[cfg(not(rustls_tls))]
    #[error("tunnel I/O panicked")]
    TunnelPanicked,
}

impl StreamFault {
    pub(crate) fn into_io(self) -> io::Error {
        let kind = match self {
            Self::SocketTookNothing | Self::SessionTookNothing | Self::S2nTookNothing => {
                io::ErrorKind::WriteZero
            }
            Self::ClosedInHandshake => io::ErrorKind::UnexpectedEof,
            Self::RecordIncomplete | Self::S2nTimedOut { .. } => io::ErrorKind::TimedOut,
            Self::ReadTurnSpent => io::ErrorKind::InvalidData,
            Self::ManualRead | Self::ManualWrite | Self::ManualFlush | Self::ManualShutdown => {
                io::ErrorKind::Unsupported
            }
            Self::TunnelBlocks => io::ErrorKind::Other,
            #[cfg(not(rustls_tls))]
            Self::TunnelPanicked => io::ErrorKind::Other,
        };
        io::Error::new(kind, self)
    }
}

// A platform whose build carries no s2n, and the engine it carries instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S2nLess {
    Windows,
    Android32,
}

impl S2nLess {
    const fn words(self) -> &'static str {
        match self {
            Self::Windows => "Windows; rustls/aws-lc is the Windows backend",
            Self::Android32 => "32-bit Android; rustls/aws-lc is its backend",
        }
    }
}

// What was asked of s2n when it failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum S2nStep {
    #[error("disable system certs")]
    DisableSystemCerts,
    #[error("set TLS 1.3 security policy")]
    SetPolicy,
    #[error("load CA PEM")]
    LoadCa,
    #[error("build config")]
    BuildConfig,
    #[error("configure multi-record receive")]
    ConfigureMultiRecord,
    #[error("set config")]
    SetConfig,
    #[error("set server name")]
    SetServerName,
    #[error("prefer throughput")]
    PreferThroughput,
    #[error("configure receive buffering")]
    ConfigureBuffering,
    #[error("set blinding")]
    SetBlinding,
    #[error("set fd")]
    SetFd,
    #[error("set receive context")]
    SetReceiveContext,
    #[error("set send context")]
    SetSendContext,
    #[error("set receive callback")]
    SetReceiveCallback,
    #[error("set send callback")]
    SetSendCallback,
    #[error("handshake")]
    Handshake,
    #[error("recv")]
    Receive,
    #[error("send")]
    Send,
    #[error("flush")]
    Flush,
}

#[cfg(test)]
#[path = "response_fault_tests.rs"]
mod tests;
