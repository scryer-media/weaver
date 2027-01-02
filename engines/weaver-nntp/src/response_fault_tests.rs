// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::NntpError;

// What an operator reads for a fault, whole.
fn said(fault: impl Into<NntpError>) -> String {
    let error: NntpError = fault.into();
    error.to_string()
}

#[test]
fn a_fault_of_a_reply_says_its_cause() {
    let line = || "4 \"x\"".to_owned();
    for (fault, words) in [
        (
            ResponseFault::TooShort { line: line() },
            r#"malformed response: response too short: "4 \"x\"""#,
        ),
        (
            ResponseFault::NotACode {
                prefix: "abc".into(),
            },
            r#"malformed response: invalid status code: "abc""#,
        ),
        (
            ResponseFault::CodeOutOfRange(999),
            "malformed response: status code out of range: 999",
        ),
        (
            ResponseFault::NoSpaceAfterCode { line: line() },
            r#"malformed response: expected space after status code: "4 \"x\"""#,
        ),
        (
            ResponseFault::LineTooLong,
            "malformed response: response line too long",
        ),
        (
            ResponseFault::BlockTooLarge,
            "malformed response: multi-line response too large",
        ),
        (
            ResponseFault::BlockForLine,
            "malformed response: expected single-line response, got multi-line data",
        ),
        (
            ResponseFault::LineForBlock { line: line() },
            r#"malformed response: expected multi-line data, got line: "4 \"x\"""#,
        ),
        (
            ResponseFault::NoBodyLine,
            "malformed response: missing BODY response line",
        ),
        (
            ResponseFault::ControlLineTooLarge,
            "malformed response: control line too large",
        ),
        (
            ResponseFault::BodyPastLimit { limit: 4096 },
            "malformed response: article body decodes past 4096 bytes",
        ),
        (
            ResponseFault::Yenc(Arc::new(weaver_yenc::YencError::MissingHeader)),
            "malformed response: missing =ybegin header",
        ),
        (
            ResponseFault::OtherServersControl,
            "malformed response: stable server id does not match transfer control",
        ),
    ] {
        assert_eq!(said(fault), words);
    }
}

#[test]
fn a_tls_fault_says_its_cause() {
    let path = || PathBuf::from("/ca.pem");
    let unread = || Arc::new(io::Error::other("denied"));
    for (fault, words) in [
        (
            TlsFault::Session(rustls::Error::HandshakeNotComplete),
            "malformed response: TLS error: handshake not complete",
        ),
        (
            TlsFault::CaUnreadable {
                path: path(),
                error: unread(),
            },
            "malformed response: failed to read CA cert /ca.pem: denied",
        ),
        (
            TlsFault::CaEmpty { path: path() },
            "malformed response: no valid certificates found in /ca.pem",
        ),
        (
            TlsFault::HostName { host: "a b".into() },
            "malformed response: invalid hostname for TLS: a b",
        ),
        (
            TlsFault::AlreadyTls,
            "malformed response: cannot STARTTLS on an already-TLS connection",
        ),
        (
            TlsFault::NoS2n(S2nLess::Windows),
            "malformed response: WEAVER_NNTP_TLS_BACKEND=s2n is unavailable on Windows; rustls/aws-lc is the Windows backend",
        ),
        (
            TlsFault::NoS2n(S2nLess::Android32),
            "malformed response: WEAVER_NNTP_TLS_BACKEND=s2n is unavailable on 32-bit Android; rustls/aws-lc is its backend",
        ),
        (
            TlsFault::UnknownBackend {
                value: "other".into(),
            },
            "malformed response: unsupported WEAVER_NNTP_TLS_BACKEND value \"other\"; expected s2n or manual-rustls",
        ),
        (
            TlsFault::S2nNeedsCa,
            "malformed response: WEAVER_NNTP_TLS_BACKEND=s2n currently requires a CA PEM path for deterministic NNTP trust",
        ),
        (
            TlsFault::BlockingS2nNeedsCa,
            "malformed response: blocking s2n currently requires a CA PEM path for deterministic NNTP trust",
        ),
        (
            TlsFault::S2nMultiRecord,
            "malformed response: s2n TLS config failed to enable multi-record receive",
        ),
        (
            TlsFault::BlockingS2n {
                step: S2nStep::Handshake,
                name: "S2N_ERR".into(),
                message: "bad".into(),
                kind: 4,
                errno: 7,
            },
            "malformed response: blocking s2n failed to handshake: S2N_ERR: bad (type=4, errno=7)",
        ),
    ] {
        assert_eq!(said(fault), words);
    }
}

#[test]
fn a_reply_quoted_by_a_fault_is_rewritten_and_the_faults_own_words_are_not() {
    let hide = |quoted: &str| quoted.replace("line", "***");
    let fault = ResponseFault::LineForBlock {
        line: "4 line".into(),
    }
    .with_quotes(hide);
    assert_eq!(
        fault.to_string(),
        r#"expected multi-line data, got line: "4 ***""#
    );
    assert_eq!(
        ResponseFault::LineTooLong.with_quotes(hide).to_string(),
        "response line too long"
    );
}

// A caller goes by the kind, and a log reads the words.
#[test]
fn a_stream_fault_keeps_its_kind_and_words() {
    for (fault, kind, words) in [
        (
            StreamFault::SocketTookNothing,
            io::ErrorKind::WriteZero,
            "socket took no bytes",
        ),
        (
            StreamFault::ClosedInHandshake,
            io::ErrorKind::UnexpectedEof,
            "server closed during TLS handshake",
        ),
        (
            StreamFault::RecordIncomplete,
            io::ErrorKind::TimedOut,
            "TLS record incomplete before read timeout",
        ),
        (
            StreamFault::SessionTookNothing,
            io::ErrorKind::WriteZero,
            "TLS session took no plaintext",
        ),
        (
            StreamFault::S2nTookNothing,
            io::ErrorKind::WriteZero,
            "s2n write returned zero",
        ),
        (
            StreamFault::S2nTimedOut {
                step: S2nStep::Receive,
                blocked: 1,
            },
            io::ErrorKind::TimedOut,
            "blocking s2n timed out during recv: blocked=1",
        ),
        (
            StreamFault::ReadTurnSpent,
            io::ErrorKind::InvalidData,
            "TLS read turn reached its limit without application plaintext",
        ),
        (
            StreamFault::ManualRead,
            io::ErrorKind::Unsupported,
            "manual TLS transport requires read_into_buf",
        ),
        (
            StreamFault::ManualWrite,
            io::ErrorKind::Unsupported,
            "manual TLS transport requires NntpTransport::write_all",
        ),
        (
            StreamFault::ManualFlush,
            io::ErrorKind::Unsupported,
            "manual TLS transport requires NntpTransport::flush",
        ),
        (
            StreamFault::ManualShutdown,
            io::ErrorKind::Unsupported,
            "manual TLS transport shutdown is handled by dropping the connection",
        ),
        (
            StreamFault::TunnelBlocks,
            io::ErrorKind::Other,
            "tunnel adapter requires blocking calls",
        ),
    ] {
        let error = fault.into_io();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.to_string(), words);
    }
}
