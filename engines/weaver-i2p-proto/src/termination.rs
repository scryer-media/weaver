// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why a link ended: the reason byte of a Termination block. NTCP2 and
//! SSU2 share codes 0 to 17; SSU2 adds 18 to 22.

/// A Termination block's reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Termination {
    /// 0: normal close or unspecified.
    Normal,
    /// 1: termination received.
    Received,
    /// 2: idle timeout.
    Idle,
    /// 3: router shutdown.
    Shutdown,
    /// 4: data phase AEAD failure.
    DataAead,
    /// 5: incompatible options.
    Options,
    /// 6: incompatible signature type.
    SignatureType,
    /// 7: clock skew.
    ClockSkew,
    /// 8: padding violation.
    Padding,
    /// 9: AEAD framing error.
    Framing,
    /// 10: payload format error.
    Payload,
    /// 11: NTCP2 message 1, or SSU2 Session Request, error.
    Request,
    /// 12: NTCP2 message 2, or SSU2 Session Created, error.
    Created,
    /// 13: NTCP2 message 3, or SSU2 Session Confirmed, error.
    Confirmed,
    /// 14: timeout (NTCP2: intra-frame read timeout).
    Timeout,
    /// 15: router record signature verification failed.
    RecordSignature,
    /// 16: the `s` parameter missing, invalid or mismatched.
    StaticKey,
    /// 17: banned.
    Banned,
    /// 18: bad token (SSU2).
    Token,
    /// 19: connection limits (SSU2).
    Limits,
    /// 20: incompatible version (SSU2).
    Version,
    /// 21: wrong network id (SSU2).
    Network,
    /// 22: replaced by a new session (SSU2).
    Replaced,
    /// A code neither specification names.
    Unknown(u8),
}

impl Termination {
    /// Every named reason, in code order: a reason's code is its index.
    pub const NAMED: [Self; 23] = [
        Self::Normal,
        Self::Received,
        Self::Idle,
        Self::Shutdown,
        Self::DataAead,
        Self::Options,
        Self::SignatureType,
        Self::ClockSkew,
        Self::Padding,
        Self::Framing,
        Self::Payload,
        Self::Request,
        Self::Created,
        Self::Confirmed,
        Self::Timeout,
        Self::RecordSignature,
        Self::StaticKey,
        Self::Banned,
        Self::Token,
        Self::Limits,
        Self::Version,
        Self::Network,
        Self::Replaced,
    ];

    pub fn from_wire(code: u8) -> Self {
        Self::NAMED
            .get(usize::from(code))
            .copied()
            .unwrap_or(Self::Unknown(code))
    }

    pub fn wire(self) -> u8 {
        match self {
            Self::Normal => 0,
            Self::Received => 1,
            Self::Idle => 2,
            Self::Shutdown => 3,
            Self::DataAead => 4,
            Self::Options => 5,
            Self::SignatureType => 6,
            Self::ClockSkew => 7,
            Self::Padding => 8,
            Self::Framing => 9,
            Self::Payload => 10,
            Self::Request => 11,
            Self::Created => 12,
            Self::Confirmed => 13,
            Self::Timeout => 14,
            Self::RecordSignature => 15,
            Self::StaticKey => 16,
            Self::Banned => 17,
            Self::Token => 18,
            Self::Limits => 19,
            Self::Version => 20,
            Self::Network => 21,
            Self::Replaced => 22,
            Self::Unknown(code) => code,
        }
    }
}

#[test]
fn every_code_reads_back_as_itself_and_unnamed_codes_are_kept() {
    for code in 0..=u8::MAX {
        let reason = Termination::from_wire(code);
        assert_eq!(reason.wire(), code);
        assert_eq!(
            matches!(reason, Termination::Unknown(_)),
            usize::from(code) >= Termination::NAMED.len()
        );
    }
}
