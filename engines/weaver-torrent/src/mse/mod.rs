// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

//! Message stream encryption (also called protocol encryption): the
//! Diffie-Hellman key exchange and RC4 stream that peers wrap the BitTorrent
//! peer protocol in.
//!
//! The exchange, initiator A and responder B:
//!
//! 1. A->B: Ya, PadA
//! 2. B->A: Yb, PadB
//! 3. A->B: HASH('req1', S), HASH('req2', SKEY) xor HASH('req3', S),
//!    ENCRYPT(VC, crypto_provide, len(PadC), PadC, len(IA)), ENCRYPT(IA)
//! 4. B->A: ENCRYPT(VC, crypto_select, len(PadD), PadD), ENCRYPT2(payload stream)
//! 5. A->B: ENCRYPT2(payload stream)
//!
//! Y is a 768-bit public key, S the shared secret, SKEY the info hash, VC eight
//! zero bytes, HASH is SHA-1. ENCRYPT is RC4 keyed with HASH('keyA', S, SKEY)
//! from A to B and HASH('keyB', S, SKEY) from B to A, the first 1024 bytes of
//! keystream discarded. ENCRYPT2 is that same RC4 stream when crypto_select is
//! RC4, and nothing when it is the plaintext method. IA carries the
//! initiator's BitTorrent handshake.
//!
//! The responder picks the method, and the payload after the handshake goes
//! as the torrent's policy says:
//!
//! - [`EncryptionPolicy::Allow`]: plaintext wherever both sides allow it,
//!   RC4 only when the peer offers or selects RC4 alone.
//! - [`EncryptionPolicy::Prefer`]: RC4 wherever both sides allow it,
//!   plaintext only when the peer offers or selects plaintext alone
//!   (libtorrent `prefer_rc4`).
//! - [`EncryptionPolicy::Require`]: RC4 always.
//!
//! Weaver as initiator offers every method its policy allows and takes the
//! one the responder picks, masked with those it offered: a pick of both
//! methods is RC4 under [`EncryptionPolicy::Prefer`], by the operator's
//! ruling, where libtorrent's initiator runs plaintext, and plaintext under
//! [`EncryptionPolicy::Allow`], as libtorrent's (see `accept_select`).

mod dh;
mod rc4;
mod stream;

use std::time::Duration;

use crate::core::hash_id::Id20;
use crate::sha1w::{ISha1, Sha1};
use rand::RngExt;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite},
    vectored_traits::AsyncReadVectoredIntoCompat,
};

pub(crate) use rc4::Rc4;
use stream::DecryptingReader;
#[cfg(test)]
pub(crate) use stream::DecryptingReader as TestDecryptingReader;
pub(crate) use stream::Outbound;

/// Whether peer connections use message stream encryption.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum EncryptionPolicy {
    /// Plain BitTorrent connections only; incoming encrypted handshakes are dropped.
    #[default]
    Disabled,
    /// Outgoing: each connection to a peer tries the handshake the peer last
    /// completed one with; a peer with none is tried plain first, unless
    /// peer exchange named it reached encrypted. One that fails makes the
    /// next connection try the other (libtorrent `pe_enabled`). Incoming:
    /// accept encrypted and plaintext.
    ///
    /// An encrypted handshake offers or accepts both payload methods, and
    /// plaintext wins whenever both sides allow it: the payload after the
    /// handshake is RC4-encrypted only when the peer offers or selects RC4
    /// alone.
    Allow,
    /// As [`Self::Allow`], except that a peer with no handshake completed is
    /// tried encrypted first, and the plain handshake follows at once when
    /// that one does not complete; from then on the peer is tried with the
    /// handshake it last completed one with. Incoming: accept encrypted and
    /// plaintext.
    ///
    /// An encrypted handshake offers or accepts both payload methods, and
    /// RC4 wins whenever both sides allow it: the payload after the
    /// handshake is plaintext only when the peer offers or selects plaintext
    /// alone (libtorrent `prefer_rc4`). Announces say what they say under
    /// [`Self::Allow`].
    Prefer,
    /// Every connection uses the encrypted handshake and an RC4-encrypted
    /// payload; a plain BitTorrent handshake and the plaintext payload method
    /// are never sent or accepted.
    Require,
}

impl EncryptionPolicy {
    /// Whether a connection whose handshake went as `encryption` is one
    /// this policy keeps.
    pub fn allows(self, encryption: Encryption) -> bool {
        match self {
            EncryptionPolicy::Disabled => encryption == Encryption::None,
            EncryptionPolicy::Allow | EncryptionPolicy::Prefer => true,
            EncryptionPolicy::Require => encryption == Encryption::Rc4,
        }
    }

    /// Whether RC4 wins over plaintext when both sides allow both
    /// (libtorrent `prefer_rc4`).
    pub(crate) fn prefers_rc4(self) -> bool {
        match self {
            EncryptionPolicy::Prefer => true,
            EncryptionPolicy::Disabled | EncryptionPolicy::Allow | EncryptionPolicy::Require => {
                false
            }
        }
    }

    /// The crypto methods this policy allows after the encrypted handshake
    /// (libtorrent `allowed_enc_level`: `pe_both` under Allow and Prefer,
    /// `pe_rc4` under Require).
    fn methods(self) -> u32 {
        match self {
            EncryptionPolicy::Disabled => 0,
            EncryptionPolicy::Allow | EncryptionPolicy::Prefer => CRYPTO_RC4 | CRYPTO_PLAINTEXT,
            EncryptionPolicy::Require => CRYPTO_RC4,
        }
    }
}

/// How a connection's handshake went (libtorrent
/// `bt_peer_connection::m_encrypted` and `m_rc4_encrypted`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum Encryption {
    /// A plain BitTorrent handshake.
    #[default]
    None,
    /// The encrypted handshake, then the plaintext method: only the
    /// handshake header was encrypted.
    HeaderOnly,
    /// The encrypted handshake, then the RC4 method: the whole stream is.
    Rc4,
}

impl Encryption {
    /// Whether the connection used the encrypted handshake.
    pub fn is_encrypted(self) -> bool {
        self != Self::None
    }
}

/// crypto_provide / crypto_select bit: only the handshake header is encrypted.
pub(crate) const CRYPTO_PLAINTEXT: u32 = 0x01;
/// crypto_provide / crypto_select bit: the whole stream is RC4-encrypted.
pub(crate) const CRYPTO_RC4: u32 = 0x02;

const VC: [u8; 8] = [0u8; 8];
const MAX_PAD: usize = 512;
/// How a plaintext BitTorrent handshake starts.
const PLAINTEXT_HANDSHAKE_PREFIX: &[u8; 20] = b"\x13BitTorrent protocol";

/// The step of the encryption handshake an error ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MseStage {
    #[error("sending our public key")]
    SendKey,
    #[error("sending the crypto offer")]
    SendOffer,
    #[error("sending our crypto selection")]
    SendSelection,
    #[error("reading the peer's public key")]
    ReadKey,
    #[error("reading the peer's crypto selection")]
    ReadSelection,
    #[error("reading the peer's crypto offer")]
    ReadOffer,
    #[error("reading the first bytes")]
    ReadFirst,
    #[error("reading the torrent hash")]
    ReadHash,
    #[error("reading the initial payload")]
    ReadPayload,
    #[error("looking for the peer's verification constant")]
    FindConstant,
    #[error("looking for the peer's req1 hash")]
    FindReq1,
}

#[derive(Debug, thiserror::Error)]
pub enum MseError {
    #[error("peer closed the connection during the encryption handshake, {stage}")]
    Closed {
        stage: MseStage,
        #[source]
        source: Option<std::io::Error>,
    },
    #[error("I/O error during the encryption handshake, {stage}: {source:#}")]
    Io {
        stage: MseStage,
        #[source]
        source: std::io::Error,
    },
    #[error("peer sent an invalid Diffie-Hellman public key")]
    InvalidPublicKey,
    #[error("no synchronisation within the padding window, {stage}")]
    NotSynchronised { stage: MseStage },
    #[error("the encrypted handshake names no torrent of this session")]
    UnknownInfoHash,
    #[error("verification constant mismatch")]
    BadVerificationConstant,
    #[error("padding of {0} bytes is longer than 512")]
    PadTooLong(usize),
    #[error("no common crypto method: peer offered {offered:#x}, we allow {allowed:#x}")]
    NoCommonMethod { offered: u32, allowed: u32 },
    #[error("peer selected crypto method {selected:#x}, we offered {offered:#x}")]
    BadSelect { selected: u32, offered: u32 },
    #[error("plaintext connection refused: encryption is required")]
    PlaintextRefused,
    #[error("initial payload of {0} bytes is too long")]
    PayloadTooLong(usize),
    #[error("timeout during the encryption handshake")]
    Timeout,
}

impl MseError {
    /// Whether the handshake ending so counts against the peer (see
    /// [`crate::Error::is_failure`]). A socket the peer closes or that
    /// errs, and a peer that stays silent, close at `normal` in libtorrent
    /// (`peer_connection::on_receive_data`, `second_tick`), as does a
    /// plaintext handshake where encryption is required
    /// (`bt_peer_connection::on_receive_impl`, `no_incoming_regular`).
    /// Everything else the peer got wrong: a bad public key, no
    /// synchronisation, a bad verification constant, padding or crypto
    /// select (`peer_error`), or no torrent or crypto method in common
    /// (`failure`).
    pub fn is_failure(&self) -> bool {
        !matches!(
            self,
            MseError::Closed { .. }
                | MseError::Io { .. }
                | MseError::Timeout
                | MseError::PlaintextRefused
        )
    }
}

fn io_error(stage: MseStage, e: std::io::Error) -> MseError {
    use std::io::ErrorKind::*;
    match e.kind() {
        UnexpectedEof | ConnectionReset | ConnectionAborted | BrokenPipe => MseError::Closed {
            stage,
            source: Some(e),
        },
        _ => MseError::Io { stage, source: e },
    }
}

fn hash(parts: &[&[u8]]) -> [u8; 20] {
    let mut h = Sha1::new();
    for p in parts {
        h.update(p);
    }
    h.finish()
}

fn xor20(a: [u8; 20], b: [u8; 20]) -> [u8; 20] {
    std::array::from_fn(|i| a[i] ^ b[i])
}

/// `HASH('req2', info_hash)`: the name an encryption handshake gives a
/// torrent, masked on the wire with `HASH('req3', S)`.
pub(crate) fn obfuscated_hash(info_hash: &Id20) -> Id20 {
    Id20::new(hash(&[b"req2", &info_hash.0]))
}

/// What an accepted connection may be taken as, over the session's policy
/// and every torrent's: encrypted while any of them is not `Disabled`,
/// plaintext while any is not `Require`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Incoming {
    pub encrypted: bool,
    pub plaintext: bool,
}

/// The values both sides derive from the shared secret and the info hash.
pub(crate) struct Keys {
    pub req1: [u8; 20],
    /// HASH('req2', SKEY) xor HASH('req3', S)
    pub req2_xor_req3: [u8; 20],
    /// Keys traffic from the initiator to the responder.
    pub key_a: [u8; 20],
    /// Keys traffic from the responder to the initiator.
    pub key_b: [u8; 20],
}

impl Keys {
    pub fn derive(s: &[u8; dh::KEY_LEN], skey: &Id20) -> Self {
        Self {
            req1: hash(&[b"req1", s]),
            req2_xor_req3: xor20(hash(&[b"req2", &skey.0]), hash(&[b"req3", s])),
            key_a: hash(&[b"keyA", s, &skey.0]),
            key_b: hash(&[b"keyB", s, &skey.0]),
        }
    }
}

fn random_pad() -> Vec<u8> {
    let mut rng = crate::random::system();
    let len = rng.random_range(0..=MAX_PAD);
    (0..len).map(|_| rng.random::<u8>()).collect()
}

/// The handshake's view of the incoming bytes: everything read so far, so
/// that bytes read past a field stay available for the next one and, at the
/// end, for the payload stream.
struct Wire<'a> {
    r: &'a mut BoxAsyncReadVectored,
    buf: Vec<u8>,
}

impl Wire<'_> {
    async fn read_more(&mut self, stage: MseStage) -> Result<(), MseError> {
        let mut tmp = [0u8; 1024];
        let n = self
            .r
            .read(&mut tmp)
            .await
            .map_err(|e| io_error(stage, e))?;
        if n == 0 {
            return Err(MseError::Closed {
                stage,
                source: None,
            });
        }
        self.buf.extend_from_slice(&tmp[..n]);
        Ok(())
    }

    async fn fill(&mut self, len: usize, stage: MseStage) -> Result<(), MseError> {
        while self.buf.len() < len {
            self.read_more(stage).await?;
        }
        Ok(())
    }

    /// Find `pattern` starting at or after `from`, no later than `from + max_pad`.
    /// Returns the offset just past it.
    async fn sync(
        &mut self,
        from: usize,
        pattern: &[u8],
        max_pad: usize,
        stage: MseStage,
    ) -> Result<usize, MseError> {
        let window_end = from + max_pad + pattern.len();
        loop {
            let end = self.buf.len().min(window_end);
            if end >= from + pattern.len()
                && let Some(i) = self.buf[from..end]
                    .windows(pattern.len())
                    .position(|w| w == pattern)
            {
                return Ok(from + i + pattern.len());
            }
            if self.buf.len() >= window_end {
                return Err(MseError::NotSynchronised { stage });
            }
            self.read_more(stage).await?;
        }
    }

    /// Decrypt `len` bytes at `pos` in place and return them.
    async fn decrypt(
        &mut self,
        pos: usize,
        len: usize,
        cipher: &mut Rc4,
        stage: MseStage,
    ) -> Result<&[u8], MseError> {
        self.fill(pos + len, stage).await?;
        cipher.apply(&mut self.buf[pos..pos + len]);
        Ok(&self.buf[pos..pos + len])
    }
}

fn be_u16(b: &[u8]) -> usize {
    usize::from(u16::from_be_bytes([b[0], b[1]]))
}

fn be_u32(b: &[u8]) -> u32 {
    u32::from_be_bytes([b[0], b[1], b[2], b[3]])
}

/// The connection after a successful handshake.
pub(crate) struct Established {
    pub reader: BoxAsyncReadVectored,
    pub writer: Outbound,
    /// What the handshake encrypted: none of it for a plaintext BitTorrent
    /// handshake that never went through the key exchange.
    pub encryption: Encryption,
}

/// The payload-stream halves once the method is settled. `rest` is what was
/// read past the handshake: still encrypted under RC4, already plain otherwise.
fn establish(
    reader: BoxAsyncReadVectored,
    writer: BoxAsyncWrite,
    mut prefix: Vec<u8>,
    mut rest: Vec<u8>,
    method: u32,
    mut dec: Rc4,
    enc: Rc4,
) -> Established {
    if method == CRYPTO_RC4 {
        dec.apply(&mut rest);
        prefix.append(&mut rest);
        Established {
            reader: Box::new(DecryptingReader::new(prefix, reader, Some(dec))),
            writer: Outbound::rc4(writer, enc),
            encryption: Encryption::Rc4,
        }
    } else {
        prefix.append(&mut rest);
        Established {
            reader: DecryptingReader::new(prefix, reader, None).into_boxed(),
            writer: writer.into(),
            encryption: Encryption::HeaderOnly,
        }
    }
}

/// Run the handshake as the side that opened the connection. `initial_payload`
/// (the BitTorrent handshake) goes in IA; `offer` is the crypto_provide bitmask,
/// and `rc4_first` says whether a select of both methods runs RC4.
pub(crate) async fn initiate(
    mut reader: BoxAsyncReadVectored,
    mut writer: BoxAsyncWrite,
    info_hash: &Id20,
    offer: u32,
    rc4_first: bool,
    initial_payload: &[u8],
) -> Result<Established, MseError> {
    let ia_len = u16::try_from(initial_payload.len())
        .map_err(|_| MseError::PayloadTooLong(initial_payload.len()))?;

    let x = dh::random_private_key();
    let mut msg = dh::public_key(&x).to_vec();
    msg.extend_from_slice(&random_pad());
    writer
        .write_all(&msg)
        .await
        .map_err(|e| io_error(MseStage::SendKey, e))?;

    let mut wire = Wire {
        r: &mut reader,
        buf: Vec::new(),
    };
    let stage = MseStage::ReadKey;
    wire.fill(dh::KEY_LEN, stage).await?;
    let mut yb = [0u8; dh::KEY_LEN];
    yb.copy_from_slice(&wire.buf[..dh::KEY_LEN]);
    let s = dh::shared_secret(&x, &yb).ok_or(MseError::InvalidPublicKey)?;
    let keys = Keys::derive(&s, info_hash);
    let mut enc = Rc4::new_discard_1024(&keys.key_a);
    let mut dec = Rc4::new_discard_1024(&keys.key_b);

    let mut msg = Vec::with_capacity(40 + 16 + initial_payload.len());
    msg.extend_from_slice(&keys.req1);
    msg.extend_from_slice(&keys.req2_xor_req3);
    let encrypted_from = msg.len();
    msg.extend_from_slice(&VC);
    msg.extend_from_slice(&offer.to_be_bytes());
    msg.extend_from_slice(&0u16.to_be_bytes()); // len(PadC)
    msg.extend_from_slice(&ia_len.to_be_bytes());
    msg.extend_from_slice(initial_payload);
    enc.apply(&mut msg[encrypted_from..]);
    writer
        .write_all(&msg)
        .await
        .map_err(|e| io_error(MseStage::SendOffer, e))?;

    let mut encrypted_vc = VC;
    dec.clone().apply(&mut encrypted_vc);
    let mut pos = wire
        .sync(dh::KEY_LEN, &encrypted_vc, MAX_PAD, MseStage::FindConstant)
        .await?;
    dec.skip(VC.len());

    let stage = MseStage::ReadSelection;
    let header = wire.decrypt(pos, 6, &mut dec, stage).await?;
    let selected = be_u32(&header[..4]);
    let pad_d = be_u16(&header[4..6]);
    pos += 6;
    if pad_d > MAX_PAD {
        return Err(MseError::PadTooLong(pad_d));
    }
    wire.decrypt(pos, pad_d, &mut dec, stage).await?;
    pos += pad_d;
    let method = accept_select(selected, offer, rc4_first).ok_or(MseError::BadSelect {
        selected,
        offered: offer,
    })?;

    let rest = wire.buf.split_off(pos);
    Ok(establish(
        reader,
        writer,
        Vec::new(),
        rest,
        method,
        dec,
        enc,
    ))
}

/// The method an initiator that offered `offer` runs for the responder's
/// crypto_select `selected`. The select is masked with the methods offered,
/// which are the ones the policy allows: RC4 runs when RC4 alone is left,
/// plaintext when plaintext alone is left, and when both are left, RC4 if
/// `rc4_first` and else plaintext; `None` when nothing offered is left. So
/// a select of both methods is plaintext under Allow and RC4 under Prefer
/// and Require, and a plaintext select under Require is refused.
///
/// libtorrent's initiator runs plaintext on a select of both, whatever
/// `prefer_rc4` says: `bt_peer_connection::on_receive_impl`
/// (src/bt_peer_connection.cpp:3168-3181 in 2.0.9) sets `m_rc4_encrypted`
/// only for a masked select of exactly `pe_rc4` or `pe_plaintext`, and it
/// starts false (:158). Allow matches it; Require offers RC4 alone, so the
/// masked select is RC4, as libtorrent's under `pe_forced`. Prefer runs RC4
/// by the operator's ruling of 2026-12-15 (RC4 under Preferred), restated
/// the same day once this difference was put to them. Changing it needs the
/// operator's ruling.
fn accept_select(selected: u32, offer: u32, rc4_first: bool) -> Option<u32> {
    match selected & offer & (CRYPTO_PLAINTEXT | CRYPTO_RC4) {
        0 => None,
        CRYPTO_RC4 => Some(CRYPTO_RC4),
        CRYPTO_PLAINTEXT => Some(CRYPTO_PLAINTEXT),
        _ if rc4_first => Some(CRYPTO_RC4),
        _ => Some(CRYPTO_PLAINTEXT),
    }
}

/// Run the handshake as the side that accepted the connection. A plaintext
/// BitTorrent handshake is passed through when `allow_plaintext_handshake`;
/// anything else is taken as the start of the key exchange. `find` names
/// the torrent whose `HASH('req2', info_hash)` it is given, with that
/// torrent's policy, which sets the crypto methods we may select. An
/// encrypted connection comes back with the info hash it named (SKEY).
pub(crate) async fn respond(
    mut reader: BoxAsyncReadVectored,
    mut writer: BoxAsyncWrite,
    allow_plaintext_handshake: bool,
    find: impl Fn(&Id20) -> Option<(Id20, EncryptionPolicy)>,
) -> Result<(Established, Option<Id20>), MseError> {
    let mut wire = Wire {
        r: &mut reader,
        buf: Vec::new(),
    };
    wire.fill(PLAINTEXT_HANDSHAKE_PREFIX.len(), MseStage::ReadFirst)
        .await?;
    if wire.buf.starts_with(PLAINTEXT_HANDSHAKE_PREFIX) {
        if !allow_plaintext_handshake {
            return Err(MseError::PlaintextRefused);
        }
        let prefix = std::mem::take(&mut wire.buf);
        let established = Established {
            reader: DecryptingReader::new(prefix, reader, None).into_boxed(),
            writer: writer.into(),
            encryption: Encryption::None,
        };
        return Ok((established, None));
    }

    wire.fill(dh::KEY_LEN, MseStage::ReadKey).await?;
    let mut ya = [0u8; dh::KEY_LEN];
    ya.copy_from_slice(&wire.buf[..dh::KEY_LEN]);

    let x = dh::random_private_key();
    let mut msg = dh::public_key(&x).to_vec();
    msg.extend_from_slice(&random_pad());
    writer
        .write_all(&msg)
        .await
        .map_err(|e| io_error(MseStage::SendKey, e))?;
    let s = dh::shared_secret(&x, &ya).ok_or(MseError::InvalidPublicKey)?;

    let req1 = hash(&[b"req1", &s]);
    let mut pos = wire
        .sync(dh::KEY_LEN, &req1, MAX_PAD, MseStage::FindReq1)
        .await?;
    wire.fill(pos + 20, MseStage::ReadHash).await?;
    // libtorrent `session_impl::find_encrypted_torrent`: unmask once and
    // look the torrent up by its obfuscated hash.
    let req3 = hash(&[b"req3", &s]);
    let mut masked = [0u8; 20];
    masked.copy_from_slice(&wire.buf[pos..pos + 20]);
    let (skey, policy) = find(&Id20::new(xor20(masked, req3))).ok_or(MseError::UnknownInfoHash)?;
    let allowed = policy.methods();
    pos += 20;

    let keys = Keys::derive(&s, &skey);
    let mut dec = Rc4::new_discard_1024(&keys.key_a);
    let mut enc = Rc4::new_discard_1024(&keys.key_b);

    let stage = MseStage::ReadOffer;
    let header = wire.decrypt(pos, 14, &mut dec, stage).await?;
    if header[..8] != VC {
        return Err(MseError::BadVerificationConstant);
    }
    let offered = be_u32(&header[8..12]);
    let pad_c = be_u16(&header[12..14]);
    pos += 14;
    if pad_c > MAX_PAD {
        return Err(MseError::PadTooLong(pad_c));
    }
    let pad_c_and_len = wire.decrypt(pos, pad_c + 2, &mut dec, stage).await?;
    let ia_len = be_u16(&pad_c_and_len[pad_c..]);
    pos += pad_c + 2;
    let ia = wire
        .decrypt(pos, ia_len, &mut dec, MseStage::ReadPayload)
        .await?
        .to_vec();
    pos += ia_len;

    let selected = select_method(offered, allowed, policy.prefers_rc4())
        .ok_or(MseError::NoCommonMethod { offered, allowed })?;

    let mut msg = Vec::with_capacity(14);
    msg.extend_from_slice(&VC);
    msg.extend_from_slice(&selected.to_be_bytes());
    msg.extend_from_slice(&0u16.to_be_bytes()); // len(PadD)
    enc.apply(&mut msg);
    writer
        .write_all(&msg)
        .await
        .map_err(|e| io_error(MseStage::SendSelection, e))?;

    let rest = wire.buf.split_off(pos);
    Ok((
        establish(reader, writer, ia, rest, selected, dec, enc),
        Some(skey),
    ))
}

/// The crypto_select a responder sends for an initiator's `offered` methods
/// when it allows `allowed`: the least significant method both have, so
/// plaintext over RC4, or the most significant, RC4 over plaintext, when
/// `rc4_first` (libtorrent 2.0.15 `bt_peer_connection::on_receive_impl`,
/// src/bt_peer_connection.cpp:3157-3181, `prefer_rc4`; false by default,
/// src/settings_pack.cpp:222). `None` when they share none.
fn select_method(offered: u32, allowed: u32, rc4_first: bool) -> Option<u32> {
    let common = offered & allowed & (CRYPTO_PLAINTEXT | CRYPTO_RC4);
    (common != 0).then(|| {
        if rc4_first {
            common.isolate_highest_one()
        } else {
            common.isolate_lowest_one()
        }
    })
}

/// Upgrade an accepted connection as `incoming` allows: an encrypted
/// handshake selects a method its torrent's policy allows, the torrent
/// found by `find` as [`respond`] does, and a plaintext one passes while
/// `incoming.plaintext`, to be judged by its torrent once its BitTorrent
/// handshake names it. The reader is replaced in place and the writer
/// comes back with the cipher it writes under, and with the info hash an
/// encrypted handshake named. When nothing is taken encrypted no byte is
/// read and the writer comes back as it was.
pub(crate) async fn upgrade_incoming(
    incoming: Incoming,
    reader: &mut BoxAsyncReadVectored,
    writer: BoxAsyncWrite,
    timeout: Duration,
    find: impl Fn(&Id20) -> Option<(Id20, EncryptionPolicy)>,
) -> Result<(Encryption, Outbound, Option<Id20>), MseError> {
    if !incoming.encrypted {
        return Ok((Encryption::None, writer.into(), None));
    }
    let r = std::mem::replace(reader, Box::new(tokio::io::empty().into_vectored_compat()));
    let (established, skey) =
        tokio::time::timeout(timeout, respond(r, writer, incoming.plaintext, find))
            .await
            .map_err(|_| MseError::Timeout)??;
    *reader = established.reader;
    Ok((established.encryption, established.writer, skey))
}

/// The crypto_provide bitmask an outgoing connection offers under `policy`:
/// every method it allows, the responder choosing (libtorrent 2.0.15
/// `bt_peer_connection::write_pe3_sync`, src/bt_peer_connection.cpp:646-649,
/// offers `allowed_enc_level`, and `on_receive_impl`, :3175-3188, takes the
/// selection if it is one of them).
pub(crate) fn outgoing_offer(policy: EncryptionPolicy) -> u32 {
    policy.methods()
}

#[cfg(test)]
mod tests;
