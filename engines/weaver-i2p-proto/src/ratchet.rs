// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Destination ECIES sessions. Wire slices start at the Elligator2
//! representative or the eight-byte tag, after the I2NP garlic length.
//! The caller owns per-destination dispatch, replay filters and expiration.

mod chain;
pub mod payload;
mod session;

use crate::{
    elligator,
    noise::{ChaChaPoly, CryptoError, MlKem, MlKemKey, SymmetricState, X25519, hkdf_sha256},
};
pub use chain::{Growth, LOSS_SECONDS};
use payload::Stage;
pub use session::{
    CEILING_HELD, CEILING_TAGS, GROWTH_HELD, GROWTH_TAGS, KeyStep, MAX_HELD, QUIET_HELD,
    QUIET_TAGS, Session, Step, TagChange, WORKING_HELD, WORKING_TAGS,
};
use zeroize::Zeroizing;

#[cfg(test)]
mod tests;

/// The I2NP payload length includes the four-byte garlic length.
const MAX_WIRE: usize = u16::MAX as usize - 4;
pub const REPLY_TAGS: usize = 12;
/// Two overlapping receive generations, each at its full look-ahead with
/// as many tags kept behind.
pub const MAX_TAGS: usize = 2 * 2 * chain::AHEAD;

// The provider holds an ML-KEM decapsulation key out of line: up to
// 3,168 bytes for ML-KEM-1024, with its own bookkeeping.
const KEM_KEY_BYTES: usize = 4096;

type Key = Zeroizing<[u8; 32]>;
type Tag = [u8; 8];
type Plain = Zeroizing<Vec<u8>>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Length,
    Suite,
    Key,
    Payload,
    Time,
    Tag,
    Exhausted,
    Entropy,
    Crypto,
    Prepare,
}

impl From<CryptoError> for Error {
    fn from(_: CryptoError) -> Self {
        Self::Crypto
    }
}

/// Seal blocks under a one-time key and tag, the form a floodfill answers
/// a lookup in: one local clove, with optional date and padding. The wire
/// starts at the tag. Only the holder of the key can open it, and nothing
/// outside it tells it from other garlic.
pub fn one_time(key: &[u8; 32], tag: &Tag, blocks: &[payload::Block<'_>]) -> Result<Vec<u8>> {
    let mut plain = payload::encode(blocks)?;
    payload::single_local(&plain)?;
    ChaChaPoly::new(key)?.seal([0; 12], tag, &mut plain)?;
    let mut wire = Vec::with_capacity(tag.len() + plain.len());
    wire.extend_from_slice(tag);
    wire.extend_from_slice(&plain);
    Ok(wire)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Suite {
    Classic = 4,
    MlKem512 = 5,
    MlKem768 = 6,
    MlKem1024 = 7,
}

impl TryFrom<u8> for Suite {
    type Error = Error;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            4 => Ok(Self::Classic),
            5 => Ok(Self::MlKem512),
            6 => Ok(Self::MlKem768),
            7 => Ok(Self::MlKem1024),
            _ => Err(Error::Suite),
        }
    }
}

impl Suite {
    fn name(self) -> &'static [u8] {
        match self {
            Self::Classic => b"Noise_IKelg2+hs2_25519_ChaChaPoly_SHA256",
            Self::MlKem512 => b"Noise_IKhfselg2_25519+MLKEM512_ChaChaPoly_SHA256",
            Self::MlKem768 => b"Noise_IKhfselg2_25519+MLKEM768_ChaChaPoly_SHA256",
            Self::MlKem1024 => b"Noise_IKhfselg2_25519+MLKEM1024_ChaChaPoly_SHA256",
        }
    }

    fn kem(self) -> Option<(MlKem, usize, usize)> {
        match self {
            Self::Classic => None,
            Self::MlKem512 => Some((MlKem::MlKem512, 800, 768)),
            Self::MlKem768 => Some((MlKem::MlKem768, 1184, 1088)),
            Self::MlKem1024 => Some((MlKem::MlKem1024, 1568, 1568)),
        }
    }

    fn new_overhead(self) -> usize {
        96 + self.kem().map_or(0, |(_, public, _)| public + 16)
    }

    fn reply_overhead(self) -> usize {
        72 + self.kem().map_or(0, |(_, _, ct)| ct + 16)
    }
}

/// A single-use ephemeral. Retry only the public Elligator2 encoding step,
/// drawing a completely new secret on each failure.
pub struct Ephemeral {
    secret: X25519,
    public: [u8; 32],
    representative: [u8; 32],
}

impl Ephemeral {
    pub fn generate(mut fill: impl FnMut(&mut [u8])) -> Result<Self> {
        let mut seed = Zeroizing::new([0; 33]);
        for _ in 0..64 {
            fill(&mut seed[..]);
            let secret = X25519::new(seed.first_chunk().ok_or(Error::Entropy)?)?;
            let public = secret.public_key()?;
            if let Some(representative) = elligator::encode(&public, seed[32]) {
                return Ok(Self {
                    secret,
                    public,
                    representative,
                });
            }
        }
        Err(Error::Entropy)
    }
}

/// Key the replay filter by decoded public key so the representative's
/// free bits cannot bypass it. Commit only after successful authentication.
pub fn replay_key(wire: &[u8]) -> Result<[u8; 32]> {
    if !(96..=MAX_WIRE).contains(&wire.len()) {
        return Err(Error::Length);
    }
    decode_ephemeral(wire)
}

fn decode_ephemeral(wire: &[u8]) -> Result<[u8; 32]> {
    elligator::decode(wire.first_chunk().ok_or(Error::Length)?).ok_or(Error::Key)
}

fn initial(
    suite: Suite,
    recipient: &[u8; 32],
    ephemeral: &[u8; 32],
    dh: Key,
) -> Result<SymmetricState> {
    if recipient[31] & 128 != 0 {
        return Err(Error::Key);
    }
    let mut state = SymmetricState::new(suite.name());
    state.mix_hash(recipient);
    state.mix_hash(ephemeral);
    state.mix_key(&dh[..])?;
    Ok(state)
}

fn append(state: &mut SymmetricState, wire: &mut Vec<u8>, clear: &[u8]) -> Result<()> {
    let mut section = Zeroizing::new(Vec::with_capacity(clear.len() + 16));
    section.extend_from_slice(clear);
    state.encrypt_and_hash(&mut section)?;
    wire.extend_from_slice(&section);
    Ok(())
}

fn read(state: &mut SymmetricState, wire: &mut &[u8], size: usize) -> Result<Plain> {
    let (section, remaining) = wire.split_at_checked(size).ok_or(Error::Length)?;
    let mut clear = Zeroizing::new(section.to_vec());
    state.decrypt_and_hash(&mut clear)?;
    *wire = remaining;
    Ok(clear)
}

type Replies = Zeroizing<[Tag; REPLY_TAGS]>;

fn replies(state: &SymmetricState) -> Result<Replies> {
    let root = state.ratchet_root();
    let seed = hkdf_sha256::<32>(root, &[], b"SessionReplyTags")?;
    let mut chain = chain::Chain::new(root, &seed[..], 0)?;
    let mut tags = Zeroizing::new([[0; 8]; REPLY_TAGS]);
    for tag in tags.iter_mut() {
        *tag = chain.next_tag()?;
    }
    Ok(tags)
}

pub struct Initiator {
    state: SymmetricState,
    secret: X25519,
    kem: Option<MlKemKey>,
    suite: Suite,
    tags: Replies,
    used: [bool; REPLY_TAGS],
}

impl Initiator {
    /// Bytes the handshake holds now, itself included.
    pub fn held_bytes(&self) -> usize {
        size_of::<Self>() + self.kem.as_ref().map_or(0, |_| KEM_KEY_BYTES)
    }

    /// Send one bound New Session using the suite advertised by the peer.
    /// The payload must begin with a DateTime.
    pub fn start(
        suite: Suite,
        local: &X25519,
        peer: &[u8; 32],
        e: Ephemeral,
        payload: &[u8],
    ) -> Result<(Self, Vec<u8>)> {
        let overhead = suite.new_overhead();
        if payload.len() > MAX_WIRE - overhead {
            return Err(Error::Length);
        }
        payload::check(payload, Stage::New)?;
        let mut state = initial(suite, peer, &e.public, e.secret.agree(peer)?)?;
        let mut wire = Vec::with_capacity(overhead + payload.len());
        wire.extend_from_slice(&e.representative);
        let kem = if let Some((algorithm, _, _)) = suite.kem() {
            let key = algorithm.generate()?;
            append(&mut state, &mut wire, key.public_key()?.as_ref())?;
            Some(key)
        } else {
            None
        };
        append(&mut state, &mut wire, &local.public_key()?)?;
        state.mix_key(&local.agree(peer)?[..])?;
        append(&mut state, &mut wire, payload)?;
        let tags = replies(&state)?;
        let pending = Self {
            state: state.ratchet_reply(),
            secret: e.secret,
            kem,
            suite,
            tags,
            used: [false; REPLY_TAGS],
        };
        Ok((pending, wire))
    }

    pub fn tags(&self) -> impl Iterator<Item = Tag> + '_ {
        self.tags
            .iter()
            .copied()
            .zip(self.used)
            .filter_map(|(tag, used)| (!used).then_some(tag))
    }

    /// Each authenticated reply consumes its own tag. Keep the first
    /// successful session for sending and never reset its counters on a
    /// subsequent reply to the same handshake.
    pub fn finish(&mut self, local: &X25519, wire: &[u8]) -> Result<(Session, Plain)> {
        if !(self.suite.reply_overhead()..=MAX_WIRE).contains(&wire.len()) {
            return Err(Error::Length);
        }
        let tag = wire.first_chunk::<8>().ok_or(Error::Length)?;
        let slot = self.tags.iter().position(|t| t == tag).ok_or(Error::Tag)?;
        if self.used[slot] {
            return Err(Error::Tag);
        }
        let epk = decode_ephemeral(&wire[8..])?;
        let mut state = self.state.ratchet_reply();
        state.mix_hash(tag);
        state.mix_hash(&epk);
        state.mix_key(&self.secret.agree(&epk)?[..])?;
        let mut rest = &wire[40..];
        if let Some(key) = &self.kem {
            let (_, _, size) = self.suite.kem().ok_or(Error::Suite)?;
            let ciphertext = read(&mut state, &mut rest, size + 16)?;
            state.mix_key(key.decapsulate(&ciphertext)?.as_ref())?;
        }
        state.mix_key(&local.agree(&epk)?[..])?;
        read(&mut state, &mut rest, 16)?;
        let (materials, attach) = split(&state)?;
        let mut clear = Zeroizing::new(rest.to_vec());
        attach.open([0; 12], state.handshake_hash(), &mut clear)?;
        // An authenticated reply spends its tag whatever follows, so a
        // replay of it is refused by tag before any further work.
        self.used[slot] = true;
        payload::check(&clear, Stage::Reply)?;
        let session = Session::new(materials, true)?;
        Ok((session, clear))
    }
}

/// A local secret's public key and its agreement with one remote ephemeral.
struct Shared {
    public: [u8; 32],
    dh: Key,
}

/// One unknown-tag message tried against each suite a destination offers.
/// The ephemeral is decoded once, and each local secret agrees with it once;
/// every suite using that secret shares the result. A suite whose overhead
/// the message cannot hold is refused before any work.
pub struct Opening<'w, 'k> {
    wire: &'w [u8],
    remote_ephemeral: [u8; 32],
    shared: Vec<(&'k X25519, Result<Shared>)>,
}

impl<'w, 'k> Opening<'w, 'k> {
    pub fn new(wire: &'w [u8]) -> Result<Self> {
        Ok(Self {
            remote_ephemeral: replay_key(wire)?,
            wire,
            shared: Vec::new(),
        })
    }

    /// The replay filter's key: the decoded ephemeral.
    pub fn replay_key(&self) -> [u8; 32] {
        self.remote_ephemeral
    }

    pub fn accept(
        &mut self,
        suite: Suite,
        local: &'k X25519,
        now_secs: u64,
    ) -> Result<(Responder, Plain)> {
        if !(suite.new_overhead()..=MAX_WIRE).contains(&self.wire.len()) {
            return Err(Error::Length);
        }
        let index = match self
            .shared
            .iter()
            .position(|(key, _)| std::ptr::eq(*key, local))
        {
            Some(index) => index,
            None => {
                let shared = local
                    .public_key()
                    .and_then(|public| {
                        Ok(Shared {
                            public,
                            dh: local.agree(&self.remote_ephemeral)?,
                        })
                    })
                    .map_err(Error::from);
                self.shared.push((local, shared));
                self.shared.len() - 1
            }
        };
        let shared = self.shared[index].1.as_ref().map_err(|e| *e)?;
        Responder::open_new(
            suite,
            local,
            shared,
            self.remote_ephemeral,
            self.wire,
            now_secs,
        )
    }

    /// Local secrets that have agreed with this message's ephemeral.
    #[cfg(test)]
    fn agreements(&self) -> usize {
        self.shared.len()
    }
}

pub struct Responder {
    state: SymmetricState,
    peer: [u8; 32],
    remote_ephemeral: [u8; 32],
    kem: Option<(MlKem, Plain)>,
    tags: Replies,
    next: usize,
    suite: Suite,
}

impl Responder {
    /// Bytes the handshake holds now, itself included.
    pub fn held_bytes(&self) -> usize {
        size_of::<Self>() + self.kem.as_ref().map_or(0, |(_, plain)| plain.capacity())
    }

    pub fn accept(
        suite: Suite,
        local: &X25519,
        wire: &[u8],
        now_secs: u64,
    ) -> Result<(Self, Plain)> {
        if !(suite.new_overhead()..=MAX_WIRE).contains(&wire.len()) {
            return Err(Error::Length);
        }
        Opening::new(wire)?.accept(suite, local, now_secs)
    }

    fn open_new(
        suite: Suite,
        local: &X25519,
        shared: &Shared,
        remote_ephemeral: [u8; 32],
        wire: &[u8],
        now_secs: u64,
    ) -> Result<(Self, Plain)> {
        let mut state = initial(suite, &shared.public, &remote_ephemeral, shared.dh.clone())?;
        let mut rest = &wire[32..];
        let kem = if let Some((algorithm, size, _)) = suite.kem() {
            Some((algorithm, read(&mut state, &mut rest, size + 16)?))
        } else {
            None
        };
        let peer: [u8; 32] = read(&mut state, &mut rest, 48)?[..]
            .try_into()
            .map_err(|_| Error::Key)?;
        if peer[31] & 128 != 0 {
            return Err(Error::Key);
        }
        state.mix_key(&local.agree(&peer)?[..])?;
        let size = rest.len();
        let clear = read(&mut state, &mut rest, size)?;
        let sent = u64::from(payload::check(&clear, Stage::New)?.ok_or(Error::Time)?);
        if sent.saturating_add(300) < now_secs || sent > now_secs.saturating_add(120) {
            return Err(Error::Time);
        }
        let tags = replies(&state)?;
        let pending = Self {
            state: state.ratchet_reply(),
            peer,
            remote_ephemeral,
            kem,
            tags,
            next: 0,
            suite,
        };
        Ok((pending, clear))
    }

    /// Bind this static key to the verified LeaseSet before replying.
    pub fn peer(&self) -> [u8; 32] {
        self.peer
    }

    pub fn reply(mut self, e: Ephemeral, payload: &[u8]) -> Result<(Session, Vec<u8>)> {
        self.reply_next(e, payload)
    }

    /// Additional replies must use fresh ephemeral material. Retain each
    /// candidate session only until the initiator confirms one with an ES.
    pub fn reply_next(&mut self, e: Ephemeral, payload: &[u8]) -> Result<(Session, Vec<u8>)> {
        payload::check(payload, Stage::Reply)?;
        self.seal_reply(e, payload)
    }

    /// Seal a reply payload the caller has already checked.
    fn seal_reply(&mut self, e: Ephemeral, payload: &[u8]) -> Result<(Session, Vec<u8>)> {
        let tag = self.tags.get(self.next).ok_or(Error::Exhausted)?;
        let overhead = self.suite.reply_overhead();
        if payload.len() > MAX_WIRE - overhead {
            return Err(Error::Length);
        }
        let mut wire = Vec::with_capacity(overhead + payload.len());
        wire.extend_from_slice(tag);
        wire.extend_from_slice(&e.representative);
        let mut state = self.state.ratchet_reply();
        state.mix_hash(tag);
        state.mix_hash(&e.public);
        state.mix_key(&e.secret.agree(&self.remote_ephemeral)?[..])?;
        if let Some((algorithm, key)) = &self.kem {
            let (ct, secret) = algorithm.encapsulate(key)?;
            append(&mut state, &mut wire, ct.as_ref())?;
            state.mix_key(secret.as_ref())?;
        }
        state.mix_key(&e.secret.agree(&self.peer)?[..])?;
        append(&mut state, &mut wire, &[])?;
        let (materials, attach) = split(&state)?;
        let mut data = Zeroizing::new(Vec::with_capacity(payload.len() + 16));
        data.extend_from_slice(payload);
        attach.seal([0; 12], state.handshake_hash(), &mut data)?;
        wire.extend_from_slice(&data);
        let session = Session::new(materials, false)?;
        self.next += 1;
        Ok((session, wire))
    }
}

struct Materials {
    root: Key,
    keys: Zeroizing<[u8; 64]>,
}

fn split(state: &SymmetricState) -> Result<(Materials, ChaChaPoly)> {
    let mut root = Zeroizing::new([0; 32]);
    root.copy_from_slice(state.ratchet_root());
    let keys = hkdf_sha256::<64>(&root[..], &[], &[])?;
    let attach = hkdf_sha256::<32>(&keys[32..], &[], b"AttachPayloadKDF")?;
    Ok((Materials { root, keys }, ChaChaPoly::new(&attach)?))
}
