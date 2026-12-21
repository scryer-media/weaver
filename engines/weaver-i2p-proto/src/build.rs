// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Short tunnel builds. Callers select distinct peers, supply fresh random
//! input per build, and own reply dispatch, replay prevention and timeouts.

use aws_lc_rs::digest::{Digest, SHA256, digest};
use zeroize::Zeroizing;

use crate::RouterHash;
use crate::cipher::{self, CipherError};
use crate::i2np::{self, Message, MessageType};
use crate::noise::{ChaChaPoly, CryptoError, SymmetricState, X25519, hkdf_sha256};

mod garlic;
pub mod participate;
pub use garlic::wrap_inbound;

const WIDTH: usize = 218;
/// The most hops one build names.
pub const MAX: usize = 8;
const NOISE_N: &[u8] = b"Noise_N_25519_ChaChaPoly_SHA256";

/// One independent seed or cover record per position plus shuffle draws.
/// The caller must erase this buffer after use.
pub const ENTROPY_LEN: usize = MAX * WIDTH + (MAX - 1) * 4;

type Key = Zeroizing<[u8; 32]>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidPath,
    InvalidReply,
    Expired,
    Crypto,
    Rejected { hop: usize, code: Code },
}

/// A hop's tunnel build reply code. 0 agrees; Java and i2pd send 30 for
/// any refusal, and Java defines 10, 20 and 50 as well. A code with no
/// name is kept as it came.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Code {
    Agree,
    Probabilistic,
    Transient,
    Bandwidth,
    Critical,
    Unknown(u8),
}

impl Code {
    pub fn from_wire(code: u8) -> Self {
        match code {
            0 => Self::Agree,
            10 => Self::Probabilistic,
            20 => Self::Transient,
            30 => Self::Bandwidth,
            50 => Self::Critical,
            other => Self::Unknown(other),
        }
    }

    pub fn wire(self) -> u8 {
        match self {
            Self::Agree => 0,
            Self::Probabilistic => 10,
            Self::Transient => 20,
            Self::Bandwidth => 30,
            Self::Critical => 50,
            Self::Unknown(code) => code,
        }
    }
}

/// The status code each hop wrote into its reply slot, in path order; 0
/// is an agreement. Read only from a reply whose every slot authenticated.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Replies {
    codes: [u8; MAX],
    len: u8,
}

impl Replies {
    /// The codes of the first [`MAX`] hops, in path order.
    pub fn from_codes(codes: &[Code]) -> Self {
        let mut replies = Self::default();
        for (slot, &code) in replies.codes.iter_mut().zip(codes) {
            *slot = code.wire();
            replies.len += 1;
        }
        replies
    }

    /// Each hop's index in the path and its code.
    pub fn iter(&self) -> impl Iterator<Item = (usize, Code)> + '_ {
        self.codes[..usize::from(self.len)]
            .iter()
            .map(|&code| Code::from_wire(code))
            .enumerate()
    }
}

impl From<CryptoError> for Error {
    fn from(_: CryptoError) -> Self {
        Self::Crypto
    }
}

impl From<CipherError> for Error {
    fn from(_: CipherError) -> Self {
        Self::Crypto
    }
}

impl From<i2np::Error> for Error {
    fn from(_: i2np::Error) -> Self {
        Self::InvalidReply
    }
}

#[derive(Clone, Copy)]
pub struct Hop {
    pub hash: RouterHash,
    pub receive_id: u32,
    pub public_key: [u8; 32],
}

#[derive(Clone, Copy)]
pub enum Direction {
    Inbound { local: RouterHash, receive_id: u32 },
    Outbound { gateway: RouterHash, tunnel_id: u32 },
}

pub struct Layer {
    pub layer_key: Key,
    pub iv_key: Key,
}

struct Pending {
    slot: u8,
    reply_key: Key,
    ad: [u8; 32],
    layer: Layer,
}

struct Garlic {
    key: Key,
    tag: Zeroizing<[u8; 8]>,
}

/// A single-use build. There is no clone or separate key export.
pub struct Request {
    reply_id: u32,
    count: u8,
    hops: Vec<Pending>,
    minimums: [u32; MAX],
    garlic: Option<Garlic>,
    creator: Option<(u8, Digest)>,
}

impl Request {
    /// Build the payload of I2NP type 25. Both directions take the path in
    /// delivery order, starting with the peer that receives this message.
    /// Inbound builds require one extra slot for the creator. Pad both
    /// directions to 4, 5 or 8 slots to conceal the direction and length.
    pub fn create(
        path: &[Hop],
        direction: Direction,
        now_secs: u64,
        reply_id: u32,
        record_count: u8,
        entropy: &[u8; ENTROPY_LEN],
    ) -> Result<(Self, Vec<u8>), Error> {
        Self::create_with_bandwidth(
            path,
            direction,
            now_secs,
            reply_id,
            record_count,
            entropy,
            0,
        )
    }

    /// Supply this pool's measured bytes per second per tunnel. Each hop
    /// gets its own randomized request. Idle and new paths send no options.
    pub fn create_with_bandwidth(
        path: &[Hop],
        direction: Direction,
        now_secs: u64,
        reply_id: u32,
        record_count: u8,
        entropy: &[u8; ENTROPY_LEN],
        bytes_per_second: u32,
    ) -> Result<(Self, Vec<u8>), Error> {
        let count = usize::from(record_count);
        let (target, target_id) = match direction {
            Direction::Inbound { local, receive_id } => (local, receive_id),
            Direction::Outbound { gateway, tunnel_id } => (gateway, tunnel_id),
        };
        let reserve = usize::from(matches!(direction, Direction::Inbound { .. }));
        if path.is_empty() || path.len() + reserve > count || count > MAX || target_id == 0 {
            return Err(Error::InvalidPath);
        }
        let minutes = u32::try_from(now_secs / 60).map_err(|_| Error::InvalidPath)?;
        let mut request = Self {
            reply_id,
            count: record_count,
            hops: Vec::with_capacity(path.len()),
            minimums: [0; MAX],
            garlic: None,
            creator: None,
        };
        let mut payload = vec![0; 1 + count * WIDTH];
        payload[0] = record_count;
        let (seeds, draws) = entropy.split_at(MAX * WIDTH);
        let mut slots = [0u8, 1, 2, 3, 4, 5, 6, 7];
        for (i, draw) in (1..count).rev().zip(draws.as_chunks::<4>().0) {
            let scaled = u64::from(u32::from_be_bytes(*draw)) * (i as u64 + 1);
            slots.swap(i, (scaled >> 32) as usize);
        }

        for (index, &slot) in slots[..count].iter().enumerate() {
            let seed = &seeds[index * WIDTH..][..WIDTH];
            let record = &mut payload[1 + usize::from(slot) * WIDTH..][..WIDTH];
            let Some(hop) = path.get(index) else {
                if let Direction::Inbound { local, .. } = direction
                    && index == path.len()
                {
                    // A final apparent hop hides the creator from the last
                    // participant. Its response is never used for a key.
                    record[..16].copy_from_slice(&local.as_bytes()[..16]);
                    let fake = X25519::new(seed[16..48].try_into().map_err(|_| Error::Crypto)?)?;
                    record[16..48].copy_from_slice(&fake.public_key()?);
                    record[48..].copy_from_slice(&seed[48..]);
                    request.creator = Some((slot, digest(&SHA256, record)));
                    mask(record, slot, &request.hops)?;
                } else {
                    record.copy_from_slice(seed);
                }
                continue;
            };
            let prefix = &hop.hash.as_bytes()[..16];
            if hop.receive_id == 0
                || path[..index]
                    .iter()
                    .any(|other| &other.hash.as_bytes()[..16] == prefix)
                || matches!(direction, Direction::Inbound { local, .. } if &local.as_bytes()[..16] == prefix)
            {
                return Err(Error::InvalidPath);
            }
            let next = path.get(index + 1);
            let endpoint = next.is_none() && matches!(direction, Direction::Outbound { .. });
            let gateway = index == 0 && matches!(direction, Direction::Inbound { .. });
            let mut clear = Zeroizing::new(Vec::with_capacity(154 + 16));
            clear.resize(56, 0);
            clear[..4].copy_from_slice(&hop.receive_id.to_be_bytes());
            clear[4..8].copy_from_slice(&next.map_or(target_id, |h| h.receive_id).to_be_bytes());
            clear[8..40].copy_from_slice(next.map_or(target, |h| h.hash).as_bytes());
            clear[40] = (u8::from(gateway) << 7) | (u8::from(endpoint) << 6);
            // Additional flags and AES layer type are zero.
            clear[44..48].copy_from_slice(&minutes.to_be_bytes());
            clear[48..52].copy_from_slice(&600u32.to_be_bytes());
            if next.is_some() {
                clear[52..56].copy_from_slice(&seed[32..36]);
            } else {
                clear[52..56].copy_from_slice(&reply_id.to_be_bytes());
            }
            if bytes_per_second > 7000 {
                // Independent draws outside the key and padding regions.
                let rate = u64::from(bytes_per_second);
                let spread = rate * 2 / 5;
                let jitter = |bytes: &[u8]| {
                    let draw = u32::from_be_bytes(bytes.try_into().unwrap());
                    (u64::from(draw) * spread) >> 32
                };
                let minimum = ((rate - jitter(&seed[132..136])) / 1000) as u32;
                let requested = ((rate + spread + jitter(&seed[136..140])) / 1000) as u32;
                request.minimums[index] = minimum;
                participate::options::encode(&mut clear, &[(b'm', minimum), (b'r', requested)]);
            } else {
                participate::options::encode(&mut clear, &[]);
            }
            let padding = 154 - clear.len();
            clear.extend_from_slice(&seed[36..36 + padding]);

            let ephemeral = seed.first_chunk().ok_or(Error::Crypto)?;
            let (public, state) = encrypt(&hop.public_key, ephemeral, &mut clear)?;
            record[..16].copy_from_slice(prefix);
            record[16..48].copy_from_slice(&public);
            record[48..].copy_from_slice(&clear);
            // Each preceding participant XORs this slot once before it
            // reaches its owner. Pre-cancel exactly those masks.
            mask(record, slot, &request.hops)?;
            let (pending, garlic) = derive(&state, slot, endpoint)?;
            request.hops.push(pending);
            request.garlic = garlic;
        }
        Ok((request, payload))
    }

    pub fn reply_id(&self) -> u32 {
        self.reply_id
    }

    /// Outbound builds only. For matching the eight bytes immediately after
    /// the garlic length field. Authentication still requires finish().
    pub fn garlic_tag(&self) -> Option<[u8; 8]> {
        self.garlic.as_ref().map(|g| *g.tag)
    }

    /// Inbound replies use type 25. Outbound replies use type 26, optionally
    /// in a type 11 one-time garlic message. The inner ID names the request.
    /// Return authenticated AES keys in the original path order.
    pub fn finish(self, reply: &Message<'_>, now_ms: u64) -> Result<Vec<Layer>, Error> {
        self.finish_with_bandwidth(reply, now_ms)
            .map(|(layers, _)| layers)
    }

    /// Return the lowest explicit grant in decimal KB/s. A hop that
    /// ignores the optional request contributes no limit.
    pub fn finish_with_bandwidth(
        self,
        reply: &Message<'_>,
        now_ms: u64,
    ) -> Result<(Vec<Layer>, Option<u32>), Error> {
        self.finish_with_replies(reply, now_ms, &mut Replies::default())
    }

    /// As [`Self::finish_with_bandwidth`], and on [`Error::Rejected`] fill
    /// `replies` with every hop's code, refusing or not. Nothing is written
    /// unless every slot authenticated.
    pub fn finish_with_replies(
        self,
        reply: &Message<'_>,
        now_ms: u64,
        replies: &mut Replies,
    ) -> Result<(Vec<Layer>, Option<u32>), Error> {
        if crate::i2np::expired(reply.expiration_ms, now_ms) {
            return Err(Error::Expired);
        }
        if reply.kind == MessageType::Garlic {
            let garlic = self.garlic.as_ref().ok_or(Error::InvalidReply)?;
            let clear = garlic.open(reply.payload)?;
            let inner = garlic::clove(&clear)?;
            self.authenticate(&inner, now_ms, replies)
        } else {
            self.authenticate(reply, now_ms, replies)
        }
    }

    fn authenticate(
        self,
        reply: &Message<'_>,
        now_ms: u64,
        replies: &mut Replies,
    ) -> Result<(Vec<Layer>, Option<u32>), Error> {
        let kind = if self.garlic.is_some() {
            MessageType::OutboundTunnelBuildReply
        } else {
            MessageType::ShortTunnelBuild
        };
        if crate::i2np::expired(reply.expiration_ms, now_ms) {
            return Err(Error::Expired);
        }
        if reply.id != self.reply_id
            || reply.kind != kind
            || reply.payload.len() != 1 + usize::from(self.count) * WIDTH
            || reply.payload[0] != self.count
        {
            return Err(Error::InvalidReply);
        }
        let mut rejection = None;
        let mut bandwidth: Option<u32> = None;
        let mut codes = Replies::default();
        for (index, hop) in self.hops.iter().enumerate() {
            let start = 1 + usize::from(hop.slot) * WIDTH;
            let mut body = Zeroizing::new(reply.payload[start..start + WIDTH].to_vec());
            // After its owner wrote the AEAD reply, only the following
            // participants touched this slot. Ignore all cover records.
            mask(&mut body, hop.slot, &self.hops[index + 1..])?;
            ChaChaPoly::new(&hop.reply_key)?.open(nonce(hop.slot), &hop.ad, &mut body)?;
            let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
            if len > 199 {
                return Err(Error::InvalidReply);
            }
            let code = body[201];
            if let Some(slot) = codes.codes.get_mut(index) {
                *slot = code;
                codes.len += 1;
            }
            if code != 0 {
                rejection.get_or_insert(Error::Rejected {
                    hop: index,
                    code: Code::from_wire(code),
                });
            } else if self.minimums[index] > 0
                && let Some(grant) =
                    participate::options::grant(&body[2..2 + len], self.minimums[index])?
            {
                bandwidth = Some(bandwidth.map_or(grant, |prior| prior.min(grant)));
            }
        }
        // Each participant has removed one mask from the creator's
        // apparent hop. Reject any marking by the last participant,
        // including changes to the visible router hash prefix.
        if let Some((slot, expected)) = self.creator {
            let start = 1 + usize::from(slot) * WIDTH;
            let actual = digest(&SHA256, &reply.payload[start..start + WIDTH]);
            if actual.as_ref() != expected.as_ref() {
                return Err(Error::InvalidReply);
            }
        }
        if let Some(error) = rejection {
            *replies = codes;
            return Err(error);
        }
        Ok((
            self.hops.into_iter().map(|hop| hop.layer).collect(),
            bandwidth,
        ))
    }
}

fn encrypt(
    recipient: &[u8; 32],
    ephemeral: &[u8; 32],
    payload: &mut Vec<u8>,
) -> Result<([u8; 32], SymmetricState), Error> {
    if recipient[31] & 0x80 != 0 {
        return Err(Error::InvalidPath);
    }
    let secret = X25519::new(ephemeral)?;
    let public = secret.public_key()?;
    let mut state = SymmetricState::new(NOISE_N);
    state.mix_hash(recipient);
    state.mix_hash(&public);
    state.mix_key(&secret.agree(recipient)?[..])?;
    state.encrypt_and_hash(payload)?;
    Ok((public, state))
}

/// Seal `plain` to `recipient` as a build record's Noise N body: the
/// ephemeral public key, then the ciphertext and its tag. The 16-byte
/// router prefix in front of it is the caller's.
#[cfg(feature = "test-support")]
pub fn seal_record(
    recipient: &[u8; 32],
    ephemeral: &[u8; 32],
    plain: &[u8],
) -> Result<Vec<u8>, Error> {
    let mut clear = plain.to_vec();
    let (public, _) = encrypt(recipient, ephemeral, &mut clear)?;
    let mut body = Vec::with_capacity(public.len() + clear.len());
    body.extend_from_slice(&public);
    body.extend_from_slice(&clear);
    Ok(body)
}

fn derive(
    state: &SymmetricState,
    slot: u8,
    endpoint: bool,
) -> Result<(Pending, Option<Garlic>), Error> {
    let reply = state.build_reply()?;
    let layer = hkdf_sha256::<64>(&reply[..32], &[], b"SMTunnelLayerKey")?;
    let (iv_key, garlic) = if endpoint {
        let iv = hkdf_sha256::<64>(&layer[..32], &[], b"TunnelLayerIVKey")?;
        let session = hkdf_sha256::<64>(&iv[..32], &[], b"RGarlicKeyAndTag")?;
        let mut tag = Zeroizing::new([0; 8]);
        tag.copy_from_slice(&session[..8]);
        (
            key(&iv[32..]),
            Some(Garlic {
                key: key(&session[32..]),
                tag,
            }),
        )
    } else {
        (key(&layer[..32]), None)
    };
    let pending = Pending {
        slot,
        ad: *state.handshake_hash(),
        reply_key: key(&reply[32..]),
        layer: Layer {
            layer_key: key(&layer[32..]),
            iv_key,
        },
    };
    Ok((pending, garlic))
}

fn key(bytes: &[u8]) -> Key {
    let mut key = Zeroizing::new([0; 32]);
    key.copy_from_slice(bytes);
    key
}

fn nonce(slot: u8) -> [u8; 12] {
    let mut nonce = [0; 12];
    nonce[4] = slot;
    nonce
}

fn mask(record: &mut [u8], slot: u8, hops: &[Pending]) -> Result<(), Error> {
    for hop in hops {
        cipher::chacha20(&hop.reply_key, &nonce(slot), 1, record)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
