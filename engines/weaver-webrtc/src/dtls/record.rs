// SPDX-License-Identifier: GPL-3.0-or-later
//! RFC 6347 §4.1 and RFC 5288. Only epoch one ever has keys. Retries
//! re-encode the flight with fresh record numbers and the original message_seq.

use aws_lc_rs::{aead, tls_prf};
use zeroize::Zeroizing;

use super::{Error, Role};

pub const HEADROOM: usize = 13 + 8;
pub const OVERHEAD: usize = HEADROOM + 16;
pub(super) const CCS: u8 = 20;
pub(super) const ALERT: u8 = 21;
pub(super) const HANDSHAKE: u8 = 22;
pub(super) const APPLICATION: u8 = 23;
pub(super) const VERSION: [u8; 2] = [0xfe, 0xfd];
pub(super) const LEGACY: [u8; 2] = [0xfe, 0xff];
const EPOCH: u64 = 1 << 48;
const MAX_PLAINTEXT: usize = 1 << 14;
// Below 2^24.5. Leave room for orderly SCTP shutdown and close_notify.
const MAX_RECORDS: u64 = 23_700_000;
const MAX_FAILURES: u32 = 1 << 28;

pub(super) struct Record<'a> {
    pub kind: u8,
    pub number: u64,
    pub body: &'a mut [u8],
}

impl<'a> Record<'a> {
    pub fn take(packet: &'a mut [u8]) -> Option<(Self, &'a mut [u8])> {
        let (header, payload) = packet.split_at_mut_checked(13)?;
        let kind = header[0];
        let number = u64::from_be_bytes(header[3..11].try_into().ok()?);
        let size = u16::from_be_bytes([header[11], header[12]]) as usize;
        if header[1..3] != VERSION && !(number < EPOCH && header[1..3] == LEGACY)
            || number >= 2 * EPOCH
            || size > MAX_PLAINTEXT + if number >= EPOCH { 24 } else { 0 }
        {
            return None;
        }
        let (body, tail) = payload.split_at_mut_checked(size)?;
        Some((Self { kind, number, body }, tail))
    }

    pub fn protected(&self) -> bool {
        self.number >= EPOCH
    }
}

fn header(kind: u8, number: u64, size: usize) -> [u8; 13] {
    let mut out = [kind, VERSION[0], VERSION[1], 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    out[3..11].copy_from_slice(&number.to_be_bytes());
    out[11..].copy_from_slice(&(size as u16).to_be_bytes());
    out
}

fn aad(kind: u8, number: u64, plaintext: usize) -> aead::Aad<[u8; 13]> {
    let mut data = header(kind, number, plaintext);
    data[..11].rotate_left(3);
    aead::Aad::from(data)
}

#[derive(Default)]
pub(super) struct PlainCounter(u64);

impl PlainCounter {
    pub fn write(&mut self, out: &mut Vec<u8>, kind: u8, body: &[u8]) -> Result<(), Error> {
        self.start(out, kind, body.len())?;
        out.extend_from_slice(body);
        Ok(())
    }

    fn start(&mut self, out: &mut Vec<u8>, kind: u8, size: usize) -> Result<(), Error> {
        if self.0 >= EPOCH || size > MAX_PLAINTEXT {
            return Err(Error::Spent);
        }
        out.extend_from_slice(&header(kind, self.0, size));
        self.0 += 1;
        Ok(())
    }

    // Retain the message's type, total length and sequence. Only the
    // fragment offset and length change (RFC 6347 §4.2.3).
    pub fn fragment(
        &mut self,
        out: &mut Vec<u8>,
        message: &[u8],
        offset: usize,
        limit: usize,
    ) -> Result<usize, Error> {
        let body = &message[12..];
        let end = (offset + (limit - 13 - 12)).min(body.len());
        self.start(out, HANDSHAKE, 12 + end - offset)?;
        out.extend_from_slice(&message[..6]);
        out.extend_from_slice(&(offset as u32).to_be_bytes()[1..]);
        super::wire::put24(out, &body[offset..end]);
        Ok(if end == body.len() { 0 } else { end })
    }
}

struct Cipher {
    key: aead::LessSafeKey,
    salt: Zeroizing<[u8; 4]>,
}

impl Cipher {
    fn new(key: &[u8], salt: &[u8]) -> Result<Self, Error> {
        let key = aead::UnboundKey::new(&aead::AES_128_GCM, key)?;
        Ok(Self {
            key: aead::LessSafeKey::new(key),
            salt: Zeroizing::new(salt.try_into().map_err(|_| Error::Crypto)?),
        })
    }

    fn nonce(&self, explicit: &[u8]) -> aead::Nonce {
        let mut value = [0; 12];
        value[..4].copy_from_slice(self.salt.as_ref());
        value[4..].copy_from_slice(explicit);
        aead::Nonce::assume_unique_for_key(value)
    }
}

#[derive(Default)]
struct Replay {
    highest: u64,
    seen: u128,
}

impl Replay {
    fn reject(&self, number: u64) -> bool {
        if number > self.highest {
            return false;
        }
        let behind = self.highest - number;
        behind >= 128 || (self.seen >> behind) & 1 != 0
    }

    // Never advance the window until the peer has authenticated the number.
    fn commit(&mut self, number: u64) {
        if number > self.highest {
            let shift = number - self.highest;
            self.seen = if shift >= 128 { 0 } else { self.seen << shift };
            self.highest = number;
        }
        self.seen |= 1 << (self.highest - number);
    }
}

pub(super) struct Keys {
    send: Cipher,
    recv: Cipher,
    sent: u64,
    received: u64,
    failed: u32,
    replay: Replay,
}

impl Keys {
    pub fn derive(
        role: Role,
        secret: &tls_prf::Secret,
        client: &[u8; 32],
        server: &[u8; 32],
    ) -> Result<Self, Error> {
        let block = tls_prf::Secret::new(&tls_prf::P_SHA256, secret.as_ref())?
            .derive_with_seed_concatination(b"key expansion", server, client, 40)?;
        let bytes = block.as_ref();
        let c = Cipher::new(&bytes[..16], &bytes[32..36])?;
        let s = Cipher::new(&bytes[16..32], &bytes[36..])?;
        let (send, recv) = match role {
            Role::Client => (c, s),
            Role::Server => (s, c),
        };
        Ok(Self {
            send,
            recv,
            sent: 0,
            received: 0,
            failed: 0,
            replay: Replay::default(),
        })
    }

    pub fn needs_rotation(&self) -> bool {
        self.sent.max(self.received) >= MAX_RECORDS - 1024
    }

    pub fn seal(&mut self, kind: u8, packet: &mut Vec<u8>) -> Result<(), Error> {
        let tag = self.seal_record(kind, packet)?;
        packet.extend_from_slice(tag.as_ref());
        Ok(())
    }

    pub fn seal_record(&mut self, kind: u8, packet: &mut [u8]) -> Result<aead::Tag, Error> {
        let size = packet.len().checked_sub(HEADROOM).ok_or(Error::Length)?;
        if size > MAX_PLAINTEXT {
            return Err(Error::Length);
        }
        if self.sent >= MAX_RECORDS {
            return Err(Error::Spent);
        }
        let number = EPOCH + self.sent;
        self.sent += 1;
        let explicit = number.to_be_bytes();
        packet[..13].copy_from_slice(&header(kind, number, size + 24));
        packet[13..HEADROOM].copy_from_slice(&explicit);
        Ok(self.send.key.seal_in_place_separate_tag(
            self.send.nonce(&explicit),
            aad(kind, number, size),
            &mut packet[HEADROOM..],
        )?)
    }

    pub fn open<'a>(&mut self, record: Record<'a>) -> Result<Option<&'a mut [u8]>, Error> {
        if !record.protected() || record.body.len() < 24 || self.replay.reject(record.number) {
            return Ok(None);
        }
        if self.received >= MAX_RECORDS || self.failed >= MAX_FAILURES {
            return Err(Error::Spent);
        }
        let size = record.body.len() - 24;
        let (explicit, data) = record.body.split_at_mut(8);
        #[cfg(test)]
        let _probe = crate::budget::work::measure(|w| &mut w.open);
        let Ok(plain) = self.recv.key.open_in_place(
            self.recv.nonce(explicit),
            aad(record.kind, record.number, size),
            data,
        ) else {
            self.failed += 1;
            if self.failed >= MAX_FAILURES {
                return Err(Error::Spent);
            }
            return Ok(None);
        };
        self.received += 1;
        self.replay.commit(record.number);
        Ok(Some(plain))
    }
}

#[cfg(test)]
impl super::Dtls {
    pub(crate) fn one_record_before_rotation(&mut self, sending: bool) {
        let super::State::Connected(keys) = &mut self.state else {
            panic!("expected an established connection");
        };
        let count = if sending {
            &mut keys.sent
        } else {
            &mut keys.received
        };
        *count = MAX_RECORDS - 1025;
        assert!(!keys.needs_rotation());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair() -> (Keys, Keys) {
        let key = tls_prf::Secret::new(&tls_prf::P_SHA256, &[4; 48]).unwrap();
        let make = |role| Keys::derive(role, &key, &[8; 32], &[7; 32]).unwrap();
        (make(Role::Client), make(Role::Server))
    }

    #[test]
    fn independent_record_vector() {
        // Independently computed using Node's crypto HMAC and AES-128-GCM.
        // P_SHA256("key expansion" || server_random || client_random),
        // epoch 1 number 0, AAD 000100000000000017fefd0004.
        let (mut client, _) = pair();
        let mut packet = vec![0; HEADROOM];
        packet.extend_from_slice(b"sctp");
        client.seal(APPLICATION, &mut packet).unwrap();
        assert_eq!(
            &packet[HEADROOM..],
            &[
                0x72, 0x5e, 0x98, 0x2d, 0xf2, 0x1c, 0xb6, 0xc5, 0x86, 0x0f, 0x1a, 0x3a, 0xa9, 0xd4,
                0xe9, 0x37, 0x52, 0x80, 0x9b, 0x9b
            ]
        );
    }

    #[test]
    fn nist_gcm_empty_plaintext() {
        let cipher = Cipher::new(&[0; 16], &[0; 4]).unwrap();
        let tag = cipher
            .key
            .seal_in_place_separate_tag(cipher.nonce(&[0; 8]), aead::Aad::empty(), &mut [])
            .unwrap();
        assert_eq!(
            tag.as_ref(),
            &[
                0x58, 0xe2, 0xfc, 0xce, 0xfa, 0x7e, 0x30, 0x61, 0x36, 0x7f, 0x1d, 0x57, 0xa4, 0xe7,
                0x45, 0x5a
            ]
        );
    }

    #[test]
    fn exact_replay_boundary() {
        let mut window = Replay::default();
        window.commit(EPOCH + 128);
        assert!(window.reject(EPOCH));
        assert!(!window.reject(EPOCH + 1));
        window.commit(EPOCH + 1);
        assert!(window.reject(EPOCH + 1));
        assert!(!window.reject(EPOCH + 2));
        window.commit(EPOCH + 256);
        assert!(window.reject(EPOCH + 128));
        assert!(!window.reject(EPOCH + 129));
    }

    #[test]
    fn limits_are_terminal_and_never_wrap() {
        let (mut sender, mut receiver) = pair();
        sender.sent = MAX_RECORDS - 1;
        assert!(sender.needs_rotation());
        let mut packet = vec![0; HEADROOM];
        sender.seal(APPLICATION, &mut packet).unwrap();
        assert_eq!(sender.seal(APPLICATION, &mut packet), Err(Error::Spent));
        assert_eq!(sender.sent, MAX_RECORDS);
        packet[13] ^= 1;
        receiver.failed = MAX_FAILURES - 1;
        assert_eq!(
            receiver.open(Record::take(&mut packet).unwrap().0),
            Err(Error::Spent)
        );
    }

    #[test]
    fn last_received_record_is_accepted_once_before_the_hard_limit() {
        let (mut sender, mut receiver) = pair();
        receiver.received = MAX_RECORDS - 1;
        assert!(receiver.needs_rotation());
        let mut last = vec![0; HEADROOM + 1];
        sender.seal(APPLICATION, &mut last).unwrap();
        assert_eq!(
            receiver
                .open(Record::take(&mut last).unwrap().0)
                .unwrap()
                .unwrap(),
            &[0]
        );
        let mut next = vec![0; HEADROOM + 1];
        sender.seal(APPLICATION, &mut next).unwrap();
        assert_eq!(
            receiver.open(Record::take(&mut next).unwrap().0),
            Err(Error::Spent)
        );
        assert_eq!(receiver.received, MAX_RECORDS);
    }

    #[test]
    fn bad_tag_does_not_advance_replay_window() {
        let (mut sender, mut receiver) = pair();
        let mut original = vec![0; HEADROOM + 1];
        sender.seal(APPLICATION, &mut original).unwrap();
        let mut forged = original.clone();
        forged[8] ^= 1;
        assert!(
            receiver
                .open(Record::take(&mut forged).unwrap().0)
                .unwrap()
                .is_none()
        );
        assert_eq!(receiver.failed, 1);
        assert!(
            receiver
                .open(Record::take(&mut original).unwrap().0)
                .unwrap()
                .is_some()
        );
        assert!(
            receiver
                .open(Record::take(&mut original).unwrap().0)
                .unwrap()
                .is_none()
        );
        assert_eq!(receiver.failed, 1);
    }
}
