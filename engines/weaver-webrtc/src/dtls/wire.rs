// SPDX-License-Identifier: GPL-3.0-or-later
//! Length-delimited vectors and bounded DTLS handshake reassembly.

use std::collections::BTreeMap;

use super::Error;

pub(super) const CLIENT_HELLO: u8 = 1;
pub(super) const SERVER_HELLO: u8 = 2;
pub(super) const VERIFY_REQUEST: u8 = 3;
pub(super) const CERTIFICATE: u8 = 11;
pub(super) const SERVER_EXCHANGE: u8 = 12;
pub(super) const CERTIFICATE_REQUEST: u8 = 13;
pub(super) const SERVER_DONE: u8 = 14;
pub(super) const CERTIFICATE_VERIFY: u8 = 15;
pub(super) const CLIENT_EXCHANGE: u8 = 16;
pub(super) const FINISHED: u8 = 20;

pub(super) struct Reader<'a>(pub &'a [u8]);

impl<'a> Reader<'a> {
    pub fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
        self.0.split_off(..len).ok_or(Error::Length)
    }

    pub fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }

    pub fn short(&mut self) -> Result<u16, Error> {
        let bytes = self.take(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    pub fn size(&mut self) -> Result<usize, Error> {
        Ok((self.byte()? as usize) << 16 | self.short()? as usize)
    }

    pub fn vec8(&mut self) -> Result<&'a [u8], Error> {
        let n = self.byte()?;
        self.take(n as usize)
    }

    pub fn vec16(&mut self) -> Result<&'a [u8], Error> {
        let n = self.short()?;
        self.take(n as usize)
    }

    pub fn vec24(&mut self) -> Result<&'a [u8], Error> {
        let n = self.size()?;
        self.take(n)
    }

    pub fn end(self) -> Result<(), Error> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::Length)
        }
    }
}

pub(super) fn put16(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
    out.extend_from_slice(bytes);
}

pub(super) fn put24(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes()[1..]);
    out.extend_from_slice(bytes);
}

/// Canonical transcript form, even if received in several pieces.
pub(super) fn message_header(kind: u8, seq: u16, len: usize) -> [u8; 12] {
    let mut header = [0; 12];
    header[0] = kind;
    let size = (len as u32).to_be_bytes();
    header[1..4].copy_from_slice(&size[1..]);
    header[4..6].copy_from_slice(&seq.to_be_bytes());
    header[9..].copy_from_slice(&size[1..]);
    header
}

struct Assembly {
    kind: u8,
    body: Vec<u8>,
    received: Vec<u8>,
    missing: usize,
}

impl Assembly {
    fn add(&mut self, offset: usize, bytes: &[u8]) -> Result<(), Error> {
        // A conflicting plaintext fragment is discarded. Validate the
        // overlap before writing even its previously unseen prefix.
        if self.missing != self.body.len()
            && (offset..).zip(bytes).any(|(i, &byte)| {
                self.received[i / 8] & (1 << (i % 8)) != 0 && self.body[i] != byte
            })
        {
            return Err(Error::Conflict);
        }
        for (i, &byte) in (offset..).zip(bytes) {
            let bit = 1 << (i % 8);
            let slot = &mut self.received[i / 8];
            if *slot & bit == 0 {
                *slot |= bit;
                self.body[i] = byte;
                self.missing -= 1;
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Fragments {
    pending: BTreeMap<u16, Assembly>,
    held: usize,
    next: u16,
    // The newest whole message received again after it was delivered.
    pub repeated: Option<u16>,
}

impl Fragments {
    // Includes the bitmaps. Leave space in the 64 KiB handshake budget for
    // our cached flight, transcript state, and the bounded map nodes.
    const LIMIT: usize = 60 * 1024;

    pub fn insert(&mut self, record: &mut Reader<'_>, protected: bool) -> Result<(), Error> {
        let kind = record.byte()?;
        let len = record.size()?;
        let seq = record.short()?;
        let offset = record.size()?;
        let bytes = record.vec24()?;
        if seq < self.next {
            if offset == 0 && bytes.len() == len {
                self.repeated = Some(self.repeated.map_or(seq, |old| old.max(seq)));
            }
            return Ok(());
        }
        if protected != (kind == FINISHED) || seq - self.next > 5 {
            return Err(Error::Unexpected);
        }
        if offset + bytes.len() > len || len != 0 && bytes.is_empty() {
            return Err(Error::Length);
        }
        let assembly = match self.pending.entry(seq) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => {
                let bitmap = len.div_ceil(8);
                if self.held + len + bitmap > Self::LIMIT {
                    return Err(Error::Budget);
                }
                self.held += len + bitmap;
                e.insert(Assembly {
                    kind,
                    body: vec![0; len],
                    received: vec![0; bitmap],
                    missing: len,
                })
            }
        };
        if assembly.kind != kind || assembly.body.len() != len {
            return Err(Error::Conflict);
        }
        assembly.add(offset, bytes)
    }

    pub fn pop(&mut self) -> Option<(u8, u16, Vec<u8>)> {
        let seq = self.next;
        if self.pending.get(&seq)?.missing != 0 {
            return None;
        }
        let message = self.pending.remove(&seq)?;
        self.held -= message.body.len() + message.received.len();
        self.next += 1;
        Some((message.kind, seq, message.body))
    }
}
