// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use serde_derive::{Deserialize, Serialize};

use crate::buffers::{ByteBuf, ByteBufOwned, ByteBufT};
use crate::peer_book::DestHash;

/// An I2P peer exchange message (libtorrent v2.1.2 src/i2p_pex.cpp): the
/// destination hashes, 32 bytes each, of the peers the sender added and
/// dropped since its last message, and a flags byte per added peer, always
/// 0. Every message we send has all three keys. Of one we read, only
/// `added` is taken, and only when it is a string; `added.f` and `dropped`
/// are ignored, as libtorrent ignores them (src/i2p_pex.cpp:231-234).
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(bound(deserialize = "B: serde::Deserialize<'de>"))]
pub struct I2pPex<B: ByteBufT> {
    #[serde(
        default,
        deserialize_with = "super::handshake::lenient",
        skip_serializing_if = "Option::is_none"
    )]
    added: Option<B>,
    #[serde(
        rename = "added.f",
        default,
        skip_deserializing,
        skip_serializing_if = "Option::is_none"
    )]
    added_f: Option<B>,
    #[serde(default, skip_deserializing, skip_serializing_if = "Option::is_none")]
    dropped: Option<B>,
}

/// How many bytes name a peer in a message: its destination's hash.
const ENTRY_LEN: usize = 32;

impl I2pPex<ByteBufOwned> {
    /// A message adding `added` and dropping `dropped`.
    pub fn new(
        added: impl IntoIterator<Item = DestHash>,
        dropped: impl IntoIterator<Item = DestHash>,
    ) -> Self {
        let added: Vec<u8> = added.into_iter().flat_map(|h| *h.as_bytes()).collect();
        let dropped: Vec<u8> = dropped.into_iter().flat_map(|h| *h.as_bytes()).collect();
        Self {
            added_f: Some(vec![0; added.len() / ENTRY_LEN].into()),
            added: Some(added.into()),
            dropped: Some(dropped.into()),
        }
    }

    pub fn as_borrowed(&self) -> I2pPex<ByteBuf<'_>> {
        fn borrow(b: &Option<ByteBufOwned>) -> Option<ByteBuf<'_>> {
            b.as_ref().map(|b| ByteBuf(b.as_ref()))
        }
        I2pPex {
            added: borrow(&self.added),
            added_f: borrow(&self.added_f),
            dropped: borrow(&self.dropped),
        }
    }
}

impl<B: ByteBufT> I2pPex<B> {
    /// The peers it adds: its whole entries, a trailing part of one left
    /// out (libtorrent v2.1.2 src/i2p_pex.cpp:242-259).
    pub fn added(&self) -> impl Iterator<Item = DestHash> + '_ {
        self.added
            .as_ref()
            .map_or(&[][..], |b| b.as_ref())
            .as_chunks::<ENTRY_LEN>()
            .0
            .iter()
            .map(|entry| DestHash::new(*entry))
    }

    /// The length of its frame: the length prefix, the extended message id,
    /// the peer's id for it, and its dictionary. A message has no bound but
    /// the peers it names.
    pub fn frame_len(&self) -> usize {
        // A bencoded string of `len` bytes: its length in digits, a colon,
        // and the bytes.
        fn string(len: usize) -> usize {
            len.checked_ilog10().map_or(1, |digits| digits as usize + 1) + 1 + len
        }
        let entry = |key: &str, value: &Option<B>| {
            value
                .as_ref()
                .map_or(0, |value| string(key.len()) + string(value.as_ref().len()))
        };
        6 + 2
            + entry("added", &self.added)
            + entry("added.f", &self.added_f)
            + entry("dropped", &self.dropped)
    }

    /// How many peers it adds and drops.
    #[cfg(test)]
    pub fn counts(&self) -> (usize, usize) {
        let entries = |b: &Option<B>| b.as_ref().map_or(0, |b| b.as_ref().len() / ENTRY_LEN);
        (entries(&self.added), entries(&self.dropped))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(byte: u8) -> DestHash {
        DestHash::new([byte; 32])
    }

    fn to_vec(msg: &I2pPex<ByteBufOwned>) -> Vec<u8> {
        let mut out = Vec::new();
        crate::bencode::bencode_serialize_to_writer(msg.as_borrowed(), &mut out).unwrap();
        out
    }

    // Its bytes are libtorrent's: the three keys in order, `added.f` a zero
    // per added peer (src/i2p_pex.cpp:102, 126-128).
    #[test]
    fn a_message_is_written_as_libtorrent_writes_it() {
        let msg = I2pPex::new([hash(1), hash(2)], [hash(3)]);
        let bytes = to_vec(&msg);
        let mut expected = b"d5:added64:".to_vec();
        expected.extend([1; 32]);
        expected.extend([2; 32]);
        expected.extend(b"7:added.f2:\0\x007:dropped32:");
        expected.extend([3; 32]);
        expected.extend(b"e");
        assert_eq!(bytes, expected);

        let empty = I2pPex::new([], []);
        assert_eq!(to_vec(&empty), b"d5:added0:7:added.f0:7:dropped0:e");
    }

    // A message's frame is as long as its frame says, whatever the peers it
    // names.
    #[test]
    fn a_frame_is_as_long_as_it_says() {
        use crate::peer_protocol::{Message, extended::ExtendedMessage};
        let ids = || crate::peer_protocol::extended::PeerExtendedMessageIds {
            i2p_pex: Some(9),
            ..Default::default()
        };
        for (added, dropped) in [
            (0, 0),
            (1, 0),
            (0, 1),
            (3, 4),
            (50, 0),
            (50, 400),
            (50, 2000),
        ] {
            let msg = I2pPex::new(
                (0..added)
                    .map(|n: u32| DestHash::new(n.to_be_bytes().repeat(8).try_into().unwrap())),
                (0..dropped)
                    .map(|n: u32| DestHash::new((!n).to_be_bytes().repeat(8).try_into().unwrap())),
            );
            let mut out = vec![0; msg.frame_len() + 16];
            let len = Message::Extended(ExtendedMessage::I2pPex(msg.as_borrowed()))
                .serialize(&mut out, &ids)
                .unwrap();
            assert_eq!(len, msg.frame_len(), "{added} added, {dropped} dropped");
        }
    }

    // `added` alone is read, in whole entries; `dropped` and `added.f` are
    // not, and an `added` that is not a string names no peer
    // (src/i2p_pex.cpp:231-259).
    #[test]
    fn only_whole_added_entries_are_read() {
        let mut body = b"d5:added33:".to_vec();
        body.extend([7; 33]);
        body.extend(b"7:dropped3:abce");
        let msg: I2pPex<ByteBuf> = crate::bencode::from_bytes(&body).unwrap();
        assert_eq!(msg.added().collect::<Vec<_>>(), [hash(7)]);

        let msg: I2pPex<ByteBuf> = crate::bencode::from_bytes(b"d5:addedi1ee").unwrap();
        assert_eq!(msg.added().count(), 0);
        let msg: I2pPex<ByteBuf> = crate::bencode::from_bytes(b"de").unwrap();
        assert_eq!(msg.added().count(), 0);
    }
}
